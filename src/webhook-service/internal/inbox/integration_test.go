package inbox

import (
	"bytes"
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"webhook-service/internal/database"
	"webhook-service/internal/metrics"
	"webhook-service/internal/testenv"
)

func TestInvalidKafkaEventsDoNotBlockValidEvent(t *testing.T) {
	db, broker := os.Getenv("WEBHOOK_TEST_DATABASE_URL"), os.Getenv("WEBHOOK_TEST_KAFKA_BROKER")
	testenv.Require(t, "WEBHOOK_TEST_DATABASE_URL", "WEBHOOK_TEST_KAFKA_BROKER")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := database.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	merchant := time.Now().UnixNano() % 1000000000000
	if _, err = conn.Exec(ctx, "INSERT INTO subscriptions (merchant_id,url,secret,created_at) VALUES ($1,'http://sink','test',now()-interval '1 minute')", merchant); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), "DELETE FROM deliveries WHERE merchant_id=$1", merchant)
	}()
	defer func() {
		_, _ = conn.Exec(context.Background(), "DELETE FROM subscriptions WHERE merchant_id=$1", merchant)
	}()
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.AllowAutoTopicCreation(), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	produce := func(body []byte) int64 {
		for {
			record := &kgo.Record{Topic: "payments.captured", Partition: 0, Value: body}
			err := producer.ProduceSync(ctx, record).FirstErr()
			if err == nil {
				return record.Offset
			}
			if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
		}
	}
	// Ensure the topic exists before joining the group on the isolated broker.
	produce([]byte(`{}`))
	assigned := make(chan struct{}, 1)
	worker, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumerGroup(fmt.Sprintf("webhook-invalid-test-%d", time.Now().UnixNano())), kgo.ConsumeTopics("payments.captured"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.BlockRebalanceOnPoll(), kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, _ map[string][]int32) {
		select {
		case assigned <- struct{}{}:
		default:
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	heartbeats := make(chan struct{}, 1)
	go func() {
		done <- RunWithHeartbeat(workerCtx, worker, db, func() {
			select {
			case heartbeats <- struct{}{}:
			default:
			}
		})
	}()
	defer func() {
		stop()
		// A stop is not an error: Run returns one only if reading or storing really failed.
		if err := <-done; err != nil {
			t.Errorf("inbox worker: %v", err)
		}
		worker.Close()
	}()
	select {
	case <-assigned:
	case <-ctx.Done():
		t.Fatal("consumer was not assigned")
	}
	// Once the backlog drains, idle polls must still report progress without stopping the consumer.
	select {
	case <-time.After(4 * time.Second):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-heartbeats:
	default:
	}
	select {
	case <-heartbeats:
	case <-time.After(8 * time.Second):
		t.Fatal("idle consumer heartbeat timed out")
	}
	metricsPool := testPool(t, db)
	metric := func() uint64 {
		w := httptest.NewRecorder()
		metrics.Default.Handler(metricsPool).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		for _, line := range strings.Split(w.Body.String(), "\n") {
			if strings.HasPrefix(line, "webhook_inbox_invalid_events_total ") {
				n, err := strconv.ParseUint(strings.TrimPrefix(line, "webhook_inbox_invalid_events_total "), 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
		}
		t.Fatal("invalid-event counter missing")
		return 0
	}
	before := metric()
	id := fmt.Sprintf("00000000-0000-4000-8000-%012d", merchant)
	body := fmt.Sprintf(`{"paymentId":%q,"merchantId":%d,"amount":100,"fee":2,"currency":"RUB","createdAt":%q,"capturedAt":%q}`, id, merchant, time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano))
	produce([]byte(`{`))
	produce([]byte(strings.Replace(body, `"amount":100`, `"amount":0`, 1)))
	produce([]byte(strings.Replace(body, id, "invalid-uuid", 1)))
	validOffset := produce([]byte(body))
	for {
		var count int
		if err = conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE payment_id=$1::uuid", id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		committed := worker.CommittedOffsets()["payments.captured"][0].Offset
		if count == 1 && metric()-before >= 3 && committed > validOffset {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("valid event did not follow invalid events: count=%d committed=%d expected>%d", count, committed, validOffset)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// The broker and database must be isolated test instances: this test creates subscriptions and Kafka offsets.
func TestKafkaPostgresRedelivery(t *testing.T) {
	db := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	broker := os.Getenv("WEBHOOK_TEST_KAFKA_BROKER")
	testenv.Require(t, "WEBHOOK_TEST_DATABASE_URL", "WEBHOOK_TEST_KAFKA_BROKER")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := database.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	merchant := time.Now().UnixNano() % 1000000000000
	if _, err := conn.Exec(ctx, "INSERT INTO subscriptions (merchant_id,url,secret,created_at) VALUES ($1,'http://sink','test',now()-interval '1 minute')", merchant); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), "DELETE FROM deliveries WHERE merchant_id=$1", merchant)
	}()
	defer func() {
		_, _ = conn.Exec(context.Background(), "DELETE FROM subscriptions WHERE merchant_id=$1", merchant)
	}()
	group := fmt.Sprintf("webhook-test-%d", time.Now().UnixNano())
	paymentID := fmt.Sprintf("00000000-0000-4000-8000-%012d", merchant)
	body := []byte(fmt.Sprintf(`{"paymentId":%q,"merchantId":%d,"amount":100,"fee":2,"currency":"RUB","createdAt":%q,"capturedAt":%q}`, paymentID, merchant, time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano)))
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	for {
		err = producer.ProduceSync(ctx, &kgo.Record{Topic: "payments.captured", Value: body}).FirstErr()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("create topic/produce: %v", err)
		}
		time.Sleep(time.Second)
	}
	newConsumer := func() *kgo.Client {
		c, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics("payments.captured"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.BlockRebalanceOnPoll())
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	next := func(c *kgo.Client) *kgo.Record {
		for ctx.Err() == nil {
			fetch := c.PollRecords(ctx, 1)
			if errs := fetch.Errors(); len(errs) > 0 {
				t.Fatal(errs[0].Err)
			}
			it := fetch.RecordIter()
			if !it.Done() {
				r := it.Next()
				if bytes.Equal(r.Value, body) {
					return r
				}
				if err := c.CommitRecords(ctx, r); err != nil {
					t.Fatal(err)
				}
			}
			c.AllowRebalance()
		}
		t.Fatal(ctx.Err())
		return nil
	}
	c := newConsumer()
	r := next(c)
	if err := Store(ctx, db, r.Topic, r.Value); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after the committed database INSERT but before the offset commit.
	c.AllowRebalance()
	c.Close()
	c = newConsumer()
	r = next(c)
	if err := Store(ctx, db, r.Topic, r.Value); err != nil {
		t.Fatal(err)
	}
	if err := c.CommitRecords(ctx, r); err != nil {
		t.Fatal(err)
	}
	c.AllowRebalance()
	c.Close()
	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=$1", merchant).Scan(&count); err != nil || count != 1 {
		t.Fatalf("deliveries=%d err=%v", count, err)
	}
	// A second message must not be committed when PostgreSQL is unreachable.
	if err := producer.ProduceSync(ctx, &kgo.Record{Topic: "payments.captured", Value: body}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	c = newConsumer()
	r = next(c)
	failedOffset := r.Offset
	if err := Store(ctx, "postgres://127.0.0.1:1/no_database?connect_timeout=1", r.Topic, r.Value); err == nil {
		t.Fatal("expected database failure")
	}
	c.AllowRebalance()
	c.Close()
	c = newConsumer()
	r = next(c)
	if r.Offset != failedOffset {
		t.Fatalf("after failure offset=%d, expected %d", r.Offset, failedOffset)
	}
	if err := Store(ctx, db, r.Topic, r.Value); err != nil {
		t.Fatal(err)
	}
	if err := c.CommitRecords(ctx, r); err != nil {
		t.Fatal(err)
	}
	c.AllowRebalance()
	c.Close()
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=$1", merchant).Scan(&count); err != nil || count != 1 {
		t.Fatalf("duplicate deliveries=%d err=%v", count, err)
	}

	// Exercise the actual long-running consumer against the other final-payment topic.
	finalID := fmt.Sprintf("00000000-0000-4000-9000-%012d", merchant)
	finalBody := []byte(fmt.Sprintf(`{"paymentId":%q,"merchantId":%d,"amount":100,"currency":"RUB","status":"voided","createdAt":%q,"finalizedAt":%q}`, finalID, merchant, time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano)))
	for {
		err = producer.ProduceSync(ctx, &kgo.Record{Topic: "payments.finalized", Value: finalBody}).FirstErr()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("produce finalized: %v", err)
		}
		time.Sleep(time.Second)
	}
	worker, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumerGroup(group+"-worker"), kgo.ConsumeTopics("payments.finalized"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.BlockRebalanceOnPoll())
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() { workerDone <- Run(workerCtx, worker, db) }()
	defer func() {
		stopWorker()
		// A stop is not an error: Run returns one only if reading or storing really failed.
		if err := <-workerDone; err != nil {
			t.Errorf("inbox worker: %v", err)
		}
		worker.Close()
	}()
	for {
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=$1 AND type='payment.voided'", merchant).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
