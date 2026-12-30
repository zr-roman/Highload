//go:build webhook_drill

package inbox

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"webhook-service/internal/database"
)

// Test_Crash_After_Store_Before_Kafka_Commit requires an isolated Kafka and database.
// It deliberately terminates a subprocess immediately after a committed Store.
func Test_Crash_After_Store_Before_Kafka_Commit(t *testing.T) {
	dsn, broker := os.Getenv("WEBHOOK_DRILL_DATABASE_URL"), os.Getenv("WEBHOOK_DRILL_KAFKA_BROKER")
	if dsn == "" || broker == "" || os.Getenv("WEBHOOK_DRILL_ALLOW_SYNTHETIC") != "isolated-only" {
		t.Fatal("isolated drill database, Kafka, and explicit synthetic-data opt-in are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	group := "webhook-crash-drill"
	if os.Getenv("WEBHOOK_DRILL_CHILD") == "1" {
		client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics("payments.captured"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
		if err != nil {
			t.Fatal(err)
		}
		fetch := client.PollRecords(ctx, 1)
		if errs := fetch.Errors(); len(errs) != 0 {
			t.Fatal(errs)
		}
		it := fetch.RecordIter()
		if it.Done() {
			t.Fatal("no record")
		}
		record := it.Next()
		if err := Store(ctx, dsn, record.Topic, record.Value); err != nil {
			t.Fatal(err)
		}
		fmt.Printf("DRILL_STORED partition=%d offset=%d\n", record.Partition, record.Offset)
		os.Exit(91) // No Kafka offset commit and no graceful client close.
	}
	if err := database.Apply(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, "INSERT INTO subscriptions (merchant_id,url,secret,created_at) VALUES (123456789,'http://sink','test',now()-interval '1 minute')")
	if err != nil {
		t.Fatal(err)
	}
	id := "00000000-0000-4000-8000-000000000091"
	now := time.Now().UTC().Format(time.RFC3339Nano)
	body := []byte(fmt.Sprintf(`{"paymentId":%q,"merchantId":123456789,"amount":100,"fee":2,"currency":"RUB","createdAt":%q,"capturedAt":%q}`, id, now, now))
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
			t.Fatal(err)
		}
		time.Sleep(time.Second)
	}
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^Test_Crash_After_Store_Before_Kafka_Commit$", "-test.v")
	child.Env = append(os.Environ(), "WEBHOOK_DRILL_CHILD=1")
	output, err := child.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 91 {
		t.Fatalf("child did not crash at boundary: %v %s", err, output)
	}
	t.Logf("child terminated without committing Kafka: %s", output)
	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics("payments.captured"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	fetch := client.PollRecords(ctx, 1)
	if errs := fetch.Errors(); len(errs) != 0 {
		t.Fatal(errs)
	}
	it := fetch.RecordIter()
	if it.Done() {
		t.Fatal("record not redelivered")
	}
	record := it.Next()
	if string(record.Value) != string(body) {
		t.Fatal("unexpected record after restart")
	}
	if record.Partition != 0 || record.Offset != 0 {
		t.Fatalf("unexpected redelivery partition=%d offset=%d", record.Partition, record.Offset)
	}
	if err := Store(ctx, dsn, record.Topic, record.Value); err != nil {
		t.Fatal(err)
	}
	if err := client.CommitRecords(ctx, record); err != nil {
		t.Fatal(err)
	}
	if got := client.CommittedOffsets()[record.Topic][record.Partition].Offset; got != record.Offset+1 {
		t.Fatalf("committed offset=%d, want %d", got, record.Offset+1)
	}
	var count int
	var eventID string
	if err := conn.QueryRow(ctx, "SELECT count(*), min(id) FROM deliveries WHERE payment_id=$1", id).Scan(&count, &eventID); err != nil {
		t.Fatal(err)
	}
	if count != 1 || eventID != "evt_"+id {
		t.Fatalf("count=%d id=%s", count, eventID)
	}
	t.Logf("redelivered partition=%d offset=%d; deliveries=%d Webhook-Id=%s", record.Partition, record.Offset, count, eventID)
}
