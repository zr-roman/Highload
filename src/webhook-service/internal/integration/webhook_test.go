// Package integration tests the webhook pipeline using disposable Kafka and PostgreSQL instances.
package integration

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
	"webhook-service/internal/delivery"
	"webhook-service/internal/inbox"
	"webhook-service/internal/subscriptions"
	"webhook-service/internal/testenv"
)

// This test publishes representative payment events; it does not start Payments.Api or Ledger.
func Test_Subscription_Receives_Signed_Final_Events(t *testing.T) {
	dsn, broker := os.Getenv("WEBHOOK_TEST_DATABASE_URL"), os.Getenv("WEBHOOK_TEST_KAFKA_BROKER")
	testenv.Require(t, "WEBHOOK_TEST_DATABASE_URL", "WEBHOOK_TEST_KAFKA_BROKER")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	schema := pgx.Identifier{fmt.Sprintf("webhook_e2e_%d", time.Now().UnixNano())}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE") }()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", strings.Trim(schema, `"`))
	u.RawQuery = q.Encode()
	db := u.String()
	if err := database.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	var secret atomic.Value
	secret.Store("")
	received := make(chan map[string]any, 10)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, e := io.ReadAll(r.Body)
		id, ts := r.Header.Get("Webhook-Id"), r.Header.Get("Webhook-Timestamp")
		mac := hmac.New(sha256.New, []byte(secret.Load().(string)))
		_, _ = mac.Write([]byte(id + "." + ts + "."))
		_, _ = mac.Write(body)
		sig := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
		if e != nil || !hmac.Equal([]byte(sig), []byte(r.Header.Get("Webhook-Signature"))) {
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}
		var event map[string]any
		if json.Unmarshal(body, &event) != nil || event["eventId"] != id {
			http.Error(w, "invalid event", http.StatusBadRequest)
			return
		}
		received <- event
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()
	policy := address.New([]string{receiver.URL})
	mux := http.NewServeMux()
	subscriptions.Register(mux, testPool(t, db), policy)
	api := httptest.NewServer(mux)
	defer api.Close()
	merchant := time.Now().UnixNano() % 1000000000000
	body, _ := json.Marshal(map[string]string{"url": receiver.URL})
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, fmt.Sprintf("%s/merchants/%d/webhook", api.URL, merchant), bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var subscription struct {
		Secret string `json:"secret"`
	}
	err = json.NewDecoder(resp.Body).Decode(&subscription)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusCreated || subscription.Secret == "" {
		t.Fatalf("subscription status=%d error=%v", resp.StatusCode, err)
	}
	secret.Store(subscription.Secret)

	producer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.AllowAutoTopicCreation())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	// Create both topics before joining; the test group starts at their current ends.
	for _, topic := range []string{"payments.captured", "payments.finalized"} {
		for {
			err = producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(`{}`)}).FirstErr()
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
		}
	}
	assigned := make(chan struct{}, 1)
	consumer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumerGroup(fmt.Sprintf("webhook-e2e-%d", time.Now().UnixNano())), kgo.ConsumeTopics("payments.captured", "payments.finalized"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.BlockRebalanceOnPoll(), kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, _ map[string][]int32) {
		select {
		case assigned <- struct{}{}:
		default:
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	work, stop := context.WithCancel(ctx)
	inboxDone := make(chan error, 1)
	go func() { inboxDone <- inbox.Run(work, consumer, db) }()
	runner := &delivery.Runner{DatabaseURL: db, Workers: 2, Clock: clock.System{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), AddressPolicy: policy, Client: delivery.NewSecureClient(policy)}
	deliveryDone := make(chan struct{})
	go func() { runner.Run(work); close(deliveryDone) }()
	defer func() {
		stop()
		<-deliveryDone
		// A stop is not an error: Run returns one only if reading or storing really failed.
		if err := <-inboxDone; err != nil {
			t.Errorf("inbox: %v", err)
		}
		consumer.Close()
	}()
	select {
	case <-assigned:
	case <-ctx.Done():
		t.Fatal("consumer assignment timed out")
	}
	want := map[string]string{}
	all := map[string]string{}
	for i, status := range []string{"captured", "declined", "voided"} {
		id := fmt.Sprintf("%08x-0000-4000-8000-%012d", uint32(merchant), i+1)
		stamp := time.Now().UTC().Format(time.RFC3339Nano)
		event := map[string]any{"paymentId": id, "merchantId": merchant, "amount": 1000, "fee": 20, "currency": "RUB", "createdAt": stamp, "status": status, "capturedAt": stamp, "finalizedAt": stamp}
		data, _ := json.Marshal(event)
		topic := "payments.finalized"
		if status == "captured" {
			topic = "payments.captured"
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: data}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		want["evt_"+id] = "payment." + status
		all["evt_"+id] = "payment." + status
	}
	for len(want) > 0 {
		select {
		case event := <-received:
			id, _ := event["eventId"].(string)
			if event["type"] != all[id] || all[id] == "" {
				t.Fatalf("unexpected event %v", event)
			}
			delete(want, id)
		case <-ctx.Done():
			t.Fatalf("events not delivered: %v", want)
		}
	}
	for {
		var count int
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=$1 AND status='delivered' AND last_http_status=204", merchant).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == 3 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("delivered rows=%d", count)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
