package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"webhook-service/internal/testenv"
)

func Test_Readiness_Checks_Consumer_Database_And_Kafka(t *testing.T) {
	state := &consumerHealth{}
	pingOK := func(context.Context) error { return nil }
	check := &readiness{consumer: state, databasePing: pingOK, kafkaPing: pingOK, work: context.Background()}
	assert := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		handlerWithPolicy(nil, nil, check).ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		if w.Code != want {
			t.Fatalf("readiness=%d want=%d body=%q", w.Code, want, w.Body.String())
		}
	}
	assert(http.StatusServiceUnavailable)
	state.heartbeat()
	assert(http.StatusOK)
	check.databasePing = func(context.Context) error { return errors.New("unavailable") }
	assert(http.StatusServiceUnavailable)
	check.databasePing = pingOK
	check.kafkaPing = func(context.Context) error { return errors.New("unavailable") }
	assert(http.StatusServiceUnavailable)
	check.kafkaPing = pingOK
	state.last.Store(time.Now().Add(-consumerHeartbeatLimit - time.Second).UnixNano())
	assert(http.StatusServiceUnavailable)
	state.heartbeat()
	assert(http.StatusOK)
	state.stop()
	assert(http.StatusServiceUnavailable)
	state.heartbeat()
	work, cancel := context.WithCancel(context.Background())
	cancel()
	check.work = work
	assert(http.StatusServiceUnavailable)
	w := httptest.NewRecorder()
	handlerWithPolicy(nil, nil, check).ServeHTTP(w, httptest.NewRequest("GET", "/healthz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("liveness depends on readiness: %d", w.Code)
	}
}

func Test_Readiness_With_Postgres_And_Kafka(t *testing.T) {
	db, broker := os.Getenv("WEBHOOK_TEST_DATABASE_URL"), os.Getenv("WEBHOOK_TEST_KAFKA_BROKER")
	testenv.Require(t, "WEBHOOK_TEST_DATABASE_URL", "WEBHOOK_TEST_KAFKA_BROKER")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	state := &consumerHealth{}
	state.heartbeat()
	check := &readiness{consumer: state, databasePing: pool.Ping, kafkaPing: client.Ping, work: ctx}
	w := httptest.NewRecorder()
	check.serveHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("live dependencies status=%d", w.Code)
	}
	client.Close()
	w = httptest.NewRecorder()
	check.serveHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("closed Kafka client status=%d", w.Code)
	}
}

func Test_Readiness_Timeout_Is_Bounded(t *testing.T) {
	state := &consumerHealth{}
	state.heartbeat()
	check := &readiness{consumer: state, work: context.Background(), databasePing: func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, kafkaPing: func(context.Context) error { t.Error("Kafka should not be checked"); return nil }}
	w := httptest.NewRecorder()
	start := time.Now()
	check.serveHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != http.StatusServiceUnavailable || time.Since(start) > 2*time.Second {
		t.Fatalf("readiness=%d elapsed=%s", w.Code, time.Since(start))
	}
}
