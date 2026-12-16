package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/address"
	"webhook-service/internal/database"
	"webhook-service/internal/delivery"
	"webhook-service/internal/metrics"
	"webhook-service/internal/subscriptions"
)

func Test_API_And_Metrics_Share_Bounded_Pool(t *testing.T) {
	base := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("WEBHOOK_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	schema := fmt.Sprintf("api_pool_%d", time.Now().UnixNano())
	ident := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+ident); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(context.Background(), "DROP SCHEMA "+ident+" CASCADE") }()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	if err = database.Apply(ctx, u.String()); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	mux := http.NewServeMux()
	subscriptions.Register(mux, pool, address.New(nil))
	delivery.RegisterAPI(mux, pool)
	metric := (&metrics.Registry{}).Handler(pool)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/merchants/1/webhook", nil).WithContext(canceled))
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("exhausted API status=%d", w.Code)
	}
	w = httptest.NewRecorder()
	metric.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil).WithContext(canceled))
	if !strings.Contains(w.Body.String(), "webhook_queue_scrape_success 0") {
		t.Errorf("exhausted metrics: %s", w.Body.String())
	}
	conn.Release()
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest("GET", "/merchants/1/webhook", nil).WithContext(ctx))
			if w.Code != http.StatusNotFound {
				t.Errorf("API status=%d", w.Code)
			}
			w = httptest.NewRecorder()
			metric.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil).WithContext(ctx))
			if !strings.Contains(w.Body.String(), "webhook_queue_scrape_success 1") {
				t.Errorf("metrics: %s", w.Body.String())
			}
		}()
	}
	wg.Wait()
	if n := pool.Stat().TotalConns(); n > 1 {
		t.Fatalf("pool opened %d connections", n)
	}
	if _, err = pool.Exec(ctx, "DROP TABLE deliveries"); err != nil {
		t.Fatal(err)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/merchants/1/webhook-deliveries?status=dead", nil))
	var failure struct {
		Error string `json:"error"`
	}
	if w.Code != 500 || w.Header().Get("Content-Type") != "application/json" || json.Unmarshal(w.Body.Bytes(), &failure) != nil || failure.Error != "query failed" {
		t.Fatalf("query failure: %d %s", w.Code, w.Body.String())
	}
}
