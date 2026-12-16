package metrics

import (
	"context"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/database"
)

func TestCountersAndUnavailableDatabase(t *testing.T) {
	r := &Registry{}
	r.Observe(200*time.Millisecond, true)
	r.Observe(2*time.Second, false)
	r.WriteError()
	r.InvalidEvent()
	w := httptest.NewRecorder()
	r.Handler(testPool(t, "postgres://127.0.0.1:1/no?connect_timeout=1")).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, want := range []string{`webhook_delivery_attempts_total{result="success"} 1`, `webhook_delivery_attempts_total{result="error"} 1`, `webhook_delivery_duration_seconds_bucket{le="0.5"} 1`, `webhook_delivery_duration_seconds_count 2`, `webhook_delivery_result_write_errors_total 1`, `webhook_inbox_invalid_events_total 1`, `webhook_queue_scrape_success 0`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("missing %s", want)
		}
	}
	if strings.Contains(w.Body.String(), "webhook_queue_deliveries{") {
		t.Fatal("unavailable database reported queue values")
	}
	if strings.Contains(w.Body.String(), "webhook_queue_oldest_overdue_seconds ") {
		t.Fatal("unavailable database reported overdue value")
	}
}

func TestQueueMetrics(t *testing.T) {
	base := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("WEBHOOK_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	schema := fmt.Sprintf("metrics_test_%d", time.Now().UnixNano())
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
	db := u.String()
	if err = database.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	c, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	_, err = c.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret,enabled) VALUES (1,'http://one','s',true),(2,'http://two','s',false);
	INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,created_at) VALUES
	('a','00000000-0000-4000-8000-000000000001',1,'payment.captured','x','pending',now()-interval '10 minutes'),
	('b','00000000-0000-4000-8000-000000000002',2,'payment.captured','x','pending',now()-interval '1 hour'),
	('c','00000000-0000-4000-8000-000000000003',1,'payment.captured','x','dead',now());`)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	pool := testPool(t, db)
	(&Registry{}).Handler(pool).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	for _, want := range []string{`webhook_queue_scrape_success 1`, `webhook_queue_deliveries{status="pending"} 1`, `webhook_queue_deliveries{status="disabled"} 1`, `webhook_queue_deliveries{status="dead"} 1`} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %s in %s", want, body)
		}
	}
	readOverdue := func() float64 {
		t.Helper()
		w := httptest.NewRecorder()
		(&Registry{}).Handler(pool).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		for _, line := range strings.Split(w.Body.String(), "\n") {
			if strings.HasPrefix(line, "webhook_queue_oldest_overdue_seconds ") {
				n, err := strconv.ParseFloat(strings.TrimPrefix(line, "webhook_queue_oldest_overdue_seconds "), 64)
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
		}
		t.Fatalf("overdue metric missing: %s", w.Body.String())
		return 0
	}
	// Old events scheduled for the future and active leases are not overdue; disabled subscriptions are excluded.
	_, err = c.Exec(ctx, `UPDATE deliveries SET next_attempt_at=now()+interval '1 hour' WHERE id='a';
	INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,created_at,lease_until) VALUES
	('active','00000000-0000-4000-8000-000000000004',1,'payment.captured','x','in_flight',now()-interval '2 hours',now()+interval '1 minute'),
	('disabled-expired','00000000-0000-4000-8000-000000000005',2,'payment.captured','x','in_flight',now()-interval '3 hours',now()-interval '1 hour');`)
	if err != nil {
		t.Fatal(err)
	}
	if age := readOverdue(); age != 0 {
		t.Fatalf("future retries or disabled deliveries counted as overdue: %g", age)
	}
	if _, err = c.Exec(ctx, "UPDATE deliveries SET next_attempt_at=now()-interval '2 minutes' WHERE id='a'"); err != nil {
		t.Fatal(err)
	}
	if age := readOverdue(); age < 119 || age > 150 {
		t.Fatalf("pending overdue should be about 120s, got %g", age)
	}
	if _, err = c.Exec(ctx, "UPDATE deliveries SET lease_until=now()-interval '8 minutes' WHERE id='active'"); err != nil {
		t.Fatal(err)
	}
	if age := readOverdue(); age < 479 || age > 510 {
		t.Fatalf("expired lease should be about 480s, got %g", age)
	}
	if _, err = c.Exec(ctx, "UPDATE deliveries SET next_attempt_at=now()+interval '1 hour' WHERE id='a'"); err != nil {
		t.Fatal(err)
	}
	if age := readOverdue(); age < 479 || age > 510 {
		t.Fatalf("expired lease without due pending should count, got %g", age)
	}
	if _, err = c.Exec(ctx, "UPDATE deliveries SET lease_until=now()+interval '1 minute' WHERE id='active'"); err != nil {
		t.Fatal(err)
	}
	if age := readOverdue(); age != 0 {
		t.Fatalf("all enabled deliveries are scheduled for future, got %g", age)
	}
	// Verify the real scrape query avoids scanning a large delivered history.
	if _, err = c.Exec(ctx, `INSERT INTO deliveries(id,payment_id,merchant_id,type,body,status)
	 SELECT 'delivered-'||n, md5('metric-'||n)::uuid, 1, 'payment.captured', 'x', 'delivered'
	 FROM generate_series(1,10000) n; ANALYZE deliveries`); err != nil {
		t.Fatal(err)
	}
	rows, err := c.Query(ctx, "EXPLAIN (ANALYZE, FORMAT TEXT) "+queueQuery)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plan.String(), "Seq Scan on deliveries") || !strings.Contains(plan.String(), "Index") {
		t.Fatalf("queue query did not use partial indexes:\n%s", plan.String())
	}
}
