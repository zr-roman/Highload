package delivery

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
	"webhook-service/internal/signature"
)

func TestSendSignsAndRejectsRedirects(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var forwarded atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { forwarded.Store(true); w.WriteHeader(204) }))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		if err := signature.Verify("secret", req.Header.Get("Webhook-Id"), req.Header.Get("Webhook-Timestamp"), req.Header.Get("Webhook-Signature"), body, now); err != nil {
			t.Errorf("signature: %v", err)
		}
		http.Redirect(w, req, target.URL, http.StatusFound)
	}))
	defer server.Close()
	r := Runner{AllowedURLs: []string{server.URL}, Clock: clock.NewFake(now), Client: NewClient()}
	code, err := r.send(context.Background(), &task{id: "evt_test", url: server.URL, secret: "secret", body: []byte(`{"ok":true}`)})
	if err == nil || code != 302 || forwarded.Load() {
		t.Fatalf("code=%d error=%v followed=%v", code, err, forwarded.Load())
	}
}

func TestHangingReceiverDoesNotDelayOthers(t *testing.T) {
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
	defer admin.Close(context.Background())
	schema := fmt.Sprintf("delivery_test_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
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
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(204)
	}))
	defer hang.Close()
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	defer fast.Close()
	for _, s := range []struct {
		id  int
		url string
	}{{1, hang.URL}, {2, fast.URL}} {
		if _, err = conn.Exec(ctx, "INSERT INTO subscriptions (merchant_id,url,secret) VALUES ($1,$2,'secret')", s.id, s.url); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 6; i++ {
		merchant := 1
		if i == 6 {
			merchant = 2
		}
		_, err = conn.Exec(ctx, "INSERT INTO deliveries (id,payment_id,merchant_id,type,body) VALUES ($1,$2::uuid,$3,'payment.captured',$4)", fmt.Sprintf("evt_%d", i), fmt.Sprintf("00000000-0000-4000-8000-%012d", i), merchant, []byte(`{}`))
		if err != nil {
			t.Fatal(err)
		}
	}
	r := Runner{DatabaseURL: db, AllowedURLs: []string{hang.URL, fast.URL}, Clock: clock.System{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Client: NewClient()}
	workCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { r.Run(workCtx); close(done) }()
	defer func() {
		if stop != nil {
			stop()
			close(release)
			<-done
		}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("hanging receiver not started")
	}
	for {
		var status string
		err = conn.QueryRow(ctx, "SELECT status FROM deliveries WHERE id='evt_6'").Scan(&status)
		if err != nil {
			t.Fatal(err)
		}
		if status == "delivered" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("fast receiver blocked")
		case <-time.After(50 * time.Millisecond):
		}
	}
	var inflight int
	if err = conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=1 AND status='in_flight'").Scan(&inflight); err != nil || inflight != 1 {
		t.Fatalf("in flight=%d err=%v", inflight, err)
	}
	stop()
	close(release)
	<-done
	stop = nil
	if _, err = conn.Exec(ctx, "UPDATE deliveries SET status='delivered' WHERE merchant_id=1 AND id<>'evt_1'; UPDATE deliveries SET status='in_flight',lease_until=now()-interval '1 second' WHERE id='evt_1'"); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := r.claim(ctx)
	if err != nil || reclaimed == nil || reclaimed.id != "evt_1" {
		t.Fatalf("expired lease was not reclaimed: %+v %v", reclaimed, err)
	}
	stale := *reclaimed
	stale.lease = stale.lease.Add(-time.Second)
	if err = r.finish(ctx, &stale, 204, nil); err != nil {
		t.Fatal(err)
	}
	var status string
	if err = conn.QueryRow(ctx, "SELECT status FROM deliveries WHERE id='evt_1'").Scan(&status); err != nil || status != "in_flight" {
		t.Fatalf("stale completion changed delivery: %s %v", status, err)
	}
	if err = r.finish(ctx, reclaimed, 204, nil); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT status FROM deliveries WHERE id='evt_1'").Scan(&status); err != nil || status != "delivered" {
		t.Fatalf("completion: %s %v", status, err)
	}
}
