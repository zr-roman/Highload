package delivery

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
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
	"webhook-service/internal/address"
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
	r := Runner{AddressPolicy: address.New([]string{server.URL}), Clock: clock.NewFake(now), Client: NewClient()}
	code, _, err := r.send(context.Background(), &task{id: "evt_test", url: server.URL, secret: "secret", body: []byte(`{"ok":true}`)})
	if err == nil || code != 302 || forwarded.Load() {
		t.Fatalf("code=%d error=%v followed=%v", code, err, forwarded.Load())
	}
}

func TestSecureClientAllowsOnlyExplicitTestReceiver(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer server.Close()
	policy := address.New([]string{server.URL})
	r := Runner{AddressPolicy: policy, Clock: clock.System{}, Client: NewSecureClient(policy)}
	code, _, err := r.send(context.Background(), &task{id: "evt_test", url: server.URL, secret: "secret", body: []byte(`{}`)})
	if err != nil || code != 204 {
		t.Fatalf("allowed receiver: status %d error %v", code, err)
	}
	_, _, err = r.send(context.Background(), &task{id: "evt_test", url: server.URL + "/other", secret: "secret", body: []byte(`{}`)})
	if err == nil {
		t.Fatal("unlisted private receiver path accepted")
	}
}

func Test_HTTPS_Validation_And_Receiver_Certificate(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer server.Close()
	policy := address.New([]string{server.URL})
	r := Runner{AddressPolicy: policy, Clock: clock.System{}, Client: NewSecureClient(policy)}
	task := &task{id: "evt_tls", url: server.URL, secret: "secret", body: []byte(`{}`)}
	if _, _, err := r.send(context.Background(), task); err == nil {
		t.Fatal("untrusted TLS certificate accepted")
	}
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	r.Client.Transport.(*http.Transport).TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	if status, _, err := r.send(context.Background(), task); err != nil || status != http.StatusNoContent {
		t.Fatalf("trusted TLS status=%d err=%v", status, err)
	}
	task.url = "http://8.8.8.8/webhook"
	if _, _, err := r.send(context.Background(), task); !errors.Is(err, address.ErrInvalidAddress) {
		t.Fatalf("public HTTP accepted: %v", err)
	}
}

func Test_A_Hanging_Receiver_Does_Not_Delay_Deliveries_To_The_Others(t *testing.T) {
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
	schema := fmt.Sprintf("delivery_test_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
	}()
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
	defer func() { _ = conn.Close(context.Background()) }()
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
	r := Runner{DatabaseURL: db, AddressPolicy: address.New([]string{hang.URL, fast.URL}), Clock: clock.System{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Client: NewClient()}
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
	two := &Runner{DatabaseURL: db, PerURL: 2, Lease: 45 * time.Second}
	extra, err := two.claim(ctx)
	if err != nil || extra == nil || extra.url != hang.URL || time.Until(extra.lease) < 35*time.Second {
		t.Fatalf("configured URL limit or lease not applied: %+v %v", extra, err)
	}
	if _, err = conn.Exec(ctx, "UPDATE deliveries SET status='pending',lease_until=NULL WHERE id=$1", extra.id); err != nil {
		t.Fatal(err)
	}
	two.pool.Close()
	stop()
	close(release)
	<-done
	stop = nil
	var stoppedStatus string
	if err = conn.QueryRow(ctx, "SELECT status FROM deliveries WHERE id='evt_1'").Scan(&stoppedStatus); err != nil || stoppedStatus != "delivered" {
		t.Fatalf("in-flight result was not saved on shutdown: %s %v", stoppedStatus, err)
	}
	r = Runner{DatabaseURL: db, AddressPolicy: address.New([]string{hang.URL, fast.URL}), Clock: clock.System{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Client: NewClient()}
	defer func() {
		if r.pool != nil {
			r.pool.Close()
		}
	}()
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
	// Eighth failed attempt becomes dead; replay must only affect the requested merchant.
	if _, err = conn.Exec(ctx, "UPDATE deliveries SET status='in_flight',attempts=7,lease_until=now()+interval '30 seconds' WHERE id='evt_1' RETURNING lease_until"); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT lease_until FROM deliveries WHERE id='evt_1'").Scan(&reclaimed.lease); err != nil {
		t.Fatal(err)
	}
	reclaimed.attempts = 7
	r.Policy = DefaultPolicy()
	if err = r.finishWithRetry(ctx, reclaimed, 503, "10", fmt.Errorf("failed")); err != nil {
		t.Fatal(err)
	}
	var lastError *string
	if err = conn.QueryRow(ctx, "SELECT status,last_error FROM deliveries WHERE id='evt_1'").Scan(&status, &lastError); err != nil || status != "dead" || lastError == nil || *lastError != "http_5xx" {
		t.Fatalf("DLQ: %s error class=%v database error=%v", status, lastError, err)
	}
	if _, err = conn.Exec(ctx, "UPDATE deliveries SET status='pending',next_attempt_at=CASE WHEN id='evt_2' THEN now()+interval '1 hour' ELSE now() END WHERE id IN ('evt_2','evt_6')"); err != nil {
		t.Fatal(err)
	}
	other, err := r.claim(ctx)
	if err != nil || other == nil || other.id != "evt_6" {
		t.Fatalf("failed to claim the other receiver: %+v %v", other, err)
	}
	if err = r.finish(ctx, other, 204, nil); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterAPI(mux, testPool(t, db))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/merchants/1/webhook-deliveries?status=dead", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "evt_1") {
		t.Fatalf("DLQ list %d %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/merchants/2/webhook-deliveries/evt_1/replay", nil))
	if w.Code != 404 {
		t.Fatalf("wrong merchant replay %d", w.Code)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/merchants/1/webhook-deliveries/evt_1/replay", nil))
	if w.Code != 204 {
		t.Fatalf("replay %d %s", w.Code, w.Body.String())
	}
	var attempts int
	if err = conn.QueryRow(ctx, "SELECT status,attempts FROM deliveries WHERE id='evt_1'").Scan(&status, &attempts); err != nil || status != "pending" || attempts != 0 {
		t.Fatalf("replay %s attempts=%d err=%v", status, attempts, err)
	}
	if err = conn.QueryRow(ctx, "UPDATE deliveries SET status='in_flight',lease_until=now()+interval '30 seconds' WHERE id='evt_1' RETURNING lease_until").Scan(&reclaimed.lease); err != nil {
		t.Fatal(err)
	}
	var oldLease time.Time
	if err = conn.QueryRow(ctx, `INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,lease_until) VALUES ('flight410','00000000-0000-4000-8000-000000000099',1,'payment.captured','x','in_flight',now()+interval '30 seconds') RETURNING lease_until`).Scan(&oldLease); err != nil {
		t.Fatal(err)
	}
	reclaimed.attempts = 0
	if err = r.finishWithRetry(ctx, reclaimed, 410, "", fmt.Errorf("gone")); err != nil {
		t.Fatal(err)
	}
	var enabled bool
	if err = conn.QueryRow(ctx, "SELECT d.status,s.enabled FROM deliveries d JOIN subscriptions s USING (merchant_id) WHERE d.id='evt_1'").Scan(&status, &enabled); err != nil || status != "dead" || enabled {
		t.Fatalf("410 status=%s enabled=%v err=%v", status, enabled, err)
	}
	var disabledCount int
	if err = conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE id IN ('evt_2','flight410') AND status='dead' AND last_error='subscription_disabled' AND lease_until IS NULL").Scan(&disabledCount); err != nil || disabledCount != 2 {
		t.Fatalf("410 stranded work count=%d err=%v", disabledCount, err)
	}
	if err = r.finish(ctx, &task{id: "flight410", url: hang.URL, lease: oldLease}, 204, nil); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT status FROM deliveries WHERE id='flight410'").Scan(&status); err != nil || status != "dead" {
		t.Fatalf("stale completion after disable: %s %v", status, err)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/merchants/1/webhook-deliveries/evt_2/replay", nil))
	if w.Code != 409 {
		t.Fatalf("disabled replay should be conflict: %d", w.Code)
	}
	if err = conn.QueryRow(ctx, "UPDATE deliveries SET status='in_flight',lease_until=now()+interval '30 seconds' WHERE id='evt_6' RETURNING lease_until").Scan(&other.lease); err != nil {
		t.Fatal(err)
	}
	if err = r.finishWithRetry(ctx, other, 0, "", fmt.Errorf("private URL and secret: %w", address.ErrBlockedAddress)); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT status,last_error FROM deliveries WHERE id='evt_6'").Scan(&status, &lastError); err != nil || status != "dead" || lastError == nil || *lastError != "blocked_address" {
		t.Fatalf("error classification status=%s last_error=%v db=%v", status, lastError, err)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/merchants/2/webhook-deliveries/evt_6/replay", nil))
	if w.Code != http.StatusNoContent {
		t.Fatalf("blocked address replay: %d %s", w.Code, w.Body.String())
	}
	if err = conn.QueryRow(ctx, "UPDATE deliveries SET status='in_flight',lease_until=now()+interval '30 seconds' WHERE id='evt_6' RETURNING lease_until").Scan(&other.lease); err != nil {
		t.Fatal(err)
	}
	if err = r.finish(ctx, other, 204, nil); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT status,last_error FROM deliveries WHERE id='evt_6'").Scan(&status, &lastError); err != nil || status != "delivered" || lastError != nil {
		t.Fatalf("replayed delivery status=%s last_error=%v db=%v", status, lastError, err)
	}
	if err = conn.QueryRow(ctx, "UPDATE deliveries SET status='in_flight',lease_until=now()+interval '30 seconds' WHERE id='evt_6' RETURNING lease_until").Scan(&other.lease); err != nil {
		t.Fatal(err)
	}
	if err = r.finish(ctx, other, 0, fmt.Errorf("wrapped: %w", address.ErrInvalidAddress)); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT status,last_error FROM deliveries WHERE id='evt_6'").Scan(&status, &lastError); err != nil || status != "dead" || lastError == nil || *lastError != "invalid_address" {
		t.Fatalf("invalid address status=%s error=%v db=%v", status, lastError, err)
	}
	if err = conn.QueryRow(ctx, "UPDATE deliveries SET status='in_flight',lease_until=now()+interval '30 seconds' WHERE id='evt_6' RETURNING lease_until").Scan(&other.lease); err != nil {
		t.Fatal(err)
	}
	if err = r.finish(ctx, other, 0, address.ErrDNS); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT status,last_error FROM deliveries WHERE id='evt_6'").Scan(&status, &lastError); err != nil || status != "pending" || lastError == nil || *lastError != "dns" {
		t.Fatalf("DNS failure status=%s error=%v db=%v", status, lastError, err)
	}
}
