package delivery

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
	"webhook-service/internal/signature"
	"webhook-service/internal/subscriptions"
)

func Test_Changed_Address_Retries_Stale_410(t *testing.T) {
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
	schema := fmt.Sprintf("address_change_%d", time.Now().UnixNano())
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
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	started, release := make(chan struct{}), make(chan struct{})
	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusGone)
	}))
	defer old.Close()
	var deliveredID string
	newReceiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, readErr := io.ReadAll(req.Body)
		if readErr != nil {
			t.Error(readErr)
		}
		deliveredID = req.Header.Get("Webhook-Id")
		if err := signature.Verify("secret", deliveredID, req.Header.Get("Webhook-Timestamp"), req.Header.Get("Webhook-Signature"), body, time.Now()); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer newReceiver.Close()
	if _, err = conn.Exec(ctx, `INSERT INTO subscriptions(merchant_id,url,secret) VALUES (1,$1,'secret')`, old.URL); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(ctx, `INSERT INTO deliveries(id,payment_id,merchant_id,type,body) VALUES ('evt_test','00000000-0000-4000-8000-000000000001',1,'payment.captured','{}')`); err != nil {
		t.Fatal(err)
	}
	policy := address.New([]string{old.URL, newReceiver.URL})
	runner := &Runner{DatabaseURL: db, Clock: clock.System{}, AddressPolicy: policy, Client: NewClient()}
	defer func() {
		if runner.pool != nil {
			runner.pool.Close()
		}
	}()
	first, err := runner.claim(ctx)
	if err != nil || first == nil {
		t.Fatalf("claim: %v", err)
	}
	type result struct {
		code int
		err  error
	}
	resultCh := make(chan result, 1)
	go func() { code, _, sendErr := runner.send(ctx, first); resultCh <- result{code, sendErr} }()
	select {
	case <-started:
	case <-ctx.Done():
		close(release)
		t.Fatal(ctx.Err())
	}
	mux := http.NewServeMux()
	subscriptions.Register(mux, testPool(t, db), policy)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/merchants/1/webhook", strings.NewReader(fmt.Sprintf(`{"url":%q}`, newReceiver.URL))))
	close(release)
	if w.Code != http.StatusOK {
		t.Fatalf("change subscription: %d %s", w.Code, w.Body.String())
	}
	got := <-resultCh
	if got.code != http.StatusGone || got.err == nil {
		t.Fatalf("old response: %+v", got)
	}
	if err = runner.finish(ctx, first, got.code, got.err); err != nil {
		t.Fatal(err)
	}
	var status, currentURL string
	var enabled bool
	var attempts int
	if err = conn.QueryRow(ctx, `SELECT d.status,d.attempts,s.url,s.enabled FROM deliveries d JOIN subscriptions s USING(merchant_id) WHERE d.id='evt_test'`).Scan(&status, &attempts, &currentURL, &enabled); err != nil || status != "pending" || attempts != 1 || !enabled || currentURL != newReceiver.URL {
		t.Fatalf("status=%s attempts=%d url=%s enabled=%v err=%v", status, attempts, currentURL, enabled, err)
	}
	second, err := runner.claim(ctx)
	if err != nil || second == nil || second.id != first.id || second.url != newReceiver.URL {
		t.Fatalf("new claim=%+v err=%v", second, err)
	}
	code, _, err := runner.send(ctx, second)
	if err != nil || code != http.StatusNoContent || deliveredID != first.id {
		t.Fatalf("new delivery: status=%d id=%s err=%v", code, deliveredID, err)
	}
	if err = runner.finish(ctx, second, code, nil); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, "SELECT status FROM deliveries WHERE id='evt_test'").Scan(&status); err != nil || status != "delivered" {
		t.Fatalf("status=%s err=%v", status, err)
	}
	// A policy rejection of the previous URL must not strand work after an address change either.
	if _, err = conn.Exec(ctx, "UPDATE deliveries SET status='pending',next_attempt_at=now() WHERE id='evt_test'"); err != nil {
		t.Fatal(err)
	}
	stale, err := runner.claim(ctx)
	if err != nil || stale == nil {
		t.Fatalf("claim: %v", err)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/merchants/1/webhook", strings.NewReader(fmt.Sprintf(`{"url":%q}`, old.URL))))
	if w.Code != http.StatusOK {
		t.Fatalf("change address: %d", w.Code)
	}
	if err = runner.finish(ctx, stale, 0, address.ErrBlockedAddress); err != nil {
		t.Fatal(err)
	}
	if err = conn.QueryRow(ctx, `SELECT d.status,s.enabled FROM deliveries d JOIN subscriptions s USING(merchant_id) WHERE d.id='evt_test'`).Scan(&status, &enabled); err != nil || status != "pending" || !enabled {
		t.Fatalf("stale address status=%s enabled=%v err=%v", status, enabled, err)
	}
}
