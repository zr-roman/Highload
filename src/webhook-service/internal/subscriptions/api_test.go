package subscriptions

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/address"
	"webhook-service/internal/database"
	"webhook-service/internal/delivery"
	"webhook-service/internal/inbox"
)

func TestSubscriptionAPI(t *testing.T) {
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
	schema := fmt.Sprintf("subscriptions_test_%d", time.Now().UnixNano())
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
	mux := http.NewServeMux()
	pool := testPool(t, db)
	Register(mux, pool, address.New([]string{"http://webhook-sink:5600/webhook"}))
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	notFound := call("GET", "/merchants/999/webhook", "")
	var missing struct {
		Error string `json:"error"`
	}
	if notFound.Code != 404 || notFound.Header().Get("Content-Type") != "application/json" || json.Unmarshal(notFound.Body.Bytes(), &missing) != nil || missing.Error != "subscription not found" {
		t.Fatalf("missing subscription: %d %s", notFound.Code, notFound.Body.String())
	}
	w := call("PUT", "/merchants/42/webhook", `{"url":"http://169.254.169.254/"}`)
	if w.Code != 400 {
		t.Fatalf("metadata IP accepted: %d", w.Code)
	}
	w = call("PUT", "/merchants/42/webhook", `{"url":"http://8.8.8.8/webhook"}`)
	if w.Code != 400 {
		t.Fatalf("public HTTP accepted: %d %s", w.Code, w.Body.String())
	}
	w = call("PUT", "/merchants/42/webhook", `{"url":"http://webhook-sink:5600/webhook"}`)
	if w.Code != 201 || !strings.Contains(w.Body.String(), "whsec_") {
		t.Fatalf("create %d %s", w.Code, w.Body.String())
	}
	conditional := httptest.NewRequest("PUT", "/merchants/42/webhook", strings.NewReader(`{"url":"http://webhook-sink:5600/webhook"}`))
	conditional.Header.Set("If-None-Match", "*")
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, conditional)
	if w.Code != http.StatusPreconditionFailed {
		t.Fatalf("conditional creation overwrote an existing subscription: %d %s", w.Code, w.Body.String())
	}
	w = call("GET", "/merchants/42/webhook", "")
	if w.Code != 200 || strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), "whsec_") {
		t.Fatalf("get leaked secret: %d %s", w.Code, w.Body.String())
	}
	w = call("PUT", "/merchants/42/webhook", `{"url":"http://webhook-sink:5600/webhook"}`)
	if w.Code != 200 || strings.Contains(w.Body.String(), "secret") {
		t.Fatalf("update leaked secret: %d %s", w.Code, w.Body.String())
	}
	conn, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	_, err = conn.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret) VALUES (43,'http://other','secret');
	 INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,lease_until) VALUES
	 ('pending','00000000-0000-4000-8000-000000000001',42,'payment.captured','x','pending',NULL),
	 ('flight','00000000-0000-4000-8000-000000000002',42,'payment.captured','x','in_flight',now()+interval '1 minute'),
	 ('sent','00000000-0000-4000-8000-000000000003',42,'payment.captured','x','delivered',NULL),
	 ('dead','00000000-0000-4000-8000-000000000004',42,'payment.captured','x','dead',NULL),
	 ('other','00000000-0000-4000-8000-000000000005',43,'payment.captured','x','pending',NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	w = call("DELETE", "/merchants/42/webhook", "")
	if w.Code != 204 {
		t.Fatalf("delete: %d", w.Code)
	}
	w = call("GET", "/merchants/42/webhook", "")
	if !strings.Contains(w.Body.String(), `"enabled":false`) {
		t.Fatalf("not disabled: %s", w.Body.String())
	}
	var dead, valid, unchanged int
	if err = conn.QueryRow(ctx, `SELECT count(*) FILTER (WHERE id IN ('pending','flight') AND status='dead' AND last_error='subscription_disabled' AND lease_until IS NULL),count(*) FILTER (WHERE id='sent' AND status='delivered'),count(*) FILTER (WHERE id='other' AND status='pending') FROM deliveries`).Scan(&dead, &valid, &unchanged); err != nil || dead != 2 || valid != 1 || unchanged != 1 {
		t.Fatalf("disable results dead=%d delivered=%d other=%d err=%v", dead, valid, unchanged, err)
	}
	delivery.RegisterAPI(mux, pool)
	w = call("POST", "/merchants/42/webhook-deliveries/pending/replay", "")
	if w.Code != 409 {
		t.Fatalf("disabled replay: %d %s", w.Code, w.Body.String())
	}
	var conflict struct {
		Error string `json:"error"`
	}
	if w.Header().Get("Content-Type") != "application/json" || json.Unmarshal(w.Body.Bytes(), &conflict) != nil || conflict.Error != "subscription is disabled" {
		t.Fatalf("unexpected conflict body: %s", w.Body.String())
	}
	// An event consumed while disabled is skipped and is not recreated on re-enable.
	body := fmt.Sprintf(`{"paymentId":"00000000-0000-4000-8000-000000000006","merchantId":42,"amount":100,"fee":2,"currency":"RUB","createdAt":%q,"capturedAt":%q}`, time.Now().UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano))
	if err = inbox.Store(ctx, db, "payments.captured", []byte(body)); err != nil {
		t.Fatal(err)
	}
	w = call("PUT", "/merchants/42/webhook", `{"url":"http://webhook-sink:5600/webhook"}`)
	if w.Code != 200 {
		t.Fatalf("reenable %d", w.Code)
	}
	var missed int
	if err = conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE payment_id='00000000-0000-4000-8000-000000000006'").Scan(&missed); err != nil || missed != 0 {
		t.Fatalf("unexpected historical delivery=%d err=%v", missed, err)
	}
	w = call("POST", "/merchants/42/webhook-deliveries/pending/replay", "")
	if w.Code != 204 {
		t.Fatalf("enabled replay: %d %s", w.Code, w.Body.String())
	}
	// Race an incoming event with the uncommitted disable transaction: it must wait and then observe disabled.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = database.LockDeliveryQueue(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if ok, e := database.DisableSubscription(ctx, tx, 42, nil); e != nil || !ok {
		t.Fatalf("disable: %t %v", ok, e)
	}
	raceBody := strings.Replace(body, "00000000-0000-4000-8000-000000000006", "00000000-0000-4000-8000-000000000007", 1)
	done := make(chan error, 1)
	go func() { done <- inbox.Store(ctx, db, "payments.captured", []byte(raceBody)) }()
	select {
	case err := <-done:
		t.Fatalf("event did not wait for disable: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("event remained blocked")
	}
	if err = conn.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE payment_id='00000000-0000-4000-8000-000000000007'").Scan(&missed); err != nil || missed != 0 {
		t.Fatalf("event inserted during disable: %d %v", missed, err)
	}
}
