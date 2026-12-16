package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
	"webhook-service/internal/signature"
	"webhook-service/internal/subscriptions"
)

func criteriaDB(t *testing.T) (context.Context, string, *pgx.Conn) {
	t.Helper()
	base := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("WEBHOOK_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{fmt.Sprintf("criteria_%d", time.Now().UnixNano())}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		_ = admin.Close(context.Background())
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(context.Background())
	})
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", strings.Trim(schema, `"`))
	u.RawQuery = q.Encode()
	if err = database.Apply(ctx, u.String()); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return ctx, u.String(), conn
}

func Test_Open_Breaker_Of_One_Receiver_Leaves_The_Others_Delivering(t *testing.T) {
	ctx, db, conn := criteriaDB(t)
	fast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer fast.Close()
	_, err := conn.Exec(ctx, `INSERT INTO subscriptions(merchant_id,url,secret) VALUES (1,'https://blocked.example/webhook','secret'),(2,$1,'secret')`, fast.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.Exec(ctx, `INSERT INTO deliveries(id,payment_id,merchant_id,type,body,next_attempt_at) VALUES
	 ('blocked','00000000-0000-4000-8000-000000000001',1,'payment.captured','{}',now()-interval '1 minute'),
	 ('fast','00000000-0000-4000-8000-000000000002',2,'payment.captured','{}',now()-interval '1 second')`)
	if err != nil {
		t.Fatal(err)
	}
	r := &Runner{DatabaseURL: db, Clock: clock.System{}, Client: NewClient(), AddressPolicy: address.New([]string{fast.URL})}
	defer func() {
		if r.pool != nil {
			r.pool.Close()
		}
	}()
	r.Policy = DefaultPolicy()
	r.Policy.BreakerThreshold = 1
	blocked, err := r.claim(ctx)
	if err != nil || blocked == nil || blocked.id != "blocked" {
		t.Fatalf("first claim=%+v err=%v", blocked, err)
	}
	if err = r.finish(ctx, blocked, http.StatusServiceUnavailable, fmt.Errorf("unavailable")); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec(ctx, "UPDATE deliveries SET next_attempt_at=now()-interval '1 minute' WHERE id='blocked'"); err != nil {
		t.Fatal(err)
	}
	var open bool
	if err = conn.QueryRow(ctx, "SELECT open_until>now() FROM webhook_breakers WHERE url='https://blocked.example/webhook'").Scan(&open); err != nil || !open {
		t.Fatalf("breaker open=%v err=%v", open, err)
	}
	other, err := r.claim(ctx)
	if err != nil || other == nil || other.id != "fast" {
		t.Fatalf("other claim=%+v err=%v", other, err)
	}
	code, _, sendErr := r.send(ctx, other)
	if sendErr != nil || code != http.StatusNoContent {
		t.Fatalf("send status=%d err=%v", code, sendErr)
	}
	if err = r.finish(ctx, other, code, nil); err != nil {
		t.Fatal(err)
	}
	var first, second string
	if err = conn.QueryRow(ctx, "SELECT (SELECT status FROM deliveries WHERE id='blocked'),(SELECT status FROM deliveries WHERE id='fast')").Scan(&first, &second); err != nil || first != "pending" || second != "delivered" {
		t.Fatalf("blocked=%s fast=%s err=%v", first, second, err)
	}
}

type capturedLog struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	signal chan struct{}
}

func (l *capturedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n, err := l.buf.Write(p)
	select {
	case l.signal <- struct{}{}:
	default:
	}
	return n, err
}
func (l *capturedLog) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.buf.String() }

func Test_Subscription_Secret_And_Signature_Are_Not_Logged(t *testing.T) {
	ctx, db, conn := criteriaDB(t)
	logs := &capturedLog{signal: make(chan struct{}, 1)}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	previous := slog.Default()
	slog.SetDefault(logger)
	defer slog.SetDefault(previous)
	type sentHeaders struct{ id, timestamp, signed string }
	signatures := make(chan sentHeaders, 1)
	responseSecret := make(chan string, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		signatures <- sentHeaders{req.Header.Get("Webhook-Id"), req.Header.Get("Webhook-Timestamp"), req.Header.Get("Webhook-Signature")}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, <-responseSecret)
	}))
	defer receiver.Close()
	policy := address.New([]string{receiver.URL})
	mux := http.NewServeMux()
	subscriptions.Register(mux, testPool(t, db), policy)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("PUT", "/merchants/42/webhook", strings.NewReader(fmt.Sprintf(`{"url":%q}`, receiver.URL))))
	var created struct {
		Secret string `json:"secret"`
	}
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &created) != nil || created.Secret == "" {
		t.Fatalf("create subscription status=%d", w.Code)
	}
	responseSecret <- created.Secret
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/merchants/42/webhook", nil))
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), created.Secret) {
		t.Fatal("GET returned subscription secret")
	}
	_, err := conn.Exec(ctx, `INSERT INTO deliveries(id,payment_id,merchant_id,type,body) VALUES ('evt_secret','00000000-0000-4000-8000-000000000042',42,'payment.captured','{}');
	 CREATE FUNCTION reject_finish() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF OLD.status='in_flight' AND NEW.status <> 'in_flight' THEN RAISE EXCEPTION 'synthetic persistence failure'; END IF; RETURN NEW; END $$;
	 CREATE TRIGGER reject_finish BEFORE UPDATE ON deliveries FOR EACH ROW EXECUTE FUNCTION reject_finish()`)
	if err != nil {
		t.Fatal(err)
	}
	runner := &Runner{DatabaseURL: db, Workers: 1, Clock: clock.System{}, Logger: logger, Client: NewClient(), AddressPolicy: policy}
	work, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { runner.Run(work); close(done) }()
	defer func() { stop(); <-done }()
	var sent sentHeaders
	select {
	case sent = <-signatures:
	case <-ctx.Done():
		t.Fatal("delivery did not reach receiver")
	}
	if err := signature.Verify(created.Secret, sent.id, sent.timestamp, sent.signed, []byte(`{}`), time.Now()); err != nil {
		t.Fatalf("invalid signature: %v", err)
	}
	select {
	case <-logs.signal:
	case <-ctx.Done():
		t.Fatal("expected persistence error log")
	}
	stop()
	<-done
	output := logs.String()
	if !strings.Contains(output, "webhook result failed") || !strings.Contains(output, "synthetic persistence failure") {
		t.Fatalf("expected error was not logged: %s", output)
	}
	if strings.Contains(output, created.Secret) || strings.Contains(output, strings.TrimPrefix(created.Secret, "whsec_")) || strings.Contains(output, sent.signed) || strings.Contains(output, strings.TrimPrefix(sent.signed, "v1,")) {
		t.Fatal("secret or signature appeared in logs")
	}
}
