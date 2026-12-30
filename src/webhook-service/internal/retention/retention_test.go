package retention

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/database"
	"webhook-service/internal/inbox"
)

func Test_Cleanup_Preserves_Deduplication_And_Other_States(t *testing.T) {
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
	schema := pgx.Identifier{fmt.Sprintf("retention_test_%d", time.Now().UnixNano())}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE") }()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema[1:len(schema)-1])
	u.RawQuery = q.Encode()
	db := u.String()
	if err = database.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	_, err = pool.Exec(ctx, `INSERT INTO subscriptions(merchant_id,url,secret,created_at) VALUES (42,'http://one','s',now()-interval '1 year');
 INSERT INTO deliveries(id,payment_id,merchant_id,type,body,status,updated_at) VALUES
 ('evt_0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42','0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42',42,'payment.captured','x','delivered',now()-interval '40 days'),
 ('old2','00000000-0000-4000-8000-000000000002',42,'payment.captured','x','delivered',now()-interval '39 days'),
 ('recent','00000000-0000-4000-8000-000000000003',42,'payment.captured','x','delivered',now()),
 ('pending','00000000-0000-4000-8000-000000000004',42,'payment.captured','x','pending',now()-interval '40 days'),
 ('dead','00000000-0000-4000-8000-000000000005',42,'payment.captured','x','dead',now()-interval '40 days')`)
	if err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().Add(-30 * 24 * time.Hour)
	for _, want := range []int64{1, 1, 0} {
		n, e := Batch(ctx, pool, cutoff, 1)
		if e != nil || n != want {
			t.Fatalf("batch=%d want=%d err=%v", n, want, e)
		}
	}
	var remaining, keys int
	if err = pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM deliveries),(SELECT count(*) FROM webhook_delivery_tombstones)").Scan(&remaining, &keys); err != nil || remaining != 3 || keys != 2 {
		t.Fatalf("remaining=%d keys=%d err=%v", remaining, keys, err)
	}
	raw := `{"paymentId":"0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42","merchantId":42,"amount":100,"fee":2,"currency":"RUB","createdAt":"2026-12-13T10:15:29Z","capturedAt":"2026-12-13T10:15:30Z"}`
	if err = inbox.Store(ctx, db, "payments.captured", []byte(raw)); err != nil {
		t.Fatal(err)
	}
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE id='evt_0198d3a4-7b2e-7c11-9a55-3f0e6d1b8c42'").Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("duplicate=%d err=%v", remaining, err)
	}
}
