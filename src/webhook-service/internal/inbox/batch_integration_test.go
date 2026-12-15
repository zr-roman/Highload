package inbox

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/database"
)

func TestStoreBatchAtomicAndIdempotent(t *testing.T) {
	dsn := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set WEBHOOK_TEST_DATABASE_URL to an isolated database")
	}
	ctx := context.Background()
	if err := database.Apply(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	merchant := time.Now().UnixNano() % 1000000000000
	if _, err = pool.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret,created_at) VALUES ($1,'http://sink','test',now()-interval '1 minute')`, merchant); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = pool.Exec(ctx, "DELETE FROM subscriptions WHERE merchant_id=$1", merchant) }()
	defer func() { _, _ = pool.Exec(ctx, "DELETE FROM deliveries WHERE merchant_id=$1", merchant) }()
	makeEntry := func(n int) entry {
		id := fmt.Sprintf("%08x-0000-4000-8000-%012d", uint32(merchant), n)
		return entry{ID: "evt_" + id, PaymentID: id, MerchantID: merchant, Type: "payment.captured", Body: []byte(`{"test":true}`), FinalAt: time.Now().UTC()}
	}
	a, b := makeEntry(1), makeEntry(2)
	if err := storeBatch(ctx, pool, []entry{a, b, a}); err != nil {
		t.Fatal(err)
	}
	if err := storeBatch(ctx, pool, []entry{a, b}); err != nil {
		t.Fatal(err)
	}
	var count int
	var body []byte
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=$1", merchant).Scan(&count); err != nil || count != 2 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	if err := pool.QueryRow(ctx, "SELECT body FROM deliveries WHERE id=$1 AND merchant_id=$2", a.ID, merchant).Scan(&body); err != nil || string(body) != string(a.Body) {
		t.Fatalf("body=%s err=%v", body, err)
	}
	c, invalid := makeEntry(3), makeEntry(4)
	invalid.PaymentID = "invalid"
	if err := storeBatch(ctx, pool, []entry{c, invalid}); err == nil {
		t.Fatal("expected batch failure")
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=$1", merchant).Scan(&count); err != nil || count != 2 {
		t.Fatalf("partial batch was stored: count=%d err=%v", count, err)
	}
}
