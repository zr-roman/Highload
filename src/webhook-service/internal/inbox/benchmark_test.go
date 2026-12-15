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

// Run only against a disposable database; it creates and deletes test data.
func BenchmarkInboxStore(b *testing.B) {
	dsn := os.Getenv("WEBHOOK_BENCH_DATABASE_URL")
	if dsn == "" {
		b.Skip("set WEBHOOK_BENCH_DATABASE_URL to an isolated PostgreSQL database")
	}
	for _, size := range []int{1, 100} {
		b.Run(fmt.Sprintf("batch_%d", size), func(b *testing.B) {
			ctx := context.Background()
			if err := database.Apply(ctx, dsn); err != nil {
				b.Fatal(err)
			}
			pool, err := pgxpool.New(ctx, dsn)
			if err != nil {
				b.Fatal(err)
			}
			defer pool.Close()
			merchant := time.Now().UnixNano() % 1000000000000
			if _, err = pool.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret,created_at) VALUES ($1,'http://sink','test',now()-interval '1 minute')`, merchant); err != nil {
				b.Fatal(err)
			}
			defer func() { _, _ = pool.Exec(ctx, "DELETE FROM subscriptions WHERE merchant_id=$1", merchant) }()
			defer func() { _, _ = pool.Exec(ctx, "DELETE FROM deliveries WHERE merchant_id=$1", merchant) }()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				for start := 0; start < 1000; start += size {
					items := make([]entry, 0, size)
					for j := start; j < start+size; j++ {
						id := fmt.Sprintf("%08x-0000-4000-8000-%012x", n, j)
						items = append(items, entry{ID: "evt_" + id, PaymentID: id, MerchantID: merchant, Type: "payment.captured", Body: []byte(`{}`), FinalAt: time.Now().UTC()})
					}
					if err := storeBatch(ctx, pool, items); err != nil {
						b.Fatal(err)
					}
				}
			}
			elapsed := b.Elapsed()
			b.StopTimer()
			b.ReportMetric(float64(b.N*1000)/elapsed.Seconds(), "events/s")
		})
	}
}
