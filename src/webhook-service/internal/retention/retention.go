// Package retention removes old successful deliveries without losing deduplication keys.
package retention

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/database"
)

// Batch serializes with inbox and saves deduplication keys in the same transaction as deletion.
func Batch(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time, limit int) (int64, error) {
	if limit < 1 {
		return 0, fmt.Errorf("invalid cleanup batch size")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = database.LockDeliveryQueue(ctx, tx); err != nil {
		return 0, err
	}
	var count int64
	err = tx.QueryRow(ctx, `WITH selected AS MATERIALIZED (
   SELECT id,payment_id,type FROM deliveries WHERE status='delivered' AND updated_at < $1
   ORDER BY updated_at,id LIMIT $2 FOR UPDATE SKIP LOCKED
 ), saved AS (
   INSERT INTO webhook_delivery_tombstones(id,payment_id,type)
   SELECT id,payment_id,type FROM selected ON CONFLICT DO NOTHING
 ), deleted AS (
   DELETE FROM deliveries d USING selected s WHERE d.id=s.id RETURNING d.id
 ) SELECT count(*) FROM deleted`, cutoff, limit).Scan(&count)
	if err != nil {
		return 0, err
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return count, nil
}

// MaxConns is enough because cleanup runs one batch at a time; the pool exists only for the hourly job.
const MaxConns = 1

func poolConfig(databaseURL string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = MaxConns
	// A connection string may ask for a larger minimum; the limit above must still hold.
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	return cfg, nil
}

// Run retries failed cleanups on the next interval and yields between bounded batches.
func Run(ctx context.Context, databaseURL string, age, interval time.Duration, batch int, logger *slog.Logger) {
	cfg, err := poolConfig(databaseURL)
	if err != nil {
		logger.Error("cleanup pool configuration is invalid")
		return
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		logger.Error("cleanup pool failed", "error", err)
		return
	}
	defer pool.Close()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		cutoff := time.Now().Add(-age)
		for ctx.Err() == nil {
			batchCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			n, err := Batch(batchCtx, pool, cutoff, batch)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					logger.Error("cleanup batch failed", "error", err)
				}
				break
			}
			if n > 0 {
				logger.Info("cleaned delivered webhooks", "count", n)
			}
			if n < int64(batch) {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
		timer.Reset(interval)
	}
}
