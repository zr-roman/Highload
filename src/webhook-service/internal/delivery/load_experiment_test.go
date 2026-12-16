//go:build webhook_load

package delivery

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
)

// This is a storage-only experiment, not the end-to-end load test in the stage plan.
// It creates 100k test rows and drops its schema: use a disposable PostgreSQL instance only.
func Test_Queue_Storage_Experiment(t *testing.T) {
	dsn := os.Getenv("WEBHOOK_LOAD_DATABASE_URL")
	if dsn == "" {
		t.Skip("set WEBHOOK_LOAD_DATABASE_URL to a disposable database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	for repeat := 1; repeat <= 3; repeat++ {
		order := []bool{false, true}
		if repeat%2 == 0 {
			order[0], order[1] = order[1], order[0]
		}
		for _, hot := range order {
			name := pgx.Identifier{fmt.Sprintf("queue_exp_%d_%d_%t", time.Now().UnixNano(), repeat, hot)}.Sanitize()
			if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
				t.Fatal(err)
			}
			defer func(schema string) {
				_, _ = admin.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
			}(name)
			u, err := url.Parse(dsn)
			if err != nil {
				t.Fatal(err)
			}
			q := u.Query()
			q.Set("search_path", strings.Trim(name, `"`))
			u.RawQuery = q.Encode()
			db := u.String()
			if err := database.Apply(ctx, db); err != nil {
				t.Fatal(err)
			}
			pool, err := pgxpool.New(ctx, db)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			_, err = pool.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret) SELECT i,'http://receiver/'||i,'test' FROM generate_series(1,10) i;
			INSERT INTO deliveries(id,payment_id,merchant_id,type,body)
			SELECT 'fast_'||i,md5('fast_'||i)::uuid,1+((i-1)%10),'payment.captured','{}' FROM generate_series(1,200) i;`)
			if err != nil {
				t.Fatal(err)
			}
			if hot {
				_, err = pool.Exec(ctx, `INSERT INTO subscriptions(merchant_id,url,secret) VALUES (100,'http://busy','test');
				INSERT INTO deliveries(id,payment_id,merchant_id,type,body,status,lease_until) VALUES ('busy',md5('busy')::uuid,100,'payment.captured','{}','in_flight',now()+interval '10 minutes');
				INSERT INTO deliveries(id,payment_id,merchant_id,type,body,status,next_attempt_at)
				SELECT 'hot_'||i,md5('hot_'||i)::uuid,100,'payment.captured','{}','pending',now()-interval '1 minute' FROM generate_series(1,100000) i;`)
				if err != nil {
					t.Fatal(err)
				}
			}
			if _, err = pool.Exec(ctx, "ANALYZE subscriptions; ANALYZE deliveries; ANALYZE webhook_breakers"); err != nil {
				t.Fatal(err)
			}
			runners := []*Runner{{DatabaseURL: db, Clock: clock.System{}}, {DatabaseURL: db, Clock: clock.System{}}}
			var mu sync.Mutex
			var claims, finishes, waits []time.Duration
			var finished int
			var firstErr error
			start := time.Now()
			var workers sync.WaitGroup
			for i := 0; i < 4; i++ {
				workers.Add(1)
				go func(r *Runner) {
					defer workers.Done()
					for {
						at := time.Now()
						task, e := r.claim(ctx)
						claimTime := time.Since(at)
						if e != nil {
							mu.Lock()
							if firstErr == nil {
								firstErr = e
							}
							mu.Unlock()
							return
						}
						if task == nil {
							return
						}
						at = time.Now()
						e = r.finish(ctx, task, 204, nil)
						finishTime := time.Since(at)
						mu.Lock()
						claims = append(claims, claimTime)
						finishes = append(finishes, finishTime)
						if e != nil && firstErr == nil {
							firstErr = e
						}
						if e == nil {
							finished++
						}
						mu.Unlock()
						if e != nil {
							return
						}
					}
				}(runners[i%len(runners)])
			}
			probeDone := make(chan struct{})
			stopProbe := make(chan struct{})
			go func() {
				defer close(probeDone)
				for {
					select {
					case <-ctx.Done():
						return
					case <-stopProbe:
						return
					default:
					}
					tx, e := pool.Begin(ctx)
					if e != nil {
						return
					}
					at := time.Now()
					e = database.LockDeliveryQueue(ctx, tx)
					elapsed := time.Since(at)
					_ = tx.Rollback(context.Background())
					if e != nil {
						return
					}
					mu.Lock()
					waits = append(waits, elapsed)
					done := finished >= 200 || firstErr != nil
					mu.Unlock()
					if done {
						return
					}
					time.Sleep(5 * time.Millisecond)
				}
			}()
			workers.Wait()
			close(stopProbe)
			<-probeDone
			elapsed := time.Since(start)
			for _, runner := range runners {
				if runner.pool != nil {
					runner.pool.Close()
				}
			}
			if firstErr != nil {
				t.Fatal(firstErr)
			}
			var remaining int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id BETWEEN 1 AND 10 AND status <> 'delivered'").Scan(&remaining); err != nil {
				t.Fatal(err)
			}
			if finished != 200 || remaining != 0 || len(waits) < 2 {
				t.Fatalf("hot=%v finished=%d remaining=%d samples=%d", hot, finished, remaining, len(waits))
			}
			p99 := func(values []time.Duration) time.Duration {
				sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
				return values[(len(values)*99+99)/100-1]
			}
			t.Logf("repeat=%d hot=%t jobs=%d elapsed=%s claim_p99=%s finish_p99=%s lock_probe_p99=%s lock_samples=%d", repeat, hot, finished, elapsed, p99(claims), p99(finishes), p99(waits), len(waits))
			pool.Close()
			if _, err := admin.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
				t.Fatal(err)
			}
		}
	}
}
