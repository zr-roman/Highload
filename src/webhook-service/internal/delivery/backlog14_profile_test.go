//go:build webhook_load

package delivery

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
)

// This tool creates schemas and synthetic events: never point it at a shared database.
// The caller must supply a disposable database, unique schema and explicit opt-in.
func Test_Backlog14Profile(t *testing.T) {
	if os.Getenv("WEBHOOK_PROFILE_ALLOW") != "isolated-only" {
		t.Fatal("isolated-only opt-in required")
	}
	role := os.Getenv("WEBHOOK_PROFILE_ROLE")
	if role == "sink" {
		mux := http.NewServeMux()
		mux.HandleFunc("/ok/", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
		mux.HandleFunc("/hang", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		t.Fatal(http.ListenAndServe(":18080", mux))
	}
	base, schema, sink := os.Getenv("WEBHOOK_PROFILE_DSN"), os.Getenv("WEBHOOK_PROFILE_SCHEMA"), os.Getenv("WEBHOOK_PROFILE_SINK")
	if base == "" || sink == "" || !regexp.MustCompile(`^profile_[a-z0-9_]{1,40}$`).MatchString(schema) {
		t.Fatal("invalid isolated DSN, sink or schema")
	}
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "postgres" {
		t.Fatal("invalid DSN")
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	dsn := u.String()
	duration := 300
	if v := os.Getenv("WEBHOOK_PROFILE_SECONDS"); v != "" {
		duration, err = strconv.Atoi(v)
		if err != nil || duration < 3 || duration > 900 {
			t.Fatal("invalid duration")
		}
	}
	rate := 5
	if v := os.Getenv("WEBHOOK_PROFILE_RATE"); v != "" {
		rate, err = strconv.Atoi(v)
		if err != nil || rate < 1 || rate > 100 {
			t.Fatal("invalid rate")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(duration+180)*time.Second)
	defer cancel()
	if role == "connect" {
		pool, e := pgxpool.New(ctx, base)
		if e != nil {
			t.Fatal(e)
		}
		defer pool.Close()
		warm, e := pool.Acquire(ctx)
		if e != nil {
			t.Fatal(e)
		}
		warm.Release()
		var connects, acquires []float64
		for i := 0; i < 100; i++ {
			at := time.Now()
			conn, err := pgx.Connect(ctx, base)
			if err != nil {
				t.Fatal(err)
			}
			connects = append(connects, time.Since(at).Seconds())
			_ = conn.Close(ctx)
			at = time.Now()
			pooled, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			acquires = append(acquires, time.Since(at).Seconds())
			pooled.Release()
		}
		b, _ := json.Marshal(map[string]any{"role": "connect", "connect_seconds": connects, "warm_pool_seconds": acquires})
		fmt.Println("PROFILE_RESULT " + string(b))
		return
	}
	if role == "prepare" {
		admin, e := pgxpool.New(ctx, base)
		if e != nil {
			t.Fatal(e)
		}
		defer admin.Close()
		if _, e = admin.Exec(ctx, "CREATE SCHEMA "+schema); e != nil {
			t.Fatal(e)
		}
		if e = database.Apply(ctx, dsn); e != nil {
			t.Fatal(e)
		}
		p, e := pgxpool.New(ctx, dsn)
		if e != nil {
			t.Fatal(e)
		}
		defer p.Close()
		if _, e = p.Exec(ctx, `CREATE TABLE profile_control (state text NOT NULL); INSERT INTO profile_control VALUES ('waiting')`); e != nil {
			t.Fatal(e)
		}
		for i := 1; i <= 10; i++ {
			if _, e = p.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret) VALUES ($1,$2,'test')`, i, fmt.Sprintf("%s/ok/%d", sink, i)); e != nil {
				t.Fatal(e)
			}
		}
		if os.Getenv("WEBHOOK_PROFILE_HOT") == "true" {
			if _, e = p.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret) VALUES (100,$1,'test')`, sink+"/hang"); e != nil {
				t.Fatal(e)
			}
			// Leave at least 100,000 pending while individual hot requests time out.
			if _, e = p.Exec(ctx, `INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,next_attempt_at) SELECT 'hot_'||i,md5('hot_'||i)::uuid,100,'payment.captured','{}','pending',now()-interval '1 minute' FROM generate_series(1,101000) i`); e != nil {
				t.Fatal(e)
			}
		}
		if _, e = p.Exec(ctx, "ANALYZE subscriptions; ANALYZE deliveries; ANALYZE webhook_breakers"); e != nil {
			t.Fatal(e)
		}
		fmt.Println("PROFILE_PREPARED")
		return
	}
	if role == "worker" {
		tracer := &profileTracer{Pool: map[string][]float64{}, Lock: map[string][]float64{}}
		cfg, e := poolConfig(dsn, 4, 4)
		if e != nil {
			t.Fatal(e)
		}
		cfg.ConnConfig.Tracer = tracer
		pool, e := pgxpool.NewWithConfig(ctx, cfg)
		if e != nil {
			t.Fatal(e)
		}
		defer pool.Close()
		urls := []string{sink + "/hang"}
		for i := 1; i <= 10; i++ {
			urls = append(urls, fmt.Sprintf("%s/ok/%d", sink, i))
		}
		policy := address.New(urls)
		retry := DefaultPolicy()
		// Keep the hot receiver busy for the entire measurement; the ordinary
		// production breaker would otherwise open and invalidate this profile.
		retry.BreakerThreshold = 100000
		r := &Runner{DatabaseURL: dsn, Workers: 4, Clock: clock.System{}, AddressPolicy: policy, Client: NewSecureClient(policy), Policy: retry, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
		r.poolOnce.Do(func() { r.pool = pool })
		fmt.Println("PROFILE_READY")
		for {
			var state string
			if e = pool.QueryRow(ctx, "SELECT state FROM profile_control").Scan(&state); e != nil {
				t.Fatal(e)
			}
			if state == "running" {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(200 * time.Millisecond):
			}
		}
		workCtx, stop := context.WithCancel(ctx)
		defer stop()
		go func() {
			for workCtx.Err() == nil {
				var state string
				if pool.QueryRow(workCtx, "SELECT state FROM profile_control").Scan(&state) == nil && state == "stop" {
					stop()
					return
				}
				time.Sleep(time.Second)
			}
		}()
		var wg sync.WaitGroup
		var mu sync.Mutex
		var claim, finish []float64
		var errorsCount, okCount, hotErrors int64
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for workCtx.Err() == nil {
					at := time.Now()
					task, e := r.claim(context.WithValue(workCtx, profileOperationKey{}, "claim"))
					mu.Lock()
					claim = append(claim, time.Since(at).Seconds())
					mu.Unlock()
					if e != nil {
						if workCtx.Err() == nil {
							atomic.AddInt64(&errorsCount, 1)
						}
						time.Sleep(time.Second)
						continue
					}
					if task == nil {
						select {
						case <-workCtx.Done():
							return
						case <-time.After(time.Second):
						}
						continue
					}
					flight, done := context.WithTimeout(context.Background(), 10*time.Second)
					code, retryAfter, sendErr := r.send(flight, task)
					if task.url == sink+"/hang" {
						if sendErr != nil {
							atomic.AddInt64(&hotErrors, 1)
						}
					} else if sendErr != nil {
						atomic.AddInt64(&errorsCount, 1)
					} else {
						atomic.AddInt64(&okCount, 1)
					}
					at = time.Now()
					e = r.finishWithRetry(context.WithValue(flight, profileOperationKey{}, "finish"), task, code, retryAfter, sendErr)
					mu.Lock()
					finish = append(finish, time.Since(at).Seconds())
					mu.Unlock()
					done()
					if e != nil {
						atomic.AddInt64(&errorsCount, 1)
					}
				}
			}()
		}
		wg.Wait()
		result := map[string]any{"role": "worker", "claim_seconds": claim, "finish_seconds": finish, "pool_seconds": tracer.Pool, "lock_seconds": tracer.Lock, "ok": okCount, "errors": errorsCount, "expected_hot_timeouts": hotErrors}
		b, _ := json.Marshal(result)
		fmt.Println("PROFILE_RESULT " + string(b))
		return
	}
	if role == "driver" {
		p, e := pgxpool.New(ctx, dsn)
		if e != nil {
			t.Fatal(e)
		}
		defer p.Close()
		if _, e = p.Exec(ctx, "UPDATE profile_control SET state='running'"); e != nil {
			t.Fatal(e)
		}
		defer p.Exec(context.Background(), "UPDATE profile_control SET state='stop'")
		if os.Getenv("WEBHOOK_PROFILE_HOT") == "true" {
			deadline := time.Now().Add(30 * time.Second)
			for {
				var n int
				if e = p.QueryRow(ctx, "SELECT count(*) FROM deliveries WHERE merchant_id=100 AND status='in_flight' AND lease_until>now()").Scan(&n); e != nil {
					t.Fatal(e)
				}
				if n > 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("hot receiver did not become busy")
				}
				time.Sleep(200 * time.Millisecond)
			}
		}
		start := time.Now()
		tick := time.NewTicker(time.Second / time.Duration(rate))
		defer tick.Stop()
		sample := time.NewTicker(7 * time.Second)
		defer sample.Stop()
		end := time.NewTimer(time.Duration(duration) * time.Second)
		defer end.Stop()
		var created, errs int
		var maxScheduleDelay time.Duration
		var samples []map[string]any
		// Schedule the first request at t=0, so the last of rate*duration
		// requests is strictly before the deadline rather than racing the timer.
		sendOne := func() {
			delay := time.Since(start) - time.Duration(created+errs)*time.Second/time.Duration(rate)
			if delay > maxScheduleDelay {
				maxScheduleDelay = delay
			}
			id := created + 1
			_, e = p.Exec(ctx, `INSERT INTO deliveries (id,payment_id,merchant_id,type,body) VALUES ($1,md5($1)::uuid,$2,'payment.captured','{}')`, fmt.Sprintf("normal_%d", id), 1+(id-1)%10)
			if e != nil {
				errs++
			} else {
				created++
			}
		}
		sendOne()
		for {
			select {
			case <-end.C:
				measurementSeconds := time.Since(start).Seconds()
				drainStart := time.Now()
				for time.Since(drainStart) < 20*time.Second {
					var remaining int
					if e = p.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE merchant_id BETWEEN 1 AND 10 AND status IN ('pending','in_flight')`).Scan(&remaining); e != nil {
						errs++
						break
					}
					if remaining == 0 {
						break
					}
					time.Sleep(500 * time.Millisecond)
				}
				if _, e = p.Exec(ctx, "UPDATE profile_control SET state='stop'"); e != nil {
					t.Fatal(e)
				}
				b, _ := json.Marshal(map[string]any{"role": "driver", "duration_seconds": measurementSeconds, "drain_seconds": time.Since(drainStart).Seconds(), "planned": duration * rate, "created": created, "errors": errs, "max_schedule_delay_seconds": maxScheduleDelay.Seconds(), "samples": samples})
				fmt.Println("PROFILE_RESULT " + string(b))
				return
			case <-tick.C:
				for created+errs < duration*rate && time.Since(start) >= time.Duration(created+errs)*time.Second/time.Duration(rate) && time.Since(start) < time.Duration(duration)*time.Second {
					sendOne()
				}
			case <-sample.C:
				var pending, delivered, hotBusy int
				var oldest float64
				e = p.QueryRow(ctx, `SELECT count(*) FILTER (WHERE merchant_id BETWEEN 1 AND 10 AND status='pending' AND next_attempt_at<=now()),count(*) FILTER (WHERE merchant_id BETWEEN 1 AND 10 AND status='delivered'),count(*) FILTER (WHERE merchant_id=100 AND status='in_flight' AND lease_until>now()),coalesce(extract(epoch from now()-min(next_attempt_at) FILTER (WHERE merchant_id BETWEEN 1 AND 10 AND status='pending' AND next_attempt_at<=now())),0) FROM deliveries WHERE merchant_id BETWEEN 1 AND 10 OR (merchant_id=100 AND status='in_flight')`).Scan(&pending, &delivered, &hotBusy, &oldest)
				if e != nil {
					errs++
				} else {
					samples = append(samples, map[string]any{"seconds": time.Since(start).Seconds(), "pending": pending, "delivered": delivered, "oldest_seconds": oldest, "hot_busy": hotBusy})
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	t.Fatal("unknown profile role")
}
