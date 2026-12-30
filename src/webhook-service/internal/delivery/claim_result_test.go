package delivery

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
)

func addDueDelivery(t *testing.T, ctx context.Context, conn *pgx.Conn) {
	t.Helper()
	if _, err := conn.Exec(ctx, `INSERT INTO subscriptions(merchant_id,url,secret) VALUES (1,'https://receiver.example/webhook','secret')`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO deliveries(id,payment_id,merchant_id,type,body,next_attempt_at) VALUES
	 ('evt_test','00000000-0000-4000-8000-000000000001',1,'payment.captured','{}',now()-interval '1 minute')`); err != nil {
		t.Fatal(err)
	}
}

func closePool(r *Runner) {
	if r.pool != nil {
		r.pool.Close()
	}
}

func Test_Nonstandard_HTTP_Status_Counts_As_A_Failed_Attempt(t *testing.T) {
	for _, code := range []int{99, 599, 600, 999} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ctx, db, conn := criteriaDB(t)
			addDueDelivery(t, ctx, conn)
			r := &Runner{DatabaseURL: db, Clock: clock.System{}}
			defer closePool(r)
			claimed, err := r.claim(ctx)
			if err != nil || claimed == nil {
				t.Fatalf("claim=%+v err=%v", claimed, err)
			}
			if err = r.finish(ctx, claimed, code, fmt.Errorf("receiver returned HTTP %d", code)); err != nil {
				t.Fatalf("result was not saved: %v", err)
			}
			var status, class string
			var attempts, failures int
			var stored *int
			if err = conn.QueryRow(ctx, `SELECT d.status,d.attempts,d.last_http_status,d.last_error,b.failures
			 FROM deliveries d JOIN subscriptions s USING(merchant_id) JOIN webhook_breakers b ON b.url=s.url`).Scan(&status, &attempts, &stored, &class, &failures); err != nil {
				t.Fatal(err)
			}
			if status != "pending" || attempts != 1 || failures != 1 {
				t.Fatalf("status=%s attempts=%d breaker failures=%d", status, attempts, failures)
			}
			if code == 599 {
				if stored == nil || *stored != 599 || class != "http_5xx" {
					t.Fatalf("stored=%v class=%s", stored, class)
				}
			} else if stored != nil || class != "http_other" {
				t.Fatalf("stored=%v class=%s", stored, class)
			}
		})
	}
}

func Test_Client_Passes_A_Nonstandard_HTTP_Status_Through(t *testing.T) {
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(600) }))
	defer receiver.Close()
	r := &Runner{Clock: clock.System{}, Client: NewClient(), AddressPolicy: address.New([]string{receiver.URL})}
	code, _, err := r.send(context.Background(), &task{id: "evt_test", url: receiver.URL, secret: "secret", body: []byte("{}")})
	if code != 600 || err == nil {
		t.Fatalf("code=%d err=%v", code, err)
	}
}

func Test_Lease_Starts_After_The_Wait_For_The_Queue_Lock(t *testing.T) {
	ctx, db, conn := criteriaDB(t)
	addDueDelivery(t, ctx, conn)
	// A separate connection: pg_stat_activity does not change within the transaction that holds the lock.
	watcher, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = watcher.Close(context.Background()) }()
	holder, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if err = database.LockDeliveryQueue(ctx, holder); err != nil {
		t.Fatal(err)
	}
	application := fmt.Sprintf("lease_test_%d", time.Now().UnixNano())
	const lease = 30 * time.Second
	r := &Runner{DatabaseURL: db + "&application_name=" + application, Lease: lease, ClaimTimeout: 30 * time.Second}
	defer closePool(r)
	type result struct {
		claimed *task
		err     error
	}
	resultCh := make(chan result, 1)
	go func() { claimed, err := r.claim(ctx); resultCh <- result{claimed, err} }()
	for waiting := false; !waiting; {
		if err = watcher.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
		 WHERE application_name=$1 AND wait_event_type='Lock' AND wait_event='advisory')`, application).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The database clock on both sides: the claim's transaction is older than this moment.
	var released time.Time
	if err = holder.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&released); err != nil {
		t.Fatal(err)
	}
	if err = holder.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := <-resultCh
	if got.err != nil || got.claimed == nil {
		t.Fatalf("claim=%+v err=%v", got.claimed, got.err)
	}
	if left := got.claimed.lease.Sub(released); left < lease {
		t.Fatalf("the lock wait shortened the lease: %v of %v left", left, lease)
	}
}

func Test_Claim_Gives_Up_On_A_Held_Queue_Lock(t *testing.T) {
	ctx, db, conn := criteriaDB(t)
	addDueDelivery(t, ctx, conn)
	holder, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if err = database.LockDeliveryQueue(ctx, holder); err != nil {
		t.Fatal(err)
	}
	r := &Runner{DatabaseURL: db, ClaimTimeout: 300 * time.Millisecond}
	defer closePool(r)
	if claimed, err := r.claim(ctx); claimed != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	if err = holder.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// Nothing is lost: the same worker takes the delivery once the lock is free.
	r.ClaimTimeout = 30 * time.Second
	if claimed, err := r.claim(ctx); err != nil || claimed == nil || claimed.id != "evt_test" {
		t.Fatalf("claim after release=%+v err=%v", claimed, err)
	}
}
