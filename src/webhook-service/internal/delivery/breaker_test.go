package delivery

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"webhook-service/internal/address"
	"webhook-service/internal/clock"
)

// The rule is described in docs/webhooks-contract.md, "Retries".
func Test_Breaker_Counts_Every_Failure_Except_410_And_Address_Errors(t *testing.T) {
	ctx, db, conn := criteriaDB(t)
	addDueDelivery(t, ctx, conn)
	const receiver = "https://receiver.example/webhook"
	rejected := errors.New("receiver rejected the request")
	r := &Runner{DatabaseURL: db, Clock: clock.System{}, Policy: DefaultPolicy()}
	defer closePool(r)
	for _, step := range []struct {
		name     string
		code     int
		err      error
		failures int
		open     bool
	}{
		{"429", http.StatusTooManyRequests, rejected, 1, false},
		{"401", http.StatusUnauthorized, rejected, 2, false},
		{"address error is not counted", 0, address.ErrBlockedAddress, 2, false},
		{"timeout opens the breaker", 0, context.DeadlineExceeded, 3, true},
		{"500 keeps it open", http.StatusInternalServerError, rejected, 4, true},
		{"success resets the series", http.StatusNoContent, nil, 0, false},
		{"404 starts a new series", http.StatusNotFound, rejected, 1, false},
		{"410 is not counted", http.StatusGone, rejected, 1, false},
	} {
		// The lease is set directly: an open breaker would not let claim return the delivery.
		current := &task{id: "evt_test", url: receiver, secret: "secret"}
		if err := conn.QueryRow(ctx, `UPDATE deliveries SET status='in_flight',attempts=0,lease_until=now()+interval '30 seconds'
		 WHERE id='evt_test' RETURNING lease_until`).Scan(&current.lease); err != nil {
			t.Fatal(err)
		}
		if err := r.finishWithRetry(ctx, current, step.code, "60", step.err); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		var failures int
		var openUntil *time.Time
		if err := conn.QueryRow(ctx, `SELECT coalesce(max(failures),0),max(open_until) FROM webhook_breakers WHERE url=$1`, receiver).Scan(&failures, &openUntil); err != nil {
			t.Fatal(err)
		}
		if failures != step.failures || (openUntil != nil) != step.open {
			t.Fatalf("%s: failures=%d open until=%v, want failures=%d open=%v", step.name, failures, openUntil, step.failures, step.open)
		}
	}
}
