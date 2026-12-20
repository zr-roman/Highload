package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Each attempt keeps the 20 s limit the single migration call had before retries were added.
const schemaAttemptTimeout = 20 * time.Second

// SQLSTATE 57P03 cannot_connect_now: the server answers but is still starting up or recovering.
const cannotConnectNow = "57P03"

// applySchemaWithRetry repeats only temporary failures to connect. On 19.12.2026 the pod started 4 s before the
// pg-rw Service had a ready primary (connection refused) and exited; on 20.12.2026 after a cluster start it hit
// a DNS error for pg-rw and went into CrashLoopBackOff (docs/stage-6-exercises.md). The whole loop, attempts
// included, is bounded by maxWait, so a hanging connect cannot stretch the start past the startupProbe. A failed
// migration or a definite answer from the server (wrong password, missing database) is not retried: waiting
// will not fix it, and failing at once shows the real cause instead of a minute of identical warnings.
func applySchemaWithRetry(ctx context.Context, apply func(context.Context) error, wait func(context.Context, time.Duration) error, maxWait time.Duration, logger *slog.Logger) error {
	loopCtx := ctx // maxWait 0 is the fail-fast start: one attempt with its own limit only
	if maxWait > 0 {
		var cancelLoop context.CancelFunc
		loopCtx, cancelLoop = context.WithTimeout(ctx, maxWait)
		defer cancelLoop()
	}
	delay := time.Second
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(loopCtx, schemaAttemptTimeout)
		err := apply(attemptCtx)
		cancel()
		if err == nil || !temporaryConnectError(err) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if maxWait == 0 || loopCtx.Err() != nil {
			return fmt.Errorf("webhook database not reachable within %s: %w", maxWait, err)
		}
		logger.Warn("webhook database is not reachable yet, retrying", "attempt", attempt, "retry_in", delay, "error", err)
		if waitErr := wait(loopCtx, delay); waitErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("webhook database not reachable within %s: %w", maxWait, err)
		}
		delay = min(2*delay, 10*time.Second)
	}
}

// temporaryConnectError allows a retry only for failures recognised as temporary: a DNS error (the pg-rw Service
// may appear after the pod), a refused or unreachable dial, an attempt timeout, or the server saying it is
// starting up. Everything else stops the service at once, including TLS and certificate errors and server
// answers such as 28P01: pgx wraps all of them in *pgconn.ConnectError (checked against local PostgreSQL on
// 20.12.2026 with a wrong password and with sslmode=verify-full), so that type alone is not enough.
func temporaryConnectError(err error) bool {
	var connectErr *pgconn.ConnectError
	if !errors.As(err, &connectErr) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == cannotConnectNow
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	return pgconn.Timeout(err)
}

// sleepContext stops waiting on SIGTERM or when the overall limit runs out.
func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
