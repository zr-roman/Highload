// Package delivery sends leased webhook deliveries to validated receiver addresses.
package delivery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
	"webhook-service/internal/database"
	"webhook-service/internal/metrics"
	"webhook-service/internal/signature"
)

type task struct {
	id, url, secret string
	body            []byte
	lease           time.Time
	attempts        int
}

// Runner owns the delivery workers and their PostgreSQL connection pool.
type Runner struct {
	DatabaseURL   string
	Workers       int
	PoolMaxConns  int
	Lease         time.Duration
	ClaimTimeout  time.Duration
	PerURL        int
	poolOnce      sync.Once
	pool          *pgxpool.Pool
	poolErr       error
	Clock         clock.Clock
	Logger        *slog.Logger
	Client        *http.Client
	Policy        Policy
	AddressPolicy *address.Policy
}

func NewClient() *http.Client {
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func NewSecureClient(policy *address.Policy) *http.Client {
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil, DialContext: policy.Dial, DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// claimSQL excludes busy/open URLs before looking up at most one due delivery per eligible merchant.
// The materialized boundary prevents a blocked URL's pending backlog from being scanned.
// The lease starts at clock_timestamp(): now() is the start of the transaction, before the wait for the queue lock.
// The conditions keep now(): the volatile clock_timestamp() cannot be used as an index condition.
const claimSQL = `WITH eligible AS MATERIALIZED (
 SELECT s.merchant_id FROM subscriptions s
 WHERE s.enabled
 AND NOT EXISTS (SELECT 1 FROM webhook_breakers b WHERE b.url=s.url AND b.open_until>now())
 AND (SELECT count(*) FROM subscriptions owner JOIN deliveries active ON active.merchant_id=owner.merchant_id
   WHERE owner.url=s.url AND active.status='in_flight' AND active.lease_until>now()) < $1
 ), candidate AS (
 SELECT d.id FROM eligible e
 CROSS JOIN LATERAL (
   (SELECT id,next_attempt_at AS due FROM deliveries WHERE merchant_id=e.merchant_id AND status='pending' AND next_attempt_at<=now() ORDER BY next_attempt_at,id LIMIT 1)
   UNION ALL
   (SELECT id,lease_until AS due FROM deliveries WHERE merchant_id=e.merchant_id AND status='in_flight' AND lease_until<=now() ORDER BY lease_until,id LIMIT 1)
   ORDER BY due,id LIMIT 1
 ) next_delivery JOIN deliveries d ON d.id=next_delivery.id
 ORDER BY next_delivery.due,next_delivery.id FOR UPDATE OF d SKIP LOCKED LIMIT 1
 ), claimed AS (
 UPDATE deliveries d SET status='in_flight',lease_until=clock_timestamp()+($2::bigint * interval '1 microsecond'),updated_at=now()
 FROM candidate c WHERE d.id=c.id RETURNING d.id,d.merchant_id,d.body,d.lease_until,d.attempts
 ) SELECT c.id,s.url,s.secret,c.body,c.lease_until,c.attempts FROM claimed c JOIN subscriptions s ON s.merchant_id=c.merchant_id`

// claim serializes selection briefly across instances; no transaction remains open during HTTP.
// The per-URL limit preserves worker capacity for other receivers.
// The time limit covers the lock wait and the commit, so a slow claim cannot use up the lease before the request.
// If the commit did succeed after a timeout, the delivery is claimed again once its lease expires.
func (r *Runner) claim(ctx context.Context) (*task, error) {
	pool, err := r.databasePool(ctx)
	if err != nil {
		return nil, err
	}
	// The pool above keeps the worker's context: it must outlive this claim.
	ctx, cancel := context.WithTimeout(ctx, r.claimTimeout())
	defer cancel()
	var t task
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = database.LockDeliveryQueue(ctx, tx); err != nil {
		return nil, err
	}
	err = tx.QueryRow(ctx, claimSQL, r.urlLimit(), r.leaseDuration().Microseconds()).Scan(&t.id, &t.url, &t.secret, &t.body, &t.lease, &t.attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &t, nil
}

func (r *Runner) send(ctx context.Context, t *task) (int, string, error) {
	if r.AddressPolicy == nil {
		return 0, "", address.ErrBlockedAddress
	}
	validationCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	err := r.AddressPolicy.Validate(validationCtx, t.url)
	cancel()
	if err != nil {
		return 0, "", err
	}
	ctx = address.WithURL(ctx, t.url)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(t.body))
	if err != nil {
		return 0, "", err
	}
	ts := r.Clock.Now().Unix()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "highload-webhooks/1")
	req.Header.Set("Webhook-Id", t.id)
	req.Header.Set("Webhook-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("Webhook-Signature", signature.Sign(t.secret, t.id, ts, t.body))
	resp, err := r.Client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, resp.Header.Get("Retry-After"), fmt.Errorf("receiver returned HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, "", nil
}

func (r *Runner) finish(ctx context.Context, t *task, code int, sendErr error) error {
	return r.finishWithRetry(ctx, t, code, "", sendErr)
}

func (r *Runner) finishWithRetry(ctx context.Context, t *task, code int, retryAfter string, sendErr error) error {
	pool, err := r.databasePool(ctx)
	if err != nil {
		return err
	}
	p := r.Policy
	if len(p.Schedule) == 0 {
		p = DefaultPolicy()
	}
	if err := p.Validate(); err != nil {
		return err
	}
	status := "delivered"
	message := ""
	invalidAddress := errors.Is(sendErr, address.ErrBlockedAddress) || errors.Is(sendErr, address.ErrInvalidAddress)
	now := r.Clock.Now()
	var next any
	if sendErr != nil {
		status = "dead"
		message = errorClass(code, sendErr)
		if code != http.StatusGone && !invalidAddress {
			if code != http.StatusTooManyRequests && code != http.StatusServiceUnavailable {
				retryAfter = ""
			}
			if scheduled, ok := p.next(now, t.attempts+1, retryAfter, randomJitter()); ok {
				status = "pending"
				next = scheduled
			}
		}
	}
	var httpStatus any
	if storableStatus(code) {
		httpStatus = code
	}
	// The lease value fences out a worker whose claim expired and was taken over.
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err = database.LockDeliveryQueue(ctx, tx); err != nil {
		return err
	}
	if code == http.StatusGone || invalidAddress {
		var currentURL string
		var enabled bool
		err = tx.QueryRow(ctx, `SELECT s.url,s.enabled FROM deliveries d JOIN subscriptions s USING (merchant_id)
		 WHERE d.id=$1 AND d.status='in_flight' AND d.lease_until=$2 FOR UPDATE OF d,s`, t.id, t.lease).Scan(&currentURL, &enabled)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if enabled && currentURL != t.url {
			// The failure applies to the old receiver; the replacement gets an immediate attempt.
			status, next = "pending", now
		}
	}
	var merchant int64
	err = tx.QueryRow(ctx, `UPDATE deliveries SET status=$3,attempts=attempts+1,lease_until=NULL,
	 next_attempt_at=COALESCE($6::timestamptz,next_attempt_at),last_http_status=$4,
	 last_error=CASE WHEN $3='delivered' THEN last_error ELSE NULLIF($5,'') END,updated_at=now()
	 WHERE id=$1 AND status='in_flight' AND lease_until=$2 RETURNING merchant_id`, t.id, t.lease, status, httpStatus, message, next).Scan(&merchant)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if code == http.StatusGone && status != "pending" {
		if _, err = database.DisableSubscription(ctx, tx, merchant, &t.url); err != nil {
			return err
		}
	} else if code == http.StatusGone || invalidAddress {
		// Address policy failures and obsolete 410s do not indicate receiver availability.
	} else if sendErr == nil {
		if _, err = tx.Exec(ctx, "DELETE FROM webhook_breakers WHERE url=$1", t.url); err != nil {
			return err
		}
	} else {
		if _, err = tx.Exec(ctx, `INSERT INTO webhook_breakers (url,failures,open_until) VALUES ($1,1,CASE WHEN $2<=1 THEN $3::timestamptz ELSE NULL END)
		 ON CONFLICT(url) DO UPDATE SET failures=webhook_breakers.failures+1,open_until=CASE WHEN webhook_breakers.failures+1 >= $2 THEN $3::timestamptz ELSE NULL END`, t.url, p.BreakerThreshold, now.Add(p.BreakerPause)); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (r *Runner) worker(ctx context.Context) {
	for ctx.Err() == nil {
		t, err := r.claim(ctx)
		if err != nil && ctx.Err() == nil {
			r.Logger.Error("webhook claim failed", "error", err)
		}
		if t != nil {
			// Complete a claimed request on shutdown, bounded by the grace period.
			flightCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			started := time.Now()
			code, retryAfter, sendErr := r.send(flightCtx, t)
			metrics.Default.Observe(time.Since(started), sendErr == nil)
			if code != 0 && !storableStatus(code) {
				r.Logger.Warn("webhook receiver returned a nonstandard HTTP status", "status", code)
			}
			if err := r.finishWithRetry(flightCtx, t, code, retryAfter, sendErr); err != nil {
				metrics.Default.WriteError()
				r.Logger.Error("webhook result failed", "error", err)
			}
			cancel()
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// Run stops all workers before returning. Interrupted leases become available after expiration.
func (r *Runner) Run(ctx context.Context) {
	workers := r.workerCount()
	done := make(chan struct{}, workers)
	for i := 0; i < workers; i++ {
		go func() { r.worker(ctx); done <- struct{}{} }()
	}
	for i := 0; i < workers; i++ {
		<-done
	}
	if r.pool != nil {
		r.pool.Close()
	}
}

func (r *Runner) databasePool(ctx context.Context) (*pgxpool.Pool, error) {
	r.poolOnce.Do(func() {
		var cfg *pgxpool.Config
		cfg, r.poolErr = poolConfig(r.DatabaseURL, r.workerCount(), r.PoolMaxConns)
		if r.poolErr == nil {
			r.pool, r.poolErr = pgxpool.NewWithConfig(ctx, cfg)
		}
	})
	return r.pool, r.poolErr
}

func (r *Runner) workerCount() int {
	if r.Workers == 0 {
		return 4
	}
	return r.Workers
}

func poolConfig(databaseURL string, workers, maxConns int) (*pgxpool.Config, error) {
	if workers < 1 || workers > 128 {
		return nil, fmt.Errorf("delivery workers must be between 1 and 128")
	}
	if maxConns == 0 {
		maxConns = min(workers, 16)
	}
	if maxConns < 1 || maxConns > workers {
		return nil, fmt.Errorf("delivery pool size must be between 1 and the number of workers")
	}
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = int32(maxConns)
	if cfg.MinConns > cfg.MaxConns || cfg.MinIdleConns > cfg.MaxConns {
		return nil, fmt.Errorf("delivery pool minimum cannot exceed its maximum")
	}
	return cfg, nil
}

// ValidatePoolConfig checks pool limits before starting workers.
func ValidatePoolConfig(databaseURL string, workers, maxConns int) error {
	_, err := poolConfig(databaseURL, workers, maxConns)
	return err
}

func (r *Runner) urlLimit() int {
	if r.PerURL == 0 {
		return 1
	}
	return r.PerURL
}

// claimTimeout leaves at least 10 seconds of the shortest configurable lease (15s): the limit of sending and finishing.
func (r *Runner) claimTimeout() time.Duration {
	if r.ClaimTimeout == 0 {
		return 5 * time.Second
	}
	return r.ClaimTimeout
}

func (r *Runner) leaseDuration() time.Duration {
	if r.Lease == 0 {
		return 30 * time.Second
	}
	return r.Lease
}
