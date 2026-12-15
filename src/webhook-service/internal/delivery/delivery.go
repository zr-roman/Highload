// Package delivery sends leased webhook deliveries to an explicitly allowed test receiver.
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
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/address"
	"webhook-service/internal/clock"
	"webhook-service/internal/metrics"
	"webhook-service/internal/signature"
)

type task struct {
	id, url, secret string
	body            []byte
	lease           time.Time
	attempts        int
}

// Runner owns a small worker pool. Only the explicitly configured receiver URL is eligible.
type Runner struct {
	DatabaseURL   string
	AllowedURLs   []string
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
const claimSQL = `WITH eligible AS MATERIALIZED (
 SELECT s.merchant_id FROM subscriptions s
 WHERE s.enabled AND (s.url=ANY($1::text[]) OR $2::boolean)
 AND NOT EXISTS (SELECT 1 FROM webhook_breakers b WHERE b.url=s.url AND b.open_until>now())
 AND NOT EXISTS (SELECT 1 FROM subscriptions owner JOIN deliveries active ON active.merchant_id=owner.merchant_id
   WHERE owner.url=s.url AND active.status='in_flight' AND active.lease_until>now())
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
 UPDATE deliveries d SET status='in_flight',lease_until=now()+interval '30 seconds',updated_at=now()
 FROM candidate c WHERE d.id=c.id RETURNING d.id,d.merchant_id,d.body,d.lease_until,d.attempts
 ) SELECT c.id,s.url,s.secret,c.body,c.lease_until,c.attempts FROM claimed c JOIN subscriptions s ON s.merchant_id=c.merchant_id`

// claim serializes selection briefly across instances; no transaction remains open during HTTP.
// One in-flight delivery per URL preserves worker capacity for other receivers.
func (r *Runner) claim(ctx context.Context) (*task, error) {
	conn, err := pgx.Connect(ctx, r.DatabaseURL)
	if err != nil {
		return nil, err
	}
	defer conn.Close(context.Background())
	var t task
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727065310605)"); err != nil {
		return nil, err
	}
	err = tx.QueryRow(ctx, claimSQL, r.AllowedURLs, r.AddressPolicy != nil).Scan(&t.id, &t.url, &t.secret, &t.body, &t.lease, &t.attempts)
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
	allowed := false
	for _, u := range r.AllowedURLs {
		if t.url == u {
			allowed = true
			break
		}
	}
	if r.AddressPolicy != nil {
		validationCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := r.AddressPolicy.Validate(validationCtx, t.url)
		cancel()
		if err != nil {
			return 0, "", err
		}
		allowed = true
		ctx = address.WithURL(ctx, t.url)
	}
	if !allowed {
		return 0, "", address.ErrBlockedAddress
	}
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
	defer resp.Body.Close()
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
	conn, err := pgx.Connect(ctx, r.DatabaseURL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	p := r.Policy
	if len(p.Schedule) == 0 {
		p = DefaultPolicy()
	}
	if err := p.Validate(); err != nil {
		return err
	}
	status := "delivered"
	message := ""
	now := r.Clock.Now()
	var next any
	if sendErr != nil {
		status = "dead"
		message = errorClass(code, sendErr)
		if code != http.StatusGone {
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
	if code != 0 {
		httpStatus = code
	}
	// The lease value fences out a worker whose claim expired and was taken over.
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727065310605)"); err != nil {
		return err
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
	if code == http.StatusGone {
		if _, err = tx.Exec(ctx, "UPDATE subscriptions SET enabled=false,updated_at=now() WHERE merchant_id=$1 AND url=$2", merchant, t.url); err != nil {
			return err
		}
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
			started := time.Now()
			code, retryAfter, sendErr := r.send(ctx, t)
			metrics.Default.Observe(time.Since(started), sendErr == nil)
			if err := r.finishWithRetry(ctx, t, code, retryAfter, sendErr); err != nil && ctx.Err() == nil {
				metrics.Default.WriteError()
				r.Logger.Error("webhook result failed", "error", err)
			}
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
	done := make(chan struct{}, 4)
	for i := 0; i < 4; i++ {
		go func() { r.worker(ctx); done <- struct{}{} }()
	}
	for i := 0; i < 4; i++ {
		<-done
	}
}
