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
	"webhook-service/internal/clock"
	"webhook-service/internal/signature"
)

type task struct {
	id, url, secret string
	body            []byte
	lease           time.Time
}

// Runner owns a small worker pool. Only the explicitly configured receiver URL is eligible.
type Runner struct {
	DatabaseURL string
	AllowedURLs []string
	Clock       clock.Clock
	Logger      *slog.Logger
	Client      *http.Client
}

func NewClient() *http.Client {
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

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
	err = tx.QueryRow(ctx, `WITH candidate AS (
	 SELECT d.id FROM deliveries d JOIN subscriptions s ON s.merchant_id=d.merchant_id
	 WHERE s.enabled AND s.url=ANY($1::text[]) AND ((d.status='pending' AND d.next_attempt_at<=now()) OR (d.status='in_flight' AND d.lease_until<=now()))
	 AND NOT EXISTS (SELECT 1 FROM deliveries active JOIN subscriptions owner ON owner.merchant_id=active.merchant_id
	   WHERE owner.url=s.url AND active.status='in_flight' AND active.lease_until>now())
	 ORDER BY d.next_attempt_at,d.id FOR UPDATE OF d SKIP LOCKED LIMIT 1
	 ), claimed AS (
	 UPDATE deliveries d SET status='in_flight',lease_until=now()+interval '30 seconds',updated_at=now()
	 FROM candidate c WHERE d.id=c.id RETURNING d.id,d.merchant_id,d.body,d.lease_until
	 ) SELECT c.id,s.url,s.secret,c.body,c.lease_until FROM claimed c JOIN subscriptions s ON s.merchant_id=c.merchant_id`, r.AllowedURLs).Scan(&t.id, &t.url, &t.secret, &t.body, &t.lease)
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

func (r *Runner) send(ctx context.Context, t *task) (int, error) {
	allowed := false
	for _, u := range r.AllowedURLs {
		if t.url == u {
			allowed = true
			break
		}
	}
	if !allowed {
		return 0, errors.New("receiver is not allowed")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(t.body))
	if err != nil {
		return 0, err
	}
	ts := r.Clock.Now().Unix()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "highload-webhooks/1")
	req.Header.Set("Webhook-Id", t.id)
	req.Header.Set("Webhook-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("Webhook-Signature", signature.Sign(t.secret, t.id, ts, t.body))
	resp, err := r.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("receiver returned HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

func (r *Runner) finish(ctx context.Context, t *task, code int, sendErr error) error {
	conn, err := pgx.Connect(ctx, r.DatabaseURL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	status := "delivered"
	message := ""
	if sendErr != nil {
		status = "pending"
		message = "delivery failed"
	}
	var httpStatus any
	if code != 0 {
		httpStatus = code
	}
	// The lease value fences out a worker whose claim expired and was taken over.
	_, err = conn.Exec(ctx, `UPDATE deliveries SET status=$3,attempts=attempts+1,lease_until=NULL,
	 next_attempt_at=CASE WHEN $3='pending' THEN now()+interval '1 minute' ELSE next_attempt_at END,
	 last_http_status=$4,last_error=NULLIF($5,''),updated_at=now()
	 WHERE id=$1 AND status='in_flight' AND lease_until=$2`, t.id, t.lease, status, httpStatus, message)
	return err
}

func (r *Runner) worker(ctx context.Context) {
	for ctx.Err() == nil {
		t, err := r.claim(ctx)
		if err != nil && ctx.Err() == nil {
			r.Logger.Error("webhook claim failed", "error", err)
		}
		if t != nil {
			code, sendErr := r.send(ctx, t)
			if err := r.finish(ctx, t, code, sendErr); err != nil && ctx.Err() == nil {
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
