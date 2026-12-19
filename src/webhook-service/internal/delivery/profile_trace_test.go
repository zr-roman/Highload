//go:build webhook_load

package delivery

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// profileTracer measures the real pool acquisitions and advisory-lock calls made
// by claim and finish. It is compiled only into the isolated load-test binary.
type profileTracer struct {
	mu   sync.Mutex
	Pool map[string][]float64
	Lock map[string][]float64
}

type profileOperationKey struct{}
type profileAcquireKey struct{}
type profileQueryKey struct{}
type profileStart struct {
	at        time.Time
	operation string
}

func (p *profileTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	op, _ := ctx.Value(profileOperationKey{}).(string)
	return context.WithValue(ctx, profileAcquireKey{}, profileStart{time.Now(), op})
}
func (p *profileTracer) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	start, ok := ctx.Value(profileAcquireKey{}).(profileStart)
	if !ok || start.operation == "" || data.Err != nil {
		return
	}
	p.mu.Lock()
	p.Pool[start.operation] = append(p.Pool[start.operation], time.Since(start.at).Seconds())
	p.mu.Unlock()
}
func (p *profileTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !strings.Contains(data.SQL, "pg_advisory_xact_lock(727065310605)") {
		return ctx
	}
	op, _ := ctx.Value(profileOperationKey{}).(string)
	return context.WithValue(ctx, profileQueryKey{}, profileStart{time.Now(), op})
}
func (p *profileTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	start, ok := ctx.Value(profileQueryKey{}).(profileStart)
	if !ok || start.operation == "" || data.Err != nil {
		return
	}
	p.mu.Lock()
	p.Lock[start.operation] = append(p.Lock[start.operation], time.Since(start.at).Seconds())
	p.mu.Unlock()
}
