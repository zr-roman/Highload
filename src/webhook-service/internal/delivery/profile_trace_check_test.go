//go:build webhook_load

package delivery

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Test_ProfileTracer_Separates_Operation_And_Lock(t *testing.T) {
	p := &profileTracer{Pool: map[string][]float64{}, Lock: map[string][]float64{}}
	ctx := context.WithValue(context.Background(), profileOperationKey{}, "claim")
	acquire := p.TraceAcquireStart(ctx, nil, pgxpool.TraceAcquireStartData{})
	p.TraceAcquireEnd(acquire, nil, pgxpool.TraceAcquireEndData{})
	query := p.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT pg_advisory_xact_lock(727065310605)"})
	p.TraceQueryEnd(query, nil, pgx.TraceQueryEndData{})
	unrelated := p.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
	p.TraceQueryEnd(unrelated, nil, pgx.TraceQueryEndData{})
	if len(p.Pool["claim"]) != 1 || len(p.Lock["claim"]) != 1 || len(p.Lock["finish"]) != 0 {
		t.Fatalf("unexpected samples: %+v %+v", p.Pool, p.Lock)
	}
}
