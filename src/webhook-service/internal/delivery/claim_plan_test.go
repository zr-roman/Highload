package delivery

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"webhook-service/internal/database"
)

// Explain the actual mutating claim inside a rolled-back transaction against a skewed queue.
func TestClaimPlanWithHundredThousandBlockedDeliveries(t *testing.T) {
	base := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("WEBHOOK_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	ident := pgx.Identifier{fmt.Sprintf("claim_plan_%d", time.Now().UnixNano())}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+ident); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(context.Background(), "DROP SCHEMA "+ident+" CASCADE")
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", strings.Trim(ident, `"`))
	u.RawQuery = q.Encode()
	db := u.String()
	if err = database.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	c, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	_, err = c.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret) VALUES (1,'http://slow','s'),(2,'http://fast','s'),(3,'http://slow','s');
	INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,lease_until) VALUES ('busy',md5('busy')::uuid,3,'payment.captured','x','in_flight',now()+interval '10 minutes');
	INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,next_attempt_at)
	SELECT 'hot_'||i,md5('hot'||i)::uuid,1,'payment.captured','x','pending',now()-interval '2 minutes' FROM generate_series(1,100000) AS i;
	INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,next_attempt_at) VALUES ('fast',md5('fast')::uuid,2,'payment.captured','x','pending',now()-interval '1 minute');
	ANALYZE subscriptions; ANALYZE deliveries; ANALYZE webhook_breakers;`)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727065310605)"); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err = tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+claimSQL, []string{"http://slow", "http://fast"}, false).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var plan []struct {
		Plan          map[string]any `json:"Plan"`
		ExecutionTime float64        `json:"Execution Time"`
	}
	if err = json.Unmarshal(raw, &plan); err != nil || len(plan) != 1 {
		t.Fatalf("invalid EXPLAIN: %v", err)
	}
	var visited float64
	usedIndex := false
	var nodes []string
	var walk func(map[string]any)
	walk = func(n map[string]any) {
		if n["Relation Name"] == "deliveries" {
			loops, _ := n["Actual Loops"].(float64)
			rows, _ := n["Actual Rows"].(float64)
			removed, _ := n["Rows Removed by Filter"].(float64)
			visited += (rows + removed) * loops
			nodes = append(nodes, fmt.Sprintf("node=%v alias=%v index=%v rows=%.0f removed=%.0f loops=%.0f", n["Node Type"], n["Alias"], n["Index Name"], rows, removed, loops))
		}
		if n["Index Name"] == "deliveries_merchant_pending_due_idx" {
			usedIndex = true
		}
		if children, ok := n["Plans"].([]any); ok {
			for _, child := range children {
				if m, ok := child.(map[string]any); ok {
					walk(m)
				}
			}
		}
	}
	walk(plan[0].Plan)
	if !usedIndex || visited > 1000 {
		t.Fatalf("claim scanned too much: rows=%.0f index=%v nodes=%v", visited, usedIndex, nodes)
	}
	t.Logf("EXPLAIN ANALYZE: 100000 blocked pending, delivery rows visited %.0f, execution %.3f ms", visited, plan[0].ExecutionTime)
	r := Runner{DatabaseURL: db, AllowedURLs: []string{"http://slow", "http://fast"}}
	got, err := r.claim(ctx)
	if err != nil || got == nil || got.id != "fast" {
		t.Fatalf("wrong eligible delivery: %+v error %v", got, err)
	}
	next, err := r.claim(ctx)
	if err != nil || next != nil {
		t.Fatalf("busy URLs must remain blocked: %+v error %v", next, err)
	}
	// Also inspect the opposite case: once the busy URL clears, selecting its first
	// delivery must not sort or visit its entire 100000-row queue.
	if _, err = c.Exec(ctx, "UPDATE deliveries SET status='delivered',lease_until=NULL WHERE id='busy'"); err != nil {
		t.Fatal(err)
	}
	tx, err = c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727065310605)"); err != nil {
		t.Fatal(err)
	}
	if err = tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+claimSQL, []string{"http://slow", "http://fast"}, false).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &plan); err != nil || len(plan) != 1 {
		t.Fatalf("invalid EXPLAIN: %v", err)
	}
	visited = 0
	usedIndex = false
	nodes = nil
	walk(plan[0].Plan)
	if !usedIndex || visited > 1000 {
		t.Fatalf("unblocked backlog scanned too much: rows=%.0f index=%v nodes=%v", visited, usedIndex, nodes)
	}
	t.Logf("EXPLAIN ANALYZE: 100000 unblocked pending, delivery rows visited %.0f, execution %.3f ms", visited, plan[0].ExecutionTime)
	got, err = r.claim(ctx)
	if err != nil || got == nil || !strings.HasPrefix(got.id, "hot_") {
		t.Fatalf("unblocked delivery: %+v error %v", got, err)
	}
}
