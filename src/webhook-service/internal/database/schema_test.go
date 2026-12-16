package database

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestRejectInvalidMigrationSequence(t *testing.T) {
	for _, steps := range [][]migration{
		{{version: 0, sql: "SELECT 1"}},
		{{version: 1, sql: ""}},
		{{version: 2, sql: "SELECT 1"}, {version: 1, sql: "SELECT 1"}},
		{{version: 1, sql: "SELECT 1"}, {version: 1, sql: "SELECT 1"}},
	} {
		if err := applyMigrations(context.Background(), "unused", steps); err == nil || !strings.Contains(err.Error(), "strictly increasing") {
			t.Fatalf("invalid migration sequence: %v", err)
		}
	}
	invalid := append(append([]migration(nil), migrations...), migration{version: 7, sql: "SELECT 1"})
	if err := applyMigrations(context.Background(), "unused", invalid); err == nil || !strings.Contains(err.Error(), "minimum compatible") {
		t.Fatalf("undeclared compatibility: %v", err)
	}
}

// Uses a uniquely named schema in an explicitly supplied test database; never alters other schemas.
func TestSchemaOnPostgres(t *testing.T) {
	base := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("WEBHOOK_TEST_DATABASE_URL is required: set it to an isolated test PostgreSQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	random := make([]byte, 8)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	name := "webhook_test_" + hex.EncodeToString(random)
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// conn is closed by defer before cleanup, so use a new connection for the uniquely generated schema.
		c, err := pgx.Connect(context.Background(), base)
		if err != nil {
			t.Errorf("connect for cleanup: %v", err)
			return
		}
		defer func() { _ = c.Close(context.Background()) }()
		if _, err := c.Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE"); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()
	testURL := u.String()
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- Apply(ctx, testURL) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	// The Kubernetes manifest supplies the password separately from the URL via PGPASSWORD.
	if password, ok := u.User.Password(); ok {
		t.Setenv("PGPASSWORD", password)
		u.User = url.User(u.User.Username())
		if err := Apply(ctx, u.String()); err != nil {
			t.Fatalf("apply with PGPASSWORD: %v", err)
		}
	}
	c, err := pgx.Connect(ctx, testURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	var count int
	if err := c.QueryRow(ctx, "SELECT count(*) FROM webhook_schema_migrations WHERE version = 1").Scan(&count); err != nil || count != 1 {
		t.Fatalf("migration count=%d, err=%v", count, err)
	}
	steps := append(append([]migration(nil), migrations...), migration{version: 7, sql: "CREATE INDEX test_dead_idx ON deliveries (id) WHERE status = 'dead'", minCompatibleVersion: 6})
	if err := applyMigrations(ctx, testURL, steps); err != nil {
		t.Fatalf("upgrade to version 7: %v", err)
	}
	if err := applyMigrations(ctx, testURL, steps); err != nil {
		t.Fatalf("repeat version 7: %v", err)
	}
	if err := applyMigrations(ctx, testURL, migrations); err != nil {
		t.Fatalf("older application rejected a compatible newer schema: %v", err)
	}
	if err := c.QueryRow(ctx, "SELECT count(*) FROM webhook_schema_migrations WHERE version IN (1, 2, 3, 4, 5, 6, 7)").Scan(&count); err != nil || count != 7 {
		t.Fatalf("migration count=%d, err=%v", count, err)
	}
	var indexExists bool
	if err := c.QueryRow(ctx, "SELECT to_regclass('test_dead_idx') IS NOT NULL").Scan(&indexExists); err != nil || !indexExists {
		t.Fatalf("version 7 index exists=%t, err=%v", indexExists, err)
	}
	if _, err := c.Exec(ctx, "INSERT INTO webhook_schema_migrations(version) VALUES (8); INSERT INTO webhook_migration_compatibility VALUES (8,8)"); err != nil {
		t.Fatal(err)
	}
	if err := applyMigrations(ctx, testURL, migrations); err == nil || !strings.Contains(err.Error(), "requires application schema version 8") {
		t.Fatalf("incompatible migration: %v", err)
	}
	if _, err := c.Exec(ctx, "DELETE FROM webhook_migration_compatibility WHERE version=8"); err != nil {
		t.Fatal(err)
	}
	if err := applyMigrations(ctx, testURL, migrations); err == nil || !strings.Contains(err.Error(), "no compatibility declaration") {
		t.Fatalf("missing declaration: %v", err)
	}
	if _, err := c.Exec(ctx, "DELETE FROM webhook_schema_migrations WHERE version=8; INSERT INTO webhook_schema_migrations(version) VALUES (9)"); err != nil {
		t.Fatal(err)
	}
	if err := applyMigrations(ctx, testURL, migrations); err == nil || !strings.Contains(err.Error(), "unexpected webhook migration version 9") {
		t.Fatalf("missing migration: %v", err)
	}
	if _, err := c.Exec(ctx, "DELETE FROM webhook_schema_migrations WHERE version=9"); err != nil {
		t.Fatal(err)
	}
	failing := append(append([]migration(nil), steps...), migration{version: 8, sql: "CREATE TABLE rollback_probe (id int); SELECT missing_function()", minCompatibleVersion: 6})
	if err := applyMigrations(ctx, testURL, failing); err == nil {
		t.Fatal("invalid migration unexpectedly succeeded")
	}
	var rolledBack bool
	if err := c.QueryRow(ctx, "SELECT to_regclass('rollback_probe') IS NULL AND NOT EXISTS (SELECT 1 FROM webhook_schema_migrations WHERE version = 8)").Scan(&rolledBack); err != nil || !rolledBack {
		t.Fatalf("failed migration was not rolled back, err=%v", err)
	}
	if _, err := c.Exec(ctx, `INSERT INTO subscriptions (merchant_id, url, secret) VALUES (1, 'https://example.invalid', 'test')`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, `INSERT INTO deliveries (id, payment_id, merchant_id, type, body, status)
		SELECT 'old-' || n, gen_random_uuid(), 1, 'payment.captured', decode('7b7d','hex'), 'delivered'
		FROM generate_series(1, 10000) n`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, `INSERT INTO deliveries (id, payment_id, merchant_id, type, body)
		VALUES ('pending', '0192f0c8-0000-7000-8000-000000000001', 1, 'payment.captured', decode('7b7d','hex'))`); err != nil {
		t.Fatal(err)
	}
	var body []byte
	var status string
	var attempts int
	if err := c.QueryRow(ctx, "SELECT body, status, attempts FROM deliveries WHERE id = 'pending'").Scan(&body, &status, &attempts); err != nil || string(body) != "{}" || status != "pending" || attempts != 0 {
		t.Fatalf("incorrect stored body or defaults: body=%q status=%q attempts=%d err=%v", body, status, attempts, err)
	}
	if _, err := c.Exec(ctx, "UPDATE deliveries SET status = 'unknown' WHERE id = 'pending'"); err == nil {
		t.Fatal("invalid delivery status accepted")
	}
	if _, err := c.Exec(ctx, `INSERT INTO deliveries (id, payment_id, merchant_id, type, body)
		VALUES ('duplicate', '0192f0c8-0000-7000-8000-000000000001', 1, 'payment.captured', decode('7b7d','hex'))`); err == nil {
		t.Fatal("duplicate payment/type accepted")
	}
	if _, err := c.Exec(ctx, "ANALYZE deliveries"); err != nil {
		t.Fatal(err)
	}
	rows, err := c.Query(ctx, "EXPLAIN SELECT id FROM deliveries WHERE merchant_id = 1 AND status = 'pending' AND next_attempt_at <= now() ORDER BY next_attempt_at, id LIMIT 20")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan.String(), "deliveries_merchant_pending_due_idx") {
		t.Fatalf("pending index not used: %s", plan.String())
	}
}
