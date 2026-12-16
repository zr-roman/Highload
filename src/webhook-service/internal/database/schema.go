// Package database owns the webhook service schema.
package database

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5"
)

//go:embed schema.sql
var schema string

//go:embed schema_v2.sql
var schemaV2 string

//go:embed schema_v3.sql
var schemaV3 string

//go:embed schema_v4.sql
var schemaV4 string

//go:embed schema_v5.sql
var schemaV5 string

type migration struct {
	version int
	sql     string
}

// Add future migrations in strictly increasing order; never change an already applied migration.
var migrations = []migration{{version: 1, sql: schema}, {version: 2, sql: schemaV2}, {version: 3, sql: schemaV3}, {version: 4, sql: schemaV4}, {version: 5, sql: schemaV5}}

// Apply runs pending migrations atomically. The transaction lock serializes replicas starting together.
func Apply(ctx context.Context, connectionString string) error {
	return applyMigrations(ctx, connectionString, migrations)
}

func applyMigrations(ctx context.Context, connectionString string, steps []migration) error {
	previous := 0
	for _, step := range steps {
		if step.version <= previous || step.sql == "" {
			return fmt.Errorf("webhook migrations must contain nonempty SQL in strictly increasing versions")
		}
		previous = step.version
	}
	conn, err := pgx.Connect(ctx, connectionString)
	if err != nil {
		return fmt.Errorf("connect to webhook database: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin webhook migration: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727065310604)"); err != nil {
		return fmt.Errorf("lock webhook migration: %w", err)
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS webhook_schema_migrations (
		version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		return fmt.Errorf("create migration history: %w", err)
	}
	rows, err := tx.Query(ctx, "SELECT version FROM webhook_schema_migrations ORDER BY version")
	if err != nil {
		return fmt.Errorf("read migration history: %w", err)
	}
	applied := 0
	for rows.Next() {
		var version int
		if err := rows.Scan(&version); err != nil {
			rows.Close()
			return fmt.Errorf("read migration version: %w", err)
		}
		if applied >= len(steps) || version != steps[applied].version {
			rows.Close()
			return fmt.Errorf("unexpected webhook migration version %d", version)
		}
		applied++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("read migration history: %w", err)
	}
	rows.Close()
	for _, step := range steps[applied:] {
		if _, err := tx.Exec(ctx, step.sql); err != nil {
			return fmt.Errorf("apply webhook migration %d: %w", step.version, err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO webhook_schema_migrations (version) VALUES ($1)", step.version); err != nil {
			return fmt.Errorf("record webhook migration %d: %w", step.version, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit webhook migration: %w", err)
	}
	return nil
}
