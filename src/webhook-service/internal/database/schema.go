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

// Apply creates version 1 atomically. The transaction lock serializes replicas starting together.
func Apply(ctx context.Context, connectionString string) error {
	conn, err := pgx.Connect(ctx, connectionString)
	if err != nil {
		return fmt.Errorf("connect to webhook database: %w", err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin webhook migration: %w", err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727065310604)"); err != nil {
		return fmt.Errorf("lock webhook migration: %w", err)
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS webhook_schema_migrations (
		version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		return fmt.Errorf("create migration history: %w", err)
	}
	var applied bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM webhook_schema_migrations WHERE version = 1)").Scan(&applied); err != nil {
		return fmt.Errorf("read migration history: %w", err)
	}
	if !applied {
		if _, err := tx.Exec(ctx, schema); err != nil {
			return fmt.Errorf("apply webhook schema: %w", err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO webhook_schema_migrations (version) VALUES (1)"); err != nil {
			return fmt.Errorf("record webhook migration: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit webhook migration: %w", err)
	}
	return nil
}
