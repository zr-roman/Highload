package database

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestMigrationRepairsDisabledSubscriptions(t *testing.T) {
	base := os.Getenv("WEBHOOK_TEST_DATABASE_URL")
	if base == "" {
		t.Fatal("WEBHOOK_TEST_DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(context.Background()) }()
	name := fmt.Sprintf("disabled_migration_%d", time.Now().UnixNano())
	ident := pgx.Identifier{name}.Sanitize()
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+ident); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec(context.Background(), "DROP SCHEMA "+ident+" CASCADE") }()
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()
	db := u.String()
	if err = applyMigrations(ctx, db, migrations[:3]); err != nil {
		t.Fatal(err)
	}
	c, err := pgx.Connect(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close(context.Background()) }()
	_, err = c.Exec(ctx, `INSERT INTO subscriptions (merchant_id,url,secret,enabled) VALUES (1,'http://one','s',false),(2,'http://two','s',true);
	 INSERT INTO deliveries (id,payment_id,merchant_id,type,body,status,lease_until) VALUES
	 ('old-pending','00000000-0000-4000-8000-000000000001',1,'payment.captured','x','pending',NULL),
	 ('old-flight','00000000-0000-4000-8000-000000000002',1,'payment.captured','x','in_flight',now()+interval '1 minute'),
	 ('old-sent','00000000-0000-4000-8000-000000000003',1,'payment.captured','x','delivered',NULL),
	 ('enabled','00000000-0000-4000-8000-000000000004',2,'payment.captured','x','pending',NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	if err = Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	var dead, sent, enabled int
	if err = c.QueryRow(ctx, `SELECT count(*) FILTER (WHERE id IN ('old-pending','old-flight') AND status='dead' AND last_error='subscription_disabled' AND lease_until IS NULL),count(*) FILTER (WHERE id='old-sent' AND status='delivered'),count(*) FILTER (WHERE id='enabled' AND status='pending') FROM deliveries`).Scan(&dead, &sent, &enabled); err != nil || dead != 2 || sent != 1 || enabled != 1 {
		t.Fatalf("repair dead=%d sent=%d enabled=%d err=%v", dead, sent, enabled, err)
	}
}
