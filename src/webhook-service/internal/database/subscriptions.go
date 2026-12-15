package database

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// LockDeliveryQueue serializes claims, completion, disabling and replay.
func LockDeliveryQueue(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727065310605)")
	return err
}

// DisableSubscription must be called under LockDeliveryQueue. An optional URL fences stale 410 responses.
func DisableSubscription(ctx context.Context, tx pgx.Tx, merchant int64, expectedURL *string) (bool, error) {
	tag, err := tx.Exec(ctx, `UPDATE subscriptions SET enabled=false,updated_at=now() WHERE merchant_id=$1 AND ($2::text IS NULL OR url=$2)`, merchant, expectedURL)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	_, err = tx.Exec(ctx, `UPDATE deliveries SET status='dead',lease_until=NULL,last_error='subscription_disabled',updated_at=now() WHERE merchant_id=$1 AND status IN ('pending','in_flight')`, merchant)
	return err == nil, err
}
