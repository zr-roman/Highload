-- Bound work per eligible merchant instead of scanning the blocked receiver's whole backlog.
CREATE INDEX deliveries_merchant_pending_due_idx ON deliveries (merchant_id, next_attempt_at, id) WHERE status='pending';
CREATE INDEX deliveries_merchant_inflight_lease_idx ON deliveries (merchant_id, lease_until, id) WHERE status='in_flight';
CREATE INDEX subscriptions_url_merchant_idx ON subscriptions (url, merchant_id);
-- The global ordering indexes encourage scans across other merchants' backlogs.
DROP INDEX deliveries_pending_due_idx;
DROP INDEX deliveries_in_flight_lease_idx;
