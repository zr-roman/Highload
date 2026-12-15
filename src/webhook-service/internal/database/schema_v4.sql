-- Repair previously stranded work. An expired/active lease is invalidated; its HTTP request may already have arrived.
SELECT pg_advisory_xact_lock(727065310605);
UPDATE deliveries d SET status='dead',lease_until=NULL,last_error='subscription_disabled',updated_at=now()
FROM subscriptions s WHERE s.merchant_id=d.merchant_id AND NOT s.enabled AND d.status IN ('pending','in_flight');
