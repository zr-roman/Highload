-- Preserve deduplication after the full delivery payload has been removed.
CREATE TABLE webhook_delivery_tombstones (
    id text PRIMARY KEY,
    payment_id uuid NOT NULL,
    type text NOT NULL,
    UNIQUE (payment_id, type)
);
CREATE INDEX deliveries_delivered_retention_idx ON deliveries (updated_at, id) WHERE status = 'delivered';
