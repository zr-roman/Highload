CREATE INDEX deliveries_dead_merchant_idx ON deliveries (merchant_id, created_at DESC, id) WHERE status = 'dead';
CREATE TABLE webhook_breakers (
    url text PRIMARY KEY,
    failures integer NOT NULL DEFAULT 0 CHECK (failures >= 0),
    open_until timestamptz
);
