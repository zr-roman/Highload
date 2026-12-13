-- Version 1: event bodies are stored as bytes so retries send exactly the same payload.
CREATE TABLE IF NOT EXISTS subscriptions (
    merchant_id bigint PRIMARY KEY CHECK (merchant_id > 0),
    url text NOT NULL CHECK (url <> ''),
    secret text NOT NULL CHECK (secret <> ''),
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS deliveries (
    id text PRIMARY KEY CHECK (id <> ''),
    payment_id uuid NOT NULL,
    merchant_id bigint NOT NULL CHECK (merchant_id > 0),
    type text NOT NULL CHECK (type IN ('payment.captured', 'payment.declined', 'payment.voided')),
    body bytea NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'in_flight', 'delivered', 'dead')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_until timestamptz,
    last_http_status integer CHECK (last_http_status BETWEEN 100 AND 599),
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (payment_id, type)
) WITH (fillfactor = 80);

CREATE INDEX IF NOT EXISTS deliveries_pending_due_idx
    ON deliveries (next_attempt_at, id) WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS deliveries_in_flight_lease_idx
    ON deliveries (lease_until, id) WHERE status = 'in_flight';
