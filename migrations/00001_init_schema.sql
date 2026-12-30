-- +goose Up
CREATE TABLE tenants (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL,
    api_key_hash bytea NOT NULL,
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'PAUSED')),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE endpoints (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id uuid NOT NULL REFERENCES tenants,
    url text NOT NULL,
    subscribed_events text[] NOT NULL CHECK (cardinality(subscribed_events) > 0),
    signing_secret_current text NOT NULL,
    signing_secret_next text,
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'PAUSED', 'QUARANTINED')),
    next_allowed_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, id)
);
CREATE INDEX endpoint_subscriptions_idx ON endpoints (tenant_id) WHERE status = 'ACTIVE';
CREATE TABLE events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id text NOT NULL,
    tenant_id uuid NOT NULL REFERENCES tenants,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    occurred_at timestamptz NOT NULL,
    email_recipient text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, event_id),
    UNIQUE (tenant_id, id)
);
CREATE TABLE deliveries (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    channel text NOT NULL CHECK (channel IN ('WEBHOOK', 'EMAIL')),
    target text NOT NULL,
    endpoint_id uuid,
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'RETRYING', 'DELIVERED', 'DLQ', 'FAILED')),
    attempt_count integer NOT NULL DEFAULT 0,
    version bigint NOT NULL DEFAULT 1,
    run integer NOT NULL DEFAULT 1,
    send_key uuid NOT NULL DEFAULT gen_random_uuid(),
    trace_id text NOT NULL,
    next_retry_at timestamptz,
    last_error text,
    provider_message_id text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id, event_id) REFERENCES events (tenant_id, id),
    FOREIGN KEY (tenant_id, endpoint_id) REFERENCES endpoints (tenant_id, id),
    CHECK ((channel = 'WEBHOOK' AND endpoint_id IS NOT NULL) OR
           (channel = 'EMAIL' AND endpoint_id IS NULL)),
    UNIQUE (event_id, channel, target)
);
CREATE INDEX delivery_cursor_idx ON deliveries (tenant_id, created_at DESC, id DESC);
CREATE TABLE outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery_id uuid NOT NULL REFERENCES deliveries,
    version bigint NOT NULL,
    route text NOT NULL CHECK (route IN ('WEBHOOK', 'EMAIL', 'WEBHOOK.DLQ', 'EMAIL.DLQ')),
    trace_id text NOT NULL,
    available_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (delivery_id, version, route)
);
CREATE INDEX outbox_available_idx ON outbox (available_at, id);

-- +goose Down
DROP TABLE outbox, deliveries, events, endpoints, tenants;
