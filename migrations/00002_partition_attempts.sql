-- +goose Up
CREATE TABLE delivery_attempts (
    id bigint GENERATED ALWAYS AS IDENTITY,
    delivery_id uuid NOT NULL REFERENCES deliveries,
    run integer NOT NULL,
    attempt_number integer NOT NULL,
    status_code integer,
    latency_ms bigint NOT NULL CHECK (latency_ms >= 0),
    error_message text,
    attempted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (attempted_at, id)
) PARTITION BY RANGE (attempted_at);
CREATE INDEX delivery_attempt_cursor_idx ON delivery_attempts (delivery_id, attempted_at DESC, id DESC);

-- +goose StatementBegin
DO $$
DECLARE
    start_at timestamp;
    n integer;
BEGIN
    FOR n IN -1..12 LOOP
        start_at := date_trunc('month', now() AT TIME ZONE 'UTC') + make_interval(months => n);
        EXECUTE format(
            'CREATE TABLE %I PARTITION OF delivery_attempts FOR VALUES FROM (%L) TO (%L)',
            'delivery_attempts_' || to_char(start_at, 'YYYY_MM'),
            start_at::text || '+00', (start_at + interval '1 month')::text || '+00'
        );
    END LOOP;
END $$;
-- +goose StatementEnd

CREATE TABLE delivery_attempts_default PARTITION OF delivery_attempts DEFAULT;

-- +goose Down
DROP TABLE delivery_attempts;
