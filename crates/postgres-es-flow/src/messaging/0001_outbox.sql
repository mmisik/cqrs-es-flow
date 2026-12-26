-- Optional, application-owned integration data. Separate from shard command ledgers.
CREATE TABLE IF NOT EXISTS flow_integration_outbox (
    logical_id uuid PRIMARY KEY,
    message_id uuid NOT NULL UNIQUE,
    body bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ready_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    token uuid,
    attempts bigint NOT NULL DEFAULT 0,
    published_at timestamptz
);
CREATE INDEX IF NOT EXISTS flow_integration_ready
    ON flow_integration_outbox (ready_at, logical_id) WHERE published_at IS NULL;
