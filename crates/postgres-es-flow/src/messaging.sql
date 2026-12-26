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

-- Events skipped by #[outbox(malformed = record)]. Identity and a reason code, no payload.
-- A row stays until the application repairs or dismisses it, so alert on the row count.
CREATE TABLE IF NOT EXISTS flow_integration_violations (
    subscription text NOT NULL,
    event_id uuid NOT NULL,
    aggregate_type text NOT NULL,
    aggregate_id text NOT NULL,
    sequence bigint NOT NULL,
    event_type text NOT NULL,
    reason text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (subscription, event_id)
);

-- Only fingerprints are needed for deduplication. Retain every delivery ID, including
-- aliases, so a resend cannot later reuse that ID with a different body.
CREATE TABLE IF NOT EXISTS flow_integration_receipts (
    consumer text NOT NULL,
    message_id uuid NOT NULL,
    wire_hash bytea NOT NULL,
    PRIMARY KEY (consumer, message_id)
);
CREATE TABLE IF NOT EXISTS flow_integration_inbox (
    consumer text NOT NULL,
    key_hash bytea NOT NULL,
    command_hash bytea NOT NULL,
    PRIMARY KEY (consumer, key_hash)
);
