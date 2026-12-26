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
