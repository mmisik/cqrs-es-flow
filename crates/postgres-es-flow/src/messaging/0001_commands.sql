CREATE TABLE IF NOT EXISTS flow_command_inbox (
    message_id uuid PRIMARY KEY,
    logical_message_id uuid NOT NULL,
    message_type text NOT NULL,
    schema_version integer NOT NULL CHECK (schema_version > 0),
    subject text NOT NULL,
    payload_hash bytea NOT NULL,
    command_hash bytea NOT NULL,
    business_idempotency_key text NOT NULL,
    source_service text NOT NULL,
    ordering_key text NOT NULL,
    correlation_id uuid NOT NULL,
    causation_id uuid,
    state text NOT NULL CHECK (state IN ('received','running','completed','rejected','expired','failed')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    delivery_count integer NOT NULL DEFAULT 0 CHECK (delivery_count >= 0),
    lease_owner uuid,
    lease_expires_at timestamptz,
    last_safe_error_code text,
    result_subject text NOT NULL,
    result_logical_id uuid,
    result_envelope bytea,
    result_published_at timestamptz,
    next_attempt_at timestamptz,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at timestamptz,
    completed_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    redrive_count integer NOT NULL DEFAULT 0 CHECK (redrive_count >= 0),
    poisoned boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX IF NOT EXISTS flow_command_business_key
  ON flow_command_inbox (message_type, business_idempotency_key);
CREATE INDEX IF NOT EXISTS flow_command_pending ON flow_command_inbox (state, next_attempt_at);
CREATE INDEX IF NOT EXISTS flow_command_inbox_unpublished_results
    ON flow_command_inbox (completed_at)
    WHERE state IN ('completed','rejected','expired','failed') AND result_published_at IS NULL;
CREATE TABLE IF NOT EXISTS flow_command_violations (
    id bigserial PRIMARY KEY,
    detected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    violation_kind text NOT NULL CHECK (violation_kind = 'payload_hash_mismatch'),
    message_id uuid NOT NULL, message_type text NOT NULL, subject text NOT NULL,
    source_service text NOT NULL, stored_payload_hash bytea NOT NULL,
    observed_payload_hash bytea NOT NULL, acknowledged boolean NOT NULL DEFAULT false
);
