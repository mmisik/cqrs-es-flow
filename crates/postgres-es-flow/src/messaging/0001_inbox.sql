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
