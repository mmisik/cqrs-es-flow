ALTER TABLE flow_integration_violations
    ADD COLUMN id bigserial UNIQUE,
    ADD COLUMN resolved_at timestamptz,
    ADD COLUMN resolution text CHECK (resolution IN ('repaired','dismissed')),
    ADD COLUMN resolution_reason text;
