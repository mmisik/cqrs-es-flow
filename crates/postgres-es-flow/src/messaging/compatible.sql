-- Check the columns and conflict keys used by the runtime, including on adoption.
-- Allow application-owned indexes and views over the same tables.
WITH required(component, relation, pk, columns) AS (VALUES
    ('outbox', 'flow_integration_outbox', 'PRIMARY KEY (logical_id)', ARRAY[
        'logical_id uuid', 'message_id uuid', 'body bytea',
        'created_at timestamp with time zone', 'ready_at timestamp with time zone',
        'token uuid?', 'attempts bigint', 'published_at timestamp with time zone?']),
    ('violations', 'flow_integration_violations', 'PRIMARY KEY (subscription, event_id)', ARRAY[
        'subscription text', 'event_id uuid', 'aggregate_type text', 'aggregate_id text',
        'sequence bigint', 'event_type text', 'reason text', 'recorded_at timestamp with time zone','id bigint','resolved_at timestamp with time zone?','resolution text?','resolution_reason text?']),
    ('inbox', 'flow_integration_receipts', 'PRIMARY KEY (consumer, message_id)', ARRAY[
        'consumer text', 'message_id uuid', 'wire_hash bytea']),
    ('inbox', 'flow_integration_inbox', 'PRIMARY KEY (consumer, key_hash)', ARRAY[
        'consumer text', 'key_hash bytea', 'command_hash bytea'])
)
SELECT bool_and(
    EXISTS (SELECT FROM pg_constraint
            WHERE conrelid = to_regclass(relation) AND contype = 'p'
              AND pg_get_constraintdef(oid) = pk)
    AND columns <@ ARRAY(
        SELECT attname || ' ' || format_type(atttypid, atttypmod)
               || CASE WHEN attnotnull THEN '' ELSE '?' END
        FROM pg_attribute
        WHERE attrelid = to_regclass(relation) AND attnum > 0 AND NOT attisdropped
          AND (attname NOT IN ('created_at', 'ready_at', 'attempts', 'recorded_at') OR atthasdef)
    )
    AND (component <> 'outbox' OR (
        EXISTS (SELECT FROM pg_constraint
                WHERE conrelid = to_regclass(relation) AND contype = 'u'
                  AND pg_get_constraintdef(oid) = 'UNIQUE (message_id)')
        AND EXISTS (SELECT FROM pg_index
                    WHERE indrelid = to_regclass(relation)
                      AND indexrelid = to_regclass('flow_integration_ready')
                      AND indisvalid AND indnkeyatts = 2
                      AND pg_get_indexdef(indexrelid, 1, false) = 'ready_at'
                      AND pg_get_indexdef(indexrelid, 2, false) = 'logical_id'
                      AND pg_get_expr(indpred, indrelid) = '(published_at IS NULL)')
    ))
)
FROM required WHERE component = $1;
