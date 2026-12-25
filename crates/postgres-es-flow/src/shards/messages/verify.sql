SELECT (
    to_regclass('public.flow_message_routes') IS NULL
    AND to_regclass('public.flow_outbox') IS NULL
    AND to_regclass('public.flow_inbox') IS NULL
    AND to_regclass('public.flow_message_gate') IS NULL
) OR (
    to_regclass('public.flow_message_routes') IS NOT NULL
    AND to_regclass('public.flow_message_gate') IS NOT NULL
    AND EXISTS (
        SELECT FROM pg_constraint k JOIN pg_index i ON i.indexrelid=k.conindid
        WHERE k.conrelid=to_regclass('public.flow_inbox') AND k.contype='p'
          AND k.convalidated AND NOT k.condeferrable AND i.indisvalid
          AND ARRAY(SELECT attname::text FROM unnest(k.conkey) WITH ORDINALITY u(num,ord)
              JOIN pg_attribute ON attrelid=k.conrelid AND attnum=num ORDER BY ord)
              = ARRAY['origin','id'])
    AND EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('public.flow_outbox')
        AND attname='attempt_limit' AND attnotnull AND NOT attisdropped AND atttypid='bigint'::regtype)
    AND NOT EXISTS (
        SELECT FROM (VALUES
            ('flow_inbox','flow_message_write','flow_message_write',23),
            ('flow_outbox','flow_message_write','flow_message_write',23),
            ('flow_inbox','flow_keep_inbox','flow_keep_message_evidence',42),
            ('flow_outbox','flow_keep_outbox','flow_keep_message_evidence',42),
            ('flow_sagas','flow_retain_remote_work','flow_retain_remote_work',15),
            ('flow_commands','flow_retain_remote_work','flow_retain_remote_work',11)
        ) AS required(tbl,name,func,mask)
        WHERE NOT EXISTS (SELECT FROM pg_trigger t
            WHERE t.tgrelid=to_regclass('public.' || required.tbl)
              AND t.tgname=required.name AND t.tgtype=required.mask
              AND t.tgfoid=to_regprocedure('public.' || required.func || '()')
              AND t.tgenabled IN ('O','A') AND t.tgqual IS NULL AND t.tgattr=''))
)
