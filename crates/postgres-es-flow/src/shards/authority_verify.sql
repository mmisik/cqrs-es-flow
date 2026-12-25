SELECT NOT EXISTS (
    SELECT FROM (VALUES
        ('public.events'::regclass, true),
        ('public.flow_commands'::regclass, true),
        ('public.flow_log'::regclass, true),
        ('public.flow_waits'::regclass, true),
        ('public.flow_deadlines'::regclass, true),
        (to_regclass('public.aggregate_snapshots'), true),
        ('public.flow_sagas'::regclass, false),
        ('public.flow_history'::regclass, false),
        (CASE WHEN $1 THEN 'public.flow_waits'::regclass END, false),
        (CASE WHEN $1 THEN 'public.flow_view_rows'::regclass END, false),
        (to_regclass('public.flow_inbox'), false),
        (to_regclass('public.flow_outbox'), false)
    ) AS required(rel, stream)
    WHERE rel IS NOT NULL AND NOT EXISTS (
        SELECT FROM pg_trigger
        WHERE tgrelid=rel AND tgenabled IN ('O','A') AND tgqual IS NULL AND tgattr=''
          AND tgtype=CASE WHEN stream THEN 31 WHEN NOT $1 THEN 30
            WHEN rel IN (to_regclass('public.flow_inbox'),to_regclass('public.flow_outbox')) THEN 23 ELSE 31 END
          AND tgfoid=CASE WHEN stream THEN 'public.flow_require_owner()'::regprocedure
                          ELSE 'public.flow_require_writer()'::regprocedure END
    )
)
