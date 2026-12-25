-- json_populate_record decodes a JSON null as SQL NULL. Restore the
-- explicit JSON sentinels on permanent keys before checking both halves.
UPDATE m_flow_outbox SET message='null',reply='null' WHERE erased AND message IS NULL AND reply IS NULL;
UPDATE m_flow_inbox SET message='null',reply='null' WHERE erased AND message IS NULL AND reply IS NULL;

-- The sealed source includes both halves of local exchanges. Reconcile
-- them with the stationary peer before splitting or joining the pair.
CREATE TEMP VIEW m_orders AS
    SELECT *,true AS departing FROM m_flow_outbox UNION ALL
    SELECT *,false FROM public.flow_outbox WHERE flow_moving;
CREATE TEMP VIEW m_results AS
    SELECT *,true AS departing FROM m_flow_inbox UNION ALL
    SELECT *,false FROM public.flow_inbox WHERE flow_moving;

DO $$ BEGIN
    IF EXISTS (
        WITH messages AS (
            SELECT message,flow_owned,departing,'source' AS endpoint FROM m_orders WHERE NOT erased UNION ALL
            SELECT message,flow_owned,departing,'target' FROM m_results WHERE NOT erased
        )
        SELECT FROM messages m
        LEFT JOIN m_peers a ON a.prefix=public.flow_stream_prefix(m.message#>>'{command,source}')
        LEFT JOIN m_peers b ON b.prefix=public.flow_stream_prefix(m.message#>>'{command,target}')
        CROSS JOIN m_route d
        WHERE a.system_id IS NULL OR b.system_id IS NULL OR a.prefix=b.prefix
           OR d.src NOT IN (a.prefix,b.prefix)
           OR m.flow_owned IS DISTINCT FROM (public.flow_stream_prefix(m.message->'command'->>endpoint)=d.src)
           OR m.departing=(CASE WHEN endpoint='source' THEN a.local_owner ELSE b.local_owner END)
           OR m.message->>'origin' IS DISTINCT FROM a.shard
           OR m.message->>'destination' IS DISTINCT FROM b.shard
           OR m.message->'origin_history' IS DISTINCT FROM jsonb_build_array(a.system_id,a.db_name)
           OR m.message->'destination_history' IS DISTINCT FROM jsonb_build_array(b.system_id,b.db_name)
    ) THEN RAISE EXCEPTION 'invalid transfer message route'; END IF;

    IF EXISTS (
        SELECT FROM m_orders o FULL JOIN m_results i USING(id)
        WHERE o.id IS NULL OR (o.erased AND i.id IS NULL)
           OR (i.id IS NOT NULL AND (o.erased<>i.erased OR o.flow_owned=i.flow_owned
              OR i.message<>o.message OR i.reply IS NULL
              OR (NOT i.erased AND i.origin IS DISTINCT FROM i.message->>'origin')))
           OR (o.reply IS NOT NULL AND o.reply IS DISTINCT FROM i.reply)
           OR (NOT o.erased AND o.destination IS DISTINCT FROM o.message->>'destination')
    ) OR EXISTS (SELECT FROM m_orders GROUP BY id HAVING count(*)>1)
      OR EXISTS (SELECT FROM m_results GROUP BY id HAVING count(*)>1)
    THEN RAISE EXCEPTION 'inconsistent transferred message evidence'; END IF;
END $$;
DROP VIEW m_orders,m_results;
UPDATE public.flow_transfer_gate SET translating=pg_current_xact_id();
INSERT INTO public.flow_outbox SELECT * FROM m_flow_outbox WHERE flow_owned;
INSERT INTO public.flow_inbox SELECT * FROM m_flow_inbox WHERE flow_owned;
