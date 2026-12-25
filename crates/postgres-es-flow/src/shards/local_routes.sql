-- Run on each witness after routing and placement changes. A stationary
-- outbox can become remote again even though its workflow never moved.
CREATE OR REPLACE FUNCTION pg_temp.m_envelope(m jsonb) RETURNS jsonb LANGUAGE sql STABLE AS $$
    SELECT jsonb_set(jsonb_set(m,'{command,source}',to_jsonb(pg_temp.m_key(m#>>'{command,source}'))),
                    '{command,target}',to_jsonb(pg_temp.m_key(m#>>'{command,target}')))
        ||jsonb_build_object('origin',a.shard,'destination',b.shard,
              'origin_history',jsonb_build_array(a.system_id,a.db_name),
              'destination_history',jsonb_build_array(b.system_id,b.db_name))
    FROM public.flow_message_routes a, public.flow_message_routes b
    WHERE a.prefix=public.flow_stream_prefix(pg_temp.m_key(m#>>'{command,source}'))
      AND b.prefix=public.flow_stream_prefix(pg_temp.m_key(m#>>'{command,target}'))
$$;

UPDATE public.flow_transfer_gate SET translating=pg_current_xact_id();
UPDATE public.flow_outbox SET message=pg_temp.m_envelope(message),
    destination=pg_temp.m_envelope(message)->>'destination',
    ready_at=coalesce(flow_saved_ready_at,ready_at),flow_saved_ready_at=NULL
    WHERE flow_moving AND NOT erased;
UPDATE public.flow_inbox SET message=pg_temp.m_envelope(message),
    origin=pg_temp.m_envelope(message)->>'origin'
    WHERE flow_moving AND NOT erased;
UPDATE public.flow_transfer_gate SET translating=NULL;
