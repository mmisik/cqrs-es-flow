-- All m_* tables are private, typed copies in this transaction's temp schema.
-- One real B xid per source transaction preserves order and visibility holes.
-- A later move may reuse this pooled session after the temp tables drop.
CREATE OR REPLACE FUNCTION pg_temp.m_snapshot(s pg_snapshot) RETURNS pg_snapshot
LANGUAGE sql STABLE STRICT AS $$
    SELECT (coalesce((array_agg(dst ORDER BY dst))[1],pg_current_xact_id())::text
            || ':' || (coalesce(max(dst::text::numeric),pg_current_xact_id()::text::numeric)+1)::text
            || ':' || coalesce(string_agg(dst::text,',' ORDER BY dst)
                FILTER (WHERE NOT pg_visible_in_snapshot(src,s)),''))::pg_snapshot
    FROM m_xid
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM flow_capture_status('public.events')
                   WHERE enabled IN ('O','A') AND registered AND 'dedupe_commands'=ANY(options))
       OR EXISTS (SELECT FROM public.flow_log WHERE flow_stream_prefix(aggregate_id)=(SELECT dest FROM m_route))
       OR EXISTS (SELECT FROM m_flow_log l LEFT JOIN m_events e USING(aggregate_type,aggregate_id,sequence)
            WHERE NOT l.erased AND (e.sequence IS NULL OR
              (e.event_type,e.event_version,flow_json_to_jsonb(e.payload))
                IS DISTINCT FROM (l.event_type,l.event_version,l.payload)))
       OR EXISTS (SELECT FROM m_events e LEFT JOIN m_flow_log l USING(aggregate_type,aggregate_id,sequence)
                  WHERE l.sequence IS NULL)
       OR EXISTS (SELECT FROM (SELECT sequence,row_number() OVER
            (PARTITION BY aggregate_type,aggregate_id ORDER BY tx,position) AS n FROM m_flow_log) s WHERE sequence<>n)
       OR EXISTS (SELECT FROM m_flow_checkpoints c LEFT JOIN public.flow_checkpoints p USING(name)
            WHERE c.partition_count IS NOT NULL AND
                (c.partition_count,c.routing_version,c.generation,c.source_type,c.view_table,
                 c.projection_revision,c.event_types,c.partitions_ready)
                IS DISTINCT FROM
                (p.partition_count,p.routing_version,p.generation,p.source_type,p.view_table,
                 p.projection_revision,p.event_types,p.partitions_ready))
    THEN RAISE EXCEPTION 'incompatible capture, stream or projection'; END IF;
END $$;

-- A pending starter inherits the default routing correlation from capture.
-- Only rewrite the framework field, never arbitrary application values.
UPDATE m_flow_log SET metadata=jsonb_set(metadata,'{correlation_id}',
    to_jsonb(pg_temp.m_key(metadata->>'correlation_id')))
    WHERE flow_stream_prefix(metadata->>'correlation_id')=(SELECT src FROM m_route);
UPDATE m_events SET metadata=jsonb_set(metadata::jsonb,'{correlation_id}',
    to_jsonb(pg_temp.m_key(metadata->>'correlation_id')))
    WHERE flow_stream_prefix(metadata->>'correlation_id')=(SELECT src FROM m_route);

-- Run the real capture and owner guards. Replace its local transaction,
-- timestamps and redactions before any reader can see the new rows.
INSERT INTO public.events SELECT e.* FROM m_events e JOIN m_flow_log l
 USING(aggregate_type,aggregate_id,sequence) ORDER BY l.tx,l.position;
INSERT INTO public.flow_log(tx,aggregate_type,aggregate_id,sequence,event_type,event_version,
                             payload,metadata,occurred_at,erased,event_id)
SELECT x.dst,l.aggregate_type,l.aggregate_id,l.sequence,l.event_type,l.event_version,
       l.payload,l.metadata,l.occurred_at,l.erased,l.event_id
FROM m_flow_log l JOIN m_xid x ON l.tx=x.src ORDER BY l.tx,l.position
ON CONFLICT(aggregate_type,aggregate_id,sequence) DO UPDATE
SET event_id=excluded.event_id,position=excluded.position,tx=excluded.tx,
    occurred_at=excluded.occurred_at,erased=excluded.erased,
    metadata=excluded.metadata,payload=excluded.payload;

INSERT INTO public.flow_commands(aggregate_type,aggregate_id,command_id,tx,recorded_at)
SELECT aggregate_type,aggregate_id,command_id,'0'::xid8,recorded_at FROM m_flow_commands
ON CONFLICT(aggregate_type,aggregate_id,command_id) DO UPDATE SET tx='0',recorded_at=excluded.recorded_at;

-- A partition can change when a generation changes. Coverage is keyed by
-- logical subscription and event, independent of the new physical child.
UPDATE m_flow_transfer_progress SET departing=false;
INSERT INTO public.flow_transfer_progress SELECT * FROM m_flow_transfer_progress;
UPDATE m_flow_view_rows v SET partition_id=flow_partition_v1(c.source_type,v.view_id,c.partition_count)
FROM m_flow_checkpoints c WHERE v.subscription=c.name AND v.partition_id IS NOT NULL;
INSERT INTO public.flow_view_rows SELECT * FROM m_flow_view_rows;

-- A carried Wake::Event references exactly one original capture.
UPDATE m_flow_sagas s SET wake=jsonb_set(jsonb_set(s.wake,'{event,aggregate_id}',to_jsonb(l.aggregate_id)),
    '{event,position}',jsonb_build_object('tx',l.tx::text::numeric,'position',l.position))
FROM m_flow_log old JOIN public.flow_log l USING(aggregate_type,aggregate_id,sequence)
WHERE s.wake->>'kind'='event' AND old.position=(s.wake#>>'{event,position,position}')::bigint
  AND old.aggregate_type=s.wake#>>'{event,aggregate_type}'
  AND old.aggregate_id=pg_temp.m_key(s.wake#>>'{event,aggregate_id}')
  AND old.sequence=(s.wake#>>'{event,sequence}')::bigint
  AND old.tx=(s.wake#>>'{event,position,tx}')::xid8;
DO $$ BEGIN
    IF EXISTS (SELECT FROM m_flow_sagas s WHERE wake->>'kind'='event' AND
        flow_stream_prefix(wake#>>'{event,aggregate_id}') IS DISTINCT FROM (SELECT dest FROM m_route))
    THEN RAISE EXCEPTION 'unmapped event wake'; END IF;
END $$;

UPDATE m_flow_sagas SET wake=jsonb_set(wake,'{event,metadata,correlation_id}',
    to_jsonb(pg_temp.m_key(wake#>>'{event,metadata,correlation_id}')))
    WHERE wake->>'kind'='event' AND flow_stream_prefix(wake#>>'{event,metadata,correlation_id}')=(SELECT src FROM m_route);
-- Non-null JSON columns can hold a JSON null (e.g. Rust unit state).
-- json_populate_record decodes that value as SQL NULL.
UPDATE m_flow_sagas SET state=coalesce(state,'null'),initial_state=coalesce(initial_state,'null'),
    claim_snapshot=pg_temp.m_snapshot(claim_snapshot),
    claimed_until=CASE WHEN status='running' THEN '-infinity'::timestamptz END,
    run_at=flow_saved_run_at,flow_saved_run_at=NULL;
UPDATE m_flow_deadlines SET payload=coalesce(payload,'null'),
    claimed_until=CASE WHEN status='delivering' THEN '-infinity'::timestamptz END,
    run_at=flow_saved_run_at,flow_saved_run_at=NULL;
UPDATE m_flow_waits SET after_snapshot=pg_temp.m_snapshot(after_snapshot);
-- Insert parents first. Reject cycles and absent parents by row count.
WITH RECURSIVE tree AS (
    SELECT s.*,0 AS depth FROM m_flow_sagas s WHERE parent_id IS NULL
    UNION ALL SELECT s.*,p.depth+1 FROM m_flow_sagas s JOIN tree p ON s.parent_id=p.id
)
INSERT INTO public.flow_sagas SELECT s.* FROM m_flow_sagas s JOIN tree t USING(id) ORDER BY t.depth;
INSERT INTO public.flow_deadlines SELECT * FROM m_flow_deadlines;
INSERT INTO public.flow_waits SELECT * FROM m_flow_waits;
UPDATE m_flow_history SET detail='null' WHERE detail IS NULL;
UPDATE m_flow_history SET detail=jsonb_set(detail,'{aggregate_id}',to_jsonb(pg_temp.m_key(detail->>'aggregate_id')))
    WHERE kind='step.woken' AND detail->>'aggregate_id' IS NOT NULL;
INSERT INTO public.flow_history(at,subject_id,kind,step,detail,operation_id)
    SELECT at,subject_id,kind,step,detail,operation_id FROM m_flow_history ORDER BY id;

-- Compare each stream independently, excluding only the reassigned positions.
DO $$ BEGIN
    IF EXISTS (
        WITH expected AS (
            SELECT aggregate_type,aggregate_id,count(*) n,
                sha256(convert_to(string_agg((to_jsonb(l)-'tx'-'position')::text,'' ORDER BY sequence),'UTF8')) digest
            FROM m_flow_log l GROUP BY 1,2
        ), actual AS (
            SELECT aggregate_type,aggregate_id,count(*) n,
                sha256(convert_to(string_agg((to_jsonb(l)-'tx'-'position')::text,'' ORDER BY sequence),'UTF8')) digest
            FROM public.flow_log l WHERE flow_stream_prefix(aggregate_id)=(SELECT dest FROM m_route) GROUP BY 1,2
        ) SELECT FROM expected FULL JOIN actual USING(aggregate_type,aggregate_id)
          WHERE (expected.n,expected.digest) IS DISTINCT FROM (actual.n,actual.digest)
    ) OR EXISTS (SELECT FROM public.flow_commands c WHERE flow_stream_prefix(aggregate_id)=(SELECT dest FROM m_route)
                 AND tx<>'0'::xid8)
    OR EXISTS (SELECT FROM m_flow_log l LEFT JOIN m_flow_transfer_progress p USING(aggregate_type,aggregate_id,sequence)
               WHERE p.sequence IS NULL)
    THEN RAISE EXCEPTION 'transfer reconciliation failed'; END IF;
END $$;

UPDATE public.flow_transfer_gate SET imported_through=coalesce(
    (SELECT dst FROM m_xid ORDER BY dst DESC LIMIT 1), pg_current_xact_id());
