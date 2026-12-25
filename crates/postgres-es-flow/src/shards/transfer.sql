-- Opt-in, one moving group on a shared pair. All workflow correlations
-- are immutable routed stream IDs. History inherits its subject's owner.
CREATE TABLE public.flow_transfer_gate (
    singleton boolean PRIMARY KEY CHECK (singleton),
    prefix text COLLATE "C" NOT NULL,
    translating xid8,
    imported_through xid8,
    retired boolean NOT NULL DEFAULT false,
    closed boolean NOT NULL DEFAULT false
);

-- No runtime grants. Staged data never enters capture or queue tables.
CREATE TABLE public.flow_transfer_stage (
    transfer uuid NOT NULL,
    relation text COLLATE "C" NOT NULL,
    ordinal bigint NOT NULL,
    body text NOT NULL,
    PRIMARY KEY (transfer, relation, ordinal)
);
CREATE INDEX flow_stage_image ON public.flow_transfer_stage(transfer,relation,md5(body));
REVOKE ALL ON public.flow_transfer_stage, public.flow_transfer_gate FROM PUBLIC;

-- Per-event coverage survives repartitioning when the routed ID changes.
CREATE TABLE public.flow_transfer_progress (
    aggregate_type text NOT NULL, aggregate_id text NOT NULL, sequence bigint NOT NULL,
    covered text[] NOT NULL, departing boolean NOT NULL,
    PRIMARY KEY (aggregate_type,aggregate_id,sequence),
    FOREIGN KEY (aggregate_type,aggregate_id,sequence)
        REFERENCES public.flow_log(aggregate_type,aggregate_id,sequence) ON DELETE CASCADE
);
REVOKE ALL ON public.flow_transfer_progress FROM PUBLIC;

CREATE FUNCTION public.flow_stream_prefix(key text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
    SELECT split_part(key,'/',1) || '/' || split_part(key,'/',2)
$$;

-- NULL holds the batch at a reversible fence. True advances without dispatch.
CREATE FUNCTION public.flow_transfer_skip(k text, stream text, seq bigint, subscription text)
RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT CASE WHEN p.departing AND NOT g.retired AND public.flow_stream_prefix(stream)=g.prefix THEN NULL
                WHEN p.departing THEN true
                ELSE coalesce(subscription=ANY(p.covered),false) END
    FROM public.flow_transfer_gate g LEFT JOIN public.flow_transfer_progress p
    ON (p.aggregate_type,p.aggregate_id,p.sequence)=(k,stream,seq)
$$;

ALTER TABLE public.flow_sagas ADD COLUMN flow_saved_run_at timestamptz;
ALTER TABLE public.flow_deadlines ADD COLUMN flow_saved_run_at timestamptz;

CREATE FUNCTION public.flow_subject_stream(subject uuid) RETURNS text
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT (SELECT correlation_id FROM public.flow_sagas WHERE id=subject
            UNION ALL SELECT owner_id FROM public.flow_deadlines WHERE id=subject)
$$;

-- Lock just the selected instance's owner. Acquire the instance lock first
-- so an operator cannot follow an erased and reused ID to another group.
CREATE FUNCTION public.flow_lock_workflow_owner(subject uuid)
RETURNS TABLE(owner text, generation bigint)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    WITH instance AS MATERIALIZED (
        SELECT correlation_id FROM public.flow_sagas WHERE id=subject FOR UPDATE
    )
    SELECT o.owner,o.generation FROM public.flow_owners o,instance i
    WHERE o.owner=split_part(i.correlation_id,'/',1)
      AND o.generation::text=split_part(i.correlation_id,'/',2) FOR SHARE OF o
$$;
REVOKE EXECUTE ON FUNCTION public.flow_lock_workflow_owner(uuid) FROM PUBLIC;

CREATE FUNCTION public.flow_require_writer() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    stream text;
    related text;
    moving text;
    source text;
    target text;
BEGIN
    IF TG_TABLE_NAME='flow_sagas' THEN
        IF TG_OP='UPDATE' AND (OLD.id,OLD.correlation_id,OLD.parent_id,OLD.root_id)
            IS DISTINCT FROM (NEW.id,NEW.correlation_id,NEW.parent_id,NEW.root_id) THEN
            RAISE EXCEPTION 'immutable workflow owner' USING ERRCODE='FLW11';
        END IF;
        stream := coalesce(NEW.correlation_id,OLD.correlation_id);
        IF TG_OP='INSERT' AND EXISTS (
            SELECT FROM unnest(ARRAY[NEW.parent_id,NEW.root_id]) p
            WHERE p IS NOT NULL AND public.flow_stream_prefix(public.flow_subject_stream(p))
                IS DISTINCT FROM public.flow_stream_prefix(stream)
        ) THEN
            RAISE EXCEPTION 'cross-owner workflow lineage' USING ERRCODE='FLW11';
        END IF;
    ELSIF TG_TABLE_NAME='flow_history' THEN
        IF TG_OP='UPDATE' AND OLD.subject_id IS DISTINCT FROM NEW.subject_id THEN
            RAISE EXCEPTION 'immutable history owner' USING ERRCODE='FLW11';
        END IF;
        stream := public.flow_subject_stream(coalesce(NEW.subject_id,OLD.subject_id));
    ELSIF TG_TABLE_NAME='flow_waits' THEN
        IF TG_OP='UPDATE' AND OLD.instance_id IS DISTINCT FROM NEW.instance_id THEN
            RAISE EXCEPTION 'immutable wait owner' USING ERRCODE='FLW11';
        END IF;
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        stream := NEW.aggregate_id;
        related := public.flow_subject_stream(NEW.instance_id);
        IF public.flow_stream_prefix(stream) IS DISTINCT FROM public.flow_stream_prefix(related) THEN
            RAISE EXCEPTION 'cross-owner wait' USING ERRCODE='FLW11';
        END IF;
    ELSIF TG_TABLE_NAME='flow_view_rows' THEN
        IF TG_OP='UPDATE' AND OLD.view_id IS DISTINCT FROM NEW.view_id THEN
            RAISE EXCEPTION 'immutable view owner' USING ERRCODE='FLW11';
        END IF;
        stream := coalesce(NEW.view_id,OLD.view_id);
        IF TG_OP='DELETE' AND EXISTS (SELECT FROM public.flow_retirement_gate
            WHERE worker=pg_current_xact_id() AND prefix=public.flow_stream_prefix(stream))
        THEN RETURN OLD; END IF;
    ELSE
        -- Both ends must drain, including delivery claimed before planning.
        SELECT prefix INTO STRICT moving FROM public.flow_transfer_gate;
        -- Only the transaction holding the private operator gate can
        -- rebind immutable envelopes or import scrubbed permanent keys.
        IF EXISTS(SELECT FROM public.flow_transfer_gate WHERE translating=pg_current_xact_id()) THEN
            RETURN NEW;
        END IF;
        IF TG_OP='UPDATE' AND (NEW.id IS DISTINCT FROM OLD.id OR
            (NOT NEW.erased AND NEW.message IS DISTINCT FROM OLD.message)) THEN
            RAISE EXCEPTION 'immutable message identity' USING ERRCODE='FLW11';
        END IF;
        IF TG_OP='INSERT' AND NEW.erased THEN
            RAISE EXCEPTION 'missing message owner' USING ERRCODE='FLW11';
        END IF;
        source := (CASE WHEN TG_OP='INSERT' THEN NEW.message ELSE OLD.message END) #>> '{command,source}';
        target := (CASE WHEN TG_OP='INSERT' THEN NEW.message ELSE OLD.message END) #>> '{command,target}';
        IF source IS NULL OR target IS NULL THEN
            RAISE EXCEPTION 'missing message route' USING ERRCODE='FLW11';
        END IF;
        IF TG_TABLE_NAME='flow_outbox' THEN
            IF TG_OP='UPDATE' AND NEW.instance_id IS DISTINCT FROM OLD.instance_id THEN
                RAISE EXCEPTION 'immutable outbox instance' USING ERRCODE='FLW11';
            END IF;
            stream := source;
            IF public.flow_stream_prefix(public.flow_subject_stream(NEW.instance_id))
                IS DISTINCT FROM public.flow_stream_prefix(source) THEN
                RAISE EXCEPTION 'wrong outbox owner' USING ERRCODE='FLW11';
            END IF;
        ELSE
            stream := target;
        END IF;
        IF NOT EXISTS (SELECT FROM public.flow_message_routes
            WHERE prefix=public.flow_stream_prefix(source))
           OR NOT EXISTS (SELECT FROM public.flow_message_routes
            WHERE prefix=public.flow_stream_prefix(target)) THEN
            RAISE EXCEPTION 'stale message route' USING ERRCODE='FLW11';
        END IF;
        NEW.flow_moving := moving IN (public.flow_stream_prefix(source),public.flow_stream_prefix(target));
        NEW.flow_owned := moving = public.flow_stream_prefix(stream);
        IF NEW.flow_moving THEN
            PERFORM FROM public.flow_transfer_gate WHERE NOT closed AND prefix=moving FOR SHARE;
            IF NOT FOUND THEN RAISE EXCEPTION 'message route stopped' USING ERRCODE='FLW11'; END IF;
        END IF;
    END IF;
    IF left(stream,1) IS DISTINCT FROM 'g' THEN
        RAISE EXCEPTION 'routed group required' USING ERRCODE='FLW11';
    END IF;
    IF TG_OP='DELETE' AND TG_TABLE_NAME IN ('flow_history','flow_sagas')
        AND EXISTS (SELECT FROM public.flow_transfer_gate WHERE closed
            AND translating=pg_current_xact_id() AND prefix=public.flow_stream_prefix(stream))
    THEN RETURN OLD; END IF;
    PERFORM public.flow_lock_owner('',stream);
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
REVOKE EXECUTE ON FUNCTION public.flow_require_writer() FROM PUBLIC;

DO $$
DECLARE t text;
BEGIN
    IF EXISTS (
        SELECT FROM public.flow_sagas s, unnest(ARRAY[s.parent_id,s.root_id]) p
        WHERE p IS NOT NULL AND public.flow_stream_prefix(public.flow_subject_stream(p))
            IS DISTINCT FROM public.flow_stream_prefix(s.correlation_id)
    ) THEN
        RAISE EXCEPTION 'unscoped workflow lineage' USING ERRCODE='FLW11';
    END IF;
    FOREACH t IN ARRAY ARRAY['flow_sagas','flow_history','flow_waits','flow_view_rows','flow_inbox','flow_outbox'] LOOP
        IF to_regclass('public.' || t) IS NULL THEN CONTINUE; END IF;
        IF t IN ('flow_inbox','flow_outbox') THEN
            IF t='flow_outbox' THEN
                ALTER TABLE public.flow_outbox ADD COLUMN flow_saved_ready_at timestamptz;
            END IF;
            EXECUTE format('ALTER TABLE public.%I ADD COLUMN flow_moving boolean NOT NULL DEFAULT false',t);
            EXECUTE format('ALTER TABLE public.%I ADD COLUMN flow_owned boolean NOT NULL DEFAULT false',t);
            EXECUTE format('CREATE TRIGGER flow_require_writer BEFORE INSERT OR UPDATE ON public.%I
                            FOR EACH ROW EXECUTE FUNCTION public.flow_require_writer()',t);
        ELSE
            EXECUTE format('CREATE TRIGGER flow_require_writer BEFORE INSERT OR UPDATE OR DELETE ON public.%I
                            FOR EACH ROW EXECUTE FUNCTION public.flow_require_writer()',t);
        END IF;
    END LOOP;
END $$;

-- A transaction that already had an xid during import must not append
-- behind a translated snapshot, even on a previously empty stream.
CREATE FUNCTION public.flow_require_new_xid() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF EXISTS (SELECT FROM public.flow_transfer_gate
        WHERE prefix=public.flow_stream_prefix(NEW.aggregate_id)
        AND pg_current_xact_id()<=imported_through) THEN
        RAISE EXCEPTION 'transaction predates ownership grant' USING ERRCODE='40001';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER flow_require_new_xid BEFORE INSERT ON public.events
    FOR EACH ROW EXECUTE FUNCTION public.flow_require_new_xid();

CREATE FUNCTION public.flow_relocated_pair(a text,b text) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT a<>b AND imported_through IS NOT NULL AND prefix IN (a,b)
    FROM public.flow_transfer_gate
$$;

-- Online offsets commit in the same transaction as the replica rows on B.
CREATE TABLE public.flow_online_cursor (
    transfer uuid PRIMARY KEY, copied bigint NOT NULL, applied bigint NOT NULL
);
REVOKE ALL ON public.flow_online_cursor FROM PUBLIC;

-- Quarantine UUID-keyed rows outside the runtime namespace on departure.
CREATE TABLE public.flow_transfer_archive (
    transfer uuid NOT NULL, relation text NOT NULL, body jsonb NOT NULL
);
REVOKE ALL ON public.flow_transfer_archive FROM PUBLIC;

DO $$ BEGIN
    IF to_regclass('public.flow_inbox') IS NOT NULL THEN
        -- An erased envelope no longer identifies its peer. Never admit
        -- that UUID again under another physical origin.
        CREATE UNIQUE INDEX flow_moving_inbox_id ON public.flow_inbox(id) WHERE flow_moving;
        CREATE OR REPLACE FUNCTION public.flow_keep_message_evidence() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $guard$
        BEGIN
            IF TG_OP='DELETE' AND EXISTS (SELECT FROM public.flow_transfer_gate
                WHERE closed AND translating=pg_current_xact_id()) THEN RETURN NULL; END IF;
            RAISE EXCEPTION 'message evidence is retained indefinitely';
        END $guard$;
    END IF;
END $$;
