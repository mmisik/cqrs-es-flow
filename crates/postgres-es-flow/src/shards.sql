-- Optional bootstrap for an empty public.events database, once per primary.
LOCK TABLE public.events IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT FROM public.events) THEN
        RAISE EXCEPTION 'fixed routing needs a fresh events table';
    END IF;
END $$;

CREATE TABLE public.flow_owners (
    owner text COLLATE "C" PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation > 0)
);

CREATE FUNCTION public.flow_lock_owner(kind text, stream_id text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    parts text[] := string_to_array(stream_id, '/');
BEGIN
    IF cardinality(parts) = 3 AND parts[3] COLLATE "C" ~ '^[A-Za-z0-9_-]{1,128}$'
       AND (left(parts[1],1) <> 'b' OR
            parts[1] = 'b' || public.flow_partition_v1(kind, parts[3], 256)::text)
    THEN
        PERFORM FROM public.flow_owners
        WHERE owner = parts[1] AND generation::text = parts[2] COLLATE "C"
        FOR SHARE;
        IF FOUND THEN RETURN; END IF;
    END IF;
    RAISE EXCEPTION 'missing or stale stream owner' USING ERRCODE = 'FLW11';
END $$;
REVOKE EXECUTE ON FUNCTION public.flow_lock_owner(text,text) FROM PUBLIC;

-- Operators must never need UPDATE on the placement map just to lock it.
CREATE FUNCTION public.flow_lock_owners() RETURNS TABLE(owner text, generation bigint)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT o.owner,o.generation FROM public.flow_owners o ORDER BY o.owner FOR SHARE
$$;
REVOKE EXECUTE ON FUNCTION public.flow_lock_owners() FROM PUBLIC;

-- Private, transaction-scoped permission to remove a retired prefix.
CREATE TABLE public.flow_retirement_gate (worker xid8 NOT NULL, prefix text COLLATE "C" NOT NULL);
REVOKE ALL ON public.flow_retirement_gate FROM PUBLIC;

CREATE FUNCTION public.flow_require_owner() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    kind text;
    stream_id text;
BEGIN
    IF TG_TABLE_NAME = 'flow_deadlines' THEN
        IF TG_OP = 'UPDATE' AND (OLD.owner_type,OLD.owner_id) IS DISTINCT FROM (NEW.owner_type,NEW.owner_id) THEN
            RAISE EXCEPTION 'cannot rekey a deadline' USING ERRCODE = 'FLW11';
        END IF;
        kind := coalesce(NEW.owner_type, OLD.owner_type);
        stream_id := coalesce(NEW.owner_id, OLD.owner_id);
    ELSE
        IF TG_OP = 'UPDATE' AND (OLD.aggregate_type,OLD.aggregate_id) IS DISTINCT FROM (NEW.aggregate_type,NEW.aggregate_id) THEN
            -- A wait may be rearmed on a different local stream.
            IF TG_TABLE_NAME <> 'flow_waits' THEN
                RAISE EXCEPTION 'cannot rekey a stream' USING ERRCODE = 'FLW11';
            END IF;
            PERFORM public.flow_lock_owner(OLD.aggregate_type,OLD.aggregate_id);
        END IF;
        kind := coalesce(NEW.aggregate_type, OLD.aggregate_type);
        stream_id := coalesce(NEW.aggregate_id, OLD.aggregate_id);
    END IF;
    IF TG_OP='DELETE' AND TG_TABLE_NAME IN ('flow_waits','flow_deadlines')
        AND to_regclass('public.flow_transfer_gate') IS NOT NULL THEN
        IF EXISTS (SELECT FROM public.flow_transfer_gate WHERE closed
            AND translating=pg_current_xact_id() AND prefix=public.flow_stream_prefix(stream_id))
        THEN RETURN OLD; END IF;
    END IF;
    IF (TG_OP='DELETE' AND TG_TABLE_NAME NOT IN ('flow_log','flow_waits','flow_deadlines')
        OR TG_OP='UPDATE' AND TG_TABLE_NAME='flow_log') AND EXISTS (
        SELECT FROM public.flow_retirement_gate WHERE worker=pg_current_xact_id()
          AND prefix=split_part(stream_id,'/',1)||'/'||split_part(stream_id,'/',2))
    THEN
        IF TG_OP='DELETE' THEN RETURN OLD; END IF;
        IF NEW.erased AND NEW.payload='{}' AND NEW.metadata='{}' THEN RETURN NEW; END IF;
    END IF;
    PERFORM public.flow_lock_owner(kind,stream_id);
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

REVOKE EXECUTE ON FUNCTION public.flow_require_owner() FROM PUBLIC;

DO $$
DECLARE
    target text;
BEGIN
    FOREACH target IN ARRAY ARRAY['events','flow_commands','flow_log','flow_waits','flow_deadlines','aggregate_snapshots'] LOOP
        IF target = 'aggregate_snapshots' AND to_regclass('public.aggregate_snapshots') IS NULL THEN
            CONTINUE;
        END IF;
        EXECUTE format('CREATE TRIGGER flow_require_owner BEFORE INSERT OR UPDATE OR DELETE ON public.%I
                        FOR EACH ROW EXECUTE FUNCTION public.flow_require_owner()',target);
    END LOOP;
END $$;

-- Invalidate the entire contribution. No subject IDs or payloads survive here.
CREATE TABLE public.flow_erasure_revision (
    singleton boolean PRIMARY KEY CHECK (singleton),
    revision bigint NOT NULL CHECK (revision >= 0)
);
INSERT INTO public.flow_erasure_revision VALUES (true, 0);
CREATE TABLE public.flow_erasure_consumers (
    consumer uuid PRIMARY KEY,
    projection text NOT NULL,
    history uuid NOT NULL,
    acknowledged bigint NOT NULL
);

CREATE FUNCTION public.flow_invalidate_imports() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    -- Offline logical rebase rewrites only tx and position. Recovery fences
    -- this separately by changing the source history.
    IF TG_OP = 'UPDATE' AND to_regclass('public.flow_rebase_rows') IS NOT NULL THEN
        RETURN NULL;
    END IF;
    IF TG_OP <> 'TRUNCATE' THEN
        IF NOT EXISTS (SELECT FROM changed_rows) THEN RETURN NULL; END IF;
    END IF;
    UPDATE public.flow_erasure_revision SET revision = revision + 1;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing erasure revision'; END IF;
    RETURN NULL;
END $$;
REVOKE EXECUTE ON FUNCTION public.flow_invalidate_imports() FROM PUBLIC;

CREATE TRIGGER flow_import_delete AFTER DELETE ON public.flow_log
REFERENCING OLD TABLE AS changed_rows
FOR EACH STATEMENT EXECUTE FUNCTION public.flow_invalidate_imports();
CREATE TRIGGER flow_import_update AFTER UPDATE ON public.flow_log
REFERENCING OLD TABLE AS changed_rows
FOR EACH STATEMENT EXECUTE FUNCTION public.flow_invalidate_imports();
CREATE TRIGGER flow_import_truncate AFTER TRUNCATE ON public.flow_log
FOR EACH STATEMENT EXECUTE FUNCTION public.flow_invalidate_imports();
