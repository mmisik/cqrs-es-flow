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

CREATE FUNCTION public.flow_require_owner() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    parts text[] := string_to_array(NEW.aggregate_id, '/');
BEGIN
    IF cardinality(parts) = 3 AND parts[3] COLLATE "C" ~ '^[A-Za-z0-9_-]{1,128}$'
       AND (left(parts[1],1) <> 'b' OR
            parts[1] = 'b' || public.flow_partition_v1(NEW.aggregate_type, parts[3], 256)::text)
    THEN
        PERFORM FROM public.flow_owners
        WHERE owner = parts[1] AND generation::text = parts[2] COLLATE "C"
        FOR SHARE;
        IF FOUND THEN RETURN NEW; END IF;
    END IF;
    RAISE EXCEPTION 'missing or stale stream owner' USING ERRCODE = 'FLW11';
END $$;

REVOKE EXECUTE ON FUNCTION public.flow_require_owner() FROM PUBLIC;

CREATE TRIGGER flow_require_owner BEFORE INSERT OR UPDATE ON public.events
FOR EACH ROW EXECUTE FUNCTION public.flow_require_owner();
