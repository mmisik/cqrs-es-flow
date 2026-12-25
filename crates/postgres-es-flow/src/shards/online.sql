-- Private, single-use source spool. A committed counter update and its row
-- images are indivisible. A rollback consumes no offset. Never use a sequence
-- or an xid as the commit frontier.
CREATE TABLE public.flow_online_head (
    singleton boolean PRIMARY KEY CHECK(singleton), transfer uuid NOT NULL,
    limits jsonb NOT NULL, ceiling bigint NOT NULL, prefix text NOT NULL,
    tail bigint NOT NULL DEFAULT 0, used bigint NOT NULL DEFAULT 0,
    overflow boolean NOT NULL DEFAULT false, sealed boolean NOT NULL DEFAULT false
);
CREATE TABLE public.flow_online_base (
    singleton boolean PRIMARY KEY CHECK(singleton), boundary bigint NOT NULL,
    total bigint NOT NULL, relations text[] NOT NULL
);
CREATE TABLE public.flow_online_rows (
    base boolean NOT NULL, n bigint NOT NULL, relation text NOT NULL,
    prior text, body text, cost bigint NOT NULL, PRIMARY KEY(base,n)
);
REVOKE ALL ON public.flow_online_head,public.flow_online_base,public.flow_online_rows FROM PUBLIC;

CREATE FUNCTION public.flow_online_record() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET timezone='UTC' SET datestyle='ISO, YMD' SET bytea_output='hex' SET extra_float_digits=3 AS $$
DECLARE
    route text;
    prior text;
    body text;
    size bigint;
    slot bigint;
BEGIN
    SELECT prefix INTO route FROM public.flow_online_head WHERE NOT overflow AND NOT sealed;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF TG_OP <> 'INSERT' THEN
        IF (CASE TG_ARGV[1]
            WHEN 'message' THEN (row_to_json(OLD)->>'flow_moving')::boolean
            WHEN 'history' THEN public.flow_stream_prefix(public.flow_subject_stream((row_to_json(OLD)->>'subject_id')::uuid))=route
            ELSE public.flow_stream_prefix(row_to_json(OLD)->>TG_ARGV[1])=route END)
        THEN prior := row_to_json(OLD)::text; END IF;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        IF (CASE TG_ARGV[1]
            WHEN 'message' THEN (row_to_json(NEW)->>'flow_moving')::boolean
            WHEN 'history' THEN public.flow_stream_prefix(public.flow_subject_stream((row_to_json(NEW)->>'subject_id')::uuid))=route
            ELSE public.flow_stream_prefix(row_to_json(NEW)->>TG_ARGV[1])=route END)
        THEN body := row_to_json(NEW)::text; END IF;
    END IF;
    IF prior IS NULL AND body IS NULL THEN RETURN NULL; END IF;
    size := 256::bigint + coalesce(octet_length(prior),0) + coalesce(octet_length(body),0);
    UPDATE public.flow_online_head SET
        overflow=ceiling-used<size,
        used=CASE WHEN ceiling-used<size THEN used ELSE used+size END,
        tail=CASE WHEN ceiling-used<size THEN tail ELSE tail+1 END
        WHERE NOT overflow AND NOT sealed RETURNING tail INTO slot;
    IF FOUND AND NOT (SELECT overflow FROM public.flow_online_head) THEN
        INSERT INTO public.flow_online_rows VALUES(false,slot,TG_ARGV[0],prior,body,size);
    END IF;
    RETURN NULL;
END $$;
REVOKE EXECUTE ON FUNCTION public.flow_online_record() FROM PUBLIC;

-- Bound the durable base even if the group grows after preflight.
CREATE FUNCTION public.flow_online_snapshot(q text, route text, rel text,
    INOUT n bigint, INOUT remaining bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    image text;
    size bigint;
BEGIN
    FOR image IN EXECUTE q USING route LOOP
        size := 256::bigint + octet_length(image);
        remaining := remaining-size;
        IF remaining<0 THEN RAISE EXCEPTION 'online base limit exceeded'; END IF;
        n := n+1;
        INSERT INTO public.flow_online_rows VALUES(true,n,rel,NULL,image,size);
    END LOOP;
END $$;
REVOKE EXECUTE ON FUNCTION public.flow_online_snapshot(text,text,text,bigint,bigint) FROM PUBLIC;
