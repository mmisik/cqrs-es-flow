-- Dedicated owner only. Claims have no stream key, so fence the whole queue.
CREATE FUNCTION public.flow_require_writer() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM FROM public.flow_owners FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'owner fenced' USING ERRCODE = 'FLW11';
    END IF;
    RETURN NULL;
END $$;
REVOKE EXECUTE ON FUNCTION public.flow_require_writer() FROM PUBLIC;

DO $$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['flow_sagas','flow_history','flow_inbox','flow_outbox'] LOOP
        IF to_regclass('public.' || t) IS NOT NULL THEN
            EXECUTE format('CREATE TRIGGER flow_require_writer BEFORE INSERT OR UPDATE OR DELETE
                            ON public.%I FOR EACH STATEMENT EXECUTE FUNCTION public.flow_require_writer()', t);
        END IF;
    END LOOP;
END $$;
