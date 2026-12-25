-- One-time upgrade after message_limits.sql. Run with workers stopped.
CREATE TABLE public.flow_message_gate (
    singleton boolean PRIMARY KEY CHECK (singleton),
    fence uuid
);
INSERT INTO public.flow_message_gate VALUES (true, NULL);

-- Keep the existing runtime grant. Evidence reads for reconciliation
-- must wait for verification just like first admissions.
CREATE OR REPLACE FUNCTION public.flow_lock_message_owner(key text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM FROM public.flow_message_gate WHERE singleton AND fence IS NULL FOR SHARE;
    IF NOT FOUND THEN RETURN false; END IF;
    PERFORM FROM public.flow_owners o WHERE o.owner=split_part(key,'/',1)
        AND o.generation::text=split_part(key,'/',2) FOR SHARE;
    RETURN FOUND;
END $$;

ALTER TABLE public.flow_outbox ADD COLUMN erased boolean NOT NULL DEFAULT false;
ALTER TABLE public.flow_inbox ADD COLUMN erased boolean NOT NULL DEFAULT false;
CREATE INDEX flow_inbox_command ON public.flow_inbox ((id::text)) WHERE NOT erased;
CREATE INDEX flow_outbox_live_source ON public.flow_outbox ((message #>> '{command,source}')) WHERE NOT erased;
CREATE INDEX flow_inbox_live_target ON public.flow_inbox ((message #>> '{command,target}')) WHERE NOT erased;

-- SHARE locks live to commit. A fence waits for effects and acknowledgements
-- already in flight and is checked even by routers connected before the fence.
CREATE FUNCTION public.flow_message_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM FROM public.flow_message_gate WHERE singleton AND fence IS NULL FOR SHARE;
    IF NOT FOUND OR public.flow_restore_pending() THEN
        RAISE EXCEPTION 'message delivery fenced';
    END IF;
    IF TG_OP='UPDATE' AND OLD.erased THEN
        RAISE EXCEPTION 'message permanently retired';
    END IF;
    IF NEW.erased AND (NEW.message <> 'null'::jsonb OR NEW.reply IS DISTINCT FROM 'null'::jsonb) THEN
        RAISE EXCEPTION 'invalid message tombstone';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER flow_message_write BEFORE INSERT OR UPDATE ON public.flow_inbox
    FOR EACH ROW EXECUTE FUNCTION public.flow_message_write();
CREATE TRIGGER flow_message_write BEFORE INSERT OR UPDATE ON public.flow_outbox
    FOR EACH ROW EXECUTE FUNCTION public.flow_message_write();

-- Keep unresolved workflows and their command evidence through all outages.
CREATE FUNCTION public.flow_retain_remote_work() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_TABLE_NAME='flow_sagas' THEN
        IF TG_OP='INSERT' THEN
            IF EXISTS (SELECT FROM public.flow_outbox WHERE instance_id=NEW.id AND erased) THEN
                -- Treat a replayed starter like ON CONFLICT DO NOTHING.
                RETURN NULL;
            END IF;
            RETURN NEW;
        END IF;
        IF EXISTS (SELECT FROM public.flow_outbox WHERE instance_id=OLD.id AND NOT erased) THEN
            RAISE EXCEPTION 'retire workflow messages before pruning';
        END IF;
    ELSIF EXISTS (SELECT FROM public.flow_inbox WHERE NOT erased AND id::text=OLD.command_id)
       OR EXISTS (SELECT FROM public.flow_outbox WHERE NOT erased
                  AND message #>> '{command,source}'=OLD.aggregate_id)
       OR EXISTS (SELECT FROM public.flow_inbox WHERE NOT erased
                  AND message #>> '{command,target}'=OLD.aggregate_id) THEN
        RAISE EXCEPTION 'retire workflow messages before pruning commands';
    END IF;
    RETURN OLD;
END $$;
CREATE TRIGGER flow_retain_remote_work BEFORE INSERT OR DELETE ON public.flow_sagas
    FOR EACH ROW EXECUTE FUNCTION public.flow_retain_remote_work();
CREATE TRIGGER flow_retain_remote_work BEFORE DELETE ON public.flow_commands
    FOR EACH ROW EXECUTE FUNCTION public.flow_retain_remote_work();
