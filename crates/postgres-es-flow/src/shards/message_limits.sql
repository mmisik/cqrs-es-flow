-- Apply once after messages.sql with dispatchers stopped.
ALTER TABLE public.flow_outbox
    ADD COLUMN attempt_limit bigint NOT NULL DEFAULT 12 CHECK (attempt_limit > 0),
    ADD CHECK (attempts >= 0);
-- Preserve exhausted legacy intents for explicit operator review.
UPDATE public.flow_outbox SET attempt_limit=attempts WHERE attempts>attempt_limit;
DROP INDEX public.flow_outbox_due;
CREATE INDEX flow_outbox_due ON public.flow_outbox(destination,ready_at,id)
    WHERE reply IS NULL AND attempts < attempt_limit;

-- Neither expiry nor a successful reply proves that all backups and delayed
-- attempts are gone. Fail closed even for an accidental privileged purge.
CREATE FUNCTION public.flow_keep_message_evidence() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'message evidence is retained indefinitely';
END $$;
CREATE TRIGGER flow_keep_inbox BEFORE DELETE OR TRUNCATE ON public.flow_inbox
    FOR EACH STATEMENT EXECUTE FUNCTION public.flow_keep_message_evidence();
CREATE TRIGGER flow_keep_outbox BEFORE DELETE OR TRUNCATE ON public.flow_outbox
    FOR EACH STATEMENT EXECUTE FUNCTION public.flow_keep_message_evidence();
