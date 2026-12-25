-- Opt-in. Install once on each participant before enabling remote decisions.
CREATE TABLE flow_message_routes (
    prefix text PRIMARY KEY,
    shard text NOT NULL,
    local_owner boolean NOT NULL,
    system_id bigint NOT NULL,
    db_name text NOT NULL
);
-- Row locks require UPDATE privileges. Keep those with the schema owner.
CREATE FUNCTION public.flow_lock_message_owner(key text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM FROM public.flow_owners o WHERE o.owner=split_part(key,'/',1)
        AND o.generation::text=split_part(key,'/',2) FOR SHARE;
    RETURN FOUND;
END $$;
REVOKE EXECUTE ON FUNCTION public.flow_lock_message_owner(text) FROM PUBLIC;

CREATE TABLE flow_outbox (
    id uuid PRIMARY KEY,
    instance_id uuid NOT NULL,
    transition bigint NOT NULL,
    destination text NOT NULL,
    message jsonb NOT NULL,
    ready_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts bigint NOT NULL DEFAULT 0,
    reply jsonb,
    UNIQUE (instance_id, transition)
);
CREATE INDEX flow_outbox_due ON flow_outbox(destination,ready_at,id) WHERE reply IS NULL;

CREATE TABLE flow_inbox (
    origin text NOT NULL,
    id uuid NOT NULL,
    message jsonb NOT NULL,
    reply jsonb,
    PRIMARY KEY (origin,id)
);
