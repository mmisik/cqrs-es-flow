-- cqrs-es-flow phase-0 spike: global, gap-safe event log for postgres-es.
--
-- Requires PostgreSQL >= 13 (xid8, pg_current_xact_id(), pg_current_snapshot(),
-- pg_snapshot_xmin()). EXECUTE FUNCTION in CREATE TRIGGER needs >= 11.
--
-- All objects are created in the first schema of the current search_path.
-- The trigger function pins that search_path (SET search_path FROM CURRENT) so
-- an inserting session with a different / hostile search_path still writes to
-- this flow_log.
--
-- The script is idempotent.

CREATE TABLE IF NOT EXISTS flow_log
(
    position       bigserial   PRIMARY KEY,
    -- Top-level transaction id of the inserting transaction (64-bit, epoch
    -- extended, never wraps). The read cursor is (tx, position).
    tx             xid8        NOT NULL DEFAULT pg_current_xact_id(),
    aggregate_type text        NOT NULL,
    aggregate_id   text        NOT NULL,
    sequence       bigint      NOT NULL,
    event_type     text        NOT NULL,
    event_version  text        NOT NULL,
    payload        jsonb       NOT NULL,
    metadata       jsonb       NOT NULL,
    occurred_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (aggregate_type, aggregate_id, sequence)
);

-- The reader walks this index: (tx, position) > cursor AND tx < xmin
-- ORDER BY tx, position LIMIT n.
CREATE INDEX IF NOT EXISTS flow_log_tx_position_idx ON flow_log (tx, position);

CREATE TABLE IF NOT EXISTS flow_checkpoints
(
    name       text        PRIMARY KEY,
    tx         xid8        NOT NULL DEFAULT '0',
    position   bigint      NOT NULL DEFAULT 0,
    updated_at timestamptz
);

-- Row trigger body. Options are passed as trigger arguments (TG_ARGV):
--   'no_notify'    : do not pg_notify('flow_log', ''). NOTIFY serializes the
--                    commits of all notifying transactions cluster-wide
--                    (FINDINGS.md); without it consumers rely on polling.
--   'strict_order' : refuse (SQLSTATE 40001) an event whose predecessor
--                    (same aggregate, sequence - 1) was logged by a
--                    transaction with a HIGHER xid. Such a row would be
--                    delivered before its predecessor by a (tx, position)
--                    reader. Costs one index probe per inserted event.
CREATE OR REPLACE FUNCTION flow_log_capture() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_tx      xid8   := pg_current_xact_id();
    -- TG_ARGV is NULL (not '{}') when the trigger has no arguments, and
    -- NOT ('x' = ANY (NULL)) is NULL, i.e. false in IF.
    v_args    text[] := coalesce(TG_ARGV, '{}');
    v_prev_tx xid8;
BEGIN
    IF 'strict_order' = ANY (v_args) THEN
        SELECT l.tx
          INTO v_prev_tx
          FROM flow_log l
         WHERE l.aggregate_type = NEW.aggregate_type
           AND l.aggregate_id = NEW.aggregate_id
           AND l.sequence = NEW.sequence - 1;
        IF FOUND AND v_prev_tx > v_tx THEN
            RAISE EXCEPTION USING
                ERRCODE = 'serialization_failure',
                MESSAGE = format(
                    'flow_log: %s/%s sequence %s written by xid %s but its predecessor by later xid %s; retry the transaction',
                    NEW.aggregate_type, NEW.aggregate_id, NEW.sequence, v_tx, v_prev_tx),
                HINT = 'The transaction acquired its xid before reading the aggregate; retrying gets a fresh xid.';
        END IF;
    END IF;

    INSERT INTO flow_log (tx, aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
    VALUES (v_tx, NEW.aggregate_type, NEW.aggregate_id, NEW.sequence, NEW.event_type, NEW.event_version,
            NEW.payload::jsonb, NEW.metadata::jsonb);

    IF NOT ('no_notify' = ANY (v_args)) THEN
        -- Identical (channel, payload) pairs are folded per transaction, so a
        -- multi-event transaction sends one notification at commit.
        PERFORM pg_notify('flow_log', '');
    END IF;
    RETURN NULL;
END
$$;

-- Installs (or re-installs) the capture trigger on an events table.
-- Arguments are identifiers (unquoted names), quoted here with %I.
-- With p_backfill, events already in the table are copied into flow_log in the
-- same transaction. CREATE TRIGGER takes SHARE ROW EXCLUSIVE on the events
-- table, which blocks concurrent inserts until commit, so nothing falls between
-- the backfill and the trigger.
CREATE OR REPLACE FUNCTION flow_install_capture(p_schema text, p_table text, p_options text[] DEFAULT '{}',
                                                p_backfill boolean DEFAULT false) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_args   text := coalesce((SELECT string_agg(quote_literal(o), ', ') FROM unnest(p_options) AS o), '');
    v_copied bigint := 0;
BEGIN
    EXECUTE format('DROP TRIGGER IF EXISTS flow_log_capture ON %I.%I', p_schema, p_table);
    EXECUTE format('CREATE TRIGGER flow_log_capture AFTER INSERT ON %I.%I FOR EACH ROW EXECUTE FUNCTION flow_log_capture(%s)',
                   p_schema, p_table, v_args);
    IF p_backfill THEN
        EXECUTE format(
            'INSERT INTO flow_log (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
             SELECT aggregate_type, aggregate_id, sequence, event_type, event_version, payload::jsonb, metadata::jsonb
               FROM %I.%I
              ORDER BY aggregate_type, aggregate_id, sequence
             ON CONFLICT (aggregate_type, aggregate_id, sequence) DO NOTHING', p_schema, p_table);
        GET DIAGNOSTICS v_copied = ROW_COUNT;
    END IF;
    RETURN v_copied;
END
$$;
