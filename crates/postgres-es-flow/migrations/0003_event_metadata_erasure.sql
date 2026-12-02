-- Remove subject-linked identifiers from persisted error text and add in-place event metadata erasure.

-- This forward migration updates the functions created by 0001 without changing its checksum.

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
    v_meta    jsonb  := flow_json_to_jsonb(NEW.metadata);
    v_command text;
    v_rows    bigint;
BEGIN
    IF 'dedupe_commands' = ANY (v_args) THEN
        v_command := v_meta ->> 'flow.command_id';
        IF v_command IS NOT NULL THEN
            INSERT INTO flow_commands (aggregate_type, aggregate_id, command_id, tx)
            VALUES (NEW.aggregate_type, NEW.aggregate_id, v_command, v_tx)
            ON CONFLICT (aggregate_type, aggregate_id, command_id) DO NOTHING;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
            IF v_rows = 0 THEN
                SELECT c.tx
                  INTO v_prev_tx
                  FROM flow_commands c
                 WHERE c.aggregate_type = NEW.aggregate_type
                   AND c.aggregate_id = NEW.aggregate_id
                   AND c.command_id = v_command;
                -- Not found: the conflicting row is not visible to this snapshot, so another
                -- transaction committed it.
                IF NOT FOUND OR v_prev_tx <> v_tx THEN
                    RAISE EXCEPTION USING
                        ERRCODE = 'FLW01',
                        -- No aggregate id in the message: it is subject-linked for several
                        -- aggregate types, and this text lands in logs and
                        -- flow_checkpoints.last_error. The command id and the type say which.
                        MESSAGE = format(
                            'flow_duplicate_command: command %s was already committed for %s',
                            v_command, NEW.aggregate_type),
                        HINT = 'A redelivery of a command that already took effect; the commit was refused and wrote nothing.';
                END IF;
            END IF;
        END IF;
    END IF;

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
                    'flow_log: %s sequence %s written by xid %s but its predecessor by later xid %s; retry the transaction',
                    NEW.aggregate_type, NEW.sequence, v_tx, v_prev_tx),
                HINT = 'The transaction acquired its xid before reading the aggregate; retrying gets a fresh xid.';
        END IF;
    END IF;

    INSERT INTO flow_log (tx, aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
    VALUES (v_tx, NEW.aggregate_type, NEW.aggregate_id, NEW.sequence, NEW.event_type, NEW.event_version,
            flow_json_to_jsonb(NEW.payload), v_meta)
    ON CONFLICT (aggregate_type, aggregate_id, sequence) DO NOTHING;
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    IF v_rows = 0 THEN
        -- The events table accepted a row whose key flow_log already holds: the aggregate's events
        -- were deleted without flow_forget_aggregate. Not 23505 (see the FLW01 note in 0001):
        -- postgres-es turns 23505 into a retryable AggregateConflict and the caller would retry
        -- forever. The stable marker lets cqrs_es_flow::is_capture_conflict recognise it.
        RAISE EXCEPTION USING
            ERRCODE = 'FLW02',
            -- No aggregate id in the message (subject-linked; lands in logs and
            -- flow_checkpoints.last_error): the type and the sequence say which row.
            MESSAGE = format(
                'flow_capture_conflict: %s sequence %s is already in flow_log; the aggregate''s events were deleted without forgetting it',
                NEW.aggregate_type, NEW.sequence),
            HINT = 'Erase the stale flow_log copy with flow_forget_aggregate(aggregate_type, aggregate_id) - never by hand - and retry the write.';
    END IF;

    IF 'notify' = ANY (v_args) THEN
        -- Identical (channel, payload) pairs are folded per transaction, so a
        -- multi-event transaction sends one notification at commit.
        PERFORM pg_notify('flow_log', '');
    END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION flow_check_capture_of(p_aggregate_type text, p_aggregate_id text,
                                                 p_log_sequence bigint) RETURNS boolean
    LANGUAGE plpgsql
    STABLE
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_rel    regclass;
    v_seq    bigint;
    v_tables integer := 0;
BEGIN
    FOR v_rel IN SELECT flow_captured_tables() LOOP
        v_tables := v_tables + 1;
        EXECUTE format('SELECT max(sequence) FROM %s WHERE aggregate_type = $1 AND aggregate_id = $2', v_rel)
           INTO v_seq USING p_aggregate_type, p_aggregate_id;
        IF v_seq > coalesce(p_log_sequence, 0) THEN
            RAISE EXCEPTION USING
                ERRCODE = 'FLW04',
                -- No aggregate id in the message (subject-linked; lands in logs and
                -- flow_checkpoints.last_error): the type and the sequences say which.
                MESSAGE = format('flow_log is missing events of %s: %s has sequence %s, flow_log %s; capture is disabled or missing on %s',
                                 p_aggregate_type, v_rel, v_seq,
                                 coalesce(p_log_sequence::text, 'none'), v_rel),
                HINT = 'Enable the trigger flow_log_capture on that table (install_capture), then backfill the missing events.';
        END IF;
    END LOOP;
    IF v_tables = 0 THEN
        RAISE EXCEPTION USING
            ERRCODE = 'FLW04',
            MESSAGE = 'no events table is captured into flow_log (install_capture), so a write cannot be located';
    END IF;
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION flow_check_write_receipt(p_aggregate_type text, p_aggregate_id text,
                                                    p_write_id text) RETURNS boolean
    LANGUAGE plpgsql
    STABLE
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_rel    regclass;
    v_found  boolean;
    v_tables integer := 0;
BEGIN
    FOR v_rel IN SELECT flow_captured_tables() LOOP
        v_tables := v_tables + 1;
        -- ->> on the json column itself: a cast to jsonb would fail on a \u0000 escape.
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s WHERE aggregate_type = $1 AND aggregate_id = $2
                                                       AND metadata ->> ''flow.write_id'' = $3)', v_rel)
           INTO v_found USING p_aggregate_type, p_aggregate_id, p_write_id;
        IF v_found THEN
            RAISE EXCEPTION USING
                ERRCODE = 'FLW04',
                -- No aggregate id in the message (subject-linked; lands in logs and
                -- flow_checkpoints.last_error): the write id and the type say which.
                MESSAGE = format('flow_log is missing the events of write %s on %s: they are in %s; capture is disabled or missing on %s',
                                 p_write_id, p_aggregate_type, v_rel, v_rel),
                HINT = 'Enable the trigger flow_log_capture on that table (install_capture), then backfill the missing events.';
        END IF;
    END LOOP;
    IF v_tables = 0 THEN
        RAISE EXCEPTION USING
            ERRCODE = 'FLW04',
            MESSAGE = 'no events table is captured into flow_log (install_capture), so a write cannot be located';
    END IF;
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION flow_erase_event_metadata(p_key text, p_value text) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_redacted bigint;
BEGIN
    UPDATE flow_log
       SET metadata = metadata - p_key
     WHERE metadata ->> p_key = p_value;
    GET DIAGNOSTICS v_redacted = ROW_COUNT;
    RETURN v_redacted;
END
$$;
