-- cqrs-es-flow migration 2: every escape the `json` events table can hold but `jsonb` cannot
-- is rewritten to U+FFFD in the flow_log copy, and the capture conflict is marked.
--
-- Appended, not folded into 0001, so databases that applied 0001 upgrade in place (the ledger
-- keeps each script's checksum; editing 0001 would refuse every such database until it is
-- wiped). Both functions here REPLACE the 0001 definitions of the same name: if you ever change
-- them in 0001 before 0.1, change them here too (or fold this file away).
--
-- 1. flow_json_to_jsonb. 0001 replaced the `\u0000` escape (SQLSTATE 22P05) with U+FFFD. The
--    events table's `json` type also stores **lone surrogate escapes** verbatim (`\ud800`
--    through `\udfff` not in a `\udXXX\udYYY` pair; `JSON.stringify` of an ill-formed JavaScript
--    string writes them), and the `jsonb` cast rejects those with SQLSTATE 22P02. On 0001 the
--    plain cast ran outside the caught error and the whole write rolled back - the aggregate
--    was unwritable for as long as its payloads carried such an escape. This definition catches
--    both SQLSTATEs and rewrites every escape jsonb cannot represent (NUL, lone surrogates) to
--    U+FFFD, U+FFFD, in one left-to-right pass that keeps valid surrogate pairs (emoji) and
--    escaped-backslash sequences exactly as they were. A json number that overflows `numeric`
--    (SQLSTATE 22003) is not rewritten: any rewrite would change its value, so it still fails
--    the write, loudly.
--
-- 2. flow_log_capture. Same function as 0001 with one change: the capture-conflict refusal
--    (SQLSTATE FLW02, an aggregate's events were deleted while its flow_log copy stayed) now
--    starts its message with the stable marker `flow_capture_conflict:`, the way the
--    duplicate-command refusal starts with `flow_duplicate_command:`. cqrs_es_flow::
--    is_capture_conflict recognises the marker (and the SQLSTATE) in the error postgres-es
--    returns, so an erasure workflow can tell "erase the stale flow_log copy and retry" apart
--    from an aggregate conflict.

-- json -> jsonb for the capture copy. The postgres-es events table stores payload and metadata
-- as json, which keeps the text verbatim; jsonb cannot represent a NUL (`\u0000`, SQLSTATE
-- 22P05) or a lone surrogate escape (`\ud800`..`\udfff` outside a pair, SQLSTATE 22P02). Here
-- every such escape becomes � (U+FFFD, the replacement character) in the flow_log copy only; the
-- row in the events table is not touched.
--
-- "Real" means the backslash that starts the escape is itself not escaped, i.e. it is preceded
-- by an even number of backslashes: the json text "\\u0000" is the six-character string
-- backslash,u,0,0,0,0 and stays as it is, and so does "\\ud83d" (an escaped backslash followed
-- by the literal text u,d,8,3,d).
--
-- Cost: one regex scan of the text; without a match (the usual payload) the plain cast runs
-- with no exception block. With a match the plain cast is tried first inside a BEGIN ...
-- EXCEPTION block (usually the match was a valid surrogate pair or a fake sequence and the cast
-- just succeeds), and only on 22P05/22P02 is the text rewritten in one pass and cast again.
CREATE OR REPLACE FUNCTION flow_json_to_jsonb(p_json json) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_text  text   := p_json::text;
    v_len   integer := length(v_text);
    v_head  integer;  -- first character not yet appended to v_out
    v_bs    integer;  -- position of the next backslash at or after v_head (0 = none)
    v_run   integer;  -- length of the backslash run at v_bs
    v_pairs integer;  -- backslashes of the run that are escaped pairs (an even prefix)
    v_out   text;
    v_bytes bytea;
    v_cp    integer;  -- the code point of the escape at v_head
    v_next  integer;  -- the code point of the escape after it (pair check)
BEGIN
    -- No NUL or surrogate escape anywhere (not even a fake one behind an escaped backslash):
    -- the plain cast is safe.
    IF v_text !~ '\\u(0000|[dD][89abcdefABCDEF][0-9a-fA-F]{2})' THEN
        RETURN p_json::jsonb;
    END IF;
    BEGIN
        RETURN p_json::jsonb;
    EXCEPTION
        WHEN untranslatable_character OR invalid_text_representation THEN
            v_out  := '';
            v_head := 1;
            LOOP
                v_bs := strpos(substr(v_text, v_head), '\');
                EXIT WHEN v_bs = 0;
                v_bs := v_head + v_bs - 1;
                v_run := 0;
                WHILE substr(v_text, v_bs + v_run, 1) = '\' LOOP
                    v_run := v_run + 1;
                END LOOP;
                v_pairs := v_run - (v_run % 2);
                -- The literal stretch before the run and the escaped-backslash pairs stay.
                v_out := v_out || substr(v_text, v_head, v_bs - v_head);
                IF v_pairs > 0 THEN
                    v_out := v_out || repeat('\', v_pairs);
                END IF;
                v_head := v_bs + v_pairs;
                EXIT WHEN v_head > v_len;  -- a trailing backslash cannot survive json input
                IF substr(v_text, v_head, 2) = '\u' THEN
                    v_bytes := decode(substr(v_text, v_head + 2, 4), 'hex');
                    v_cp := get_byte(v_bytes, 0) * 256 + get_byte(v_bytes, 1);
                    IF v_cp = 0 THEN
                        v_out  := v_out || '\ufffd';
                        v_head := v_head + 6;
                    ELSIF v_cp >= 55296 AND v_cp <= 56319 THEN  -- D800..DBFF high surrogate
                        -- A valid pair needs a low surrogate escape right after it.
                        IF substr(v_text, v_head + 6, 2) = '\u' THEN
                            v_bytes := decode(substr(v_text, v_head + 8, 4), 'hex');
                            v_next := get_byte(v_bytes, 0) * 256 + get_byte(v_bytes, 1);
                            IF v_next >= 56320 AND v_next <= 57343 THEN  -- DC00..DFFF
                                v_out  := v_out || substr(v_text, v_head, 12);  -- the pair stays
                                v_head := v_head + 12;
                            ELSE
                                v_out  := v_out || '\ufffd';
                                v_head := v_head + 6;
                            END IF;
                        ELSE
                            v_out  := v_out || '\ufffd';
                            v_head := v_head + 6;
                        END IF;
                    ELSIF v_cp >= 56320 AND v_cp <= 57343 THEN  -- DC00..DFFF, lone low surrogate
                        v_out  := v_out || '\ufffd';
                        v_head := v_head + 6;
                    ELSE
                        v_out  := v_out || substr(v_text, v_head, 6);
                        v_head := v_head + 6;
                    END IF;
                ELSE
                    -- \" \\ \/ \b \f \n \r \t: not something jsonb rejects.
                    v_out  := v_out || substr(v_text, v_head, 2);
                    v_head := v_head + 2;
                END IF;
            END LOOP;
            RETURN (v_out || substr(v_text, v_head))::jsonb;
    END;
END
$$;

-- Statement trigger body for INSERT on an events table (installed by flow_install_capture).
-- Identical to the 0001 definition except for the FLW02 message, which now carries the stable
-- `flow_capture_conflict:` marker; see the file header. Keep the two in sync.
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
                        MESSAGE = format(
                            'flow_duplicate_command: command %s was already committed for %s/%s',
                            v_command, NEW.aggregate_type, NEW.aggregate_id),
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
                    'flow_log: %s/%s sequence %s written by xid %s but its predecessor by later xid %s; retry the transaction',
                    NEW.aggregate_type, NEW.aggregate_id, NEW.sequence, v_tx, v_prev_tx),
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
            MESSAGE = format(
                'flow_capture_conflict: %s/%s sequence %s is already in flow_log; the aggregate''s events were deleted without forgetting it',
                NEW.aggregate_type, NEW.aggregate_id, NEW.sequence),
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
