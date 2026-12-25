-- cqrs-es-flow initial PostgreSQL schema.
--
-- Requires PostgreSQL >= 13 (xid8, pg_current_xact_id(), pg_current_snapshot(),
-- pg_snapshot_xmin()). EXECUTE FUNCTION in CREATE TRIGGER needs >= 11.
--
-- All objects are created in the first schema of the current search_path.
-- The trigger function pins that search_path (SET search_path FROM CURRENT) so
-- an inserting session with a different / hostile search_path still writes to
-- this flow_log.
--
-- Hazards of the capture trigger (see flow_json_to_jsonb, flow_forget_aggregate, flow_log_truncate):
-- NUL and lone surrogate escapes in json are replaced by U+FFFD in the copy. Re-creating an aggregate whose events
-- were deleted needs flow_forget_aggregate (else SQLSTATE FLW02); TRUNCATE of the events table
-- empties flow_log. Not captured when session_replication_role = replica (pg_restore data-only,
-- logical replication apply): triggers do not fire, see the crate README.
--
-- The trigger that fills flow_log is installed on the (renamable) postgres-es events table
-- by postgres_es_flow::install_capture, which calls flow_install_capture() below.

-- Only an operator may extend the selected physical history on promotion.
-- A logical restore discards the entire ancestry, even without xid rewrites.
CREATE TABLE IF NOT EXISTS flow_read_generations (
    ordinal bigint PRIMARY KEY,
    generation uuid UNIQUE NOT NULL DEFAULT gen_random_uuid()
);
INSERT INTO flow_read_generations (ordinal) VALUES (1) ON CONFLICT DO NOTHING;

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
    -- Tombstoned rows keep their sequence and position but are skipped by subscriptions.
    erased         boolean     NOT NULL DEFAULT false,
    UNIQUE (aggregate_type, aggregate_id, sequence)
);

-- The reader walks this index: (tx, position) > cursor AND tx < xmin
-- ORDER BY tx, position LIMIT n.
CREATE INDEX IF NOT EXISTS flow_log_tx_position ON flow_log (tx, position);

CREATE TABLE IF NOT EXISTS flow_checkpoints
(
    name       text        PRIMARY KEY,
    tx         xid8        NOT NULL DEFAULT '0',
    position   bigint      NOT NULL DEFAULT 0,
    -- Failure bookkeeping for the event after the checkpoint (see FlowStore::
    -- record_subscription_failure): consecutive failures, last error, earliest next attempt.
    parked     boolean     NOT NULL DEFAULT false,
    parked_at  timestamptz,
    attempts   integer     NOT NULL DEFAULT 0,
    last_error text,
    retry_at   timestamptz,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- The primary key serializes registration against ordered use of the same name.
    partition_count integer,
    routing_version integer,
    generation bigint,
    source_type text,
    view_table text,
    CONSTRAINT flow_projection_routing CHECK (
        num_nonnulls(partition_count, routing_version, generation, source_type, view_table) = 0
        OR (num_nonnulls(partition_count, routing_version, generation, source_type, view_table) = 5
            AND name <> '' AND name NOT LIKE 'flow.%'
            AND partition_count BETWEEN 1 AND 1024 AND routing_version = 1
            AND generation > 0 AND source_type <> '' AND view_table <> ''
            AND (partition_count = 1 OR (parked AND position = 0 AND tx = '0'::xid8)))
    ),
    partitions_ready boolean NOT NULL DEFAULT false,
    projection_name text,
    projection_generation bigint,
    partition_id integer,
    UNIQUE (name, generation),
    UNIQUE (projection_name, projection_generation, partition_id),
    FOREIGN KEY (projection_name, projection_generation)
        REFERENCES flow_checkpoints (name, generation) MATCH FULL,
    CONSTRAINT flow_partition_key CHECK (
        (projection_name IS NULL AND partition_id IS NULL) OR
        (projection_name IS NOT NULL AND partition_id IS NOT NULL
         AND partition_id BETWEEN 0 AND 1023 AND partition_count IS NULL)
    ),
    projection_revision bigint,
    event_types text[],
    CONSTRAINT flow_projection_definition CHECK (
        (partition_count IS NULL AND projection_revision IS NULL AND event_types IS NULL)
        OR (partition_count IS NOT NULL AND projection_revision IS NOT NULL
            AND projection_revision > 0 AND event_types IS NOT NULL)
    )
);

-- Every generation has a permanent physical subscription. Only the serving
-- generation has an epoch. Rollback publishes a new epoch, never a reused one.
CREATE TABLE flow_projection_generations (
    logical_name text NOT NULL CHECK (logical_name <> ''),
    generation bigint NOT NULL,
    subscription text NOT NULL UNIQUE,
    active_epoch bigint CHECK (active_epoch > 0),
    PRIMARY KEY (logical_name, generation),
    FOREIGN KEY (subscription, generation) REFERENCES flow_checkpoints (name, generation)
);
CREATE UNIQUE INDEX flow_one_active_projection ON flow_projection_generations (logical_name)
    WHERE active_epoch IS NOT NULL;

-- Unsigned first 32 bits of SHA-256. int4send uses network byte order.
CREATE FUNCTION flow_partition_v1(kind text, id text, buckets integer)
RETURNS integer LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE
    k bytea := convert_to(kind, 'UTF8');
    i bytea := convert_to(id, 'UTF8');
    d bytea;
BEGIN
    IF buckets NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'invalid partition count' USING ERRCODE = '22023';
    END IF;
    d := sha256(int4send(length(k)) || k || int4send(length(i)) || i);
    RETURN ((get_byte(d,0)::bigint * 16777216 + get_byte(d,1) * 65536
             + get_byte(d,2) * 256 + get_byte(d,3)) % buckets)::integer;
END
$$;

-- Compare the entire sorted multiset, including duplicates and out-of-range IDs.
CREATE FUNCTION flow_complete_partitions(ids integer[], buckets integer)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT coalesce(ids = ARRAY(SELECT generate_series(0, buckets - 1)), false)
$$;

CREATE VIEW flow_partition_health AS
SELECT c.partition_count, bool_and(c.partitions_ready AND
       flow_complete_partitions(ARRAY(
           SELECT p.partition_id FROM flow_checkpoints p
            WHERE p.projection_name = c.name AND p.projection_generation = c.generation
            ORDER BY p.partition_id), c.partition_count)) AS complete
  FROM flow_checkpoints c WHERE c.partition_count > 1
 GROUP BY c.partition_count;
GRANT SELECT ON flow_partition_health TO PUBLIC;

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

-- jsonb has already rejected escapes it cannot represent, so capture copies it verbatim.
CREATE OR REPLACE FUNCTION flow_json_to_jsonb(p_json jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
BEGIN
    RETURN p_json;
END;
$$;

-- Statement trigger body for TRUNCATE of an events table (installed by flow_install_capture):
-- empties flow_log. DELETE rather than TRUNCATE: TRUNCATE would take ACCESS EXCLUSIVE on flow_log
-- (stalling every reader, and able to deadlock with a writer that holds a row lock on events and
-- waits for it), and is not MVCC-safe for concurrent snapshots. position and tx keep increasing,
-- so subscription checkpoints stay valid cursors: events written after the TRUNCATE sort after
-- every checkpoint. The copy of EVERY events table captured into this flow_log is emptied.
CREATE OR REPLACE FUNCTION flow_log_truncate() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
BEGIN
    DELETE FROM flow_log;
    RETURN NULL;
END
$$;

-- Workflow, wait, deadline and history tables.
--
-- Timestamps: columns written from a subscription transaction (spawn, wake, deadline
-- schedule/cancel) carry the runtime's `now`; columns written by the queue and the operator
-- paths carry database time (clock_timestamp()) unless the store was built with
-- `use_runtime_clock`, in which case they carry the runtime's `now` too.

-- ---- sagas --------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS flow_sagas (
    id             uuid        PRIMARY KEY,
    saga           text        NOT NULL,
    step           text        NOT NULL,
    state          jsonb       NOT NULL,
    initial_step   text        NOT NULL,
    initial_state  jsonb       NOT NULL,
    status         text        NOT NULL
        CHECK (status IN ('ready', 'running', 'waiting', 'completed', 'failed', 'cancelled')),
    compensating   boolean     NOT NULL DEFAULT false,
    wake           jsonb       NOT NULL DEFAULT '{"kind":"started"}',  -- serialized Wake
    run_at         timestamptz,
    attempts       integer     NOT NULL DEFAULT 0,
    transitions    bigint      NOT NULL DEFAULT 0,
    -- Poll rounds since the instance entered its current step: timer rounds back into the same
    -- step with an unchanged state. They write no history; this counts them. Reset to 0 by
    -- every other advance and by operator advance/restart.
    polls          integer     NOT NULL DEFAULT 0,
    claim_token    uuid,
    claimed_until  timestamptz,
    -- Event boundary of the current logical transition: pg_current_snapshot() at its FIRST
    -- claim. An event is "before" the boundary iff its tx is visible in the snapshot (it
    -- committed before the claim). Kept across retries, timeouts and lease recovery (claim does
    -- COALESCE(existing, snapshot)); NULL until claimed and cleared whenever a new transition
    -- begins (advance, operator advance/restart/terminate, completion).
    claim_snapshot pg_snapshot,
    last_error     text,
    correlation_id text,
    parent_id      uuid,
    root_id        uuid,
    created_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);
-- Due: ready/waiting with run_at passed, or running with an expired lease.
CREATE INDEX IF NOT EXISTS flow_sagas_due ON flow_sagas (run_at)
    WHERE status IN ('ready', 'waiting');
CREATE INDEX IF NOT EXISTS flow_sagas_lease ON flow_sagas (claimed_until)
    WHERE status = 'running';
-- Stable bounded owner diagnostics, in each supported ordering direction.
CREATE INDEX IF NOT EXISTS flow_sagas_diag_updated_asc ON flow_sagas (updated_at ASC, saga COLLATE "C" ASC, id ASC);
CREATE INDEX IF NOT EXISTS flow_sagas_diag_updated_desc ON flow_sagas (updated_at DESC, saga COLLATE "C" ASC, id ASC);
CREATE INDEX IF NOT EXISTS flow_sagas_diag_created_asc ON flow_sagas (created_at ASC, saga COLLATE "C" ASC, id ASC);
CREATE INDEX IF NOT EXISTS flow_sagas_diag_created_desc ON flow_sagas (created_at DESC, saga COLLATE "C" ASC, id ASC);

CREATE INDEX IF NOT EXISTS flow_sagas_by_step ON flow_sagas (saga, step, status);
CREATE INDEX IF NOT EXISTS flow_sagas_correlation ON flow_sagas (correlation_id)
    WHERE correlation_id IS NOT NULL;

-- One row per armed instance: a wait (the instance is `waiting`; a match delivers the event and
-- wakes it) or a wake-up hint (the instance is `ready` with a timer; a match only makes it due
-- now, woken with `nudged`, and the event is not delivered). Both are armed in the same way,
-- under the same boundary and the same lock order.
CREATE TABLE IF NOT EXISTS flow_waits (
    instance_id    uuid        PRIMARY KEY REFERENCES flow_sagas (id) ON DELETE CASCADE,
    kind           text        NOT NULL DEFAULT 'wait' CHECK (kind IN ('wait', 'hint')),
    aggregate_type text        NOT NULL,
    aggregate_id   text        NOT NULL,
    event_types    text[]      NOT NULL DEFAULT '{}',
    until          timestamptz,           -- a wait's expiry; NULL for a hint (its timer is the saga's run_at)
    transition     bigint      NOT NULL,  -- the instance transition that armed the row (fencing)
    -- The arming transition's event boundary (its claim snapshot): only events whose tx is NOT
    -- visible in it match, both in the arming catch-up scan and in the live matcher. NULL
    -- matches every event.
    after_snapshot pg_snapshot
);
CREATE INDEX IF NOT EXISTS flow_waits_target ON flow_waits (aggregate_type, aggregate_id);

-- ---- deadlines ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS flow_deadlines (
    id            uuid        PRIMARY KEY,  -- stable_deadline_id(kind, owner_type, owner_id, slot)
    kind          text        NOT NULL,
    owner_type    text        NOT NULL,
    owner_id      text        NOT NULL,
    slot          text        NOT NULL DEFAULT '',
    generation    bigint      NOT NULL DEFAULT 1,
    round         integer     NOT NULL DEFAULT 0,  -- deliveries the owner rescheduled in this generation
    due_at        timestamptz NOT NULL,  -- as scheduled / rescheduled by the owner
    run_at        timestamptz NOT NULL,  -- when the next delivery attempt runs (retry backoff)
    payload       jsonb       NOT NULL,
    status        text        NOT NULL
        CHECK (status IN ('scheduled', 'delivering', 'delivered', 'cancelled', 'failed')),
    attempts      integer     NOT NULL DEFAULT 0,
    claim_token   uuid,
    claimed_until timestamptz,
    last_error    text,
    created_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (kind, owner_type, owner_id, slot)
);
CREATE INDEX IF NOT EXISTS flow_deadlines_due ON flow_deadlines (run_at)
    WHERE status = 'scheduled';
CREATE INDEX IF NOT EXISTS flow_deadlines_lease ON flow_deadlines (claimed_until)
    WHERE status = 'delivering';

-- ---- history & operator idempotency ------------------------------------------------------
CREATE TABLE IF NOT EXISTS flow_history (
    id           bigserial   PRIMARY KEY,
    at           timestamptz NOT NULL DEFAULT clock_timestamp(),
    subject_id   uuid        NOT NULL,
    kind         text        NOT NULL,
    step         text,
    detail       jsonb       NOT NULL DEFAULT '{}',
    operation_id uuid        UNIQUE
);
CREATE INDEX IF NOT EXISTS flow_history_subject ON flow_history (subject_id, id DESC);

-- cqrs-es-flow: receiver-side command deduplication (the "command ledger").
--
-- Workflow steps and deadline deliveries are at-least-once and send commands with the metadata
-- key 'flow.command_id' (a deterministic id). cqrs-es hands that metadata to the event store only
-- after the aggregate handled the command, so the aggregate cannot see a duplicate; the capture
-- trigger can, because it runs inside the transaction that inserts the events.
--
-- With the 'dedupe_commands' trigger option, every inserted event whose metadata carries
-- 'flow.command_id' records (aggregate_type, aggregate_id, command_id) in flow_commands in the
-- same transaction. If the key was already recorded by a DIFFERENT transaction, the trigger
-- raises SQLSTATE 'FLW01' (a custom code; NOT 23505, which postgres-es maps to a retryable
-- AggregateConflict). The whole commit, events included, rolls back, so the duplicate has no
-- effect. The message starts with 'flow_duplicate_command:' (a stable marker that
-- cqrs_es_flow::is_duplicate_command looks for in the error postgres-es returns).
--
-- Several events of one command share a transaction and therefore insert the same key more than
-- once: that is fine. Commands without the key, and commands that produced no events, are not
-- recorded. Backfill only copies events into flow_log, so the ledger cannot detect a redelivery
-- of a command that committed before capture was installed. Prune by recorded_at once a delivery
-- can no longer be retried.
--
-- Concurrency (READ COMMITTED, the postgres-es default): two transactions inserting the same
-- key serialize on the unique index. The second waits for the first. If the first commits,
-- ON CONFLICT DO NOTHING skips the insert, the following statement sees the committed row
-- (new snapshot) and finds a foreign tx, so the second raises. If the first rolls back, the
-- second inserts. Under REPEATABLE READ or SERIALIZABLE the skipped row may be invisible to the
-- snapshot; a skipped insert with no visible row is also treated as a duplicate.

CREATE TABLE IF NOT EXISTS flow_commands
(
    aggregate_type text        NOT NULL,
    aggregate_id   text        NOT NULL,
    command_id     text        NOT NULL,
    -- Top-level transaction that recorded the key (same-transaction repeats are not duplicates).
    tx             xid8        NOT NULL DEFAULT pg_current_xact_id(),
    recorded_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (aggregate_type, aggregate_id, command_id)
);

CREATE INDEX IF NOT EXISTS flow_commands_recorded_at ON flow_commands (recorded_at);

-- Row trigger body. Options are passed as trigger arguments (TG_ARGV):
--   'notify'       : pg_notify('flow_log', '') on every insert. OPT-IN: NOTIFY
--                    serializes the commits of all notifying transactions
--                    cluster-wide (30-75 % write throughput in the phase-0 spike);
--                    without it consumers poll with a lock-free peek.
--   'strict_order' : refuse (SQLSTATE 40001) an event whose predecessor
--                    (same aggregate, sequence - 1) was logged by a
--                    transaction with a HIGHER xid. Such a row would be
--                    delivered before its predecessor by a (tx, position)
--                    reader. Costs one index probe per inserted event.
--   'dedupe_commands' : record and reject repeated commands using the ledger above.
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
        -- were deleted without flow_forget_aggregate. Not 23505 (see the FLW01 note above):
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

-- Capture registry and write receipts for read-your-writes.
--
-- A read-your-writes lookup asks flow_log where a command's events are. If they are not there,
-- either the command produced no events (nothing to wait for) or capture missed them (the trigger
-- on that events table is disabled or was dropped, or the table was never captured) and waiting
-- for "nothing" would answer from stale data. flow_log alone cannot tell the two apart; the
-- events table can. So flow remembers every table it captured, and the lookups compare the
-- aggregate's rows there with its copy in flow_log.
--
-- flow_install_capture registers the table in the same transaction that installs its trigger.
-- A manually attached trigger calling this schema's capture function also counts while it exists.
CREATE TABLE IF NOT EXISTS flow_capture_tables
(
    -- Schema-qualified SQL name, quoted when the catalog identifiers require it.
    events_table  text        PRIMARY KEY,
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- A partitioned parent already reads all its children. Cloned triggers
-- can be non-internal, causing redundant probes and permission failures
-- for roles granted SELECT only on the parent. Keep explicit registrations
-- and independent capture triggers, including disabled ones.
CREATE OR REPLACE FUNCTION flow_captured_tables() RETURNS SETOF regclass
    LANGUAGE sql
    STABLE
    SET search_path FROM CURRENT
AS
$$
SELECT DISTINCT rel
  FROM (SELECT to_regclass(r.events_table) AS rel
          FROM flow_capture_tables r
        UNION ALL
        SELECT t.tgrelid::regclass
          FROM pg_catalog.pg_trigger t
         WHERE t.tgfoid = 'flow_log_capture()'::regprocedure
           AND NOT t.tgisinternal AND t.tgparentid = 0) AS all_tables
 WHERE rel IS NOT NULL
$$;

-- Raises FLW04 unless flow_log holds every event the captured events tables have for the
-- aggregate: none of them may hold a sequence above p_log_sequence (flow_log's newest for it,
-- NULL for none). Also raises when no events table is captured at all. One index probe per
-- table (the postgres-es primary key). Returns true.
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

-- A surviving event does not prove that the entire write was captured.
-- A retry has a fresh write ID, so check the original events by command ID.
CREATE OR REPLACE FUNCTION flow_check_write_receipt(p_aggregate_type text, p_aggregate_id text,
                                                    p_write_id text, p_key text DEFAULT 'flow.write_id')
    RETURNS boolean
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
        EXECUTE format('SELECT EXISTS (
            SELECT FROM %s e
             WHERE e.aggregate_type = $1 AND e.aggregate_id = $2 AND e.metadata ->> $4 = $3
               AND NOT EXISTS (
                   SELECT FROM flow_log l
                    WHERE (l.aggregate_type, l.aggregate_id, l.sequence) = ($1, $2, e.sequence)
                      AND l.metadata ->> ''flow.write_id'' = e.metadata ->> ''flow.write_id''
                      AND NOT l.erased))', v_rel)
           INTO v_found USING p_aggregate_type, p_aggregate_id, p_write_id, p_key;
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

-- Installs (or re-installs) the capture trigger on an events table.
-- Arguments are identifiers (unquoted names), quoted here with %I.
--
-- The events table is locked SHARE ROW EXCLUSIVE first (what CREATE TRIGGER takes anyway):
-- inserts wait until commit, so nothing falls between the emptiness check, the backfill and
-- the trigger. With p_backfill, events already in the table are copied into flow_log.
--
-- Besides the row trigger it installs an AFTER TRUNCATE statement trigger (flow_log_truncate) that
-- empties flow_log. If several events tables feed one flow_log, truncating any of them empties
-- the copy of all of them.
--
-- Installing for the first time on a non-empty table WITHOUT backfill is refused (SQLSTATE
-- 22023): the ordering guard would park on the first new event of every existing aggregate
-- (its predecessor is missing from flow_log). Re-installing over an existing capture trigger
-- (to change options) is always allowed.
CREATE OR REPLACE FUNCTION flow_install_capture(p_schema text, p_table text, p_options text[] DEFAULT '{}',
                                                p_backfill boolean DEFAULT false) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_args      text := coalesce((SELECT string_agg(quote_literal(o), ', ') FROM unnest(p_options) AS o), '');
    v_copied    bigint := 0;
    v_rel       regclass := format('%I.%I', p_schema, p_table)::regclass;
    v_installed boolean;
    v_nonempty  boolean;
BEGIN
    EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE', v_rel);
    SELECT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = v_rel AND t.tgname = 'flow_log_capture' AND NOT t.tgisinternal)
      INTO v_installed;
    IF NOT v_installed AND NOT p_backfill THEN
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s)', v_rel) INTO v_nonempty;
        IF v_nonempty THEN
            RAISE EXCEPTION USING
                ERRCODE = 'invalid_parameter_value',
                MESSAGE = format('flow_install_capture: %s is not empty; install with backfill, or the first new event of every existing aggregate would park its subscriptions', v_rel);
        END IF;
    END IF;
    EXECUTE format('DROP TRIGGER IF EXISTS flow_log_capture ON %s', v_rel);
    EXECUTE format('CREATE TRIGGER flow_log_capture AFTER INSERT ON %s FOR EACH ROW EXECUTE FUNCTION flow_log_capture(%s)',
                   v_rel, v_args);
    EXECUTE format('DROP TRIGGER IF EXISTS flow_log_truncate ON %s', v_rel);
    EXECUTE format('CREATE TRIGGER flow_log_truncate AFTER TRUNCATE ON %s FOR EACH STATEMENT EXECUTE FUNCTION flow_log_truncate()',
                   v_rel);
    IF p_backfill THEN
        EXECUTE format(
            'INSERT INTO flow_log (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
             SELECT aggregate_type, aggregate_id, sequence, event_type, event_version,
                    flow_json_to_jsonb(payload), flow_json_to_jsonb(metadata)
               FROM %s
              ORDER BY aggregate_type, aggregate_id, sequence
             ON CONFLICT (aggregate_type, aggregate_id, sequence) DO NOTHING', v_rel);
        GET DIAGNOSTICS v_copied = ROW_COUNT;
    END IF;
    INSERT INTO flow_capture_tables (events_table)
    VALUES (format('%I.%I', p_schema, p_table))
    ON CONFLICT (events_table) DO NOTHING;
    RETURN v_copied;
END
$$;

-- Recovery after a logical restore.
--
-- flow_log orders events by (tx, position), tx being the writer's transaction id (xid8). The
-- same transaction ids are stored in flow_checkpoints.tx and inside the boundary snapshots
-- flow_sagas.claim_snapshot and flow_waits.after_snapshot. A PHYSICAL copy of the cluster
-- (pg_basebackup, PITR, a promoted streaming replica) keeps the transaction counter, so all of
-- them stay valid. A LOGICAL copy (pg_dump / pg_restore into another cluster, logical
-- replication) brings the old cluster's ids into a cluster whose own counter is usually far
-- lower: a new event then sorts before every restored checkpoint (subscriptions read nothing,
-- silently), restored rows stay above the xmin horizon (never readable), and boundary snapshots
-- treat new events as old.
--
-- This script adds:
--   * flow_log_from_future(): detects such data; flow_restore_pending(): the cheap gate that keeps
--     subscriptions and due claims from running until the rebase has finished;
--   * a statement trigger on flow_log that refuses new rows (SQLSTATE FLW03) while it is there,
--     so nothing is written in the wrong order;
--   * flow_rebase_prepare() / flow_rebase_step() / flow_rebase_finish(): rewrite the restored ids
--     into this cluster's, keeping the order of the log, every checkpoint and every boundary
--     (postgres_es_flow::rebase_after_logical_restore runs them). See the crate README,
--     "Backups and restores".

-- True when flow_log, a checkpoint or a boundary snapshot holds a transaction id this cluster
-- has not handed out yet. On the cluster that wrote it, a committed row's tx is always below the
-- current snapshot's xmax (the latest completed id + 1); only the calling transaction's own,
-- uncommitted rows can be at or above it, and they are excluded by being at or below its own id
-- (a range bound, so the probe never walks a large transaction's own rows). Only data copied
-- from another cluster is above both. A snapshot's xmax can equal the current one (no
-- transaction completed since), so snapshots count only when strictly above.
CREATE OR REPLACE FUNCTION flow_log_from_future() RETURNS boolean
    LANGUAGE sql
    STABLE
    SET search_path FROM CURRENT
AS
$$
SELECT EXISTS (SELECT 1 FROM flow_log
                WHERE tx >= pg_snapshot_xmax(pg_current_snapshot())
                  AND tx > coalesce(pg_current_xact_id_if_assigned(), '0'::xid8))
    OR EXISTS (SELECT 1 FROM flow_checkpoints WHERE tx >= pg_snapshot_xmax(pg_current_snapshot()))
    OR EXISTS (SELECT 1 FROM flow_sagas
                WHERE pg_snapshot_xmax(claim_snapshot) > pg_snapshot_xmax(pg_current_snapshot()))
    OR EXISTS (SELECT 1 FROM flow_waits
                WHERE pg_snapshot_xmax(after_snapshot) > pg_snapshot_xmax(pg_current_snapshot()))
$$;

-- The gate the store checks before it reads a subscription's log or claims due work: true while
-- flow_log or a checkpoint holds an id from another cluster, and while a rebase is under way (its
-- work list exists, from flow_rebase_prepare until flow_rebase_finish), so nothing runs on a
-- half-rewritten log. Cheap enough for every claim: an index probe on flow_log, a scan of
-- flow_checkpoints (one row per subscription) and a catalog lookup. The boundary snapshots, which
-- would need a scan of flow_sagas, are left to flow_log_from_future: they are restored together
-- with flow_log, whose rows trip the gate.
CREATE OR REPLACE FUNCTION flow_restore_pending() RETURNS boolean
    LANGUAGE sql
    STABLE
    SET search_path FROM CURRENT
AS
$$
SELECT to_regclass('flow_rebase_rows') IS NOT NULL
    OR EXISTS (SELECT 1 FROM flow_log
                WHERE tx >= pg_snapshot_xmax(pg_current_snapshot())
                  AND tx > coalesce(pg_current_xact_id_if_assigned(), '0'::xid8))
    OR EXISTS (SELECT 1 FROM flow_checkpoints WHERE tx >= pg_snapshot_xmax(pg_current_snapshot()))
$$;

-- Block capture and backfill until the rebase finishes, just like subscription reads and due
-- claims. Once the last group is rewritten, the work list still holds the rebase open until the
-- checkpoints and wait boundaries have been translated. A write in that gap could otherwise
-- look older than a translated wait and never wake it.
CREATE OR REPLACE FUNCTION flow_log_refuse_restored() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
BEGIN
    IF flow_restore_pending() THEN
        RAISE EXCEPTION USING
            ERRCODE = 'FLW03',
            MESSAGE = 'flow_log is blocked while a logical restore needs rebasing or a rebase is in progress',
            HINT = 'Stop the workers and run postgres_es_flow::rebase_after_logical_restore (or flow_rebase_prepare/step/finish) before writing events.';
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS flow_log_refuse_restored ON flow_log;
CREATE TRIGGER flow_log_refuse_restored
    BEFORE INSERT ON flow_log
    FOR EACH STATEMENT EXECUTE FUNCTION flow_log_refuse_restored();

-- ---- rebase ------------------------------------------------------------------------------
--
-- The rebase gives the restored rows new transaction ids of THIS cluster, in their old
-- (tx, position) order, and rewrites checkpoints and boundary snapshots to match. Rows that no
-- stored snapshot tells apart share one new transaction; rows a snapshot does tell apart (its
-- xmax falls between them, or one of them is in its in-progress list) get separate ones, in
-- order. Each group is rewritten in its own transaction (flow_rebase_step), because a new
-- transaction id can only come from a new transaction. Positions are renumbered from the
-- sequence, in order, so every new position is above every restored one.
--
-- The work list lives in the table flow_rebase_rows until flow_rebase_finish drops it: every
-- function is idempotent, an interrupted rebase continues where it stopped, and concurrent runs
-- serialize on the advisory lock below. Run it with the workers stopped.
--
-- psql, in autocommit mode:
--   DO $$ BEGIN PERFORM flow_rebase_prepare(); WHILE flow_rebase_step() LOOP COMMIT; END LOOP;
--         PERFORM flow_rebase_finish(); END $$;

-- Every rebase function takes the transaction advisory lock 7380396448164246373 (the bytes of
-- "flowrbse"), so concurrent runs take turns.

-- Builds the work list. Returns the number of rows still to rewrite; 0 with no work list when
-- there is nothing from another cluster.
CREATE OR REPLACE FUNCTION flow_rebase_prepare() RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
BEGIN
    PERFORM pg_advisory_xact_lock(7380396448164246373);
    IF to_regclass('flow_rebase_rows') IS NOT NULL THEN
        RETURN (SELECT count(*) FROM flow_rebase_rows WHERE new_position IS NULL);
    END IF;
    IF NOT flow_log_from_future() THEN
        RETURN 0;
    END IF;
    -- Drain writes already in flight before taking the work list. Once this transaction
    -- commits, the work list keeps the capture guard closed until flow_rebase_finish.
    LOCK TABLE flow_log IN SHARE ROW EXCLUSIVE MODE;
    CREATE TABLE flow_rebase_rows
    (
        old_position bigint PRIMARY KEY,
        old_tx       xid8   NOT NULL,
        grp          bigint NOT NULL,
        new_tx       xid8,
        new_position bigint
    );
    -- Group starts: for every stored snapshot, the first logged tx at or after its xmax, each
    -- logged tx in its in-progress list, and the logged tx right after each of those. A run of
    -- txs without a start between them is seen the same way by every snapshot.
    WITH snaps AS (SELECT DISTINCT ON (s::text) s
                     FROM (SELECT claim_snapshot AS s FROM flow_sagas
                           UNION ALL
                           SELECT after_snapshot FROM flow_waits) AS all_snaps
                    WHERE s IS NOT NULL),
         txs AS (SELECT DISTINCT tx FROM flow_log),
         xips AS (SELECT DISTINCT x FROM snaps, pg_snapshot_xip(snaps.s) AS x),
         starts AS (SELECT (SELECT t.tx FROM txs t WHERE t.tx >= pg_snapshot_xmax(snaps.s)
                             ORDER BY t.tx LIMIT 1) AS tx
                      FROM snaps
                    UNION
                    SELECT x FROM xips
                    UNION
                    SELECT (SELECT t.tx FROM txs t WHERE t.tx > xips.x ORDER BY t.tx LIMIT 1)
                      FROM xips),
         grouped AS (SELECT t.tx,
                            sum(CASE WHEN st.tx IS NULL THEN 0 ELSE 1 END)
                                OVER (ORDER BY t.tx) AS grp
                       FROM txs t
                       LEFT JOIN starts st ON st.tx = t.tx)
    INSERT INTO flow_rebase_rows (old_position, old_tx, grp)
    SELECT l.position, l.tx, g.grp
      FROM flow_log l
      JOIN grouped g ON g.tx = l.tx;
    CREATE INDEX flow_rebase_rows_grp ON flow_rebase_rows (grp) WHERE new_position IS NULL;
    CREATE INDEX flow_rebase_rows_old ON flow_rebase_rows (old_tx, old_position);
    RETURN (SELECT count(*) FROM flow_rebase_rows);
END
$$;

-- Rewrites the next group in the calling transaction and returns true, or returns false when
-- there is nothing left. Call it in its own transaction each time (commit between calls).
CREATE OR REPLACE FUNCTION flow_rebase_step() RETURNS boolean
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_grp  bigint;
    v_rows bigint;
    v_seq  text := pg_get_serial_sequence('flow_log', 'position');
    v_base bigint;
    v_tx   xid8;
BEGIN
    PERFORM pg_advisory_xact_lock(7380396448164246373);
    IF to_regclass('flow_rebase_rows') IS NULL THEN
        RETURN false;
    END IF;
    SELECT grp INTO v_grp FROM flow_rebase_rows WHERE new_position IS NULL ORDER BY grp LIMIT 1;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    SELECT count(*) INTO v_rows FROM flow_rebase_rows WHERE grp = v_grp;
    v_base := nextval(v_seq);
    IF v_rows > 1 THEN
        PERFORM setval(v_seq, v_base + v_rows - 1);
    END IF;
    v_tx := pg_current_xact_id();
    UPDATE flow_rebase_rows r
       SET new_tx = v_tx, new_position = v_base + o.rn - 1
      FROM (SELECT old_position, row_number() OVER (ORDER BY old_tx, old_position) AS rn
              FROM flow_rebase_rows WHERE grp = v_grp) AS o
     WHERE r.old_position = o.old_position;
    UPDATE flow_log l
       SET tx = r.new_tx, position = r.new_position
      FROM flow_rebase_rows r
     WHERE r.grp = v_grp AND l.position = r.old_position;
    RETURN true;
END
$$;

-- A boundary snapshot of the old cluster, translated: an event is visible in the result exactly
-- when its restored row was visible in p_snap, and every event written after the rebase is not
-- (p_end, the xmax when the rebase finishes, is the fallback xmax).
CREATE OR REPLACE FUNCTION flow_rebase_snapshot(p_snap pg_snapshot, p_end xid8) RETURNS pg_snapshot
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_xmax xid8;
    v_xip  xid8[];
BEGIN
    SELECT r.new_tx INTO v_xmax
      FROM flow_rebase_rows r
     WHERE r.old_tx >= pg_snapshot_xmax(p_snap)
     ORDER BY r.old_tx, r.old_position
     LIMIT 1;
    v_xmax := coalesce(v_xmax, p_end);
    SELECT array_agg(DISTINCT r.new_tx ORDER BY r.new_tx) INTO v_xip
      FROM flow_rebase_rows r
     WHERE r.old_tx IN (SELECT pg_snapshot_xip(p_snap));
    RETURN format('%s:%s:%s',
                  coalesce(v_xip[1], v_xmax), v_xmax,
                  coalesce(array_to_string(v_xip, ','), ''))::pg_snapshot;
END
$$;

-- flow_log_capture permits repeated command keys in the transaction that
-- inserted them (one command can emit many events). A logical restore can
-- leave a foreign flow_commands.tx equal to a live or future local writer.
-- Retire only those top-level xids. Zero cannot identify a writer. Keep the
-- key and recorded_at so deduplication and the retention window survive.
CREATE OR REPLACE FUNCTION flow_rebase_commands() RETURNS void
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    local_snapshot pg_snapshot := pg_current_snapshot();
BEGIN
    UPDATE flow_commands SET tx = '0'::xid8
     WHERE NOT pg_visible_in_snapshot(tx, local_snapshot);
END
$$;

-- Rewrites the checkpoints and boundary snapshots once every group is done, and drops the work
-- list. A checkpoint moves to the new id of the last restored row at or before it (START if
-- there is none). Returns the number of checkpoints rewritten; 0 when there is no work list.
CREATE OR REPLACE FUNCTION flow_rebase_finish() RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_end  xid8 := pg_snapshot_xmax(pg_current_snapshot());
    v_rows bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(7380396448164246373);
    -- Also cover a ledger restored without a log, or a previously rebased log.
    -- This runs in the transaction that opens the restore gate. A failed finish
    -- rolls it back along with the checkpoint and boundary changes.
    PERFORM flow_rebase_commands();
    DELETE FROM flow_read_generations;
    INSERT INTO flow_read_generations (ordinal) VALUES (1);
    IF to_regclass('flow_rebase_rows') IS NULL THEN
        RETURN 0;
    END IF;
    IF EXISTS (SELECT 1 FROM flow_rebase_rows WHERE new_position IS NULL) THEN
        RAISE EXCEPTION USING
            ERRCODE = 'object_not_in_prerequisite_state',
            MESSAGE = 'flow_rebase_finish: rows are left to rewrite; call flow_rebase_step() until it returns false';
    END IF;
    UPDATE flow_checkpoints c
       SET tx = coalesce(m.new_tx, '0'::xid8),
           position = coalesce(m.new_position, 0),
           updated_at = clock_timestamp()
      FROM flow_checkpoints c2
      LEFT JOIN LATERAL (SELECT r.new_tx, r.new_position
                           FROM flow_rebase_rows r
                          WHERE (r.old_tx, r.old_position) <= (c2.tx, c2.position)
                          ORDER BY r.old_tx DESC, r.old_position DESC
                          LIMIT 1) AS m ON true
     WHERE c.name = c2.name;
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    UPDATE flow_sagas
       SET claim_snapshot = flow_rebase_snapshot(claim_snapshot, v_end)
     WHERE claim_snapshot IS NOT NULL;
    UPDATE flow_waits
       SET after_snapshot = flow_rebase_snapshot(after_snapshot, v_end)
     WHERE after_snapshot IS NOT NULL;
    DROP TABLE flow_rebase_rows;
    RETURN v_rows;
END
$$;

-- Ownership ledger for PgViewHandler rows.
--
-- A view table in postgres-es's layout (view_id, version, payload) cannot tell who wrote a row:
-- a GenericQuery still registered on the same table, an old projection the table was copied
-- from, or a second subscription all look the same, and a handler that loads such a row applies
-- the event on top of it (a second time, silently). PgViewHandler records here, in the
-- subscription transaction that writes the row, which subscription wrote it and at which version.
-- Before it writes a row it checks the record: a row that exists without a record, with another
-- subscription's record, or with a version the record does not match, or a record whose row is
-- gone, was touched by someone else. The handler then fails, the event is retried and the
-- subscription eventually parks; the row is left as it is. The check sees writers that insert or
-- delete rows or move their version (every postgres-es writer does); an edit of the payload alone
-- that keeps the version is not detected.
--
-- Adopt a verified projection only if its rows match the subscription's checkpoint.
-- With the workers stopped:
--   SELECT flow_adopt_view_rows('order_view', 'order_view');  -- table as given to the handler, subscription
--
-- To delete a view row yourself (an erasure), delete its record in the same transaction:
--   DELETE FROM order_view WHERE view_id = 'o-1';
--   DELETE FROM flow_view_rows WHERE view_table = 'order_view' AND view_id = 'o-1';
-- To rebuild a view, empty the table, delete its records and reset its subscription's checkpoint.
CREATE TABLE IF NOT EXISTS flow_view_rows
(
    -- The table name as given to PgViewHandler::new (case-folded, schema kept if given).
    view_table   text   NOT NULL,
    view_id      text   NOT NULL,
    -- The subscription (ProjectedView::SUBSCRIPTION) that wrote the row.
    subscription text   NOT NULL,
    -- The row's version after that write.
    version      bigint NOT NULL,
    projection_generation bigint,
    partition_id integer,
    CONSTRAINT flow_partition_owner CHECK (
        (projection_generation IS NULL AND partition_id IS NULL) OR
        (projection_generation IS NOT NULL AND partition_id IS NOT NULL
         AND projection_generation > 0 AND partition_id BETWEEN 0 AND 1023)
    ),
    PRIMARY KEY (view_table, view_id)
);

-- Records every row of p_view_table that has no record yet as written by p_subscription at its
-- current version, and returns how many it recorded. The caller verifies that the rows match the
-- subscription's checkpoint before adopting them. p_view_table is
-- the name as given to PgViewHandler::new (case-folded, schema kept if given).
CREATE OR REPLACE FUNCTION flow_adopt_view_rows(p_view_table text, p_subscription text) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_rows bigint;
BEGIN
    EXECUTE format('INSERT INTO flow_view_rows (view_table, view_id, subscription, version)
                    SELECT %L, view_id, %L, version FROM %s
                    ON CONFLICT (view_table, view_id) DO NOTHING',
                   p_view_table, p_subscription, p_view_table::regclass);
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RETURN v_rows;
END
$$;

-- Decode exactly the NUL-terminated arguments that CREATE TRIGGER stores.
CREATE FUNCTION flow_capture_status(p_rel regclass)
RETURNS TABLE(enabled "char", options text[], truncate_trigger boolean, registered boolean)
LANGUAGE plpgsql STABLE SET search_path FROM CURRENT AS $$
DECLARE
    v_registered boolean := false;
BEGIN
    IF to_regclass('flow_capture_tables') IS NOT NULL THEN
        SELECT EXISTS (SELECT 1 FROM flow_capture_tables r
                       JOIN pg_class c ON c.oid = p_rel
                       JOIN pg_namespace n ON n.oid = c.relnamespace
                      WHERE r.events_table = format('%I.%I', n.nspname, c.relname))
          INTO v_registered;
    END IF;
    RETURN QUERY
    SELECT t.tgenabled,
           CASE WHEN t.oid IS NULL THEN NULL ELSE ARRAY(
             SELECT convert_from(substring(t.tgargs FROM starts.pos + 1 FOR ends.pos - starts.pos),
                                 current_setting('server_encoding'))
               FROM (SELECT pos, lag(pos, 1, -1) OVER (ORDER BY pos) + 1 AS pos_start
                       FROM generate_series(0, length(t.tgargs) - 1) pos
                      WHERE get_byte(t.tgargs, pos) = 0) ends
               CROSS JOIN LATERAL (SELECT ends.pos_start AS pos) starts
              ORDER BY ends.pos
           ) END,
           EXISTS (SELECT 1 FROM pg_trigger x
                    WHERE x.tgrelid = p_rel AND x.tgname = 'flow_log_truncate'
                      AND NOT x.tgisinternal AND x.tgtype = 32
                      AND x.tgfoid = to_regprocedure('flow_log_truncate()')
                      AND x.tgenabled IN ('O', 'A')),
           v_registered
      FROM (SELECT 1) seed
      LEFT JOIN pg_trigger t ON t.tgrelid = p_rel AND t.tgname = 'flow_log_capture'
       AND NOT t.tgisinternal AND t.tgtype = 5
       AND t.tgfoid = to_regprocedure('flow_log_capture()');
END
$$;

-- Erases every row ONE AGGREGATE has in any flow table, in the caller's transaction, and
-- returns how many rows each table lost. This covers the log, waits targeting the aggregate,
-- command IDs, owned deadlines and their history. The caller erases source events and any
-- affected workflow instances separately in the same transaction. To reuse an aggregate ID,
-- this is the remedy for the capture trigger's refusal (SQLSTATE FLW02,
-- `flow_capture_conflict:`; cqrs_es_flow::is_capture_conflict recognises it through postgres-es).
--
-- Plain SQL: `SELECT * FROM flow_erase_aggregate('Customer', 'c-42')`. From Rust:
-- postgres_es_flow::erase_aggregate, or flow_forget_aggregate for just the flow_log count.
CREATE OR REPLACE FUNCTION flow_erase_aggregate(p_aggregate_type text, p_aggregate_id text)
    RETURNS TABLE (log_rows bigint, wait_rows bigint, command_rows bigint, deadline_rows bigint,
                   deadline_history_rows bigint)
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_deadline_ids uuid[];
BEGIN
    log_rows := 0;
    wait_rows := 0;
    command_rows := 0;
    deadline_rows := 0;
    deadline_history_rows := 0;
    -- The payload copy: the reason erasure exists. Also removes the strict_order guard's view
    -- of the aggregate, so the re-created aggregate starts at sequence 0 without parking.
    DELETE FROM flow_log
     WHERE aggregate_type = p_aggregate_type
       AND aggregate_id = p_aggregate_id;
    GET DIAGNOSTICS log_rows = ROW_COUNT;

    -- Armed waits and hints whose TARGET is this aggregate. The instances behind them are not
    -- touched: a wait loses its row and so can never be woken by the erased aggregate's events
    -- (they are gone), while its own expiry (flow_sagas.run_at) still fires and wakes it with
    -- WaitExpired. A wait without an expiry never wakes: handle such instances in your erasure
    -- workflow (erase or terminate them).
    DELETE FROM flow_waits
     WHERE aggregate_type = p_aggregate_type
       AND aggregate_id = p_aggregate_id;
    GET DIAGNOSTICS wait_rows = ROW_COUNT;

    -- The command ledger: ids only (command_id, tx, recorded_at), but the aggregate id itself
    -- may be personal data. Removing them also lets the re-created aggregate's ledger accept a
    -- command id again (the documented tradeoff: a redelivered old command is not deduped).
    DELETE FROM flow_commands
     WHERE aggregate_type = p_aggregate_type
       AND aggregate_id = p_aggregate_id;
    GET DIAGNOSTICS command_rows = ROW_COUNT;

    -- Deadlines the aggregate owns (DeadlineOwner::for_aggregate): each row carries a payload
    -- (the Elapsed data the owner receives), and their delivery would send commands to the
    -- erased aggregate. Their history rows (subject_id = deadline id) carry delivery detail.
    SELECT array_agg(id) INTO v_deadline_ids
      FROM flow_deadlines
     WHERE owner_type = p_aggregate_type
       AND owner_id = p_aggregate_id;
    IF v_deadline_ids IS NOT NULL THEN
        DELETE FROM flow_history
         WHERE subject_id = ANY (v_deadline_ids);
        GET DIAGNOSTICS deadline_history_rows = ROW_COUNT;
        DELETE FROM flow_deadlines
         WHERE id = ANY (v_deadline_ids);
        GET DIAGNOSTICS deadline_rows = ROW_COUNT;
    END IF;
    RETURN NEXT;
END
$$;

-- Erases ONE workflow instance's rows: the flow_sagas row (state, initial state, wake - which
-- holds the whole waking event - correlation id, last error), its flow_waits row and its
-- flow_history rows. Returns how many rows each table lost (saga_rows = 0 for an unknown id).
--
-- This is the instance-side half of an erasure: after deleting an aggregate's events and its
-- flow rows (flow_erase_aggregate), erase the workflow instances that carried the subject's
-- data - this library cannot know which those are. Erasing a live (ready/running/waiting)
-- instance drops it mid-flight: its claimed step loses its row (ClaimLost) and its pending
-- commands may still land on the aggregates they were sent to. Prefer finishing, cancelling or
-- restarting such an instance first, then erase it.
CREATE OR REPLACE FUNCTION flow_erase_instance(p_instance_id uuid)
    RETURNS TABLE (saga_rows bigint, wait_rows bigint, history_rows bigint)
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
BEGIN
    saga_rows := 0;
    wait_rows := 0;
    history_rows := 0;
    DELETE FROM flow_waits
     WHERE instance_id = p_instance_id;
    GET DIAGNOSTICS wait_rows = ROW_COUNT;
    DELETE FROM flow_history
     WHERE subject_id = p_instance_id;
    GET DIAGNOSTICS history_rows = ROW_COUNT;
    DELETE FROM flow_sagas
     WHERE id = p_instance_id;
    GET DIAGNOSTICS saga_rows = ROW_COUNT;
    RETURN NEXT;
END
$$;

-- Erases the flow rows of one aggregate and returns how many flow_log rows it deleted (`0` for
-- an aggregate the log does not know). The erasure scope is the same as flow_erase_aggregate.
CREATE OR REPLACE FUNCTION flow_forget_aggregate(p_aggregate_type text, p_aggregate_id text) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_log bigint;
BEGIN
    SELECT e.log_rows INTO v_log
      FROM flow_erase_aggregate(p_aggregate_type, p_aggregate_id) e;
    RETURN v_log;
END
$$;

-- Remove a subject-linked metadata key while retaining matching log rows.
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

-- In-place payload/metadata erasure for retained event streams (tombstones) that keep
-- their per-aggregate sequence rows so later events never trigger an ordering gap.
CREATE OR REPLACE FUNCTION flow_tombstone_aggregate(
    p_aggregate_type text,
    p_aggregate_id text,
    p_through_sequence bigint DEFAULT NULL
) RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_rows bigint;
BEGIN
    UPDATE flow_log
       SET payload = '{}'::jsonb,
           metadata = '{}'::jsonb,
           erased = true
     WHERE aggregate_type = p_aggregate_type
       AND aggregate_id = p_aggregate_id
       AND (p_through_sequence IS NULL OR sequence <= p_through_sequence)
       AND NOT erased;
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RETURN v_rows;
END
$$;

-- One batch of the command-ledger prune: deletes at most p_batch flow_commands rows recorded
-- before p_older_than and returns how many it deleted. Call until it returns fewer than
-- p_batch (then the table has nothing older left), in the caller's transaction - with a pool,
-- every call commits on its own. Rows are never updated, so the ctid select is stable; a
-- concurrent insert of a row under the cutoff is picked up by a later batch. A pruned id can
-- be accepted again: the ledger forgets it (the documented retention tradeoff - keep the age
-- far above any retry window; the worker's retries are bounded, backoff capped).
CREATE OR REPLACE FUNCTION flow_prune_commands_step(p_older_than timestamptz, p_batch bigint)
    RETURNS bigint
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_rows bigint := 0;
BEGIN
    DELETE FROM flow_commands
     WHERE ctid IN (SELECT c.ctid
                      FROM flow_commands c
                     WHERE c.recorded_at < p_older_than
                     LIMIT p_batch);
    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RETURN v_rows;
END
$$;

-- Prune finished instances oldest first in bounded batches. Lock each candidate through
-- the deletes so a concurrent operator retry either makes the row ineligible or finds it
-- gone. Return counts for the removed instances, waits and history.
CREATE OR REPLACE FUNCTION flow_prune_finished_instances_step(p_older_than timestamptz,
                                                              p_batch bigint)
    RETURNS TABLE (instance_rows bigint, wait_rows bigint, history_rows bigint)
    LANGUAGE plpgsql
    SET search_path FROM CURRENT
AS
$$
DECLARE
    v_ids uuid[];
BEGIN
    instance_rows := 0;
    wait_rows := 0;
    history_rows := 0;
    SELECT array_agg(s.id) INTO v_ids
      FROM (SELECT id
              FROM flow_sagas
             WHERE status IN ('completed', 'failed', 'cancelled')
               AND updated_at <= p_older_than
             ORDER BY updated_at
             LIMIT p_batch
             FOR NO KEY UPDATE) s;
    IF v_ids IS NOT NULL THEN
        DELETE FROM flow_waits
         WHERE instance_id = ANY (v_ids);
        GET DIAGNOSTICS wait_rows = ROW_COUNT;
        DELETE FROM flow_history
         WHERE subject_id = ANY (v_ids);
        GET DIAGNOSTICS history_rows = ROW_COUNT;
        DELETE FROM flow_sagas
         WHERE id = ANY (v_ids);
        GET DIAGNOSTICS instance_rows = ROW_COUNT;
    END IF;
    RETURN NEXT;
END
$$;

-- The finished-instance scan of flow_prune_finished_instances_step, and the owner scan of
-- flow_erase_aggregate's deadline branch.
CREATE INDEX IF NOT EXISTS flow_sagas_finished ON flow_sagas (updated_at)
    WHERE status IN ('completed', 'failed', 'cancelled');
CREATE INDEX IF NOT EXISTS flow_deadlines_owner ON flow_deadlines (owner_type, owner_id);
