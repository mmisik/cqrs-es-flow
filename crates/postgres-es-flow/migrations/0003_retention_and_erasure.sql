-- cqrs-es-flow migration 3: erasure across every flow table, and the retention prune.
--
-- Appended, not folded into 0001, so databases that applied 0001 upgrade in place (the ledger
-- keeps each script's checksum; editing 0001 would refuse every such database until it is
-- wiped). flow_forget_aggregate here REPLACES the 0001 definition of the same name: if you ever
-- change it in 0001 before 0.1, change it here too (or fold this file away).
--
-- 1. Erasure. flow_log is a second, permanent copy of every event's payload and metadata, and
--    the workflow tables hold instance state, armed waits, deadline payloads and history
--    detail - personal data can sit in all of them. 0001's flow_forget_aggregate erased only
--    the flow_log copy; an erasure (GDPR "right to be forgotten" and the like) has to reach
--    every flow table that can hold rows of the aggregate. This migration adds
--    flow_erase_aggregate, which deletes the aggregate's rows in ALL of them in the caller's
--    transaction, and redefines flow_forget_aggregate on top of it (same name, same signature,
--    same return: the number of flow_log rows removed). The per-table coverage:
--
--      flow_log        the payload/metadata copy        (aggregate_type, aggregate_id)
--      flow_waits      armed waits and hints that wait ON the aggregate
--                                                       (aggregate_type, aggregate_id)
--      flow_commands   the command ledger's ids for it  (aggregate_type, aggregate_id)
--      flow_deadlines  deadlines the aggregate owns     (owner_type, owner_id)
--      flow_history    the history rows of those deadlines (subject_id = deadline id)
--
--    It deliberately does NOT touch: the postgres-es events table (the caller deletes those rows
--    in the same transaction), the workflow instances that may carry the aggregate's data
--    (flow_sagas.state/wake, their flow_history - the caller decides which instances carried it
--    and erases them with flow_erase_instance, also new here), flow_view_rows (see the crate
--    README, "Views"), flow_checkpoints (positions, no aggregate data) and anything outside the
--    flow schema (the caller's projections, backups).
--
-- 2. flow_erase_instance(uuid): erases ONE workflow instance's rows - the flow_sagas row (its
--    state, initial state, wake, correlation id, last error), its flow_waits row and its
--    flow_history rows. For erasing the instances that carried a subject's data ("anonymise the
--    workflow instances" of an erasure workflow). Keep the instance itself only if your
--    audit trail needs the shell: this removes the whole row.
--
-- 3. Retention. flow_commands grows forever (one row per delivered command id) and finished
--    instances (completed/failed/cancelled) and their history keep their rows forever. Two
--    bounded, batched prune steps, meant to be called from a scheduled job
--    (postgres_es_flow::prune in Rust drives them):
--
--      flow_prune_commands_step(older_than, batch)
--      flow_prune_finished_instances_step(older_than, batch)
--
--    Each call is ONE batch: a bounded statement (ctid LIMIT) in the caller's transaction, so a
--    job on a big table stays short and a pool call commits every batch on its own. Call until a
--    batch returns fewer rows than the batch size, then stop. Indexes added for them:
--
--      flow_sagas_finished  on (updated_at) WHERE status IN ('completed','failed','cancelled')
--                           - the finished-instance scan
--      flow_deadlines_owner on (owner_type, owner_id) - the erasure of an aggregate's deadlines
--
--    Tradeoff of both (documented in the README, "Retention and erasure"): a pruned command id
--    can be accepted again (the ledger forgets it), and a pruned instance's rows are gone for
--    good.

-- Erases every row ONE AGGREGATE has in any flow table, in the caller's transaction, and
-- returns how many rows each table lost. See the file header for the coverage and what it
-- deliberately does not touch. Atomic with the caller's own deletes (delete the aggregate's
-- events in the same transaction). To re-create an aggregate id after its events were deleted,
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
-- an aggregate the log does not know). Same name and signature as 0001; since migration 3 it
-- erases the aggregate's rows in EVERY flow table (see flow_erase_aggregate, whose log_rows
-- this returns), not only the copy in flow_log.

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

-- One batch of the finished-instance prune: picks at most p_batch finished instances
-- (completed/failed/cancelled) whose updated_at is at or before p_older_than and deletes each
-- one's flow_waits row, flow_history rows and the flow_sagas row. Returns how many rows each
-- table lost. Finished instances are never claimed (the due queue claims ready/waiting/running
-- only), so a prune cannot race the Worker; a wait row cannot outlive its instance anyway (the
-- wait is spent at the claim that ends the step), and the delete makes even a stale one go.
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
             LIMIT p_batch) s;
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
