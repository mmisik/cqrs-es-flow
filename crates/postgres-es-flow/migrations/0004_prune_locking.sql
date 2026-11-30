-- cqrs-es-flow migration 4: the finished-instance prune locks its batch rows.
--
-- Appended, not folded into 0003, so databases that applied 0003 upgrade in place (the ledger
-- keeps each script's checksum; editing 0003 would refuse every such database until it is
-- wiped). This function REPLACES the 0003 definition of the same name: if you ever change it
-- in 0003 before 0.1, change it here too (or fold this file away).
--
-- The 0003 batch was picked with a plain SELECT (no lock) and deleted by id. A `failed`
-- instance is not terminal from the operator's point of view: `Operation::Retry` (`operate`)
-- moves it back to `ready` - and `operate` takes `FOR UPDATE` on the instance row. If the
-- retry committed between the prune's batch SELECT and its `DELETE FROM flow_sagas`, the prune
-- deleted a live instance mid-flight, together with the retry's own history row (un-spending
-- the operation id). Here the batch SELECT takes `FOR NO KEY UPDATE` on every candidate row
-- (held to the end of the caller's transaction), so the prune and the operator serialize:
--
--   * the operator's `Retry` committed (or commits) before the prune locks the row: the prune
--     sees the reanimated row (`ready`, `updated_at` renewed) and does not select it;
--   * the retry is still in flight when the prune locks: the prune's SELECT waits, and on the
--     retry's commit EvalPlanQual re-checks the WHERE clause against the reanimated row - it
--     no longer qualifies (not finished, not aged) and is skipped;
--   * the prune locked first: the retry waits for the row lock; the prune deletes the instance
--     (it was finished the whole time) and the retry answers `NotFound` - its operation id is
--     never consumed, nothing is written.
--
-- The Worker needs none of this (finished rows are never claimed), but the weaker `FOR NO KEY
-- UPDATE` (not `FOR UPDATE`) is deliberate anyway: it still conflicts with `operate`'s
-- `FOR UPDATE` and with any concurrent prune, while leaving `FOR KEY SHARE` takers (rows
-- referenced by foreign keys) alone. `ORDER BY updated_at` makes the lock order deterministic
-- (the `flow_sagas_finished` index serves it directly), so two concurrent prune batches lock
-- in the same order instead of deadlocking; it also prunes oldest-first, so a bounded job
-- makes age-ordered progress. Rows selected are locked through the three DELETEs: the deletes
-- run by id with no status re-check because the locks already hold the status still.

-- One batch of the finished-instance prune: picks at most p_batch finished instances
-- (completed/failed/cancelled) whose updated_at is at or before p_older_than, locking each
-- row (FOR NO KEY UPDATE) so no operator action can reanimate one between the pick and the
-- delete (see the file header), and deletes each one's flow_waits row, flow_history rows and
-- the flow_sagas row. Returns how many rows each table lost. Call until it returns fewer rows
-- than p_batch (then nothing qualifies at the cutoff), in the caller's transaction - with a
-- pool, every call commits on its own.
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
