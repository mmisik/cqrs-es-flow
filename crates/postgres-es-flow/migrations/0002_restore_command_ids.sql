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

-- Protect databases that completed a logical restore before this upgrade.
SELECT flow_rebase_commands();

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
    -- Also cover a ledger restored without a log, or a log already rebased by v1.
    -- This runs in the transaction that opens the restore gate. A failed finish
    -- rolls it back along with the checkpoint and boundary changes.
    PERFORM flow_rebase_commands();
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
