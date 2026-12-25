-- Only for an isolated, complete checkout database after replication stops.
-- Force a rebase even if all imported XIDs happen to be below local xmax.
BEGIN;
SELECT setval('flow_log_position_seq', (SELECT max(position) FROM flow_log));
SELECT setval('flow_history_id_seq', (SELECT max(id) FROM flow_history));
INSERT INTO flow_checkpoints(name,tx) VALUES ('transfer.force','9223372036854775807');
SELECT flow_rebase_prepare();
DELETE FROM flow_checkpoints WHERE name='transfer.force';
UPDATE flow_commands SET tx='0';
COMMIT;
DO $$ BEGIN
    WHILE flow_rebase_step() LOOP COMMIT; END LOOP;
    PERFORM flow_rebase_finish();
END $$;

BEGIN;
-- This projection is replayable. Preserve starter and wait matcher cursors.
DELETE FROM order_summary;
DELETE FROM flow_checkpoints WHERE name='order_summary';
UPDATE flow_message_routes SET system_id=:'new_system' WHERE shard='A';
UPDATE flow_outbox SET message=jsonb_set(message,'{origin_history,0}',to_jsonb(:'new_system'::bigint));

-- Replay the original command metadata at a fresh stream sequence.
DO $$ BEGIN
    INSERT INTO events SELECT aggregate_type,aggregate_id,3,event_type,event_version,payload,metadata
        FROM events WHERE aggregate_id='gshop/1/late' AND sequence=1;
    RAISE EXCEPTION 'duplicate accepted or missing original order';
EXCEPTION WHEN SQLSTATE 'FLW01' THEN NULL;
END $$;
COMMIT;
