-- In-place payload/metadata erasure for retained event streams (tombstones) that keep
-- their per-aggregate sequence rows so later events never trigger an ordering gap.

ALTER TABLE flow_log
    ADD COLUMN IF NOT EXISTS erased boolean NOT NULL DEFAULT false;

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
