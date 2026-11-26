-- Gap-safe batch read. $1 = cursor tx (xid8 as text), $2 = cursor position,
-- $3 = batch size.
--
-- Rows with tx < pg_snapshot_xmin(current snapshot) belong to transactions that
-- have all finished, so that set can no longer grow: reading it in
-- (tx, position) order and checkpointing the last (tx, position) never skips a
-- row that commits later. Run inside READ COMMITTED: the snapshot is the
-- statement's, so the xmin bound and row visibility agree.
--
-- The LEFT JOIN LATERAL fetches each row's predecessor (same aggregate, sequence - 1)
-- for the per-aggregate ordering guard: the predecessor must exist and sort
-- strictly before the row in (tx, position) order, otherwise the subscription
-- parks instead of delivering.
SELECT b.position,
       b.tx::text   AS tx,
       b.aggregate_type,
       b.aggregate_id,
       b.sequence,
       b.event_type,
       b.event_version,
       b.payload,
       b.metadata,
       b.occurred_at,
       p.tx::text   AS prev_tx,
       p.position   AS prev_position
  FROM (SELECT l.*
          FROM flow_log l
         WHERE (l.tx, l.position) > ($1::text::xid8, $2)
           AND l.tx < pg_snapshot_xmin(pg_current_snapshot())
         ORDER BY l.tx, l.position
         LIMIT $3) AS b
  -- One unique-index probe per batch row. A plain LEFT JOIN (or a LATERAL
  -- subquery the planner can flatten) becomes a hash join over the WHOLE log
  -- under a generic plan, where LIMIT $3 is estimated at 10 % of the table.
  -- The inner LIMIT 1 (harmless: the key is unique) blocks the flattening.
  LEFT JOIN LATERAL (SELECT p.tx, p.position
                       FROM flow_log p
                      WHERE p.aggregate_type = b.aggregate_type
                        AND p.aggregate_id = b.aggregate_id
                        AND p.sequence = b.sequence - 1
                      LIMIT 1) AS p ON true
 ORDER BY b.tx, b.position
