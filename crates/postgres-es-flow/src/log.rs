//! Gap-safe log reading and the per-aggregate ordering guard.
//!
//! The log is read in `(tx, position)` order, bounded by the statement snapshot's xmin:
//! rows of transactions older than the oldest running one form a set that can no longer grow,
//! so a checkpoint on the last row read never skips a late commit (`FINDINGS.md`).
//!
//! `(tx, position)` follows xid *assignment* order, which equals per-aggregate order only if
//! every writer acquires its xid after reading the aggregate. The guard checks that each row
//! with `sequence > 1` has its predecessor in the log at a strictly smaller `(tx, position)`,
//! in the same query (one unique-index probe per row). It is stateless, so it holds across
//! restarts and competing consumers: the predecessor sorts first, hence was delivered first.

use crate::partition::Partition;
use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use cqrs_es_flow::log::{LogEvent, LogPosition};
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Row};

/// The first sequence number cqrs-es assigns.
const FIRST_SEQUENCE: u64 = 1;

/// The gap-safe batch read. `$1` = cursor tx (xid8 as text), `$2` = cursor position, `$3` =
/// batch size.
///
/// * `ORDER BY` columns are qualified (`l.tx`): a bare `tx` would bind to the `tx::text` output
///   column and sort lexicographically.
/// * The predecessor probe is a `LEFT JOIN LATERAL` over a subquery with `LIMIT 1`. A plain
///   join (or a lateral subquery the planner can flatten) becomes a hash join over the whole
///   log under a generic plan, where `LIMIT $3` is estimated at 10 % of the table. The
///   (harmless: the key is unique) inner `LIMIT 1` blocks the flattening. sqlx switches to
///   generic plans after five executions.
pub(crate) const READ_BATCH_SQL: &str = "
SELECT b.position, b.event_id,
       b.tx::text   AS tx,
       b.aggregate_type,
       b.aggregate_id,
       b.sequence,
       b.event_type,
       b.event_version,
       b.payload,
       b.metadata,
       b.occurred_at,
       b.erased,
       p.tx::text   AS prev_tx,
       p.position   AS prev_position
  FROM (SELECT l.*
          FROM flow_log l
         WHERE /*partition*/ (l.tx, l.position) > ($1::text::xid8, $2)
           AND l.tx < pg_snapshot_xmin(pg_current_snapshot())
         ORDER BY l.tx, l.position
         LIMIT $3) AS b
  LEFT JOIN LATERAL (SELECT p.tx, p.position
                       FROM flow_log p
                      WHERE p.aggregate_type = b.aggregate_type
                        AND p.aggregate_id = b.aggregate_id
                        AND p.sequence = b.sequence - 1
                      LIMIT 1) AS p ON true
 ORDER BY b.tx, b.position";

/// Cheap, lock-free "is there anything readable past this cursor?" probe, run before opening
/// the locking transaction so an idle poll does not consume an xid.
///
/// Deliberately NOT `SELECT EXISTS (...)`: the planner strips `ORDER BY` from an `EXISTS`
/// sublink and prefers a Seq Scan with early exit, which scans the whole heap tail when the
/// readable rows are the newest ones. `ORDER BY ... LIMIT 1` pins the `(tx, position)` index.
pub(crate) const PEEK_SQL: &str = "
SELECT l.position
  FROM flow_log l
 WHERE /*partition*/ (l.tx, l.position) > ($1::text::xid8, $2)
   AND l.tx < pg_snapshot_xmin(pg_current_snapshot())
 ORDER BY l.tx, l.position
 LIMIT 1";

/// The result of reading a batch: the safe prefix and, if the guard tripped, why.
#[derive(Debug, Default)]
pub(crate) struct Batch {
    /// Events before the first violation, in `(tx, position)` order.
    pub(crate) events: Vec<LogEvent>,
    /// Why the batch was cut short, if it was.
    pub(crate) violation: Option<String>,
}

/// Parses `xid8::text`.
pub(crate) fn parse_xid(text: &str) -> Result<u64, FlowError> {
    text.parse()
        .map_err(|_| FlowError::Invalid(format!("unparsable xid8 `{text}`")))
}

fn position(tx: &str, position: i64) -> Result<LogPosition, FlowError> {
    Ok(LogPosition {
        tx: parse_xid(tx)?,
        position,
    })
}

/// A row plus its predecessor's position, if the predecessor is in the log.
struct Fetched {
    event: LogEvent,
    prev: Option<LogPosition>,
}

fn decode(row: &PgRow) -> Result<Fetched, FlowError> {
    let tx: String = row.try_get("tx").map_err(FlowError::storage)?;
    let pos: i64 = row.try_get("position").map_err(FlowError::storage)?;
    let sequence: i64 = row.try_get("sequence").map_err(FlowError::storage)?;
    let prev_tx: Option<String> = row.try_get("prev_tx").map_err(FlowError::storage)?;
    let prev_position: Option<i64> = row.try_get("prev_position").map_err(FlowError::storage)?;
    let prev = match (prev_tx, prev_position) {
        (Some(t), Some(p)) => Some(position(&t, p)?),
        _ => None,
    };
    let occurred_at: DateTime<Utc> = row.try_get("occurred_at").map_err(FlowError::storage)?;
    let erased: bool = row.try_get("erased").map_err(FlowError::storage)?;
    Ok(Fetched {
        event: LogEvent::new(
            position(&tx, pos)?,
            row.try_get::<String, _>("aggregate_type")
                .map_err(FlowError::storage)?,
            row.try_get::<String, _>("aggregate_id")
                .map_err(FlowError::storage)?,
            u64::try_from(sequence)
                .map_err(|_| FlowError::Invalid(format!("negative sequence {sequence}")))?,
            row.try_get::<String, _>("event_type")
                .map_err(FlowError::storage)?,
            row.try_get("payload").map_err(FlowError::storage)?,
            occurred_at,
        )
        .with_event_id(row.try_get("event_id").map_err(FlowError::storage)?)
        .with_event_version(
            row.try_get::<String, _>("event_version")
                .map_err(FlowError::storage)?,
        )
        .with_metadata(row.try_get("metadata").map_err(FlowError::storage)?)
        .with_erased(erased),
        prev,
    })
}

/// Describes why `row` cannot be delivered next, if it cannot.
///
/// The message names the offending row by aggregate **type**, sequence and `(tx, position)`
/// — never by aggregate id: for several aggregate types the id is subject-linked, and this
/// text is logged (the park warning, the safe-prefix debug) as well as stored in
/// `flow_checkpoints.last_error`. `(tx, position)` identifies the
/// exact `flow_log` row on its own.
fn violation(row: &Fetched) -> Option<String> {
    let ev = &row.event;
    if ev.sequence <= FIRST_SEQUENCE {
        return None;
    }
    let at = ev.position;
    match row.prev {
        None => Some(format!(
            "{} sequence {} at (tx {}, pos {}) has no predecessor in flow_log \
             (capture trigger installed without backfill, rows deleted from flow_log, or the \
             events were restored or replicated with session_replication_role = replica, which \
             skips the capture trigger: restore flow_log together with events, or re-install \
             the capture trigger with backfill on a fresh flow_log)",
            ev.aggregate_type, ev.sequence, at.tx, at.position
        )),
        Some(prev) if prev >= at => Some(format!(
            "{} sequence {} at (tx {}, pos {}) sorts before its predecessor at (tx {}, pos {}) \
             (a writer acquired its transaction id before reading the aggregate; \
             install the capture trigger with strict_order)",
            ev.aggregate_type, ev.sequence, at.tx, at.position, prev.tx, prev.position
        )),
        Some(_) => None,
    }
}

/// [`READ_BATCH_SQL`] with the batch size inlined as a literal.
///
/// A bound `LIMIT $3` is unknown to a generic plan, which then assumes 10 % of the table and may
/// pick a bitmap scan plus a sort of the whole readable tail; a literal keeps the ordered
/// `(tx, position)` index scan. sqlx caches one prepared statement per distinct batch size.
pub(crate) fn read_batch_sql(limit: usize) -> String {
    READ_BATCH_SQL.replace("LIMIT $3", &format!("LIMIT {}", limit.max(1)))
}

/// Keep the count literal so even a generic plan matches its expression index.
pub(crate) fn partition_sql(sql: &str, count: i32) -> String {
    sql.replace(
        "/*partition*/",
        &format!("flow_partition_v1(l.aggregate_type,l.aggregate_id,{count}) = $3 AND"),
    )
}

/// Reads up to `limit` events after `after`, below the xmin horizon, in `(tx, position)` order,
/// stopping before the first event whose predecessor is missing or sorts at/after it.
pub(crate) async fn read_batch(
    conn: &mut PgConnection,
    after: LogPosition,
    limit: usize,
    partition: Option<Partition>,
    transfer: Option<&str>,
) -> Result<Batch, FlowError> {
    let mut sql = read_batch_sql(limit);
    if let Some(p) = partition {
        sql = partition_sql(&sql, p.count);
    }
    if transfer.is_some() {
        let parameter = if partition.is_some() { "$4" } else { "$3" };
        sql = sql.replace("b.erased,", &format!("b.erased, public.flow_transfer_skip(b.aggregate_type,b.aggregate_id,b.sequence,{parameter}) AS skip,"));
    }
    let mut query = sqlx::query(&sql)
        .bind(after.tx.to_string())
        .bind(after.position);
    if let Some(p) = partition {
        query = query.bind(p.id);
    }
    if let Some(name) = transfer {
        query = query.bind(name);
    }
    let rows = query.fetch_all(conn).await.map_err(FlowError::storage)?;
    let mut batch = Batch {
        events: Vec::with_capacity(rows.len()),
        violation: None,
    };
    for row in &rows {
        let mut fetched = decode(row)?;
        if transfer.is_some() {
            let Some(skip) = row
                .try_get::<Option<bool>, _>("skip")
                .map_err(FlowError::storage)?
            else {
                break;
            };
            fetched.event.erased |= skip;
        }
        if let Some(message) = violation(&fetched) {
            batch.violation = Some(message);
            break;
        }
        batch.events.push(fetched.event);
    }
    Ok(batch)
}

/// Lock-free probe. An empty partition can cover the readable head only
/// when both the negative lookup and the bound use the same snapshot.
/// Keep the scalar ORDER BY ... LIMIT 1 probe (see PEEK_SQL).
pub(crate) enum Probe {
    Idle,
    Deliver,
    Cover(LogPosition),
}

pub(crate) fn partition_probe_sql(count: i32) -> String {
    format!(
        "SELECT h.tx::text, h.position, ({}) IS NOT NULL AS pending
               FROM flow_log h
              WHERE (h.tx,h.position) > ($1::text::xid8,$2)
                AND h.tx < pg_snapshot_xmin(pg_current_snapshot())
              ORDER BY h.tx DESC,h.position DESC LIMIT 1",
        partition_sql(PEEK_SQL, count)
    )
}

pub(crate) async fn peek(
    conn: &mut PgConnection,
    after: LogPosition,
    partition: Option<Partition>,
) -> Result<Probe, FlowError> {
    if let Some(p) = partition {
        let sql = partition_probe_sql(p.count);
        let head: Option<(String, i64, bool)> = sqlx::query_as(&sql)
            .bind(after.tx.to_string())
            .bind(after.position)
            .bind(p.id)
            .fetch_optional(conn)
            .await
            .map_err(FlowError::storage)?;
        return Ok(match head {
            None => Probe::Idle,
            Some((_, _, true)) => Probe::Deliver,
            Some((tx, position, false)) => {
                Probe::Cover(LogPosition::new(parse_xid(&tx)?, position))
            }
        });
    }
    let next: Option<i64> = sqlx::query_scalar(PEEK_SQL)
        .bind(after.tx.to_string())
        .bind(after.position)
        .fetch_optional(conn)
        .await
        .map_err(FlowError::storage)?;
    Ok(if next.is_some() {
        Probe::Deliver
    } else {
        Probe::Idle
    })
}
