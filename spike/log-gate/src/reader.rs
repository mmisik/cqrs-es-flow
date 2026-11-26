//! Gap-safe reads of `flow_log`.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Row};

use crate::FlowError;

/// The batch query, with the predecessor join used by the ordering guard.
pub const READ_BATCH_SQL: &str = include_str!("../sql/002_read_batch.sql");

/// Cheap, lock-free "is there anything to read past this cursor?" probe. Run
/// before opening the locking transaction so an idle poll does not consume an
/// xid (the `FOR UPDATE` on the checkpoint row assigns one).
///
/// Deliberately NOT `SELECT EXISTS (...)`: the planner strips ORDER BY from an
/// EXISTS sublink and then prefers a Seq Scan with early exit, which scans
/// the whole tail of the heap when the readable rows are the newest ones.
/// `ORDER BY tx, position LIMIT 1` pins the (tx, position) index.
pub const PEEK_SQL: &str = "
SELECT l.position
  FROM flow_log l
 WHERE (l.tx, l.position) > ($1::text::xid8, $2)
   AND l.tx < pg_snapshot_xmin(pg_current_snapshot())
 ORDER BY l.tx, l.position
 LIMIT 1";

/// A read cursor: the last delivered `(tx, position)`. Ordered like the log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cursor {
    /// xid8 of the transaction that wrote the row (epoch-extended, as u64).
    pub tx: u64,
    /// `flow_log.position`.
    pub position: i64,
}

/// One row of `flow_log`.
#[derive(Debug, Clone, PartialEq)]
pub struct LogEvent {
    /// Global position (bigserial: insertion order, NOT commit order).
    pub position: i64,
    /// Writing transaction's xid8.
    pub tx: u64,
    /// postgres-es aggregate type.
    pub aggregate_type: String,
    /// postgres-es aggregate id.
    pub aggregate_id: String,
    /// Per-aggregate sequence (starts at 1).
    pub sequence: i64,
    /// Event type.
    pub event_type: String,
    /// Event version.
    pub event_version: String,
    /// Payload (jsonb copy of the events table's json).
    pub payload: Value,
    /// Metadata (jsonb copy).
    pub metadata: Value,
    /// `clock_timestamp()` at insert.
    pub occurred_at: DateTime<Utc>,
    /// Predecessor's cursor (same aggregate, `sequence - 1`), if it is in the
    /// log. Filled by [`read_batch`] only.
    pub prev: Option<Cursor>,
}

impl LogEvent {
    /// This row's cursor.
    pub fn cursor(&self) -> Cursor {
        Cursor {
            tx: self.tx,
            position: self.position,
        }
    }
}

/// Parses `xid8::text`.
pub fn parse_xid(text: &str) -> Result<u64, FlowError> {
    text.parse()
        .map_err(|_| FlowError::InvalidXid(text.to_owned()))
}

fn decode(row: &PgRow, with_prev: bool) -> Result<LogEvent, FlowError> {
    let tx: String = row.try_get("tx")?;
    let prev = if with_prev {
        let prev_tx: Option<String> = row.try_get("prev_tx")?;
        let prev_position: Option<i64> = row.try_get("prev_position")?;
        match (prev_tx, prev_position) {
            (Some(t), Some(p)) => Some(Cursor {
                tx: parse_xid(&t)?,
                position: p,
            }),
            _ => None,
        }
    } else {
        None
    };
    Ok(LogEvent {
        position: row.try_get("position")?,
        tx: parse_xid(&tx)?,
        aggregate_type: row.try_get("aggregate_type")?,
        aggregate_id: row.try_get("aggregate_id")?,
        sequence: row.try_get("sequence")?,
        event_type: row.try_get("event_type")?,
        event_version: row.try_get("event_version")?,
        payload: row.try_get("payload")?,
        metadata: row.try_get("metadata")?,
        occurred_at: row.try_get("occurred_at")?,
        prev,
    })
}

/// Reads up to `limit` committed rows strictly after `after`, in
/// `(tx, position)` order, bounded by the statement snapshot's xmin.
pub async fn read_batch(
    conn: &mut PgConnection,
    after: Cursor,
    limit: i64,
) -> Result<Vec<LogEvent>, FlowError> {
    let rows = sqlx::query(READ_BATCH_SQL)
        .bind(after.tx.to_string())
        .bind(after.position)
        .bind(limit)
        .fetch_all(conn)
        .await?;
    rows.iter().map(|r| decode(r, true)).collect()
}

/// `true` if [`read_batch`] would return at least one row.
pub async fn peek(conn: &mut PgConnection, after: Cursor) -> Result<bool, FlowError> {
    let found: Option<i64> = sqlx::query_scalar(PEEK_SQL)
        .bind(after.tx.to_string())
        .bind(after.position)
        .fetch_optional(conn)
        .await?;
    Ok(found.is_some())
}

/// The NAIVE reader every outbox tutorial starts with:
/// `position > last ORDER BY position`. It skips rows whose transaction
/// commits after a later position was already read. Kept only to demonstrate
/// the hazard in tests.
pub async fn read_naive(
    conn: &mut PgConnection,
    after_position: i64,
    limit: i64,
) -> Result<Vec<LogEvent>, FlowError> {
    let rows = sqlx::query(
        "SELECT l.position, l.tx::text AS tx, l.aggregate_type, l.aggregate_id, l.sequence,
                l.event_type, l.event_version, l.payload, l.metadata, l.occurred_at
           FROM flow_log l WHERE l.position > $1 ORDER BY l.position LIMIT $2",
    )
    .bind(after_position)
    .bind(limit)
    .fetch_all(conn)
    .await?;
    rows.iter().map(|r| decode(r, false)).collect()
}

/// Reads rows in `(tx, position)` order WITHOUT the ordering guard's
/// predecessor data and WITHOUT the xmin bound. Diagnostics only.
pub async fn read_all_tx_order(conn: &mut PgConnection) -> Result<Vec<LogEvent>, FlowError> {
    let rows = sqlx::query(
        // Qualify the ORDER BY: a bare `tx` would bind to the `tx::text AS tx`
        // output column and sort lexicographically ("10497" < "9999").
        "SELECT l.position, l.tx::text AS tx, l.aggregate_type, l.aggregate_id, l.sequence,
                l.event_type, l.event_version, l.payload, l.metadata, l.occurred_at
           FROM flow_log l ORDER BY l.tx, l.position",
    )
    .fetch_all(conn)
    .await?;
    rows.iter().map(|r| decode(r, false)).collect()
}
