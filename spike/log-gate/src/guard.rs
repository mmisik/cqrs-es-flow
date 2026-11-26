//! Per-aggregate ordering guard.
//!
//! The log is delivered in `(tx, position)` order: xid ASSIGNMENT order, not
//! commit order and not insertion order. For one aggregate that order agrees
//! with `sequence` order only if every writer acquires its xid after it has
//! read the aggregate (stock postgres-es does: its first write is the event
//! insert). A transaction that acquires its xid earlier (an earlier write, a
//! `SELECT pg_current_xact_id()`, a `FOR UPDATE`, or a consumer that writes
//! events inside its checkpoint transaction) can log `sequence = n + 1` under a
//! LOWER xid than `sequence = n`, so the reader would deliver n + 1 first.
//!
//! The guard is stateless: every row must have its predecessor
//! (`sequence - 1`) in the log at a strictly smaller `(tx, position)`. Because
//! the batch is delivered in that order, the predecessor has then already been
//! delivered (in this or an earlier batch), whatever consumer delivered it.

use std::fmt;

use crate::reader::{Cursor, LogEvent};

/// The first sequence number cqrs-es assigns.
pub const FIRST_SEQUENCE: i64 = 1;

/// A batch row that would break per-aggregate order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderingViolation {
    /// The predecessor sorts at or after this row: delivering in log order
    /// would make this aggregate's sequence go backwards.
    OutOfOrder {
        /// Aggregate type.
        aggregate_type: String,
        /// Aggregate id.
        aggregate_id: String,
        /// Sequence of the offending row.
        sequence: i64,
        /// Its cursor.
        at: Cursor,
        /// The predecessor's cursor.
        predecessor_at: Cursor,
    },
    /// The predecessor is not in the log at all (sequence would skip). Happens
    /// when the trigger was installed without backfill on a non-empty table,
    /// or rows were deleted.
    MissingPredecessor {
        /// Aggregate type.
        aggregate_type: String,
        /// Aggregate id.
        aggregate_id: String,
        /// Sequence of the offending row.
        sequence: i64,
        /// Its cursor.
        at: Cursor,
    },
}

impl fmt::Display for OrderingViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfOrder {
                aggregate_type,
                aggregate_id,
                sequence,
                at,
                predecessor_at,
            } => write!(
                f,
                "{aggregate_type}/{aggregate_id} sequence {sequence} at (tx {}, pos {}) sorts before its predecessor at (tx {}, pos {})",
                at.tx, at.position, predecessor_at.tx, predecessor_at.position
            ),
            Self::MissingPredecessor {
                aggregate_type,
                aggregate_id,
                sequence,
                at,
            } => write!(
                f,
                "{aggregate_type}/{aggregate_id} sequence {sequence} at (tx {}, pos {}) has no predecessor in flow_log",
                at.tx, at.position
            ),
        }
    }
}

/// Checks a batch returned by [`crate::reader::read_batch`]. Returns the index
/// and kind of the first violation in delivery order; the rows before it are
/// safe to deliver.
pub fn check_batch(batch: &[LogEvent]) -> Result<(), (usize, OrderingViolation)> {
    for (index, ev) in batch.iter().enumerate() {
        if ev.sequence <= FIRST_SEQUENCE {
            continue;
        }
        match ev.prev {
            None => {
                return Err((
                    index,
                    OrderingViolation::MissingPredecessor {
                        aggregate_type: ev.aggregate_type.clone(),
                        aggregate_id: ev.aggregate_id.clone(),
                        sequence: ev.sequence,
                        at: ev.cursor(),
                    },
                ));
            }
            Some(prev) if prev >= ev.cursor() => {
                return Err((
                    index,
                    OrderingViolation::OutOfOrder {
                        aggregate_type: ev.aggregate_type.clone(),
                        aggregate_id: ev.aggregate_id.clone(),
                        sequence: ev.sequence,
                        at: ev.cursor(),
                        predecessor_at: prev,
                    },
                ));
            }
            Some(_) => {}
        }
    }
    Ok(())
}
