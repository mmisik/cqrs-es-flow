//! Phase-0 spike for cqrs-es-flow: a gap-safe global event log for postgres-es.
//!
//! * [`schema`] installs `flow_log` / `flow_checkpoints` and the capture trigger
//!   on a postgres-es events table.
//! * [`reader`] reads committed log rows in `(tx, position)` order, bounded by
//!   the snapshot xmin so a row that commits late is never skipped.
//! * [`guard`] checks per-aggregate ordering of a batch.
//! * [`subscription`] runs a checkpointed, fenced, exactly-once consumer loop.
//!
//! See `FINDINGS.md` for the results.

#![forbid(unsafe_code)]
#![warn(missing_docs, rust_2018_idioms, unreachable_pub)]

pub mod error;
pub mod guard;
pub mod reader;
pub mod schema;
pub mod subscription;

pub use error::FlowError;
pub use guard::OrderingViolation;
pub use reader::{Cursor, LogEvent};
pub use schema::{CaptureOptions, install_capture, install_schema};
pub use subscription::{BatchOutcome, Fencing, Handler, Subscription, SubscriptionConfig};

/// The LISTEN/NOTIFY channel the capture trigger notifies on.
pub const NOTIFY_CHANNEL: &str = "flow_log";
