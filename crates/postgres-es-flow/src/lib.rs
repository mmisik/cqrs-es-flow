//! # postgres-es-flow
//!
//! Postgres backend for [cqrs-es-flow](https://docs.rs/cqrs-es-flow), next to stock
//! [postgres-es](https://docs.rs/postgres-es) (no fork, no change to its tables).
//!
//! * An `AFTER INSERT` trigger on the postgres-es events table copies each event into
//!   `flow_log` in the committing transaction ([`install_capture`]).
//! * Readers take only rows from transactions older than the oldest running one
//!   (`tx < pg_snapshot_xmin(pg_current_snapshot())`), ordered by `(tx, position)`, so a
//!   late-committing transaction is never skipped. A lock-free peek polls for new rows;
//!   `NOTIFY` is opt-in because it serializes commits cluster-wide.
//! * Each subscription batch locks its `flow_checkpoints` row `FOR UPDATE`, so there is one
//!   consumer per subscription and a stale one is fenced out. A per-aggregate ordering guard
//!   parks the subscription instead of delivering out of order.
//! * One due queue (`FOR UPDATE SKIP LOCKED`, database time) serves workflow steps, wait expiries
//!   and deadline deliveries.
//!
//! `flow_log` is a second, permanent copy of every event payload and metadata, and the
//! workflow tables hold instance state, armed waits, deadline payloads and history detail.
//! Erasure and retention are first-class: [`erase_aggregate`] deletes an aggregate's rows in
//! **every** flow table (the full-coverage [`forget_aggregate`] keeps its old signature), and
//! [`erase_instance`] erases one workflow instance's rows; [`prune`] removes aged
//! `flow_commands` rows and finished instances on a schedule you drive. See the README,
//! "Retention and erasure".
//!
//! Requires PostgreSQL 13 or later. Do not combine with postgres-es 0.5's snapshot store under
//! concurrent writers (see the README).
//!
//! Operator tooling reads instances through the [`FlowStore`](cqrs_es_flow::store::FlowStore)
//! query methods (`list_instances`, `instance_view`, `instance_summary`): plain, lock-free
//! `SELECT`s with server-side limits — see `cqrs_es_flow::store`'s query module for the
//! ordering, paging and privacy contract.
//!
//! # Getting started
//!
//! Run [`migrate`] (or apply [`MIGRATIONS`] with your own tool), then [`install_capture`] on the events table postgres-es writes to, then
//! build a [`PgFlowStore`] and give it to `cqrs_es_flow::Worker::builder`. The README has the
//! full program.
//!
//! The tables keep the older vocabulary on purpose (`flow_sagas`, a `saga` column, `flow.saga`
//! metadata): the API says workflow, the stored data says saga, so existing databases need no
//! migration.

/// The crate README, compiled (not run) as doctests so its snippets cannot rot.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

mod control;
mod diagnostics;
mod forget;
mod generation;
pub mod install;
mod log;
pub mod messaging;
mod partition;
mod prune;
mod query;
mod queue;
pub mod reads;
mod restore;
mod schema;
pub mod shards;
#[cfg(feature = "snapshot")]
pub mod snapshot;
mod store;
mod subscription;
mod verify;
mod view;
mod writes;

#[cfg(test)]
mod matcher_start_tests;
#[cfg(test)]
mod tests;

pub use diagnostics::WorkerProgress;
pub use forget::{
    AggregateErasure, InstanceErasure, erase_aggregate, erase_event_metadata, erase_instance,
    forget_aggregate, tombstone_aggregate,
};
pub use generation::ProjectionSnapshot;
pub use install::{CaptureOptions, install_capture};
pub use partition::partition_v1;
pub use prune::{
    PruneOptions, PrunePreview, PruneReport, preview_prune, prune, prune_in_transaction,
};
pub use query::DiagnosticScan;

/// Scan diagnostics under a caller-owned transaction snapshot.
pub async fn diagnostic_scan_in_transaction(
    conn: &mut sqlx::PgConnection,
    filter: &DiagnosticScan,
) -> Result<(Vec<cqrs_es_flow::store::InstanceMeta>, i64), cqrs_es_flow::FlowError> {
    query::diagnostic_scan(conn, filter).await
}
pub use restore::{RebaseReport, rebase_after_logical_restore, restored_from_another_cluster};
pub use schema::{MIGRATE_LOCK_KEY, MIGRATIONS, Migration, migrate};
pub use store::{PgFlowStore, PgFlowStoreOptions};
pub use subscription::PgTx;
pub use verify::{SchemaDrift, SchemaMigrationStatus, SchemaStatus, status, verify};
pub use view::PgViewHandler;

/// The batch read and the lock-free peek, for plan tests. Not public API.
#[doc(hidden)]
pub mod __sql {
    /// The gap-safe batch read as executed (`$1` cursor tx as text, `$2` cursor position),
    /// with the batch size inlined.
    pub fn read_batch(limit: usize) -> String {
        crate::log::read_batch_sql(limit)
    }
    /// The lock-free peek (`$1` cursor tx as text, `$2` cursor position).
    pub const PEEK: &str = crate::log::PEEK_SQL;
    /// Partition read with a bound partition number at $3.
    pub fn partition_read(count: i32, limit: usize) -> String {
        crate::log::partition_sql(&read_batch(limit), count)
    }
    /// Partition peek with the same parameters.
    pub fn partition_peek(count: i32) -> String {
        crate::log::partition_probe_sql(count)
    }
    /// The `latest_position` lookup (`$1` aggregate type, `$2` aggregate id).
    pub fn latest_position() -> &'static str {
        crate::subscription::LATEST_POSITION_SQL
    }
    /// The `write_position` lookup (`$1` aggregate type, `$2` aggregate id, `$3` write id).
    pub fn write_position() -> &'static str {
        crate::subscription::WRITE_POSITION_SQL
    }
}

/// The migrations as a sqlx [`Migrator`](sqlx::migrate::Migrator), for `#[sqlx::test(migrator =
/// ...)]` in this repository's tests. Not public API: it uses sqlx's own ledger
/// (`_sqlx_migrations`) and cannot share a database with an application's sqlx migrations. Use
/// [`migrate`] or [`MIGRATIONS`].
#[doc(hidden)]
pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");
