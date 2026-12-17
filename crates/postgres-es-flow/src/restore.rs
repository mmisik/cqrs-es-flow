//! Recovering from a logical restore (rewriting transaction ids copied from another cluster),
//! and the committed head of the log.

use cqrs_es_flow::FlowError;
use sqlx::PgPool;

use crate::store::PgFlowStore;

/// Why the store refuses to read subscriptions and to claim due work after a logical restore.
pub(crate) const RESTORE_PENDING: &str = "flow_log or a checkpoint holds transaction ids from \
     another cluster (a logical restore), or a rebase is under way; stop the workers and run \
     postgres_es_flow::rebase_after_logical_restore to the end (crate README, \"Backups and \
     restores\")";

/// Whether the store's restore gate is closed: `flow_restore_pending()`.
pub(crate) async fn restore_pending(conn: &mut sqlx::PgConnection) -> Result<bool, FlowError> {
    sqlx::query_scalar("SELECT flow_restore_pending()")
        .fetch_one(conn)
        .await
        .map_err(FlowError::storage)
}

/// What [`rebase_after_logical_restore`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RebaseReport {
    /// `flow_log` rows given new transaction ids and positions (`0` when there was nothing from
    /// another cluster, or an interrupted run had already rewritten them).
    pub rows: u64,
    /// Transactions used to rewrite them: one per group of rows that no stored boundary
    /// snapshot tells apart.
    pub transactions: u64,
    /// Checkpoints rewritten.
    pub checkpoints: u64,
}

/// Makes a logically restored database usable: gives every restored `flow_log` row a
/// transaction id of *this* cluster, in the old order, and rewrites the checkpoints and the
/// workflows' boundary snapshots to match. With migration 0002, the final step also retires
/// imported command transaction IDs that can collide with local writers. This check runs even
/// when there is no log work and the report is `RebaseReport::default()`.
///
/// **Why.** `flow_log` orders events by `(tx, position)`, `tx` being the writer's transaction
/// id, and checkpoints and boundary snapshots store those ids too. A logical restore
/// (`pg_dump` / `pg_restore`, logical replication into another cluster) brings the old
/// cluster's ids into a cluster that hands out its own, usually lower ones: a new event would
/// sort before every restored checkpoint, and the subscriptions would read nothing, without an
/// error. A physical restore (`pg_basebackup`, point-in-time recovery, a promoted streaming
/// replica) keeps the ids and needs none of this.
///
/// From the restore until this function has finished, the store refuses to start a
/// subscription and to claim due work (workflow steps, wait expiries, deadline deliveries), both
/// with [`FlowError::Invalid`] naming this function, so a worker started too early runs nothing
/// against the half-restored state; and an `INSERT` into `flow_log` fails with SQLSTATE `FLW03`,
/// so a command whose events would be captured fails instead of being ordered wrongly.
///
/// **How to run it.** Stop workers and event writers, apply any pending Flow migrations and
/// call this once after every logical restore, even if [`restored_from_another_cluster`] is false.
/// Keeping writers stopped lets the restore finish without commands receiving `FLW03`.
/// Each group of rows is rewritten in its own transaction to get a new transaction id.
/// An interrupted run continues where it stopped. Concurrent calls take turns on an advisory lock.
/// Event positions are renumbered, so positions and read-your-writes tokens issued before the
/// restore must be discarded because numeric positions can be reused. The postgres-es `events`
/// table is not touched.
///
/// Plain SQL does the same, in autocommit mode (not inside `BEGIN`):
///
/// ```sql
/// DO $$ BEGIN
///   PERFORM flow_rebase_prepare();
///   WHILE flow_rebase_step() LOOP COMMIT; END LOOP;
///   PERFORM flow_rebase_finish();
/// END $$;
/// ```
///
/// Run it in the schema where `flow_log` lives (the connection's `search_path`).
pub async fn rebase_after_logical_restore(pool: &PgPool) -> Result<RebaseReport, FlowError> {
    let mut conn = pool.acquire().await.map_err(FlowError::storage)?;
    let rows: i64 = sqlx::query_scalar("SELECT flow_rebase_prepare()")
        .fetch_one(&mut *conn)
        .await
        .map_err(FlowError::storage)?;
    let mut transactions = 0u64;
    // Autocommit: each call is its own transaction, so each group gets its own transaction id.
    while sqlx::query_scalar::<_, bool>("SELECT flow_rebase_step()")
        .fetch_one(&mut *conn)
        .await
        .map_err(FlowError::storage)?
    {
        transactions += 1;
    }
    let checkpoints: i64 = sqlx::query_scalar("SELECT flow_rebase_finish()")
        .fetch_one(&mut *conn)
        .await
        .map_err(FlowError::storage)?;
    Ok(RebaseReport {
        rows: u64::try_from(rows).unwrap_or(0),
        transactions,
        checkpoints: u64::try_from(checkpoints).unwrap_or(0),
    })
}

/// Whether `flow_log`, a checkpoint or a boundary snapshot holds a transaction id this cluster
/// has not handed out yet: the database was restored logically and
/// [`rebase_after_logical_restore`] has not run. Calls the SQL function `flow_log_from_future`.
/// This probe does not inspect the command ledger. Always finish a logical restore even if
/// this returns false.
pub async fn restored_from_another_cluster(pool: &PgPool) -> Result<bool, FlowError> {
    sqlx::query_scalar("SELECT flow_log_from_future()")
        .fetch_one(pool)
        .await
        .map_err(FlowError::storage)
}

impl PgFlowStore {
    /// [`rebase_after_logical_restore`] on this store's pool.
    pub async fn rebase_after_logical_restore(&self) -> Result<RebaseReport, FlowError> {
        rebase_after_logical_restore(&self.pool).await
    }
}

impl PgFlowStore {
    /// The newest committed log position, by `(tx, position)`: every event committed before the
    /// call is at or before it. `None` for an empty log.
    ///
    /// A subscription whose checkpoint is at or past it has handled every event committed before
    /// the call, including those still hidden from readers by an older open transaction: the
    /// subscription only moves past a row once every transaction below it has finished. So wait
    /// for this position, not for what is readable now, before switching readers to a rebuilt
    /// view: [`Consistency::wait`](cqrs_es_flow::Consistency::wait) with
    /// `ConsistencyToken::new(head)` (crate README, "Switching a view to a new writer"). The wait
    /// lasts until the oldest transaction open at the call has finished and the worker caught up.
    pub async fn committed_head(&self) -> Result<Option<cqrs_es_flow::LogPosition>, FlowError> {
        let row: Option<(String, i64)> = sqlx::query_as(
            "SELECT tx::text, position FROM flow_log ORDER BY tx DESC, position DESC LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(FlowError::storage)?;
        row.map(|(tx, position)| {
            tx.parse()
                .map(|tx| cqrs_es_flow::LogPosition::new(tx, position))
                .map_err(|_| FlowError::Invalid(format!("bad xid8 `{tx}`")))
        })
        .transpose()
    }
}
