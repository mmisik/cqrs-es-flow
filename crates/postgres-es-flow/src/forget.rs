//! Erasing the `flow_log` copy of an aggregate.

use cqrs_es_flow::FlowError;
use sqlx::PgExecutor;

use crate::store::PgFlowStore;

/// Deletes the `flow_log` rows of one aggregate and returns how many it deleted (`0` for an
/// aggregate the log does not know). Calls the SQL function `flow_forget_aggregate`.
///
/// `flow_log` is a second, permanent copy of every event's payload and metadata. This is the
/// erasure hook for that copy (GDPR "right to erasure" and the like). It does **not** touch the
/// postgres-es `events` table, `flow_commands`, `flow_sagas` or `flow_history`: those you handle
/// yourself.
///
/// * **Events not yet delivered are never delivered.** A subscription whose checkpoint is before
///   the aggregate's rows skips them (they are gone). Checkpoints are positions, not references
///   to rows, so no subscription is disturbed. Events a handler already received are not
///   recalled.
/// * **To re-create an aggregate id** after deleting its events, delete the events *and* call
///   this, in one transaction if you can: until `flow_log` forgets the aggregate, the capture
///   trigger refuses the first new event with SQLSTATE `FLW02` and the
///   [`cqrs_es_flow::CAPTURE_CONFLICT_MARKER`] message marker — an error
///   [`cqrs_es_flow::is_capture_conflict`] recognises (see
///   [`install_capture`](crate::install_capture)). Pass the transaction as the executor
///   (`&mut *tx`) to make the two deletions atomic:
///
///   ```no_run
///   # async fn demo(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
///   let mut tx = pool.begin().await?;
///   sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = $2")
///       .bind("Customer")
///       .bind("c-42")
///       .execute(&mut *tx)
///       .await?;
///   postgres_es_flow::forget_aggregate(&mut *tx, "Customer", "c-42").await?;
///   tx.commit().await?;
///   # Ok(()) }
///   ```
///
///   Plain SQL works as well: `SELECT flow_forget_aggregate('Customer', 'c-42')`.
/// * Run it in the schema where `flow_log` lives (the connection's `search_path`).
pub async fn forget_aggregate<'e, E>(
    executor: E,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<u64, FlowError>
where
    E: PgExecutor<'e>,
{
    let deleted: i64 = sqlx::query_scalar("SELECT flow_forget_aggregate($1, $2)")
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_one(executor)
        .await
        .map_err(FlowError::storage)?;
    Ok(u64::try_from(deleted).unwrap_or(0))
}

impl PgFlowStore {
    /// [`forget_aggregate`] on this store's pool, in its own transaction. To make it atomic with
    /// the deletion of the aggregate's events, use the free function with your transaction.
    pub async fn forget_aggregate(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<u64, FlowError> {
        forget_aggregate(&self.pool, aggregate_type, aggregate_id).await
    }
}
