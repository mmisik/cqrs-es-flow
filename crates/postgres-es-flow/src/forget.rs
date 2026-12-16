//! Erasing an aggregate's rows in **every** flow table, and one workflow instance's rows.
//!
//! The flow schema holds second, permanent copies of your data: `flow_log` copies every event's
//! payload and metadata, `flow_commands` keeps the command ledger, `flow_waits` arms the waits,
//! `flow_deadlines` carries deadline payloads and `flow_history` records what happened — in
//! detail. An erasure ("right to be forgotten", a data-subject request) has to reach all of
//! them. These functions call SQL functions of the same shape ([`flow_erase_aggregate`],
//! [`flow_erase_instance`]) that delete in the caller's transaction, so they are **atomic with
//! whatever else you delete there** — in particular with the aggregate's rows in the postgres-es
//! `events` table, which you delete yourself (this crate never touches that table).
//!
//! # What an aggregate erasure removes
//!
//! [`erase_aggregate`] deletes every flow-table row keyed on the aggregate:
//!
//! | table           | what it holds for the aggregate            |
//! |-----------------|--------------------------------------------|
//! | `flow_log`      | the payload/metadata copy of every event   |
//! | `flow_waits`    | armed waits and hints waiting ON it        |
//! | `flow_commands` | the ledger's command ids for it (ids only) |
//! | `flow_deadlines`| deadlines the aggregate owns, with payloads |
//! | `flow_history`  | the history rows of those deadlines        |
//!
//! It deliberately does **not** touch:
//!
//! * the postgres-es `events` table — delete those rows in the same transaction (see the
//!   example below);
//! * **workflow instances**: `flow_sagas.state`/`initial_state`/`wake` and the instances'
//!   `flow_history` rows can carry the subject's data, but this library cannot know which
//!   instances do. Decide that in your erasure workflow and call [`erase_instance`] for each
//!   (erase vs anonymise is your call: this removes the instance's rows entirely; keep the
//!   shell only if your audit trail needs the empty instance, and scrub what you keep).
//!   Deleting the aggregate's events does **not** imply its instances are erased;
//! * `flow_view_rows`-owned projection rows (see the README, "Views" — erase the row and its
//!   ownership record yourself, in the same transaction);
//! * `flow_checkpoints` (subscription positions — no aggregate data) and anything outside the
//!   flow schema (your projections, search indexes, backups).
//!
//! # What an erased wait leaves behind
//!
//! A wait row waiting on the erased aggregate is deleted, so its instance can never be woken by
//! the erased aggregate's events (there are none left to match). The instance itself keeps
//! running: if its wait had an expiry (`flow_sagas.run_at`), the due queue still wakes it with
//! `WaitExpired` at that time — a consistent "the awaited event never happened" state. A wait
//! without an expiry never wakes; erase or terminate such instances in your erasure workflow.
//!
//! # The remedy for a missed erasure
//!
//! Deleting events without erasing the `flow_log` copy leaves the aggregate's id unwritable:
//! the capture trigger refuses the first new event with SQLSTATE `FLW02` and the
//! [`cqrs_es_flow::CAPTURE_CONFLICT_MARKER`] message — the capture conflict that
//! [`cqrs_es_flow::is_capture_conflict`] recognises (see
//! [`install_capture`](crate::install_capture)). The refusal is deliberate and the trigger does
//! not erase the stale rows itself: at that moment they are the last copy of the erased events,
//! and dropping them silently would be data destruction, not erasure. The remedy is exactly
//! [`erase_aggregate`] (or [`forget_aggregate`]), then send again — and if aggregate snapshots
//! are enabled, acquire the stream lock and discard the cached snapshot row first in a Rust
//! `READ COMMITTED` transaction via `snapshot::discard_snapshot_in_transaction` before deleting
//! `events`, so concurrent snapshot writes or ID reuse cannot resurrect stale cached state:
//!
//! ```no_run
//! # async fn demo(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
//! let mut tx = pool.begin().await?;
//! // Required in concurrent snapshot-enabled deployments: acquires the per-stream advisory
//! // lock and deletes `aggregate_snapshots` before deleting events.
//! // postgres_es_flow::snapshot::discard_snapshot_in_transaction(&mut tx, "Customer", "c-42").await?;
//! sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = $2")
//!     .bind("Customer")
//!     .bind("c-42")
//!     .execute(&mut *tx)
//!     .await?;
//! postgres_es_flow::erase_aggregate(&mut *tx, "Customer", "c-42").await?;
//! tx.commit().await?;
//! # Ok(()) }
//! ```
//!
//! Plain SQL (`DELETE FROM events ...; SELECT * FROM flow_erase_aggregate('Customer', 'c-42')`)
//! is safe for event-only deployments (or snapshot-enabled deployments only when all concurrent
//! snapshot writers and rebuilders are stopped and `aggregate_snapshots` is also deleted in the
//! same transaction); for concurrent snapshot-enabled deployments, the Rust transaction helper is
//! required because plain SQL `DELETE FROM aggregate_snapshots` omits the per-stream advisory lock.
//!
//! Run it in the schema where the flow tables live (the connection's `search_path`).
//!
//! [`flow_erase_aggregate`]: https://docs.rs/postgres-es-flow/latest/postgres_es_flow/#retention-and-erasure
//! [`flow_erase_instance`]: https://docs.rs/postgres-es-flow/latest/postgres_es_flow/#retention-and-erasure

use cqrs_es_flow::FlowError;
use sqlx::PgExecutor;
use uuid::Uuid;

use crate::store::PgFlowStore;

fn count(rows: i64) -> u64 {
    u64::try_from(rows).unwrap_or(0)
}

/// What one aggregate erasure ([`erase_aggregate`]) removed, per flow table. A table the
/// aggregate had no rows in contributes `0`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AggregateErasure {
    /// Rows deleted from `flow_log` (the payload/metadata copy of every event).
    pub log: u64,
    /// Rows deleted from `flow_waits` (armed waits and hints whose target was the aggregate).
    pub waits: u64,
    /// Rows deleted from `flow_commands` (the ledger's command ids for the aggregate).
    pub commands: u64,
    /// Rows deleted from `flow_deadlines` (deadlines the aggregate owned).
    pub deadlines: u64,
    /// `flow_history` rows deleted with those deadlines (`subject_id` = a deadline id).
    pub deadline_history: u64,
}

/// What one instance erasure ([`erase_instance`]) removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InstanceErasure {
    /// Rows deleted from `flow_sagas` (`1` for an instance that existed, `0` for an unknown id).
    pub sagas: u64,
    /// Rows deleted from `flow_waits` (the instance's armed wait or wake-up hint, if any).
    pub waits: u64,
    /// Rows deleted from `flow_history` (the instance's step history).
    pub history: u64,
}

/// Deletes every row **one aggregate** has in any flow table and reports what each table lost
/// (`0` everywhere for an aggregate the flow tables do not know). Calls the SQL function
/// `flow_erase_aggregate`; see the [crate-level docs](crate) for the exact coverage and what it
/// deliberately leaves alone (the events table, any consumer-owned `aggregate_snapshots` table —
/// snapshot-enabled deployments must also discard the snapshot via
/// `snapshot::discard_snapshot_in_transaction` before deleting `events` so ID reuse cannot
/// resurrect stale cached state —, the workflow instances that may carry the aggregate's data —
/// use [`erase_instance`] for those —, view rows, backups).
///
/// Pass your transaction as the executor (`&mut *tx`) to make the erasure atomic with the
/// deletion of the aggregate's events and anything else you erase there:
///
/// ```no_run
/// # async fn demo(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
/// let mut tx = pool.begin().await?;
/// // Snapshot-enabled deployments: discard_snapshot_in_transaction(&mut tx, "Customer", "c-42").await?;
/// sqlx::query("DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = $2")
///     .bind("Customer")
///     .bind("c-42")
///     .execute(&mut *tx)
///     .await?;
/// let erasure = postgres_es_flow::erase_aggregate(&mut *tx, "Customer", "c-42").await?;
/// assert_eq!(erasure.log, 2, "two flow_log copies erased");
/// tx.commit().await?;
/// # Ok(()) }
/// ```
pub async fn erase_aggregate<'e, E>(
    executor: E,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<AggregateErasure, FlowError>
where
    E: PgExecutor<'e>,
{
    let (log, waits, commands, deadlines, deadline_history): (i64, i64, i64, i64, i64) =
        sqlx::query_as(
            "SELECT log_rows, wait_rows, command_rows, deadline_rows, deadline_history_rows \
             FROM flow_erase_aggregate($1, $2)",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_one(executor)
        .await
        .map_err(FlowError::storage)?;
    Ok(AggregateErasure {
        log: count(log),
        waits: count(waits),
        commands: count(commands),
        deadlines: count(deadlines),
        deadline_history: count(deadline_history),
    })
}

/// Deletes the `flow_log` rows of one aggregate and returns how many it deleted (`0` for an
/// aggregate the log does not know). Calls the SQL function `flow_forget_aggregate`.
///
/// This erases the aggregate's rows in **every** flow table (the same coverage
/// as [`erase_aggregate`], whose `log` count this returns) — the historical name and
/// `flow_log`-row return kept so the capture trigger's hint and the
/// [`cqrs_es_flow::is_capture_conflict`] remedy stay stable. See [`erase_aggregate`] for the
/// full coverage and the [crate-level docs](crate) for the semantics; [`forget_aggregate`] is also
/// what makes an erased aggregate's id writable again (the capture conflict's remedy).
pub async fn forget_aggregate<'e, E>(
    executor: E,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<u64, FlowError>
where
    E: PgExecutor<'e>,
{
    Ok(erase_aggregate(executor, aggregate_type, aggregate_id)
        .await?
        .log)
}

/// Deletes **one workflow instance's** rows — the `flow_sagas` row (its state, initial state,
/// `wake` with the whole waking event, correlation id, last error), its `flow_waits` row and its
/// `flow_history` rows — and reports what each table lost (`sagas == 0` for an unknown id).
/// Calls the SQL function `flow_erase_instance`.
///
/// This is the instance-side half of an erasure: after [`erase_aggregate`], erase the instances
/// that carried the subject's data (this library cannot know which those are; see the
/// [crate-level docs](crate)). Erasing a live (ready/running/waiting) instance drops it mid-flight —
/// its claimed step loses its row (`ClaimLost`) and commands it already sent may still land.
/// Pass your transaction as the executor to make it atomic with the rest of the erasure.
pub async fn erase_instance<'e, E>(
    executor: E,
    instance_id: Uuid,
) -> Result<InstanceErasure, FlowError>
where
    E: PgExecutor<'e>,
{
    let (sagas, waits, history): (i64, i64, i64) =
        sqlx::query_as("SELECT saga_rows, wait_rows, history_rows FROM flow_erase_instance($1)")
            .bind(instance_id)
            .fetch_one(executor)
            .await
            .map_err(FlowError::storage)?;
    Ok(InstanceErasure {
        sagas: count(sagas),
        waits: count(waits),
        history: count(history),
    })
}

/// Redacts the subject attribution out of the `flow_log` rows whose metadata carries `value`
/// under `key` — across **every** aggregate type — and returns how many rows it redacted.
/// Calls the SQL function `flow_erase_event_metadata`.
///
/// The rows **stay**: `flow_log` is the subscriptions' delivery feed in `(tx, position)`
/// order, and deleting a row would leave the next event without its predecessor — the reader
/// parks the subscription on that gap. Redaction removes only `key` from each row's metadata
/// in place; the event's payload, its other metadata keys and the sequence all stay.
///
/// Event metadata is envelope data stored in the clear (only payloads are sealed), so a
/// subject's attribution in it survives even a complete crypto-shredding of the payloads:
/// [`erase_aggregate`] reaches one aggregate's rows, this reaches one subject's *attributed*
/// rows wherever they sit. The library does not interpret the key — it is your own
/// attribution convention (the `erase_aggregate` doc's "the aggregate id itself may be
/// personal data" applies to the value too, so match the pseudonymous id your events
/// actually stamp, and treat the argument with the same care).
///
/// Only redact rows your subscriptions have already delivered: pass your frozen checkpoint
/// target first and wait for the checkpoints to pass it (the same discipline
/// [`erase_aggregate`] needs), then call this — every matching row predates that target and
/// has been read.
///
/// ```no_run
/// # async fn demo(pool: sqlx::PgPool) -> Result<(), Box<dyn std::error::Error>> {
/// // "actor_sub" is the consumer's own metadata key; check the checkpoints first.
/// let redacted = postgres_es_flow::erase_event_metadata(&pool, "actor_sub", "s-42").await?;
/// assert!(redacted > 0, "the subject's attribution is gone, the rows remain");
/// # Ok(()) }
/// ```
pub async fn erase_event_metadata<'e, E>(
    executor: E,
    key: &str,
    value: &str,
) -> Result<u64, FlowError>
where
    E: PgExecutor<'e>,
{
    let redacted: i64 = sqlx::query_scalar("SELECT flow_erase_event_metadata($1, $2)")
        .bind(key)
        .bind(value)
        .fetch_one(executor)
        .await
        .map_err(FlowError::storage)?;
    Ok(count(redacted))
}

/// Tombstones an aggregate's `flow_log` rows in place (`payload` and `metadata` cleared to `{}`,
/// `erased = true`) up to `through_sequence` (or all rows if `None`), returning how many rows
/// were scrubbed. Calls `flow_tombstone_aggregate`.
///
/// Unlike [`erase_aggregate`], the sequence rows and `flow_commands` ledger stay in place. Use
/// this when the stream's sequence rows must remain so later log entries do not encounter a gap.
/// This scrubs only `flow_log`; it does not erase the canonical events or other flow-table copies.
pub async fn tombstone_aggregate<'e, E>(
    executor: E,
    aggregate_type: &str,
    aggregate_id: &str,
    through_sequence: Option<i64>,
) -> Result<u64, FlowError>
where
    E: PgExecutor<'e>,
{
    let tombstoned: i64 = sqlx::query_scalar("SELECT flow_tombstone_aggregate($1, $2, $3)")
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(through_sequence)
        .fetch_one(executor)
        .await
        .map_err(FlowError::storage)?;
    Ok(count(tombstoned))
}

impl PgFlowStore {
    /// [`erase_aggregate`] on this store's pool, in its own transaction. To make it atomic with
    /// the deletion of the aggregate's events, use the free function with your transaction.
    pub async fn erase_aggregate(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<AggregateErasure, FlowError> {
        erase_aggregate(&self.pool, aggregate_type, aggregate_id).await
    }

    /// [`forget_aggregate`] on this store's pool, in its own transaction. To make it atomic with
    /// the deletion of the aggregate's events, use the free function with your transaction.
    pub async fn forget_aggregate(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<u64, FlowError> {
        forget_aggregate(&self.pool, aggregate_type, aggregate_id).await
    }

    /// [`erase_instance`] on this store's pool, in its own transaction. To make it atomic with
    /// the rest of an erasure, use the free function with your transaction.
    pub async fn erase_instance(&self, instance_id: Uuid) -> Result<InstanceErasure, FlowError> {
        erase_instance(&self.pool, instance_id).await
    }

    /// [`erase_event_metadata`] on this store's pool, in its own transaction. To make it atomic
    /// with the rest of an erasure, use the free function with your transaction.
    pub async fn erase_event_metadata(&self, key: &str, value: &str) -> Result<u64, FlowError> {
        erase_event_metadata(&self.pool, key, value).await
    }

    /// [`tombstone_aggregate`] on this store's pool, in its own transaction. To make it atomic
    /// with a related event write, use the free function with your transaction.
    pub async fn tombstone_aggregate(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        through_sequence: Option<i64>,
    ) -> Result<u64, FlowError> {
        tombstone_aggregate(&self.pool, aggregate_type, aggregate_id, through_sequence).await
    }
}
