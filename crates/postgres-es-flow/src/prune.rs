//! Retention: pruning `flow_commands` and finished workflow instances on a schedule.
//!
//! Two tables grow forever without it:
//!
//! * **`flow_commands`** — the command ledger keeps one row per delivered command id, for as
//!   long as a redelivery could still be refused (`FLW01`). Once no delivery of the command can
//!   be retried any more, the row is dead weight (ids only, no payloads — but the aggregate id
//!   itself may be personal data). The worker's retries are bounded (backoff capped, attempts
//!   exhausted fail the step), so any age far above that window is safe; the default is 30 days.
//!   **The documented tradeoff:** a pruned id is forgotten — the same `(aggregate_type,
//!   aggregate_id, command_id)` can be accepted again. That is exactly what retention means for
//!   the ledger: after the retention window a redelivery is no longer distinguishable from a
//!   first delivery, so keep the age far above any retry window your deployment has.
//! * **`flow_sagas`** — finished instances (`completed`, `failed`, `cancelled`) and their
//!   `flow_history` rows keep the state and detail of every workflow that ever ran. [`prune`]
//!   removes those older than the audit-retention age (default 90 days, since their last change
//!   `updated_at`), together with their history and — defensively — any `flow_waits` row.
//!
//! There is no built-in scheduler on purpose: run [`prune`] from your job runner (cron,
//! Kubernetes CronJob, a Tokio task) — a daily cadence is ample at the default ages. Each batch
//! is **one SQL statement** (a ctid-bounded `DELETE`, migration 3's `flow_prune_commands_step` /
//! `flow_prune_finished_instances_step`), so a pass on a large table stays short and can be
//! interrupted between batches:
//!
//! * [`prune`] (on a pool) commits every batch on its own — progress is kept if the job dies
//!   mid-pass;
//! * [`prune_in_transaction`] runs every batch inside the caller's transaction — everything
//!   commits (or rolls back) together, so bound it with
//!   [`PruneOptions::with_max_batches`] (a pass inside a transaction is atomic, not resumable).
//!
//! A batch that deletes fewer rows than the batch size ends its job for this pass (fewer than
//! `batch_size` rows are left at the cutoff). Rows a concurrent transaction removed or renewed
//! first can make a batch come up short; the next scheduled pass picks up where it stopped.
//! Pruning a pruned database again is a no-op: the report is all zeros.
//!
//! # Why pruning cannot fight the Worker
//!
//! * **Finished instances are never claimed.** The due queue claims `ready`/`waiting` (due) and
//!   `running` (expired lease) rows only — `completed`/`failed`/`cancelled` rows are terminal
//!   and no claim, lease recovery or wait can touch them.
//! * **The prune locks its batch, so it cannot fight the operator either.** A `failed`
//!   instance is not terminal from the operator's point of view:
//!   [`Operation::Retry`](cqrs_es_flow::store::Operation::Retry) moves it back to `ready`, and
//!   `operate` takes `FOR UPDATE` on the instance row. The prune's batch
//!   SELECT therefore takes `FOR NO KEY UPDATE` on every candidate row (migration 4,
//!   `flow_prune_finished_instances_step`), held to the end of its transaction: a retry that
//!   committed before the pick is seen (`ready` is not selected), a retry that commits while
//!   the prune holds the lock re-runs the row through the WHERE clause (EvalPlanQual) and is
//!   skipped, and a retry that arrives after the pick waits for the row lock and then answers
//!   `NotFound` — the instance was finished the whole time and the operation id is never
//!   consumed. The batch is picked in `updated_at` order, so concurrent prune batches lock in
//!   the same order instead of deadlocking.
//! * **A wait row cannot reference a pruned instance.** A `flow_waits` row exists only while
//!   its instance is `waiting` (a wait) or `ready` with a timer (a hint); every path out of
//!   those states spends the row (the wake, the claim that runs the step, operator
//!   terminate/retry/advance/restart). An instance is therefore finished only *after* its wait
//!   row is gone — pruning deletes no wait row of a live instance, and the live matcher (which
//!   joins `flow_waits` to `flow_sagas` with a status guard) never touches finished rows. The
//!   prune's wait deletion is defensive only.
//! * **`flow_commands` past the age are not needed.** The ledger's lookup path tolerates an
//!   absent row: the capture trigger's `INSERT ... ON CONFLICT DO NOTHING` simply succeeds and
//!   the command is treated as new. Deleting a row cannot make a live delivery fail; it only
//!   lifts the dedupe protection from a *future* redelivery of that id (the tradeoff above).
//!
//! # Lineage
//!
//! Deleting a finished instance leaves any child instance's `parent_id`/`root_id` pointing at a
//! deleted id. These columns are informational (no foreign key), and the child keeps running;
//! operator tooling shows the dangling id. If your tooling joins on them, prune parents and
//! children in the same pass or accept the dangle. Likewise, a pruned instance's
//! `flow_history.operation_id` rows are gone, so an operator action id that referred to them is
//! no longer recognized as spent — but its instance is gone too (`NotFound`), so nothing can be
//! replayed through it.

use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use sqlx::{PgConnection, PgPool};

use crate::store::PgFlowStore;

fn storage(err: sqlx::Error) -> FlowError {
    FlowError::storage(err)
}

fn count(rows: i64) -> u64 {
    u64::try_from(rows).unwrap_or(0)
}

/// One batch of `flow_prune_commands_step` (migration 3) as executed
/// (`$1` cutoff, `$2` batch size).
const PRUNE_COMMANDS_STEP: &str = "SELECT flow_prune_commands_step($1, $2)";
/// One batch of `flow_prune_finished_instances_step` (migration 4; originally migration 3) as
/// executed (`$1` cutoff, `$2` batch size).
const PRUNE_FINISHED_STEP: &str = "SELECT instance_rows, wait_rows, history_rows \
     FROM flow_prune_finished_instances_step($1, $2)";

/// What [`prune`] removes, and how much at a time. Start from [`PruneOptions::default`] and
/// change fields directly or with the `with_*` setters. `#[non_exhaustive]`: new options can be
/// added without a semver break.
///
/// Ages are measured against the wall clock at the time of the call (`Utc::now()`) — pruning is
/// an offline job, not worker-path code, so the worker clock does not apply. A duration so large
/// that `now - age` overflows `DateTime<Utc>` keeps that job off.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PruneOptions {
    /// Delete `flow_commands` rows recorded at least this long ago; `None` keeps the ledger
    /// forever. Default: 30 days — far longer than any command's retry window (the worker's
    /// retry backoff is capped and a step's attempts are bounded), so a pruned id can only be
    /// re-sent when no redelivery could still be in flight. See the [crate-level docs](crate) for the
    /// tradeoff.
    pub commands_older_than: Option<chrono::Duration>,
    /// Delete finished instances (`completed`, `failed`, `cancelled`) whose `updated_at` is at
    /// least this old, with their `flow_history` rows and any `flow_waits` row; `None` keeps
    /// finished instances forever. Default: 90 days of audit retention.
    pub finished_after: Option<chrono::Duration>,
    /// Rows deleted per batch statement. Default: 1,000. Raise it when a pass is dominated by
    /// round trips; lower it when single batches must stay quick.
    pub batch_size: u32,
    /// Maximum number of batch statements in one [`prune`] call, counted across both jobs;
    /// `None` (default) runs until both jobs are done for the configured ages. Use it to bound
    /// [`prune_in_transaction`] (atomic, not resumable) or to shave a pass into slices.
    pub max_batches: Option<u32>,
}

impl Default for PruneOptions {
    fn default() -> Self {
        Self {
            commands_older_than: Some(chrono::Duration::days(30)),
            finished_after: Some(chrono::Duration::days(90)),
            batch_size: 1_000,
            max_batches: None,
        }
    }
}

impl PruneOptions {
    /// Sets [`commands_older_than`](Self::commands_older_than) (`None` keeps the ledger).
    pub fn with_commands_older_than(mut self, age: Option<chrono::Duration>) -> Self {
        self.commands_older_than = age;
        self
    }

    /// Sets [`finished_after`](Self::finished_after) (`None` keeps finished instances).
    pub fn with_finished_after(mut self, age: Option<chrono::Duration>) -> Self {
        self.finished_after = age;
        self
    }

    /// Sets [`batch_size`](Self::batch_size).
    pub fn with_batch_size(mut self, batch_size: u32) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Sets [`max_batches`](Self::max_batches) (`None` runs until done).
    pub fn with_max_batches(mut self, max_batches: Option<u32>) -> Self {
        self.max_batches = max_batches;
        self
    }
}

/// What one [`prune`] call removed. Every counter is bounded by what the call actually did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruneReport {
    /// `flow_commands` rows deleted.
    pub commands: u64,
    /// Finished instances deleted (`flow_sagas` rows).
    pub instances: u64,
    /// `flow_waits` rows deleted with those instances (defensive: finished instances carry
    /// none — see the [crate-level docs](crate)).
    pub waits: u64,
    /// `flow_history` rows deleted (the instances' step history).
    pub history: u64,
    /// Batch statements executed.
    pub batches: u64,
    /// `true` when both jobs ran to the end of what qualified; `false` when
    /// [`PruneOptions::max_batches`] stopped the call early — call again to continue (a call
    /// with nothing left to do returns all zeros and `complete = true`).
    pub complete: bool,
}

impl PruneReport {
    /// An empty report whose jobs did nothing and are done. `prune`'s own empty pass executes
    /// one indexed batch statement per enabled job (cheap) and returns these zero counts with
    /// `complete = true`.
    pub fn done() -> Self {
        Self {
            commands: 0,
            instances: 0,
            waits: 0,
            history: 0,
            batches: 0,
            complete: true,
        }
    }
}

/// Runs one pruning pass on the pool: every batch statement commits on its own, so a pass that
/// is interrupted keeps its finished batches. See the [crate-level docs](crate) for what is pruned,
/// the batching semantics and why it cannot fight the Worker. Schedules itself nowhere: call it
/// from your job runner.
///
/// # Errors
///
/// [`FlowError::Invalid`] for a [`PruneOptions::batch_size`] of `0`,
/// [`FlowError::Storage`] for a database failure (the current batch's statement failed; earlier
/// batches stay committed).
pub async fn prune(pool: &PgPool, options: &PruneOptions) -> Result<PruneReport, FlowError> {
    let now = Utc::now();
    let batch = i64::from(batch_size(options)?);
    let mut budget = budget(options);
    let mut report = PruneReport::done();

    if let Some(cutoff) = cutoff(now, options.commands_older_than) {
        // Full batches until a short one (or the budget) ends the job. A short batch means
        // fewer than `batch_size` rows qualify at the cutoff — the table is done for this pass.
        // Stopping at the budget leaves `complete = false`: the last batch was full (or none
        // ran), so qualifying rows may remain and the caller should run the pass again.
        loop {
            if !take(&mut budget) {
                report.complete = false;
                break;
            }
            let removed: i64 = sqlx::query_scalar(PRUNE_COMMANDS_STEP)
                .bind(cutoff)
                .bind(batch)
                .fetch_one(pool)
                .await
                .map_err(storage)?;
            report.batches += 1;
            report.commands += count(removed);
            if count(removed) < u64::from(options.batch_size) {
                break;
            }
        }
    }
    if let Some(cutoff) = cutoff(now, options.finished_after) {
        loop {
            if !take(&mut budget) {
                report.complete = false;
                break;
            }
            let (instances, waits, history): (i64, i64, i64) = sqlx::query_as(PRUNE_FINISHED_STEP)
                .bind(cutoff)
                .bind(batch)
                .fetch_one(pool)
                .await
                .map_err(storage)?;
            report.batches += 1;
            report.instances += count(instances);
            report.waits += count(waits);
            report.history += count(history);
            if count(instances) < u64::from(options.batch_size) {
                break;
            }
        }
    }

    Ok(report)
}

/// Runs one pruning pass inside the caller's transaction: every batch statement joins the
/// transaction, so the whole pass commits (or rolls back) together. Bound it with
/// [`PruneOptions::with_max_batches`] — a pass inside a transaction is atomic, not resumable.
/// See [`prune`] for everything else.
pub async fn prune_in_transaction(
    conn: &mut PgConnection,
    options: &PruneOptions,
) -> Result<PruneReport, FlowError> {
    let now = Utc::now();
    let batch = i64::from(batch_size(options)?);
    let mut budget = budget(options);
    let mut report = PruneReport::done();

    if let Some(cutoff) = cutoff(now, options.commands_older_than) {
        loop {
            if !take(&mut budget) {
                report.complete = false;
                break;
            }
            let removed: i64 = sqlx::query_scalar(PRUNE_COMMANDS_STEP)
                .bind(cutoff)
                .bind(batch)
                .fetch_one(&mut *conn)
                .await
                .map_err(storage)?;
            report.batches += 1;
            report.commands += count(removed);
            if count(removed) < u64::from(options.batch_size) {
                break;
            }
        }
    }
    if let Some(cutoff) = cutoff(now, options.finished_after) {
        loop {
            if !take(&mut budget) {
                report.complete = false;
                break;
            }
            let (instances, waits, history): (i64, i64, i64) = sqlx::query_as(PRUNE_FINISHED_STEP)
                .bind(cutoff)
                .bind(batch)
                .fetch_one(&mut *conn)
                .await
                .map_err(storage)?;
            report.batches += 1;
            report.instances += count(instances);
            report.waits += count(waits);
            report.history += count(history);
            if count(instances) < u64::from(options.batch_size) {
                break;
            }
        }
    }

    Ok(report)
}

/// Validates the batch size (`0` would loop forever: a batch that deletes nothing never ends).
fn batch_size(options: &PruneOptions) -> Result<u32, FlowError> {
    if options.batch_size == 0 {
        return Err(FlowError::Invalid(
            "prune batch_size must be at least 1".to_owned(),
        ));
    }
    Ok(options.batch_size)
}

/// `now - age`, or `None` when the age overflows the clock (the job stays off).
fn cutoff(now: DateTime<Utc>, age: Option<chrono::Duration>) -> Option<DateTime<Utc>> {
    age.and_then(|age| now.checked_sub_signed(age))
}

/// The batch budget as a mutable counter (`None` = unlimited).
fn budget(options: &PruneOptions) -> Option<u64> {
    options.max_batches.map(u64::from)
}

/// Takes one batch from the budget; `false` when it is exhausted.
fn take(budget: &mut Option<u64>) -> bool {
    match budget {
        Some(0) => false,
        Some(n) => {
            *n -= 1;
            true
        }
        None => true,
    }
}

impl PgFlowStore {
    /// [`prune`] on this store's pool.
    pub async fn prune(&self, options: &PruneOptions) -> Result<PruneReport, FlowError> {
        prune(&self.pool, options).await
    }
}
