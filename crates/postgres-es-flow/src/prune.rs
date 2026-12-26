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
//! is **one SQL statement** (a call to `flow_prune_commands_step` or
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
//!   SELECT takes `FOR NO KEY UPDATE` on each candidate until the transaction ends. The prune
//!   skips rows that a retry has already made ready. If the prune waits for the retry's lock,
//!   Postgres rechecks the WHERE clause after the retry commits and skips the row. If the
//!   prune locks first, the retry waits for the row lock and then answers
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

/// One batch of `flow_prune_commands_step` (`$1` cutoff, `$2` batch size).
const PRUNE_COMMANDS_STEP: &str = "SELECT flow_prune_commands_step($1, $2)";
/// One batch of `flow_prune_finished_instances_step` (`$1` cutoff, `$2` batch size).
const PRUNE_FINISHED_STEP: &str = "SELECT instance_rows, wait_rows, history_rows \
     FROM flow_prune_finished_instances_step($1, $2)";

/// What [`prune`] removes, and how much at a time. Start from [`PruneOptions::default`] and
/// change fields directly or with the `with_*` setters. `#[non_exhaustive]`: new options can be
/// added without a semver break.
///
/// Ages are measured against the wall clock at the time of the call (`Utc::now()`) — pruning is
/// an offline job, not worker-path code, so the worker clock does not apply.
/// Both ages must be non-negative. A duration so large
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
    /// An empty report with no batch statements executed.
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

/// Eligible rows at one snapshot, before applying batch limits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrunePreview {
    /// Eligible command ledger entries.
    pub commands: u64,
    /// Eligible terminal workflows.
    pub instances: u64,
    /// Wait rows belonging to those workflows.
    pub waits: u64,
    /// History rows belonging to those workflows.
    pub history: u64,
}

struct Cutoffs {
    commands: Option<DateTime<Utc>>,
    finished: Option<DateTime<Utc>>,
}

impl Cutoffs {
    fn new(options: &PruneOptions) -> Result<Self, FlowError> {
        if options.batch_size == 0 {
            return Err(FlowError::Invalid(
                "prune batch_size must be at least 1".into(),
            ));
        }
        let now = Utc::now();
        let cutoff = |age: Option<chrono::Duration>| {
            if age.is_some_and(|age| age < chrono::Duration::zero()) {
                return Err(FlowError::Invalid("prune ages must be non-negative".into()));
            }
            Ok(age.and_then(|age| now.checked_sub_signed(age)))
        };
        Ok(Self {
            commands: cutoff(options.commands_older_than)?,
            finished: cutoff(options.finished_after)?,
        })
    }
}

/// Count all eligible rows in one read-only statement on a pool or transaction.
/// Batch limits are ignored. Concurrent changes may affect a later pruning pass.
pub async fn preview_prune<'a>(
    db: impl sqlx::PgExecutor<'a>,
    options: &PruneOptions,
) -> Result<PrunePreview, FlowError> {
    let limits = Cutoffs::new(options)?;
    let (commands, instances, waits, history): (i64, i64, i64, i64) = sqlx::query_as(
        "WITH finished AS (
            SELECT id FROM flow_sagas
            WHERE status IN ('completed','failed','cancelled') AND updated_at <= $2
         )
         SELECT (SELECT count(*) FROM flow_commands WHERE recorded_at < $1),
                (SELECT count(*) FROM finished),
                (SELECT count(*) FROM flow_waits w JOIN finished f ON w.instance_id = f.id),
                (SELECT count(*) FROM flow_history h JOIN finished f ON h.subject_id = f.id)",
    )
    .bind(limits.commands)
    .bind(limits.finished)
    .fetch_one(db)
    .await
    .map_err(storage)?;
    Ok(PrunePreview {
        commands: count(commands),
        instances: count(instances),
        waits: count(waits),
        history: count(history),
    })
}

/// Run a pass with independent autocommit batches. Negative ages and zero batch
/// sizes return [`FlowError::Invalid`] before any batch runs.
pub async fn prune(pool: &PgPool, options: &PruneOptions) -> Result<PruneReport, FlowError> {
    let limits = Cutoffs::new(options)?;
    let mut conn = pool.acquire().await.map_err(storage)?;
    run_pass(&mut conn, options, limits).await
}

/// Run the same pass inside the caller's transaction. All batches commit or roll back together.
pub async fn prune_in_transaction(
    conn: &mut PgConnection,
    options: &PruneOptions,
) -> Result<PruneReport, FlowError> {
    run_pass(conn, options, Cutoffs::new(options)?).await
}

async fn run_pass(
    conn: &mut PgConnection,
    options: &PruneOptions,
    limits: Cutoffs,
) -> Result<PruneReport, FlowError> {
    let mut report = PruneReport::done();
    let batch = i64::from(options.batch_size);
    let budget = options.max_batches.map(u64::from);
    if let Some(cutoff) = limits.commands {
        // A bounded pass must not spend its only delete statement on an empty ledger.
        let mut pending = budget.is_none()
            || sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM flow_commands WHERE recorded_at < $1)",
            )
            .bind(cutoff)
            .fetch_one(&mut *conn)
            .await
            .map_err(storage)?;
        while pending {
            if budget == Some(report.batches) {
                report.complete = false;
                return Ok(report);
            }
            let removed: i64 = sqlx::query_scalar(PRUNE_COMMANDS_STEP)
                .bind(cutoff)
                .bind(batch)
                .fetch_one(&mut *conn)
                .await
                .map_err(storage)?;
            report.batches += 1;
            report.commands += count(removed);
            pending = removed == batch;
        }
    }
    if let Some(cutoff) = limits.finished {
        loop {
            if budget == Some(report.batches) {
                report.complete = sqlx::query_scalar(
                    "SELECT NOT EXISTS(SELECT FROM flow_sagas
                     WHERE status IN ('completed','failed','cancelled') AND updated_at <= $1)",
                )
                .bind(cutoff)
                .fetch_one(&mut *conn)
                .await
                .map_err(storage)?;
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
            if instances < batch {
                break;
            }
        }
    }
    Ok(report)
}

impl PgFlowStore {
    /// [`preview_prune`] on this store's pool.
    pub async fn preview_prune(&self, options: &PruneOptions) -> Result<PrunePreview, FlowError> {
        preview_prune(&self.pool, options).await
    }

    /// [`prune`] on this store's pool.
    pub async fn prune(&self, options: &PruneOptions) -> Result<PruneReport, FlowError> {
        prune(&self.pool, options).await
    }
}
