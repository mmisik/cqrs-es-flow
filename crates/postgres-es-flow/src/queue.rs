//! The due queue: claiming workflow steps, wait expiries and deadline deliveries, and fenced
//! completion.
//!
//! Clock: with `PgFlowStoreOptions::use_runtime_clock` every comparison and stamp uses the
//! worker's `now`; otherwise the database's `clock_timestamp()` is read once per call and
//! bound as a parameter (a volatile function in the predicate would defeat the partial
//! indexes). Retry times and owner reschedules carry the worker clock either way.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use cqrs_es_flow::log::{LogEvent, LogPosition};
use cqrs_es_flow::store::{
    Claim, DeadlineRecord, DeadlineStatus, DeliveredOutcome, DeliveryRecord, DueItem, DueRoutes,
    InstanceMeta, NextRun, StepRecord, WorkflowRecord, WorkflowStatus,
};
use cqrs_es_flow::workflow::{AwaitSpec, Wake};
use serde_json::{Value, json};
use sqlx::postgres::PgRow;
use sqlx::{Connection, PgConnection, Row};
use uuid::Uuid;

use crate::store::PgFlowStore;
use crate::subscription::ensure_checkpoint;
use crate::writes::{history, wake_matching};

/// The checkpoint name of the built-in wait matcher (`worker::WAITS_SUBSCRIPTION`).
const WAITS_SUBSCRIPTION: &str = cqrs_es_flow::worker::WAITS_SUBSCRIPTION;

fn storage(err: sqlx::Error) -> FlowError {
    FlowError::storage(err)
}

/// A variant of a non-exhaustive store type that this version of the backend does not know.
/// Nothing has been written when this is returned (the transaction rolls back).
fn unsupported(what: &str) -> FlowError {
    FlowError::Invalid(format!(
        "{what} is not supported by this version of postgres-es-flow"
    ))
}

/// Columns of `flow_sagas` that [`meta_from_row`] reads: the envelope, no state, no wake.
pub(crate) const SAGA_META_COLUMNS: &str = "id, saga, step, status, compensating, attempts, \
     transitions, polls, run_at, correlation_id, parent_id, root_id, last_error, created_at, \
     updated_at";

/// Columns of `flow_sagas` that [`saga_from_row`] reads.
pub(crate) const SAGA_COLUMNS: &str = "id, saga, step, state, status, compensating, attempts, \
     transitions, polls, run_at, correlation_id, parent_id, root_id, last_error, created_at, \
     updated_at, wake";

/// Columns of `flow_deadlines` that [`deadline_from_row`] reads.
pub(crate) const DEADLINE_COLUMNS: &str = "id, kind, owner_type, owner_id, slot, generation, \
     round, due_at, payload, status, attempts, last_error";

fn to_u32(v: i32) -> u32 {
    u32::try_from(v).unwrap_or(0)
}

/// The envelope of the instance in `row` (columns [`SAGA_META_COLUMNS`]).
pub(crate) fn meta_from_row(row: &PgRow) -> Result<InstanceMeta, FlowError> {
    let status: String = row.try_get("status").map_err(storage)?;
    let status = WorkflowStatus::parse(&status)
        .ok_or_else(|| FlowError::Invalid(format!("unknown saga status `{status}`")))?;
    let transitions: i64 = row.try_get("transitions").map_err(storage)?;
    let attempts: i32 = row.try_get("attempts").map_err(storage)?;
    Ok(InstanceMeta::new(
        row.try_get("id").map_err(storage)?,
        row.try_get::<String, _>("saga").map_err(storage)?,
        row.try_get::<String, _>("step").map_err(storage)?,
        status,
        row.try_get("created_at").map_err(storage)?,
    )
    .with_compensating(row.try_get("compensating").map_err(storage)?)
    .with_attempts(to_u32(attempts))
    .with_transitions(u64::try_from(transitions).unwrap_or(0))
    .with_polls(to_u32(row.try_get("polls").map_err(storage)?))
    .with_run_at(row.try_get("run_at").map_err(storage)?)
    .with_correlation_id(row.try_get("correlation_id").map_err(storage)?)
    .with_parent_id(row.try_get("parent_id").map_err(storage)?)
    .with_root_id(row.try_get("root_id").map_err(storage)?)
    .with_last_error(row.try_get("last_error").map_err(storage)?)
    .with_updated_at(row.try_get("updated_at").map_err(storage)?))
}

pub(crate) fn workflow_from_row(row: &PgRow) -> Result<(WorkflowRecord, Wake), FlowError> {
    let meta = meta_from_row(row)?;
    let wake: Value = row.try_get("wake").map_err(storage)?;
    let record = WorkflowRecord::new(meta, row.try_get("state").map_err(storage)?);
    Ok((record, serde_json::from_value(wake)?))
}

pub(crate) fn deadline_from_row(row: &PgRow) -> Result<DeadlineRecord, FlowError> {
    let status: String = row.try_get("status").map_err(storage)?;
    let status = DeadlineStatus::parse(&status)
        .ok_or_else(|| FlowError::Invalid(format!("unknown deadline status `{status}`")))?;
    let generation: i64 = row.try_get("generation").map_err(storage)?;
    let attempts: i32 = row.try_get("attempts").map_err(storage)?;
    let round: i32 = row.try_get("round").map_err(storage)?;
    Ok(DeadlineRecord::new(
        row.try_get("id").map_err(storage)?,
        cqrs_es_flow::deadline::RawDeadlineKey {
            kind: row.try_get("kind").map_err(storage)?,
            owner_type: row.try_get("owner_type").map_err(storage)?,
            owner_id: row.try_get("owner_id").map_err(storage)?,
            slot: row.try_get("slot").map_err(storage)?,
        },
        u64::try_from(generation).unwrap_or(0),
        row.try_get("due_at").map_err(storage)?,
        row.try_get("payload").map_err(storage)?,
    )
    .with_round(to_u32(round))
    .with_status(status)
    .with_attempts(to_u32(attempts))
    .with_last_error(row.try_get("last_error").map_err(storage)?))
}

/// "Now" for this call: the worker's, or the database's.
pub(crate) async fn clock_now(
    store: &PgFlowStore,
    conn: &mut PgConnection,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>, FlowError> {
    if store.options.use_worker_clock {
        return Ok(now);
    }
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(conn)
        .await
        .map_err(storage)
}

fn add(now: DateTime<Utc>, by: Duration) -> DateTime<Utc> {
    chrono::Duration::from_std(by)
        .ok()
        .and_then(|d| now.checked_add_signed(d))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn parse_tx(tx: &str) -> Result<u64, FlowError> {
    tx.parse()
        .map_err(|_| FlowError::Invalid(format!("bad xid8 `{tx}`")))
}

fn position_of(tx: &str, position: i64) -> Result<LogPosition, FlowError> {
    Ok(LogPosition::new(parse_tx(tx)?, position))
}

/// Picks the due rows and locks them. Each branch uses its own partial index; `$1` is now,
/// `$2` the limit, `$3` the workflow names and `$4` the deadline kinds that may be claimed
/// (`NULL`: any, see `DueRoutes`). The route filters are checked on the rows the partial index
/// yields, so an item no worker routes to is skipped, never locked or counted. Columns: kind
/// (`'workflow'` or `'deadline'`, decoded by [`Chosen`]), id, status.
pub(crate) const CHOOSE_SQL: &str = "
WITH saga_due AS MATERIALIZED (
    SELECT 'workflow' AS kind, s.id, s.status, s.run_at AS at FROM flow_sagas s
     WHERE s.status IN ('ready', 'waiting') AND s.run_at <= $1
       AND ($3::text[] IS NULL OR s.saga = ANY ($3::text[]))
     ORDER BY s.run_at LIMIT $2 FOR UPDATE OF s SKIP LOCKED
), saga_lease AS MATERIALIZED (
    SELECT 'workflow' AS kind, s.id, s.status, s.claimed_until AS at FROM flow_sagas s
     WHERE s.status = 'running' AND s.claimed_until <= $1
       AND ($3::text[] IS NULL OR s.saga = ANY ($3::text[]))
     ORDER BY s.claimed_until LIMIT $2 FOR UPDATE OF s SKIP LOCKED
), deadline_due AS MATERIALIZED (
    SELECT 'deadline' AS kind, d.id, d.status, d.run_at AS at FROM flow_deadlines d
     WHERE d.status = 'scheduled' AND d.run_at <= $1
       AND ($4::text[] IS NULL OR d.kind = ANY ($4::text[]))
     ORDER BY d.run_at LIMIT $2 FOR UPDATE OF d SKIP LOCKED
), deadline_lease AS MATERIALIZED (
    SELECT 'deadline' AS kind, d.id, d.status, d.claimed_until AS at FROM flow_deadlines d
     WHERE d.status = 'delivering' AND d.claimed_until <= $1
       AND ($4::text[] IS NULL OR d.kind = ANY ($4::text[]))
     ORDER BY d.claimed_until LIMIT $2 FOR UPDATE OF d SKIP LOCKED
)
SELECT due.kind, due.id, due.status FROM (
    SELECT * FROM saga_due UNION ALL SELECT * FROM saga_lease
    UNION ALL SELECT * FROM deadline_due UNION ALL SELECT * FROM deadline_lease
) due
ORDER BY due.at, due.id
LIMIT $2";

/// A row picked by [`CHOOSE_SQL`], decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Chosen {
    /// A workflow instance; `expired_wait` when it was waiting (its wait's `until` passed).
    Workflow { id: Uuid, expired_wait: bool },
    /// A deadline delivery.
    Deadline { id: Uuid },
}

impl Chosen {
    fn from_row(row: &PgRow) -> Result<Self, FlowError> {
        let kind: &str = row.try_get("kind").map_err(storage)?;
        let id: Uuid = row.try_get("id").map_err(storage)?;
        match kind {
            "workflow" => {
                let status: &str = row.try_get("status").map_err(storage)?;
                Ok(Self::Workflow {
                    id,
                    expired_wait: status == "waiting",
                })
            }
            "deadline" => Ok(Self::Deadline { id }),
            other => Err(FlowError::Invalid(format!(
                "claim_due: unknown item kind `{other}`"
            ))),
        }
    }
}

pub(crate) async fn claim_due(
    store: &PgFlowStore,
    now: DateTime<Utc>,
    limit: usize,
    lease: Duration,
    routes: &DueRoutes,
) -> Result<Vec<DueItem>, FlowError> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut conn = store.worker_connection().await?;
    let mut tx = conn.begin().await.map_err(storage)?;
    // The same gate as `begin_subscription`'s: no step or delivery runs on a logically restored
    // database until its ids are rebased (a step would act on pre-rebase state, with side
    // effects outside the database).
    if crate::restore::restore_pending(&mut tx).await? {
        return Err(FlowError::Invalid(
            crate::restore::RESTORE_PENDING.to_owned(),
        ));
    }
    let now = clock_now(store, &mut tx, now).await?;
    let chosen = sqlx::query(CHOOSE_SQL)
        .bind(now)
        .bind(limit)
        .bind(routes.workflows())
        .bind(routes.deadline_kinds())
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?
        .iter()
        .map(Chosen::from_row)
        .collect::<Result<Vec<_>, _>>()?;
    if chosen.is_empty() {
        tx.commit().await.map_err(storage)?;
        return Ok(Vec::new());
    }
    let until = add(now, lease);
    let mut workflow_ids = Vec::new();
    let mut expired_waits = Vec::new();
    let mut deadline_ids = Vec::new();
    for item in &chosen {
        match *item {
            Chosen::Workflow { id, expired_wait } => {
                workflow_ids.push(id);
                if expired_wait {
                    expired_waits.push(id);
                }
            }
            Chosen::Deadline { id } => deadline_ids.push(id),
        }
    }

    // Claimed rows, keyed by id, turned into `DueItem`s in the chosen order below.
    let mut claimed: HashMap<(bool, Uuid), DueItem> = HashMap::with_capacity(chosen.len());
    if !workflow_ids.is_empty() {
        // A wake-up hint is spent once its instance is claimed: the step looks at the state
        // anyway. (A wait that expired is deleted below, with the rest.)
        sqlx::query("DELETE FROM flow_waits WHERE instance_id = ANY ($1) AND kind = 'hint'")
            .bind(&workflow_ids)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        if !expired_waits.is_empty() {
            sqlx::query("DELETE FROM flow_waits WHERE instance_id = ANY ($1)")
                .bind(&expired_waits)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            // An expired wait starts a new transition: it takes a fresh boundary below.
            sqlx::query(
                "UPDATE flow_sagas SET wake = $2, claim_snapshot = NULL
                  WHERE id = ANY ($1)",
            )
            .bind(&expired_waits)
            .bind(serde_json::to_value(Wake::WaitExpired)?)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        }
        let rows = sqlx::query(&format!(
            "UPDATE flow_sagas
                SET status = 'running', attempts = attempts + 1, claim_token = gen_random_uuid(),
                    claimed_until = $2, updated_at = $3,
                    claim_snapshot = COALESCE(claim_snapshot, pg_current_snapshot())
              WHERE id = ANY ($1)
              RETURNING {SAGA_COLUMNS}, claim_token"
        ))
        .bind(&workflow_ids)
        .bind(until)
        .bind(now)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        for row in &rows {
            let (record, wake) = workflow_from_row(row)?;
            let token: Uuid = row.try_get("claim_token").map_err(storage)?;
            let claim = Claim::new(record.meta.id, token, record.meta.attempts);
            claimed.insert((false, claim.id), DueItem::workflow(claim, record, wake));
        }
    }
    if !deadline_ids.is_empty() {
        let rows = sqlx::query(&format!(
            "UPDATE flow_deadlines
                SET status = 'delivering', attempts = attempts + 1, claim_token = gen_random_uuid(),
                    claimed_until = $2, updated_at = $3
              WHERE id = ANY ($1)
              RETURNING {DEADLINE_COLUMNS}, claim_token"
        ))
        .bind(&deadline_ids)
        .bind(until)
        .bind(now)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        for row in &rows {
            let token: Uuid = row.try_get("claim_token").map_err(storage)?;
            let record = deadline_from_row(row)?;
            let claim = Claim::new(record.id, token, record.attempts);
            claimed.insert((true, claim.id), DueItem::deadline(claim, record));
        }
    }
    tx.commit().await.map_err(storage)?;

    // In the chosen order (due time, then id).
    Ok(chosen
        .iter()
        .filter_map(|item| match *item {
            Chosen::Workflow { id, .. } => claimed.remove(&(false, id)),
            Chosen::Deadline { id } => claimed.remove(&(true, id)),
        })
        .collect())
}

pub(crate) async fn finish_step(
    store: &PgFlowStore,
    claim: Claim,
    record: StepRecord,
    now: DateTime<Utc>,
) -> Result<(), FlowError> {
    let mut tx = store.pool.begin().await.map_err(storage)?;
    // Lock order is always waits-checkpoint, then instance row (the wait matcher does the
    // same), so arming a wait cannot deadlock with it.
    let arming = matches!(
        record,
        StepRecord::Advanced {
            next: NextRun::Wait { .. }
                | NextRun::At {
                    wake_on: Some(_),
                    ..
                },
            ..
        }
    );
    let mut matched_to = LogPosition::START;
    if arming {
        matched_to = lock_waits_checkpoint(&mut tx).await?;
    }
    let row = sqlx::query(
        "SELECT status, claim_token, saga, step, transitions, claim_snapshot::text AS snap,
                state, compensating, polls, clock_timestamp() AS db_now
           FROM flow_sagas WHERE id = $1 FOR UPDATE",
    )
    .bind(claim.id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(storage)?;
    let Some(row) = row else {
        return Err(FlowError::ClaimLost);
    };
    let status: String = row.try_get("status").map_err(storage)?;
    let token: Option<Uuid> = row.try_get("claim_token").map_err(storage)?;
    if status != "running" || token != Some(claim.token) {
        return Err(FlowError::ClaimLost);
    }
    let from_step: String = row.try_get("step").map_err(storage)?;
    let db_now: DateTime<Utc> = row.try_get("db_now").map_err(storage)?;
    let t = if store.options.use_worker_clock {
        now
    } else {
        db_now
    };
    let id = claim.id;

    match record {
        StepRecord::Advanced {
            step,
            state,
            compensating,
            next,
            ..
        } => {
            let advance = Advance {
                step,
                state,
                compensating,
                next,
            };
            advance_step(&mut tx, &row, id, &from_step, advance, matched_to, t).await?;
        }
        StepRecord::Completed => {
            sqlx::query(
                "UPDATE flow_sagas
                    SET status = 'completed', run_at = NULL, transitions = transitions + 1,
                        attempts = 0, last_error = NULL, claim_token = NULL,
                        claimed_until = NULL, updated_at = $2,
                        claim_snapshot = NULL
                  WHERE id = $1",
            )
            .bind(id)
            .bind(t)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            history(
                &mut tx,
                t,
                id,
                "step.completed",
                Some(&from_step),
                Value::Null,
            )
            .await?;
        }
        StepRecord::Failed { error, .. } => {
            sqlx::query(
                "UPDATE flow_sagas
                    SET status = 'failed', run_at = NULL, last_error = $2, claim_token = NULL,
                        claimed_until = NULL, updated_at = $3
                  WHERE id = $1",
            )
            .bind(id)
            .bind(&error)
            .bind(t)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            history(
                &mut tx,
                t,
                id,
                "step.failed",
                Some(&from_step),
                json!({ "error": error, "attempt": claim.attempt }),
            )
            .await?;
        }
        StepRecord::Retry { error, run_at, .. } => {
            sqlx::query(
                "UPDATE flow_sagas
                    SET status = 'ready', run_at = $2, last_error = $3, claim_token = NULL,
                        claimed_until = NULL, updated_at = $4
                  WHERE id = $1",
            )
            .bind(id)
            .bind(run_at)
            .bind(&error)
            .bind(t)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            history(
                &mut tx,
                t,
                id,
                "step.retry",
                Some(&from_step),
                json!({ "error": error, "attempt": claim.attempt, "run_at": run_at }),
            )
            .await?;
        }
        _ => return Err(unsupported("this step record")),
    }
    tx.commit().await.map_err(storage)
}

struct Advance {
    step: String,
    state: Value,
    compensating: bool,
    next: NextRun,
}

struct Schedule {
    kind: &'static str,
    status: &'static str,
    run_at: Option<DateTime<Utc>>,
    wake: Wake,
    arm: Option<(AwaitSpec, ArmKind)>,
}

async fn advance_step(
    conn: &mut PgConnection,
    row: &PgRow,
    id: Uuid,
    from_step: &str,
    advance: Advance,
    matched_to: LogPosition,
    now: DateTime<Utc>,
) -> Result<(), FlowError> {
    let Advance {
        step,
        state,
        compensating,
        next,
    } = advance;
    let snapshot: Option<String> = row.try_get("snap").map_err(storage)?;
    // A poll round: a timer back into the same step with nothing changed. It writes no
    // history; `polls` counts it.
    let old_state: Value = row.try_get("state").map_err(storage)?;
    let old_compensating: bool = row.try_get("compensating").map_err(storage)?;
    let polls: i32 = row.try_get("polls").map_err(storage)?;
    let quiet = matches!(next, NextRun::At { .. })
        && from_step == step
        && old_compensating == compensating
        && old_state == state;
    let polls = if quiet { polls.saturating_add(1) } else { 0 };
    let schedule = match next {
        NextRun::Remote {
            command, check_at, ..
        } => {
            let transition: i64 = row.try_get("transitions").map_err(storage)?;
            crate::shards::messages::enqueue(
                conn,
                id,
                transition,
                row.try_get("saga").map_err(storage)?,
                from_step,
                *command,
            )
            .await?;
            Schedule {
                kind: "remote",
                status: "ready",
                run_at: Some(check_at),
                wake: Wake::Timer,
                arm: None,
            }
        }
        NextRun::Now => Schedule {
            kind: "now",
            status: "ready",
            run_at: Some(now),
            wake: Wake::Continued,
            arm: None,
        },
        NextRun::At { at, wake_on, .. } => Schedule {
            kind: "timer",
            status: "ready",
            run_at: Some(at),
            wake: Wake::Timer,
            arm: wake_on.map(|on| (on, ArmKind::Hint)),
        },
        NextRun::Wait { on, until, .. } => Schedule {
            kind: "wait",
            status: "waiting",
            run_at: until,
            wake: Wake::WaitExpired,
            arm: Some((on, ArmKind::Wait)),
        },
        _ => return Err(unsupported("this next-run kind")),
    };
    let transitions: i64 = sqlx::query(
        "UPDATE flow_sagas
                    SET step = $2, state = $3, compensating = $4, status = $5, run_at = $6,
                        wake = $7, transitions = transitions + 1, attempts = 0, last_error = NULL,
                        claim_token = NULL, claimed_until = NULL, updated_at = $8,
                        claim_snapshot = NULL, polls = $9
                  WHERE id = $1
                  RETURNING transitions",
    )
    .bind(id)
    .bind(&step)
    .bind(&state)
    .bind(compensating)
    .bind(schedule.status)
    .bind(schedule.run_at)
    .bind(serde_json::to_value(&schedule.wake)?)
    .bind(now)
    .bind(polls)
    .fetch_one(&mut *conn)
    .await
    .map_err(storage)?
    .try_get(0)
    .map_err(storage)?;
    if !quiet {
        history(
            conn,
            now,
            id,
            "step.advanced",
            Some(&step),
            json!({ "from": from_step, "to": step, "next": schedule.kind }),
        )
        .await?;
    }
    if let Some((on, arm_kind)) = schedule.arm {
        arm_wait(
            conn,
            id,
            arm_kind,
            &on,
            transitions,
            snapshot.as_deref(),
            matched_to,
            now,
        )
        .await?;
    }
    Ok(())
}

/// Makes sure the matcher's checkpoint row exists, locks it, and returns where the matcher
/// has got to (events at or before it were matched against the waits that existed then).
///
/// Holding the lock until commit means the matcher is either entirely before this
/// transaction (its events are covered by the catch-up scan) or entirely after it (it sees
/// the new wait row): no event can slip between the two.
async fn lock_waits_checkpoint(conn: &mut PgConnection) -> Result<LogPosition, FlowError> {
    ensure_checkpoint(&mut *conn, WAITS_SUBSCRIPTION).await?;
    let row =
        sqlx::query("SELECT tx::text, position FROM flow_checkpoints WHERE name = $1 FOR UPDATE")
            .bind(WAITS_SUBSCRIPTION)
            .fetch_one(&mut *conn)
            .await
            .map_err(storage)?;
    position_of(
        &row.try_get::<String, _>(0).map_err(storage)?,
        row.try_get::<i64, _>(1).map_err(storage)?,
    )
}

/// What an armed `flow_waits` row does when an event matches it.
#[derive(Clone, Copy)]
enum ArmKind {
    /// Wake a `waiting` instance with the event.
    Wait,
    /// Make a `ready` (timer) instance due now, woken with `nudged`. The event is not delivered.
    Hint,
}

impl ArmKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Wait => "wait",
            Self::Hint => "hint",
        }
    }
}

/// Registers the wait (or wake-up hint) of a freshly advanced instance, then acts at once on
/// the first matching event that committed after the transition's event boundary (its
/// first-claim snapshot: not visible in it) and that the matcher has already passed (the step's
/// own command usually produces the awaited event): a wait is woken with the event, a hint makes
/// the instance due now and is spent. The boundary is stored on the row so the live matcher
/// applies it too.
#[allow(clippy::too_many_arguments)]
async fn arm_wait(
    conn: &mut PgConnection,
    id: Uuid,
    kind: ArmKind,
    on: &AwaitSpec,
    transition: i64,
    boundary: Option<&str>,
    matched_to: LogPosition,
    now: DateTime<Utc>,
) -> Result<(), FlowError> {
    // Replaces any stale row (a lease-expired earlier attempt may have armed one). A hint has
    // no expiry of its own: its timer is the instance's `run_at`.
    sqlx::query(
        "INSERT INTO flow_waits (instance_id, kind, aggregate_type, aggregate_id, event_types,
                                 until, transition, after_snapshot)
         SELECT s.id, $7, $2, $3, $4, CASE WHEN $7 = 'wait' THEN s.run_at END, $5,
                $6::text::pg_snapshot
           FROM flow_sagas s WHERE s.id = $1
         ON CONFLICT (instance_id) DO UPDATE
            SET kind = EXCLUDED.kind,
                aggregate_type = EXCLUDED.aggregate_type, aggregate_id = EXCLUDED.aggregate_id,
                event_types = EXCLUDED.event_types, until = EXCLUDED.until,
                transition = EXCLUDED.transition,
                after_snapshot = EXCLUDED.after_snapshot",
    )
    .bind(id)
    .bind(&on.aggregate_type)
    .bind(&on.aggregate_id)
    .bind(&on.event_types)
    .bind(transition)
    .bind(boundary)
    .bind(kind.as_str())
    .execute(&mut *conn)
    .await
    .map_err(storage)?;
    let missed = sqlx::query(
        "SELECT l.position, l.tx::text AS tx, l.aggregate_type, l.aggregate_id, l.sequence,
                l.event_type, l.event_version, l.payload, l.metadata, l.occurred_at, l.event_id
           FROM flow_log l
          WHERE l.aggregate_type = $1 AND l.aggregate_id = $2
            AND (cardinality($3::text[]) = 0 OR l.event_type = ANY ($3))
            AND ($4::text IS NULL
                 OR (l.tx >= pg_snapshot_xmin($4::text::pg_snapshot)
                     AND NOT pg_visible_in_snapshot(l.tx, $4::text::pg_snapshot)))
            AND (l.tx, l.position) <= ($5::text::xid8, $6)
          ORDER BY l.tx, l.position
          LIMIT 1",
    )
    .bind(&on.aggregate_type)
    .bind(&on.aggregate_id)
    .bind(&on.event_types)
    .bind(boundary)
    .bind(matched_to.tx.to_string())
    .bind(matched_to.position)
    .fetch_optional(&mut *conn)
    .await
    .map_err(storage)?;
    let Some(row) = missed else {
        return Ok(());
    };
    if matches!(kind, ArmKind::Hint) {
        sqlx::query(
            "UPDATE flow_sagas
                SET run_at = least(run_at, $2), wake = $3, updated_at = $2
              WHERE id = $1 AND status = 'ready'",
        )
        .bind(id)
        .bind(now)
        .bind(serde_json::to_value(Wake::Nudged)?)
        .execute(&mut *conn)
        .await
        .map_err(storage)?;
        sqlx::query("DELETE FROM flow_waits WHERE instance_id = $1")
            .bind(id)
            .execute(&mut *conn)
            .await
            .map_err(storage)?;
        return Ok(());
    }
    let sequence: i64 = row.try_get("sequence").map_err(storage)?;
    let event = LogEvent::new(
        position_of(
            &row.try_get::<String, _>("tx").map_err(storage)?,
            row.try_get("position").map_err(storage)?,
        )?,
        row.try_get::<String, _>("aggregate_type")
            .map_err(storage)?,
        row.try_get::<String, _>("aggregate_id").map_err(storage)?,
        u64::try_from(sequence).unwrap_or(0),
        row.try_get::<String, _>("event_type").map_err(storage)?,
        row.try_get("payload").map_err(storage)?,
        row.try_get("occurred_at").map_err(storage)?,
    )
    .with_event_id(row.try_get("event_id").map_err(storage)?)
    .with_event_version(row.try_get::<String, _>("event_version").map_err(storage)?)
    .with_metadata(row.try_get("metadata").map_err(storage)?);
    let wake = serde_json::to_value(Wake::Event(event.clone()))?;
    wake_matching(conn, &event, &wake, now).await?;
    Ok(())
}

pub(crate) async fn finish_delivery(
    store: &PgFlowStore,
    claim: Claim,
    record: DeliveryRecord,
    now: DateTime<Utc>,
) -> Result<(), FlowError> {
    let mut tx = store.pool.begin().await.map_err(storage)?;
    let row = sqlx::query(
        "SELECT generation, status, claim_token, clock_timestamp() AS db_now
           FROM flow_deadlines WHERE id = $1 FOR UPDATE",
    )
    .bind(claim.id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(storage)?;
    let Some(row) = row else {
        return Err(FlowError::ClaimLost);
    };
    let token: Option<Uuid> = row.try_get("claim_token").map_err(storage)?;
    if token != Some(claim.token) {
        return Err(FlowError::ClaimLost);
    }
    let current: i64 = row.try_get("generation").map_err(storage)?;
    let status: String = row.try_get("status").map_err(storage)?;
    let db_now: DateTime<Utc> = row.try_get("db_now").map_err(storage)?;
    let t = if store.options.use_worker_clock {
        now
    } else {
        db_now
    };
    let generation = match &record {
        DeliveryRecord::Delivered { generation, .. }
        | DeliveryRecord::Rescheduled { generation, .. }
        | DeliveryRecord::Retry { generation, .. }
        | DeliveryRecord::Failed { generation, .. } => *generation,
        _ => return Err(unsupported("this delivery record")),
    };
    if u64::try_from(current).ok() != Some(generation) || status != "delivering" {
        // Rescheduled (or otherwise moved on) while this worker was delivering: leave the
        // newer schedule alone and only note it.
        history(
            &mut tx,
            t,
            claim.id,
            "deadline.stale_delivery",
            None,
            json!({ "delivered_generation": generation, "current_generation": current }),
        )
        .await?;
        return tx.commit().await.map_err(storage);
    }
    let (kind, detail) = match record {
        DeliveryRecord::Delivered { outcome, .. } => {
            sqlx::query(
                "UPDATE flow_deadlines
                    SET status = 'delivered', last_error = NULL, claim_token = NULL,
                        claimed_until = NULL, updated_at = $2
                  WHERE id = $1",
            )
            .bind(claim.id)
            .bind(t)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            let outcome: DeliveredOutcome = outcome;
            (
                "deadline.delivered",
                json!({ "outcome": outcome, "generation": generation }),
            )
        }
        DeliveryRecord::Rescheduled { due_at, .. } => {
            let round = sqlx::query(
                "UPDATE flow_deadlines
                    SET status = 'scheduled', due_at = $2, run_at = $2, attempts = 0,
                        round = round + 1, claim_token = NULL, claimed_until = NULL,
                        updated_at = $3
                  WHERE id = $1
              RETURNING round",
            )
            .bind(claim.id)
            .bind(due_at)
            .bind(t)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?
            .try_get::<i32, _>(0)
            .map_err(storage)?;
            (
                "deadline.rescheduled",
                json!({ "due_at": due_at, "generation": generation, "round": round }),
            )
        }
        DeliveryRecord::Retry { error, run_at, .. } => {
            sqlx::query(
                "UPDATE flow_deadlines
                    SET status = 'scheduled', run_at = $2, last_error = $3, claim_token = NULL,
                        claimed_until = NULL, updated_at = $4
                  WHERE id = $1",
            )
            .bind(claim.id)
            .bind(run_at)
            .bind(&error)
            .bind(t)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            (
                "deadline.retry",
                json!({ "error": error, "run_at": run_at, "attempt": claim.attempt }),
            )
        }
        DeliveryRecord::Failed { error, .. } => {
            sqlx::query(
                "UPDATE flow_deadlines
                    SET status = 'failed', last_error = $2, claim_token = NULL,
                        claimed_until = NULL, updated_at = $3
                  WHERE id = $1",
            )
            .bind(claim.id)
            .bind(&error)
            .bind(t)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            (
                "deadline.failed",
                json!({ "error": error, "attempt": claim.attempt }),
            )
        }
        _ => return Err(unsupported("this delivery record")),
    };
    history(&mut tx, t, claim.id, kind, None, detail).await?;
    tx.commit().await.map_err(storage)
}
