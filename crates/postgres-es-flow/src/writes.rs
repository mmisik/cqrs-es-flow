//! Writes made inside a subscription transaction: spawning workflows, scheduling and cancelling
//! deadlines, waking waits. Each takes the transaction's connection so it commits with the
//! checkpoint.
//!
//! Timestamps: every function stamps the worker's `now` (the value the transaction was begun
//! with) into `created_at`/`updated_at` and the history row. `spawn_saga` stores the request's
//! `run_at`; `wake_waits` sets `run_at = now` (the instance is due immediately);
//! `schedule_deadline` stores the request's `due_at` in both `due_at` and `run_at`. With the
//! database clock in use, a worker clock that runs ahead of the database only delays a woken
//! instance by the skew; it never makes it run early.

use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use cqrs_es_flow::deadline::{RawDeadlineKey, ScheduledDeadline};
use cqrs_es_flow::log::LogEvent;
use cqrs_es_flow::tx::{ScheduleDeadline, SpawnWorkflow};
use cqrs_es_flow::workflow::Wake;
use serde_json::json;
use sqlx::{PgConnection, Row};
use uuid::Uuid;

fn storage(err: sqlx::Error) -> FlowError {
    FlowError::storage(err)
}

/// Inserts a workflow instance (`ON CONFLICT (id) DO NOTHING`). Returns whether it was new.
pub(crate) async fn spawn_workflow(
    conn: &mut PgConnection,
    req: SpawnWorkflow,
    now: DateTime<Utc>,
) -> Result<bool, FlowError> {
    let wake = serde_json::to_value(Wake::Started)?;
    // Lineage as in the in-memory store: roots have no `root_id`, children point at their
    // parent's root (or at the parent if that is a root, or unknown).
    let inserted = sqlx::query(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status, wake,
                                 run_at, correlation_id, parent_id, root_id, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $3, $4, 'ready', $5, $6, $7, $8,
                 CASE WHEN $8::uuid IS NULL THEN NULL
                      ELSE COALESCE((SELECT p.root_id FROM flow_sagas p WHERE p.id = $8), $8) END,
                 $9, $9)
         ON CONFLICT (id) DO NOTHING
         RETURNING id",
    )
    .bind(req.id)
    .bind(req.workflow)
    .bind(req.step)
    .bind(&req.state)
    .bind(&wake)
    .bind(req.run_at)
    .bind(&req.correlation_id)
    .bind(req.parent_id)
    .bind(now)
    .fetch_optional(&mut *conn)
    .await
    .map_err(storage)?
    .is_some();
    if inserted {
        history(
            conn,
            now,
            req.id,
            "saga.spawned",
            Some(req.step),
            json!({ "saga": req.workflow }),
        )
        .await?;
    }
    Ok(inserted)
}

/// Upsert by logical key. Retain the original UUID across ownership moves
/// because retry command IDs depend on it. Bump generation on reschedule.
///
/// A reschedule resets the attempts and the delivery round, replaces `due_at`/`run_at`/payload,
/// and keeps the claim token so a worker still delivering the old generation lands in a recorded
/// no-op.
pub(crate) async fn schedule_deadline(
    conn: &mut PgConnection,
    req: ScheduleDeadline,
    now: DateTime<Utc>,
) -> Result<ScheduledDeadline, FlowError> {
    let id = req.key.stable_id();
    let (id, generation): (uuid::Uuid, i64) = sqlx::query_as(
        "INSERT INTO flow_deadlines (id, kind, owner_type, owner_id, slot, generation, due_at,
                                     run_at, payload, status, attempts, created_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, 1, $6, $6, $7, 'scheduled', 0, $8, $8)
         ON CONFLICT (kind,owner_type,owner_id,slot) DO UPDATE
            SET generation = flow_deadlines.generation + 1,
                round = 0,
                due_at = EXCLUDED.due_at,
                run_at = EXCLUDED.due_at,
                payload = EXCLUDED.payload,
                status = 'scheduled',
                attempts = 0,
                last_error = NULL,
                claimed_until = NULL,
                updated_at = EXCLUDED.updated_at
         RETURNING id,generation",
    )
    .bind(id)
    .bind(&req.key.kind)
    .bind(&req.key.owner_type)
    .bind(&req.key.owner_id)
    .bind(&req.key.slot)
    .bind(req.due_at)
    .bind(&req.payload)
    .bind(now)
    .fetch_one(&mut *conn)
    .await
    .map_err(storage)?;
    history(
        conn,
        now,
        id,
        "deadline.scheduled",
        None,
        json!({ "generation": generation, "due_at": req.due_at }),
    )
    .await?;
    Ok(ScheduledDeadline::new(
        id,
        u64::try_from(generation).unwrap_or(0),
    ))
}

/// Cancels a scheduled or delivering deadline. Returns whether one was pending.
pub(crate) async fn cancel_deadline(
    conn: &mut PgConnection,
    key: RawDeadlineKey,
    now: DateTime<Utc>,
) -> Result<bool, FlowError> {
    let cancelled: Option<(uuid::Uuid,i64)> = sqlx::query_as(
        "UPDATE flow_deadlines SET status='cancelled', claim_token=NULL, claimed_until=NULL, updated_at=$5
         WHERE (kind,owner_type,owner_id,slot)=($1,$2,$3,$4)
           AND status IN ('scheduled','delivering') RETURNING id,generation")
        .bind(key.kind).bind(key.owner_type).bind(key.owner_id).bind(key.slot).bind(now)
        .fetch_optional(&mut *conn).await.map_err(storage)?;
    let Some((id, generation)) = cancelled else {
        return Ok(false);
    };
    history(
        conn,
        now,
        id,
        "deadline.cancelled",
        None,
        json!({ "generation": generation }),
    )
    .await?;
    Ok(true)
}

/// Wakes instances waiting on `event` and nudges those with a matching wake-up hint (built-in
/// matcher, `flow.waits` subscription).
///
/// A wait wakes its instance only if it is still `waiting`, a hint only if it is still `ready`
/// (it has a timer); both require the instance's `transitions` count to equal the one that armed
/// the row (fencing against operator moves and expiry claims), and an event that committed after
/// the row's boundary (the claim snapshot of the arming transition): older events the matcher has
/// not consumed yet belong to a previous transition. A wait delivers the event; a hint only makes
/// the instance due now (`run_at = least(run_at, now)`, wake `nudged`) and writes no history.
/// The row is deleted either way. Returns how many instances were woken or nudged.
pub(crate) async fn wake_waits(
    conn: &mut PgConnection,
    event: &LogEvent,
    now: DateTime<Utc>,
) -> Result<u64, FlowError> {
    if event.erased {
        return Ok(0);
    }
    let wake = serde_json::to_value(Wake::Event(event.clone()))?;
    let woken = wake_matching(conn, event, &wake, now).await?;
    Ok(woken)
}

/// The shared wake: used by the matcher and by `finish_step`'s arming catch-up.
pub(crate) async fn wake_matching(
    conn: &mut PgConnection,
    event: &LogEvent,
    wake: &serde_json::Value,
    now: DateTime<Utc>,
) -> Result<u64, FlowError> {
    let nudged = serde_json::to_value(Wake::Nudged)?;
    let rows = sqlx::query(
        "UPDATE flow_sagas s
            SET status = 'ready',
                run_at = CASE w.kind WHEN 'wait' THEN $4::timestamptz
                                     ELSE least(s.run_at, $4::timestamptz) END,
                wake = CASE w.kind WHEN 'wait' THEN $5::jsonb ELSE $7::jsonb END,
                updated_at = $4
           FROM flow_waits w
          WHERE w.instance_id = s.id
            AND w.aggregate_type = $1
            AND w.aggregate_id = $2
            AND (cardinality(w.event_types) = 0 OR $3 = ANY (w.event_types))
            AND s.status = CASE w.kind WHEN 'wait' THEN 'waiting' ELSE 'ready' END
            AND s.transitions = w.transition
            AND (w.after_snapshot IS NULL
                 OR NOT pg_visible_in_snapshot($6::text::xid8, w.after_snapshot))
          RETURNING s.id, s.step, w.kind",
    )
    .bind(&event.aggregate_type)
    .bind(&event.aggregate_id)
    .bind(&event.event_type)
    .bind(now)
    .bind(wake)
    .bind(event.position.tx.to_string())
    .bind(&nudged)
    .fetch_all(&mut *conn)
    .await
    .map_err(storage)?;
    if rows.is_empty() {
        return Ok(0);
    }
    let ids: Vec<Uuid> = rows
        .iter()
        .map(|r| r.try_get("id"))
        .collect::<Result<_, _>>()
        .map_err(storage)?;
    sqlx::query("DELETE FROM flow_waits WHERE instance_id = ANY ($1)")
        .bind(&ids)
        .execute(&mut *conn)
        .await
        .map_err(storage)?;
    for row in &rows {
        let kind: String = row.try_get("kind").map_err(storage)?;
        if kind == "hint" {
            continue; // a nudge writes no history
        }
        let id: Uuid = row.try_get("id").map_err(storage)?;
        let step: String = row.try_get("step").map_err(storage)?;
        history(
            conn,
            now,
            id,
            "step.woken",
            Some(&step),
            json!({
                "aggregate_type": event.aggregate_type,
                "aggregate_id": event.aggregate_id,
                "event_type": event.event_type,
                "sequence": event.sequence,
            }),
        )
        .await?;
    }
    Ok(rows.len() as u64)
}

/// Appends a history row.
pub(crate) async fn history(
    conn: &mut PgConnection,
    at: DateTime<Utc>,
    subject: Uuid,
    kind: &str,
    step: Option<&str>,
    detail: serde_json::Value,
) -> Result<(), FlowError> {
    history_op(conn, at, subject, kind, step, detail, None).await
}

/// Appends a history row carrying an operator operation id.
pub(crate) async fn history_op(
    conn: &mut PgConnection,
    at: DateTime<Utc>,
    subject: Uuid,
    kind: &str,
    step: Option<&str>,
    detail: serde_json::Value,
    operation_id: Option<Uuid>,
) -> Result<(), FlowError> {
    sqlx::query(
        "INSERT INTO flow_history (at, subject_id, kind, step, detail, operation_id)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(at)
    .bind(subject)
    .bind(kind)
    .bind(step)
    .bind(detail)
    .bind(operation_id)
    .execute(conn)
    .await
    .map_err(storage)?;
    Ok(())
}
