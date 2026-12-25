//! Inspection and operator actions.

use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use cqrs_es_flow::store::{
    DeadlineRecord, HistoryEntry, Operation, OperationOutcome, OperatorAction, WorkflowRecord,
};
use cqrs_es_flow::workflow::Wake;
use serde_json::{Value, json};
use sqlx::Row;
use uuid::Uuid;

use crate::queue::{DEADLINE_COLUMNS, SAGA_COLUMNS, deadline_from_row, workflow_from_row};
use crate::store::PgFlowStore;
use crate::writes::history_op;

fn storage(err: sqlx::Error) -> FlowError {
    FlowError::storage(err)
}

pub(crate) async fn instance(
    store: &PgFlowStore,
    id: Uuid,
) -> Result<Option<WorkflowRecord>, FlowError> {
    let row = sqlx::query(&format!(
        "SELECT {SAGA_COLUMNS} FROM flow_sagas WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(&store.pool)
    .await
    .map_err(storage)?;
    row.map(|r| workflow_from_row(&r).map(|(record, _)| record))
        .transpose()
}

pub(crate) async fn lock_instance(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
) -> Result<Option<WorkflowRecord>, FlowError> {
    let row = sqlx::query(&format!(
        "SELECT {SAGA_COLUMNS} FROM flow_sagas WHERE id = $1 FOR UPDATE"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await
    .map_err(storage)?;
    row.map(|r| workflow_from_row(&r).map(|(record, _)| record))
        .transpose()
}

pub(crate) async fn deadline(
    store: &PgFlowStore,
    id: Uuid,
) -> Result<Option<DeadlineRecord>, FlowError> {
    let row = sqlx::query(&format!(
        "SELECT {DEADLINE_COLUMNS} FROM flow_deadlines WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional(&store.pool)
    .await
    .map_err(storage)?;
    row.map(|r| deadline_from_row(&r)).transpose()
}

/// Checks an operation id against the ledger: `Ok(false)` if unused, `Ok(true)` if it was applied
/// for this same instance and action, `Invalid` if it was spent on another instance or action.
pub(crate) async fn applied(
    conn: &mut sqlx::PgConnection,
    action: &OperatorAction,
) -> Result<bool, FlowError> {
    let prev: Option<(Uuid, String)> =
        sqlx::query_as("SELECT subject_id, kind FROM flow_history WHERE operation_id = $1")
            .bind(action.operation_id)
            .fetch_optional(conn)
            .await
            .map_err(storage)?;
    let Some((subject, kind)) = prev else {
        return Ok(false);
    };
    let wanted = match &action.operation {
        Operation::Retry => Some("operator.retry"),
        Operation::Advance { .. } => Some("operator.advance"),
        Operation::Terminate { .. } => Some("operator.terminate"),
        Operation::Restart => Some("operator.restart"),
        _ => None,
    };
    if subject != action.instance_id || Some(kind.as_str()) != wanted {
        return Err(FlowError::Invalid(format!(
            "operation id {} was already used for {kind} on instance {subject}",
            action.operation_id
        )));
    }
    Ok(true)
}

/// Applies an operator action in one transaction holding the instance row lock. Idempotent
/// by `operation_id`; `NotFound` and `Invalid` do not consume the id (nothing is written).
pub(crate) async fn operate(
    store: &PgFlowStore,
    action: OperatorAction,
    now: DateTime<Utc>,
) -> Result<OperationOutcome, FlowError> {
    let mut tx = store.pool.begin().await.map_err(storage)?;
    let outcome = operate_in_transaction(store, &mut tx, action, now).await?;
    tx.commit().await.map_err(storage)?;
    Ok(outcome)
}

/// Apply an action using the caller's transaction, allowing owner writes to commit atomically.
pub(crate) async fn operate_in_transaction(
    store: &PgFlowStore,
    tx: &mut sqlx::PgConnection,
    action: OperatorAction,
    now: DateTime<Utc>,
) -> Result<OperationOutcome, FlowError> {
    if applied(&mut *tx, &action).await? {
        return Ok(OperationOutcome::AlreadyApplied);
    }
    let id = action.instance_id;
    let row = sqlx::query(
        "SELECT status, step, initial_step, initial_state, clock_timestamp() AS db_now
           FROM flow_sagas WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(storage)?
    .ok_or_else(|| FlowError::NotFound(id.to_string()))?;
    // A concurrent identical operation may have committed while we waited for the row lock.
    if applied(&mut *tx, &action).await? {
        return Ok(OperationOutcome::AlreadyApplied);
    }
    let status: String = row.try_get("status").map_err(storage)?;
    let from_step: String = row.try_get("step").map_err(storage)?;
    let t: DateTime<Utc> = if store.options.use_worker_clock {
        now
    } else {
        row.try_get("db_now").map_err(storage)?
    };

    // A replacement step could forget a late success or create a second
    // charge. Retry preserves state and command IDs while invalidating the old claim.
    if !matches!(action.operation, Operation::Retry)
        && sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.flow_outbox') IS NOT NULL")
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?
        && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM public.flow_outbox WHERE instance_id=$1)",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?
    {
        return Err(FlowError::Invalid(
            "remote workflow requires reconciliation, only retry is allowed".into(),
        ));
    }

    let (kind, mut detail, new_step): (&str, Value, Option<String>) = match action.operation {
        Operation::Retry => {
            if matches!(status.as_str(), "completed" | "cancelled") {
                return Err(FlowError::Invalid(format!(
                    "cannot retry a {status} instance"
                )));
            }
            if status != "waiting" {
                // A waiting instance re-arms its wait: it stays as it is. Retry keeps the
                // transition's event boundary (claim_snapshot): it is the same logical transition.
                sqlx::query(
                    "UPDATE flow_sagas
                        SET status = 'ready', run_at = $2, attempts = 0, claim_token = NULL,
                            claimed_until = NULL
                      WHERE id = $1",
                )
                .bind(id)
                .bind(t)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
                sqlx::query("DELETE FROM flow_waits WHERE instance_id = $1 AND kind = 'hint'")
                    .bind(id)
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
            }
            ("operator.retry", json!({ "from_status": status }), None)
        }
        Operation::Advance { step, state, .. } => {
            reset(
                &mut *tx,
                id,
                &step,
                &state,
                &serde_json::to_value(Wake::Continued)?,
                t,
            )
            .await?;
            (
                "operator.advance",
                json!({ "from": from_step, "to": step }),
                Some(step),
            )
        }
        Operation::Terminate { reason, .. } => {
            if matches!(status.as_str(), "completed" | "cancelled") {
                return Err(FlowError::Invalid(format!(
                    "cannot terminate a {status} instance"
                )));
            }
            sqlx::query(
                "UPDATE flow_sagas
                    SET status = 'cancelled', run_at = NULL, claim_token = NULL,
                        claimed_until = NULL, claim_snapshot = NULL
                  WHERE id = $1",
            )
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
            sqlx::query("DELETE FROM flow_waits WHERE instance_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            ("operator.terminate", json!({ "reason": reason }), None)
        }
        Operation::Restart => {
            let initial_step: String = row.try_get("initial_step").map_err(storage)?;
            let initial_state: Value = row.try_get("initial_state").map_err(storage)?;
            reset(
                &mut *tx,
                id,
                &initial_step,
                &initial_state,
                &serde_json::to_value(Wake::Started)?,
                t,
            )
            .await?;
            (
                "operator.restart",
                json!({ "from": from_step, "to": initial_step }),
                Some(initial_step),
            )
        }
        _ => {
            return Err(FlowError::Invalid(
                "this operation is not supported by this version of postgres-es-flow".to_owned(),
            ));
        }
    };
    sqlx::query("UPDATE flow_sagas SET updated_at = $2 WHERE id = $1")
        .bind(id)
        .bind(t)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
    if let (Some(actor), Some(obj)) = (&action.actor, detail.as_object_mut()) {
        obj.insert("actor".to_owned(), Value::String(actor.clone()));
    }
    let step = new_step.unwrap_or(from_step);
    history_op(
        &mut *tx,
        t,
        id,
        kind,
        Some(&step),
        detail,
        Some(action.operation_id),
    )
    .await?;
    Ok(OperationOutcome::Applied)
}

/// Moves an instance to `step`/`state`, ready now with `wake`, dropping its wait and claim.
/// `transitions` is bumped: the step it now runs is a new logical transition, so it derives new
/// command ids (the receiving ledger would otherwise drop its commands as duplicates of the
/// previous step's) and any wait armed under the old count is fenced. Only operator `Retry`,
/// which does not come through here, re-runs a transition and keeps its ids.
async fn reset(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    step: &str,
    state: &Value,
    wake: &Value,
    t: DateTime<Utc>,
) -> Result<(), FlowError> {
    sqlx::query(
        "UPDATE flow_sagas
            SET step = $2, state = $3, compensating = false, status = 'ready', run_at = $4,
                attempts = 0, last_error = NULL, wake = $5, transitions = transitions + 1, polls = 0,
                claim_token = NULL, claimed_until = NULL, claim_snapshot = NULL
          WHERE id = $1",
    )
    .bind(id)
    .bind(step)
    .bind(state)
    .bind(t)
    .bind(wake)
    .execute(&mut *conn)
    .await
    .map_err(storage)?;
    sqlx::query("DELETE FROM flow_waits WHERE instance_id = $1")
        .bind(id)
        .execute(conn)
        .await
        .map_err(storage)?;
    Ok(())
}

pub(crate) async fn history(
    store: &PgFlowStore,
    subject: Uuid,
    limit: usize,
) -> Result<Vec<HistoryEntry>, FlowError> {
    let rows = sqlx::query(
        "SELECT at, subject_id, kind, step, detail, operation_id FROM flow_history
          WHERE subject_id = $1 ORDER BY id DESC LIMIT $2",
    )
    .bind(subject)
    .bind(i64::try_from(limit).unwrap_or(i64::MAX))
    .fetch_all(&store.pool)
    .await
    .map_err(storage)?;
    rows.iter()
        .map(|r| {
            Ok(HistoryEntry::new(
                r.try_get("at").map_err(storage)?,
                r.try_get("subject_id").map_err(storage)?,
                r.try_get::<String, _>("kind").map_err(storage)?,
            )
            .with_step(r.try_get("step").map_err(storage)?)
            .with_detail(r.try_get("detail").map_err(storage)?)
            .with_operation_id(r.try_get("operation_id").map_err(storage)?))
        })
        .collect()
}

pub(crate) async fn history_page(
    conn: impl sqlx::PgExecutor<'_>,
    subject: Uuid,
    after_id: Option<i64>,
    limit: usize,
) -> Result<Vec<(i64, HistoryEntry)>, FlowError> {
    let rows = sqlx::query(
        "SELECT id, at, subject_id, kind, step, detail, operation_id FROM flow_history
         WHERE subject_id = $1 AND ($2::bigint IS NULL OR id < $2)
         ORDER BY id DESC LIMIT $3",
    )
    .bind(subject)
    .bind(after_id)
    .bind(i64::try_from(limit).unwrap_or(i64::MAX))
    .fetch_all(conn)
    .await
    .map_err(storage)?;
    rows.iter()
        .map(|r| {
            Ok((
                r.try_get("id").map_err(storage)?,
                HistoryEntry::new(
                    r.try_get("at").map_err(storage)?,
                    r.try_get("subject_id").map_err(storage)?,
                    r.try_get::<String, _>("kind").map_err(storage)?,
                )
                .with_step(r.try_get("step").map_err(storage)?)
                .with_detail(r.try_get("detail").map_err(storage)?)
                .with_operation_id(r.try_get("operation_id").map_err(storage)?),
            ))
        })
        .collect()
}

pub(crate) async fn annotate_operation(
    conn: &mut sqlx::PgConnection,
    operation_id: Uuid,
    annotation: Value,
) -> Result<i64, FlowError> {
    sqlx::query_scalar("UPDATE flow_history SET detail = detail || jsonb_build_object('owner', $2::jsonb) WHERE operation_id = $1 RETURNING id")
        .bind(operation_id).bind(annotation).fetch_optional(conn).await.map_err(storage)?
        .ok_or_else(|| FlowError::NotFound(operation_id.to_string()))
}

pub(crate) async fn operation_annotation(
    conn: &mut sqlx::PgConnection,
    operation_id: Uuid,
) -> Result<Option<Value>, FlowError> {
    sqlx::query_scalar("SELECT detail->'owner' FROM flow_history WHERE operation_id = $1")
        .bind(operation_id)
        .fetch_optional(conn)
        .await
        .map_err(storage)
        .map(Option::flatten)
}

/// Start a fresh child from a terminated parent's retained initial state.
pub(crate) async fn restart_as_child(
    conn: &mut sqlx::PgConnection,
    action: OperatorAction,
    now: DateTime<Utc>,
) -> Result<Uuid, FlowError> {
    if !matches!(action.operation, Operation::Restart) {
        return Err(FlowError::Invalid("restart operation required".into()));
    }
    let child_id = Uuid::new_v4();
    let row = sqlx::query(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status, run_at, correlation_id, parent_id, root_id, created_at, updated_at)
         SELECT $2, saga, initial_step, initial_state, initial_step, initial_state, 'ready', $3,
                correlation_id, id, COALESCE(root_id, id), $3, $3
           FROM flow_sagas WHERE id = $1 AND status = 'cancelled'
         RETURNING step",
    ).bind(action.instance_id).bind(child_id).bind(now)
        .fetch_optional(&mut *conn).await.map_err(storage)?
        .ok_or_else(|| FlowError::Invalid("restart requires a terminated instance".into()))?;
    let step: String = row.try_get("step").map_err(storage)?;
    sqlx::query("UPDATE flow_sagas SET updated_at = $2 WHERE id = $1")
        .bind(action.instance_id)
        .bind(now)
        .execute(&mut *conn)
        .await
        .map_err(storage)?;
    history_op(
        &mut *conn,
        now,
        action.instance_id,
        "operator.restart",
        Some(&step),
        json!({"child_id": child_id, "actor": action.actor}),
        Some(action.operation_id),
    )
    .await?;
    history_op(
        &mut *conn,
        now,
        child_id,
        "workflow.restarted_from_parent",
        Some(&step),
        json!({"parent_id": action.instance_id}),
        None,
    )
    .await?;
    Ok(child_id)
}

pub(crate) async fn expedite_wait_in_transaction(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    now: DateTime<Utc>,
) -> Result<(), FlowError> {
    sqlx::query("UPDATE flow_sagas SET status = 'ready', run_at = $2, attempts = 0, claim_token = NULL, claimed_until = NULL, updated_at = $2 WHERE id = $1 AND status = 'waiting'")
        .bind(id).bind(now).execute(&mut *conn).await.map_err(storage)?;
    sqlx::query("DELETE FROM flow_waits WHERE instance_id = $1 AND kind = 'wait'")
        .bind(id)
        .execute(conn)
        .await
        .map_err(storage)?;
    Ok(())
}
