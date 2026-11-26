//! Operator checks (`operate`): retry, advance, terminate, restart, idempotent operation ids,
//! and `history`.

use serde_json::json;
use uuid::Uuid;

use super::Harness;
use super::support::{
    armed, claim_all, claim_workflow, command_id, instance, kinds, now, op, reset, run_matcher,
    secs, spawn, wait_on,
};
use crate::FlowError;
use crate::store::{
    FlowStore, NextRun, Operation, OperationOutcome, OperatorAction, StepRecord, WorkflowStatus,
};
use crate::workflow::Wake;

use super::support::advanced;

/// Retry of a failed instance makes it ready now with a fresh attempt budget; the same operation
/// id again is `AlreadyApplied` and does nothing; history records kind, actor and operation id.
/// Retry of a running instance fences its worker.
pub async fn operator_retry_is_idempotent_recorded_and_fences_a_running_worker<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(claim, StepRecord::Failed { error: "x".into() }, t)
        .await
        .expect("finish_step");

    let action = op(id, Operation::Retry);
    let later = t + secs(500);
    assert_eq!(
        store.operate(action.clone(), later).await.expect("operate"),
        OperationOutcome::Applied
    );
    assert_eq!(
        store
            .operate(action.clone(), later + secs(1))
            .await
            .expect("operate"),
        OperationOutcome::AlreadyApplied
    );
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at, m.attempts),
        (WorkflowStatus::Ready, Some(later), 0)
    );
    let history = store.history(id, 10).await.expect("history");
    assert_eq!(history[0].kind, "operator.retry");
    assert_eq!(history[0].operation_id, Some(action.operation_id));
    assert_eq!(history[0].detail["actor"], "ops");
    assert_eq!(
        history
            .iter()
            .filter(|e| e.kind == "operator.retry")
            .count(),
        1
    );

    let (claim, _, _) = claim_workflow(h, later).await;
    store
        .operate(op(id, Operation::Retry), later + secs(1))
        .await
        .expect("operate");
    assert!(
        matches!(
            store
                .finish_step(claim, StepRecord::Completed, later + secs(2))
                .await,
            Err(FlowError::ClaimLost)
        ),
        "the retry fenced the running worker"
    );
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Ready);
}

/// Retry of a waiting instance leaves it waiting: the wait and its expiry stay armed.
pub async fn operator_retry_on_a_waiting_instance_keeps_the_wait<H: Harness>(h: &H) {
    let t = now(h);
    let id = armed(h, wait_on("w1", &["Reset"]), Some(t + secs(600))).await;
    let outcome = h
        .store()
        .operate(op(id, Operation::Retry), t + secs(5))
        .await
        .expect("operate");
    assert_eq!(outcome, OperationOutcome::Applied);
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at),
        (WorkflowStatus::Waiting, Some(t + secs(600)))
    );
    reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 1, "the wait is still armed");
}

/// Terminate: `cancelled`, no due time, wait removed, never claimed, a running worker fenced;
/// terminating or retrying a cancelled instance is `Invalid`.
pub async fn operator_terminate_cancels_and_fences<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = armed(h, wait_on("w1", &[]), Some(t + secs(600))).await;
    let action = op(
        id,
        Operation::Terminate {
            reason: "stuck".into(),
        },
    );
    assert_eq!(
        store.operate(action, t).await.expect("operate"),
        OperationOutcome::Applied
    );
    let m = instance(h, id).await.meta;
    assert_eq!((m.status, m.run_at), (WorkflowStatus::Cancelled, None));
    assert!(claim_all(h, t + secs(9999)).await.is_empty());
    reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0, "its wait was removed");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Cancelled);
    let history = store.history(id, 1).await.expect("history");
    assert_eq!(
        (history[0].kind.as_str(), &history[0].detail["reason"]),
        ("operator.terminate", &json!("stuck"))
    );
    assert_eq!(history[0].detail["actor"], "ops");
    for operation in [
        Operation::Terminate {
            reason: "again".into(),
        },
        Operation::Retry,
    ] {
        assert!(
            matches!(
                store.operate(op(id, operation), t).await,
                Err(FlowError::Invalid(_))
            ),
            "a cancelled instance cannot be terminated or retried"
        );
    }

    let running = Uuid::new_v4();
    spawn(h, running, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .operate(op(running, Operation::Terminate { reason: "x".into() }), t)
        .await
        .expect("operate");
    assert!(matches!(
        store.finish_step(claim, StepRecord::Completed, t).await,
        Err(FlowError::ClaimLost)
    ));
    assert_eq!(
        instance(h, running).await.meta.status,
        WorkflowStatus::Cancelled
    );
}

/// Advance (any status): sets step and state, ready now with wake `Continued`, attempts and
/// error cleared, `compensating` off, wait dropped, a running worker fenced.
pub async fn operator_advance_moves_the_instance_and_fences<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(
            claim,
            StepRecord::Advanced {
                step: "Comp".into(),
                state: json!({}),
                compensating: true,
                next: NextRun::at(t + secs(100)),
            },
            t,
        )
        .await
        .expect("finish_step");
    let (claim, _, _) = claim_workflow(h, t + secs(100)).await;
    store
        .finish_step(
            claim,
            StepRecord::Retry {
                error: "late".into(),
                run_at: t + secs(200),
            },
            t + secs(100),
        )
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.compensating, m.last_error.as_deref()),
        (true, Some("late"))
    );

    let at = t + secs(150);
    store
        .operate(
            op(
                id,
                Operation::Advance {
                    step: "Other".into(),
                    state: json!({ "label": "forced" }),
                },
            ),
            at,
        )
        .await
        .expect("operate");
    let rec = instance(h, id).await;
    assert_eq!(
        (
            rec.meta.step.as_str(),
            rec.meta.status,
            rec.meta.run_at,
            rec.meta.attempts,
            rec.meta.compensating,
            rec.meta.last_error
        ),
        ("Other", WorkflowStatus::Ready, Some(at), 0, false, None)
    );
    assert_eq!(rec.state, json!({ "label": "forced" }));
    let (claim, wake, _) = claim_workflow(h, at).await;
    assert_eq!((claim.attempt, wake), (1, Wake::Continued));

    // Advance fences the worker it interrupts.
    store
        .operate(
            op(
                id,
                Operation::Advance {
                    step: "Again".into(),
                    state: json!({}),
                },
            ),
            at,
        )
        .await
        .expect("operate");
    assert!(matches!(
        store.finish_step(claim, StepRecord::Completed, at).await,
        Err(FlowError::ClaimLost)
    ));
    let history = store.history(id, 1).await.expect("history");
    assert_eq!(history[0].kind, "operator.advance");
    assert_eq!(history[0].step.as_deref(), Some("Again"));

    // Advance works on a waiting instance (dropping its wait) and on a finished one.
    let waiting = armed(h, wait_on("w1", &[]), None).await;
    store
        .operate(
            op(
                waiting,
                Operation::Advance {
                    step: "Go".into(),
                    state: json!({}),
                },
            ),
            at,
        )
        .await
        .expect("operate");
    assert_eq!(
        instance(h, waiting).await.meta.status,
        WorkflowStatus::Ready
    );
    reset(h, "w1").await;
    assert_eq!(
        run_matcher(h).await,
        0,
        "the operator move dropped the wait"
    );
    let finished = Uuid::new_v4();
    spawn(h, finished, t + secs(10_000)).await;
    store
        .operate(
            op(finished, Operation::Terminate { reason: "x".into() }),
            at,
        )
        .await
        .expect("operate");
    store
        .operate(
            op(
                finished,
                Operation::Advance {
                    step: "Go".into(),
                    state: json!({}),
                },
            ),
            at,
        )
        .await
        .expect("advance a cancelled instance");
    assert_eq!(
        instance(h, finished).await.meta.status,
        WorkflowStatus::Ready
    );
}

/// Restart: initial step and state, ready now with wake `Started`, a new transition (`transitions`
/// bumped, see `operator_advance_and_restart_start_a_new_command_id`), attempts and error
/// cleared; works on a cancelled instance.
pub async fn operator_restart_returns_to_the_initial_state<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(claim, advanced("Two", NextRun::Now), t)
        .await
        .expect("finish_step");
    store
        .operate(op(id, Operation::Terminate { reason: "x".into() }), t)
        .await
        .expect("operate");

    let at = t + secs(10);
    store
        .operate(op(id, Operation::Restart), at)
        .await
        .expect("operate");
    let rec = instance(h, id).await;
    assert_eq!(
        (
            rec.meta.step.as_str(),
            rec.meta.status,
            rec.meta.run_at,
            rec.meta.transitions,
            rec.meta.attempts,
            rec.meta.compensating,
            rec.meta.last_error
        ),
        ("Start", WorkflowStatus::Ready, Some(at), 2, 0, false, None)
    );
    assert_eq!(rec.state, json!({ "payload": "secret-state-Start" }));
    let (claim, wake, _) = claim_workflow(h, at).await;
    assert_eq!((claim.attempt, wake), (1, Wake::Started));
    let history = store.history(id, 10).await.expect("history");
    assert_eq!(history[0].kind, "operator.restart");
    assert_eq!(history[0].step.as_deref(), Some("Start"));
    assert_eq!(history[0].detail["actor"], "ops");
}

/// Operator `Advance` and `Restart` start a new logical transition: `transitions` is bumped, so
/// the step they run derives a command id that differs from the previous step's. Otherwise the
/// receiving event store would drop the new command as a duplicate of the old one (a step that
/// failed after sending a command, then advanced to a compensation sending another to the same
/// aggregate). Holds for a failed, a completed and a cancelled instance.
pub async fn operator_advance_and_restart_start_a_new_command_id<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, first) = claim_workflow(h, t).await;
    let mut seen = vec![command_id(&first)];
    store
        .finish_step(claim, StepRecord::Failed { error: "x".into() }, t)
        .await
        .expect("finish_step");

    store
        .operate(
            op(
                id,
                Operation::Advance {
                    step: "Comp".into(),
                    state: json!({}),
                },
            ),
            t,
        )
        .await
        .expect("operate");
    let (claim, _, advanced_to) = claim_workflow(h, t).await;
    seen.push(command_id(&advanced_to));
    store
        .finish_step(claim, StepRecord::Failed { error: "y".into() }, t)
        .await
        .expect("finish_step");

    store
        .operate(op(id, Operation::Restart), t)
        .await
        .expect("operate");
    let (claim, _, restarted) = claim_workflow(h, t).await;
    seen.push(command_id(&restarted));
    store
        .finish_step(claim, StepRecord::Completed, t)
        .await
        .expect("finish_step");

    store
        .operate(
            op(
                id,
                Operation::Advance {
                    step: "Again".into(),
                    state: json!({}),
                },
            ),
            t,
        )
        .await
        .expect("operate");
    let (_, _, again) = claim_workflow(h, t).await;
    seen.push(command_id(&again));

    for (i, a) in seen.iter().enumerate() {
        for b in &seen[i + 1..] {
            assert_ne!(
                a, b,
                "two logical transitions derive one command id: {seen:?}"
            );
        }
    }
    assert_eq!(
        [
            first.meta.transitions,
            advanced_to.meta.transitions,
            restarted.meta.transitions,
            again.meta.transitions
        ],
        [0, 1, 2, 4],
        "every operator action bumps the count; the completed step bumped it once too"
    );
}

/// Operator `Retry` re-runs the same logical step, so it keeps `transitions` and the step
/// derives the same command id: a command the failed attempt already committed is then
/// recognised as a duplicate instead of being sent twice.
pub async fn operator_retry_keeps_the_command_id<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, first) = claim_workflow(h, t).await;
    store
        .finish_step(claim, StepRecord::Failed { error: "x".into() }, t)
        .await
        .expect("finish_step");
    store
        .operate(op(id, Operation::Retry), t)
        .await
        .expect("operate");
    let (_, _, retried) = claim_workflow(h, t).await;
    assert_eq!(command_id(&retried), command_id(&first));
    assert_eq!(retried.meta.transitions, first.meta.transitions);

    // A retry that fences a running worker keeps it as well.
    store
        .operate(op(id, Operation::Retry), t)
        .await
        .expect("operate");
    let (_, _, again) = claim_workflow(h, t).await;
    assert_eq!(command_id(&again), command_id(&first));
}

/// An applied operation id is `AlreadyApplied` for the same instance and action; `NotFound` and
/// `Invalid` do not consume the id. Reuse for another instance or another action is refused (see
/// `an_operation_id_spent_elsewhere_is_refused`).
pub async fn operation_ids_are_idempotent_and_errors_do_not_consume_them<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);

    let missing = op(Uuid::new_v4(), Operation::Retry);
    assert!(matches!(
        store.operate(missing.clone(), t).await,
        Err(FlowError::NotFound(_))
    ));

    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(claim, StepRecord::Completed, t)
        .await
        .expect("finish_step");
    let retry = op(id, Operation::Retry);
    assert!(matches!(
        store.operate(retry.clone(), t).await,
        Err(FlowError::Invalid(_))
    ));
    assert!(
        store
            .history(id, 10)
            .await
            .expect("history")
            .iter()
            .all(|e| e.operation_id.is_none()),
        "a rejected action leaves no trace"
    );

    // The id is still free: reuse it for a valid action.
    let restart = OperatorAction {
        operation: Operation::Restart,
        ..retry
    };
    assert_eq!(
        store.operate(restart.clone(), t).await.expect("operate"),
        OperationOutcome::Applied
    );
    assert_eq!(
        store.operate(restart.clone(), t).await.expect("operate"),
        OperationOutcome::AlreadyApplied
    );
    // The missing instance's id was never consumed.
    assert!(matches!(
        store.operate(missing, t).await,
        Err(FlowError::NotFound(_))
    ));
}

/// History is newest first, honours the limit, and is empty for an unknown subject.
pub async fn history_is_newest_first_and_limited<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    for _ in 0..3 {
        store
            .operate(op(id, Operation::Retry), t)
            .await
            .expect("operate");
    }
    let two = store.history(id, 2).await.expect("history");
    assert_eq!(two.len(), 2);
    assert!(two.iter().all(|e| e.kind == "operator.retry"));
    let all = store.history(id, 100).await.expect("history");
    assert_eq!(all.len(), 4);
    assert_eq!(all[3].kind, "saga.spawned", "oldest last");
    assert!(
        all.windows(2).all(|w| w[0].at >= w[1].at),
        "newest first: {all:?}"
    );
    assert_eq!(kinds(h, id).await[0], "saga.spawned");
    assert!(
        store
            .history(Uuid::new_v4(), 10)
            .await
            .expect("history")
            .is_empty()
    );
}

/// An operation id already used for another instance, or for another action on the same
/// instance, is refused with `Invalid` (not reported as applied), and nothing is done.
pub async fn an_operation_id_spent_elsewhere_is_refused<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let a = Uuid::new_v4();
    let b = Uuid::new_v4();
    spawn(h, a, t).await;
    spawn(h, b, t).await;
    let first = op(a, Operation::Retry);
    assert_eq!(
        store.operate(first.clone(), t).await.expect("operate"),
        OperationOutcome::Applied
    );

    let other_instance = OperatorAction {
        instance_id: b,
        ..first.clone()
    };
    assert!(matches!(
        store.operate(other_instance, t).await,
        Err(FlowError::Invalid(_))
    ));
    let other_action = OperatorAction {
        operation: Operation::terminate("no"),
        ..first.clone()
    };
    assert!(matches!(
        store.operate(other_action, t).await,
        Err(FlowError::Invalid(_))
    ));
    assert_ne!(
        instance(h, a).await.meta.status,
        WorkflowStatus::Cancelled,
        "the refused terminate did nothing"
    );
    assert!(
        store
            .history(b, 10)
            .await
            .expect("history")
            .iter()
            .all(|e| e.operation_id.is_none()),
        "the refused action left no trace on the other instance"
    );
    assert_eq!(
        store.operate(first, t).await.expect("operate"),
        OperationOutcome::AlreadyApplied
    );
}
