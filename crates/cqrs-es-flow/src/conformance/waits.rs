//! Wait checks: arming, the live matcher, catch-up at arming, expiry, and the per-transition
//! event boundary (kept across retries and lease recovery, fresh for every new transition).

use uuid::Uuid;

use super::Harness;
use super::support::{
    advanced, append, armed, claim_all, claim_workflow, instance, kinds, now, reset, run_matcher,
    secs, spawn, wait_on, wait_step,
};
use crate::store::{FlowStore, NextRun, StepRecord, WorkflowStatus};
use crate::workflow::{AwaitSpec, Wake};

/// An armed wait is woken by an event of its aggregate (and listed event types) and by nothing
/// else; the wake carries the event; the wait is then gone.
pub async fn a_wait_is_woken_only_by_a_matching_event<H: Harness>(h: &H) {
    let t = now(h);
    let id = armed(h, wait_on("w1", &["Reset"]), Some(t + secs(1800))).await;
    let wrong_type = armed(
        h,
        AwaitSpec {
            aggregate_type: "NotACounter".into(),
            aggregate_id: "w1".into(),
            event_types: Vec::new(),
        },
        None,
    )
    .await;
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at),
        (WorkflowStatus::Waiting, Some(t + secs(1800)))
    );
    assert!(
        claim_all(h, t + secs(10)).await.is_empty(),
        "a wait is not due"
    );

    reset(h, "w2").await; // other aggregate
    assert_eq!(run_matcher(h).await, 0, "wrong aggregate id");
    append(h, "w1", 1).await; // right aggregate, event type not listed
    assert_eq!(run_matcher(h).await, 0, "wrong event type");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Waiting);

    reset(h, "w1").await;
    assert_eq!(
        run_matcher(h).await,
        1,
        "the matching event wakes exactly one wait"
    );
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Ready);
    assert_eq!(
        instance(h, wrong_type).await.meta.status,
        WorkflowStatus::Waiting,
        "a wait on another aggregate type is not woken"
    );
    let (claim, wake, _) = claim_workflow(h, t).await;
    let Wake::Event(event) = wake else {
        panic!("expected an event wake, got {wake:?}");
    };
    assert_eq!(
        (
            event.aggregate_id.as_str(),
            event.event_type.as_str(),
            event.sequence
        ),
        ("w1", "Reset", 2)
    );
    assert_eq!(claim.attempt, 1, "the advance reset the attempts");

    reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0, "a woken wait is removed");
    assert_eq!(
        kinds(h, id).await,
        ["saga.spawned", "step.advanced", "step.woken"]
    );
}

/// An empty event type list matches every event of the aggregate.
pub async fn an_empty_event_type_list_matches_any_event<H: Harness>(h: &H) {
    let id = armed(h, wait_on("w1", &[]), None).await;
    append(h, "w1", 1).await;
    assert_eq!(run_matcher(h).await, 1);
    let (_, wake, record) = claim_workflow(h, now(h)).await;
    assert_eq!(record.meta.id, id);
    assert!(
        matches!(&wake, Wake::Event(e) if e.event_type == "Added"),
        "{wake:?}"
    );
}

/// A wait with an expiry becomes due at it and runs with `WaitExpired`; its wait is dropped, so
/// a late event wakes nothing.
pub async fn a_wait_expiry_wakes_with_wait_expired_and_drops_the_wait<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = armed(h, wait_on("w1", &["Reset"]), Some(t + secs(1800))).await;
    assert!(claim_all(h, t + secs(1799)).await.is_empty());
    let (claim, wake, record) = claim_workflow(h, t + secs(1800)).await;
    assert_eq!(
        (wake, record.meta.status),
        (Wake::WaitExpired, WorkflowStatus::Running)
    );
    assert_eq!(claim.attempt, 1);

    reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0, "the expired wait is gone");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Running);
    store
        .finish_step(claim, StepRecord::Completed, t + secs(1800))
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Completed);
}

/// The step's own command produces the awaited event before the wait exists and the matcher has
/// already passed it: arming wakes at once with the first matching event logged since the first
/// claim (not with one from before it).
pub async fn arming_a_wait_catches_up_events_logged_since_the_claim<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    append(h, "w1", 1).await; // before the claim: must not match
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    append(h, "w1", 2).await; // during the step: sequences 2 and 3
    assert_eq!(run_matcher(h).await, 0, "no wait yet");
    store
        .finish_step(
            claim,
            wait_step(wait_on("w1", &["Added"]), Some(t + secs(3600))),
            t + secs(1),
        )
        .await
        .expect("finish_step");

    let m = instance(h, id).await.meta;
    assert_eq!(m.status, WorkflowStatus::Ready, "woken immediately");
    assert_eq!(m.run_at, Some(t + secs(1)));
    let (_, wake, _) = claim_workflow(h, t + secs(1)).await;
    let Wake::Event(event) = wake else {
        panic!("expected an event wake, got {wake:?}");
    };
    assert_eq!(
        event.sequence, 2,
        "the first event after the claim, not the one before it"
    );
    assert_eq!(run_matcher(h).await, 0, "the wait was consumed");
    assert_eq!(
        kinds(h, id).await,
        ["saga.spawned", "step.advanced", "step.woken"]
    );
}

/// Events the matcher has not reached when the wait is armed are left to the matcher, which
/// wakes the wait when it gets there.
pub async fn arming_leaves_events_the_matcher_has_not_reached_to_the_matcher<H: Harness>(h: &H) {
    let t = now(h);
    // The matcher is running (its first start may skip the existing log, see runtime.md), and it
    // is behind only for what is logged from here on.
    assert_eq!(run_matcher(h).await, 0, "the matcher starts at the head");
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    append(h, "w1", 1).await; // logged during the step, matcher is behind
    h.store()
        .finish_step(claim, wait_step(wait_on("w1", &["Added"]), None), t)
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Waiting);
    assert_eq!(run_matcher(h).await, 1);
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Ready);
}

/// Spawns an instance, claims it (opening its transition's boundary) and appends one event to
/// `w1` that the matcher consumes with no wait armed. Returns the claim.
async fn claim_then_event<H: Harness>(h: &H) -> (Uuid, crate::store::Claim) {
    let id = Uuid::new_v4();
    spawn(h, id, now(h)).await;
    let (claim, _, _) = claim_workflow(h, now(h)).await;
    append(h, "w1", 1).await;
    assert_eq!(run_matcher(h).await, 0, "no wait is armed yet");
    (id, claim)
}

/// The boundary survives a retry: attempt 2 arms a wait and still sees the event attempt 1
/// produced.
pub async fn a_retry_keeps_the_boundary<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let (id, first) = claim_then_event(h).await;
    store
        .finish_step(
            first,
            StepRecord::Retry {
                error: "flaky".into(),
                run_at: t,
            },
            t,
        )
        .await
        .expect("finish_step");
    let (second, wake, _) = claim_workflow(h, t).await;
    assert_eq!((second.attempt, wake), (2, Wake::Started));
    store
        .finish_step(second, wait_step(wait_on("w1", &["Added"]), None), t)
        .await
        .expect("finish_step");
    assert_eq!(
        instance(h, id).await.meta.status,
        WorkflowStatus::Ready,
        "woken by the first attempt's event"
    );
    let (_, wake, _) = claim_workflow(h, t).await;
    assert!(
        matches!(&wake, Wake::Event(e) if e.sequence == 1),
        "{wake:?}"
    );
}

/// The boundary survives lease recovery: the worker that takes over after the lease expired
/// still sees the event the first worker produced.
pub async fn lease_recovery_keeps_the_boundary<H: Harness>(h: &H) {
    let t = now(h);
    let (id, first) = claim_then_event(h).await;
    let later = t + secs(61);
    let (second, _, record) = claim_workflow(h, later).await;
    assert_ne!(first.token, second.token);
    assert_eq!(record.meta.status, WorkflowStatus::Running);
    h.store()
        .finish_step(second, wait_step(wait_on("w1", &["Added"]), None), later)
        .await
        .expect("finish_step");
    assert_eq!(
        instance(h, id).await.meta.status,
        WorkflowStatus::Ready,
        "woken by the first worker's event"
    );
}

/// An event from before the first claim never wakes the wait, neither through the catch-up scan
/// at arming nor through the live matcher that reaches it later.
pub async fn an_event_from_before_the_first_claim_never_wakes_the_wait<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);

    // Catch-up path: the matcher consumed the old event before the wait was armed.
    append(h, "w1", 1).await;
    assert_eq!(run_matcher(h).await, 0);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(
            claim,
            StepRecord::Retry {
                error: "flaky".into(),
                run_at: t,
            },
            t,
        )
        .await
        .expect("finish_step");
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(
            claim,
            wait_step(wait_on("w1", &["Added"]), None),
            t + secs(1),
        )
        .await
        .expect("finish_step");
    assert_eq!(
        instance(h, id).await.meta.status,
        WorkflowStatus::Waiting,
        "the catch-up scan ignores events from before the first claim"
    );
    append(h, "w1", 1).await;
    assert_eq!(run_matcher(h).await, 1, "a genuinely new event wakes it");
}

/// Same, through the live matcher: it is still behind when the wait is armed and reaches the
/// old event afterwards.
pub async fn a_lagging_matcher_does_not_wake_a_wait_with_an_old_event<H: Harness>(h: &H) {
    let t = now(h);
    append(h, "w1", 1).await; // old, and the matcher has not consumed it
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    h.store()
        .finish_step(claim, wait_step(wait_on("w1", &["Added"]), None), t)
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Waiting);
    assert_eq!(
        run_matcher(h).await,
        0,
        "the old event predates the transition"
    );
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Waiting);
    append(h, "w1", 1).await;
    assert_eq!(run_matcher(h).await, 1);
}

/// Advancing starts a new transition with a fresh boundary: an event logged during the previous
/// step is not after the next step's first claim.
pub async fn a_new_transition_takes_a_fresh_boundary<H: Harness>(h: &H) {
    let t = now(h);
    let (id, first) = claim_then_event(h).await;
    h.store()
        .finish_step(first, advanced("Next", NextRun::Now), t)
        .await
        .expect("finish_step");
    let (second, wake, _) = claim_workflow(h, t).await;
    assert_eq!(wake, Wake::Continued);
    h.store()
        .finish_step(second, wait_step(wait_on("w1", &["Added"]), None), t)
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Waiting);
}

/// A claim of an expired wait starts a new transition: its boundary is taken at that claim, so
/// an event logged while the instance was waiting is not after it.
pub async fn an_expired_wait_starts_a_new_transition_with_a_fresh_boundary<H: Harness>(h: &H) {
    let t = now(h);
    let id = armed(h, wait_on("w1", &["Reset"]), Some(t + secs(100))).await;
    append(h, "x", 1).await; // logged while waiting, matches nothing
    assert_eq!(run_matcher(h).await, 0);
    let (claim, wake, _) = claim_workflow(h, t + secs(100)).await;
    assert_eq!(wake, Wake::WaitExpired);
    h.store()
        .finish_step(
            claim,
            wait_step(wait_on("x", &["Added"]), None),
            t + secs(100),
        )
        .await
        .expect("finish_step");
    assert_eq!(
        instance(h, id).await.meta.status,
        WorkflowStatus::Waiting,
        "the event predates the expiry transition's first claim"
    );
}

/// Re-claims `id` after `operation`, arms a wait on `w1` and returns the instance's status.
async fn status_after_operator<H: Harness>(
    h: &H,
    id: Uuid,
    operation: crate::store::Operation,
) -> WorkflowStatus {
    let t = now(h);
    h.store()
        .operate(super::support::op(id, operation), t)
        .await
        .expect("operate");
    let (claim, _, _) = claim_workflow(h, t).await;
    h.store()
        .finish_step(claim, wait_step(wait_on("w1", &["Added"]), None), t)
        .await
        .expect("finish_step");
    instance(h, id).await.meta.status
}

/// An operator retry re-runs the same logical transition, so the boundary is kept.
pub async fn operator_retry_keeps_the_boundary<H: Harness>(h: &H) {
    let (id, _claim) = claim_then_event(h).await;
    assert_eq!(
        status_after_operator(h, id, crate::store::Operation::Retry).await,
        WorkflowStatus::Ready,
        "woken by the event logged before the retry"
    );
}

/// A failed step keeps its boundary, so an operator retry of it still sees the event the failed
/// attempt produced.
pub async fn an_operator_retry_of_a_failed_step_keeps_the_boundary<H: Harness>(h: &H) {
    let (id, claim) = claim_then_event(h).await;
    h.store()
        .finish_step(
            claim,
            StepRecord::Failed {
                error: "nope".into(),
            },
            now(h),
        )
        .await
        .expect("finish_step");
    assert_eq!(
        status_after_operator(h, id, crate::store::Operation::Retry).await,
        WorkflowStatus::Ready
    );
}

/// An operator restart starts over: a fresh boundary, so earlier events do not count.
pub async fn operator_restart_clears_the_boundary<H: Harness>(h: &H) {
    let (id, _claim) = claim_then_event(h).await;
    assert_eq!(
        status_after_operator(h, id, crate::store::Operation::Restart).await,
        WorkflowStatus::Waiting
    );
}

/// An operator advance starts a new transition: a fresh boundary, so earlier events do not
/// count.
pub async fn operator_advance_clears_the_boundary<H: Harness>(h: &H) {
    let (id, _claim) = claim_then_event(h).await;
    let advance = crate::store::Operation::Advance {
        step: "Start".into(),
        state: serde_json::json!({}),
    };
    assert_eq!(
        status_after_operator(h, id, advance).await,
        WorkflowStatus::Waiting
    );
}
