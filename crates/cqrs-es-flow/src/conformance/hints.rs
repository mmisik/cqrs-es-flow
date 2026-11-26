//! Polling and wake-up hint checks: a timer back into the same step (`Next::poll`), the optional
//! hint that makes it run sooner (armed like a wait, but a match only makes the instance due
//! now, woken with `Nudged`), and the history rule for poll rounds.

use serde_json::json;
use uuid::Uuid;

use super::Harness;
use super::support::{
    append, armed_hint, claim_all, claim_workflow, command_id, instance, kinds, now, op,
    run_matcher, secs, spawn, timer_step, wait_on,
};
use crate::store::{FlowStore, NextRun, Operation, StepRecord, WorkflowStatus};
use crate::workflow::Wake;

/// A poll is a timer back into the same step: the instance is `ready` at the interval, not due
/// before it, woken with `Timer`, and the round counts as a new logical transition (a new command
/// id for what the next round sends).
pub async fn a_poll_reruns_the_same_step_after_the_interval_with_a_new_transition<H: Harness>(
    h: &H,
) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, wake, first) = claim_workflow(h, t).await;
    assert_eq!(wake, Wake::Started);
    assert_eq!(first.meta.transitions, 0);
    let every = secs(30);
    // The same step, the same state: exactly what `Next::poll(self, ..)` records.
    store
        .finish_step(
            claim,
            StepRecord::Advanced {
                step: first.meta.step.clone(),
                state: first.state.clone(),
                compensating: false,
                next: NextRun::at(t + every),
            },
            t,
        )
        .await
        .expect("finish_step");

    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.step.as_str(), m.transitions, m.run_at),
        (WorkflowStatus::Ready, "Start", 1, Some(t + every))
    );
    assert!(
        claim_all(h, t + secs(29)).await.is_empty(),
        "not due before the interval"
    );
    let (claim, wake, second) = claim_workflow(h, t + every).await;
    assert_eq!(wake, Wake::Timer);
    assert_eq!(second.state, first.state, "the state is the same");
    assert_ne!(
        command_id(&first),
        command_id(&second),
        "the next round is a new logical transition: its commands get new ids"
    );

    store
        .finish_step(
            claim,
            StepRecord::Advanced {
                step: second.meta.step.clone(),
                state: second.state.clone(),
                compensating: false,
                next: NextRun::at(t + every + every),
            },
            t + every,
        )
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.transitions, 2);
}

/// Without a hint a poll runs only at its interval, whatever happens in the log.
pub async fn a_poll_without_a_hint_runs_only_at_the_interval<H: Harness>(h: &H) {
    let t = now(h);
    let id = armed_hint(h, None, t + secs(30)).await;
    append(h, "w1", 1).await;
    assert_eq!(run_matcher(h).await, 0, "nothing is armed to match");
    assert!(claim_all(h, t + secs(29)).await.is_empty());
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at),
        (WorkflowStatus::Ready, Some(t + secs(30)))
    );
    let (_, wake, _) = claim_workflow(h, t + secs(30)).await;
    assert_eq!(wake, Wake::Timer);
}

/// An event after the boundary that matches the hint makes the instance due now and wakes it with
/// `Nudged`: it carries no event, the state and the step are untouched, no history is written,
/// and the hint is spent. Events that do not match do nothing.
pub async fn a_matching_event_after_the_boundary_nudges<H: Harness>(h: &H) {
    let t = now(h);
    let id = armed_hint(h, Some(wait_on("w1", &["Reset"])), t + secs(3600)).await;
    let before = instance(h, id).await;
    let history_before = kinds(h, id).await;
    assert_eq!(history_before, ["saga.spawned", "step.advanced"]);
    assert!(
        claim_all(h, t + secs(10)).await.is_empty(),
        "a hinted timer is not due"
    );

    append(h, "w2", 1).await; // other aggregate
    append(h, "w1", 1).await; // right aggregate, event type not listed
    assert_eq!(run_matcher(h).await, 0, "no match yet");
    assert_eq!(instance(h, id).await.meta.run_at, Some(t + secs(3600)));

    super::support::reset(h, "w1").await;
    assert_eq!(
        run_matcher(h).await,
        1,
        "the matching event nudges the instance"
    );
    let after = instance(h, id).await;
    assert_eq!(after.meta.status, WorkflowStatus::Ready);
    assert_eq!(after.meta.run_at, Some(t), "due now, not at the interval");
    assert_eq!(after.meta.transitions, before.meta.transitions);
    assert_eq!(after.meta.step, before.meta.step);
    assert_eq!(
        after.state, before.state,
        "a nudge does not change the state"
    );

    let (_, wake, _) = claim_workflow(h, t).await;
    assert_eq!(wake, Wake::Nudged, "no payload, only the reason to run");
    assert_eq!(
        kinds(h, id).await,
        history_before,
        "a nudge writes no history"
    );
    super::support::reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0, "the hint was spent");
}

/// An event committed before the boundary (the first claim of the transition that returned the
/// poll) does not nudge, neither when the matcher already passed it nor when it is still behind.
pub async fn an_event_committed_before_the_boundary_does_not_nudge<H: Harness>(h: &H) {
    let t = now(h);
    // Consumed by the matcher before the transition began.
    super::support::reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0);
    // Committed before the claim, but the matcher is still behind.
    super::support::reset(h, "w1").await;
    let id = armed_hint(h, Some(wait_on("w1", &["Reset"])), t + secs(3600)).await;
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at),
        (WorkflowStatus::Ready, Some(t + secs(3600))),
        "arming the hint found nothing after the boundary"
    );
    assert_eq!(
        run_matcher(h).await,
        0,
        "the lagging matcher reaches an event from before the boundary"
    );
    assert_eq!(instance(h, id).await.meta.run_at, Some(t + secs(3600)));
    assert!(claim_all(h, t + secs(10)).await.is_empty());

    super::support::reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 1);
    assert_eq!(instance(h, id).await.meta.run_at, Some(t));
}

/// The step that returned the poll sends a command whose event the matcher passes before the hint
/// exists: arming finds it after the boundary and nudges at once, as a wait would wake.
pub async fn arming_a_hint_catches_up_an_event_committed_since_the_boundary<H: Harness>(h: &H) {
    let t = now(h);
    append(h, "w1", 1).await; // before the claim: must not match
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    super::support::reset(h, "w1").await; // during the step
    assert_eq!(
        run_matcher(h).await,
        0,
        "no hint yet: the matcher passes the event"
    );
    let armed_at = t + secs(1);
    h.store()
        .finish_step(
            claim,
            timer_step("Poll", t + secs(3600), Some(wait_on("w1", &["Reset"]))),
            armed_at,
        )
        .await
        .expect("finish_step");

    let m = instance(h, id).await.meta;
    assert_eq!(m.status, WorkflowStatus::Ready);
    assert_eq!(
        m.run_at,
        Some(armed_at),
        "due now: the catch-up scan nudged"
    );
    let (_, wake, _) = claim_workflow(h, armed_at).await;
    assert_eq!(wake, Wake::Nudged);
    super::support::reset(h, "w1").await;
    assert_eq!(
        run_matcher(h).await,
        0,
        "the hint was consumed by the catch-up"
    );
}

/// An event the matcher has not reached when the hint is armed is left to the matcher, which
/// nudges when it gets there.
pub async fn arming_a_hint_leaves_events_the_matcher_has_not_reached_to_the_matcher<H: Harness>(
    h: &H,
) {
    let t = now(h);
    assert_eq!(run_matcher(h).await, 0, "the matcher starts at the head");
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    super::support::reset(h, "w1").await; // logged during the step, the matcher is behind
    h.store()
        .finish_step(
            claim,
            timer_step("Poll", t + secs(3600), Some(wait_on("w1", &["Reset"]))),
            t,
        )
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.run_at, Some(t + secs(3600)));
    assert_eq!(run_matcher(h).await, 1);
    assert_eq!(instance(h, id).await.meta.run_at, Some(t));
    let (_, wake, _) = claim_workflow(h, t).await;
    assert_eq!(wake, Wake::Nudged);
}

/// A hint belongs to the transition that armed it: once the instance has moved on (here by an
/// operator advance) an event it matched does not nudge the later transition.
pub async fn a_hint_from_a_previous_transition_does_not_nudge<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = armed_hint(h, Some(wait_on("w1", &["Reset"])), t + secs(3600)).await;
    store
        .operate(
            op(
                id,
                Operation::Advance {
                    step: "Other".into(),
                    state: json!({ "payload": "secret-state-Other" }),
                },
            ),
            t,
        )
        .await
        .expect("operate");
    let (claim, wake, _) = claim_workflow(h, t).await;
    assert_eq!(wake, Wake::Continued);
    // The new transition polls without a hint.
    store
        .finish_step(claim, timer_step("Other", t + secs(3600), None), t)
        .await
        .expect("finish_step");

    super::support::reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0, "the old transition's hint is gone");
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at),
        (WorkflowStatus::Ready, Some(t + secs(3600)))
    );
    assert!(claim_all(h, t + secs(10)).await.is_empty());
}

/// The hint is dropped when the state is left: by the claim that runs the step, by completion,
/// by termination. A later round with no hint of its own is not nudged by the old one.
pub async fn leaving_the_state_drops_the_hint<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let spec = wait_on("w1", &["Reset"]);

    // Running the step spends the hint: an event during the run, or after a transient failure
    // that runs the same transition again, is not a nudge.
    let id = armed_hint(h, Some(spec.clone()), t + secs(60)).await;
    let (claim, wake, _) = claim_workflow(h, t + secs(60)).await;
    assert_eq!(wake, Wake::Timer);
    super::support::reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0, "the instance is running: no nudge");
    store
        .finish_step(
            claim,
            StepRecord::retry("flaky", t + secs(600)),
            t + secs(60),
        )
        .await
        .expect("finish_step");
    super::support::reset(h, "w1").await;
    assert_eq!(
        run_matcher(h).await,
        0,
        "the spent hint does not nudge the retry"
    );
    assert_eq!(instance(h, id).await.meta.run_at, Some(t + secs(600)));
    let (claim, _, _) = claim_workflow(h, t + secs(600)).await;
    store
        .finish_step(
            claim,
            timer_step("Poll", t + secs(3600), None),
            t + secs(600),
        )
        .await
        .expect("finish_step");
    super::support::reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0, "the next round has no hint");
    assert_eq!(instance(h, id).await.meta.run_at, Some(t + secs(3600)));

    let done = armed_hint(h, Some(spec.clone()), t + secs(60)).await;
    let (claim, _, _) = claim_workflow(h, t + secs(60)).await;
    store
        .finish_step(claim, StepRecord::Completed, t + secs(60))
        .await
        .expect("finish_step");
    let stopped = armed_hint(h, Some(spec), t + secs(3600)).await;
    store
        .operate(
            op(
                stopped,
                Operation::Terminate {
                    reason: "stop".into(),
                },
            ),
            t,
        )
        .await
        .expect("operate");
    super::support::reset(h, "w1").await;
    assert_eq!(run_matcher(h).await, 0);
    assert_eq!(
        instance(h, done).await.meta.status,
        WorkflowStatus::Completed
    );
    let m = instance(h, stopped).await.meta;
    assert_eq!((m.status, m.run_at), (WorkflowStatus::Cancelled, None));
}

/// A poll round that returns to the same step with an unchanged state writes no `step.advanced`
/// history and bumps the instance's `polls`; a round that changes the state or the step records
/// history as usual and resets `polls`, and so does an operator move.
pub async fn an_unchanged_state_poll_bumps_polls_and_writes_no_history<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (mut claim, _, mut record) = claim_workflow(h, t).await;
    let mut at = t;
    let round = |step: &str, state: serde_json::Value| StepRecord::Advanced {
        step: step.to_owned(),
        state,
        compensating: false,
        next: NextRun::at(t + secs(1)),
    };

    // Two unchanged rounds: counted, not recorded.
    for expected in 1..=2u32 {
        store
            .finish_step(claim, round(&record.meta.step, record.state.clone()), at)
            .await
            .expect("finish_step");
        let m = instance(h, id).await.meta;
        assert_eq!((m.polls, m.transitions), (expected, u64::from(expected)));
        assert_eq!(
            kinds(h, id).await,
            ["saga.spawned"],
            "a poll round writes no history"
        );
        at = t + secs(1);
        (claim, _, record) = claim_workflow(h, at).await;
    }

    store
        .finish_step(claim, round("Start", json!({ "payload": "changed" })), at)
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!((m.polls, m.transitions), (0, 3));
    assert_eq!(kinds(h, id).await, ["saga.spawned", "step.advanced"]);
    (claim, _, record) = claim_workflow(h, at).await;

    // One unchanged round, then another step.
    store
        .finish_step(claim, round("Start", record.state.clone()), at)
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.polls, 1);
    assert_eq!(kinds(h, id).await, ["saga.spawned", "step.advanced"]);
    (claim, _, record) = claim_workflow(h, at).await;
    store
        .finish_step(claim, round("Other", record.state.clone()), at)
        .await
        .expect("finish_step");
    assert_eq!(
        instance(h, id).await.meta.polls,
        0,
        "another step resets it"
    );
    assert_eq!(
        kinds(h, id).await,
        ["saga.spawned", "step.advanced", "step.advanced"]
    );

    // Only a timer back into the same step is a poll round: an unchanged state reached with
    // `Next::go` is an ordinary transition and resets the counter.
    (claim, _, record) = claim_workflow(h, at).await;
    store
        .finish_step(claim, round("Other", record.state.clone()), at)
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.polls, 1);
    (claim, _, record) = claim_workflow(h, at).await;
    store
        .finish_step(
            claim,
            StepRecord::advanced("Other", record.state.clone(), false, NextRun::Now),
            at,
        )
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!(m.polls, 0, "only timers are poll rounds");
    assert_eq!(kinds(h, id).await.len(), 4);

    (claim, _, record) = claim_workflow(h, at).await;
    store
        .finish_step(claim, round("Other", record.state.clone()), at)
        .await
        .expect("finish_step");
    assert_eq!(instance(h, id).await.meta.polls, 1);
    store
        .operate(op(id, Operation::Restart), at)
        .await
        .expect("operate");
    assert_eq!(instance(h, id).await.meta.polls, 0);
}
