//! End-to-end behaviour of the worker over `MemFlowStore` and `ManualClock`.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::*;
use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use cqrs_es_flow::store::{FlowStore, WorkflowStatus};

fn checkout(w: &World) -> CheckoutWorkflow {
    CheckoutWorkflow {
        orders: Arc::clone(&w.orders),
        window: chrono::Duration::minutes(30),
    }
}

fn checkout_worker(w: &World) -> Worker {
    w.builder()
        .workflow(checkout(w))
        .starter(CheckoutStarter)
        .build()
        .unwrap()
}

// ---- end to end -----------------------------------------------------------------------------

#[tokio::test]
async fn checkout_confirms_when_payment_is_captured() {
    let w = World::new();
    let rt = checkout_worker(&w);
    w.place("o1").await;

    let report = rt.run_once().await.unwrap();
    assert_eq!(report.events_handled, 1, "the starter handled Placed");
    assert_eq!(report.steps_run, 1, "Begin ran");
    let inst = w.only("checkout");
    assert_eq!(inst.meta.status, WorkflowStatus::Waiting);
    assert_eq!(inst.meta.step, "WaitPay");
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0, "still waiting");

    // Another payment's event does not wake it.
    w.payments.execute("pay-other", Capture(1)).await.unwrap();
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);

    w.payments.execute("pay-o1", Capture(10)).await.unwrap();
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.steps_run, 2, "WaitPay then Confirm");

    let inst = w.only("checkout");
    assert_eq!(inst.meta.status, WorkflowStatus::Completed);
    assert_eq!(w.order_events("o1"), ["Placed", "Confirmed"]);

    let confirmed = w
        .store
        .log()
        .into_iter()
        .find(|e| e.event_type == "Confirmed")
        .unwrap();
    assert!(command_id_of(&confirmed).is_some());
    assert_eq!(confirmed.metadata_str("flow.saga"), Some("checkout"));
    assert_eq!(
        confirmed.metadata_str("flow.instance_id"),
        Some(inst.meta.id.to_string().as_str())
    );

    let history = w.store.history(inst.meta.id, 50).await.unwrap();
    assert_eq!(history.last().unwrap().detail["saga"], "checkout");
    let kinds: Vec<_> = history.iter().rev().map(|h| h.kind.as_str()).collect();
    assert_eq!(
        kinds,
        [
            "saga.spawned",
            "step.advanced",
            "step.woken",
            "step.advanced",
            "step.completed"
        ]
    );

    let serialized = serde_json::to_value(&inst.meta).unwrap();
    assert_eq!(serialized["saga"], "checkout");
    assert!(serialized.get("workflow").is_none());
    assert_eq!(
        serde_json::from_value::<cqrs_es_flow::store::InstanceMeta>(serialized).unwrap(),
        inst.meta
    );
}

#[tokio::test]
async fn checkout_compensates_when_the_wait_expires() {
    let w = World::new();
    let rt = checkout_worker(&w);
    w.place("o1").await;
    rt.run_once().await.unwrap();

    w.clock.advance(Duration::from_secs(29 * 60));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0, "not yet");
    assert_eq!(w.only("checkout").meta.status, WorkflowStatus::Waiting);

    w.clock.advance(Duration::from_secs(60));
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.steps_run, 2, "WaitPay (expired) then Compensate");
    assert_eq!(w.only("checkout").meta.status, WorkflowStatus::Completed);
    assert_eq!(w.order_events("o1"), ["Placed", "Cancelled"]);

    w.payments.execute("pay-o1", Capture(10)).await.unwrap();
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);
}

#[tokio::test]
async fn an_event_that_arrives_while_the_step_runs_is_not_missed() {
    // The workflow's own command may produce the awaited event before the wait is armed.
    let w = World::new();
    let payments = Arc::clone(&w.payments);

    struct PayThenWait(Payments);
    impl Workflow for PayThenWait {
        const NAME: &'static str = "pay_then_wait";
        type State = ProbeState;
        async fn step(
            &self,
            ctx: &StepCtx,
            state: ProbeState,
            wake: Wake,
        ) -> Result<Next<ProbeState>, StepError> {
            match wake {
                Wake::Started => {
                    self.0
                        .execute("pay-x", Capture(5))
                        .await
                        .map_err(StepError::from_aggregate)?;
                    let on = AwaitSpec::on::<Payment>("pay-x");
                    Ok(Next::await_event(
                        state,
                        on,
                        Some(ctx.now() + chrono::Duration::hours(1)),
                    ))
                }
                Wake::Event(_) => Ok(Next::done()),
                other => Err(StepError::fatal(other.kind())),
            }
        }
    }
    struct Starter;
    impl WorkflowStarter for Starter {
        type Workflow = PayThenWait;
        const NAME: &'static str = "pay_then_wait_starter";
        fn filter(&self) -> Filter {
            Filter::aggregate::<Order>()
        }
        fn start(&self, event: &LogEvent) -> Option<Start<ProbeState>> {
            Some(Start::from_event::<PayThenWait>(
                event,
                ProbeState::Probe { label: "x".into() },
            ))
        }
    }
    let rt = w
        .builder()
        .workflow(PayThenWait(payments))
        .starter(Starter)
        .build()
        .unwrap();
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let inst = w.only("pay_then_wait");
    assert_eq!(inst.meta.status, WorkflowStatus::Completed, "{inst:?}");
}

#[tokio::test]
async fn a_retried_step_still_wakes_on_the_event_its_first_attempt_produced() {
    // Attempt 1 sends the command and fails; the matcher passes the event before attempt 2
    // arms the wait. The boundary of the transition is the first claim, so the retry wakes.
    let w = World::new();
    let payments = Arc::clone(&w.payments);

    struct PayFailThenWait(Payments);
    impl Workflow for PayFailThenWait {
        const NAME: &'static str = "pay_fail_then_wait";
        type State = ProbeState;
        async fn step(
            &self,
            ctx: &StepCtx,
            state: ProbeState,
            wake: Wake,
        ) -> Result<Next<ProbeState>, StepError> {
            match wake {
                Wake::Started if ctx.attempt() == 1 => {
                    self.0
                        .execute("pay-x", Capture(5))
                        .await
                        .map_err(StepError::from_aggregate)?;
                    Err(StepError::transient("flaky after the command"))
                }
                Wake::Started => Ok(Next::await_event(
                    state,
                    AwaitSpec::on::<Payment>("pay-x"),
                    Some(ctx.now() + chrono::Duration::hours(1)),
                )),
                Wake::Event(_) => Ok(Next::done()),
                other => Err(StepError::fatal(other.kind())),
            }
        }
    }
    struct Starter;
    impl WorkflowStarter for Starter {
        type Workflow = PayFailThenWait;
        const NAME: &'static str = "pay_fail_then_wait_starter";
        fn filter(&self) -> Filter {
            Filter::aggregate::<Order>()
        }
        fn start(&self, event: &LogEvent) -> Option<Start<ProbeState>> {
            Some(Start::from_event::<PayFailThenWait>(
                event,
                ProbeState::Probe { label: "x".into() },
            ))
        }
    }
    let rt = w
        .builder()
        .workflow(PayFailThenWait(payments))
        .starter(Starter)
        .build()
        .unwrap();
    w.place("o1").await;
    rt.run_once().await.unwrap();
    assert_eq!(
        w.only("pay_fail_then_wait").meta.status,
        WorkflowStatus::Ready,
        "attempt 1 failed and will be retried"
    );

    w.clock.advance(Duration::from_secs(10));
    rt.run_once().await.unwrap();
    let inst = w.only("pay_fail_then_wait");
    assert_eq!(inst.meta.status, WorkflowStatus::Completed, "{inst:?}");
}

// ---- timers ---------------------------------------------------------------------------------

#[tokio::test]
async fn sleep_and_until_run_only_after_the_clock_passes() {
    let w = World::new();
    let start = w.clock.now();
    let until = start + chrono::Duration::hours(3);
    let rt = w
        .builder()
        .workflow(ProbeWorkflow::new(script(move |ctx, wake| {
            match (ctx.transition(), wake) {
                (0, _) => Behavior::SleepFor(Duration::from_secs(3600)),
                (1, Wake::Timer) => Behavior::UntilAt(until),
                (2, Wake::Timer) => Behavior::Done,
                (t, w) => panic!("unexpected {t} {w:?}"),
            }
        })))
        .starter(ProbeStarter)
        .build()
        .unwrap();
    w.place("o1").await;
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(inst.meta.run_at, Some(start + chrono::Duration::hours(1)));

    w.clock.advance(Duration::from_secs(3599));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);
    w.clock.advance(Duration::from_secs(1));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    assert_eq!(w.only("probe").meta.run_at, Some(until));

    w.clock.advance(Duration::from_secs(2 * 3600 - 1));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);
    w.clock.advance(Duration::from_secs(1));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Completed);
}

#[tokio::test]
async fn a_go_loop_is_bounded() {
    let w = World::new();
    let rt = w
        .builder()
        .workflow(ProbeWorkflow::new(script(|_, _| Behavior::Go)))
        .starter(ProbeStarter)
        .build()
        .unwrap();
    w.place("o1").await;
    let err = rt.run_once().await.unwrap_err();
    assert!(err.to_string().contains("10000"), "{err}");
}

// ---- retries --------------------------------------------------------------------------------

fn probe_worker(w: &World, workflow: ProbeWorkflow) -> Worker {
    w.builder()
        .workflow(workflow)
        .starter(ProbeStarter)
        .build()
        .unwrap()
}

#[tokio::test]
async fn transient_errors_back_off_and_fail_after_max_attempts() {
    let w = World::new();
    let t0 = w.clock.now();
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Transient("db down".into())))
        .with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;

    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(inst.meta.run_at, Some(t0 + chrono::Duration::seconds(10)));
    assert_eq!(inst.meta.last_error.as_deref(), Some("db down"));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0, "backing off");

    w.clock.advance(Duration::from_secs(10));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    let inst = w.only("probe");
    assert_eq!(
        inst.meta.run_at,
        Some(t0 + chrono::Duration::seconds(10 + 20))
    );

    w.clock.advance(Duration::from_secs(20));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("db down"));

    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);
    let attempts: Vec<u32> = calls.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [1, 2, 3]);
}

#[tokio::test]
async fn fatal_errors_fail_immediately() {
    let w = World::new();
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Fatal("bad data".into())));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("bad data"));
    assert_eq!(calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn next_fail_fails_the_instance() {
    let w = World::new();
    let rt = probe_worker(
        &w,
        ProbeWorkflow::new(script(|_, _| Behavior::Fail("nope".into()))),
    );
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("nope"));
}

#[tokio::test]
async fn retry_after_overrides_the_backoff() {
    let w = World::new();
    let t0 = w.clock.now();
    let rt = probe_worker(
        &w,
        ProbeWorkflow::new(script(|ctx, _| {
            if ctx.attempt() == 1 {
                Behavior::RetryAfter(Duration::from_secs(45))
            } else {
                Behavior::Done
            }
        })),
    );
    w.place("o1").await;
    rt.run_once().await.unwrap();
    assert_eq!(
        w.only("probe").meta.run_at,
        Some(t0 + chrono::Duration::seconds(45))
    );
    w.clock.advance(Duration::from_secs(44));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);
    w.clock.advance(Duration::from_secs(1));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Completed);
}

#[tokio::test]
async fn a_worker_without_the_workflow_leaves_it_alone_and_spends_no_attempts() {
    let w = World::new();
    // An older worker in a rolling deploy: its starter spawns probes, but it has no probe
    // workflow registered. Before routed claims it took the instance, failed to route it and
    // retried it later, each claim counting as an attempt.
    let old = w.builder().starter(ProbeStarter).build().unwrap();
    w.place("o1").await;
    for _ in 0..6 {
        assert_eq!(old.run_once().await.unwrap().steps_run, 0);
        w.clock.advance(Duration::from_secs(3600));
    }
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(inst.meta.attempts, 0, "never claimed");
    assert_eq!(inst.meta.last_error, None);

    // The upgraded worker runs the step on its first attempt, with the whole budget left.
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Done)).with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let new = probe_worker(&w, workflow);
    assert_eq!(new.run_once().await.unwrap().steps_run, 1);
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Completed);
    let attempts: Vec<u32> = calls.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [1]);
}

// ---- timeouts, panics -------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_step_beyond_step_timeout_is_retried() {
    let w = World::new();
    let t0 = w.clock.now();
    let mut config = test_config();
    config.step_timeout = Duration::from_secs(5);
    config.lease = Duration::from_secs(60);
    let rt = w
        .builder()
        .config(config)
        .workflow(ProbeWorkflow::new(script(|ctx, _| {
            if ctx.attempt() == 1 {
                Behavior::Hang(Duration::from_secs(100))
            } else {
                Behavior::Done
            }
        })))
        .starter(ProbeStarter)
        .build()
        .unwrap();
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert!(
        inst.meta
            .last_error
            .as_deref()
            .unwrap()
            .contains("timed out")
    );
    assert_eq!(inst.meta.run_at, Some(t0 + chrono::Duration::seconds(10)));

    w.clock.advance(Duration::from_secs(10));
    rt.run_once().await.unwrap();
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Completed);
}

#[tokio::test]
async fn a_panicking_step_fails_only_its_attempt() {
    let w = World::new();
    let rt = probe_worker(
        &w,
        ProbeWorkflow::new(script(|ctx, _| {
            // Instance ids are derived from the event; panic for the first order only.
            if ctx.correlation_id() == Some("boom") {
                Behavior::Panic("secret-token-12345".into())
            } else {
                Behavior::Done
            }
        })),
    );
    // Correlate o1 so its workflow panics; o2 completes.
    w.orders
        .execute_with_metadata(
            "o1",
            OrderCmd::Place,
            [("correlation_id".to_owned(), "boom".to_owned())].into(),
        )
        .await
        .unwrap();
    w.place("o2").await;
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.steps_run, 2);

    let all = w.instances("probe");
    let boom = all
        .iter()
        .find(|r| r.meta.correlation_id.is_some())
        .unwrap();
    let fine = all
        .iter()
        .find(|r| r.meta.correlation_id.is_none())
        .unwrap();
    assert_eq!(fine.meta.status, WorkflowStatus::Completed);
    assert_eq!(
        boom.meta.status,
        WorkflowStatus::Ready,
        "the attempt failed, a retry is scheduled"
    );
    assert_eq!(boom.meta.last_error.as_deref(), Some("step panicked"));
    let history = w.store.history(boom.meta.id, 50).await.unwrap();
    assert!(!format!("{history:?}").contains("secret-token"));
}

#[tokio::test]
async fn a_step_that_keeps_panicking_eventually_fails() {
    let w = World::new();
    let rt = probe_worker(
        &w,
        ProbeWorkflow::new(script(|_, _| Behavior::Panic("secret".into()))).with_retry(policy(2)),
    );
    w.place("o1").await;
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(10));
    rt.run_once().await.unwrap();
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("step panicked"));
}

/// Panics while `armed`, for the event type the checkout workflow awaits.
struct PanickyUpcaster {
    armed: Arc<AtomicBool>,
}

impl EventUpcaster for PanickyUpcaster {
    fn can_upcast(&self, event_type: &str, _: &str) -> bool {
        event_type == "Captured" && self.armed.load(Ordering::SeqCst)
    }

    fn upcast(&self, _: SerializedEvent) -> SerializedEvent {
        panic!("upcaster secret-token-12345");
    }
}

#[tokio::test]
async fn a_panicking_upcaster_fails_only_the_waiting_attempt() {
    let w = World::new();
    let armed = Arc::new(AtomicBool::new(true));
    let rt = w
        .builder()
        .upcasters(vec![Box::new(PanickyUpcaster {
            armed: Arc::clone(&armed),
        })])
        .workflow(checkout(&w))
        .starter(CheckoutStarter)
        .build()
        .unwrap();
    w.place("o1").await;
    rt.run_once().await.unwrap();
    assert_eq!(w.only("checkout").meta.step, "WaitPay");

    // The captured-payment wake passes through the upcasters on its way into the step: the
    // panic is a retryable failure of this attempt, not a dead worker.
    w.payments.execute("pay-o1", Capture(10)).await.unwrap();
    rt.run_once().await.unwrap();
    let inst = w.only("checkout");
    assert_eq!(
        inst.meta.status,
        WorkflowStatus::Ready,
        "the attempt failed, a retry is scheduled"
    );
    assert_eq!(inst.meta.last_error.as_deref(), Some("step panicked"));
    assert!(!format!("{inst:?}").contains("secret-token"));
    assert_eq!(w.order_events("o1"), ["Placed"], "the step never ran");

    // Disarmed, the next attempt wakes on the same stored wake and confirms exactly once.
    armed.store(false, Ordering::SeqCst);
    w.clock.advance(Duration::from_secs(3600));
    rt.run_once().await.unwrap();
    let inst = w.only("checkout");
    assert_eq!(inst.meta.status, WorkflowStatus::Completed);
    assert_eq!(w.order_events("o1"), ["Placed", "Confirmed"]);
}

// ---- subscriptions --------------------------------------------------------------------------

#[tokio::test]
async fn a_failing_handler_never_skips_an_event_and_parks_after_the_policy() {
    let w = World::new();
    let recorder = Recorder::new();
    let seen = Arc::clone(&recorder.seen);
    *recorder.fail_on.lock().unwrap() = Some("o2".into());
    let rt = w.builder().event_handler(recorder).build().unwrap();
    for id in ["o1", "o2", "o3"] {
        w.place(id).await;
    }
    let t0 = w.clock.now();
    let log = w.store.log();

    let report = rt.run_once().await.unwrap();
    assert_eq!(report.events_handled, 1);
    assert_eq!(
        *seen.lock().unwrap(),
        ["o1"],
        "events before the failure are committed"
    );
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert_eq!(info.position, log[0].position, "checkpoint stops before o2");
    assert_eq!(info.attempts, 1);
    assert!(!info.parked);
    assert_eq!(info.retry_at, Some(t0 + chrono::Duration::seconds(10)));
    assert!(info.last_error.unwrap().contains("boom"));

    // Backing off: nothing happens until retry_at.
    rt.run_once().await.unwrap();
    assert_eq!(
        w.store
            .subscription("recorder")
            .await
            .unwrap()
            .unwrap()
            .attempts,
        1
    );

    w.clock.advance(Duration::from_secs(10));
    rt.run_once().await.unwrap();
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert_eq!(info.attempts, 2);
    assert_eq!(
        info.retry_at,
        Some(w.clock.now() + chrono::Duration::seconds(20))
    );

    w.clock.advance(Duration::from_secs(20));
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.parked, ["recorder"]);
    assert!(
        w.store
            .subscription("recorder")
            .await
            .unwrap()
            .unwrap()
            .parked
    );

    w.clock.advance(Duration::from_secs(7200));
    rt.run_once().await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        ["o1"],
        "parked: o3 is not processed past o2"
    );
}

#[tokio::test]
async fn a_panicking_handler_rolls_back_parks_and_never_skips_an_event() {
    let w = World::new();
    let recorder = Recorder::new();
    let seen = Arc::clone(&recorder.seen);
    let panic_on = Arc::clone(&recorder.panic_on);
    *panic_on.lock().unwrap() = Some("o2".into());
    // The probe workflow is healthy: while the recorder subscription backs off and parks, the
    // rest of the worker must keep running.
    let rt = w
        .builder()
        .workflow(ProbeWorkflow::new(script(|_, _| Behavior::Done)))
        .starter(ProbeStarter)
        .event_handler(recorder)
        .build()
        .unwrap();
    for id in ["o1", "o2", "o3"] {
        w.place(id).await;
    }
    let t0 = w.clock.now();
    let log = w.store.log();

    // The pass itself survives: a panic is a failure of one event, not of the worker.
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.steps_run, 3, "the due queue is not poisoned");
    assert_eq!(
        *seen.lock().unwrap(),
        ["o1"],
        "events before the panic are committed"
    );
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert_eq!(info.position, log[0].position, "checkpoint stops before o2");
    assert_eq!(info.attempts, 1);
    assert!(!info.parked);
    assert_eq!(info.retry_at, Some(t0 + chrono::Duration::seconds(10)));
    assert_eq!(
        info.last_error.as_deref(),
        Some("handler panicked"),
        "the panic payload lands in no record"
    );

    // The panicking event is retried with backoff, never skipped, and parks the subscription
    // once the policy is spent.
    rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1"], "backing off");
    w.clock.advance(Duration::from_secs(10));
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(20));
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.parked, ["recorder"]);
    assert_eq!(*seen.lock().unwrap(), ["o1"]);

    // While parked, other work still proceeds: a new order spawns a probe and completes it.
    w.place("o4").await;
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.events_handled, 1, "only the healthy starter ran");
    assert_eq!(report.steps_run, 1);
    let probes = w.instances("probe");
    assert_eq!(probes.len(), 4);
    assert!(
        probes
            .iter()
            .all(|r| r.meta.status == WorkflowStatus::Completed)
    );

    // Once the handler stops panicking and the subscription is resumed, nothing was skipped:
    // each event was delivered exactly once, in order.
    *panic_on.lock().unwrap() = None;
    rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1"], "still parked until resumed");
    rt.control().resume_subscription("recorder").await.unwrap();
    let report = rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1", "o2", "o3", "o4"]);
    assert_eq!(report.events_handled, 3);
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert!(!info.parked);
    assert_eq!(info.attempts, 0);
}

#[tokio::test]
async fn a_panicking_handler_filter_is_charged_like_a_failed_call() {
    let w = World::new();
    let recorder = Recorder::new();
    let seen = Arc::clone(&recorder.seen);
    let panic_filter = Arc::clone(&recorder.panic_filter);
    *panic_filter.lock().unwrap() = true;
    let rt = w.builder().event_handler(recorder).build().unwrap();
    w.place("o1").await;
    let t0 = w.clock.now();

    // The filter is user code like the handler: its panic is a failure of the first event,
    // not of the worker.
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.events_handled, 0, "no handler call was made");
    assert_eq!(*seen.lock().unwrap(), Vec::<String>::new());
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert_eq!(info.position, cqrs_es_flow::LogPosition::START);
    assert_eq!(info.attempts, 1);
    assert!(!info.parked);
    assert_eq!(info.retry_at, Some(t0 + chrono::Duration::seconds(10)));
    assert_eq!(info.last_error.as_deref(), Some("handler filter panicked"));

    // Backoff, then the policy parks it.
    w.clock.advance(Duration::from_secs(10));
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(20));
    let report = rt.run_once().await.unwrap();
    assert_eq!(report.parked, ["recorder"]);
    assert_eq!(*seen.lock().unwrap(), Vec::<String>::new());

    // Recovery: the filter stops panicking, the operator resumes, the event is delivered.
    *panic_filter.lock().unwrap() = false;
    rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), Vec::<String>::new(), "still parked");
    rt.control().resume_subscription("recorder").await.unwrap();
    rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1"]);
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert!(!info.parked);
    assert_eq!(info.attempts, 0);
}

#[tokio::test]
async fn resuming_a_parked_subscription_retries_the_failing_event() {
    let w = World::new();
    let recorder = Recorder::new();
    let seen = Arc::clone(&recorder.seen);
    let fail_on = Arc::clone(&recorder.fail_on);
    *fail_on.lock().unwrap() = Some("o2".into());
    let rt = w.builder().event_handler(recorder).build().unwrap();
    for id in ["o1", "o2", "o3"] {
        w.place(id).await;
    }
    for _ in 0..3 {
        rt.run_once().await.unwrap();
        w.clock.advance(Duration::from_secs(3600));
    }
    assert!(
        w.store
            .subscription("recorder")
            .await
            .unwrap()
            .unwrap()
            .parked
    );

    *fail_on.lock().unwrap() = None;
    rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1"], "still parked until resumed");

    rt.control().resume_subscription("recorder").await.unwrap();
    let report = rt.run_once().await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1", "o2", "o3"]);
    assert_eq!(report.events_handled, 2);
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert!(!info.parked);
    assert_eq!(info.attempts, 0);
}

#[tokio::test]
async fn a_handler_that_spawns_and_then_errors_leaves_nothing_behind() {
    let w = World::new();
    let rt = w
        .builder()
        .workflow(ProbeWorkflow::new(script(|_, _| Behavior::Done)))
        .deadline_owner(ScriptedOwner::new(Reply::Applied))
        .event_handler(SpawnThenFail)
        .build()
        .unwrap();
    w.place("o1").await;
    for _ in 0..3 {
        rt.run_once().await.unwrap();
        w.clock.advance(Duration::from_secs(600));
    }
    assert!(
        w.store.instances().is_empty(),
        "the spawned workflow was rolled back"
    );
    assert!(
        w.store.deadlines().is_empty(),
        "the scheduled deadline was rolled back"
    );
    let info = w
        .store
        .subscription("spawn_then_fail")
        .await
        .unwrap()
        .unwrap();
    assert!(info.parked);
    assert_eq!(info.position, cqrs_es_flow::LogPosition::START);
}

#[tokio::test]
async fn every_subscription_sees_every_event_in_order() {
    let w = World::new();
    let a = Recorder::new();
    let seen = Arc::clone(&a.seen);
    let rt = w
        .builder()
        .event_handler(a)
        .starter(ProbeStarter)
        .config(test_config().with_subscription_batch(2))
        .workflow(ProbeWorkflow::new(script(|_, _| Behavior::Done)))
        .build()
        .unwrap();
    for i in 0..7 {
        w.place(&format!("o{i}")).await;
    }
    rt.run_once().await.unwrap();
    let expected: Vec<String> = (0..7).map(|i| format!("o{i}")).collect();
    assert_eq!(*seen.lock().unwrap(), expected);
    assert_eq!(w.instances("probe").len(), 7);
}

// ---- deadlines ------------------------------------------------------------------------------

fn deadline_worker(w: &World, owner: ScriptedOwner) -> Worker {
    w.builder()
        .event_handler(OfferEventHandler)
        .deadline_owner(owner)
        .build()
        .unwrap()
}

#[tokio::test]
async fn a_deadline_is_delivered_once_at_its_due_time() {
    let w = World::new();
    let owner = ScriptedOwner::new(Reply::Applied);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let id = offer_key("o1").id();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(
        (d.generation, d.status),
        (1, cqrs_es_flow::store::DeadlineStatus::Scheduled)
    );

    w.clock.advance(Duration::from_secs(59 * 60));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 0);
    w.clock.advance(Duration::from_secs(60));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 1);
    assert_eq!(rt.run_once().await.unwrap().deliveries, 0);
    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 0);

    assert_eq!(*calls.lock().unwrap(), [(1, 1)]);
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, cqrs_es_flow::store::DeadlineStatus::Delivered);
    let kinds: Vec<_> = w
        .store
        .history(id, 10)
        .await
        .unwrap()
        .into_iter()
        .rev()
        .map(|h| h.kind)
        .collect();
    assert_eq!(kinds, ["deadline.scheduled", "deadline.delivered"]);
}

#[tokio::test]
async fn a_worker_without_the_deadline_owner_leaves_the_delivery_alone() {
    let w = World::new();
    // The older worker schedules offers through its handler but has no owner for the kind.
    let old = w
        .builder()
        .event_handler(OfferEventHandler)
        .build()
        .unwrap();
    w.place("o1").await;
    old.run_once().await.unwrap();
    for _ in 0..6 {
        w.clock.advance(Duration::from_secs(2 * 3600));
        assert_eq!(old.run_once().await.unwrap().deliveries, 0);
    }
    let id = offer_key("o1").id();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(
        (d.status, d.attempts),
        (cqrs_es_flow::store::DeadlineStatus::Scheduled, 0),
        "never claimed"
    );

    let owner = ScriptedOwner::new(Reply::Applied);
    let calls = Arc::clone(&owner.calls);
    let new = deadline_worker(&w, owner);
    assert_eq!(new.run_once().await.unwrap().deliveries, 1);
    assert_eq!(*calls.lock().unwrap(), [(1, 1)], "first attempt");
}

#[tokio::test]
async fn rescheduling_bumps_the_generation_and_replaces_the_due_time() {
    let w = World::new();
    let owner = ScriptedOwner::new(Reply::Applied);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    // Cancelled -> OfferEventHandler reschedules at now + 3h.
    w.orders.execute("o1", OrderCmd::Cancel).await.unwrap();
    rt.run_once().await.unwrap();
    let id = offer_key("o1").id();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.generation, 2);
    assert_eq!(d.due_at, w.clock.now() + chrono::Duration::hours(3));

    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(
        rt.run_once().await.unwrap().deliveries,
        0,
        "the 1h schedule is gone"
    );
    w.clock.advance(Duration::from_secs(2 * 3600));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 1);
    assert_eq!(*calls.lock().unwrap(), [(2, 1)]);
}

#[tokio::test]
async fn a_delivery_of_an_old_generation_is_a_no_op() {
    use cqrs_es_flow::store::{DeadlineStatus, DeliveredOutcome, DeliveryRecord, DueItem};
    use cqrs_es_flow::tx::ScheduleDeadline;

    let w = World::new();
    let rt = deadline_worker(&w, ScriptedOwner::new(Reply::Applied));
    w.place("o1").await;
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(3600));

    let items = w
        .store
        .claim_due(
            w.clock.now(),
            10,
            Duration::from_secs(60),
            &cqrs_es_flow::store::DueRoutes::any(),
        )
        .await
        .unwrap();
    let [DueItem::Deadline { claim, record, .. }] = items.as_slice() else {
        panic!("{items:?}");
    };
    assert_eq!(record.generation, 1);

    let key = offer_key("o1");
    let mut tx = w
        .store
        .begin_subscription("manual", w.clock.now())
        .await
        .unwrap()
        .unwrap();
    let scheduled = tx
        .schedule_deadline(ScheduleDeadline::new(
            key.raw().clone(),
            w.clock.now() + chrono::Duration::hours(5),
            serde_json::json!({ "note": "moved" }),
        ))
        .await
        .unwrap();
    assert_eq!(scheduled.generation, 2);
    tx.commit().await.unwrap();

    w.store
        .finish_delivery(
            *claim,
            DeliveryRecord::delivered(1, DeliveredOutcome::Applied),
            w.clock.now(),
        )
        .await
        .unwrap();
    let d = w.store.deadline(key.id()).await.unwrap().unwrap();
    assert_eq!(
        d.status,
        DeadlineStatus::Scheduled,
        "the newer schedule survives"
    );
    assert_eq!(d.generation, 2);
    let kinds: Vec<_> = w
        .store
        .history(key.id(), 10)
        .await
        .unwrap()
        .into_iter()
        .map(|h| h.kind)
        .collect();
    assert!(
        kinds.contains(&"deadline.stale_delivery".to_owned()),
        "{kinds:?}"
    );
}

#[tokio::test]
async fn cancelling_prevents_delivery() {
    let w = World::new();
    let owner = ScriptedOwner::new(Reply::Applied);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    w.orders.execute("o1", OrderCmd::Confirm).await.unwrap();
    rt.run_once().await.unwrap();
    let d = w
        .store
        .deadline(offer_key("o1").id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.status, cqrs_es_flow::store::DeadlineStatus::Cancelled);
    w.clock.advance(Duration::from_secs(7200));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 0);
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_owner_can_reschedule_a_delivery() {
    let w = World::new();
    let owner = ScriptedOwner::new(Reply::Reschedule(chrono::Duration::minutes(30)));
    let calls = Arc::clone(&owner.calls);
    let reply = Arc::clone(&owner.reply);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 1);
    let id = offer_key("o1").id();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, cqrs_es_flow::store::DeadlineStatus::Scheduled);
    assert_eq!(d.generation, 1, "an owner reschedule keeps the generation");
    assert_eq!(d.due_at, w.clock.now() + chrono::Duration::minutes(30));

    *reply.lock().unwrap() = Reply::Applied;
    w.clock.advance(Duration::from_secs(1800));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 1);
    assert_eq!(*calls.lock().unwrap(), [(1, 1), (1, 1)]);
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, cqrs_es_flow::store::DeadlineStatus::Delivered);
}

#[tokio::test]
async fn transient_delivery_errors_retry_then_fail_and_fatal_fails_at_once() {
    use cqrs_es_flow::store::DeadlineStatus;
    let w = World::new();
    let owner = ScriptedOwner::new(Reply::Transient);
    let calls = Arc::clone(&owner.calls);
    let reply = Arc::clone(&owner.reply);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let id = offer_key("o1").id();
    w.clock.advance(Duration::from_secs(3600));
    rt.run_once().await.unwrap();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, DeadlineStatus::Scheduled);
    assert_eq!(d.last_error.as_deref(), Some("later"));
    w.clock.advance(Duration::from_secs(10));
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(20));
    rt.run_once().await.unwrap();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, DeadlineStatus::Failed, "3 attempts used");
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.1)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );

    // Fatal on another deadline, and a panic that leaks nothing.
    *reply.lock().unwrap() = Reply::Fatal;
    w.place("o2").await;
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(3600));
    rt.run_once().await.unwrap();
    let d = w
        .store
        .deadline(offer_key("o2").id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (d.status, d.last_error.as_deref()),
        (DeadlineStatus::Failed, Some("never"))
    );

    *reply.lock().unwrap() = Reply::Panic;
    w.place("o3").await;
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(3600));
    rt.run_once().await.unwrap();
    let d = w
        .store
        .deadline(offer_key("o3").id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.last_error.as_deref(), Some("delivery panicked"));
}

#[tokio::test]
async fn a_command_deadline_sends_its_command_to_a_real_aggregate() {
    use cqrs_es_flow::CommandDeadline;
    let w = World::new();
    let owner = CommandDeadline::new(Arc::clone(&w.orders), |_: &Elapsed<OfferExpiry>| {
        OrderCmd::Expire
    });
    let rt = w
        .builder()
        .event_handler(OfferEventHandler)
        .deadline_owner(owner)
        .build()
        .unwrap();
    w.place("o1").await;
    w.place("o2").await;
    rt.run_once().await.unwrap();
    // o2 is already closed by the time its deadline fires: the rejection is "stale".
    w.orders.execute("o2", OrderCmd::Expire).await.unwrap();

    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(rt.run_once().await.unwrap().deliveries, 2);
    assert_eq!(w.order_events("o1"), ["Placed", "Expired"]);
    assert_eq!(w.order_events("o2"), ["Placed", "Expired"]);
    let expired = w
        .store
        .log()
        .into_iter()
        .find(|e| e.aggregate_id == "o1" && e.event_type == "Expired")
        .unwrap();
    assert_eq!(
        expired.metadata_str("flow.deadline_id"),
        Some(offer_key("o1").id().to_string().as_str())
    );
    let d2 = w
        .store
        .deadline(offer_key("o2").id())
        .await
        .unwrap()
        .unwrap();
    let hist = w.store.history(d2.id, 1).await.unwrap();
    assert_eq!(hist[0].kind, "deadline.delivered");
    assert_eq!(hist[0].detail["outcome"], "stale");
}

// ---- operators ------------------------------------------------------------------------------

#[tokio::test]
async fn operator_retry_is_idempotent_and_recorded() {
    let w = World::new();
    let broken = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&broken);
    let rt = probe_worker(
        &w,
        ProbeWorkflow::new(script(move |_, _| {
            if flag.load(Ordering::SeqCst) {
                Behavior::Fatal("broken".into())
            } else {
                Behavior::Done
            }
        })),
    );
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let id = w.only("probe").meta.id;
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Failed);

    broken.store(false, Ordering::SeqCst);
    let op = uuid::Uuid::new_v4();
    let control = rt.control();
    assert_eq!(
        control
            .retry(id, op, Some("ops@example".into()))
            .await
            .unwrap(),
        cqrs_es_flow::store::OperationOutcome::Applied
    );
    assert_eq!(
        control.retry(id, op, None).await.unwrap(),
        cqrs_es_flow::store::OperationOutcome::AlreadyApplied
    );
    rt.run_once().await.unwrap();
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Completed);

    let history = w.store.history(id, 50).await.unwrap();
    let ops: Vec<_> = history
        .iter()
        .filter(|h| h.operation_id == Some(op))
        .collect();
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].kind, "operator.retry");
    assert_eq!(ops[0].detail["actor"], "ops@example");

    assert!(control.retry(id, uuid::Uuid::new_v4(), None).await.is_err());
    let missing = control
        .retry(uuid::Uuid::new_v4(), uuid::Uuid::new_v4(), None)
        .await;
    assert!(matches!(missing, Err(FlowError::NotFound(_))));
}

#[tokio::test]
async fn operator_terminate_cancels_a_waiting_instance() {
    let w = World::new();
    let rt = checkout_worker(&w);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let id = w.only("checkout").meta.id;
    assert_eq!(w.only("checkout").meta.status, WorkflowStatus::Waiting);

    let op = uuid::Uuid::new_v4();
    rt.control()
        .terminate(id, op, None, "customer called")
        .await
        .unwrap();
    let inst = w.only("checkout");
    assert_eq!(
        inst.meta.status,
        WorkflowStatus::Cancelled,
        "cancelled, not completed"
    );
    assert_eq!(inst.meta.run_at, None);
    assert_eq!(
        rt.control().terminate(id, op, None, "again").await.unwrap(),
        cqrs_es_flow::store::OperationOutcome::AlreadyApplied
    );
    assert!(
        rt.control()
            .terminate(id, uuid::Uuid::new_v4(), None, "x")
            .await
            .is_err()
    );

    // The awaited event no longer wakes it, and the expiry never fires.
    w.payments.execute("pay-o1", Capture(1)).await.unwrap();
    w.clock.advance(Duration::from_secs(7200));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);
    assert_eq!(w.only("checkout").meta.status, WorkflowStatus::Cancelled);
    let h = w.store.history(id, 1).await.unwrap();
    assert_eq!(h[0].kind, "operator.terminate");
    assert_eq!(h[0].detail["reason"], "customer called");
}

#[tokio::test]
async fn operator_advance_and_restart() {
    let w = World::new();
    let broken = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&broken);
    let workflow = ProbeWorkflow::new(script(move |_, _| {
        if flag.load(Ordering::SeqCst) {
            Behavior::Fatal("broken".into())
        } else {
            Behavior::Done
        }
    }));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let id = w.only("probe").meta.id;
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Failed);

    broken.store(false, Ordering::SeqCst);
    rt.control()
        .advance(
            id,
            uuid::Uuid::new_v4(),
            None,
            "Probe",
            serde_json::json!({ "label": "moved" }),
        )
        .await
        .unwrap();
    let inst = w.only("probe");
    assert_eq!(
        (inst.meta.status, inst.meta.last_error),
        (WorkflowStatus::Ready, None)
    );
    assert_eq!(inst.state, serde_json::json!({ "label": "moved" }));
    rt.run_once().await.unwrap();
    assert_eq!(w.only("probe").meta.status, WorkflowStatus::Completed);
    assert_eq!(calls.lock().unwrap().last().unwrap().2, "continued");

    let transitions = w.only("probe").meta.transitions;
    rt.control()
        .restart(id, uuid::Uuid::new_v4(), None)
        .await
        .unwrap();
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(
        inst.state,
        serde_json::json!({ "label": "o1" }),
        "initial state"
    );
    rt.run_once().await.unwrap();
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Completed);
    assert!(
        inst.meta.transitions > transitions,
        "transitions never go back (command ids)"
    );
    assert_eq!(calls.lock().unwrap().last().unwrap().2, "started");
    let kinds: Vec<_> = w
        .store
        .history(id, 50)
        .await
        .unwrap()
        .into_iter()
        .map(|h| h.kind)
        .filter(|k| k.starts_with("operator."))
        .collect();
    assert_eq!(kinds, ["operator.restart", "operator.advance"]);
}

// ---- run (real clock) -----------------------------------------------------------------------

#[tokio::test]
async fn run_processes_work_and_stops_on_cancel() {
    use tokio_util::sync::CancellationToken;

    let store = cqrs_es_flow::MemFlowStore::new();
    let orders = Arc::new(cqrs_es::CqrsFramework::new(
        store.event_store::<Order>(),
        vec![],
        (),
    ));
    let rt = Worker::builder(store.clone())
        .config(WorkerConfig::default().with_poll_interval(Duration::from_millis(20)))
        .workflow(ProbeWorkflow::new(script(|ctx, _| {
            if ctx.transition() == 0 {
                Behavior::SleepFor(Duration::from_millis(50))
            } else {
                Behavior::Done
            }
        })))
        .starter(ProbeStarter)
        .event_handler(OfferEventHandler)
        .deadline_owner(ScriptedOwner::new(Reply::Applied))
        .build()
        .unwrap();
    let token = CancellationToken::new();
    let handle = tokio::spawn({
        let rt = rt.clone();
        let token = token.clone();
        async move { rt.run(token).await }
    });

    for id in ["a", "b", "c"] {
        orders.execute(id, OrderCmd::Place).await.unwrap();
    }
    let started = tokio::time::Instant::now();
    loop {
        let done = store
            .instances()
            .iter()
            .filter(|r| r.meta.status == WorkflowStatus::Completed)
            .count();
        if done == 3 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timed out: {:?}",
            store.instances()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(store.deadlines().len(), 3, "the offer handler ran too");

    token.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), handle).await;
    result.expect("run stops after cancel").unwrap().unwrap();
}

/// Claims `n` times without ever finishing, letting each lease expire: the attempts a crashing
/// process or a lost lease leaves behind.
async fn lose_claims(w: &World, n: usize) {
    for _ in 0..n {
        w.store
            .claim_due(
                w.clock.now(),
                10,
                Duration::from_secs(60),
                &cqrs_es_flow::store::DueRoutes::any(),
            )
            .await
            .unwrap();
        w.clock.advance(Duration::from_secs(61));
    }
}

#[tokio::test]
async fn a_step_whose_claims_never_finish_fails_after_the_policy_without_running() {
    let w = World::new();
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Transient("db down".into())))
        .with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;
    assert_eq!(
        rt.run_once().await.unwrap().steps_run,
        1,
        "attempt 1 fails and reports back"
    );

    // Attempts 2 and 3 are claimed and never finish (lost leases).
    w.clock.advance(Duration::from_secs(10));
    lose_claims(&w, 2).await;
    // Attempt 4 is past the budget of 3: the instance fails without running the step.
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    let error = inst.meta.last_error.unwrap();
    assert!(
        error.contains("claimed 4 times without finishing"),
        "{error}"
    );
    assert_eq!(calls.lock().unwrap().len(), 1, "the step did not run again");
    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(rt.run_once().await.unwrap().steps_run, 0);
}

#[tokio::test]
async fn a_step_on_its_last_allowed_attempt_still_runs_after_a_lost_lease() {
    let w = World::new();
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Transient("db down".into())))
        .with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);

    // Attempt 2 is lost; attempt 3 is the last the policy allows, so it runs, fails with its own
    // error, and exhausts the policy the normal way.
    w.clock.advance(Duration::from_secs(10));
    lose_claims(&w, 1).await;
    assert_eq!(rt.run_once().await.unwrap().steps_run, 1);
    let inst = w.only("probe");
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("db down"));
    let attempts: Vec<u32> = calls.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [1, 3]);
}

#[tokio::test]
async fn a_deadline_whose_claims_never_finish_fails_after_the_policy_without_delivering() {
    use cqrs_es_flow::store::DeadlineStatus;
    let w = World::new();
    let owner = ScriptedOwner::new(Reply::Transient);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    let id = offer_key("o1").id();
    w.clock.advance(Duration::from_secs(3600));
    rt.run_once().await.unwrap();
    assert_eq!(
        w.store.deadline(id).await.unwrap().unwrap().status,
        DeadlineStatus::Scheduled,
        "attempt 1 failed and will be retried"
    );

    w.clock.advance(Duration::from_secs(10));
    lose_claims(&w, 2).await;
    rt.run_once().await.unwrap();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, DeadlineStatus::Failed);
    let error = d.last_error.unwrap();
    assert!(
        error.contains("claimed 4 times without finishing"),
        "{error}"
    );
    assert_eq!(
        calls.lock().unwrap().len(),
        1,
        "the owner was not called again"
    );
}

#[tokio::test]
async fn unsupported_remote_decision_leaves_the_claim_intact() {
    use cqrs_es_flow::store::{DueItem, DueRoutes, NextRun, StepRecord};
    use cqrs_es_flow::workflow::RemoteCommand;
    let w = World::new();
    let rt = checkout_worker(&w);
    w.place("o1").await;
    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(3600));
    let now = w.clock.now();
    let items = w
        .store
        .claim_due(now, 1, Duration::from_secs(60), &DueRoutes::any())
        .await
        .unwrap();
    let [DueItem::Workflow { claim, .. }] = items.as_slice() else {
        panic!("{items:?}")
    };
    let command = RemoteCommand {
        source: "gshop/1/o1".into(),
        target: "gbilling/1/o1".into(),
        kind: "charge.v1".into(),
        payload: serde_json::json!(500),
        expires_at: None,
        cause: None,
    };
    let decision = Next::<CheckoutState>::remote(
        CheckoutState::WaitPay {
            order_id: "o1".into(),
        },
        command.clone(),
        now,
    )
    .map(std::convert::identity);
    let record = cqrs_es_flow::worker::next_to_record(decision, now).unwrap();
    assert!(
        matches!(&record,StepRecord::Advanced{next:NextRun::Remote{command:c,..},..} if **c==command)
    );
    assert!(matches!(
        w.store.finish_step(*claim, record, now).await,
        Err(FlowError::Invalid(_))
    ));
    w.store
        .finish_step(*claim, StepRecord::Completed, now)
        .await
        .unwrap();
    assert_eq!(w.only("checkout").meta.status, WorkflowStatus::Completed);
}
