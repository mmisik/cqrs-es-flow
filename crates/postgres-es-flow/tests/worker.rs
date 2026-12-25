//! End-to-end behaviour of the worker over `PgFlowStore` and `ManualClock`, ported from
//! `cqrs-es-flow/tests/worker.rs`.
//!
//! Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod flowfix;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cqrs_es_flow::store::{FlowStore, WorkflowStatus};
use flowfix::*;
use sqlx::PgPool;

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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn checkout_confirms_when_payment_is_captured(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = checkout_worker(&w);
    w.place("o1").await;

    let report = w.tick(&rt).await.unwrap();
    assert_eq!(report.events_handled, 1, "the starter reacted to Placed");
    assert_eq!(report.steps_run, 1, "Begin ran");
    let inst = w.only("checkout").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Waiting);
    assert_eq!(inst.meta.step, "WaitPay");
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0, "still waiting");

    // Another payment's event does not wake it.
    w.payments.execute("pay-other", Capture(1)).await.unwrap();
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);

    w.payments.execute("pay-o1", Capture(10)).await.unwrap();
    let report = w.tick(&rt).await.unwrap();
    assert_eq!(report.steps_run, 2, "WaitPay then Confirm");

    let inst = w.only("checkout").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Completed);
    assert_eq!(w.order_events("o1").await, ["Placed", "Confirmed"]);

    let confirmed = w.logged("o1", "Confirmed").await;
    assert!(command_id_of(&confirmed).is_some());
    assert_eq!(confirmed.metadata_str("flow.saga"), Some("checkout"));
    assert_eq!(
        confirmed.metadata_str("flow.instance_id"),
        Some(inst.meta.id.to_string().as_str())
    );

    let history = w.store.history(inst.meta.id, 50).await.unwrap();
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
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn checkout_compensates_when_the_wait_expires(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = checkout_worker(&w);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();

    w.clock.advance(Duration::from_secs(29 * 60));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0, "not yet");
    assert_eq!(
        w.only("checkout").await.meta.status,
        WorkflowStatus::Waiting
    );

    w.clock.advance(Duration::from_secs(60));
    let report = w.tick(&rt).await.unwrap();
    assert_eq!(report.steps_run, 2, "WaitPay (expired) then Compensate");
    assert_eq!(
        w.only("checkout").await.meta.status,
        WorkflowStatus::Completed
    );
    assert_eq!(w.order_events("o1").await, ["Placed", "Cancelled"]);

    w.payments.execute("pay-o1", Capture(10)).await.unwrap();
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn an_event_that_arrives_while_the_step_runs_is_not_missed(pool: PgPool) {
    // The workflow's own command may produce the awaited event before the wait is armed.
    let w = World::new(pool).await;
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
    // The awaited event is the workflow's own; if another test's transaction hides it from the
    // reader for a moment, a later tick delivers it. Either way it is not lost.
    let mut inst = None;
    for _ in 0..50 {
        w.tick(&rt).await.unwrap();
        let all = w.instances("pay_then_wait").await;
        if let Some(i) = all.into_iter().next() {
            let done = i.meta.status == WorkflowStatus::Completed;
            inst = Some(i);
            if done {
                break;
            }
        }
    }
    let inst = inst.expect("the starter ran");
    assert_eq!(inst.meta.status, WorkflowStatus::Completed, "{inst:?}");
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_retried_step_still_wakes_on_the_event_its_first_attempt_produced(pool: PgPool) {
    // Attempt 1 sends the command and fails; the matcher passes the event before attempt 2
    // arms the wait. The boundary of the transition is the first claim, so the retry wakes.
    let w = World::new(pool).await;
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
    // Tick until attempt 1 has run and the matcher has passed its event (the instance backs off).
    let mut retried = false;
    for _ in 0..50 {
        w.tick(&rt).await.unwrap();
        let all = w.instances("pay_fail_then_wait").await;
        if all
            .first()
            .is_some_and(|i| i.meta.status == WorkflowStatus::Ready)
        {
            retried = true;
            break;
        }
    }
    assert!(retried, "attempt 1 ran and failed");

    w.clock.advance(Duration::from_secs(10));
    let mut inst = None;
    for _ in 0..50 {
        w.tick(&rt).await.unwrap();
        let i = w.only("pay_fail_then_wait").await;
        let done = i.meta.status == WorkflowStatus::Completed;
        inst = Some(i);
        if done {
            break;
        }
    }
    let inst = inst.unwrap();
    assert_eq!(inst.meta.status, WorkflowStatus::Completed, "{inst:?}");
}

// ---- timers ---------------------------------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn sleep_and_until_run_only_after_the_clock_passes(pool: PgPool) {
    let w = World::new(pool).await;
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
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(inst.meta.run_at, Some(start + chrono::Duration::hours(1)));

    w.clock.advance(Duration::from_secs(3599));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);
    w.clock.advance(Duration::from_secs(1));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    assert_eq!(w.only("probe").await.meta.run_at, Some(until));

    w.clock.advance(Duration::from_secs(2 * 3600 - 1));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);
    w.clock.advance(Duration::from_secs(1));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Completed);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_go_loop_is_bounded(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = w
        .builder()
        .workflow(ProbeWorkflow::new(script(|_, _| Behavior::Go)))
        .starter(ProbeStarter)
        .build()
        .unwrap();
    w.place("o1").await;
    let err = w.tick(&rt).await.unwrap_err();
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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn transient_errors_back_off_and_fail_after_max_attempts(pool: PgPool) {
    let w = World::new(pool).await;
    let t0 = w.clock.now();
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Transient("db down".into())))
        .with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;

    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(inst.meta.run_at, Some(t0 + chrono::Duration::seconds(10)));
    assert_eq!(inst.meta.last_error.as_deref(), Some("db down"));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0, "backing off");

    w.clock.advance(Duration::from_secs(10));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    let inst = w.only("probe").await;
    assert_eq!(
        inst.meta.run_at,
        Some(t0 + chrono::Duration::seconds(10 + 20))
    );

    w.clock.advance(Duration::from_secs(20));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("db down"));

    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);
    let attempts: Vec<u32> = calls.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [1, 2, 3]);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn fatal_errors_fail_immediately(pool: PgPool) {
    let w = World::new(pool).await;
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Fatal("bad data".into())));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("bad data"));
    assert_eq!(calls.lock().unwrap().len(), 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn next_fail_fails_the_instance(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = probe_worker(
        &w,
        ProbeWorkflow::new(script(|_, _| Behavior::Fail("nope".into()))),
    );
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("nope"));
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn retry_after_overrides_the_backoff(pool: PgPool) {
    let w = World::new(pool).await;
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
    w.tick(&rt).await.unwrap();
    assert_eq!(
        w.only("probe").await.meta.run_at,
        Some(t0 + chrono::Duration::seconds(45))
    );
    w.clock.advance(Duration::from_secs(44));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);
    w.clock.advance(Duration::from_secs(1));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Completed);
}

// Review round 3, P1: five claims by a worker that did not know the workflow used to spend the
// retry budget, and the upgraded worker then failed the instance before its step ever ran. Claims
// are routed now: the older worker never takes it.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_worker_without_the_workflow_leaves_it_alone_and_spends_no_attempts(pool: PgPool) {
    let w = World::new(pool).await;
    // The starter spawns probes, but this (older) worker has no probe workflow registered.
    let old = w.builder().starter(ProbeStarter).build().unwrap();
    w.place("o1").await;
    for _ in 0..6 {
        w.tick(&old).await.unwrap();
        w.clock.advance(Duration::from_secs(3600));
    }
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(inst.meta.attempts, 0, "never claimed");
    assert_eq!(inst.meta.last_error, None);

    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Done)).with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let new = probe_worker(&w, workflow);
    w.tick(&new).await.unwrap();
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Completed);
    let attempts: Vec<u32> = calls.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [1], "the first attempt, with the whole budget");
}

// ---- timeouts, panics -------------------------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_step_beyond_step_timeout_is_retried(pool: PgPool) {
    let w = World::new(pool).await;
    let t0 = w.clock.now();
    let mut config = test_config();
    config.step_timeout = Duration::from_millis(300);
    config.lease = Duration::from_secs(60);
    let rt = w
        .builder()
        .config(config)
        .workflow(ProbeWorkflow::new(script(|ctx, _| {
            if ctx.attempt() == 1 {
                Behavior::Hang(Duration::from_secs(30))
            } else {
                Behavior::Done
            }
        })))
        .starter(ProbeStarter)
        .build()
        .unwrap();
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    let inst = w.only("probe").await;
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
    w.tick(&rt).await.unwrap();
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Completed);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_panicking_step_fails_only_its_attempt(pool: PgPool) {
    let w = World::new(pool).await;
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
    let report = w.tick(&rt).await.unwrap();
    assert_eq!(report.steps_run, 2);

    let all = w.instances("probe").await;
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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_step_that_keeps_panicking_eventually_fails(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = probe_worker(
        &w,
        ProbeWorkflow::new(script(|_, _| Behavior::Panic("secret".into()))).with_retry(policy(2)),
    );
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    w.clock.advance(Duration::from_secs(10));
    w.tick(&rt).await.unwrap();
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("step panicked"));
}

/// The `position` of `aggregate_id`'s single event in the flow log.
async fn position_of(w: &World, aggregate_id: &str) -> cqrs_es_flow::LogPosition {
    let (tx, position): (String, i64) =
        sqlx::query_as("SELECT tx::text, position FROM flow_log WHERE aggregate_id = $1")
            .bind(aggregate_id)
            .fetch_one(&w.pool)
            .await
            .unwrap();
    cqrs_es_flow::LogPosition {
        tx: tx.parse().unwrap(),
        position,
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_panicking_handler_rolls_back_and_never_skips_an_event(pool: PgPool) {
    let w = World::new(pool).await;
    let recorder = Recorder::new();
    let seen = Arc::clone(&recorder.seen);
    let panic_on = Arc::clone(&recorder.panic_on);
    *panic_on.lock().unwrap() = Some("o2".into());
    let rt = w.builder().event_handler(recorder).build().unwrap();
    for id in ["o1", "o2", "o3"] {
        w.place(id).await;
    }

    // The pass itself survives: o1 is committed in a transaction of its own, the panicking
    // batch rolled back, and a failed attempt is recorded against o2.
    w.tick(&rt).await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        ["o1"],
        "events before the panic are committed"
    );
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert_eq!(info.position, position_of(&w, "o1").await);
    assert_eq!(info.attempts, 1);
    assert!(!info.parked);
    assert!(info.retry_at.is_some());
    assert_eq!(
        info.last_error.as_deref(),
        Some("handler panicked"),
        "the panic payload lands in no record"
    );

    // The panicking event is retried with backoff and parks the subscription after the policy.
    w.clock.advance(Duration::from_secs(10));
    w.tick(&rt).await.unwrap();
    w.clock.advance(Duration::from_secs(20));
    w.tick(&rt).await.unwrap();
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert!(info.parked);
    assert_eq!(*seen.lock().unwrap(), ["o1"]);

    // Recovery: the handler stops panicking, the operator resumes, nothing was skipped and
    // each event was delivered exactly once.
    *panic_on.lock().unwrap() = None;
    w.tick(&rt).await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1"], "still parked until resumed");
    rt.control().resume_subscription("recorder").await.unwrap();
    w.tick(&rt).await.unwrap();
    assert_eq!(*seen.lock().unwrap(), ["o1", "o2", "o3"]);
    let info = w.store.subscription("recorder").await.unwrap().unwrap();
    assert!(!info.parked);
    assert_eq!(info.attempts, 0);
}

// ---- subscriptions --------------------------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_handler_that_spawns_and_then_errors_leaves_nothing_behind(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = w
        .builder()
        .workflow(ProbeWorkflow::new(script(|_, _| Behavior::Done)))
        .deadline_owner(ScriptedOwner::new(Reply::Applied))
        .event_handler(SpawnThenFail)
        .build()
        .unwrap();
    w.place("o1").await;
    for _ in 0..3 {
        w.tick(&rt).await.unwrap();
        w.clock.advance(Duration::from_secs(600));
    }
    assert!(
        w.all_instances().await.is_empty(),
        "the spawned saga was rolled back"
    );
    assert!(
        w.deadline_count().await == 0,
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

// ---- deadlines ------------------------------------------------------------------------------

fn deadline_worker(w: &World, owner: ScriptedOwner) -> Worker {
    w.builder()
        .event_handler(OfferEventHandler)
        .deadline_owner(owner)
        .build()
        .unwrap()
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_deadline_is_delivered_once_at_its_due_time(pool: PgPool) {
    let w = World::new(pool).await;
    let owner = ScriptedOwner::new(Reply::Applied);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    let id = offer_key("o1").id();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(
        (d.generation, d.status),
        (1, cqrs_es_flow::store::DeadlineStatus::Scheduled)
    );

    w.clock.advance(Duration::from_secs(59 * 60));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 0);
    w.clock.advance(Duration::from_secs(60));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 1);
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 0);
    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 0);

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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rescheduling_bumps_the_generation_and_replaces_the_due_time(pool: PgPool) {
    let w = World::new(pool).await;
    let owner = ScriptedOwner::new(Reply::Applied);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    // Cancelled -> OfferReactor reschedules at now + 3h.
    w.orders.execute("o1", OrderCmd::Cancel).await.unwrap();
    w.tick(&rt).await.unwrap();
    let id = offer_key("o1").id();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.generation, 2);
    assert_eq!(d.due_at, w.clock.now() + chrono::Duration::hours(3));

    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(
        w.tick(&rt).await.unwrap().deliveries,
        0,
        "the 1h schedule is gone"
    );
    w.clock.advance(Duration::from_secs(2 * 3600));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 1);
    assert_eq!(*calls.lock().unwrap(), [(2, 1)]);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_delivery_of_an_old_generation_is_a_no_op(pool: PgPool) {
    use cqrs_es_flow::store::{DeadlineStatus, DeliveredOutcome, DeliveryRecord, DueItem};
    use cqrs_es_flow::tx::ScheduleDeadline;

    let w = World::new(pool).await;
    let rt = deadline_worker(&w, ScriptedOwner::new(Reply::Applied));
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn cancelling_prevents_delivery(pool: PgPool) {
    let w = World::new(pool).await;
    let owner = ScriptedOwner::new(Reply::Applied);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    w.orders.execute("o1", OrderCmd::Confirm).await.unwrap();
    w.tick(&rt).await.unwrap();
    let d = w
        .store
        .deadline(offer_key("o1").id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.status, cqrs_es_flow::store::DeadlineStatus::Cancelled);
    w.clock.advance(Duration::from_secs(7200));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 0);
    assert!(calls.lock().unwrap().is_empty());
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn an_owner_can_reschedule_a_delivery(pool: PgPool) {
    let w = World::new(pool).await;
    let owner = ScriptedOwner::new(Reply::Reschedule(chrono::Duration::minutes(30)));
    let calls = Arc::clone(&owner.calls);
    let reply = Arc::clone(&owner.reply);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 1);
    let id = offer_key("o1").id();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, cqrs_es_flow::store::DeadlineStatus::Scheduled);
    assert_eq!(d.generation, 1, "an owner reschedule keeps the generation");
    assert_eq!(d.due_at, w.clock.now() + chrono::Duration::minutes(30));

    *reply.lock().unwrap() = Reply::Applied;
    w.clock.advance(Duration::from_secs(1800));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 1);
    assert_eq!(*calls.lock().unwrap(), [(1, 1), (1, 1)]);
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, cqrs_es_flow::store::DeadlineStatus::Delivered);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn transient_delivery_errors_retry_then_fail_and_fatal_fails_at_once(pool: PgPool) {
    use cqrs_es_flow::store::DeadlineStatus;
    let w = World::new(pool).await;
    let owner = ScriptedOwner::new(Reply::Transient);
    let calls = Arc::clone(&owner.calls);
    let reply = Arc::clone(&owner.reply);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    let id = offer_key("o1").id();
    w.clock.advance(Duration::from_secs(3600));
    w.tick(&rt).await.unwrap();
    let d = w.store.deadline(id).await.unwrap().unwrap();
    assert_eq!(d.status, DeadlineStatus::Scheduled);
    assert_eq!(d.last_error.as_deref(), Some("later"));
    w.clock.advance(Duration::from_secs(10));
    w.tick(&rt).await.unwrap();
    w.clock.advance(Duration::from_secs(20));
    w.tick(&rt).await.unwrap();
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
    w.tick(&rt).await.unwrap();
    w.clock.advance(Duration::from_secs(3600));
    w.tick(&rt).await.unwrap();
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
    w.tick(&rt).await.unwrap();
    w.clock.advance(Duration::from_secs(3600));
    w.tick(&rt).await.unwrap();
    let d = w
        .store
        .deadline(offer_key("o3").id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.last_error.as_deref(), Some("delivery panicked"));
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_command_deadline_sends_its_command_to_a_real_aggregate(pool: PgPool) {
    use cqrs_es_flow::CommandDeadline;
    let w = World::new(pool).await;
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
    w.tick(&rt).await.unwrap();
    // o2 is already closed by the time its deadline fires: the rejection is "stale".
    w.orders.execute("o2", OrderCmd::Expire).await.unwrap();

    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 2);
    assert_eq!(w.order_events("o1").await, ["Placed", "Expired"]);
    assert_eq!(w.order_events("o2").await, ["Placed", "Expired"]);
    let expired = w.logged("o1", "Expired").await;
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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn operator_retry_is_idempotent_and_recorded(pool: PgPool) {
    let w = World::new(pool).await;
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
    w.tick(&rt).await.unwrap();
    let id = w.only("probe").await.meta.id;
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Failed);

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
    w.tick(&rt).await.unwrap();
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Completed);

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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn operator_terminate_cancels_a_waiting_instance(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = checkout_worker(&w);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    let id = w.only("checkout").await.meta.id;
    assert_eq!(
        w.only("checkout").await.meta.status,
        WorkflowStatus::Waiting
    );

    let op = uuid::Uuid::new_v4();
    rt.control()
        .terminate(id, op, None, "customer called")
        .await
        .unwrap();
    let inst = w.only("checkout").await;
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
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);
    assert_eq!(
        w.only("checkout").await.meta.status,
        WorkflowStatus::Cancelled
    );
    let h = w.store.history(id, 1).await.unwrap();
    assert_eq!(h[0].kind, "operator.terminate");
    assert_eq!(h[0].detail["reason"], "customer called");
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn operator_advance_and_restart(pool: PgPool) {
    let w = World::new(pool).await;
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
    w.tick(&rt).await.unwrap();
    let id = w.only("probe").await.meta.id;
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Failed);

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
    let inst = w.only("probe").await;
    assert_eq!(
        (inst.meta.status, inst.meta.last_error),
        (WorkflowStatus::Ready, None)
    );
    assert_eq!(inst.state, serde_json::json!({ "label": "moved" }));
    w.tick(&rt).await.unwrap();
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Completed);
    assert_eq!(calls.lock().unwrap().last().unwrap().2, "continued");

    let transitions = w.only("probe").await.meta.transitions;
    rt.control()
        .restart(id, uuid::Uuid::new_v4(), None)
        .await
        .unwrap();
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Ready);
    assert_eq!(
        inst.state,
        serde_json::json!({ "label": "o1" }),
        "initial state"
    );
    w.tick(&rt).await.unwrap();
    let inst = w.only("probe").await;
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

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_step_whose_claims_never_finish_fails_after_the_policy_without_running(pool: PgPool) {
    let w = World::new(pool).await;
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Transient("db down".into())))
        .with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;
    assert_eq!(
        w.tick(&rt).await.unwrap().steps_run,
        1,
        "attempt 1 fails and reports back"
    );

    // Attempts 2 and 3 are claimed and never finish (lost leases).
    w.clock.advance(Duration::from_secs(10));
    lose_claims(&w, 2).await;
    // Attempt 4 is past the budget of 3: the instance fails without running the step.
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    let error = inst.meta.last_error.unwrap();
    assert!(
        error.contains("claimed 4 times without finishing"),
        "{error}"
    );
    assert_eq!(calls.lock().unwrap().len(), 1, "the step did not run again");
    w.clock.advance(Duration::from_secs(3600));
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 0);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_step_on_its_last_allowed_attempt_still_runs_after_a_lost_lease(pool: PgPool) {
    let w = World::new(pool).await;
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Transient("db down".into())))
        .with_retry(policy(3));
    let calls = Arc::clone(&workflow.calls);
    let rt = probe_worker(&w, workflow);
    w.place("o1").await;
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);

    // Attempt 2 is lost; attempt 3 is the last the policy allows, so it runs, fails with its own
    // error, and exhausts the policy the normal way.
    w.clock.advance(Duration::from_secs(10));
    lose_claims(&w, 1).await;
    assert_eq!(w.tick(&rt).await.unwrap().steps_run, 1);
    let inst = w.only("probe").await;
    assert_eq!(inst.meta.status, WorkflowStatus::Failed);
    assert_eq!(inst.meta.last_error.as_deref(), Some("db down"));
    let attempts: Vec<u32> = calls.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [1, 3]);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_deadline_whose_claims_never_finish_fails_after_the_policy_without_delivering(
    pool: PgPool,
) {
    use cqrs_es_flow::store::DeadlineStatus;
    let w = World::new(pool).await;
    let owner = ScriptedOwner::new(Reply::Transient);
    let calls = Arc::clone(&owner.calls);
    let rt = deadline_worker(&w, owner);
    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    let id = offer_key("o1").id();
    w.clock.advance(Duration::from_secs(3600));
    w.tick(&rt).await.unwrap();
    assert_eq!(
        w.store.deadline(id).await.unwrap().unwrap().status,
        DeadlineStatus::Scheduled,
        "attempt 1 failed and will be retried"
    );

    w.clock.advance(Duration::from_secs(10));
    lose_claims(&w, 2).await;
    w.tick(&rt).await.unwrap();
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

/// Design 0004, 6.1. Mix correlated wakes and expirations in one worker batch.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn seeded_checkout_waits_and_deadlines(pool: PgPool) {
    use cqrs_es_flow::store::DeadlineStatus;

    let w = World::new(pool).await;
    let rt = w
        .builder()
        .workflow(checkout(&w))
        .starter(CheckoutStarter)
        .event_handler(OfferEventHandler)
        .deadline_owner(ScriptedOwner::new(Reply::Applied))
        .build()
        .unwrap();
    let mut ids = ["a", "b", "c", "d", "e", "f", "g", "h"];
    fastrand::Rng::with_seed(0x5eed).shuffle(&mut ids);
    for id in ids {
        w.place(id).await;
    }
    w.tick(&rt).await.unwrap();
    let waiting = w.instances("checkout").await;
    assert_eq!(waiting.len(), ids.len());
    assert!(
        waiting
            .iter()
            .all(|i| i.meta.status == WorkflowStatus::Waiting)
    );

    for id in &ids[..4] {
        w.payments
            .execute(&format!("pay-{id}"), Capture(10))
            .await
            .unwrap();
    }
    w.tick(&rt).await.unwrap();
    w.clock.advance(Duration::from_secs(30 * 60));
    w.tick(&rt).await.unwrap();
    // Read the outcomes before advancing past the original offer deadlines.
    w.tick(&rt).await.unwrap();
    for (index, id) in ids.iter().enumerate() {
        let outcome = if index < 4 { "Confirmed" } else { "Cancelled" };
        assert_eq!(w.order_events(id).await, ["Placed", outcome]);
    }
    w.clock.advance(Duration::from_secs(30 * 60));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 0);
    // Cancellation rescheduled the unpaid offers for three hours after timeout.
    w.clock.advance(Duration::from_secs(150 * 60));
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 4);
    assert_eq!(w.tick(&rt).await.unwrap().deliveries, 0);
    for id in &ids[4..] {
        let deadline = w.store.deadline(offer_key(id).id()).await.unwrap().unwrap();
        assert_eq!(
            (deadline.generation, deadline.status),
            (2, DeadlineStatus::Delivered)
        );
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn replacement_recovers_a_lost_step_exactly_at_lease_expiry(pool: PgPool) {
    let w = World::new(pool).await;
    let first = probe_worker(
        &w,
        ProbeWorkflow::new(script(|_, _| Behavior::Transient("retry".into())))
            .with_retry(policy(3)),
    );
    w.place("o1").await;
    assert_eq!(w.tick(&first).await.unwrap().steps_run, 1);
    w.clock.advance(Duration::from_secs(10));
    let lost = w
        .store
        .claim_due(
            w.clock.now(),
            1,
            Duration::from_secs(60),
            &cqrs_es_flow::store::DueRoutes::any(),
        )
        .await
        .unwrap();
    assert_eq!(lost.len(), 1);
    drop(first);
    let workflow = ProbeWorkflow::new(script(|_, _| Behavior::Done)).with_retry(policy(3));
    let calls = workflow.calls.clone();
    let replacement = probe_worker(&w, workflow);
    w.clock.advance(Duration::from_secs(59));
    assert_eq!(w.tick(&replacement).await.unwrap().steps_run, 0);
    w.clock.advance(Duration::from_secs(1));
    assert_eq!(w.tick(&replacement).await.unwrap().steps_run, 1);
    assert_eq!(w.tick(&replacement).await.unwrap().steps_run, 0);
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.1)
            .collect::<Vec<_>>(),
        [3]
    );
}
