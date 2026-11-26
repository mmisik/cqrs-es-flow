//! Concurrency and fencing end to end: several workers on one queue, a lost lease, and the
//! database clock. Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod flowfix;

use std::sync::Arc;
use std::time::Duration;

use cqrs_es_flow::store::WorkflowStatus;
use flowfix::*;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

fn probe_worker_on(w: &World, workflow: ProbeWorkflow) -> Worker {
    w.builder()
        .workflow(workflow)
        .starter(ProbeStarter)
        .build()
        .unwrap()
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn two_workers_never_run_the_same_step_twice(pool: PgPool) {
    let w = World::new(pool).await;
    let calls: Calls = Arc::default();
    let make = |calls: &Calls| {
        let mut workflow = ProbeWorkflow::new(script(|_, _| Behavior::Done));
        workflow.calls = Arc::clone(calls);
        probe_worker_on(&w, workflow)
    };
    let (a, b) = (make(&calls), make(&calls));
    for i in 0..40 {
        w.place(&format!("o{i}")).await;
    }
    // Both drain the same subscriptions and the same queue at once. One `run_once` may find
    // nothing due while the other holds a subscription mid-batch, so go on until done.
    let mut steps = 0;
    for _ in 0..50 {
        w.settle().await;
        let (ra, rb) = tokio::join!(a.run_once(), b.run_once());
        steps += ra.unwrap().steps_run + rb.unwrap().steps_run;
        if steps >= 40 {
            break;
        }
    }
    assert_eq!(steps, 40);
    assert_eq!(
        calls.lock().unwrap().len(),
        40,
        "every step ran exactly once"
    );
    let all = w.instances("probe").await;
    assert_eq!(all.len(), 40);
    assert!(
        all.iter()
            .all(|r| r.meta.status == WorkflowStatus::Completed)
    );
    assert!(all.iter().all(|r| r.meta.transitions == 1));
}

/// Two workers with real tasks, the system clock and the database clock.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn run_processes_work_on_database_time_and_stops_on_cancel(pool: PgPool) {
    let w = World::with(pool, false).await;
    let calls: Calls = Arc::default();
    let token = CancellationToken::new();
    let mut handles = Vec::new();
    for _ in 0..2 {
        let mut workflow = ProbeWorkflow::new(script(|ctx, _| {
            if ctx.transition() == 0 {
                Behavior::SleepFor(Duration::from_millis(100))
            } else {
                Behavior::Done
            }
        }));
        workflow.calls = Arc::clone(&calls);
        let rt = Worker::builder(w.store.clone())
            .config(WorkerConfig::default().with_poll_interval(Duration::from_millis(20)))
            .workflow(workflow)
            .starter(ProbeStarter)
            .event_handler(OfferEventHandler)
            .deadline_owner(ScriptedOwner::new(Reply::Applied))
            .build()
            .unwrap();
        let token = token.clone();
        handles.push(tokio::spawn(async move { rt.run(token).await }));
    }
    for i in 0..30 {
        w.place(&format!("o{i}")).await;
    }
    let started = tokio::time::Instant::now();
    loop {
        let done = w
            .instances("probe")
            .await
            .iter()
            .filter(|r| r.meta.status == WorkflowStatus::Completed)
            .count();
        if done == 30 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "timed out: {done} done"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    token.cancel();
    for h in handles {
        h.await.unwrap().unwrap();
    }
    // The offer deadlines were scheduled on database time and are not due for an hour.
    assert_eq!(w.deadline_count().await, 30);
    let calls = calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        60,
        "two steps per instance, none twice: {calls:?}"
    );
    assert_eq!(calls.iter().filter(|c| c.2 == "started").count(), 30);
    assert_eq!(calls.iter().filter(|c| c.2 == "timer").count(), 30);
}

/// A worker whose lease expired finishes after another worker re-claimed the instance: its
/// result is fenced out and overwrites nothing.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_stale_worker_cannot_overwrite_a_reclaimed_step(pool: PgPool) {
    let w = World::new(pool).await;
    let workflow = ProbeWorkflow::new(script(|ctx, _| match ctx.attempt() {
        // The first attempt is slow and would complete the instance.
        1 => Behavior::Hang(Duration::from_millis(1500)),
        // The re-claim sleeps for an hour.
        _ => Behavior::SleepFor(Duration::from_secs(3600)),
    }));
    let calls = Arc::clone(&workflow.calls);
    let slow = probe_worker_on(&w, workflow);
    let mut workflow =
        ProbeWorkflow::new(script(|_, _| Behavior::SleepFor(Duration::from_secs(3600))));
    workflow.calls = Arc::clone(&calls);
    let fast = probe_worker_on(&w, workflow);

    w.place("o1").await;
    // `slow` claims and hangs inside the step.
    w.settle().await;
    let handle = tokio::spawn({
        let slow = slow.clone();
        async move { slow.run_once().await }
    });
    let started = tokio::time::Instant::now();
    while calls.lock().unwrap().is_empty() {
        assert!(started.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(w.only("probe").await.meta.status, WorkflowStatus::Running);

    // The lease (60 s) runs out; another worker takes over and finishes the step.
    w.clock.advance(Duration::from_secs(61));
    let report = w.tick(&fast).await.unwrap();
    assert_eq!(report.steps_run, 1);
    let after = w.only("probe").await;
    assert_eq!(after.meta.status, WorkflowStatus::Ready);
    assert_eq!(after.meta.transitions, 1);

    // Now the slow worker returns `Done` for its stale claim.
    handle.await.unwrap().unwrap();
    let still = w.only("probe").await;
    assert_eq!(
        still.meta.status,
        WorkflowStatus::Ready,
        "not completed by the stale worker"
    );
    assert_eq!(still.meta.transitions, 1);
    assert_eq!(still.meta.run_at, after.meta.run_at);
    let attempts: Vec<u32> = calls.lock().unwrap().iter().map(|c| c.1).collect();
    assert_eq!(attempts, [1, 2]);
}
