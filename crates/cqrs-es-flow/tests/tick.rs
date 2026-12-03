//! Live worker tick hook behavior.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use cqrs_es_flow::store::WorkflowStatus;
use cqrs_es_flow::worker::{TickLoop, TickOutcome, WAITS_SUBSCRIPTION};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn ticks_identify_each_live_loop() {
    let world = World::new();
    // The recorder shows two full passes; the failing subscription parks on its first pass.
    world.place("one").await;
    world.place("two").await;
    let (send, mut recv) = mpsc::unbounded_channel();
    let worker = world
        .builder()
        .config(
            test_config()
                .with_subscription_batch(1)
                .with_subscription_retry(policy(1)),
        )
        .event_handler(Recorder::new())
        .event_handler(SpawnThenFail)
        .on_tick(move |which, outcome| {
            let _ = send.send((which, outcome));
        })
        .build()
        .unwrap();

    // run_once has no live-loop notifications.
    let empty = World::new();
    let (once_send, mut once_recv) = mpsc::unbounded_channel();
    let once = empty
        .builder()
        .on_tick(move |a, b| {
            let _ = once_send.send((a, b));
        })
        .build()
        .unwrap();
    once.run_once().await.unwrap();
    assert!(once_recv.try_recv().is_err());

    let shutdown = CancellationToken::new();
    let task = tokio::spawn({
        let worker = worker.clone();
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });
    let mut ticks = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            ticks.push(recv.recv().await.unwrap());
            if ticks
                .iter()
                .filter(|x| **x == (TickLoop::Subscription("recorder"), TickOutcome::Progress))
                .count()
                >= 2
                && ticks.contains(&(TickLoop::Subscription("recorder"), TickOutcome::Idle))
                && ticks.contains(&(
                    TickLoop::Subscription("spawn_then_fail"),
                    TickOutcome::Failed,
                ))
                && ticks.contains(&(
                    TickLoop::Subscription("spawn_then_fail"),
                    TickOutcome::Blocked,
                ))
                && ticks.contains(&(
                    TickLoop::Subscription(WAITS_SUBSCRIPTION),
                    TickOutcome::Idle,
                ))
                && ticks.contains(&(TickLoop::DueQueue, TickOutcome::Idle))
            {
                break;
            }
        }
    })
    .await
    .expect("each loop should report its own outcome");
    shutdown.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn callback_panic_is_supervised() {
    let world = World::new();
    let worker = world
        .builder()
        .on_tick(|_, _| panic!("tick panic"))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let result = tokio::time::timeout(Duration::from_secs(3), worker.run(shutdown.clone()))
        .await
        .unwrap();
    assert!(result.is_err());
    assert!(shutdown.is_cancelled());
}

#[tokio::test]
async fn due_tick_panic_drains_claimed_work_before_returning() {
    let world = World::new();
    world.place("one").await;
    let worker = world
        .builder()
        .workflow(ProbeWorkflow::new(script(|_, _| Behavior::Done)))
        .starter(ProbeStarter)
        .on_tick(|which, outcome| {
            assert_ne!(
                (which, outcome),
                (TickLoop::DueQueue, TickOutcome::Progress),
                "due-queue tick panic"
            );
        })
        .build()
        .unwrap();

    let shutdown = CancellationToken::new();
    let result = tokio::time::timeout(Duration::from_secs(3), worker.run(shutdown.clone()))
        .await
        .unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("due-queue tick panic")
    );
    assert!(shutdown.is_cancelled());
    assert_eq!(world.only("probe").meta.status, WorkflowStatus::Completed);
}

struct HeldHandler {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl EventHandler for HeldHandler {
    const NAME: &'static str = "held";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    async fn handle(&self, _: &mut FlowTx<'_>, _: &LogEvent) -> Result<(), EventHandlerError> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[tokio::test]
async fn cancelled_in_flight_subscription_does_not_tick() {
    let world = World::new();
    world.place("held").await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (send, mut recv) = mpsc::unbounded_channel();
    let worker = world
        .builder()
        .event_handler(HeldHandler {
            entered: entered.clone(),
            release: release.clone(),
        })
        .on_tick(move |which, outcome| {
            let _ = send.send((which, outcome));
        })
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    while let Ok((which, _)) = recv.try_recv() {
        assert_ne!(which, TickLoop::Subscription("held"));
    }
    shutdown.cancel();
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    while let Ok((which, _)) = recv.try_recv() {
        assert_ne!(which, TickLoop::Subscription("held"));
    }
}

#[tokio::test]
async fn due_queue_reports_claims_and_saturation_separately() {
    let world = World::new();
    world.place("one").await;
    let (send, mut recv) = mpsc::unbounded_channel();
    let worker = world
        .builder()
        .config(test_config().with_concurrency(1))
        .workflow(ProbeWorkflow::new(script(|_, _| {
            Behavior::Hang(Duration::from_millis(100))
        })))
        .starter(ProbeStarter)
        .on_tick(move |which, outcome| {
            let _ = send.send((which, outcome));
        })
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut claimed = false;
        loop {
            match recv.recv().await.unwrap() {
                (TickLoop::DueQueue, TickOutcome::Progress) => claimed = true,
                (TickLoop::DueQueue, TickOutcome::Saturated) if claimed => break,
                _ => {}
            }
        }
    })
    .await
    .expect("due queue should claim and then report full capacity");
    shutdown.cancel();
    task.await.unwrap().unwrap();
}
