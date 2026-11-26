//! Polling and wake-up hints through the worker: a state that returns `Next::poll(self, ..)`,
//! the hint declared by `State::wake_on`, and what the store records (no history for an
//! unchanged round, `polls`, `transitions` and the command id of every round).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use cqrs_es_flow::store::{FlowStore, NextRun, StepRecord, WorkflowStatus};
use cqrs_es_flow::testing::WorkflowTest;
use cqrs_es_flow::workflow::WorkflowState;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const EVERY: Duration = Duration::from_secs(60);

/// What each round saw: the wake, the transition count and the command id.
type Seen = Arc<Mutex<Vec<(Ticked, u64, Uuid)>>>;

pub struct WatcherWorkflow {
    /// Set by the test: "the thing happened".
    ready: Arc<AtomicBool>,
    seen: Seen,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Watch {
    order_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Finished {
    order_id: String,
}

/// Looks at a flag; polls itself until it is set. `Watch` lists itself among its targets.
#[cqrs_es_flow::workflow(name = "watcher", workflow = WatcherWorkflow)]
#[derive(Debug)]
pub enum Watcher {
    #[start]
    #[sleeps]
    Watch(Watch) = Watch | Finished,
    Finished(Finished),
}

impl State<WatcherWorkflow> for Watch {
    type Next = watcher::WatchNext;
    type Wake = Ticked;

    fn wake_on(&self) -> Option<AwaitSpec> {
        Some(AwaitSpec::on::<Payment>(format!("pay-{}", self.order_id)).events(["Captured"]))
    }

    async fn step(
        self,
        workflow: &WatcherWorkflow,
        ctx: &StepCtx,
        wake: Ticked,
    ) -> Result<Next<watcher::WatchNext>, StepError> {
        workflow
            .seen
            .lock()
            .unwrap()
            .push((wake, ctx.transition(), ctx.command_id()));
        if workflow.ready.load(Ordering::SeqCst) {
            Ok(Next::go(Finished {
                order_id: self.order_id,
            }))
        } else {
            Ok(Next::poll(self, EVERY))
        }
    }
}

impl State<WatcherWorkflow> for Finished {
    type Next = watcher::FinishedNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &WatcherWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<watcher::FinishedNext>, StepError> {
        Ok(Next::done())
    }
}

pub struct WatcherStarter;

impl WorkflowStarter for WatcherStarter {
    type Workflow = WatcherWorkflow;
    const NAME: &'static str = "watcher_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<Watcher>> {
        Some(Start::from_event::<WatcherWorkflow>(
            event,
            Watcher::Watch(Watch {
                order_id: event.aggregate_id.clone(),
            }),
        ))
    }
}

struct Setup {
    w: World,
    rt: Worker,
    ready: Arc<AtomicBool>,
    seen: Seen,
}

fn setup() -> Setup {
    let w = World::new();
    let ready = Arc::new(AtomicBool::new(false));
    let seen = Seen::default();
    let rt = w
        .builder()
        .workflow(WatcherWorkflow {
            ready: ready.clone(),
            seen: seen.clone(),
        })
        .starter(WatcherStarter)
        .build()
        .unwrap();
    Setup { w, rt, ready, seen }
}

#[test]
fn the_graph_allows_the_state_to_move_to_itself() {
    assert!(Watcher::GRAPH.allows("Watch", "Watch"));
    assert!(Watcher::GRAPH.allows("Watch", "Finished"));
    assert!(Watcher::GRAPH.step("Watch").unwrap().sleeps);
}

#[test]
fn wake_on_of_a_state_reaches_the_workflow_state_enum() {
    let watch = Watcher::Watch(Watch {
        order_id: "o1".into(),
    });
    assert_eq!(
        watch.wake_on(),
        Some(AwaitSpec::on::<Payment>("pay-o1").events(["Captured"]))
    );
    let finished = Watcher::Finished(Finished {
        order_id: "o1".into(),
    });
    assert_eq!(finished.wake_on(), None, "the default is no hint");
}

fn poll_decision() -> Next<Watcher> {
    // What `Watch::step` returns, lifted into the workflow's state enum as `dispatch` does.
    Next::<watcher::WatchNext>::poll(
        Watch {
            order_id: "o1".into(),
        },
        EVERY,
    )
    .map(Into::into)
}

#[tokio::test]
async fn a_poll_decision_stores_a_timer_with_the_target_states_hint() {
    let now = chrono::Utc::now();
    let record = cqrs_es_flow::worker::next_to_record(poll_decision(), now).unwrap();
    let StepRecord::Advanced { step, next, .. } = record else {
        panic!("{record:?}");
    };
    let hint = AwaitSpec::on::<Payment>("pay-o1").events(["Captured"]);
    assert_eq!(step, "Watch");
    assert_eq!(
        next,
        NextRun::at_hinted(now + chrono::Duration::seconds(60), Some(hint))
    );

    // An explicit hint on the decision wins over the state's.
    let spec = AwaitSpec::new("Other", "x");
    let record =
        cqrs_es_flow::worker::next_to_record(poll_decision().with_wake_on(Some(spec.clone())), now)
            .unwrap();
    let StepRecord::Advanced { next, .. } = record else {
        panic!("{record:?}");
    };
    assert_eq!(
        next,
        NextRun::at_hinted(now + chrono::Duration::seconds(60), Some(spec))
    );
}

#[tokio::test]
async fn workflow_test_asserts_the_poll_and_its_hint() {
    let test = WorkflowTest::new(WatcherWorkflow {
        ready: Arc::new(AtomicBool::new(false)),
        seen: Seen::default(),
    });
    let hint = AwaitSpec::on::<Payment>("pay-o1").events(["Captured"]);
    test.given(Watcher::Watch(Watch {
        order_id: "o1".into(),
    }))
    .wake(Wake::Nudged)
    .await
    .expect_poll(EVERY)
    .expect_wake_on(&hint)
    .expect_step("Watch");
}

#[tokio::test]
async fn every_round_is_a_new_transition_and_an_unchanged_one_writes_no_history() {
    let Setup { w, rt, seen, .. } = setup();
    w.place("o1").await;
    rt.run_once().await.unwrap(); // starts, looks, polls
    for _ in 0..2 {
        w.clock.advance(EVERY);
        rt.run_once().await.unwrap();
    }

    let seen = seen.lock().unwrap().clone();
    let wakes: Vec<_> = seen.iter().map(|(wake, ..)| *wake).collect();
    assert_eq!(wakes, [Ticked::Started, Ticked::Timer, Ticked::Timer]);
    let transitions: Vec<_> = seen.iter().map(|(_, t, _)| *t).collect();
    assert_eq!(transitions, [0, 1, 2], "a poll is a new logical transition");
    let ids: std::collections::HashSet<_> = seen.iter().map(|(.., id)| *id).collect();
    assert_eq!(ids.len(), 3, "so commands sent in each round get new ids");

    let instance = w.only("watcher");
    assert_eq!(instance.meta.status, WorkflowStatus::Ready);
    assert_eq!((instance.meta.transitions, instance.meta.polls), (3, 3));
    let history: Vec<_> = w
        .store
        .history(instance.meta.id, 100)
        .await
        .unwrap()
        .into_iter()
        .map(|h| h.kind)
        .collect();
    assert_eq!(history, ["saga.spawned"], "no step.advanced per round");
}

#[tokio::test]
async fn a_hinted_event_runs_the_step_early_with_nudged_and_never_delivers_the_event() {
    let Setup { w, rt, ready, seen } = setup();
    w.place("o1").await;
    rt.run_once().await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);

    // An unrelated payment does nothing; the step is not due for a minute.
    w.payments.execute("pay-other", Capture(1)).await.unwrap();
    rt.run_once().await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);

    // The hinted one makes the next look happen now. The thing itself is not set yet: the step
    // finds nothing new and polls again, and the event was not handed to it.
    w.payments.execute("pay-o1", Capture(42)).await.unwrap();
    rt.run_once().await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 2);
    assert_eq!(seen.lock().unwrap()[1].0, Ticked::Nudged);
    assert_eq!(w.only("watcher").meta.status, WorkflowStatus::Ready);

    // A second hinted event nudges the new round again (a fresh hint was armed with it) and the
    // step, finding the flag, moves on.
    ready.store(true, Ordering::SeqCst);
    w.payments.execute("pay-o1", Capture(43)).await.unwrap();
    rt.run_once().await.unwrap();
    assert_eq!(seen.lock().unwrap()[2].0, Ticked::Nudged);
    assert_eq!(w.only("watcher").meta.status, WorkflowStatus::Completed);
}

#[tokio::test]
async fn a_hint_missed_costs_only_the_interval() {
    let Setup { w, rt, ready, seen } = setup();
    w.place("o1").await;
    rt.run_once().await.unwrap();

    // The thing happens, but its event does not reach the matcher: nothing nudges.
    ready.store(true, Ordering::SeqCst);
    rt.run_once().await.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);

    w.clock.advance(EVERY);
    rt.run_once().await.unwrap();
    assert_eq!(w.only("watcher").meta.status, WorkflowStatus::Completed);
}

// ---- the hint declared on the state with `#[wakes_on(..)]` ------------------------------------

pub struct DeclaredWorkflow;

#[derive(Debug, Serialize, Deserialize)]
pub struct Look {
    order_id: String,
}

/// The hint is declared on the variant; `self` in `id = ..` is the state being entered.
#[cqrs_es_flow::workflow(name = "declared", workflow = DeclaredWorkflow)]
#[derive(Debug)]
pub enum Declared {
    #[start]
    #[sleeps]
    #[wakes_on(Payment: Captured, id = format!("pay-{}", self.order_id))]
    Look(Look) = Look,
}

impl State<DeclaredWorkflow> for Look {
    type Next = declared::LookNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &DeclaredWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<declared::LookNext>, StepError> {
        Ok(Next::poll(self, EVERY))
    }
}

#[tokio::test]
async fn wakes_on_generates_the_hint_and_the_step_is_checked_by_workflow_test() {
    let look = Declared::Look(Look {
        order_id: "o9".into(),
    });
    let hint = AwaitSpec::on::<Payment>("pay-o9").events(["Captured"]);
    assert_eq!(look.wake_on(), Some(hint.clone()));

    WorkflowTest::new(DeclaredWorkflow)
        .given(look)
        .wake(Wake::Timer)
        .await
        .expect_poll(EVERY)
        .expect_wake_on(&hint);
}

pub struct BothWorkflow;

#[derive(Debug, Serialize, Deserialize)]
pub struct Twice {
    order_id: String,
}

/// A state with `#[wakes_on]` that also implements `State::wake_on`: ambiguous.
#[cqrs_es_flow::workflow(name = "both", workflow = BothWorkflow)]
#[derive(Debug)]
pub enum Both {
    #[start]
    #[sleeps]
    #[wakes_on(Payment: Captured, id = self.order_id.clone())]
    Twice(Twice) = Twice,
}

impl State<BothWorkflow> for Twice {
    type Next = both::TwiceNext;
    type Wake = Ticked;

    fn wake_on(&self) -> Option<AwaitSpec> {
        Some(AwaitSpec::new("Payment", "x"))
    }

    async fn step(
        self,
        _: &BothWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<both::TwiceNext>, StepError> {
        Ok(Next::poll(self, EVERY))
    }
}

/// Which one would win is not defined, so it is not left to chance: debug builds refuse.
#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "has `#[wakes_on(..)]` and its own `State::wake_on`")]
fn declaring_the_hint_twice_is_refused() {
    let _ = Both::Twice(Twice {
        order_id: "o1".into(),
    })
    .wake_on();
}
