//! The aggregate's own "already done": a strict aggregate rejects a replayed command, and the
//! stamped send paths (`StepCtx::execute` / `StepCtx::send`, `Handle::send_to_with_id`) classify
//! that rejection as `Executed::Duplicate` instead of failing the workflow. The ledger-duplicate
//! path composes with it: both are one outcome to the step author. The store-level contract
//! itself is in the shared conformance suite, `tests/conformance.rs`.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError, CqrsFramework};
use cqrs_es_flow::store::WorkflowStatus;
use cqrs_es_flow::testing::{RecordingDispatch, WorkflowTest};
use cqrs_es_flow::{AlreadyDone, DomainEvent, Executed, Handle};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// ---- a strict aggregate: a repeat of a transition is rejected, not a no-op ---------------------

/// How many times an aggregate's `handle` ran (a rejected command runs it too: cqrs-es hands the
/// metadata to the store only after the aggregate decided).
type Calls = Arc<AtomicU32>;

#[derive(Default, Serialize, Deserialize)]
struct StrictOrder {
    placed: bool,
    confirmed: bool,
}

#[derive(Clone, Debug)]
enum StrictCmd {
    Place,
    Confirm,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum StrictEvent {
    Placed,
    Confirmed,
}

#[derive(Debug, thiserror::Error)]
enum StrictError {
    #[error("already placed")]
    AlreadyPlaced(#[source] AlreadyDone),
    #[error("already confirmed")]
    AlreadyConfirmed(#[source] AlreadyDone),
    #[error("not placed")]
    NotPlaced,
}

impl Aggregate for StrictOrder {
    const TYPE: &'static str = "StrictOrder";
    type Command = StrictCmd;
    type Event = StrictEvent;
    type Error = StrictError;
    type Services = Calls;

    async fn handle(
        &mut self,
        cmd: StrictCmd,
        services: &Calls,
        sink: &EventSink<Self>,
    ) -> Result<(), StrictError> {
        services.fetch_add(1, Ordering::SeqCst);
        match cmd {
            StrictCmd::Place if self.placed => {
                return Err(StrictError::AlreadyPlaced(AlreadyDone::new(
                    "the order already exists",
                )));
            }
            StrictCmd::Place => sink.write(StrictEvent::Placed, self).await,
            StrictCmd::Confirm if self.confirmed => {
                return Err(StrictError::AlreadyConfirmed(AlreadyDone::new(
                    "the order is already confirmed",
                )));
            }
            StrictCmd::Confirm if self.placed => sink.write(StrictEvent::Confirmed, self).await,
            StrictCmd::Confirm => return Err(StrictError::NotPlaced),
        }
        Ok(())
    }

    fn apply(&mut self, event: StrictEvent) {
        match event {
            StrictEvent::Placed => self.placed = true,
            StrictEvent::Confirmed => self.confirmed = true,
        }
    }
}

type StrictOrders = Arc<CqrsFramework<StrictOrder, MemEventStore<StrictOrder>>>;

// ---- a lenient aggregate: it accepts a repeat, so the store's ledger catches it ----------------

#[derive(Default, Serialize, Deserialize)]
struct LenientOrder {
    placed: bool,
}

#[derive(Clone, Debug)]
enum LenientCmd {
    Place,
    Confirm,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum LenientEvent {
    Placed,
    Confirmed,
}

#[derive(Debug, thiserror::Error)]
#[error("lenient order: {0}")]
struct LenientError(&'static str);

impl Aggregate for LenientOrder {
    const TYPE: &'static str = "LenientOrder";
    type Command = LenientCmd;
    type Event = LenientEvent;
    type Error = LenientError;
    type Services = Calls;

    async fn handle(
        &mut self,
        cmd: LenientCmd,
        services: &Calls,
        sink: &EventSink<Self>,
    ) -> Result<(), LenientError> {
        services.fetch_add(1, Ordering::SeqCst);
        match cmd {
            LenientCmd::Place if self.placed => {
                return Err(LenientError("already placed"));
            }
            LenientCmd::Place => sink.write(LenientEvent::Placed, self).await,
            // A repeat is accepted (a no-op with an event, in the example's style): the store's
            // command ledger is what stops the second commit.
            LenientCmd::Confirm => sink.write(LenientEvent::Confirmed, self).await,
        }
        Ok(())
    }

    fn apply(&mut self, event: LenientEvent) {
        match event {
            LenientEvent::Placed => self.placed = true,
            LenientEvent::Confirmed => {}
        }
    }
}

type LenientOrders = Arc<CqrsFramework<LenientOrder, MemEventStore<LenientOrder>>>;

// ---- the workflow under test: send one command, crash once on the way back ----------------------

/// What the step saw from each send, oldest first.
type Saw = Arc<Mutex<Vec<Executed>>>;

struct Replay<C: Aggregate + 'static> {
    orders: Arc<CqrsFramework<C, MemEventStore<C>>>,
    cmd: C::Command,
    /// Whether the first attempt "crashes" after the send committed (the step is not recorded).
    crash_first: bool,
    attempt: AtomicU32,
    saw: Saw,
}

impl<C> Workflow for Replay<C>
where
    C: Aggregate + 'static,
    C::Error: 'static,
    C::Command: Clone + Send + Sync,
{
    const NAME: &'static str = "replay";
    type State = ProbeState;

    async fn step(
        &self,
        ctx: &StepCtx,
        _state: ProbeState,
        _wake: Wake,
    ) -> Result<Next<ProbeState>, StepError> {
        let attempt = self.attempt.fetch_add(1, Ordering::SeqCst);
        let sent = ctx
            .execute(&self.orders, "o1", self.cmd.clone())
            .await
            .map_err(StepError::from_aggregate)?;
        self.saw.lock().unwrap().push(sent);
        if attempt == 0 && self.crash_first {
            return Err(StepError::transient("crashed before recording the step"));
        }
        Ok(Next::done())
    }
}

struct StrictReplayStarter;

impl WorkflowStarter for StrictReplayStarter {
    type Workflow = Replay<StrictOrder>;
    const NAME: &'static str = "replay_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<StrictOrder>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<ProbeState>> {
        Some(Start::from_event::<Replay<StrictOrder>>(
            event,
            ProbeState::Probe {
                label: event.aggregate_id.clone(),
            },
        ))
    }
}

struct LenientReplayStarter;

impl WorkflowStarter for LenientReplayStarter {
    type Workflow = Replay<LenientOrder>;
    const NAME: &'static str = "replay_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<LenientOrder>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<ProbeState>> {
        Some(Start::from_event::<Replay<LenientOrder>>(
            event,
            ProbeState::Probe {
                label: event.aggregate_id.clone(),
            },
        ))
    }
}

fn strict_world(w: &World) -> StrictOrders {
    Arc::new(CqrsFramework::new(
        w.store.event_store::<StrictOrder>(),
        vec![],
        Calls::default(),
    ))
}

fn events_of(w: &World, aggregate_type: &str, id: &str) -> Vec<String> {
    w.store
        .log()
        .into_iter()
        .filter(|e| e.aggregate_type == aggregate_type && e.aggregate_id == id)
        .map(|e| e.event_type)
        .collect()
}

fn observed(saw: &Saw) -> Vec<Executed> {
    saw.lock().unwrap().clone()
}

// ---- the crash-replay scenarios ----------------------------------------------------------------

/// The HANDOFF scenario: the step committed its command and crashed before recording itself.
/// The retry sends the same command id; the strict aggregate rejects the repeat ("already
/// confirmed"), and the send is classified as already done instead of failing the workflow.
#[tokio::test]
async fn a_replayed_strict_transition_satisfies_the_step() {
    let w = World::new();
    let strict = strict_world(&w);
    strict.execute("o1", StrictCmd::Place).await.unwrap();

    let saw = Saw::default();
    let rt = w
        .builder()
        .workflow(Replay {
            orders: Arc::clone(&strict),
            cmd: StrictCmd::Confirm,
            crash_first: true,
            attempt: AtomicU32::new(0),
            saw: Arc::clone(&saw),
        })
        .starter(StrictReplayStarter)
        .build()
        .unwrap();

    // First attempt: the send commits, then the step crashes before recording itself.
    rt.run_once().await.unwrap();
    assert_eq!(w.only("replay").meta.status, WorkflowStatus::Ready);
    assert_eq!(observed(&saw), [Executed::Applied]);
    assert_eq!(events_of(&w, "StrictOrder", "o1"), ["Placed", "Confirmed"]);

    // The retry: the aggregate rejects the repeat, the send is satisfied.
    w.clock.advance(Duration::from_secs(60));
    rt.run_once().await.unwrap();
    assert_eq!(
        w.only("replay").meta.status,
        WorkflowStatus::Completed,
        "the replayed strict command must satisfy the step, not fail the workflow"
    );
    assert_eq!(w.only("replay").meta.last_error, None);
    assert_eq!(observed(&saw), [Executed::Applied, Executed::Duplicate]);
    assert_eq!(events_of(&w, "StrictOrder", "o1"), ["Placed", "Confirmed"]);
}

/// The create shape: the order already exists (placed here directly, the way an HTTP handler
/// would — no `flow.command_id`, so the ledger cannot recognise the workflow's replay), and the
/// workflow's first step sends `Place` again.
#[tokio::test]
async fn a_replayed_strict_create_satisfies_the_step() {
    let w = World::new();
    let strict = strict_world(&w);
    strict.execute("o1", StrictCmd::Place).await.unwrap();

    let saw = Saw::default();
    let rt = w
        .builder()
        .workflow(Replay {
            orders: Arc::clone(&strict),
            cmd: StrictCmd::Place,
            crash_first: false,
            attempt: AtomicU32::new(0),
            saw: Arc::clone(&saw),
        })
        .starter(StrictReplayStarter)
        .build()
        .unwrap();

    rt.run_once().await.unwrap();
    assert_eq!(w.only("replay").meta.status, WorkflowStatus::Completed);
    assert_eq!(w.only("replay").meta.last_error, None);
    assert_eq!(observed(&saw), [Executed::Duplicate]);
    assert_eq!(events_of(&w, "StrictOrder", "o1"), ["Placed"]);
}

/// A rejection without the marker is a genuine rejection: still fatal. The lenient aggregate
/// refuses a repeated `Place` with the same words and no marker.
#[tokio::test]
async fn a_genuine_rejection_still_fails_the_workflow() {
    let w = World::new();
    let lenient: LenientOrders = Arc::new(CqrsFramework::new(
        w.store.event_store::<LenientOrder>(),
        vec![],
        Calls::default(),
    ));
    lenient.execute("o1", LenientCmd::Place).await.unwrap();

    let saw = Saw::default();
    let rt = w
        .builder()
        .workflow(Replay {
            orders: Arc::clone(&lenient),
            cmd: LenientCmd::Place,
            crash_first: false,
            attempt: AtomicU32::new(0),
            saw: Arc::clone(&saw),
        })
        .starter(LenientReplayStarter)
        .build()
        .unwrap();

    rt.run_once().await.unwrap();
    assert_eq!(w.only("replay").meta.status, WorkflowStatus::Failed);
    assert_eq!(observed(&saw), [], "the send never returned");
    let error = w.only("replay").meta.last_error.expect("a fatal error");
    assert!(error.contains("already placed"), "{error}");
}

/// The ledger-duplicate path composes: a lenient aggregate accepts the replayed command, the
/// store refuses the commit, and the step sees the same `Executed::Duplicate` — indistinguishable
/// from the aggregate's own "already done".
#[tokio::test]
async fn a_ledger_duplicate_reports_the_same_duplicate() {
    let w = World::new();
    let calls = Calls::default();
    let lenient: LenientOrders = Arc::new(CqrsFramework::new(
        w.store.event_store::<LenientOrder>(),
        vec![],
        Arc::clone(&calls),
    ));
    lenient.execute("o1", LenientCmd::Place).await.unwrap();
    // Count only the workflow's sends from here on.
    calls.store(0, Ordering::SeqCst);

    let saw = Saw::default();
    let rt = w
        .builder()
        .workflow(Replay {
            orders: Arc::clone(&lenient),
            cmd: LenientCmd::Confirm,
            crash_first: true,
            attempt: AtomicU32::new(0),
            saw: Arc::clone(&saw),
        })
        .starter(LenientReplayStarter)
        .build()
        .unwrap();

    rt.run_once().await.unwrap();
    w.clock.advance(Duration::from_secs(60));
    rt.run_once().await.unwrap();

    assert_eq!(w.only("replay").meta.status, WorkflowStatus::Completed);
    assert_eq!(observed(&saw), [Executed::Applied, Executed::Duplicate]);
    // The aggregate accepted, the store refused the commit: one Confirmed, two handle calls.
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(events_of(&w, "LenientOrder", "o1"), ["Placed", "Confirmed"]);
}

// ---- the handle path: an idempotency-keyed retry is a success ----------------------------------

#[tokio::test]
async fn an_idempotency_keyed_retry_of_a_strict_command_succeeds() {
    let w = World::new();
    let strict = strict_world(&w);
    strict.execute("o1", StrictCmd::Place).await.unwrap();
    strict.execute("o1", StrictCmd::Confirm).await.unwrap();

    let handle = Handle::new(Arc::clone(&strict));
    // The effect is already in place; a retried request with the same key is satisfied.
    let replay = handle
        .send_to_with_id("o1", StrictCmd::Confirm, Uuid::new_v4())
        .await
        .unwrap();
    assert_eq!(replay.executed, Executed::Duplicate);

    // On a fresh order the command simply applies.
    strict.execute("o2", StrictCmd::Place).await.unwrap();
    let applied = handle
        .send_to_with_id("o2", StrictCmd::Confirm, Uuid::new_v4())
        .await
        .unwrap();
    assert_eq!(applied.executed, Executed::Applied);
}

// ---- one step, no worker: the classification sits in the send, not the aggregate ---------------

struct SendOnly(Handle<StrictOrder>);

impl Workflow for SendOnly {
    const NAME: &'static str = "send_only";
    type State = ProbeState;

    async fn step(
        &self,
        ctx: &StepCtx,
        _state: ProbeState,
        _wake: Wake,
    ) -> Result<Next<ProbeState>, StepError> {
        let sent = ctx
            .send_to(&self.0, "o1", StrictCmd::Confirm)
            .await
            .map_err(StepError::from_aggregate)?;
        assert_eq!(sent, Executed::Duplicate);
        Ok(Next::done())
    }
}

#[tokio::test]
async fn a_strict_rejection_behind_a_fake_dispatch_satisfies_the_step() {
    let dispatch = RecordingDispatch::<StrictOrder>::new();
    dispatch.script([Err(AggregateError::UserError(
        StrictError::AlreadyConfirmed(AlreadyDone::new("the order is already confirmed")),
    ))]);
    let test = WorkflowTest::new(SendOnly(dispatch.handle()));
    test.given(ProbeState::Probe { label: "o1".into() })
        .wake(Wake::Started)
        .await
        .expect_done();

    // A genuine rejection is fatal through the same `?`.
    let dispatch = RecordingDispatch::<StrictOrder>::new();
    dispatch.script([Err(AggregateError::UserError(StrictError::NotPlaced))]);
    let test = WorkflowTest::new(SendOnly(dispatch.handle()));
    test.given(ProbeState::Probe { label: "o1".into() })
        .wake(Wake::Started)
        .await
        .expect_error();
}
