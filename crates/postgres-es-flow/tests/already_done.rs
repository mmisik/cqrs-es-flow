//! The aggregate's own "already done" through the real `Worker` on Postgres: a strict aggregate
//! rejects a replayed command, `StepCtx::execute` classifies it as `Executed::Duplicate`, and the
//! workflow completes. Ported from `cqrs-es-flow/tests/already_done.rs`.
//!
//! Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod flowfix;

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::store::WorkflowStatus;
use cqrs_es_flow::{AlreadyDone, DomainEvent, Executed};
use flowfix::*;
use postgres_es::{PostgresCqrs, postgres_cqrs};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

type Calls = Arc<AtomicU32>;
type Saw = Arc<Mutex<Vec<Executed>>>;

// ---- a strict aggregate: a repeat of a transition is rejected, not a no-op ---------------------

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

type StrictOrders = Arc<PostgresCqrs<StrictOrder>>;

// ---- the workflow under test ------------------------------------------------------------------

struct Replay {
    orders: StrictOrders,
    cmd: StrictCmd,
    /// Whether the first attempt "crashes" after the send committed.
    crash_first: bool,
    attempt: AtomicU32,
    saw: Saw,
}

impl Workflow for Replay {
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

struct ReplayStarter;

impl WorkflowStarter for ReplayStarter {
    type Workflow = Replay;
    const NAME: &'static str = "replay_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<StrictOrder>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<ProbeState>> {
        Some(Start::from_event::<Replay>(
            event,
            ProbeState::Probe {
                label: event.aggregate_id.clone(),
            },
        ))
    }
}

async fn strict_orders(pool: &PgPool) -> (StrictOrders, Calls) {
    let calls = Calls::default();
    let strict = Arc::new(postgres_cqrs::<StrictOrder>(
        pool.clone(),
        vec![],
        Arc::clone(&calls),
    ));
    (strict, calls)
}

async fn events_of(pool: &PgPool, id: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT event_type FROM flow_log
          WHERE aggregate_type = 'StrictOrder' AND aggregate_id = $1
          ORDER BY tx, position",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap()
}

fn observed(saw: &Saw) -> Vec<Executed> {
    saw.lock().unwrap().clone()
}

fn confirm_replay(strict: StrictOrders, crash_first: bool) -> (Replay, Saw) {
    let saw = Saw::default();
    let workflow = Replay {
        orders: strict,
        cmd: StrictCmd::Confirm,
        crash_first,
        attempt: AtomicU32::new(0),
        saw: Arc::clone(&saw),
    };
    (workflow, saw)
}

// ---- the scenarios ----------------------------------------------------------------------------

/// The crash-replay: the step commits its `Confirm` and crashes before recording itself; the
/// retry sends the same command id, the strict aggregate rejects the repeat, and the send is
/// satisfied instead of failing the workflow.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_replayed_strict_transition_satisfies_the_step(pool: PgPool) {
    let w = World::new(pool).await;
    let (strict, _calls) = strict_orders(&w.pool).await;
    strict.execute("o1", StrictCmd::Place).await.unwrap();

    let (workflow, saw) = confirm_replay(Arc::clone(&strict), true);
    let rt = w
        .builder()
        .workflow(workflow)
        .starter(ReplayStarter)
        .build()
        .unwrap();

    w.tick(&rt).await.unwrap();
    assert_eq!(w.only("replay").await.meta.status, WorkflowStatus::Ready);
    assert_eq!(observed(&saw), [Executed::Applied]);
    assert_eq!(events_of(&w.pool, "o1").await, ["Placed", "Confirmed"]);

    w.clock.advance(Duration::from_secs(60));
    w.tick(&rt).await.unwrap();
    assert_eq!(
        w.only("replay").await.meta.status,
        WorkflowStatus::Completed,
        "the replayed strict command must satisfy the step, not fail the workflow"
    );
    assert_eq!(w.only("replay").await.meta.last_error, None);
    assert_eq!(observed(&saw), [Executed::Applied, Executed::Duplicate]);
    assert_eq!(events_of(&w.pool, "o1").await, ["Placed", "Confirmed"]);
}

/// The create shape: the order already exists (placed directly, without the workflow's command
/// id), and the workflow's first step sends `Place` again.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_replayed_strict_create_satisfies_the_step(pool: PgPool) {
    let w = World::new(pool).await;
    let (strict, calls) = strict_orders(&w.pool).await;
    strict.execute("o1", StrictCmd::Place).await.unwrap();
    calls.store(0, Ordering::SeqCst);

    let saw = Saw::default();
    let workflow = Replay {
        orders: Arc::clone(&strict),
        cmd: StrictCmd::Place,
        crash_first: false,
        attempt: AtomicU32::new(0),
        saw: Arc::clone(&saw),
    };
    let rt = w
        .builder()
        .workflow(workflow)
        .starter(ReplayStarter)
        .build()
        .unwrap();

    w.tick(&rt).await.unwrap();
    assert_eq!(
        w.only("replay").await.meta.status,
        WorkflowStatus::Completed
    );
    assert_eq!(w.only("replay").await.meta.last_error, None);
    assert_eq!(observed(&saw), [Executed::Duplicate]);
    assert_eq!(events_of(&w.pool, "o1").await, ["Placed"]);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the retry reached the aggregate and was refused"
    );
}
