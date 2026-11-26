//! What sits on top of receiver-side command deduplication: `CommandDeadline` redelivery, the
//! typed `DuplicateCommand` of `MemEventStore`, and a workflow step replayed after a crash. The
//! store-level contract itself (duplicates recognised, scoped per aggregate, several events as
//! one, concurrent duplicates) is in the shared conformance suite, `tests/conformance.rs`.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use chrono::Utc;
use common::*;
use cqrs_es::AggregateError;
use cqrs_es_flow::deadline::COMMAND_ID_KEY;
use cqrs_es_flow::store::WorkflowStatus;
use cqrs_es_flow::{CommandDeadline, DuplicateCommand, Executed, RawDeadlineKey};
use uuid::Uuid;

fn meta(id: impl ToString) -> std::collections::HashMap<String, String> {
    [(COMMAND_ID_KEY.to_owned(), id.to_string())].into()
}

fn elapsed(owner_id: &str, generation: u64) -> Elapsed<OfferExpiry> {
    let key = RawDeadlineKey {
        kind: "offer_expiry".into(),
        owner_type: "Order".into(),
        owner_id: owner_id.into(),
        slot: String::new(),
    };
    Elapsed::new(
        key,
        generation,
        Utc::now(),
        OfferExpiry { note: "x".into() },
    )
}

/// The reviewer's case: one `CommandDeadline` delivery replayed commits one event.
#[tokio::test]
async fn a_replayed_command_deadline_delivery_commits_once() {
    let w = World::new();
    w.place("o1").await;
    let owner = CommandDeadline::new(Arc::clone(&w.orders), |_: &Elapsed<OfferExpiry>| {
        OrderCmd::Cancel
    });
    let delivery = elapsed("o1", 1);
    for _ in 0..3 {
        assert_eq!(
            owner.elapsed(delivery.clone()).await.unwrap(),
            Outcome::Applied
        );
    }
    assert_eq!(w.order_events("o1"), ["Placed", "Cancelled"]);

    // The next generation is a new command.
    let next = Elapsed::new(
        delivery.key.clone(),
        2,
        delivery.due_at,
        delivery.payload.clone(),
    );
    assert_eq!(owner.elapsed(next.clone()).await.unwrap(), Outcome::Applied);
    assert_eq!(w.order_events("o1"), ["Placed", "Cancelled", "Cancelled"]);

    // So is the next delivery round of a generation the owner rescheduled.
    let again = next.clone().with_round(1);
    assert_eq!(owner.elapsed(again).await.unwrap(), Outcome::Applied);
    assert_eq!(
        w.order_events("o1"),
        ["Placed", "Cancelled", "Cancelled", "Cancelled"]
    );
}

/// The in-memory store's duplicate error is the typed [`DuplicateCommand`] naming the aggregate
/// and the command id. (That a duplicate is recognised, scoped, and writes nothing is checked
/// for every backend by the shared conformance suite.)
#[tokio::test]
async fn the_duplicate_error_carries_the_aggregate_and_command_id() {
    let w = World::new();
    w.place("o1").await;
    let id = Uuid::new_v4();
    for _ in 0..2 {
        let r = w
            .orders
            .execute_with_metadata("o1", OrderCmd::Cancel, meta(id))
            .await;
        if let Err(err) = r {
            let AggregateError::UnexpectedError(inner) = &err else {
                panic!("{err:?}")
            };
            let dup = inner.downcast_ref::<DuplicateCommand>().unwrap();
            assert_eq!(
                (dup.aggregate_type.as_str(), dup.aggregate_id.as_str()),
                ("Order", "o1")
            );
            assert_eq!(dup.command_id, id.to_string());
            return;
        }
    }
    panic!("the second delivery was not refused");
}

// ---- workflow step replay --------------------------------------------------------------------

/// Sends one command through `StepCtx::execute`, then fails transiently on the first attempt
/// (the crash after the command committed), then completes.
struct SendThenCrash {
    orders: Orders,
    crash_once: AtomicU32,
    duplicates: Arc<AtomicU32>,
}

impl Workflow for SendThenCrash {
    const NAME: &'static str = "send_then_crash";
    type State = ProbeState;

    fn retry(&self) -> RetryPolicy {
        policy(5)
    }

    async fn step(
        &self,
        ctx: &StepCtx,
        _state: ProbeState,
        _wake: Wake,
    ) -> Result<Next<ProbeState>, StepError> {
        let sent = ctx
            .execute(&self.orders, "o1", OrderCmd::Cancel)
            .await
            .map_err(StepError::from_aggregate)?;
        if sent == Executed::Duplicate {
            self.duplicates.fetch_add(1, Ordering::SeqCst);
        }
        if self.crash_once.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(StepError::transient("crashed before recording the step"));
        }
        // A second command of the same step has its own id and is not shadowed by the first.
        let _ = ctx
            .execute_for(1, &self.orders, "o1", OrderCmd::Cancel)
            .await
            .map_err(StepError::from_aggregate)?;
        Ok(Next::done())
    }
}

struct Starter;

impl WorkflowStarter for Starter {
    type Workflow = SendThenCrash;
    const NAME: &'static str = "send_then_crash_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<ProbeState>> {
        Some(Start::from_event::<SendThenCrash>(
            event,
            ProbeState::Probe {
                label: event.aggregate_id.clone(),
            },
        ))
    }
}

#[tokio::test]
async fn a_retried_step_does_not_repeat_its_command() {
    let w = World::new();
    let duplicates = Arc::new(AtomicU32::new(0));
    let workflow = SendThenCrash {
        orders: Arc::clone(&w.orders),
        crash_once: AtomicU32::new(0),
        duplicates: Arc::clone(&duplicates),
    };
    let rt = w
        .builder()
        .workflow(workflow)
        .starter(Starter)
        .build()
        .unwrap();
    w.place("o1").await;

    rt.run_once().await.unwrap();
    assert_eq!(w.only("send_then_crash").meta.status, WorkflowStatus::Ready);
    assert_eq!(w.order_events("o1"), ["Placed", "Cancelled"]);

    w.clock.advance(Duration::from_secs(60));
    rt.run_once().await.unwrap();
    assert_eq!(
        w.only("send_then_crash").meta.status,
        WorkflowStatus::Completed
    );
    // One Cancelled from the first command (sent twice), one from the step's second command.
    assert_eq!(w.order_events("o1"), ["Placed", "Cancelled", "Cancelled"]);
    assert_eq!(
        duplicates.load(Ordering::SeqCst),
        1,
        "the retry saw its first command as a duplicate"
    );
}
