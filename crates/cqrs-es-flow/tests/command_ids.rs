//! Command ids must differ between logical commands, or the receiving event store drops the
//! second one as a duplicate and the caller sees success (see `docs/notes/runtime.md`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]
mod common;
use common::*;
use cqrs_es_flow::Executed;
use cqrs_es_flow::deadline::{DeadlineOwner, Elapsed, Outcome};
use cqrs_es_flow::idempotency::execute_command;
use cqrs_es_flow::store::{FlowStore, WorkflowStatus};
use cqrs_es_flow::workflow::{WorkflowState, decode_adjacent, encode_adjacent};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", content = "state")]
enum Two {
    First { o: String },
    Second { o: String },
}
impl Awaits for Two {}
impl Sleeps for Two {}
impl WorkflowState for Two {
    fn step(&self) -> &'static str {
        match self {
            Self::First { .. } => "First",
            Self::Second { .. } => "Second",
        }
    }
    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        encode_adjacent(self)
    }
    fn decode(
        step: &str,
        s: serde_json::Value,
    ) -> Result<Self, cqrs_es_flow::error::StateDecodeError> {
        decode_adjacent(step, s)
    }
}

/// `First` sends `Cancel` and fails; `Second` (reached by an operator) sends `Expire` to the same
/// order. Records what `execute` reported for each.
struct Wf {
    orders: Orders,
    log: Arc<Mutex<Vec<String>>>,
}
impl Workflow for Wf {
    const NAME: &'static str = "two";
    type State = Two;
    async fn step(&self, ctx: &StepCtx, st: Two, _w: Wake) -> Result<Next<Two>, StepError> {
        let (o, command, name) = match st {
            Two::First { o } => (o, OrderCmd::Cancel, "First"),
            Two::Second { o } => (o, OrderCmd::Expire, "Second"),
        };
        let r = ctx
            .execute(&self.orders, &o, command)
            .await
            .map_err(StepError::from_aggregate)?;
        self.log.lock().unwrap().push(format!("{name} {r:?}"));
        if name == "First" {
            Ok(Next::fail("operator needed after first command"))
        } else {
            Ok(Next::done())
        }
    }
}
struct St;
impl WorkflowStarter for St {
    type Workflow = Wf;
    const NAME: &'static str = "two_starter";
    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }
    fn start(&self, e: &LogEvent) -> Option<Start<Two>> {
        Some(Start::from_event::<Wf>(
            e,
            Two::First {
                o: e.aggregate_id.clone(),
            },
        ))
    }
}

/// A step that committed a command and then failed, advanced by an operator to a compensation
/// that sends a different command to the same aggregate: the compensation must run.
#[tokio::test]
async fn an_operator_advanced_step_sends_its_command_instead_of_a_swallowed_duplicate() {
    let w = World::new();
    let log = Arc::new(Mutex::new(vec![]));
    let rt = w
        .builder()
        .workflow(Wf {
            orders: w.orders.clone(),
            log: log.clone(),
        })
        .starter(St)
        .build()
        .unwrap();
    w.place("o1").await;
    rt.run_once().await.unwrap();
    assert_eq!(w.only("two").meta.status, WorkflowStatus::Failed);
    let id = w.only("two").meta.id;
    rt.control()
        .advance(
            id,
            Uuid::new_v4(),
            None,
            "Second",
            serde_json::json!({"o": "o1"}),
        )
        .await
        .unwrap();
    rt.run_once().await.unwrap();
    assert_eq!(
        *log.lock().unwrap(),
        [
            format!("First {:?}", Executed::Applied),
            format!("Second {:?}", Executed::Applied)
        ]
    );
    assert_eq!(w.order_events("o1"), ["Placed", "Cancelled", "Expired"]);
    assert_eq!(w.only("two").meta.status, WorkflowStatus::Completed);
}

/// Schedules the offer deadline once, on `Placed` (the shared handler also reschedules it on
/// `Cancelled`, which would change the generation this test needs to keep).
struct ScheduleOnPlaced;
impl EventHandler for ScheduleOnPlaced {
    const NAME: &'static str = "schedule_on_placed";
    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }
    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let now = tx.now();
        tx.deadlines()
            .schedule(
                offer_key(&event.aggregate_id),
                now + chrono::Duration::hours(1),
                &OfferExpiry { note: "x".into() },
            )
            .await?;
        Ok(())
    }
}

/// A recurring reminder: every delivery sends a command to the order, the first two ask to be
/// delivered again.
struct Reminder {
    orders: Orders,
    seen: Arc<Mutex<Vec<(u64, u32, Executed)>>>,
}
impl DeadlineOwner for Reminder {
    type Deadline = OfferExpiry;
    async fn elapsed(&self, d: Elapsed<OfferExpiry>) -> Result<Outcome, DeliveryError> {
        let result = execute_command(
            &self.orders,
            &d.key.owner_id,
            OrderCmd::Cancel,
            d.command_metadata(),
        )
        .await
        .map_err(|e| DeliveryError::Transient(e.to_string()))?;
        let mut seen = self.seen.lock().unwrap();
        seen.push((d.generation, d.round, result));
        Ok(if seen.len() < 3 {
            Outcome::Reschedule(d.now + chrono::Duration::minutes(10))
        } else {
            Outcome::Applied
        })
    }
}

/// An owner that sends a command and answers `Reschedule` gets a new command id on every
/// delivery, so each of its commands commits.
#[tokio::test]
async fn every_delivery_of_a_rescheduled_deadline_sends_its_command() {
    let w = World::new();
    let seen = Arc::default();
    let rt = w
        .builder()
        .event_handler(ScheduleOnPlaced)
        .deadline_owner(Reminder {
            orders: w.orders.clone(),
            seen: Arc::clone(&seen),
        })
        .build()
        .unwrap();
    w.place("o1").await;
    rt.run_once().await.unwrap();
    for _ in 0..3 {
        w.clock.advance(Duration::from_secs(3600));
        assert_eq!(rt.run_once().await.unwrap().deliveries, 1);
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [
            (1, 0, Executed::Applied),
            (1, 1, Executed::Applied),
            (1, 2, Executed::Applied)
        ]
    );
    assert_eq!(
        w.order_events("o1"),
        ["Placed", "Cancelled", "Cancelled", "Cancelled"]
    );
    let d = w
        .store
        .deadline(offer_key("o1").id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((d.generation, d.round), (1, 2));
}
