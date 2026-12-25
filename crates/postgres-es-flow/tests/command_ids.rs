//! Command ids must differ between logical commands, or the capture trigger's ledger drops the
//! second one as a duplicate and the caller sees success. Real postgres-es aggregate, capture
//! trigger with the ledger, and the real worker over `PgFlowStore`.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::prelude::*;
use cqrs_es_flow::store::WorkflowStatus;
use cqrs_es_flow::workflow::{WorkflowState, decode_adjacent, encode_adjacent};
use cqrs_es_flow::{
    DeliveryError, Executed, ManualClock, StepError, WorkerConfig, execute_command,
};
use postgres_es::{PostgresCqrs, postgres_cqrs};
use postgres_es_flow::{PgFlowStore, PgFlowStoreOptions};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Default, Serialize, Deserialize)]
struct Order;

#[derive(Debug)]
enum OrderCmd {
    Place,
    Cancel,
    Expire,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum OrderEvent {
    Placed,
    Cancelled,
    Expired,
}

#[derive(Debug, thiserror::Error)]
#[error("order error")]
struct OrderError;

impl Aggregate for Order {
    const TYPE: &'static str = "Order";
    type Command = OrderCmd;
    type Event = OrderEvent;
    type Error = OrderError;
    type Services = ();

    async fn handle(
        &mut self,
        command: OrderCmd,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), OrderError> {
        let event = match command {
            OrderCmd::Place => OrderEvent::Placed,
            OrderCmd::Cancel => OrderEvent::Cancelled,
            OrderCmd::Expire => OrderEvent::Expired,
        };
        sink.write(event, self).await;
        Ok(())
    }

    fn apply(&mut self, _event: OrderEvent) {}
}

type Orders = Arc<PostgresCqrs<Order>>;

fn orders(pool: &PgPool) -> Orders {
    Arc::new(postgres_cqrs::<Order>(pool.clone(), vec![], ()))
}

async fn order_events(pool: &PgPool, id: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT event_type FROM events WHERE aggregate_id = $1 ORDER BY sequence")
        .bind(id)
        .fetch_all(pool)
        .await
        .unwrap()
}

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
/// that sends a different command to the same aggregate: the compensation commits (the ledger
/// would otherwise have refused it as a replay of the first command).
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn an_operator_advanced_step_commits_its_command_through_the_ledger(pool: PgPool) {
    setup(&pool).await;
    let orders = orders(&pool);
    let log = Arc::new(Mutex::new(vec![]));
    let rt = Worker::builder(store(&pool))
        .workflow(Wf {
            orders: orders.clone(),
            log: log.clone(),
        })
        .starter(St)
        .build()
        .unwrap();
    orders.execute("o1", OrderCmd::Place).await.unwrap();

    eventually("the first step fails", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        rt.store()
            .instance(instance_id(&pool).await)
            .await
            .unwrap()
            .is_some_and(|i| i.meta.status == WorkflowStatus::Failed)
    })
    .await;
    let id = instance_id(&pool).await;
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
    eventually("the second step runs", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        rt.store()
            .instance(id)
            .await
            .unwrap()
            .is_some_and(|i| i.meta.status == WorkflowStatus::Completed)
    })
    .await;

    assert_eq!(
        *log.lock().unwrap(),
        [
            format!("First {:?}", Executed::Applied),
            format!("Second {:?}", Executed::Applied)
        ]
    );
    assert_eq!(
        order_events(&pool, "o1").await,
        ["Placed", "Cancelled", "Expired"]
    );
    let ledger: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_commands")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(ledger, 2, "two logical commands, two ledger rows");
}

async fn instance_id(pool: &PgPool) -> Uuid {
    sqlx::query_scalar("SELECT id FROM flow_sagas")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Schedules the deadline once, on `Placed`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Remind;
impl Deadline for Remind {
    const KIND: &'static str = "remind";
}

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
                DeadlineKey::<Remind>::for_aggregate::<Order>(&event.aggregate_id),
                now + chrono::Duration::hours(1),
                &Remind,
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
    type Deadline = Remind;
    async fn elapsed(&self, d: Elapsed<Remind>) -> Result<Outcome, DeliveryError> {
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

/// An owner that sends a command and answers `Reschedule` (a recurring reminder) gets a new
/// command id per delivery, so every command commits through the ledger.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn every_delivery_of_a_rescheduled_deadline_commits_its_command(pool: PgPool) {
    setup(&pool).await;
    let orders = orders(&pool);
    let seen = Arc::default();
    let clock = ManualClock::default();
    let rt = Worker::builder(PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_use_worker_clock(true),
    ))
    .clock(clock.clone())
    .config(WorkerConfig::default())
    .event_handler(ScheduleOnPlaced)
    .deadline_owner(Reminder {
        orders: orders.clone(),
        seen: Arc::clone(&seen),
    })
    .build()
    .unwrap();
    orders.execute("o1", OrderCmd::Place).await.unwrap();
    let id = DeadlineKey::<Remind>::for_aggregate::<Order>("o1").id();

    eventually(
        "the deadline is scheduled",
        Duration::from_secs(30),
        || async {
            rt.run_once().await.unwrap();
            rt.store().deadline(id).await.unwrap().is_some()
        },
    )
    .await;
    for round in 0..3 {
        clock.advance(Duration::from_secs(3600));
        eventually("the delivery", Duration::from_secs(30), || async {
            rt.run_once().await.unwrap();
            seen.lock().unwrap().len() == round + 1
        })
        .await;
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
        order_events(&pool, "o1").await,
        ["Placed", "Cancelled", "Cancelled", "Cancelled"]
    );
    let d = rt.store().deadline(id).await.unwrap().unwrap();
    assert_eq!((d.generation, d.round), (1, 2));
}

#[cfg(feature = "snapshot")]
#[path = "command_ids/shards.rs"]
mod shards;
