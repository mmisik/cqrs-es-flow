//! Compile-and-run check that the public API expresses the design doc's examples by hand,
//! without macros: a typestate workflow, a typed await, a starter, a handler scheduling a deadline,
//! and a deadline owner.

use std::time::Duration;

use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::prelude::*;
use cqrs_es_flow::testing::WorkflowTest;
use cqrs_es_flow::workflow::{WorkflowState, decode_adjacent, encode_adjacent};
use serde::{Deserialize, Serialize};

// ---- a tiny payment aggregate whose events a workflow awaits -----------------------------------

#[derive(Default, Serialize, Deserialize)]
struct Payment;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum PaymentEvent {
    Captured { amount: u64 },
    Failed { reason: String },
}

#[derive(Debug, thiserror::Error)]
#[error("payment error")]
struct PaymentError;

impl Aggregate for Payment {
    const TYPE: &'static str = "Payment";
    type Command = ();
    type Event = PaymentEvent;
    type Error = PaymentError;
    type Services = ();

    async fn handle(&mut self, _: (), _: &(), _: &EventSink<Self>) -> Result<(), PaymentError> {
        Ok(())
    }
    fn apply(&mut self, _: PaymentEvent) {}
}

// ---- typestate checkout workflow, written by hand -----------------------------------------------

struct CheckoutWorkflow;

#[derive(Debug, Serialize, Deserialize)]
struct Gate {
    order_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
struct AwaitPayment {
    order_id: String,
    payment_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
struct Confirm {
    order_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
struct CompensateUnpaid {
    order_id: String,
}

impl Awaits for AwaitPayment {}

/// The persisted enum `#[workflow]` will generate.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "step", content = "state")]
enum Checkout {
    Gate(Gate),
    AwaitPayment(AwaitPayment),
    Confirm(Confirm),
    CompensateUnpaid(CompensateUnpaid),
}

impl WorkflowState for Checkout {
    fn step(&self) -> &'static str {
        match self {
            Self::Gate(_) => "Gate",
            Self::AwaitPayment(_) => "AwaitPayment",
            Self::Confirm(_) => "Confirm",
            Self::CompensateUnpaid(_) => "CompensateUnpaid",
        }
    }
    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        encode_adjacent(self)
    }
    fn decode(
        step: &str,
        state: serde_json::Value,
    ) -> Result<Self, cqrs_es_flow::error::StateDecodeError> {
        decode_adjacent(step, state)
    }
    fn is_compensating(&self) -> bool {
        matches!(self, Self::CompensateUnpaid(_))
    }
}

/// Per-state target enums `#[workflow]` will generate.
enum GateNext {
    AwaitPayment(AwaitPayment),
}
impl From<AwaitPayment> for GateNext {
    fn from(s: AwaitPayment) -> Self {
        Self::AwaitPayment(s)
    }
}
impl Awaits for GateNext {}
impl From<GateNext> for Checkout {
    fn from(n: GateNext) -> Self {
        match n {
            GateNext::AwaitPayment(s) => Self::AwaitPayment(s),
        }
    }
}

enum AwaitPaymentNext {
    Confirm(Confirm),
    CompensateUnpaid(CompensateUnpaid),
}
impl From<Confirm> for AwaitPaymentNext {
    fn from(s: Confirm) -> Self {
        Self::Confirm(s)
    }
}
impl From<CompensateUnpaid> for AwaitPaymentNext {
    fn from(s: CompensateUnpaid) -> Self {
        Self::CompensateUnpaid(s)
    }
}
impl From<AwaitPaymentNext> for Checkout {
    fn from(n: AwaitPaymentNext) -> Self {
        match n {
            AwaitPaymentNext::Confirm(s) => Self::Confirm(s),
            AwaitPaymentNext::CompensateUnpaid(s) => Self::CompensateUnpaid(s),
        }
    }
}

impl State<CheckoutWorkflow> for Gate {
    type Next = GateNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        ctx: &StepCtx,
        _: Ticked,
    ) -> Result<Next<GateNext>, StepError> {
        let payment_id = format!("pay-{}", self.order_id);
        let on = AwaitSpec::on::<Payment>(&payment_id).events(["Captured", "Failed"]);
        let until = ctx.now() + chrono::Duration::minutes(30);
        Ok(Next::await_event(
            AwaitPayment {
                order_id: self.order_id,
                payment_id,
            },
            on,
            Some(until),
        ))
    }
}

impl State<CheckoutWorkflow> for AwaitPayment {
    type Next = AwaitPaymentNext;
    type Wake = Awaiting<PaymentEvent>;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        _: &StepCtx,
        wake: Awaiting<PaymentEvent>,
    ) -> Result<Next<AwaitPaymentNext>, StepError> {
        Ok(match wake {
            Awaiting::Event(PaymentEvent::Captured { .. }) => Next::go(Confirm {
                order_id: self.order_id,
            }),
            Awaiting::Event(PaymentEvent::Failed { .. }) | Awaiting::Expired => {
                Next::go(CompensateUnpaid {
                    order_id: self.order_id,
                })
            }
        })
        // `Next::go(Gate { .. })` here would not compile: Gate is not in AwaitPaymentNext.
    }
}

impl Workflow for CheckoutWorkflow {
    const NAME: &'static str = "checkout";
    type State = Checkout;

    async fn step(
        &self,
        ctx: &StepCtx,
        state: Checkout,
        wake: Wake,
    ) -> Result<Next<Checkout>, StepError> {
        use cqrs_es_flow::workflow::dispatch;
        match state {
            Checkout::Gate(s) => dispatch(s, self, ctx, wake).await,
            Checkout::AwaitPayment(s) => dispatch(s, self, ctx, wake).await,
            Checkout::Confirm(_) => Ok(Next::done()),
            Checkout::CompensateUnpaid(_) => Ok(Next::fail("unpaid")),
        }
    }
}

// ---- deadline + handler ---------------------------------------------------------------------

#[derive(Serialize, Deserialize, cqrs_es_flow::Deadline)]
#[deadline(kind = "offer_expiry")]
struct OfferExpiry {
    revision: u32,
}

struct OfferDeadlines;

impl EventHandler for OfferDeadlines {
    const NAME: &'static str = "offer_deadlines";

    fn filter(&self) -> Filter {
        Filter::all()
            .and_aggregate_type("Quotation")
            .events(["OfferRevisionIssued"])
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let key = DeadlineKey::<OfferExpiry>::new("Quotation", &event.aggregate_id);
        let due = tx.now() + chrono::Duration::days(14);
        tx.deadlines()
            .schedule(key, due, &OfferExpiry { revision: 1 })
            .await?;
        Ok(())
    }
}

struct QuotationOwner;

impl DeadlineOwner for QuotationOwner {
    type Deadline = OfferExpiry;

    async fn elapsed(
        &self,
        d: Elapsed<OfferExpiry>,
    ) -> Result<Outcome, cqrs_es_flow::DeliveryError> {
        let _metadata = d.command_metadata();
        Ok(if d.payload.revision > 0 {
            Outcome::Applied
        } else {
            Outcome::Stale
        })
    }
}

struct CheckoutStarter;

impl WorkflowStarter for CheckoutStarter {
    type Workflow = CheckoutWorkflow;
    const NAME: &'static str = "checkout_starter";

    fn filter(&self) -> Filter {
        Filter::all().and_aggregate_type("Order").events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<Checkout>> {
        Some(Start::from_event::<CheckoutWorkflow>(
            event,
            Checkout::Gate(Gate {
                order_id: event.aggregate_id.clone(),
            }),
        ))
    }
}

// ---- tests ----------------------------------------------------------------------------------

#[tokio::test]
async fn gate_awaits_payment_with_expiry() {
    let t = WorkflowTest::new(CheckoutWorkflow);
    let on = AwaitSpec::on::<Payment>("pay-o1").events(["Captured", "Failed"]);
    t.given(Checkout::Gate(Gate {
        order_id: "o1".into(),
    }))
    .wake(Wake::Started)
    .await
    .expect_step("AwaitPayment")
    .expect_await(&on);
}

#[tokio::test]
async fn captured_payment_confirms_and_expiry_compensates() {
    let t = WorkflowTest::new(CheckoutWorkflow);
    let waiting = || {
        Checkout::AwaitPayment(AwaitPayment {
            order_id: "o1".into(),
            payment_id: "pay-o1".into(),
        })
    };
    t.given(waiting())
        .event::<Payment>("pay-o1", PaymentEvent::Captured { amount: 10 })
        .await
        .expect_step("Confirm");
    t.given(waiting())
        .wake(Wake::WaitExpired)
        .await
        .expect_step("CompensateUnpaid");
    // A timer wake is not declared by AwaitPayment: fatal, not silently handled.
    t.given(waiting()).wake(Wake::Timer).await.expect_error();
}

#[test]
fn worker_builder_registers_everything() {
    let rt = Worker::builder(cqrs_es_flow::MemFlowStore::new())
        .workflow(CheckoutWorkflow)
        .starter(CheckoutStarter)
        .event_handler(OfferDeadlines)
        .deadline_owner(QuotationOwner)
        .build();
    assert!(rt.is_ok(), "{rt:?}");
    let dup = Worker::builder(cqrs_es_flow::MemFlowStore::new())
        .event_handler(OfferDeadlines)
        .event_handler(OfferDeadlines)
        .build();
    assert!(dup.is_err());
}

#[test]
fn next_record_for_sleep_uses_clock() {
    struct Napper;
    impl Sleeps for Napper {}
    impl From<Napper> for Checkout {
        fn from(_: Napper) -> Self {
            Checkout::Confirm(Confirm {
                order_id: "o".into(),
            })
        }
    }
    let now = chrono::Utc::now();
    let rec = cqrs_es_flow::worker::next_to_record(
        Next::<Checkout>::sleep(Napper, Duration::from_secs(60)),
        now,
    )
    .unwrap();
    match rec {
        cqrs_es_flow::store::StepRecord::Advanced {
            step,
            next: cqrs_es_flow::store::NextRun::At { at, .. },
            ..
        } => {
            assert_eq!(step, "Confirm");
            assert_eq!(at, now + chrono::Duration::seconds(60));
        }
        other => panic!("{other:?}"),
    }
}

// ---- consistency: the waiter is shareable across tasks -----------------------------------------

#[test]
fn consistency_types_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync + 'static>() {}
    assert_send_sync::<cqrs_es_flow::consistency::Consistency>();
    assert_send_sync::<cqrs_es_flow::consistency::ConsistencyToken>();
    assert_send_sync::<cqrs_es_flow::consistency::Sources>();
    assert_send_sync::<cqrs_es_flow::consistency::WaitError>();
}

// ---- queries: handles and handlers are shareable across tasks ----------------------------------

struct ShapeQuery;

impl cqrs_es_flow::query::ReadQuery for ShapeQuery {
    type Output = String;
    type Error = std::io::Error;
}

#[test]
fn query_types_are_send_and_sync() {
    use cqrs_es_flow::query::{After, QueryError, QueryHandle, ViewHandler};
    fn assert_send_sync<T: Send + Sync + 'static>() {}
    assert_send_sync::<QueryHandle<ShapeQuery>>();
    assert_send_sync::<After>();
    assert_send_sync::<QueryError<std::io::Error>>();
    // Any repository: the handler is only as thread-safe as it is, which `ViewRepository` requires.
    struct Repo;
    assert_send_sync::<ViewHandler<Payment, PaymentView, Repo>>();
}

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct PaymentView;

impl cqrs_es::View<Payment> for PaymentView {
    fn update(&mut self, _: &cqrs_es::EventEnvelope<Payment>) {}
}
