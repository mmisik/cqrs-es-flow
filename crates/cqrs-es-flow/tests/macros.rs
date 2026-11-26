//! The macros used for real: `#[workflow]`, `#[event_handler]` and `#[derive(Deadline)]`.
#![allow(missing_docs)]

use std::time::Duration;

use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, EventEnvelope};
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::prelude::*;
use cqrs_es_flow::testing::WorkflowTest;
use cqrs_es_flow::workflow::WorkflowState;
use cqrs_es_flow::{RetryPolicy, Typed};
use serde::{Deserialize, Serialize};

// ---- aggregates the workflows and handlers refer to ------------------------------------------------

#[derive(Default, Serialize, Deserialize)]
struct Payment;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum PaymentEvent {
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

// ---- #[workflow] ---------------------------------------------------------------------------------------

pub struct CheckoutWorkflow;

#[derive(Debug, Serialize, Deserialize)]
pub struct Gate {
    order_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct AwaitPayment {
    order_id: String,
    payment_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Retrying {
    order_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Confirm {
    order_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct CompensateUnpaid {
    order_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Renamed {
    order_id: String,
}

/// A checkout.
#[cqrs_es_flow::workflow(name = "checkout", workflow = CheckoutWorkflow)]
#[derive(Debug)]
pub enum Checkout {
    #[start]
    Gate(Gate) = AwaitPayment | CompensateUnpaid | Renamed,
    #[awaits(Payment: Captured | Failed)]
    AwaitPayment(AwaitPayment) = Confirm | CompensateUnpaid | Retrying,
    #[sleeps]
    Retrying(Retrying) = AwaitPayment,
    Confirm(Confirm),
    #[compensating]
    CompensateUnpaid(CompensateUnpaid) = Failed,
    /// Inline, terminal and compensating.
    #[compensating]
    Failed {
        reason: String,
        #[sensitive]
        card: String,
    },
    #[workflow(tag = "OldName")]
    Renamed(Renamed) = Confirm,
}

impl State<CheckoutWorkflow> for Gate {
    type Next = checkout::GateNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        ctx: &StepCtx,
        _: Ticked,
    ) -> Result<Next<checkout::GateNext>, StepError> {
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
    type Next = checkout::AwaitPaymentNext;
    type Wake = Awaiting<PaymentEvent>;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        _: &StepCtx,
        wake: Awaiting<PaymentEvent>,
    ) -> Result<Next<checkout::AwaitPaymentNext>, StepError> {
        Ok(match wake {
            Awaiting::Event(PaymentEvent::Captured { .. }) => Next::go(Confirm {
                order_id: self.order_id,
            }),
            Awaiting::Event(PaymentEvent::Failed { .. }) => Next::sleep(
                Retrying {
                    order_id: self.order_id,
                },
                Duration::from_secs(60),
            ),
            Awaiting::Expired => Next::go(CompensateUnpaid {
                order_id: self.order_id,
            }),
        })
    }
}

impl State<CheckoutWorkflow> for Retrying {
    type Next = checkout::RetryingNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<checkout::RetryingNext>, StepError> {
        let on = AwaitSpec::on::<Payment>("pay").events(["Captured"]);
        Ok(Next::await_event(
            AwaitPayment {
                order_id: self.order_id,
                payment_id: "pay".into(),
            },
            on,
            None,
        ))
    }
}

impl State<CheckoutWorkflow> for Confirm {
    type Next = checkout::ConfirmNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<checkout::ConfirmNext>, StepError> {
        Ok(Next::done())
    }
}

impl State<CheckoutWorkflow> for CompensateUnpaid {
    type Next = checkout::CompensateUnpaidNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<checkout::CompensateUnpaidNext>, StepError> {
        Ok(Next::go(Failed {
            reason: "unpaid".into(),
            card: "4111".into(),
        }))
    }
}

impl State<CheckoutWorkflow> for Failed {
    type Next = checkout::FailedNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<checkout::FailedNext>, StepError> {
        Ok(Next::fail(self.reason))
    }
}

impl State<CheckoutWorkflow> for Renamed {
    type Next = checkout::RenamedNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &CheckoutWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<checkout::RenamedNext>, StepError> {
        Ok(Next::go(Confirm {
            order_id: self.order_id,
        }))
    }
}

fn waiting() -> Checkout {
    Checkout::AwaitPayment(AwaitPayment {
        order_id: "o1".into(),
        payment_id: "pay-o1".into(),
    })
}

#[tokio::test]
async fn gate_awaits_payment_with_expiry() {
    let on = AwaitSpec::on::<Payment>("pay-o1").events(["Captured", "Failed"]);
    WorkflowTest::new(CheckoutWorkflow)
        .given(Checkout::Gate(Gate {
            order_id: "o1".into(),
        }))
        .wake(Wake::Started)
        .await
        .expect_step("AwaitPayment")
        .expect_await(&on);
}

#[tokio::test]
async fn captured_confirms_expired_compensates_timer_is_fatal() {
    let t = WorkflowTest::new(CheckoutWorkflow);
    t.given(waiting())
        .event::<Payment>("pay-o1", PaymentEvent::Captured { amount: 10 })
        .await
        .expect_step("Confirm");
    t.given(waiting())
        .wake(Wake::WaitExpired)
        .await
        .expect_step("CompensateUnpaid");
    t.given(waiting()).wake(Wake::Timer).await.expect_error();
    t.given(waiting())
        .event::<Payment>("pay-o1", PaymentEvent::Failed { reason: "x".into() })
        .await
        .expect_step("Retrying")
        .expect_sleep(Duration::from_secs(60));
}

#[tokio::test]
async fn terminal_and_inline_states_run() {
    let t = WorkflowTest::new(CheckoutWorkflow);
    t.given(Checkout::Confirm(Confirm {
        order_id: "o".into(),
    }))
    .wake(Wake::Continued)
    .await
    .expect_done();
    t.given(Checkout::CompensateUnpaid(CompensateUnpaid {
        order_id: "o".into(),
    }))
    .wake(Wake::Continued)
    .await
    .expect_step("Failed");
    t.given(Checkout::Failed(Failed {
        reason: "r".into(),
        card: "c".into(),
    }))
    .wake(Wake::Continued)
    .await
    .expect_fail();
}

#[test]
fn graph_contents() {
    let g = &Checkout::GRAPH;
    assert_eq!(g.workflow, "checkout");
    assert!(
        std::ptr::eq(
            <CheckoutWorkflow as Workflow>::graph().unwrap(),
            &Checkout::GRAPH
        ) || *<CheckoutWorkflow as Workflow>::graph().unwrap() == *g
    );
    let names: Vec<_> = g.steps.iter().map(|s| s.name).collect();
    assert_eq!(
        names,
        [
            "Gate",
            "AwaitPayment",
            "Retrying",
            "Confirm",
            "CompensateUnpaid",
            "Failed",
            "OldName"
        ]
    );
    let gate = g.step("Gate").unwrap();
    assert!(gate.start && !gate.compensating && !gate.sleeps);
    assert_eq!(gate.next, ["AwaitPayment", "CompensateUnpaid", "OldName"]);
    let aw = g.step("AwaitPayment").unwrap();
    assert_eq!(aw.awaits, ["Payment: Captured | Failed"]);
    assert_eq!(aw.next, ["Confirm", "CompensateUnpaid", "Retrying"]);
    assert!(g.step("Retrying").unwrap().sleeps);
    assert!(g.step("Confirm").unwrap().next.is_empty());
    assert!(g.step("CompensateUnpaid").unwrap().compensating);
    assert!(g.allows("OldName", "Confirm"));
    assert_eq!(g.starts().count(), 1);
}

#[test]
fn mermaid() {
    let m = Checkout::GRAPH.to_mermaid();
    assert!(m.starts_with("stateDiagram-v2\n"));
    assert!(m.contains("    [*] --> Gate\n"));
    assert!(m.contains("    Gate --> AwaitPayment\n"));
    assert!(m.contains("    Retrying --> AwaitPayment\n"));
    assert!(m.contains("    class Failed compensating\n"));
    assert!(m.contains("    Confirm --> [*]\n"));
    assert!(m.contains("    OldName --> Confirm\n"));
}

#[test]
fn encode_decode_roundtrip_with_tags() {
    let s = waiting();
    assert_eq!(s.step(), "AwaitPayment");
    let v = s.encode().unwrap();
    assert_eq!(
        v,
        serde_json::json!({ "order_id": "o1", "payment_id": "pay-o1" })
    );
    let back = Checkout::decode("AwaitPayment", v).unwrap();
    assert_eq!(format!("{back:?}"), format!("{s:?}"));

    let renamed = Checkout::Renamed(Renamed {
        order_id: "o2".into(),
    });
    assert_eq!(renamed.step(), "OldName");
    let back = Checkout::decode("OldName", renamed.encode().unwrap()).unwrap();
    assert!(matches!(back, Checkout::Renamed(r) if r.order_id == "o2"));
    assert!(Checkout::decode("Renamed", serde_json::Value::Null).is_err());
    assert!(Checkout::decode("Nope", serde_json::Value::Null).is_err());
    assert!(Checkout::decode("Gate", serde_json::json!({ "wrong": 1 })).is_err());

    assert!(!waiting().is_compensating());
    assert!(
        Checkout::CompensateUnpaid(CompensateUnpaid {
            order_id: "o".into()
        })
        .is_compensating()
    );
    assert!(
        Checkout::Failed(Failed {
            reason: "r".into(),
            card: "c".into()
        })
        .is_compensating()
    );
}

#[test]
fn inline_state_is_generated_and_reexported() {
    let f: Failed = Failed {
        reason: "no money".into(),
        card: "4111-1111".into(),
    };
    let same: checkout::Failed = f.clone();
    assert_eq!(same.reason, "no money");
    let v = Checkout::Failed(f).encode().unwrap();
    assert_eq!(
        v,
        serde_json::json!({ "reason": "no money", "card": "4111-1111" })
    );
    assert_eq!(Failed::SENSITIVE_FIELDS, ["card"]);
}

#[test]
fn sensitive_fields_are_redacted_in_debug() {
    let f = Failed {
        reason: "no money".into(),
        card: "4111-1111".into(),
    };
    let shown = format!("{f:?}");
    assert!(shown.contains("no money"), "{shown}");
    assert!(shown.contains("<redacted>"), "{shown}");
    assert!(!shown.contains("4111"), "{shown}");
    let shown = format!("{:#?}", Checkout::Failed(f));
    assert!(!shown.contains("4111"), "{shown}");
}

#[test]
fn next_enums_convert_into_the_state() {
    let s: Checkout = checkout::GateNext::from(AwaitPayment {
        order_id: "o".into(),
        payment_id: "p".into(),
    })
    .into();
    assert_eq!(s.step(), "AwaitPayment");
}

// ---- a workflow with a custom retry policy and only inline states ----------------------------------------

fn quick_retry(_: &Tiny) -> RetryPolicy {
    RetryPolicy::default()
}

struct Tiny;

#[cqrs_es_flow::workflow(name = "tiny", workflow = Tiny, retry = quick_retry, module = tiny_states)]
enum TinyState {
    #[start]
    Begin {
        n: u32,
    } = End,
    End,
}

impl State<Tiny> for Begin {
    type Next = tiny_states::BeginNext;
    type Wake = Ticked;
    async fn step(
        self,
        _: &Tiny,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<tiny_states::BeginNext>, StepError> {
        Ok(Next::go(End))
    }
}

impl State<Tiny> for End {
    type Next = tiny_states::EndNext;
    type Wake = Ticked;
    async fn step(
        self,
        _: &Tiny,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<tiny_states::EndNext>, StepError> {
        Ok(Next::done())
    }
}

#[tokio::test]
async fn inline_only_workflow_with_retry_and_unit_state() {
    let v = TinyState::End(End).encode().unwrap();
    assert_eq!(v, serde_json::Value::Null);
    assert!(matches!(TinyState::decode("End", v), Ok(TinyState::End(_))));
    WorkflowTest::new(Tiny)
        .given(TinyState::Begin(Begin { n: 1 }))
        .wake(Wake::Started)
        .await
        .expect_step("End");
    let _ = Tiny.retry();
}

// ---- #[event_handler] ---------------------------------------------------------------------------------------

struct PaymentWatcher;

#[cqrs_es_flow::event_handler(name = "payment_watcher", on = Payment, events(Captured))]
impl PaymentWatcher {
    async fn handle(
        &self,
        _tx: &mut FlowTx<'_>,
        _event: &EventEnvelope<Payment>,
        _log: &LogEvent,
    ) -> Result<(), EventHandlerError> {
        Ok(())
    }
}

struct AllPayments;

#[cqrs_es_flow::event_handler(name = "all_payments", on = Payment)]
impl AllPayments {
    async fn handle(
        &self,
        _tx: &mut FlowTx<'_>,
        _event: &EventEnvelope<Payment>,
        _log: &LogEvent,
    ) -> Result<(), EventHandlerError> {
        Ok(())
    }
}

#[test]
fn event_handler_macro_filter() {
    assert_eq!(
        <PaymentWatcher as TypedEventHandler<Payment>>::NAME,
        "payment_watcher"
    );
    assert_eq!(
        TypedEventHandler::<Payment>::event_types(&PaymentWatcher),
        Some(vec!["Captured".to_owned()])
    );
    assert_eq!(
        <AllPayments as TypedEventHandler<Payment>>::NAME,
        "all_payments"
    );
    assert_eq!(
        TypedEventHandler::<Payment>::event_types(&AllPayments),
        None
    );

    let typed = Typed::<Payment, _>::new(PaymentWatcher, Default::default());
    assert_eq!(
        typed.filter(),
        Filter::aggregate::<Payment>().events(["Captured"])
    );
}

#[test]
fn event_handlers_register() {
    let rt = Worker::builder(cqrs_es_flow::MemFlowStore::new())
        .workflow(CheckoutWorkflow)
        .typed_event_handler::<Payment, _>(PaymentWatcher)
        .build();
    assert!(rt.is_ok(), "{rt:?}");
}

// ---- #[derive(Deadline)] -------------------------------------------------------------------------------

#[derive(Serialize, Deserialize, Deadline)]
#[deadline(kind = "offer_expiry")]
struct OfferExpiry {
    revision: u32,
}

#[derive(Serialize, Deserialize, Deadline)]
#[deadline(kind = "reminder")]
enum Reminder {
    First,
    Second,
}

#[test]
fn deadline_derive() {
    assert_eq!(OfferExpiry::KIND, "offer_expiry");
    assert_eq!(Reminder::KIND, "reminder");
    let _ = (
        Reminder::First,
        Reminder::Second,
        OfferExpiry { revision: 1 }.revision,
    );
}

// ---- #[derive(Command)] --------------------------------------------------------------------------------

mod command_derive {
    #![allow(unreachable_pub, dead_code)]

    use std::fmt::Display;
    use std::marker::PhantomData;

    use cqrs_es::Aggregate;
    use cqrs_es::event_sink::EventSink;
    use cqrs_es_flow::{Command, DomainEvent};
    use serde::{Deserialize, Serialize};
    use uuid::Uuid;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
    pub enum Ev {
        Done,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("e")]
    pub struct Err;

    /// An aggregate that does nothing, for a command type.
    macro_rules! aggregate {
        ($agg:ident, $cmd:ty) => {
            #[derive(Default, Serialize, Deserialize)]
            pub struct $agg;
            impl Aggregate for $agg {
                const TYPE: &'static str = stringify!($agg);
                type Command = $cmd;
                type Event = Ev;
                type Error = Err;
                type Services = ();
                async fn handle(
                    &mut self,
                    _: $cmd,
                    _: &(),
                    _: &EventSink<Self>,
                ) -> Result<(), Err> {
                    Ok(())
                }
                fn apply(&mut self, _: Ev) {}
            }
        };
    }

    #[derive(Command)]
    #[command(aggregate = Order, id = order_id)]
    pub enum OrderCommand {
        Place {
            order_id: String,
            customer: String,
        },
        Reserve {
            total: u64,
            order_id: String,
        },
        // The field marker beats the container's `id` (which this variant also has).
        Cancel {
            order_id: String,
            #[command(id)]
            cancel_id: u32,
        },
        #[command(id = other)]
        Rename {
            other: Uuid,
            order_id: String,
        },
        #[command(id = 1)]
        Audit(String, i64, bool),
        Move(u8, #[command(id)] char, u8),
    }
    aggregate!(Order, OrderCommand);

    #[derive(Command)]
    #[command(aggregate = Invoice)]
    pub struct InvoiceCommand {
        #[command(id)]
        pub number: u64,
        pub cents: u64,
    }
    aggregate!(Invoice, InvoiceCommand);

    #[derive(Command)]
    #[command(aggregate = Ticket, id = key)]
    pub struct TicketCommand {
        pub key: String,
    }
    aggregate!(Ticket, TicketCommand);

    #[derive(Command)]
    #[command(aggregate = Parcel)]
    pub struct ParcelCommand(#[command(id)] pub String, pub u8);
    aggregate!(Parcel, ParcelCommand);

    #[derive(Command)]
    #[command(aggregate = Never)]
    pub enum NeverCommand {}
    aggregate!(Never, NeverCommand);

    /// Generics are carried over.
    #[derive(Serialize, Deserialize)]
    #[serde(bound = "")]
    pub struct Boxed<T>(PhantomData<fn() -> T>);

    impl<T> Default for Boxed<T> {
        fn default() -> Self {
            Self(PhantomData)
        }
    }

    impl<T: Display + Send + Sync + 'static> Aggregate for Boxed<T> {
        const TYPE: &'static str = "Boxed";
        type Command = Wrapped<T>;
        type Event = Ev;
        type Error = Err;
        type Services = ();
        async fn handle(&mut self, _: Wrapped<T>, _: &(), _: &EventSink<Self>) -> Result<(), Err> {
            Ok(())
        }
        fn apply(&mut self, _: Ev) {}
    }

    #[derive(Command)]
    #[command(aggregate = Boxed<T>, id = id)]
    pub struct Wrapped<T: Display + Send + Sync + 'static> {
        pub id: T,
    }

    #[test]
    fn aggregate_id_is_the_marked_named_or_indexed_field() {
        let id = Uuid::from_u128(5);
        let cases = [
            (
                OrderCommand::Place {
                    order_id: "o-1".into(),
                    customer: "ada".into(),
                },
                "o-1".to_owned(),
            ),
            (
                OrderCommand::Reserve {
                    total: 3,
                    order_id: "o-2".into(),
                },
                "o-2".into(),
            ),
            (
                OrderCommand::Cancel {
                    order_id: "not this".into(),
                    cancel_id: 77,
                },
                "77".into(),
            ),
            (
                OrderCommand::Rename {
                    other: id,
                    order_id: "not this".into(),
                },
                id.to_string(),
            ),
            (OrderCommand::Audit("x".into(), -4, true), "-4".into()),
            (OrderCommand::Move(1, 'z', 2), "z".into()),
        ];
        for (command, expected) in cases {
            assert_eq!(command.aggregate_id(), expected);
        }
    }

    #[test]
    fn structs_generics_and_the_aggregate_type() {
        assert_eq!(
            InvoiceCommand {
                number: 1042,
                cents: 1
            }
            .aggregate_id(),
            "1042"
        );
        assert_eq!(TicketCommand { key: "T-9".into() }.aggregate_id(), "T-9");
        assert_eq!(ParcelCommand("p-3".into(), 0).aggregate_id(), "p-3");
        assert_eq!(Wrapped { id: 12.5 }.aggregate_id(), "12.5");
        assert_eq!(
            Wrapped {
                id: String::from("w")
            }
            .aggregate_id(),
            "w"
        );

        fn aggregate_of<C: Command>() -> &'static str {
            <C::Aggregate as Aggregate>::TYPE
        }
        assert_eq!(aggregate_of::<OrderCommand>(), "Order");
        assert_eq!(aggregate_of::<InvoiceCommand>(), "Invoice");
        assert_eq!(aggregate_of::<Wrapped<u8>>(), "Boxed");
    }
}

// ---- trybuild --------------------------------------------------------------------------------------------

#[test]
fn ui() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}

#[tokio::test]
async fn operator_cannot_advance_into_an_awaiting_step() {
    let store = cqrs_es_flow::MemFlowStore::new();
    let rt = Worker::builder(store.clone())
        .workflow(CheckoutWorkflow)
        .build()
        .unwrap();
    let id = uuid::Uuid::new_v4();
    {
        let mut sub = rt
            .store()
            .begin_subscription("test.spawn", chrono::Utc::now())
            .await
            .unwrap()
            .unwrap();
        let mut tx = FlowTx::new(&mut *sub);
        let gate = Checkout::Gate(Gate {
            order_id: "o1".into(),
        });
        assert!(
            tx.spawn::<CheckoutWorkflow>(Start::new(id, gate))
                .await
                .unwrap()
        );
        sub.commit().await.unwrap();
    }
    let state = serde_json::json!({ "order_id": "o1", "payment_id": "p1" });
    let err = rt
        .control()
        .advance(id, uuid::Uuid::new_v4(), None, "AwaitPayment", state)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("awaits events"), "{err}");
    let ok = rt
        .control()
        .advance(
            id,
            uuid::Uuid::new_v4(),
            None,
            "Confirm",
            serde_json::json!({ "order_id": "o1" }),
        )
        .await;
    assert!(ok.is_ok(), "{ok:?}");
}
