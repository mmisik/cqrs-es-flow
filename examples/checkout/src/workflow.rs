//! The checkout workflow: reserve stock, wait for the payment (but not forever), then confirm
//! the order, or compensate by cancelling it.
//!
//! ```text
//!  Placed ──starter──► Reserve ──► AwaitPayment ──paid──► Confirm
//!                                   │      ▲
//!                                   │      └── not yet: poll again
//!                                   └─ declined / window closed ─► ReleaseReservation
//! ```
//!
//! A workflow is a durable state machine. Each state is a type implementing [`State`]; the
//! `#[workflow]` attribute reads the enum below, checks the transition graph at compile time and
//! generates the plumbing (state encoding, `Workflow` impl, a `Next` enum per state that only
//! allows the declared targets).
//!
//! # Waiting for the payment: look first, poll, and take a hint
//!
//! The payment is made by someone else (a webhook sends the `Payment` commands), possibly before
//! this workflow even exists. So `AwaitPayment` does not wait for an event: every time it runs it
//! **looks at the payment** and either moves on or returns [`Next::poll`] to look again later.
//! An event that happened earlier is simply found by the look. [`State::wake_on`] names the
//! `Payment` events as a *hint*: when one is committed, the next look happens at once instead of
//! at the end of the poll interval. A missed hint costs latency (at most the interval), never
//! correctness. (`Next::await_event` is for an event the step causes itself, such as the reply to
//! a command it sent; it cannot see events from before the step started.)

use std::future::Future;
use std::pin::Pin;

use chrono::Duration;
use chrono::{DateTime, Utc};
use cqrs_es::{AggregateContext, EventStore};
use cqrs_es_flow::prelude::*;
use cqrs_es_flow::workflow;
use cqrs_es_flow::workflow::Start;
use serde::{Deserialize, Serialize};

use crate::domain::{Order, OrderCommand, Payment, PaymentOutcome, payment_id};

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What the workflow needs from the payment aggregate: how the payment ended, if it did.
///
/// Implemented for any cqrs-es event store of [`Payment`]: it loads the aggregate and reads its
/// state, so the answer is the truth now, whenever the payment happened.
pub trait PaymentStatus: Send + Sync + 'static {
    /// The outcome of payment `payment_id`, or `None` while it is still open (or unknown).
    fn outcome<'a>(
        &'a self,
        payment_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<PaymentOutcome>, StepError>>;
}

impl<ES> PaymentStatus for ES
where
    ES: EventStore<Payment> + 'static,
{
    fn outcome<'a>(
        &'a self,
        payment_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<PaymentOutcome>, StepError>> {
        Box::pin(async move {
            let mut context = self
                .load_aggregate(payment_id)
                .await
                .map_err(StepError::from_aggregate)?;
            Ok(context.aggregate().outcome().cloned())
        })
    }
}

/// The workflow's services and settings.
///
/// `orders` is a [`Handle`]: a sender for the `Order` aggregate that does not name the event
/// store, so this type needs no generics and no port trait, and the same workflow runs on
/// Postgres in production and in memory in tests.
pub struct CheckoutWorkflow {
    scoped_payments: bool,
    orders: Handle<Order>,
    payments: std::sync::Arc<dyn PaymentStatus>,
    payment_window: Duration,
    poll_every: std::time::Duration,
}

impl CheckoutWorkflow {
    /// A workflow that gives customers `payment_window` to pay and looks at the payment at least
    /// every `poll_every` (sooner when a payment event is committed).
    pub fn new(
        orders: Handle<Order>,
        payments: std::sync::Arc<dyn PaymentStatus>,
        payment_window: Duration,
        poll_every: std::time::Duration,
    ) -> Self {
        Self {
            scoped_payments: false,
            orders,
            payments,
            payment_window,
            poll_every,
        }
    }

    /// Keep a routed order's exact owner, generation and local key. Aggregate
    /// type already distinguishes the payment from the order.
    pub fn scoped_payments(mut self) -> Self {
        self.scoped_payments = true;
        self
    }
}

/// Set the stock aside.
#[derive(Debug, Serialize, Deserialize)]
pub struct Reserve {
    order_id: String,
}

/// Waiting for the payment: looks at it, polls until the window closes. While it polls with
/// nothing new, this state does not change, so the rounds write no history.
#[derive(Debug, Serialize, Deserialize)]
pub struct AwaitPayment {
    order_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payment_key: Option<String>,
    /// When the customer's window closes (fixed when the stock was reserved).
    closes_at: DateTime<Utc>,
}

/// Paid: confirm the order.
#[derive(Debug, Serialize, Deserialize)]
pub struct Confirm {
    order_id: String,
}

/// The shape of the workflow. `=` lists the states a state may move to (`=` rather than `=>`
/// because rustc parses the enum before the macro sees it); a state without `=` is terminal.
#[workflow(name = "checkout", workflow = CheckoutWorkflow)]
#[derive(Debug)]
pub enum Checkout {
    /// Entered by the starter when an order is placed.
    #[start]
    Reserve(Reserve) = AwaitPayment,
    /// Looks at the payment; polls itself (`= AwaitPayment`, and `#[sleeps]` because its own timer
    /// enters it) until it is settled or the window closes.
    #[sleeps]
    AwaitPayment(AwaitPayment) = AwaitPayment | Confirm | ReleaseReservation,
    /// Done.
    Confirm(Confirm),
    /// The compensating step: undo the reservation. The macro defines this state's struct.
    #[compensating]
    ReleaseReservation {
        /// The order to cancel.
        order_id: String,
        /// Why it is cancelled; becomes the `Cancelled` event's reason.
        reason: String,
    },
}

impl State<CheckoutWorkflow> for Reserve {
    type Next = checkout::ReserveNext;
    type Wake = Ticked;

    async fn step(
        self,
        workflow: &CheckoutWorkflow,
        ctx: &StepCtx,
        _wake: Ticked,
    ) -> Result<Next<checkout::ReserveNext>, StepError> {
        // A replay uses the same command id, so Duplicate also means the reservation is applied.
        let reserve = OrderCommand::Reserve {
            order_id: self.order_id.clone(),
        };
        ctx.send(&workflow.orders, reserve).await?;

        // Check immediately to catch a payment captured before this step ran.
        Ok(Next::go(AwaitPayment {
            payment_key: workflow.scoped_payments.then(|| self.order_id.clone()),
            order_id: self.order_id,
            closes_at: ctx.now() + workflow.payment_window,
        }))
    }
}

impl AwaitPayment {
    fn payment(&self) -> String {
        self.payment_key
            .clone()
            .unwrap_or_else(|| payment_id(&self.order_id))
    }
}

impl State<CheckoutWorkflow> for AwaitPayment {
    type Next = checkout::AwaitPaymentNext;
    // A look is started by `go` from `Reserve`, by the poll timer, or by the hint (`Nudged`).
    // It does not matter which: the step looks at the payment either way.
    type Wake = Ticked;

    /// The hint: a settled payment makes the next look happen now rather than at the end of the
    /// interval. Only a hint; the look does not depend on having seen the event.
    fn wake_on(&self) -> Option<AwaitSpec> {
        Some(AwaitSpec::on::<Payment>(self.payment()).events(["Captured", "Declined"]))
    }

    async fn step(
        self,
        workflow: &CheckoutWorkflow,
        ctx: &StepCtx,
        _wake: Ticked,
    ) -> Result<Next<checkout::AwaitPaymentNext>, StepError> {
        let outcome = workflow.payments.outcome(&self.payment()).await?;
        let order_id = self.order_id.clone();
        Ok(match outcome {
            Some(PaymentOutcome::Captured { .. }) => Next::go(Confirm { order_id }),
            Some(PaymentOutcome::Declined { reason }) => {
                Next::go(ReleaseReservation { order_id, reason })
            }
            None if ctx.now() >= self.closes_at => Next::go(ReleaseReservation {
                order_id,
                reason: "payment window closed".to_owned(),
            }),
            // Still open: look again later (or sooner, if the hint fires). The state is
            // unchanged, so this round leaves no history row.
            None => Next::poll(self, workflow.poll_every),
        })
    }
}

impl State<CheckoutWorkflow> for Confirm {
    type Next = checkout::ConfirmNext;
    type Wake = Ticked;

    async fn step(
        self,
        workflow: &CheckoutWorkflow,
        ctx: &StepCtx,
        _wake: Ticked,
    ) -> Result<Next<checkout::ConfirmNext>, StepError> {
        let confirm = OrderCommand::Confirm {
            order_id: self.order_id,
        };
        ctx.send(&workflow.orders, confirm).await?;
        Ok(Next::done())
    }
}

impl State<CheckoutWorkflow> for ReleaseReservation {
    type Next = checkout::ReleaseReservationNext;
    type Wake = Ticked;

    async fn step(
        self,
        workflow: &CheckoutWorkflow,
        ctx: &StepCtx,
        _wake: Ticked,
    ) -> Result<Next<checkout::ReleaseReservationNext>, StepError> {
        let cancel = OrderCommand::Cancel {
            order_id: self.order_id,
            reason: self.reason,
        };
        ctx.send(&workflow.orders, cancel).await?;
        Ok(Next::done())
    }
}

/// Starts one checkout per placed order.
///
/// A starter runs as an event handler: the instance is created in the same transaction that
/// advances the subscription's checkpoint, so an order is never placed without its checkout
/// being created, and a replay cannot create it twice (`Start::from_event` derives the instance
/// id from the event).
pub struct CheckoutStarter;

impl WorkflowStarter for CheckoutStarter {
    type Workflow = CheckoutWorkflow;
    const NAME: &'static str = "checkout_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<Checkout>> {
        let order_id = event.aggregate_id.clone();
        Some(Start::from_event::<CheckoutWorkflow>(
            event,
            Checkout::Reserve(Reserve { order_id }),
        ))
    }
}

#[cfg(test)]
mod tests {
    //! Unit tests for single steps with `WorkflowTest`: no database, no worker, no clock
    //! juggling. They check the decision a step makes for a given wake.

    #![allow(clippy::unwrap_used)]

    use std::sync::{Arc, Mutex};

    use cqrs_es_flow::Clock;
    use cqrs_es_flow::testing::{RecordingDispatch, WorkflowTest};

    use super::*;

    /// A payment whose outcome the test sets.
    #[derive(Default)]
    struct FakePayments(Mutex<Option<PaymentOutcome>>);

    impl PaymentStatus for FakePayments {
        fn outcome<'a>(
            &'a self,
            _payment_id: &'a str,
        ) -> BoxFuture<'a, Result<Option<PaymentOutcome>, StepError>> {
            let outcome = self.0.lock().unwrap().clone();
            Box::pin(async move { Ok(outcome) })
        }
    }

    const POLL: std::time::Duration = std::time::Duration::from_secs(30);

    /// Records the commands the workflow sends instead of running an aggregate.
    fn harness() -> (
        Arc<RecordingDispatch<Order>>,
        Arc<FakePayments>,
        WorkflowTest<CheckoutWorkflow>,
    ) {
        let orders = RecordingDispatch::<Order>::new();
        let payments = Arc::new(FakePayments::default());
        let workflow = CheckoutWorkflow::new(
            orders.handle(),
            payments.clone(),
            Duration::minutes(15),
            POLL,
        );
        (orders, payments, WorkflowTest::new(workflow))
    }

    /// Waiting for the payment, with the window closing `minutes` from the test clock's now.
    fn awaiting(test: &WorkflowTest<CheckoutWorkflow>, minutes: i64) -> Checkout {
        Checkout::AwaitPayment(AwaitPayment {
            order_id: "o-1".into(),
            payment_key: None,
            closes_at: test.clock().now() + Duration::minutes(minutes),
        })
    }

    fn payment_hint() -> AwaitSpec {
        AwaitSpec::on::<Payment>("pay-o-1").events(["Captured", "Declined"])
    }

    #[tokio::test]
    async fn reserving_then_looking_at_the_payment_at_once() {
        let (orders, _payments, test) = harness();

        test.given(Checkout::Reserve(Reserve {
            order_id: "o-1".into(),
        }))
        .wake(Wake::Started)
        .await
        .expect_go()
        .expect_step("AwaitPayment");

        let sent = orders.take();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].aggregate_id, "o-1");
        assert_eq!(
            sent[0].command,
            OrderCommand::Reserve {
                order_id: "o-1".into()
            }
        );
        assert!(sent[0].metadata.contains_key("flow.command_id"));
    }

    #[tokio::test]
    async fn an_open_payment_is_polled_with_a_hint_whatever_woke_the_step() {
        let (_orders, _payments, test) = harness();

        for wake in [Wake::Continued, Wake::Timer, Wake::Nudged] {
            test.given(awaiting(&test, 10))
                .wake(wake)
                .await
                .expect_poll(POLL)
                .expect_wake_on(&payment_hint());
        }
    }

    #[tokio::test]
    async fn a_settled_payment_decides_even_if_it_was_settled_long_ago() {
        let (_orders, payments, test) = harness();

        *payments.0.lock().unwrap() = Some(PaymentOutcome::Captured { amount_cents: 10 });
        test.given(awaiting(&test, 10))
            .wake(Wake::Continued)
            .await
            .expect_step("Confirm");

        *payments.0.lock().unwrap() = Some(PaymentOutcome::Declined {
            reason: "card expired".into(),
        });
        test.given(awaiting(&test, 10))
            .wake(Wake::Nudged)
            .await
            .expect_step("ReleaseReservation");
    }

    #[tokio::test]
    async fn an_open_payment_after_the_window_compensates() {
        let (_orders, _payments, test) = harness();

        test.given(awaiting(&test, -1))
            .wake(Wake::Timer)
            .await
            .expect_step("ReleaseReservation");
    }

    #[tokio::test]
    async fn the_compensating_step_cancels_the_order() {
        let (orders, _payments, test) = harness();

        test.given(Checkout::ReleaseReservation(ReleaseReservation {
            order_id: "o-1".into(),
            reason: "payment window closed".into(),
        }))
        .wake(Wake::Continued)
        .await
        .expect_done();

        let sent = orders.take();
        let cancel = OrderCommand::Cancel {
            order_id: "o-1".into(),
            reason: "payment window closed".into(),
        };
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].aggregate_id, "o-1");
        assert_eq!(sent[0].command, cancel);
    }
}
