//! Wiring: which workflows, handlers and deadline owners the worker runs.
//!
//! [`configure`] is shared by the Postgres application ([`crate::pg`]) and the in-memory one
//! ([`crate::mem`]), so tests exercise exactly the registration that production uses.

use std::sync::Arc;

use chrono::Duration;
use cqrs_es_flow::Handle;
use cqrs_es_flow::worker::WorkerBuilder;

use crate::deadline::{ExpiryScheduler, order_expiry_owner};
use crate::domain::Order;
use crate::workflow::{CheckoutStarter, CheckoutWorkflow, PaymentStatus};

/// Time limits of the checkout.
#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// How long a customer has to pay after the stock was reserved.
    pub payment_window: Duration,
    /// How often the checkout looks at an unsettled payment. A payment event makes it look
    /// sooner, so this only bounds the delay if that hint is missed (and the lateness of the
    /// cancellation when the window closes).
    pub poll_every: std::time::Duration,
    /// After this long an order that is still open is expired by a deadline. A safety net for
    /// orders the checkout workflow never finished (for example because it is parked and waiting
    /// for an operator).
    pub expire_after: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            payment_window: Duration::minutes(15),
            poll_every: std::time::Duration::from_secs(30),
            expire_after: Duration::hours(24),
        }
    }
}

/// Registers the checkout workflow, its starter, the expiry scheduler and the expiry owner.
/// `orders` is how the workflow and the expiry owner send commands to orders (a `Handle` hides
/// the event store, so this function is not generic); `payments` is how the checkout looks at a
/// payment.
///
/// Each registration is a subscription or a queue the worker runs; nothing else is needed to
/// make the pieces talk to each other. They only share the event log.
pub fn configure(
    builder: WorkerBuilder,
    orders: Handle<Order>,
    payments: Arc<dyn PaymentStatus>,
    settings: Settings,
) -> WorkerBuilder {
    let workflow = CheckoutWorkflow::new(
        orders.clone(),
        payments,
        settings.payment_window,
        settings.poll_every,
    );
    register(builder, orders, workflow, settings)
}

pub(crate) fn register(
    builder: WorkerBuilder,
    orders: Handle<Order>,
    workflow: CheckoutWorkflow,
    settings: Settings,
) -> WorkerBuilder {
    let builder = builder.workflow(workflow).starter(CheckoutStarter);
    configure_expiry(builder, orders, settings.expire_after)
}

/// Registers only the order expiry: its scheduler and its owner. [`configure`] includes it. On
/// its own it is a deployment whose checkout workflow is switched off, which is when the safety
/// net matters.
pub fn configure_expiry(
    builder: WorkerBuilder,
    orders: Handle<Order>,
    expire_after: Duration,
) -> WorkerBuilder {
    builder
        .typed_event_handler::<Order, _>(ExpiryScheduler { expire_after })
        .deadline_owner(order_expiry_owner(orders))
}
