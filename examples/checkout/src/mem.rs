//! The in-memory application: [`MemFlowStore`] and a [`ManualClock`].
//!
//! This is how to test a workflow end to end without a database and without waiting: time only
//! moves when the test says so, and [`Worker::run_once`] drains everything that is due.

use std::sync::Arc;

use chrono::Duration;
use cqrs_es::{AggregateError, CqrsFramework};
use cqrs_es_flow::worker::TickReport;
use cqrs_es_flow::{Clock, FlowError, Handle, ManualClock, MemEventStore, MemFlowStore, Worker};

use crate::app::{Settings, configure, configure_expiry};
use crate::domain::{Order, OrderCommand, OrderError, Payment, PaymentCommand, PaymentError};

/// The command side of an aggregate on the in-memory store.
pub type MemCqrs<A> = Arc<CqrsFramework<A, MemEventStore<A>>>;

/// A complete application in memory.
pub struct MemApp {
    /// Time stands still until [`advance`](Self::advance).
    pub clock: ManualClock,
    /// The in-memory flow store; also holds the log and the aggregates' events.
    pub store: MemFlowStore,
    /// Command side of `Order`.
    pub orders: MemCqrs<Order>,
    /// Command side of `Payment`.
    pub payments: MemCqrs<Payment>,
    /// Clone this store for recovery. A fresh event_store() has its own aggregate history.
    pub payment_events: MemEventStore<Payment>,
    /// The worker (no projection: it needs Postgres).
    pub worker: Worker,
}

impl MemApp {
    /// An application with `settings`.
    pub fn new(settings: Settings) -> Result<Self, FlowError> {
        Self::build(settings, true)
    }

    /// The same application with the checkout workflow switched off. Nobody works on an order,
    /// so only the expiry deadline can finish it.
    pub fn expiry_only(settings: Settings) -> Result<Self, FlowError> {
        Self::build(settings, false)
    }

    fn build(settings: Settings, checkout: bool) -> Result<Self, FlowError> {
        let clock = ManualClock::default();
        let store = MemFlowStore::with_clock(clock.clone());
        let orders = Arc::new(CqrsFramework::new(store.event_store::<Order>(), vec![], ()));
        let payment_events = store.event_store::<Payment>();
        let payments = Arc::new(CqrsFramework::new(payment_events.clone(), vec![], ()));
        let builder = Worker::builder(store.clone()).clock(clock.clone());
        let handle = Handle::new(orders.clone());
        let worker = if checkout {
            configure(builder, handle, Arc::new(payment_events.clone()), settings)
        } else {
            configure_expiry(builder, handle, settings.expire_after)
        }
        .build()?;
        Ok(Self {
            clock,
            store,
            orders,
            payments,
            payment_events,
            worker,
        })
    }

    /// Places an order.
    pub async fn place(
        &self,
        order_id: &str,
        total_cents: u64,
    ) -> Result<(), AggregateError<OrderError>> {
        let command = OrderCommand::Place {
            order_id: order_id.to_owned(),
            customer: "ada".to_owned(),
            total_cents,
        };
        self.orders.execute(order_id, command).await
    }

    /// Captures the payment of an order.
    pub async fn pay(
        &self,
        order_id: &str,
        amount_cents: u64,
    ) -> Result<(), AggregateError<PaymentError>> {
        // `PaymentCommand` is a plain command (no `Command` derive), so the id is given.
        let id = crate::domain::payment_id(order_id);
        let command = PaymentCommand::Capture { amount_cents };
        let payments = Handle::new(self.payments.clone());
        payments.send_to(&id, command).await.map(|_sent| ())
    }

    /// Moves time forward.
    pub fn advance(&self, by: Duration) {
        self.clock.advance(by.to_std().unwrap_or_default());
    }

    /// Runs the worker until nothing more is due at the current time.
    pub async fn settle(&self) -> Result<TickReport, FlowError> {
        self.worker.run_once().await
    }

    /// The event types of one order, in order.
    pub fn order_events(&self, order_id: &str) -> Vec<String> {
        self.store
            .log()
            .into_iter()
            .filter(|e| e.is::<Order>() && e.aggregate_id == order_id)
            .map(|e| e.event_type)
            .collect()
    }

    /// The current time of the manual clock.
    pub fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.clock.now()
    }
}
