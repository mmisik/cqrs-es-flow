//! The two aggregates, written the way any cqrs-es application writes them. The only flow items
//! in here are two derives: `DomainEvent` (the event type names flow filters on) and `Command`
//! (which aggregate a command is for, and where its id is). Both only implement a trait; neither
//! changes how the aggregates decide.
//!
//! The commands that workflow steps and deadlines send (`Reserve`, `Confirm`, `Cancel`,
//! `Expire`) are idempotent by state: repeating one when the order is already where it leads
//! is a no-op rather than an error. Flow delivers commands at least once, and its command-id
//! check only helps for a command the aggregate would accept a second time. A strict
//! "cannot confirm a confirmed order" would turn a harmless retry into a failed workflow —
//! unless the aggregate marks that rejection with `AlreadyDone`, which flow's stamped sends
//! then treat as satisfied; the no-op-by-state style below keeps the aggregate's own vocabulary
//! and needs nothing from flow.
//!
//! The one convention flow relies on is that `DomainEvent::event_type` returns the name of the
//! enum variant (`#[derive(DomainEvent)]` guarantees it): a workflow's wake-up hint (`.events(["Captured"])`) and event handlers
//! (`events(Placed)`) select events by that name.

use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::{Command, DomainEvent};
use serde::{Deserialize, Serialize};

/// Where an order is in its life.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderStatus {
    /// Nothing happened yet.
    #[default]
    New,
    /// The customer placed the order.
    Placed,
    /// Stock is set aside for it.
    Reserved,
    /// Paid for and confirmed. Final.
    Confirmed,
    /// Cancelled, the reservation was released. Final.
    Cancelled,
    /// Never completed and expired by the deadline. Final.
    Expired,
}

/// An order. Only the status is needed to decide commands.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Order {
    status: OrderStatus,
}

/// Commands accepted by [`Order`].
///
/// Every variant carries the order id, so `Handle::send` and `StepCtx::send` route a command
/// without the caller repeating the id. ([`PaymentCommand`] stays plain and is sent with
/// `send_to`, to show the other path.)
#[derive(Clone, Debug, PartialEq, Command)]
#[command(aggregate = Order, id = order_id)]
pub enum OrderCommand {
    /// The customer places the order.
    Place {
        /// The order.
        order_id: String,
        /// Who is buying.
        customer: String,
        /// Order total in cents.
        total_cents: u64,
    },
    /// Set the stock aside.
    Reserve {
        /// The order.
        order_id: String,
    },
    /// The order is paid: finish it.
    Confirm {
        /// The order.
        order_id: String,
    },
    /// Give up and release the reservation.
    Cancel {
        /// The order.
        order_id: String,
        /// Why.
        reason: String,
    },
    /// The order took too long. Sent by the expiry deadline.
    Expire {
        /// The order.
        order_id: String,
    },
}

/// Events emitted by [`Order`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum OrderEvent {
    /// See [`OrderCommand::Place`].
    Placed {
        /// Who is buying.
        customer: String,
        /// Order total in cents.
        total_cents: u64,
    },
    /// Stock was set aside.
    StockReserved,
    /// The order was confirmed.
    Confirmed,
    /// The order was cancelled.
    Cancelled {
        /// Why.
        reason: String,
    },
    /// The order expired.
    Expired,
}

/// Why an [`Order`] refused a command.
#[derive(Debug, thiserror::Error)]
pub enum OrderError {
    /// The command does not fit the order's current status.
    #[error("cannot {command} an order that is {status:?}")]
    Invalid {
        /// The command, as a verb.
        command: &'static str,
        /// The status that forbids it.
        status: OrderStatus,
    },
}

impl Aggregate for Order {
    const TYPE: &'static str = "Order";
    type Command = OrderCommand;
    type Event = OrderEvent;
    type Error = OrderError;
    type Services = ();

    async fn handle(
        &mut self,
        command: OrderCommand,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), OrderError> {
        use OrderStatus::{Cancelled, Confirmed, Expired, New, Placed, Reserved};
        let status = self.status;
        let invalid = |command| Err(OrderError::Invalid { command, status });
        match command {
            OrderCommand::Place {
                customer,
                total_cents,
                ..
            } if status == New => {
                let event = OrderEvent::Placed {
                    customer,
                    total_cents,
                };
                sink.write(event, self).await;
            }
            OrderCommand::Place { .. } => return invalid("place"),
            OrderCommand::Reserve { .. } if status == Placed => {
                sink.write(OrderEvent::StockReserved, self).await;
            }
            OrderCommand::Reserve { .. } if status == Reserved => {} // a repeat: already done
            OrderCommand::Reserve { .. } => return invalid("reserve"),
            OrderCommand::Confirm { .. } if status == Reserved => {
                sink.write(OrderEvent::Confirmed, self).await;
            }
            OrderCommand::Confirm { .. } if status == Confirmed => {}
            OrderCommand::Confirm { .. } => return invalid("confirm"),
            OrderCommand::Cancel { reason, .. } if matches!(status, Placed | Reserved) => {
                sink.write(OrderEvent::Cancelled { reason }, self).await;
            }
            OrderCommand::Cancel { .. } if status == Cancelled => {}
            OrderCommand::Cancel { .. } => return invalid("cancel"),
            OrderCommand::Expire { .. } if matches!(status, Placed | Reserved) => {
                sink.write(OrderEvent::Expired, self).await;
            }
            OrderCommand::Expire { .. } if status == Expired => {}
            OrderCommand::Expire { .. } => return invalid("expire"),
        }
        Ok(())
    }

    fn apply(&mut self, event: OrderEvent) {
        self.status = match event {
            OrderEvent::Placed { .. } => OrderStatus::Placed,
            OrderEvent::StockReserved => OrderStatus::Reserved,
            OrderEvent::Confirmed => OrderStatus::Confirmed,
            OrderEvent::Cancelled { .. } => OrderStatus::Cancelled,
            OrderEvent::Expired => OrderStatus::Expired,
        };
    }
}

/// How a payment ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaymentOutcome {
    /// The money was captured.
    Captured {
        /// Amount in cents.
        amount_cents: u64,
    },
    /// The card was declined.
    Declined {
        /// Why.
        reason: String,
    },
}

/// A payment. In a real system a webhook from the payment provider sends these commands.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Payment {
    outcome: Option<PaymentOutcome>,
}

impl Payment {
    /// How the payment ended, or `None` while it is still open. The checkout workflow reads this
    /// to decide what to do, instead of waiting for an event that may already have happened.
    pub fn outcome(&self) -> Option<&PaymentOutcome> {
        self.outcome.as_ref()
    }
}

/// Commands accepted by [`Payment`].
#[derive(Clone, Debug, PartialEq)]
pub enum PaymentCommand {
    /// The provider captured the money.
    Capture {
        /// Amount in cents.
        amount_cents: u64,
    },
    /// The provider declined the card.
    Decline {
        /// Why.
        reason: String,
    },
}

/// Events emitted by [`Payment`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum PaymentEvent {
    /// The money was captured.
    Captured {
        /// Amount in cents.
        amount_cents: u64,
    },
    /// The card was declined.
    Declined {
        /// Why.
        reason: String,
    },
}

/// A payment can be settled once.
#[derive(Debug, thiserror::Error)]
#[error("payment already settled")]
pub struct PaymentError;

impl Aggregate for Payment {
    const TYPE: &'static str = "Payment";
    type Command = PaymentCommand;
    type Event = PaymentEvent;
    type Error = PaymentError;
    type Services = ();

    async fn handle(
        &mut self,
        command: PaymentCommand,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), PaymentError> {
        if self.outcome.is_some() {
            return Err(PaymentError);
        }
        let event = match command {
            PaymentCommand::Capture { amount_cents } => PaymentEvent::Captured { amount_cents },
            PaymentCommand::Decline { reason } => PaymentEvent::Declined { reason },
        };
        sink.write(event, self).await;
        Ok(())
    }

    fn apply(&mut self, event: PaymentEvent) {
        self.outcome = Some(match event {
            PaymentEvent::Captured { amount_cents } => PaymentOutcome::Captured { amount_cents },
            PaymentEvent::Declined { reason } => PaymentOutcome::Declined { reason },
        });
    }
}

/// The payment aggregate id for an order. The workflow reads this aggregate, and is nudged by
/// its events.
pub fn payment_id(order_id: &str) -> String {
    format!("pay-{order_id}")
}
