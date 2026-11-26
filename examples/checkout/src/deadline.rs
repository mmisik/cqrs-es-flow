//! A deadline: "expire this order if it is still open after N hours".
//!
//! A deadline has three parts:
//!
//! 1. a payload type deriving [`Deadline`], which names the kind of deadline;
//! 2. scheduling and cancelling, done inside an event handler's transaction (see
//!    [`ExpiryScheduler`]), so they commit with the event that caused them;
//! 3. an owner that is called when the deadline elapses ([`order_expiry_owner`]).

use chrono::Duration;
use cqrs_es::EventEnvelope;
use cqrs_es_flow::prelude::*;
use cqrs_es_flow::{CommandDeadline, event_handler};
use serde::{Deserialize, Serialize};

use crate::domain::{Order, OrderCommand};

/// The payload stored with the deadline. This one needs none; a real one might carry a reason
/// or a revision number to detect stale deliveries.
#[derive(Debug, Serialize, Deserialize, Deadline)]
#[deadline(kind = "order_expiry")]
pub struct OrderExpiry;

/// Schedules the expiry when an order is placed and cancels it when the order is finished.
///
/// Scheduling twice for the same key reschedules (and bumps the generation), so replaying
/// `Placed` is harmless.
pub struct ExpiryScheduler {
    /// How long an order may stay open.
    pub expire_after: Duration,
}

#[event_handler(
    name = "order_expiry_scheduler",
    on = Order,
    events(Placed, Confirmed, Cancelled)
)]
impl ExpiryScheduler {
    async fn handle(
        &self,
        tx: &mut FlowTx<'_>,
        event: &EventEnvelope<Order>,
        log: &LogEvent,
    ) -> Result<(), EventHandlerError> {
        let key = DeadlineKey::<OrderExpiry>::for_aggregate::<Order>(&event.aggregate_id);
        if log.event_type == "Placed" {
            let due_at = tx.now() + self.expire_after;
            tx.deadlines().schedule(key, due_at, &OrderExpiry).await?;
        } else {
            tx.deadlines().cancel(key).await?;
        }
        Ok(())
    }
}

/// The owner of [`OrderExpiry`]: when the deadline elapses, send `Expire` to the order.
///
/// `CommandDeadline` covers the common "one command to the owner" case. It sends through a
/// [`Handle`], like the workflow does, and stamps the command
/// with a deterministic id (deadline id and generation), so a redelivery after a crash is
/// refused by the event store and counted as applied. If the order rejects the command because
/// it is already finished, the delivery is recorded as stale. The owner stays authoritative.
pub fn order_expiry_owner(
    orders: Handle<Order>,
) -> CommandDeadline<Order, OrderExpiry, impl Fn(&Elapsed<OrderExpiry>) -> OrderCommand> {
    CommandDeadline::from_handle(orders, |elapsed| OrderCommand::Expire {
        order_id: elapsed.key.owner_id.clone(),
    })
}
