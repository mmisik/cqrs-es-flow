//! A read model written inside the checkpoint transaction.
//!
//! The handler runs in the transaction that also advances its subscription's checkpoint, so a
//! row is written exactly once per event: if the transaction commits, both the row and the
//! checkpoint are there; if it fails, neither is and the batch is retried.
//!
//! cqrs-es's own `Query` is dispatched after the commit, best effort. A crash in between
//! loses the update and nothing notices.
//!
//! [`GetOrderSummary`] reads the table back through a [`QueryHandle`](cqrs_es_flow::query::QueryHandle).
//! `ask_after` with the [`Sent`](cqrs_es_flow::Sent) of a command waits until this projection has
//! handled the command's events, so a caller reads its own writes.

use cqrs_es::EventEnvelope;
use cqrs_es_flow::Sources;
use cqrs_es_flow::event_handler;
use cqrs_es_flow::prelude::*;
use cqrs_es_flow::query::{QueryHandler, ReadQuery};
use postgres_es_flow::PgTx;
use sqlx::PgPool;

use crate::domain::{Order, OrderEvent};

/// Keeps the `order_summary` table up to date. Postgres only: it needs a [`PgTx`].
pub struct OrderSummary;

#[event_handler(name = "order_summary", on = Order)]
impl OrderSummary {
    async fn handle(
        &self,
        tx: &mut FlowTx<'_>,
        event: &EventEnvelope<Order>,
        log: &LogEvent,
    ) -> Result<(), EventHandlerError> {
        // The backend's transaction. `None` when the worker runs on another store.
        let pg = tx
            .backend::<PgTx>()
            .ok_or_else(|| EventHandlerError::other(NotPostgres))?;

        let order_id = &event.aggregate_id;
        let sql = match &event.payload {
            OrderEvent::Placed {
                customer,
                total_cents,
            } => sqlx::query(
                "INSERT INTO order_summary (order_id, customer, total_cents, status, updated_at)
                 VALUES ($1, $2, $3, 'placed', $4)
                 ON CONFLICT (order_id) DO NOTHING",
            )
            .bind(order_id)
            .bind(customer)
            .bind(i64::try_from(*total_cents).unwrap_or(i64::MAX))
            .bind(log.occurred_at),
            other => sqlx::query(
                "UPDATE order_summary SET status = $2, updated_at = $3 WHERE order_id = $1",
            )
            .bind(order_id)
            .bind(status(other))
            .bind(log.occurred_at),
        };
        sql.execute(pg.sqlx())
            .await
            .map_err(EventHandlerError::other)?;
        Ok(())
    }
}

fn status(event: &OrderEvent) -> &'static str {
    match event {
        OrderEvent::Placed { .. } => "placed",
        OrderEvent::StockReserved => "reserved",
        OrderEvent::Confirmed => "confirmed",
        OrderEvent::Cancelled { .. } => "cancelled",
        OrderEvent::Expired => "expired",
    }
}

/// The handler was registered on a store that is not Postgres.
#[derive(Debug, thiserror::Error)]
#[error("the order_summary projection needs the Postgres store")]
struct NotPostgres;

/// Reads one row of the `order_summary` table.
#[derive(Clone, Debug)]
pub struct GetOrderSummary {
    /// The order to look up.
    pub order_id: String,
}

/// An `order_summary` row.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct OrderSummaryRow {
    /// The order.
    pub order_id: String,
    /// Who placed it.
    pub customer: String,
    /// The total in cents.
    pub total_cents: i64,
    /// `placed`, `reserved`, `confirmed`, `cancelled` or `expired`.
    pub status: String,
}

impl ReadQuery for GetOrderSummary {
    /// `None` if no event of the order has been projected yet.
    type Output = Option<OrderSummaryRow>;
    type Error = sqlx::Error;
}

/// Answers [`GetOrderSummary`] from the table [`OrderSummary`] writes.
pub struct OrderSummaryReader {
    pool: PgPool,
}

impl OrderSummaryReader {
    /// A reader over `pool`, which must be the database the projection writes to.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl QueryHandler<GetOrderSummary> for OrderSummaryReader {
    async fn handle(&self, query: GetOrderSummary) -> Result<Option<OrderSummaryRow>, sqlx::Error> {
        sqlx::query_as(
            "SELECT order_id, customer, total_cents, status FROM order_summary WHERE order_id = $1",
        )
        .bind(query.order_id)
        .fetch_optional(&self.pool)
        .await
    }

    /// The table is written by the `order_summary` subscription and nothing else, so that is the
    /// one source `ask_after` has to wait for.
    fn sources(&self) -> Sources {
        Sources::new().typed::<Order, OrderSummary>()
    }
}
