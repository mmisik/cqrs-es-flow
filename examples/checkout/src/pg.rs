//! The Postgres application: stock postgres-es for the aggregates, postgres-es-flow next to it.

use std::sync::Arc;

use cqrs_es::persist::PersistedEventStore;
use cqrs_es_flow::consistency::Consistency;
use cqrs_es_flow::query::QueryHandle;
use cqrs_es_flow::worker::WorkerBuilder;
use cqrs_es_flow::{Handle, Worker};
use postgres_es::{PostgresCqrs, PostgresEventRepository, postgres_cqrs};
use postgres_es_flow::{CaptureOptions, PgFlowStore, PgFlowStoreOptions, install_capture, migrate};
use sqlx::PgPool;

use crate::app::{Settings, register};
use crate::domain::{Order, Payment};
use crate::projection::{GetOrderSummary, OrderSummary, OrderSummaryReader};
use crate::workflow::CheckoutWorkflow;

/// Everything needed to run the example on Postgres.
pub struct PgApp {
    /// The connection pool.
    pub pool: PgPool,
    /// Command side of `Order`: plain postgres-es.
    pub orders: Arc<PostgresCqrs<Order>>,
    /// Command side of `Payment`: plain postgres-es.
    pub payments: Arc<PostgresCqrs<Payment>>,
    /// The flow store.
    pub store: PgFlowStore,
}

impl PgApp {
    /// Prepares the database and builds the command sides.
    ///
    /// Safe to call on every start: all three steps are idempotent.
    pub async fn install(pool: PgPool) -> Result<Self, Box<dyn std::error::Error>> {
        Self::install_with(pool, PgFlowStoreOptions::default()).await
    }

    /// Like [`install`](Self::install) with explicit store options (tests that drive time with
    /// a `ManualClock` set `use_worker_clock`).
    pub async fn install_with(
        pool: PgPool,
        options: PgFlowStoreOptions,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        // postgres-es leaves creation of its events table to the application.
        sqlx::raw_sql(include_str!("../schema.sql"))
            .execute(&pool)
            .await?;
        migrate(&pool).await?;
        install_capture(&pool, "events", CaptureOptions::default()).await?;

        Ok(Self::from_store(PgFlowStore::with_options(pool, options)))
    }

    /// Build command handles from the verified store supplied by the shard router.
    pub fn from_store(store: PgFlowStore) -> Self {
        let pool = store.pool().clone();
        Self {
            orders: Arc::new(postgres_cqrs(pool.clone(), vec![], ())),
            payments: Arc::new(postgres_cqrs(pool.clone(), vec![], ())),
            store,
            pool,
        }
    }

    /// The read side of the order summary. [`QueryHandle::ask_after`] with the `Sent` of a command
    /// waits (at most `timeout`) until the projection has handled that command's events.
    pub fn summaries(&self, timeout: std::time::Duration) -> QueryHandle<GetOrderSummary> {
        QueryHandle::new(OrderSummaryReader::new(self.pool.clone()))
            .with_consistency(Consistency::new(Arc::new(self.store.clone())).with_timeout(timeout))
    }

    /// A worker builder with everything registered. Adjust it (clock, config) and `build()`.
    pub fn worker(&self, settings: Settings) -> WorkerBuilder {
        self.build_worker(settings, false)
    }

    /// For fixed group placement, send Payment commands to the scoped Order ID.
    pub fn shard_worker(&self, settings: Settings) -> WorkerBuilder {
        self.build_worker(settings, true)
    }

    fn build_worker(&self, settings: Settings, scoped: bool) -> WorkerBuilder {
        let orders = Handle::new(self.orders.clone());
        let workflow = CheckoutWorkflow::new(
            orders.clone(),
            Arc::new(PersistedEventStore::<_, Payment>::new_event_store(
                PostgresEventRepository::new(self.pool.clone()),
            )),
            settings.payment_window,
            settings.poll_every,
        );
        register(
            Worker::builder(self.store.clone()),
            orders,
            if scoped {
                workflow.scoped_payments()
            } else {
                workflow
            },
            settings,
        )
        // The projection only makes sense on Postgres, so it is not part of `configure`.
        .typed_event_handler::<Order, _>(OrderSummary)
    }
}
