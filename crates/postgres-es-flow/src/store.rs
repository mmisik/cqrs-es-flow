//! `PgFlowStore`: the `FlowStore` impl. Every method delegates to the module that owns it.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use cqrs_es_flow::log::LogPosition;
use cqrs_es_flow::store::{
    Claim, DeadlineRecord, DeliveryRecord, DueItem, DueRoutes, FailureOutcome, FlowStore,
    HistoryEntry, InstanceCounts, InstanceFilter, InstancePage, InstanceView, InstanceViewOptions,
    OperationOutcome, OperatorAction, StepRecord, SubscriptionFailure, SubscriptionInfo,
    SubscriptionTx, WorkflowRecord,
};
use futures::future::BoxFuture;
use sqlx::PgPool;
use uuid::Uuid;

use crate::subscription::Shared;
use crate::{control, query, queue, subscription};

/// Tuning for [`PgFlowStore`].
///
/// Non-exhaustive: start from [`PgFlowStoreOptions::default`] and change fields with the
/// `with_*` setters. The fields stay public for reading.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct PgFlowStoreOptions {
    /// How often `wait_for_log` peeks for new readable rows (lock-free index-only scan).
    pub peek_interval: Duration,
    /// Also `LISTEN flow_log` (only useful if the capture trigger was installed with
    /// `notify`). Polling stays on as the fallback.
    pub listen: bool,
    /// Compare due times and leases against the worker's `now` instead of the database's
    /// `clock_timestamp()`. Only for tests driven by a `ManualClock`.
    pub use_worker_clock: bool,
}

impl Default for PgFlowStoreOptions {
    fn default() -> Self {
        Self {
            peek_interval: Duration::from_millis(50),
            listen: false,
            use_worker_clock: false,
        }
    }
}

impl PgFlowStoreOptions {
    /// Sets [`peek_interval`](Self::peek_interval).
    pub fn with_peek_interval(mut self, peek_interval: Duration) -> Self {
        self.peek_interval = peek_interval;
        self
    }

    /// Sets [`listen`](Self::listen).
    pub fn with_listen(mut self, listen: bool) -> Self {
        self.listen = listen;
        self
    }

    /// Sets [`use_worker_clock`](Self::use_worker_clock).
    pub fn with_use_worker_clock(mut self, use_worker_clock: bool) -> Self {
        self.use_worker_clock = use_worker_clock;
        self
    }
}

/// The Postgres flow store. Cheap to clone.
#[derive(Clone, Debug)]
pub struct PgFlowStore {
    pub(crate) pool: PgPool,
    pub(crate) options: PgFlowStoreOptions,
    /// State shared by clones: watched subscription names, the LISTEN fan-out.
    pub(crate) shared: Arc<Shared>,
}

impl PgFlowStore {
    /// Expedite a waiting instance after a retry in the same locked transaction.
    pub async fn expedite_wait_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        id: uuid::Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), cqrs_es_flow::FlowError> {
        crate::control::expedite_wait_in_transaction(conn, id, now).await
    }

    /// Restart a terminated workflow as a fresh child without committing the transaction.
    /// Callers must lock the parent and check operation replay before invoking this method.
    pub async fn restart_as_child_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        action: cqrs_es_flow::store::OperatorAction,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<uuid::Uuid, cqrs_es_flow::FlowError> {
        crate::control::restart_as_child(conn, action, now).await
    }

    /// Resume a parked subscription without committing the caller's transaction.
    pub async fn resume_subscription_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        name: &str,
    ) -> Result<bool, cqrs_es_flow::FlowError> {
        crate::subscription::resume_in_transaction(conn, name).await
    }

    /// Attach owner-controlled operation evidence inside the action transaction.
    pub async fn annotate_operation_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        operation_id: uuid::Uuid,
        annotation: serde_json::Value,
    ) -> Result<i64, cqrs_es_flow::FlowError> {
        crate::control::annotate_operation(conn, operation_id, annotation).await
    }

    /// Retrieve previously committed owner-controlled operation evidence.
    pub async fn operation_annotation_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        operation_id: uuid::Uuid,
    ) -> Result<Option<serde_json::Value>, cqrs_es_flow::FlowError> {
        crate::control::operation_annotation(conn, operation_id).await
    }

    /// Scan diagnostics using the caller's transaction and snapshot.
    pub async fn diagnostic_scan_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        filter: &crate::DiagnosticScan,
    ) -> Result<(Vec<cqrs_es_flow::store::InstanceMeta>, i64), cqrs_es_flow::FlowError> {
        crate::query::diagnostic_scan(conn, filter).await
    }

    /// Read a stable newest-first history page, keyed by its database sequence.
    pub async fn history_page(
        &self,
        subject: uuid::Uuid,
        after_id: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(i64, cqrs_es_flow::store::HistoryEntry)>, cqrs_es_flow::FlowError> {
        crate::control::history_page(&self.pool, subject, after_id, limit).await
    }

    /// Lock an instance in the caller's transaction for an owner-controlled operation.
    pub async fn lock_instance_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        id: uuid::Uuid,
    ) -> Result<Option<cqrs_es_flow::store::WorkflowRecord>, cqrs_es_flow::FlowError> {
        crate::control::lock_instance(conn, id).await
    }

    /// Check replay after locking the target, before validating a stale revision.
    pub async fn operation_applied_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        action: &cqrs_es_flow::store::OperatorAction,
    ) -> Result<bool, cqrs_es_flow::FlowError> {
        crate::control::applied(conn, action).await
    }

    /// Execute an operation without committing; the caller owns commit and rollback.
    pub async fn operate_in_transaction(
        &self,
        conn: &mut sqlx::PgConnection,
        action: cqrs_es_flow::store::OperatorAction,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<cqrs_es_flow::store::OperationOutcome, cqrs_es_flow::FlowError> {
        crate::control::operate_in_transaction(self, conn, action, now).await
    }

    /// A store over `pool`. Run [`crate::migrate`] and [`crate::install_capture`] first.
    pub fn new(pool: PgPool) -> Self {
        Self::with_options(pool, PgFlowStoreOptions::default())
    }

    /// A store with explicit options.
    pub fn with_options(pool: PgPool, options: PgFlowStoreOptions) -> Self {
        Self {
            pool,
            options,
            shared: Arc::default(),
        }
    }

    /// The pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

impl FlowStore for PgFlowStore {
    fn begin_subscription<'a>(
        &'a self,
        name: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn SubscriptionTx>>, FlowError>> {
        Box::pin(subscription::begin(self, name, now, None, None))
    }

    fn begin_projection<'a>(
        &'a self,
        name: &'a str,
        now: DateTime<Utc>,
        routing: &'a cqrs_es_flow::store::ProjectionRouting,
    ) -> BoxFuture<'a, Result<Option<Box<dyn SubscriptionTx>>, FlowError>> {
        Box::pin(subscription::begin(self, name, now, Some(routing), None))
    }

    fn begin_partition<'a>(
        &'a self,
        name: &'a str,
        now: DateTime<Utc>,
        routing: &'a cqrs_es_flow::store::ProjectionRouting,
        partition: i32,
    ) -> BoxFuture<'a, Result<Option<Box<dyn SubscriptionTx>>, FlowError>> {
        Box::pin(subscription::begin(
            self,
            name,
            now,
            Some(routing),
            Some(partition),
        ))
    }

    fn record_projection_failure<'a>(
        &'a self,
        name: &'a str,
        routing: &'a cqrs_es_flow::store::ProjectionRouting,
        partition: i32,
        at: LogPosition,
        failure: SubscriptionFailure<'a>,
    ) -> BoxFuture<'a, Result<FailureOutcome, FlowError>> {
        Box::pin(subscription::record_failure(
            self,
            name,
            at,
            failure,
            Some((routing, partition)),
        ))
    }

    fn wait_for_log(&self, max: Duration) -> BoxFuture<'_, ()> {
        Box::pin(subscription::wait_for_log(self, max))
    }

    fn record_subscription_failure<'a>(
        &'a self,
        name: &'a str,
        at: LogPosition,
        failure: SubscriptionFailure<'a>,
    ) -> BoxFuture<'a, Result<FailureOutcome, FlowError>> {
        Box::pin(subscription::record_failure(self, name, at, failure, None))
    }

    fn subscription<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SubscriptionInfo>, FlowError>> {
        Box::pin(subscription::info(self, name))
    }

    fn latest_position<'a>(
        &'a self,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<LogPosition>, FlowError>> {
        Box::pin(subscription::latest_position(
            self,
            aggregate_type,
            aggregate_id,
        ))
    }

    fn write_position<'a>(
        &'a self,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        write_id: Uuid,
    ) -> BoxFuture<'a, Result<Option<LogPosition>, FlowError>> {
        Box::pin(subscription::write_position(
            self,
            aggregate_type,
            aggregate_id,
            write_id,
        ))
    }

    fn resume_subscription<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), FlowError>> {
        Box::pin(subscription::resume(self, name))
    }

    fn claim_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
        lease: Duration,
        routes: &'a DueRoutes,
    ) -> BoxFuture<'a, Result<Vec<DueItem>, FlowError>> {
        Box::pin(queue::claim_due(self, now, limit, lease, routes))
    }

    fn finish_step(
        &self,
        claim: Claim,
        record: StepRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>> {
        Box::pin(queue::finish_step(self, claim, record, now))
    }

    fn finish_delivery(
        &self,
        claim: Claim,
        record: DeliveryRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>> {
        Box::pin(queue::finish_delivery(self, claim, record, now))
    }

    fn instance(&self, id: Uuid) -> BoxFuture<'_, Result<Option<WorkflowRecord>, FlowError>> {
        Box::pin(control::instance(self, id))
    }

    fn deadline(&self, id: Uuid) -> BoxFuture<'_, Result<Option<DeadlineRecord>, FlowError>> {
        Box::pin(control::deadline(self, id))
    }

    fn operate(
        &self,
        action: OperatorAction,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<OperationOutcome, FlowError>> {
        Box::pin(control::operate(self, action, now))
    }

    fn history(
        &self,
        subject: Uuid,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<HistoryEntry>, FlowError>> {
        Box::pin(control::history(self, subject, limit))
    }

    fn list_instances<'a>(
        &'a self,
        filter: &'a InstanceFilter,
    ) -> BoxFuture<'a, Result<InstancePage, FlowError>> {
        Box::pin(query::list_instances(self, filter))
    }

    fn instance_view<'a>(
        &'a self,
        id: Uuid,
        options: &'a InstanceViewOptions,
    ) -> BoxFuture<'a, Result<Option<InstanceView>, FlowError>> {
        Box::pin(query::instance_view(self, id, options))
    }

    fn instance_summary<'a>(
        &'a self,
        workflow: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<InstanceCounts>, FlowError>> {
        Box::pin(query::instance_summary(self, workflow))
    }
}
