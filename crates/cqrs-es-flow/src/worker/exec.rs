//! The execution engine behind [`Worker::run`] and [`Worker::run_once`].

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::stream::StreamExt;
use futures::{FutureExt, stream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
// Keep tracing macro paths fully qualified so emitted fields remain easy to audit.
use tracing::Instrument;

use super::{TickLoop, TickOutcome, TickReport, WAITS_SUBSCRIPTION, Worker, metric};
use crate::deadline::Outcome;
use crate::error::{DeliveryError, FlowError, StepError};
use crate::event_handler::DynEventHandler;
use crate::log::LogPosition;
use crate::retry::RetryPolicy;
use crate::store::{
    Claim, DeadlineRecord, DeliveredOutcome, DeliveryRecord, DueItem, FailureOutcome, StepRecord,
    SubscriptionFailure, SubscriptionTx, WorkflowRecord,
};
use crate::workflow::{StepCtx, Wake};

/// The most due items one `run_once` runs before giving up (guards against `go` loops).
const RUN_ONCE_MAX_ITEMS: usize = 10_000;

/// Backoff policy for items the worker cannot route (unknown workflow or deadline kind).
const UNROUTABLE_RETRY: RetryPolicy = RetryPolicy {
    max_attempts: u32::MAX,
    base: Duration::from_secs(5),
    cap: Duration::from_secs(300),
    jitter: 0.2,
};

/// One subscription: a registered handler, or the built-in wait matcher.
#[derive(Clone)]
struct Subscription {
    name: &'static str,
    handler: Option<Arc<dyn DynEventHandler>>,
    partition: i32,
}

impl Subscription {
    fn routing(&self) -> Option<&crate::store::ProjectionRouting> {
        self.handler.as_ref().and_then(|h| h.projection_routing())
    }

    fn gauge(&self, key: &'static str) -> metrics::Gauge {
        if self.count() > 1 {
            metrics::gauge!(key,"subscription"=>self.name,"partition"=>self.partition.to_string())
        } else {
            metrics::gauge!(key,"subscription"=>self.name)
        }
    }

    fn count(&self) -> i32 {
        self.routing().map_or(1, |r| r.count)
    }

    async fn record_failure(
        &self,
        store: &dyn crate::store::FlowStore,
        at: LogPosition,
        failure: SubscriptionFailure<'_>,
    ) -> Result<FailureOutcome, FlowError> {
        match self.routing() {
            Some(r) if r.count > 1 => {
                store
                    .record_partition_failure(self.name, r.generation, self.partition, at, failure)
                    .await
            }
            _ => {
                store
                    .record_subscription_failure(self.name, at, failure)
                    .await
            }
        }
    }
}

// Balance the gauge even when the enclosing batch future is cancelled.
struct HandlerCall {
    active: metrics::Gauge,
    duration: metrics::Histogram,
    start: tokio::time::Instant,
}

impl HandlerCall {
    fn start(name: &'static str) -> Self {
        let active = metrics::gauge!(metric::HANDLER_ACTIVE, "subscription" => name);
        active.increment(1.0);
        Self {
            active,
            duration: metrics::histogram!(metric::HANDLER_DURATION, "subscription" => name),
            start: tokio::time::Instant::now(),
        }
    }
}

impl Drop for HandlerCall {
    fn drop(&mut self) {
        self.active.decrement(1.0);
        self.duration.record(self.start.elapsed().as_secs_f64());
    }
}

#[derive(Debug, PartialEq, Eq)]
enum BatchKind {
    /// Nothing after the checkpoint.
    Idle,
    /// Parked, locked by another consumer, or waiting for `retry_at`.
    Blocked,
    /// A batch was committed.
    Progress { full: bool },
    /// A handler failed; earlier events were committed, the failure was recorded.
    Failed { parked: bool },
}

struct BatchOutcome {
    kind: BatchKind,
    /// Events handled and committed by a registered handler.
    handled: usize,
}

/// What `handle_events` got through.
struct Handled {
    /// Events a registered handler handled.
    handled: usize,
    /// Events processed from the start of the batch (matching or not); the checkpoint advances
    /// past the last of them. Fewer than the batch when the budget ran out.
    consumed: usize,
}

/// The event that failed a batch.
struct EventFailure {
    /// Index of the failing event in the batch.
    index: usize,
    error: String,
    /// The call was cut off mid-flight (timeout, or a panic unwound it): its future was
    /// dropped, which does not stop a statement the backend may still be running.
    stalled: bool,
}

impl EventFailure {
    fn new(index: usize, error: String) -> Self {
        Self {
            index,
            error,
            stalled: false,
        }
    }

    /// A panic in user code (`what` names the unit: the handler, the wait matcher, the
    /// filter). The payload is dropped unread: it may hold sensitive data.
    fn panicked(index: usize, what: &str) -> Self {
        Self {
            index,
            error: format!("{what} panicked"),
            stalled: true,
        }
    }
}

enum Guarded<T> {
    Done(T),
    TimedOut,
    Panicked,
}

/// Runs `fut` with a timeout and catches panics. The panic payload is dropped unread: it may
/// hold sensitive data.
async fn guarded<T>(limit: Duration, fut: impl Future<Output = T>) -> Guarded<T> {
    match tokio::time::timeout(limit, AssertUnwindSafe(fut).catch_unwind()).await {
        Err(_elapsed) => Guarded::TimedOut,
        Ok(Err(_payload)) => Guarded::Panicked,
        Ok(Ok(value)) => Guarded::Done(value),
    }
}

fn add(now: DateTime<Utc>, by: Duration) -> DateTime<Utc> {
    chrono::Duration::from_std(by)
        .ok()
        .and_then(|d| now.checked_add_signed(d))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn lateness_secs(now: DateTime<Utc>, due: Option<DateTime<Utc>>) -> Option<f64> {
    let late = now - due?;
    late.to_std().ok().map(|d| d.as_secs_f64())
}

fn step_outcome(record: &StepRecord) -> &'static str {
    match record {
        StepRecord::Advanced { .. } => "advanced",
        StepRecord::Completed => "completed",
        StepRecord::Failed { .. } => "failed",
        StepRecord::Retry { .. } => "retry",
    }
}

fn delivery_outcome(record: &DeliveryRecord) -> &'static str {
    match record {
        DeliveryRecord::Delivered {
            outcome: DeliveredOutcome::Applied,
            ..
        } => "applied",
        DeliveryRecord::Delivered {
            outcome: DeliveredOutcome::Stale,
            ..
        } => "stale",
        DeliveryRecord::Rescheduled { .. } => "rescheduled",
        DeliveryRecord::Retry { .. } => "retry",
        DeliveryRecord::Failed { .. } => "failed",
    }
}

/// Which pass of `Worker::process_batch` is running, and so which checkpoint it may commit.
enum Pass {
    /// Normal processing: read up to the batch size and commit the events the handler accepted
    /// (all of them, or the prefix that fit in the batch budget). The outcome is progress.
    Normal,
    /// Recovering from a failure: a pass failed on an event `remaining` events after the
    /// checkpoint and rolled back. Replay just those events and commit them, so the checkpoint
    /// ends right before the failing event; then record `error` there. Nothing after the
    /// failing event is read.
    Recovery {
        /// A competing worker may have committed between rollback and replay.
        expected: LogPosition,
        /// Events between the checkpoint and the failing event.
        remaining: usize,
        /// The failing event's error, recorded once the replay is committed.
        error: String,
    },
}

impl Pass {
    /// How many events this pass reads.
    fn limit(&self, batch: usize) -> usize {
        match self {
            Self::Normal => batch,
            Self::Recovery { remaining, .. } => *remaining,
        }
    }
}

impl Worker {
    fn subscriptions(&self) -> Vec<Subscription> {
        let mut subs: Vec<Subscription> = self
            .inner
            .handlers
            .iter()
            .map(|r| Subscription {
                name: r.name(),
                handler: Some(Arc::clone(r)),
                partition: 0,
            })
            .collect();
        subs.push(Subscription {
            name: WAITS_SUBSCRIPTION,
            handler: None,
            partition: 0,
        });
        subs
    }

    /// One deterministic pass: drains every subscription, then runs every item due at the
    /// clock's "now", interleaving subscription drains when steps produce new log events.
    /// For tests driven by [`ManualClock`](crate::ManualClock).
    ///
    /// Fails if more than 10 000 items run in one pass (a `Next::go` loop).
    pub async fn run_once(&self) -> Result<TickReport, FlowError> {
        let mut report = TickReport::default();
        let subs = self.subscriptions();
        let mut items_run = 0usize;
        loop {
            self.drain_subscriptions(&subs, &mut report).await?;
            let cfg = &self.inner.config;
            let items = self
                .inner
                .store
                .claim_due(
                    self.inner.clock.now(),
                    cfg.due_batch.max(1),
                    cfg.lease,
                    &self.inner.routes,
                )
                .await?;
            if items.is_empty() {
                return Ok(report);
            }
            items_run += items.len();
            if items_run > RUN_ONCE_MAX_ITEMS {
                return Err(FlowError::Invalid(format!(
                    "run_once ran more than {RUN_ONCE_MAX_ITEMS} due items; \
                     a workflow is probably looping with Next::go"
                )));
            }
            let kinds: Vec<bool> = stream::iter(items)
                .map(|item| async move { self.run_item(item).await })
                .buffer_unordered(cfg.concurrency.max(1))
                .collect()
                .await;
            for is_step in kinds {
                if is_step {
                    report.steps_run += 1;
                } else {
                    report.deliveries += 1;
                }
            }
        }
    }

    async fn drain_subscriptions(
        &self,
        subs: &[Subscription],
        report: &mut TickReport,
    ) -> Result<(), FlowError> {
        loop {
            let mut progressed = false;
            for sub in subs {
                // Preserve ordered drain semantics. A hot partition yields
                // after one batch to every other partition.
                let mut current = sub.clone();
                let count = current.count();
                loop {
                    let outcome = self.process_batch(&current).await?;
                    report.events_handled += outcome.handled;
                    match outcome.kind {
                        BatchKind::Progress { .. } => {
                            progressed = true;
                            if count == 1 {
                                continue;
                            }
                        }
                        BatchKind::Failed { parked } => {
                            progressed |= outcome.handled > 0;
                            if parked && !report.parked.iter().any(|n| n == sub.name) {
                                report.parked.push(sub.name.to_owned());
                            }
                        }
                        BatchKind::Idle | BatchKind::Blocked => {}
                    }
                    current.partition += 1;
                    if current.partition >= count {
                        break;
                    }
                }
            }
            if !progressed {
                return Ok(());
            }
        }
    }

    /// Runs every subscription (plus the built-in wait matcher) and the due queue until
    /// `shutdown` is cancelled. In-flight steps finish or hit their timeout first.
    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), FlowError> {
        let mut tasks: JoinSet<()> = JoinSet::new();
        for sub in self.subscriptions() {
            let rt = self.clone();
            let token = shutdown.clone();
            tasks.spawn(async move { rt.subscription_loop(sub, token).await });
        }
        let rt = self.clone();
        let token = shutdown.clone();
        tasks.spawn(async move { rt.due_loop(token).await });

        let mut failure = None;
        while let Some(joined) = tasks.join_next().await {
            if let Err(e) = joined {
                shutdown.cancel();
                failure.get_or_insert_with(|| format!("worker task failed: {e}"));
            }
        }
        match failure {
            Some(message) => Err(FlowError::Invalid(message)),
            None => Ok(()),
        }
    }

    async fn subscription_loop(&self, mut sub: Subscription, shutdown: CancellationToken) {
        let poll = self.inner.config.poll_interval;
        let count = sub.count();
        let mut more = false;
        while !shutdown.is_cancelled() {
            let result = self.process_batch(&sub).await;
            if !shutdown.is_cancelled()
                && let Some(callback) = &self.inner.on_tick
            {
                let outcome = match &result {
                    Ok(outcome) => match outcome.kind {
                        BatchKind::Progress { .. } => TickOutcome::Progress,
                        BatchKind::Idle => TickOutcome::Idle,
                        BatchKind::Blocked => TickOutcome::Blocked,
                        BatchKind::Failed { .. } => TickOutcome::Failed,
                    },
                    Err(_) => TickOutcome::Error,
                };
                callback(TickLoop::Subscription(sub.name), outcome);
            }
            if count > 1 {
                // One in-flight batch per logical subscription per worker. Poll
                // again after a complete sweep, even if the last partition is parked.
                if let Err(e) = &result {
                    tracing::warn!(subscription=sub.name,partition=sub.partition,error=%e,"partition pass failed");
                }
                more |= matches!(
                    result,
                    Ok(BatchOutcome {
                        kind: BatchKind::Progress { full: true },
                        ..
                    })
                );
                sub.partition = (sub.partition + 1) % count;
                if sub.partition == 0 && !std::mem::take(&mut more) {
                    tokio::select! {
                        () = shutdown.cancelled() => {}
                        () = tokio::time::sleep(poll) => {}
                    }
                }
                continue;
            }
            match result {
                Ok(outcome) => {
                    if outcome.handled > 0 {
                        self.inner.due_notify.notify_one();
                    }
                    match outcome.kind {
                        BatchKind::Progress { full: true } => continue,
                        BatchKind::Progress { full: false } | BatchKind::Idle => {
                            tokio::select! {
                                () = shutdown.cancelled() => {}
                                () = self.inner.store.wait_for_log(poll) => {}
                            }
                        }
                        BatchKind::Blocked | BatchKind::Failed { .. } => {
                            tokio::select! {
                                () = shutdown.cancelled() => {}
                                () = tokio::time::sleep(poll) => {}
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(subscription = sub.name, error = %e, "subscription pass failed");
                    tokio::select! {
                        () = shutdown.cancelled() => {}
                        () = tokio::time::sleep(poll) => {}
                    }
                }
            }
        }
    }

    async fn due_loop(&self, shutdown: CancellationToken) {
        let cfg = &self.inner.config;
        let slots = cfg.concurrency.max(1);
        let permits = Arc::new(Semaphore::new(slots));
        let mut in_flight: JoinSet<()> = JoinSet::new();
        let mut tick_panic = None;
        while !shutdown.is_cancelled() {
            while let Some(joined) = in_flight.try_join_next() {
                if let Err(error) = joined {
                    // Every user call in `run_item` is guarded; a panic here is a worker or
                    // store bug. The item's lease expires and a later claim decides.
                    tracing::warn!(%error, "due item task panicked; its lease will expire");
                }
            }
            let free = permits.available_permits().min(cfg.due_batch.max(1));
            let mut claimed = 0;
            let outcome;
            if free > 0 {
                match self
                    .inner
                    .store
                    .claim_due(self.inner.clock.now(), free, cfg.lease, &self.inner.routes)
                    .await
                {
                    Ok(items) => {
                        claimed = items.len();
                        outcome = if claimed == 0 {
                            TickOutcome::Idle
                        } else {
                            TickOutcome::Progress
                        };
                        for item in items {
                            let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
                                break;
                            };
                            let rt = self.clone();
                            in_flight.spawn(async move {
                                rt.run_item(item).await;
                                drop(permit);
                                rt.inner.due_notify.notify_one();
                            });
                        }
                    }
                    Err(e) => {
                        outcome = TickOutcome::Error;
                        tracing::warn!(error = %e, "claiming due items failed");
                    }
                }
            } else {
                outcome = TickOutcome::Saturated;
            }
            if shutdown.is_cancelled() {
                break;
            }
            if let Some(callback) = &self.inner.on_tick
                && let Err(panic) = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    callback(TickLoop::DueQueue, outcome);
                }))
            {
                // Keep the JoinSet alive while the already claimed items finish.
                tick_panic = Some(panic);
                shutdown.cancel();
                break;
            }
            if claimed == 0 || permits.available_permits() == 0 {
                tokio::select! {
                    () = shutdown.cancelled() => {}
                    () = self.inner.due_notify.notified() => {}
                    () = tokio::time::sleep(cfg.poll_interval) => {}
                }
            }
        }
        // Let in-flight items finish (they are bounded by `step_timeout`).
        while let Some(joined) = in_flight.join_next().await {
            if let Err(error) = joined {
                tracing::warn!(%error, "due item task panicked while finishing");
            }
        }
        if let Some(panic) = tick_panic {
            std::panic::resume_unwind(panic);
        }
    }

    async fn process_batch(&self, sub: &Subscription) -> Result<BatchOutcome, FlowError> {
        let cfg = &self.inner.config;
        let store = &self.inner.store;
        let batch = cfg.subscription_batch.max(1);
        let mut pass = Pass::Normal;
        let mut handled_total = 0usize;
        let span = tracing::info_span!("flow.subscription_batch", subscription = sub.name);
        async {
            loop {
                let now = self.inner.clock.now();
                let open = match sub.routing() {
                    Some(routing) if routing.count > 1 => {
                        store.begin_partition(sub.name, now, routing, sub.partition)
                    }
                    Some(routing) => store.begin_projection(sub.name, now, routing),
                    None => store.begin_subscription(sub.name, now),
                };
                let Some(mut tx) = open.await? else {
                    return Ok(BatchOutcome {
                        kind: BatchKind::Blocked,
                        handled: handled_total,
                    });
                };
                if let Pass::Recovery {
                    expected,
                    ref error,
                    ..
                } = pass
                    && tx.checkpoint() != expected
                {
                    release(tx).await;
                    Self::note_stale(sub, error);
                    return Ok(BatchOutcome {
                        kind: BatchKind::Blocked,
                        handled: handled_total,
                    });
                }
                let events = match tx.read_batch(pass.limit(batch)).await {
                    Ok(events) => events,
                    Err(FlowError::OrderingViolation(message)) => {
                        // Any safe prefix was delivered by an earlier pass (or the loop turn
                        // before this one). Retrying cannot fix an ordering violation: park now.
                        let at = tx.checkpoint();
                        release(tx).await;
                        let parked = self.park_subscription(sub, at, &message).await?;
                        return Ok(BatchOutcome {
                            kind: if parked {
                                BatchKind::Failed { parked: true }
                            } else {
                                BatchKind::Blocked
                            },
                            handled: handled_total,
                        });
                    }
                    Err(e) => return Err(e),
                };
                if events.is_empty() {
                    release(tx).await;
                    sub.gauge(metric::SUBSCRIPTION_LAG).set(0.0);
                    return Ok(BatchOutcome {
                        kind: BatchKind::Idle,
                        handled: handled_total,
                    });
                }
                // The filter is user code like the handler itself: a panic is charged to the
                // first event of the batch, exactly like a failed handler call.
                let filter = match sub.handler.as_ref() {
                    None => None,
                    Some(handler) => {
                        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            handler.filter()
                        })) {
                            Ok(filter) => Some(filter),
                            Err(_payload) => {
                                let at = tx.checkpoint();
                                release(tx).await;
                                metrics::counter!(
                                    metric::HANDLER_FAILURES,
                                    "subscription" => sub.name
                                )
                                .increment(1);
                                let kind = self
                                    .fail_subscription(sub, at, "handler filter panicked")
                                    .await?;
                                return Ok(BatchOutcome {
                                    kind,
                                    handled: handled_total,
                                });
                            }
                        }
                    }
                };
                // Per-event limits and the batch budget live in `handle_events`. The transaction
                // is told the per-call limit first so a backend can bound its statements too.
                tx.limit_handler_calls(cfg.handler_timeout).await?;
                let handled = self
                    .handle_events(&mut *tx, sub, filter.as_ref(), &events)
                    .await;
                match handled {
                    Ok(done) => {
                        let last = events[done.consumed - 1].position;
                        tx.advance(last).await?;
                        tx.commit().await?;
                        handled_total += done.handled;
                        metrics::counter!(metric::EVENTS_HANDLED, "subscription" => sub.name)
                            .increment(done.handled as u64);
                        let cut = done.consumed < events.len();
                        match pass {
                            Pass::Normal => {}
                            Pass::Recovery {
                                remaining, error, ..
                            } => {
                                if cut {
                                    // The replay ran out of budget: the committed checkpoint
                                    // is `last`, and the failing event is still
                                    // `remaining - consumed` events away.
                                    pass = Pass::Recovery {
                                        expected: last,
                                        remaining: remaining.saturating_sub(done.consumed).max(1),
                                        error,
                                    };
                                    continue;
                                }
                                // Everything before the failing event is committed: `last` is
                                // the checkpoint right before it, where the failure belongs.
                                let kind = self.fail_subscription(sub, last, &error).await?;
                                return Ok(BatchOutcome {
                                    kind,
                                    handled: handled_total,
                                });
                            }
                        }
                        let full = cut || events.len() >= batch;
                        let lag = if full { events.len() as f64 } else { 0.0 };
                        sub.gauge(metric::SUBSCRIPTION_LAG).set(lag);
                        sub.gauge(metric::SUBSCRIPTION_PARKED).set(0.0);
                        return Ok(BatchOutcome {
                            kind: BatchKind::Progress { full },
                            handled: handled_total,
                        });
                    }
                    Err(failure) => {
                        // A call that timed out or panicked left its future dropped, not its
                        // statement stopped: ask the backend to cancel it, or the rollback
                        // below queues behind it and the checkpoint lock and xid stay held.
                        if failure.stalled {
                            tx.cancel_in_flight().await;
                        }
                        // Roll back, then commit the events before the failing one separately
                        // so the failure is recorded against the right event and nothing is
                        // skipped.
                        let at = tx.checkpoint();
                        release(tx).await;
                        metrics::counter!(metric::HANDLER_FAILURES, "subscription" => sub.name)
                            .increment(1);
                        let EventFailure { index, error, .. } = failure;
                        if index == 0 {
                            // The failing event is the first after the locked checkpoint `at`.
                            let kind = self.fail_subscription(sub, at, &error).await?;
                            return Ok(BatchOutcome {
                                kind,
                                handled: handled_total,
                            });
                        }
                        // Replay the `index` events before it (a failure during a replay
                        // replaces the earlier one: it is the first failing event now).
                        pass = Pass::Recovery {
                            expected: at,
                            remaining: index,
                            error,
                        };
                    }
                }
            }
        }
        .instrument(span)
        .await
    }

    /// Runs the handler over `events` inside `tx`, each call under `handler_timeout`.
    ///
    /// Stops early, after the event that used up [`WorkerConfig::batch_budget`](crate::WorkerConfig::batch_budget),
    /// unless it was the last one; [`Handled::consumed`] says how many events were processed.
    /// Always processes at least one. On failure returns the failing event's index.
    async fn handle_events(
        &self,
        tx: &mut dyn SubscriptionTx,
        sub: &Subscription,
        filter: Option<&crate::log::Filter>,
        events: &[crate::log::LogEvent],
    ) -> Result<Handled, EventFailure> {
        let cfg = &self.inner.config;
        let started = tokio::time::Instant::now();
        let mut handled = 0;
        for (index, event) in events.iter().enumerate() {
            if event.erased {
                // Tombstoned log rows keep their sequence slot for the ordering guard, but
                // have scrubbed payload/metadata and must not be delivered or decoded.
                if index + 1 < events.len() && started.elapsed() >= cfg.batch_budget {
                    return Ok(Handled {
                        handled,
                        consumed: index + 1,
                    });
                }
                continue;
            }
            if let Some(handler) = &sub.handler {
                if filter.is_none_or(|f| f.matches(event)) {
                    // No `aggregate_id` here on purpose: for several aggregates it is a
                    // subject-linked identifier (a privacy request's id *is* the subject's
                    // id), and a log line outlives even the erasure that deletes the same
                    // id from the flow tables. `tx` + `position` identify the exact log
                    // row, and `aggregate_type` + `event_type` say what it is.
                    let span = tracing::info_span!(
                        "flow.react",
                        subscription = sub.name,
                        tx = event.position.tx,
                        position = event.position.position,
                        aggregate_type = %event.aggregate_type,
                        event_type = %event.event_type,
                        correlation_id = tracing::field::Empty,
                    );
                    let correlation_id = event.metadata_str(&cfg.correlation_key);
                    if let Some(id) = correlation_id {
                        span.record("correlation_id", id);
                    }
                    let mut flow_tx = crate::tx::FlowTx::new(&mut *tx)
                        .with_event_correlation(correlation_id.map(str::to_owned));
                    let _measurement = HandlerCall::start(sub.name);
                    let call = guarded(
                        cfg.handler_timeout,
                        handler.handle(&mut flow_tx, event).instrument(span),
                    )
                    .await;
                    match call {
                        Guarded::Done(Ok(())) => handled += 1,
                        Guarded::Done(Err(e)) => {
                            return Err(EventFailure::new(index, e.to_string()));
                        }
                        Guarded::TimedOut => return Err(self.timed_out(index)),
                        Guarded::Panicked => return Err(EventFailure::panicked(index, "handler")),
                    }
                }
            } else {
                match guarded(cfg.handler_timeout, tx.wake_waits(event)).await {
                    Guarded::Done(Ok(_)) => {}
                    Guarded::Done(Err(e)) => return Err(EventFailure::new(index, e.to_string())),
                    Guarded::TimedOut => return Err(self.timed_out(index)),
                    Guarded::Panicked => {
                        return Err(EventFailure::panicked(index, "wait matcher"));
                    }
                }
            }
            if index + 1 < events.len() && started.elapsed() >= cfg.batch_budget {
                return Ok(Handled {
                    handled,
                    consumed: index + 1,
                });
            }
        }
        Ok(Handled {
            handled,
            consumed: events.len(),
        })
    }

    fn timed_out(&self, index: usize) -> EventFailure {
        EventFailure {
            index,
            error: format!(
                "handler timed out after {:?}",
                self.inner.config.handler_timeout
            ),
            stalled: true,
        }
    }

    /// Parks a subscription immediately (no retry budget), e.g. on an ordering violation.
    /// Fenced on `at`, the checkpoint the worker observed; returns whether it parked (`false`:
    /// the checkpoint had moved on).
    async fn park_subscription(
        &self,
        sub: &Subscription,
        at: LogPosition,
        error: &str,
    ) -> Result<bool, FlowError> {
        let failure = SubscriptionFailure {
            error,
            now: self.inner.clock.now(),
            policy: self.inner.config.subscription_retry,
            park_now: true,
        };
        let outcome = sub
            .record_failure(self.inner.store.as_ref(), at, failure)
            .await?;
        if outcome == FailureOutcome::Stale {
            Self::note_stale(sub, error);
            return Ok(false);
        }
        tracing::warn!(
            subscription = sub.name,
            error,
            "subscription parked: ordering violation"
        );
        metrics::counter!(metric::HANDLER_FAILURES, "subscription" => sub.name).increment(1);
        sub.gauge(metric::SUBSCRIPTION_PARKED).set(1.0);
        Ok(true)
    }

    /// Records a failed attempt on the event after checkpoint `at`. The attempt count and the
    /// parking decision are made by the store under the checkpoint lock.
    async fn fail_subscription(
        &self,
        sub: &Subscription,
        at: LogPosition,
        error: &str,
    ) -> Result<BatchKind, FlowError> {
        let failure = SubscriptionFailure {
            error,
            now: self.inner.clock.now(),
            policy: self.inner.config.subscription_retry,
            park_now: false,
        };
        let outcome = sub
            .record_failure(self.inner.store.as_ref(), at, failure)
            .await?;
        match outcome {
            FailureOutcome::Stale => {
                Self::note_stale(sub, error);
                Ok(BatchKind::Blocked)
            }
            FailureOutcome::Recorded {
                attempts, parked, ..
            } => {
                // The handler's own error text is deliberately not logged: it is arbitrary
                // application `Display` output and may carry consumer data. It is stored
                // verbatim in `flow_checkpoints.last_error` for operator diagnosis — a
                // database an operator can already query — not in the log/trace sinks,
                // whose retention this library does not control.
                tracing::warn!(
                    subscription = sub.name,
                    attempt = attempts,
                    parked,
                    "handler failed"
                );
                if parked {
                    sub.gauge(metric::SUBSCRIPTION_PARKED).set(1.0);
                }
                Ok(BatchKind::Failed { parked })
            }
        }
    }

    fn note_stale(sub: &Subscription, _error: &str) {
        // The text stays in `flow_checkpoints.last_error`, never in the log sink (see
        // `fail_subscription`).
        tracing::debug!(
            subscription = sub.name,
            "failure not recorded: another consumer moved the checkpoint on"
        );
        metrics::counter!(metric::SUBSCRIPTION_STALE_FAILURES, "subscription" => sub.name)
            .increment(1);
    }

    /// Runs one claimed item. Returns `true` for a workflow step, `false` for a deadline delivery.
    async fn run_item(&self, item: DueItem) -> bool {
        match item {
            DueItem::Workflow {
                claim,
                record,
                wake,
            } => {
                self.run_workflow(claim, record, wake).await;
                true
            }
            DueItem::Deadline { claim, record } => {
                self.run_deadline(claim, record).await;
                false
            }
        }
    }

    async fn run_workflow(&self, claim: Claim, record: WorkflowRecord, wake: Wake) {
        let cfg = &self.inner.config;
        let meta = &record.meta;
        // The instance's stored correlation id wins (it is what `StepCtx` stamps onto commands);
        // a run woken by an event falls back to that event's metadata under the configured key.
        let wake_event = match &wake {
            Wake::Event(event) => Some(event),
            _ => None,
        };
        let correlation_id = meta
            .correlation_id
            .as_deref()
            .or_else(|| wake_event.and_then(|e| e.metadata_str(&cfg.correlation_key)));
        let span = tracing::info_span!(
            "flow.step",
            saga = %meta.workflow,
            step = %meta.step,
            instance_id = %meta.id,
            attempt = claim.attempt,
            wake = wake.kind(),
            correlation_id = tracing::field::Empty,
        );
        if let Some(id) = correlation_id {
            span.record("correlation_id", id);
        }
        async {
            let started = tokio::time::Instant::now();
            let now = self.inner.clock.now();
            if let Some(late) = lateness_secs(now, meta.run_at) {
                metrics::histogram!(metric::DUE_LATENESS, "queue" => "saga").record(late);
            }
            let step_record = match self.inner.workflows.get(meta.workflow.as_str()) {
                None => {
                    tracing::warn!(saga = %meta.workflow, "no workflow registered under this name; retrying later");
                    StepRecord::Retry {
                        error: format!("workflow `{}` is not registered in this worker", meta.workflow),
                        run_at: add(now, UNROUTABLE_RETRY.backoff(claim.attempt)),
                    }
                }
                Some(workflow) => {
                    let ctx = StepCtx::new(workflow.name(), meta.id, meta.step.clone(), now)
                        .with_transition(meta.transitions)
                        .with_attempt(claim.attempt)
                        .with_correlation_id(meta.correlation_id.clone())
                        .with_correlation_key(cfg.correlation_key.clone())
                        .with_lineage(meta.parent_id, meta.root_id);
                    let policy = workflow.retry();
                    if let Some(error) = claimed_too_often(&policy, claim.attempt, "step") {
                        tracing::warn!(attempt = claim.attempt, "{error}");
                        StepRecord::Failed { error }
                    } else {
                        // Upcasting the awaited event is user code (the registered
                        // upcasters): it runs under the same guard as the step, so its panic
                        // is a retryable failure of this attempt.
                        let run = async {
                            let wake = self.upcast_wake(wake);
                            workflow
                                .run_step(&ctx, &meta.step, record.state.clone(), wake)
                                .await
                        };
                        match guarded(cfg.step_timeout, run).await {
                            Guarded::Done(Ok(step_record)) => step_record,
                            Guarded::Done(Err(StepError::Fatal { message })) => {
                                StepRecord::Failed { error: message }
                            }
                            Guarded::Done(Err(StepError::Transient {
                                message,
                                retry_after,
                            })) => self.step_retry(message, retry_after, policy, claim.attempt),
                            Guarded::TimedOut => self.step_retry(
                                format!("step timed out after {:?}", cfg.step_timeout),
                                None,
                                policy,
                                claim.attempt,
                            ),
                            Guarded::Panicked => {
                                self.step_retry("step panicked".to_owned(), None, policy, claim.attempt)
                            }
                        }
                    }
                }
            };
            let outcome = step_outcome(&step_record);
            metrics::counter!(
                metric::STEPS,
                "saga" => meta.workflow.clone(),
                "step" => meta.step.clone(),
                "outcome" => outcome,
            )
            .increment(1);
            metrics::histogram!(
                metric::STEP_DURATION,
                "saga" => meta.workflow.clone(),
                "step" => meta.step.clone(),
            )
            .record(started.elapsed().as_secs_f64());
            match self
                .inner
                .store
                .finish_step(claim, step_record, self.inner.clock.now())
                .await
            {
                Ok(()) => tracing::debug!(outcome, "step finished"),
                Err(FlowError::ClaimLost) => tracing::debug!("claim lost before the step result was stored"),
                Err(e) => {
                    tracing::warn!(error = %e, "storing the step result failed; the lease will expire")
                }
            }
        }
        .instrument(span)
        .await;
    }

    /// Applies the configured upcasters to an awaited event's payload.
    fn upcast_wake(&self, wake: Wake) -> Wake {
        let Wake::Event(mut event) = wake else {
            return wake;
        };
        if self.inner.upcasters.is_empty() {
            return Wake::Event(event);
        }
        let upcast = crate::log::upcast(event.to_serialized(), &self.inner.upcasters);
        event.event_type = upcast.event_type;
        event.event_version = upcast.event_version;
        event.payload = upcast.payload;
        event.metadata = upcast.metadata;
        Wake::Event(event)
    }

    fn step_retry(
        &self,
        message: String,
        retry_after: Option<Duration>,
        policy: RetryPolicy,
        attempt: u32,
    ) -> StepRecord {
        if policy.exhausted(attempt) {
            StepRecord::Failed { error: message }
        } else {
            let delay = retry_after.unwrap_or_else(|| policy.backoff(attempt));
            StepRecord::Retry {
                error: message,
                run_at: add(self.inner.clock.now(), delay),
            }
        }
    }

    async fn run_deadline(&self, claim: Claim, record: DeadlineRecord) {
        let cfg = &self.inner.config;
        let span = tracing::info_span!(
            "flow.deadline",
            kind = %record.key.kind,
            id = %record.id,
            generation = record.generation,
            attempt = claim.attempt,
            correlation_id = tracing::field::Empty,
        );
        // The deadline's own payload is the only place a correlation id can come from; when it
        // does not carry the key (as a string, at the top level) the field stays empty.
        if let Some(id) = record
            .payload
            .get(cfg.correlation_key.as_str())
            .and_then(serde_json::Value::as_str)
        {
            span.record("correlation_id", id);
        }
        async {
            let now = self.inner.clock.now();
            if let Some(late) = lateness_secs(now, Some(record.due_at)) {
                metrics::histogram!(metric::DUE_LATENESS, "queue" => "deadline").record(late);
            }
            let generation = record.generation;
            let delivery = match self.inner.owners.get(record.key.kind.as_str()) {
                None => {
                    tracing::warn!(kind = %record.key.kind, "no deadline owner registered for this kind; retrying later");
                    DeliveryRecord::Retry {
                        generation,
                        error: format!(
                            "no owner registered for deadline kind `{}`",
                            record.key.kind
                        ),
                        run_at: add(now, UNROUTABLE_RETRY.backoff(claim.attempt)),
                    }
                }
                Some(owner) => {
                    let policy = owner.retry();
                    if let Some(error) = claimed_too_often(&policy, claim.attempt, "delivery") {
                        tracing::warn!(attempt = claim.attempt, "{error}");
                        return self
                            .finish_delivery(
                                claim,
                                record.key.kind.clone(),
                                DeliveryRecord::Failed { generation, error },
                            )
                            .await;
                    }
                    let run = owner.deliver(&record, now, claim.attempt);
                    let failure = match guarded(cfg.step_timeout, run).await {
                        Guarded::Done(Ok(Outcome::Reschedule(due_at))) => {
                            return self
                                .finish_delivery(
                                    claim,
                                    record.key.kind.clone(),
                                    DeliveryRecord::Rescheduled { generation, due_at },
                                )
                                .await;
                        }
                        Guarded::Done(Ok(outcome)) => {
                            let delivered = DeliveredOutcome::from_outcome(outcome);
                            let Some(outcome) = delivered else {
                                return;
                            };
                            return self
                                .finish_delivery(
                                    claim,
                                    record.key.kind.clone(),
                                    DeliveryRecord::Delivered { generation, outcome },
                                )
                                .await;
                        }
                        Guarded::Done(Err(DeliveryError::Fatal(error))) => {
                            return self
                                .finish_delivery(claim, record.key.kind.clone(), DeliveryRecord::Failed { generation, error })
                                .await;
                        }
                        Guarded::Done(Err(DeliveryError::Transient(message))) => message,
                        Guarded::TimedOut => {
                            format!("delivery timed out after {:?}", cfg.step_timeout)
                        }
                        Guarded::Panicked => "delivery panicked".to_owned(),
                    };
                    if policy.exhausted(claim.attempt) {
                        DeliveryRecord::Failed {
                            generation,
                            error: failure,
                        }
                    } else {
                        DeliveryRecord::Retry {
                            generation,
                            error: failure,
                            run_at: add(
                                self.inner.clock.now(),
                                policy.backoff(claim.attempt),
                            ),
                        }
                    }
                }
            };
            self.finish_delivery(claim, record.key.kind.clone(), delivery).await;
        }
        .instrument(span)
        .await;
    }

    async fn finish_delivery(&self, claim: Claim, kind: String, delivery: DeliveryRecord) {
        let outcome = delivery_outcome(&delivery);
        metrics::counter!(metric::DELIVERIES, "kind" => kind, "outcome" => outcome).increment(1);
        match self
            .inner
            .store
            .finish_delivery(claim, delivery, self.inner.clock.now())
            .await
        {
            Ok(()) => tracing::debug!(outcome, "delivery finished"),
            Err(FlowError::ClaimLost) => {
                tracing::debug!("claim lost before the delivery result was stored");
            }
            Err(e) => {
                tracing::warn!(error = %e, "storing the delivery result failed; the lease will expire")
            }
        }
    }
}

/// A claim bumps `attempts`, but the retry policy is only consulted when an attempt reports back.
/// An attempt that never does (the process aborted, was killed, or the lease expired each time)
/// would be reclaimed forever. A claim numbered past the policy's budget means the earlier
/// attempts were claimed and never finished: fail without running. Attempt `max_attempts` itself
/// is the last legitimate one and still runs (a budget of 0 is treated as 1, as `exhausted` does).
fn claimed_too_often(policy: &RetryPolicy, attempt: u32, what: &str) -> Option<String> {
    let allowed = policy.max_attempts.max(1);
    (attempt > allowed).then(|| {
        format!(
            "{what} claimed {attempt} times without finishing (lost leases or crashes); \
             the retry policy allows {allowed} attempts"
        )
    })
}

/// Rolls back an abandoned subscription batch so its checkpoint lock is normally free on return.
///
/// Bounded: after a handler timeout the connection may still be busy with the cancelled query,
/// and a rollback would wait for it. Past the bound the rollback is abandoned (the backend
/// finishes it in the background, as on drop). A failed rollback is only logged.
async fn release(tx: Box<dyn SubscriptionTx>) {
    const BOUND: Duration = Duration::from_secs(5);
    match tokio::time::timeout(BOUND, tx.rollback()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::debug!(%error, "rollback of an abandoned subscription batch failed");
        }
        Err(_elapsed) => {
            tracing::debug!("rollback of an abandoned subscription batch is still running");
        }
    }
}
