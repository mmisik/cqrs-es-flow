//! Optional supervision. Store and transport implementations belong to the caller.
mod health;
use cqrs_es_flow::{
    FlowError, RetryPolicy,
    messaging::{recoverable::*, *},
};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
pub use health::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// Worker heartbeat.
pub type Progress = Arc<dyn Fn() + Send + Sync>;
pub use cqrs_es_flow::messaging::observation::*;

const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const RETENTION_INTERVAL: Duration = Duration::from_secs(86_400);
const RETENTION_HEARTBEAT: Duration = Duration::from_secs(60);
const RETENTION_BATCH: u32 = 1000;

/// Maintain one instance per store and observer.
#[derive(Default)]
pub struct Samples(BTreeSet<Gauge>);

impl Samples {
    /// A failed refresh never clears a previous alert.
    pub async fn refresh(
        &mut self,
        store: &impl CommandStore,
        observer: &(impl Observe + ?Sized),
    ) -> Result<(), BoxError> {
        let gauges = store.counts().await?;
        self.record(gauges, observer);
        Ok(())
    }

    /// Apply one complete sample, including empty sets.
    pub fn record(&mut self, gauges: Gauges, observer: &(impl Observe + ?Sized)) {
        let mut next = BTreeSet::new();
        let mut emit = |key: Gauge, value: f64| {
            observer.event(Event::Gauge(&key, value));
            next.insert(key);
        };
        for entry in gauges.states {
            emit(Gauge::State(entry.kind, entry.state), entry.count as f64);
        }
        for (kind, count) in gauges.poisoned {
            emit(Gauge::Poisoned(kind), count as f64);
        }
        for (kind, age) in gauges.oldest_pending {
            emit(Gauge::Pending(kind), age.as_secs_f64());
        }
        emit(Gauge::Expired, gauges.expired_leases as f64);
        for key in self.0.difference(&next) {
            observer.event(Event::Gauge(key, 0.0));
        }
        self.0 = next;
    }
}

type Job =
    Box<dyn FnOnce(CancellationToken, Progress) -> BoxFuture<'static, Result<(), BoxError>> + Send>;

struct Task {
    name: String,
    group: Option<String>,
    route: Option<&'static str>,
    check: BoxFuture<'static, Result<(), BoxError>>,
    run: Job,
}

/// Register all checks before the first worker is polled.
pub struct Workers {
    tasks: Vec<Task>,
    shutdown_timeout: Duration,
}

impl Default for Workers {
    fn default() -> Self {
        Self {
            tasks: Vec::new(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
        }
    }
}

impl Workers {
    /// Override the grace period granted to cancelled workers before marking them failed.
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Add a delivery loop using the command's static route. The factory can bind
    /// the transport, publisher and store without introducing adapter dependencies.
    pub fn command<P, H, A, F>(
        &mut self,
        name: &str,
        group: Option<&str>,
        executor: Executor<P, H, A>,
        check: impl Future<Output = Result<(), BoxError>> + Send + 'static,
        run: impl FnOnce(Executor<P, H, A>, CancellationToken, Progress) -> F + Send + 'static,
    ) where
        P: Protocol + 'static,
        H: CommandHandler<Message = P::Message, Response = P::Response>,
        A: Admission<P::Message> + 'static,
        F: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        let valid = executor.valid();
        self.tasks.push(Task {
            name: name.into(),
            group: group.map(String::from),
            route: Some(P::ROUTE),
            check: Box::pin(async move {
                if !valid {
                    return Err("invalid command registration".into());
                }
                check.await
            }),
            run: Box::new(move |token, progress| Box::pin(run(executor, token, progress))),
        });
    }

    /// Register a relay, sweep, mapping worker or application-owned side task.
    pub fn task<F: Future<Output = Result<(), BoxError>> + Send + 'static>(
        &mut self,
        name: &str,
        group: Option<&str>,
        check: impl Future<Output = Result<(), BoxError>> + Send + 'static,
        run: impl FnOnce(CancellationToken, Progress) -> F + Send + 'static,
    ) {
        self.tasks.push(Task {
            name: name.into(),
            group: group.map(String::from),
            route: None,
            check: Box::pin(check),
            run: Box::new(move |token, progress| Box::pin(run(token, progress))),
        });
    }

    /// Validate all registrations, then preflight each check before starting any worker.
    /// `make_progress` is called once per started worker with that worker's name.
    /// A failed worker cancels its group while independent workers keep running until shutdown.
    /// Dropping this future drops all owned jobs.
    pub async fn run(
        self,
        stop: CancellationToken,
        mut make_progress: impl FnMut(&str) -> Progress,
        observer: &(impl Observe + ?Sized),
    ) -> Result<(), BoxError> {
        {
            let mut names = BTreeSet::new();
            let mut routes = BTreeSet::new();
            for task in &self.tasks {
                if task.name.trim().is_empty() {
                    return Err("empty worker name".into());
                }
                if !names.insert(task.name.as_str()) {
                    return Err(format!("duplicate worker name '{}'", task.name).into());
                }
                if task
                    .group
                    .as_deref()
                    .is_some_and(|group| group.trim().is_empty())
                {
                    return Err(format!("empty group name for worker '{}'", task.name).into());
                }
                if let Some(route) = task.route
                    && !routes.insert(route)
                {
                    return Err(format!("duplicate command route '{route}'").into());
                }
            }
        }

        let mut groups = BTreeMap::new();
        let mut jobs = Vec::with_capacity(self.tasks.len());
        for task in self.tasks {
            let name = task.name;
            task.check
                .await
                .map_err(|error| format!("worker '{name}' verification failed: {error}"))?;
            let token = task.group.map_or_else(
                || stop.child_token(),
                |group| {
                    groups
                        .entry(group)
                        .or_insert_with(|| stop.child_token())
                        .clone()
                },
            );
            jobs.push((name, token, task.run));
        }

        let shutdown_timeout = self.shutdown_timeout;
        let mut active = FuturesUnordered::new();
        for (name, token, run) in jobs {
            let progress = make_progress(&name);
            active.push(async move {
                let worker_future =
                    AssertUnwindSafe(async { run(token.clone(), progress).await }).catch_unwind();
                tokio::pin!(worker_future);
                let failed = tokio::select! {
                    outcome = &mut worker_future => {
                        !token.is_cancelled() || !matches!(outcome, Ok(Ok(())))
                    }
                    () = token.cancelled() => {
                        !matches!(
                            tokio::time::timeout(shutdown_timeout, worker_future).await,
                            Ok(Ok(Ok(())))
                        )
                    }
                };
                if failed {
                    token.cancel();
                }
                (name, failed)
            });
        }

        let mut failed_workers = Vec::new();
        while let Some((name, failed)) = active.next().await {
            if failed {
                observer.event(Event::Failed(&name));
                failed_workers.push(name);
            }
        }
        if failed_workers.is_empty() {
            Ok(())
        } else {
            failed_workers.sort();
            Err(format!("workers failed: {}", failed_workers.join(", ")).into())
        }
    }
}

/// Shared loop settings. Retention requires explicit opt-in via a separate job.
pub struct Settings {
    /// Outbox lease.
    pub lease: Duration,
    /// Relay idle poll.
    pub poll: Duration,
    /// Publication retry delay only, unlimited attempts.
    pub retry: RetryPolicy,
    /// Sweep interval.
    pub sweep: Duration,
    /// Results per batch.
    pub batch: u32,
}

impl Default for Settings {
    fn default() -> Self {
        let secs = Duration::from_secs;
        Self {
            lease: secs(60),
            poll: secs(1),
            retry: RetryPolicy::default()
                .with_base(secs(1))
                .with_cap(secs(300))
                .with_max_attempts(u32::MAX),
            sweep: secs(5),
            batch: 128,
        }
    }
}

impl Settings {
    /// Publish at most `limit` ready facts. Continue past `ClaimLost`, stop when idle.
    pub async fn drain(
        &self,
        store: &impl Relay,
        sink: &impl Publisher,
        registry: &impl Registry,
        limit: usize,
        observer: &(impl Observe + ?Sized),
    ) -> Result<usize, BoxError> {
        let mut published = 0;
        for _ in 0..limit {
            match publish_one_observed(store, sink, registry, self.lease, &self.retry, observer)
                .await
            {
                Ok(PublishOutcome::Published) => {
                    published += 1;
                    observer.event(Event::Published);
                }
                Ok(PublishOutcome::Idle) => break,
                Ok(PublishOutcome::Retry(_))
                | Ok(PublishOutcome::Invalid)
                | Err(FlowError::ClaimLost) => {}
                Err(_) => return Err("relay storage failure".into()),
            }
        }
        Ok(published)
    }

    /// Share a relay across all mappings using the same registry.
    /// Continues immediately after published, retry, invalid, or claim-lost outcomes,
    /// and sleeps `poll` when idle or after a transient storage failure.
    pub async fn relay(
        &self,
        store: &impl Relay,
        sink: &impl Publisher,
        registry: &impl Registry,
        stop: CancellationToken,
        progress: Progress,
        observer: &(impl Observe + ?Sized),
    ) -> Result<(), BoxError> {
        while !stop.is_cancelled() {
            progress();
            match publish_one_observed(store, sink, registry, self.lease, &self.retry, observer)
                .await
            {
                Ok(PublishOutcome::Idle) => {
                    if !sleep_or_stop(&stop, self.poll).await {
                        break;
                    }
                }
                Ok(PublishOutcome::Published) => {
                    observer.event(Event::Published);
                }
                Ok(PublishOutcome::Retry(_))
                | Ok(PublishOutcome::Invalid)
                | Err(FlowError::ClaimLost) => {}
                Err(_) => {
                    if !sleep_or_stop(&stop, self.poll).await {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// Republish unconfirmed answers and refresh gauges.
    /// Transient sweep or gauge-read errors are retried on the next `sweep` interval.
    pub async fn results(
        &self,
        store: &impl CommandStore,
        sink: &impl Publisher,
        stop: CancellationToken,
        progress: Progress,
        observer: &(impl Observe + ?Sized),
    ) -> Result<(), BoxError> {
        let mut samples = Samples::default();
        while !stop.is_cancelled() {
            progress();
            if let Ok(swept) = sweep(store, sink, self.batch).await {
                observer.event(Event::Swept(swept));
            }
            let _ = samples.refresh(store, observer).await;
            if !sleep_or_stop(&stop, self.sweep).await {
                break;
            }
        }
        Ok(())
    }
}

async fn sleep_or_stop(stop: &CancellationToken, duration: Duration) -> bool {
    if stop.is_cancelled() {
        return false;
    }
    tokio::select! {
        () = stop.cancelled() => false,
        () = tokio::time::sleep(duration) => true,
    }
}

async fn sleep_with_progress(
    stop: &CancellationToken,
    progress: &Progress,
    total: Duration,
    heartbeat: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + total;
    loop {
        let now = tokio::time::Instant::now();
        let Some(remaining) = deadline.checked_duration_since(now) else {
            return true;
        };
        if remaining.is_zero() {
            return true;
        }
        let step = if heartbeat.is_zero() {
            remaining
        } else {
            remaining.min(heartbeat)
        };
        if !sleep_or_stop(stop, step).await {
            return false;
        }
        if step < remaining {
            progress();
        }
    }
}

async fn retention_every<F: Future<Output = Result<u64, BoxError>>>(
    stop: CancellationToken,
    progress: Progress,
    interval: Duration,
    heartbeat: Duration,
    purge: impl Fn(u32) -> F,
) -> Result<(), BoxError> {
    progress();
    while sleep_with_progress(&stop, &progress, interval, heartbeat).await {
        loop {
            progress();
            if stop.is_cancelled() {
                return Ok(());
            }
            match purge(RETENTION_BATCH).await {
                Ok(deleted) if deleted < u64::from(RETENTION_BATCH) => break,
                Ok(_) => {}
                Err(_) => break,
            }
        }
    }
    Ok(())
}

/// Optional daily cleanup. The supplied store operation must only remove published rows.
/// Reports progress on startup and periodically while waiting between daily runs,
/// and retries transient purge failures on the next daily cycle.
pub async fn retention<F: Future<Output = Result<u64, BoxError>>>(
    stop: CancellationToken,
    progress: Progress,
    purge: impl Fn(u32) -> F,
) -> Result<(), BoxError> {
    retention_every(
        stop,
        progress,
        RETENTION_INTERVAL,
        RETENTION_HEARTBEAT,
        purge,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        },
    };
    use uuid::Uuid;

    #[derive(Default)]
    struct EventRecorder {
        gauges: Mutex<BTreeMap<Gauge, f64>>,
        published: AtomicUsize,
        publish_failed: AtomicUsize,
        claim_lost: AtomicUsize,
        swept: Mutex<Vec<usize>>,
        failed_workers: Mutex<Vec<String>>,
    }

    impl Observe for EventRecorder {
        fn event(&self, event: Event<'_>) {
            match event {
                Event::Gauge(key, value) => {
                    self.gauges
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .insert(key.clone(), value);
                }
                Event::Published => {
                    self.published.fetch_add(1, SeqCst);
                }
                Event::PublishFailed => {
                    self.publish_failed.fetch_add(1, SeqCst);
                }
                Event::ClaimLost => {
                    self.claim_lost.fetch_add(1, SeqCst);
                }
                Event::Swept(count) => {
                    self.swept
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(count);
                }
                Event::Failed(name) => {
                    self.failed_workers
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .push(name.to_owned());
                }
                Event::Decision(_, _) | Event::TransientFailure(_, _) => {}
            }
        }
    }

    struct AcceptAll;
    impl Registry for AcceptAll {
        fn accepts(&self, _: &Envelope) -> bool {
            true
        }
    }

    struct MockRelay {
        claims: Mutex<VecDeque<Result<Option<Publication>, FlowError>>>,
        finish_results: Mutex<VecDeque<Result<(), FlowError>>>,
    }

    impl MockRelay {
        fn new(
            claims: Vec<Result<Option<Publication>, FlowError>>,
            finish_results: Vec<Result<(), FlowError>>,
        ) -> Self {
            Self {
                claims: Mutex::new(claims.into()),
                finish_results: Mutex::new(finish_results.into()),
            }
        }
    }

    impl Relay for MockRelay {
        async fn claim(&self, _: Duration) -> Result<Option<Publication>, FlowError> {
            self.claims
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front()
                .unwrap_or(Ok(None))
        }

        async fn finish(&self, _: &Publication, _: Option<Duration>) -> Result<(), FlowError> {
            self.finish_results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front()
                .unwrap_or(Ok(()))
        }
    }

    struct ScriptedPublisher {
        results: Mutex<VecDeque<Result<(), BoxError>>>,
    }

    impl Publisher for ScriptedPublisher {
        async fn publish(&self, _: &str, _: Uuid, _: &[u8]) -> Result<(), BoxError> {
            self.results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front()
                .unwrap_or(Ok(()))
        }
    }

    fn valid_publication() -> Publication {
        let id = Uuid::new_v4();
        let envelope = Envelope {
            id,
            logical_id: id,
            correlation_id: id,
            source: "test".into(),
            key: "key".into(),
            kind: "TestFact".into(),
            version: 1,
            route: "test.fact".into(),
            payload: serde_json::json!({}),
            event: None,
        };
        Publication {
            message_id: id,
            logical_id: id,
            token: Uuid::new_v4(),
            attempt: 1,
            bytes: encode_checked(&AcceptAll, &envelope).unwrap_or_default(),
        }
    }

    fn invalid_publication() -> Publication {
        Publication {
            message_id: Uuid::new_v4(),
            logical_id: Uuid::new_v4(),
            token: Uuid::new_v4(),
            attempt: 1,
            bytes: b"not-json".to_vec(),
        }
    }

    #[tokio::test]
    async fn preflight_and_group_shutdown() {
        let count = Arc::new(AtomicUsize::new(0));
        for valid in [false, true] {
            let mut workers = Workers::default();
            let counter = count.clone();
            workers.task(
                "sibling",
                Some("all"),
                async { Ok(()) },
                move |token, _| async move {
                    counter.fetch_add(1, SeqCst);
                    token.cancelled().await;
                    counter.fetch_add(1, SeqCst);
                    Ok(())
                },
            );
            workers.task(
                "failure",
                Some("all"),
                async move {
                    if valid {
                        Ok(())
                    } else {
                        Err("bad registration".into())
                    }
                },
                |_, _| async { Err("failed".into()) },
            );
            let error = workers
                .run(CancellationToken::new(), |_| Arc::new(|| {}), &Metrics)
                .await
                .err()
                .map(|err| err.to_string());
            let message = error.unwrap_or_default();
            assert!(
                message.contains("failure"),
                "expected failing worker name in '{message}'"
            );
            assert_eq!(count.load(SeqCst), if valid { 2 } else { 0 });
        }
    }

    #[tokio::test]
    async fn workers_validate_all_registrations_before_checks_and_name_progress() {
        let checked = Arc::new(AtomicBool::new(false));
        let checked_clone = checked.clone();
        let mut workers = Workers::default();
        workers.task(
            "dup",
            None,
            async move {
                checked_clone.store(true, SeqCst);
                Ok(())
            },
            |_, _| async { Ok(()) },
        );
        workers.task("dup", None, async { Ok(()) }, |_, _| async { Ok(()) });
        let error = workers
            .run(CancellationToken::new(), |_| Arc::new(|| {}), &NoopObserver)
            .await
            .err()
            .map(|err| err.to_string())
            .unwrap_or_default();
        assert!(!checked.load(SeqCst));
        assert!(error.contains("dup"), "unexpected error: {error}");

        let mut empty_name = Workers::default();
        empty_name.task("   ", None, async { Ok(()) }, |_, _| async { Ok(()) });
        assert!(
            empty_name
                .run(CancellationToken::new(), |_| Arc::new(|| {}), &NoopObserver)
                .await
                .is_err()
        );

        let mut empty_group = Workers::default();
        empty_group.task("worker", Some(" "), async { Ok(()) }, |_, _| async {
            Ok(())
        });
        assert!(
            empty_group
                .run(CancellationToken::new(), |_| Arc::new(|| {}), &NoopObserver)
                .await
                .is_err()
        );

        struct DummyProtocol;
        impl Protocol for DummyProtocol {
            type Message = ();
            type Response = ();
            const ROUTE: &'static str = "dup.route";
            const RESULT_ROUTE: &'static str = "dup.result";
            const NAMESPACE: Uuid = Uuid::from_u128(1);
            fn decode(&self, _: &[u8]) -> Result<(), Invalid> {
                Ok(())
            }
            fn identity(&self, _: &()) -> Identity {
                Identity {
                    message_id: Uuid::nil(),
                    logical_id: Uuid::nil(),
                    kind: String::new(),
                    source: String::new(),
                    route: String::new(),
                    version: 1,
                    correlation_id: Uuid::nil(),
                    causation_id: None,
                    replay_id: None,
                }
            }
            fn command_bytes(&self, _: &()) -> Result<Vec<u8>, Invalid> {
                Ok(Vec::new())
            }
            fn build(&self, _: &(), _: Uuid, _: ()) -> Result<Answer, Invalid> {
                Err(Invalid)
            }
            fn readdress(&self, _: &(), _: Uuid, _: &StoredResult) -> Result<Answer, Invalid> {
                Err(Invalid)
            }
        }
        struct DummyHandler;
        impl CommandHandler for DummyHandler {
            type Message = ();
            type Response = ();
            type Code = ();
            const CODES: &'static [((), &'static str)] = &[];
            async fn business_key(&self, _: &()) -> Result<String, ()> {
                Ok(String::new())
            }
            fn ordering_key(&self, _: &()) -> String {
                String::new()
            }
            async fn recover(&self, _: &(), _: Attempt) -> Result<Option<()>, ()> {
                Ok(None)
            }
            async fn execute(&self, _: &(), _: Attempt) -> Outcome<(), ()> {
                Outcome::Done(())
            }
        }
        struct DummyAdmission;
        impl Admission<()> for DummyAdmission {
            fn authorized(&self, _: &()) -> bool {
                true
            }
            async fn writable(&self) -> bool {
                true
            }
            async fn around<T: Send>(
                &self,
                _: &(),
                _: Lease,
                run: impl Future<Output = T> + Send,
            ) -> Result<T, AdmissionError> {
                Ok(run.await)
            }
        }
        let route_checked = Arc::new(AtomicBool::new(false));
        let route_checked_clone = route_checked.clone();
        let make_executor = || Executor {
            protocol: DummyProtocol,
            handler: DummyHandler,
            admission: DummyAdmission,
            policy: Policy::default(),
        };
        let mut dup_routes = Workers::default();
        dup_routes.command(
            "cmd-one",
            None,
            make_executor(),
            async move {
                route_checked_clone.store(true, SeqCst);
                Ok(())
            },
            |_, _, _| async { Ok(()) },
        );
        dup_routes.command(
            "cmd-two",
            None,
            make_executor(),
            async { Ok(()) },
            |_, _, _| async { Ok(()) },
        );
        let route_error = dup_routes
            .run(CancellationToken::new(), |_| Arc::new(|| {}), &NoopObserver)
            .await
            .err()
            .map(|err| err.to_string())
            .unwrap_or_default();
        assert!(!route_checked.load(SeqCst));
        assert!(
            route_error.contains("dup.route"),
            "unexpected error: {route_error}"
        );

        let stop = CancellationToken::new();
        let progress_names = Arc::new(Mutex::new(Vec::new()));
        let recorded = progress_names.clone();
        let mut workers = Workers::default();
        let stop_alpha = stop.clone();
        workers.task(
            "alpha",
            None,
            async { Ok(()) },
            move |token, progress| async move {
                progress();
                stop_alpha.cancel();
                token.cancelled().await;
                Ok(())
            },
        );
        workers.task(
            "beta",
            None,
            async { Ok(()) },
            |token, progress| async move {
                progress();
                token.cancelled().await;
                Ok(())
            },
        );
        let result = workers
            .run(
                stop,
                |name| {
                    let owned = name.to_owned();
                    let recorded = recorded.clone();
                    Arc::new(move || {
                        recorded
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .push(owned.clone());
                    })
                },
                &NoopObserver,
            )
            .await;
        assert!(result.is_ok());
        let mut seen = progress_names
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        seen.sort();
        assert_eq!(seen, ["alpha", "beta"]);
    }

    #[tokio::test]
    async fn drain_skips_claim_lost_and_counts_published() {
        let store = MockRelay::new(
            vec![
                Ok(Some(valid_publication())),
                Ok(Some(valid_publication())),
                Ok(None),
            ],
            vec![Err(FlowError::ClaimLost), Ok(())],
        );
        let sink = ScriptedPublisher {
            results: Mutex::new(VecDeque::from([Ok(()), Ok(())])),
        };
        let observer = EventRecorder::default();
        let settings = Settings::default();
        let published = settings
            .drain(&store, &sink, &AcceptAll, 10, &observer)
            .await;
        assert!(matches!(published, Ok(1)));
        assert_eq!(observer.claim_lost.load(SeqCst), 1);
        assert_eq!(observer.published.load(SeqCst), 1);
    }

    #[tokio::test]
    async fn relay_advances_immediately_past_retry_invalid_and_claim_lost() {
        struct CancelOnIdleRelay {
            claims: Mutex<VecDeque<Result<Option<Publication>, FlowError>>>,
            finish_results: Mutex<VecDeque<Result<(), FlowError>>>,
            stop: CancellationToken,
        }

        impl Relay for CancelOnIdleRelay {
            async fn claim(&self, _: Duration) -> Result<Option<Publication>, FlowError> {
                let next = self
                    .claims
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .pop_front()
                    .unwrap_or(Ok(None));
                if matches!(next, Ok(None)) {
                    self.stop.cancel();
                }
                next
            }

            async fn finish(&self, _: &Publication, _: Option<Duration>) -> Result<(), FlowError> {
                self.finish_results
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .pop_front()
                    .unwrap_or(Ok(()))
            }
        }

        let stop = CancellationToken::new();
        let store = CancelOnIdleRelay {
            claims: Mutex::new(VecDeque::from([
                Ok(Some(valid_publication())),   // broker error -> Retry
                Ok(Some(invalid_publication())), // corrupt bytes -> Invalid
                Ok(Some(valid_publication())),   // finish fails -> ClaimLost
                Ok(Some(valid_publication())),   // healthy -> Published
                Ok(None),
            ])),
            finish_results: Mutex::new(VecDeque::from([
                Ok(()),
                Ok(()),
                Err(FlowError::ClaimLost),
                Ok(()),
            ])),
            stop: stop.clone(),
        };
        let sink = ScriptedPublisher {
            results: Mutex::new(VecDeque::from([Err("broker down".into()), Ok(()), Ok(())])),
        };
        let observer = EventRecorder::default();
        let settings = Settings {
            poll: Duration::from_secs(30),
            ..Settings::default()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            settings.relay(&store, &sink, &AcceptAll, stop, Arc::new(|| {}), &observer),
        )
        .await;
        assert!(matches!(result, Ok(Ok(()))));
        assert_eq!(observer.publish_failed.load(SeqCst), 1);
        assert_eq!(observer.claim_lost.load(SeqCst), 1);
        assert_eq!(observer.published.load(SeqCst), 1);
    }

    #[tokio::test]
    async fn retention_ticks_progress_before_interval_and_cancels_cleanly() {
        let stop = CancellationToken::new();
        let ticks = Arc::new(AtomicUsize::new(0));
        let purged = Arc::new(AtomicUsize::new(0));
        let ready = Arc::new(tokio::sync::Notify::new());
        let ticks_worker = ticks.clone();
        let purged_worker = purged.clone();
        let ready_worker = ready.clone();
        let stop_worker = stop.clone();

        let task = tokio::spawn(async move {
            retention_every(
                stop_worker,
                Arc::new(move || {
                    if ticks_worker.fetch_add(1, SeqCst) + 1 >= 4 {
                        ready_worker.notify_one();
                    }
                }),
                Duration::from_secs(60),
                Duration::from_millis(20),
                move |_| {
                    purged_worker.fetch_add(1, SeqCst);
                    async { Ok(0) }
                },
            )
            .await
        });

        let waited = tokio::time::timeout(Duration::from_secs(2), ready.notified()).await;
        assert!(waited.is_ok(), "retention did not heartbeat while waiting");
        assert!(ticks.load(SeqCst) >= 4);
        assert_eq!(purged.load(SeqCst), 0);

        stop.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), task).await;
        assert!(matches!(result, Ok(Ok(Ok(())))));
        assert_eq!(purged.load(SeqCst), 0);
    }

    #[test]
    fn vanished_labels_reset() {
        let observer = EventRecorder::default();
        let mut samples = Samples::default();
        samples.record(
            Gauges {
                states: vec![StateCount {
                    kind: "Job".into(),
                    state: "running".into(),
                    count: 3,
                }],
                poisoned: vec![("Job".into(), 1)],
                oldest_pending: vec![("Job".into(), Duration::from_secs(31))],
                expired_leases: 2,
            },
            &observer,
        );
        samples.record(
            Gauges {
                states: vec![],
                poisoned: vec![],
                oldest_pending: vec![],
                expired_leases: 0,
            },
            &observer,
        );
        let values = observer
            .gauges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(values.len(), 4);
        assert!(values.values().all(|value| *value == 0.0));
    }
}
