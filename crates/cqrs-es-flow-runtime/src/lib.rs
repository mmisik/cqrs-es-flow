//! Optional supervision. Store and transport implementations belong to the caller.
mod health;
use cqrs_es_flow::{
    RetryPolicy,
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
/// Maintain one instance per store and observer.
#[derive(Default)]
pub struct Samples(BTreeSet<Gauge>);
impl Samples {
    /// A failed refresh never clears a previous alert.
    pub async fn refresh(
        &mut self,
        store: &impl CommandStore,
        observer: &impl Observe,
    ) -> Result<(), BoxError> {
        let g = store.counts().await?;
        self.record(g, observer);
        Ok(())
    }
    /// Apply one complete sample, including empty sets.
    pub fn record(&mut self, g: Gauges, observer: &impl Observe) {
        let mut next = BTreeSet::new();
        let mut emit = |key: Gauge, n| {
            observer.event(Event::Gauge(&key, n));
            next.insert(key);
        };
        for r in g.states {
            emit(Gauge::State(r.kind, r.state), r.count as f64)
        }
        for (k, n) in g.poisoned {
            emit(Gauge::Poisoned(k), n as f64)
        }
        for (k, n) in g.oldest_pending {
            emit(Gauge::Pending(k), n.as_secs_f64())
        }
        emit(Gauge::Expired, g.expired_leases as f64);
        for key in self.0.difference(&next) {
            observer.event(Event::Gauge(key, 0.))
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
#[derive(Default)]
pub struct Workers(Vec<Task>);
impl Workers {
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
        self.0.push(Task {
            name: name.into(),
            group: group.map(String::from),
            route: Some(P::ROUTE),
            check: Box::pin(async move {
                if !valid {
                    return Err("invalid registration".into());
                }
                check.await
            }),
            run: Box::new(move |t, p| Box::pin(run(executor, t, p))),
        })
    }
    /// Register a relay, sweep, mapping worker or application-owned side task.
    pub fn task<F: Future<Output = Result<(), BoxError>> + Send + 'static>(
        &mut self,
        name: &str,
        group: Option<&str>,
        check: impl Future<Output = Result<(), BoxError>> + Send + 'static,
        run: impl FnOnce(CancellationToken, Progress) -> F + Send + 'static,
    ) {
        self.0.push(Task {
            name: name.into(),
            group: group.map(String::from),
            route: None,
            check: Box::pin(check),
            run: Box::new(move |t, p| Box::pin(run(t, p))),
        })
    }
    /// Preflight everything. A failed worker cancels its group. Independent workers
    /// keep running until shutdown. Dropping this future drops all owned jobs.
    pub async fn run(
        self,
        stop: CancellationToken,
        progress: Progress,
        observer: &impl Observe,
    ) -> Result<(), BoxError> {
        let mut groups = BTreeMap::new();
        let mut names = BTreeSet::new();
        let mut routes = BTreeSet::new();
        let mut jobs = Vec::new();
        for t in self.0 {
            if t.name.trim().is_empty()
                || !names.insert(t.name.clone())
                || t.group.as_ref().is_some_and(|s| s.trim().is_empty())
                || t.route.is_some_and(|r| !routes.insert(r))
            {
                return Err("duplicate or empty registration".into());
            }
            t.check.await.map_err(|_| "worker verification failed")?;
            let token = t.group.map_or_else(
                || stop.child_token(),
                |g| {
                    groups
                        .entry(g)
                        .or_insert_with(|| stop.child_token())
                        .clone()
                },
            );
            jobs.push((t.name, token, t.run));
        }
        let mut active = FuturesUnordered::new();
        for (name, token, run) in jobs {
            let progress = progress.clone();
            active.push(async move{
                let future=AssertUnwindSafe(async{run(token.clone(),progress).await}).catch_unwind();
                tokio::pin!(future);
                let failed=tokio::select!{
                    result=&mut future=>!token.is_cancelled()||!matches!(result,Ok(Ok(()))),
                    _=token.cancelled()=>!matches!(tokio::time::timeout(Duration::from_secs(30),future).await,Ok(Ok(Ok(()))))
                };
                if failed{token.cancel()}
                (name,failed)
            });
        }
        let mut failed = false;
        while let Some((name, bad)) = active.next().await {
            if bad {
                failed = true;
                observer.event(Event::Failed(&name))
            }
        }
        if failed {
            Err("worker failed".into())
        } else {
            Ok(())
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
        let s = Duration::from_secs;
        Self {
            lease: s(60),
            poll: s(1),
            retry: RetryPolicy::default()
                .with_base(s(1))
                .with_cap(s(300))
                .with_max_attempts(u32::MAX),
            sweep: s(5),
            batch: 128,
        }
    }
}
impl Settings {
    /// Publish at most limit ready facts. Stop when no work is ready.
    pub async fn drain(
        &self,
        store: &impl Relay,
        sink: &impl Publisher,
        registry: &impl Registry,
        limit: usize,
        observer: &impl Observe,
    ) -> Result<usize, BoxError> {
        let mut n = 0;
        for _ in 0..limit {
            match publish_one_observed(store, sink, registry, self.lease, &self.retry, observer)
                .await
                .map_err(|_| "relay storage failure")?
            {
                PublishOutcome::Published => {
                    n += 1;
                    observer.event(Event::Published)
                }
                PublishOutcome::Idle => break,
                PublishOutcome::Retry(_) | PublishOutcome::Invalid => {}
            }
        }
        Ok(n)
    }
    /// Share a relay across all mappings using the same registry.
    pub async fn relay(
        &self,
        store: &impl Relay,
        sink: &impl Publisher,
        registry: &impl Registry,
        stop: CancellationToken,
        progress: Progress,
        observer: &impl Observe,
    ) -> Result<(), BoxError> {
        while !stop.is_cancelled() {
            progress();
            if self.drain(store, sink, registry, 1, observer).await? == 0 {
                tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(self.poll)=>{}}
            }
        }
        Ok(())
    }
    /// Republish unconfirmed answers and refresh gauges.
    pub async fn results(
        &self,
        store: &impl CommandStore,
        sink: &impl Publisher,
        stop: CancellationToken,
        progress: Progress,
        observer: &impl Observe,
    ) -> Result<(), BoxError> {
        let mut samples = Samples::default();
        while !stop.is_cancelled() {
            progress();
            observer.event(Event::Swept(sweep(store, sink, self.batch).await?));
            samples.refresh(store, observer).await?;
            tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(self.sweep)=>{}}
        }
        Ok(())
    }
}
/// Optional daily cleanup. The supplied store operation must only remove published rows.
pub async fn retention<F: Future<Output = Result<u64, BoxError>>>(
    stop: CancellationToken,
    progress: Progress,
    purge: impl Fn(u32) -> F,
) -> Result<(), BoxError> {
    loop {
        tokio::select! {_=stop.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_secs(86400))=>{}}
        loop {
            progress();
            if stop.is_cancelled() || purge(1000).await? < 1000 {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    #[tokio::test]
    async fn preflight_and_group_shutdown() {
        let count = Arc::new(AtomicUsize::new(0));
        for valid in [false, true] {
            let mut workers = Workers::default();
            let c = count.clone();
            workers.task(
                "sibling",
                Some("all"),
                async { Ok(()) },
                move |t, _| async move {
                    c.fetch_add(1, SeqCst);
                    t.cancelled().await;
                    c.fetch_add(1, SeqCst);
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
            assert!(
                workers
                    .run(CancellationToken::new(), Arc::new(|| {}), &Metrics)
                    .await
                    .is_err()
            );
            assert_eq!(count.load(SeqCst), if valid { 2 } else { 0 });
        }
    }
    #[test]
    fn vanished_labels_reset() {
        #[derive(Default)]
        struct Capture(std::sync::Mutex<BTreeMap<Gauge, f64>>);
        impl Observe for Capture {
            fn event(&self, event: Event<'_>) {
                if let Event::Gauge(key, n) = event {
                    self.0
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(key.clone(), n);
                }
            }
        }
        let observer = Capture::default();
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
        let values = observer.0.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(values.len(), 4);
        assert!(values.values().all(|n| *n == 0.));
    }
}
