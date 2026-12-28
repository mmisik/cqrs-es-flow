//! Read-only durable validation, bounded pull delivery and archive recovery.
use super::*;
use cqrs_es_flow::messaging::{delivery::*, recoverable::*};
use futures::{FutureExt, StreamExt};
use jetstream::{Message, stream::RawMessageErrorKind};
use std::{
    collections::HashMap,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// Settings for an already provisioned durable.
#[derive(Clone)]
pub struct Durable {
    /// Stream name.
    pub stream: String,
    /// Durable name.
    pub name: String,
    /// Single exact subject.
    pub filter: String,
    /// Minimum attempts required. Unlimited delivery is accepted.
    pub budget: i64,
    /// Maximum in-flight deliveries.
    pub concurrency: usize,
    /// Pull expiry.
    pub expiry: Duration,
    /// Stop after this many consecutive fetch errors.
    pub failures: usize,
    /// Handler or panic delay.
    pub retry: Duration,
    /// Unconfirmed poison delay.
    pub park: Duration,
    /// Failed archive delay.
    pub archive_retry: Duration,
    /// Bound a renewal attempt.
    pub renewal: Duration,
}
impl Durable {
    /// Derive the subject and required delivery budget from the registered type.
    pub fn for_command<P: Protocol, H, A>(
        stream: &str,
        name: &str,
        executor: &Executor<P, H, A>,
    ) -> Result<Self, BoxError> {
        let mut d = Self::new(stream, name, P::ROUTE);
        d.budget = executor.policy.malformed.try_into()?;
        if executor.policy.lease < Duration::from_millis(3) {
            return Err("lease too short".into());
        }
        Ok(d)
    }
    /// Default delivery policies.
    pub fn new(stream: &str, name: &str, filter: &str) -> Self {
        let s = Duration::from_secs;
        Self {
            stream: stream.into(),
            name: name.into(),
            filter: filter.into(),
            budget: 5,
            concurrency: 4,
            expiry: s(5),
            failures: 5,
            retry: s(5),
            park: s(60),
            archive_retry: s(5),
            renewal: s(2),
        }
    }
    /// Read the server's current configuration. Never create or update it.
    pub async fn verify(&self, js: &jetstream::Context) -> Result<PullConsumer, BoxError> {
        if !(1..=64).contains(&self.concurrency)
            || self.failures == 0
            || self.expiry.is_zero()
            || self.budget < 1
            || self.filter.is_empty()
        {
            return Err("invalid delivery settings".into());
        }
        let c: PullConsumer = js
            .get_stream(&self.stream)
            .await?
            .get_consumer(&self.name)
            .await?;
        let i = c.cached_info();
        let cfg = &i.config;
        if i.stream_name != self.stream
            || cfg.durable_name.as_ref() != Some(&self.name)
            || cfg.ack_policy != AckPolicy::Explicit
            || cfg.filter_subject != self.filter
            || !cfg.filter_subjects.is_empty()
            || cfg.ack_wait < Duration::from_millis(3)
            || (cfg.max_deliver != -1 && cfg.max_deliver < self.budget)
        {
            return Err("incompatible durable".into());
        }
        Ok(c)
    }
}

/// A shared gate across clones. Inactive keys are reclaimed at the next acquisition.
#[derive(Default, Clone)]
pub struct Gate(Arc<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>>);
impl Gate {
    async fn acquire(&self, key: Option<String>) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let key = key?;
        let lock = {
            let mut keys = self.0.lock().unwrap_or_else(|e| e.into_inner());
            keys.retain(|_, v| v.strong_count() > 0);
            let slot = keys.entry(key).or_default();
            slot.upgrade().unwrap_or_else(|| {
                let l = Arc::new(tokio::sync::Mutex::new(()));
                *slot = Arc::downgrade(&l);
                l
            })
        };
        Some(lock.lock_owned().await)
    }
}
/// Driver shared by bare consumers and recoverable registrations.
pub struct Driver {
    /// JetStream connection.
    pub js: jetstream::Context,
    /// Existing durable.
    pub durable: Durable,
    /// Stop fetching and drain active handlers.
    pub stop: CancellationToken,
    /// Called during fetch and keep-alive.
    pub progress: Arc<dyn Fn() + Send + Sync>,
    /// Share across workers that must serialize matching keys.
    pub gate: Gate,
    /// Payload-free command observations.
    pub observer: Arc<dyn cqrs_es_flow::messaging::observation::Observe>,
    /// Optional archive destination.
    pub archive: Option<Arc<dyn DeadLetters>>,
}
impl Driver {
    async fn pump<F: Future<Output = ()> + Send>(
        &self,
        run: impl Fn(Message, Duration) -> F + Sync,
    ) -> Result<(), BoxError> {
        let d = &self.durable;
        let c = d.verify(&self.js).await?;
        let ack = c.cached_info().config.ack_wait;
        let mut failures = 0;
        loop {
            if self.stop.is_cancelled() {
                return Ok(());
            }
            (self.progress)();
            let fetch = async {
                let stream = c
                    .batch()
                    .max_messages(d.concurrency)
                    .expires(d.expiry)
                    .messages()
                    .await?;
                let mut failed = false;
                let batch = stream.take_until(self.stop.cancelled()).filter_map(|m| {
                    let item = match m {
                        Ok(m) => Some(m),
                        Err(_) => {
                            failed = true;
                            None
                        }
                    };
                    std::future::ready(item)
                });
                batch
                    .for_each_concurrent(d.concurrency, |m| run(m, ack))
                    .await;
                if failed {
                    Err::<(), BoxError>("pull failed".into())
                } else {
                    Ok(())
                }
            };
            if fetch.await.is_err() {
                failures += 1;
                if failures >= d.failures {
                    return Err("repeated pull failures".into());
                }
                tokio::select! {_=self.stop.cancelled()=>return Ok(()),_=tokio::time::sleep(d.retry)=>{}}
            } else {
                failures = 0
            }
        }
    }
    async fn protect<T, F: Future<Output = T>, R: Future<Output = ()>>(
        &self,
        msg: &Message,
        ack: Duration,
        ttl: Duration,
        probe: &impl Probe,
        renew: impl Fn(Option<Uuid>) -> R,
        work: F,
    ) -> Option<(Option<Uuid>, T)> {
        let task = async {
            let (id, key) = probe.probe(&msg.payload);
            let work = async {
                let _guard = self.gate.acquire(key).await;
                work.await
            };
            tokio::pin!(work);
            let interval = (ack / 3).min(ttl / 3).min(Duration::from_secs(10));
            let mut ticks =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    value=&mut work=>return (id,value),
                    _=ticks.tick()=>{
                        (self.progress)();
                        let _=tokio::time::timeout(interval,msg.ack_with(AckKind::Progress)).await;
                        let _=tokio::time::timeout(self.durable.renewal.min(interval),renew(id)).await;
                    }
                }
            }
        };
        AssertUnwindSafe(task).catch_unwind().await.ok()
    }
    async fn settle(&self, m: &Message, id: Option<Uuid>, s: Settlement, replayable: bool) {
        let kind = match s {
            Settlement::Settled => return,
            Settlement::Ack => AckKind::Ack,
            Settlement::Retry(d) => AckKind::Nak(Some(d)),
            Settlement::Archive(code) => {
                let archived = async {
                    let a = self.archive.as_deref().ok_or("no archive")?;
                    let record = a.record_body(DeadLetter {
                        route: m.subject.as_str(),
                        message_id: id,
                        attempts: m.info()?.delivered.max(1) as u64,
                        code,
                        replayable,
                    })?;
                    if replayable {
                        self.archive_one(
                            a.replay_stream(),
                            a.replay_subject(id.ok_or("missing id")?),
                            &m.payload,
                        )
                        .await?;
                    }
                    self.archive_one(a.record_stream(), a.record_subject().into(), &record)
                        .await
                }
                .await;
                if archived.is_ok() {
                    AckKind::Term
                } else {
                    AckKind::Nak(Some(self.durable.archive_retry))
                }
            }
        };
        let _ = m.ack_with(kind).await;
    }
    async fn archive_one(&self, stream: &str, route: String, bytes: &[u8]) -> Result<(), BoxError> {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Expected-Stream", stream);
        let ack = self
            .js
            .publish_with_headers(route, headers, bytes.to_owned().into())
            .await?
            .await?;
        if ack.stream != stream {
            return Err("wrong archive stream".into());
        }
        Ok(())
    }
    /// Commands receive only bytes, counter, owner and optional replay metadata.
    pub async fn commands<P, H, A>(
        &self,
        executor: &Executor<P, H, A>,
        store: &impl Commit,
        publisher: &impl Publisher,
        probe: &impl Probe,
        replay: impl Fn(&async_nats::Message) -> Option<Uuid> + Sync,
    ) -> Result<(), BoxError>
    where
        P: Protocol,
        H: CommandHandler<Message = P::Message, Response = P::Response>,
        A: Admission<P::Message>,
    {
        if !executor.valid()
            || executor.policy.lease < Duration::from_millis(3)
            || P::ROUTE != self.durable.filter
            || executor.policy.malformed > self.durable.budget as u64
        {
            return Err("invalid command registration".into());
        }
        let replay = &replay;
        self.pump(|m, ack| async move {
            let owner = Uuid::new_v4();
            let ttl = executor.policy.lease;
            let work = async {
                let deliveries = m.info()?.delivered.max(1) as u64;
                executor
                    .handle(
                        store,
                        publisher,
                        Input {
                            raw: &m.payload,
                            deliveries,
                            owner,
                            replay: replay(&m.message),
                        },
                    )
                    .await
            };
            let result = self
                .protect(
                    &m,
                    ack,
                    ttl,
                    probe,
                    |id| async move {
                        if let Some(message_id) = id {
                            let _ = store.renew(Lease { message_id, owner }, ttl).await;
                        }
                    },
                    work,
                )
                .await;
            let (id, action) = match result {
                Some((id, Ok(a))) => (id, a),
                _ => (None, Action::Retry(self.durable.retry)),
            };
            self.observer
                .event(cqrs_es_flow::messaging::observation::Event::Decision(
                    P::ROUTE,
                    action,
                ));
            let mut confirmed = false;
            let decision = match action {
                Action::Ack => Settlement::Ack,
                Action::Retry(d) => Settlement::Retry(d),
                Action::Invalid => Settlement::Archive("undecodable"),
                Action::SourceViolation => Settlement::Archive("source_violation"),
                Action::Conflict => Settlement::Archive("payload_hash_mismatch"),
                Action::Poisoned => {
                    if let Some(id) = id {
                        confirmed =
                            matches!(store.poisoned(id, digest(&m.payload)).await, Ok(Some(_)))
                    }
                    if confirmed {
                        Settlement::Archive("poisoned")
                    } else {
                        Settlement::Retry(self.durable.park)
                    }
                }
            };
            self.settle(&m, id, decision, confirmed).await;
        })
        .await
    }
}
impl BareLoop for Driver {
    type Delivery = Message;
    async fn drive<H, F, E>(&self, probe: impl Probe + 'static, handler: H) -> Result<(), BoxError>
    where
        H: Fn(Message) -> F + Send + Sync + 'static,
        F: Future<Output = Result<Settlement, E>> + Send,
        E: Send,
    {
        let (handler, probe) = (&handler, &probe);
        self.pump(|m, ack| async move {
            let result = self
                .protect(&m, ack, ack, probe, |_| async {}, async {
                    handler(m.clone()).await
                })
                .await;
            let (id, s) = match result {
                Some((id, Ok(s))) => (id, s),
                _ => (None, Settlement::Retry(self.durable.retry)),
            };
            self.settle(&m, id, s, false).await;
        })
        .await
    }
}

/// Resume a redrive after a lost publication without resetting a second time.
/// The caller pins the generation observed before the first reset.
pub async fn redrive(
    js: &jetstream::Context,
    store: &impl CommandStore,
    archive: &impl DeadLetters,
    id: Uuid,
    expected: &str,
    generation: u32,
    sink: &impl Publisher,
) -> Result<(), BoxError> {
    let subject = archive.replay_subject(id);
    let source = js
        .get_stream(archive.replay_stream())
        .await?
        .get_last_raw_message_by_subject(&subject)
        .await?;
    if source.subject.as_str() != subject {
        return Err("wrong archive subject".into());
    }
    let hash = digest(&source.payload);
    let Recovery::Ready(route, n, code) = store.recovery(id, hash).await? else {
        return Err("ineligible redrive".into());
    };
    let next = generation.checked_add(1).ok_or("generation exhausted")?;
    if n == generation && code.as_deref() == Some(expected) {
        if !store.redrive(id, hash, expected).await? {
            return Err("stale redrive".into());
        }
    } else if n != next || code.is_some() {
        return Err("redrive mismatch".into());
    }
    sink.publish(
        &route,
        Uuid::new_v5(&id, &next.to_be_bytes()),
        &source.payload,
    )
    .await
}

/// Recover a captured max-delivery advisory for one exact WorkQueue durable.
/// False means retry after the live lease or poison has been resolved.
pub async fn recover_advisory(
    js: &jetstream::Context,
    d: &Durable,
    store: &impl CommandStore,
    probe: &impl Probe,
    bytes: &[u8],
) -> Result<bool, BoxError> {
    let a: serde_json::Value = serde_json::from_slice(bytes).map_err(|_| "invalid advisory")?;
    if a["type"] != "io.nats.jetstream.advisory.v1.max_deliver"
        || a["stream"] != d.stream
        || a["consumer"] != d.name
    {
        return Err("foreign advisory".into());
    }
    let seq = a["stream_seq"]
        .as_u64()
        .filter(|n| *n > 0)
        .ok_or("invalid sequence")?;
    d.verify(js).await?;
    let stream = js.get_stream(&d.stream).await?;
    if stream.cached_info().config.retention != jetstream::stream::RetentionPolicy::WorkQueue {
        return Err("expected work queue".into());
    }
    let source = match stream.get_raw_message(seq).await {
        Ok(m) => m,
        Err(e) if e.kind() == RawMessageErrorKind::NoMessageFound => return Ok(true),
        Err(e) => return Err(e.into()),
    };
    if source.subject.as_str() != d.filter {
        return Err("foreign subject".into());
    }
    let id = probe.probe(&source.payload).0.ok_or("missing identity")?;
    match store.recovery(id, digest(&source.payload)).await? {
        Recovery::Busy | Recovery::Ready(_, _, Some(_)) => return Ok(false),
        Recovery::Ready(route, _, _) if route != d.filter => return Err("foreign route".into()),
        _ => {}
    }
    let mut headers = source.headers;
    headers.insert("Nats-Msg-Id", format!("recover:{}:{seq}", d.stream));
    headers.insert("Nats-Expected-Stream", d.stream.as_str());
    let ack = js
        .publish_with_headers(source.subject, headers, source.payload)
        .await?
        .await?;
    if ack.stream != d.stream || ack.sequence == seq {
        return Err("replacement unconfirmed".into());
    }
    stream.delete_message(seq).await?;
    Ok(true)
}
