//! Read-only durable validation, bounded pull delivery and archive recovery.
use super::*;
use cqrs_es_flow::messaging::{
    delivery::*,
    observation::{Event, Failure, Observe},
    recoverable::*,
};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use jetstream::{Message, stream::RawMessageErrorKind};
use std::{
    collections::HashMap,
    convert::Infallible,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const MIN_KEEPALIVE_INTERVAL: Duration = Duration::from_millis(100);
const MAX_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// Minimum broker `ack_wait` or command `lease` so keep-alive ticks stay at least 100 ms apart.
const MIN_WAIT: Duration = Duration::from_millis(300);

fn keepalive_interval(ack_wait: Duration, ttl: Duration) -> Duration {
    (ack_wait / 3)
        .min(ttl / 3)
        .clamp(MIN_KEEPALIVE_INTERVAL, MAX_KEEPALIVE_INTERVAL)
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn keep_renewing<R: Future<Output = Result<(), BoxError>>>(
    interval: Duration,
    renewal_timeout: Duration,
    probe_id: Option<Uuid>,
    renew: impl Fn(Option<Uuid>) -> R,
    failed: impl Fn(),
) -> Infallible {
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        let renewed = tokio::time::timeout(renewal_timeout, renew(probe_id)).await;
        if !matches!(renewed, Ok(Ok(()))) {
            failed();
        }
    }
}

async fn drain<F: Future<Output = ()>>(in_flight: &mut FuturesUnordered<F>) {
    while in_flight.next().await.is_some() {}
}

async fn archive_one(
    js: &jetstream::Context,
    stream: &str,
    route: String,
    bytes: &[u8],
    msg_id: Option<String>,
) -> Result<(), BoxError> {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Expected-Stream", stream);
    if let Some(id) = msg_id {
        headers.insert("Nats-Msg-Id", id);
    }
    let ack = js
        .publish_with_headers(route, headers, bytes.to_owned().into())
        .await?
        .await?;
    if ack.stream != stream {
        return Err("wrong archive stream".into());
    }
    Ok(())
}

async fn archive_dead_letter(
    js: &jetstream::Context,
    archive: &dyn DeadLetters,
    letter: DeadLetter<'_>,
    payload: &[u8],
    dedup_prefix: Option<&str>,
) -> Result<(), BoxError> {
    let message_id = letter.message_id;
    let replayable = letter.replayable;
    let record = archive.record_body(letter)?;
    if replayable {
        archive_one(
            js,
            archive.replay_stream(),
            archive.replay_subject(message_id.ok_or("missing id")?),
            payload,
            dedup_prefix.map(|prefix| format!("{prefix}:replay")),
        )
        .await?;
    }
    archive_one(
        js,
        archive.record_stream(),
        archive.record_subject().into(),
        &record,
        dedup_prefix.map(|prefix| format!("{prefix}:record")),
    )
    .await
}

async fn classify_command(
    store: &impl CommandStore,
    observer: &(impl Observe + ?Sized),
    durable: &Durable,
    route: &'static str,
    payload: &[u8],
    outcome: Option<Result<Handled, BoxError>>,
) -> (Option<Uuid>, Settlement, bool) {
    let (message_id, action) = match outcome {
        Some(Ok(handled)) => (handled.message_id, handled.action),
        failed => {
            let failure = match &failed {
                Some(Err(error)) => Failure::Error(error),
                _ => Failure::Panicked,
            };
            observer.event(Event::DeliveryFailed(route, failure));
            (None, Action::Retry(durable.retry))
        }
    };
    observer.event(Event::Decision(route, action));
    let mut confirmed = false;
    let settlement = match action {
        Action::Ack => Settlement::Ack,
        Action::Retry(delay) => Settlement::Retry(delay),
        Action::Invalid => Settlement::Archive("undecodable"),
        Action::SourceViolation => Settlement::Archive("source_violation"),
        Action::Conflict => Settlement::Archive("payload_hash_mismatch"),
        Action::Poisoned => {
            if let Some(id) = message_id {
                confirmed = matches!(store.poisoned(id, digest(payload)).await, Ok(Some(_)));
            }
            if confirmed {
                Settlement::Archive("poisoned")
            } else {
                Settlement::Retry(durable.park)
            }
        }
    };
    (message_id, settlement, confirmed)
}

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
    /// Delay before redelivering when archiving fails or no archive is configured.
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
        let mut durable = Self::new(stream, name, P::ROUTE);
        durable.budget = executor.policy.malformed.try_into()?;
        if executor.policy.lease < MIN_WAIT {
            return Err("lease too short".into());
        }
        Ok(durable)
    }
    /// Default delivery policies.
    pub fn new(stream: &str, name: &str, filter: &str) -> Self {
        let secs = Duration::from_secs;
        Self {
            stream: stream.into(),
            name: name.into(),
            filter: filter.into(),
            budget: 5,
            concurrency: 4,
            expiry: secs(5),
            failures: 5,
            retry: secs(5),
            park: secs(60),
            archive_retry: secs(5),
            renewal: secs(2),
        }
    }
    fn validate_settings(&self) -> Result<(), BoxError> {
        if !(1..=64).contains(&self.concurrency)
            || self.failures == 0
            || self.expiry.is_zero()
            || self.renewal.is_zero()
            || self.budget < 1
            || self.filter.is_empty()
        {
            return Err("invalid delivery settings".into());
        }
        Ok(())
    }
    fn validate_consumer(
        &self,
        stream_name: &str,
        config: &jetstream::consumer::Config,
    ) -> Result<(), BoxError> {
        if stream_name != self.stream
            || config.durable_name.as_ref() != Some(&self.name)
            || config.ack_policy != AckPolicy::Explicit
            || config.filter_subject != self.filter
            || !config.filter_subjects.is_empty()
            || config.ack_wait < MIN_WAIT
            || (config.max_deliver != -1 && config.max_deliver < self.budget)
        {
            return Err("incompatible durable".into());
        }
        Ok(())
    }
    /// Read the server's current configuration. Never create or update it.
    pub async fn verify(&self, js: &jetstream::Context) -> Result<PullConsumer, BoxError> {
        self.validate_settings()?;
        let consumer: PullConsumer = js
            .get_stream(&self.stream)
            .await?
            .get_consumer(&self.name)
            .await?;
        let info = consumer.cached_info();
        self.validate_consumer(&info.stream_name, &info.config)?;
        Ok(consumer)
    }
}

/// A shared gate across clones. Inactive keys are reclaimed at the next acquisition.
#[derive(Default, Clone)]
pub struct Gate(Arc<Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>>);
impl Gate {
    async fn acquire(&self, key: Option<String>) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let key = key?;
        let lock = {
            let mut keys = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
            keys.retain(|_, entry| entry.strong_count() > 0);
            let slot = keys.entry(key).or_default();
            slot.upgrade().unwrap_or_else(|| {
                let mutex = Arc::new(tokio::sync::Mutex::new(()));
                *slot = Arc::downgrade(&mutex);
                mutex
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
    pub observer: Arc<dyn Observe>,
    /// Optional archive destination.
    pub archive: Option<Arc<dyn DeadLetters>>,
}
impl Driver {
    async fn pump<F: Future<Output = ()> + Send>(
        &self,
        run: impl Fn(Message, Duration) -> F + Sync,
    ) -> Result<(), BoxError> {
        let durable = &self.durable;
        let consumer = durable.verify(&self.js).await?;
        let ack_wait = consumer.cached_info().config.ack_wait;
        let mut in_flight = FuturesUnordered::new();
        let mut failures = 0usize;
        loop {
            if self.stop.is_cancelled() {
                drain(&mut in_flight).await;
                return Ok(());
            }
            if in_flight.len() >= durable.concurrency {
                tokio::select! {
                    _ = self.stop.cancelled() => {
                        drain(&mut in_flight).await;
                        return Ok(());
                    }
                    _ = in_flight.next() => {}
                }
                continue;
            }
            (self.progress)();
            let available = durable.concurrency - in_flight.len();
            let batch_future = consumer
                .batch()
                .max_messages(available)
                .expires(durable.expiry)
                .messages();
            tokio::pin!(batch_future);
            let batch_result = loop {
                tokio::select! {
                    _ = self.stop.cancelled() => {
                        drain(&mut in_flight).await;
                        return Ok(());
                    }
                    Some(()) = in_flight.next(), if !in_flight.is_empty() => {}
                    batch = &mut batch_future => break batch,
                }
            };
            let mut failed = false;
            match batch_result {
                Ok(stream) => {
                    tokio::pin!(stream);
                    loop {
                        tokio::select! {
                            _ = self.stop.cancelled() => {
                                drain(&mut in_flight).await;
                                return Ok(());
                            }
                            Some(()) = in_flight.next(), if !in_flight.is_empty() => {}
                            item = stream.next() => match item {
                                Some(Ok(message)) => {
                                    in_flight.push(run(message, ack_wait));
                                    if in_flight.len() >= durable.concurrency {
                                        break;
                                    }
                                }
                                Some(Err(_)) => {
                                    failed = true;
                                    break;
                                }
                                None => break,
                            }
                        }
                    }
                }
                Err(_) => failed = true,
            }
            if failed {
                failures += 1;
                if failures >= durable.failures {
                    drain(&mut in_flight).await;
                    return Err("repeated pull failures".into());
                }
                let backoff = tokio::time::sleep(durable.retry);
                tokio::pin!(backoff);
                loop {
                    tokio::select! {
                        _ = self.stop.cancelled() => {
                            drain(&mut in_flight).await;
                            return Ok(());
                        }
                        Some(()) = in_flight.next(), if !in_flight.is_empty() => {}
                        _ = &mut backoff => break,
                    }
                }
            } else {
                failures = 0;
            }
        }
    }
    async fn protect<T, F: Future<Output = T>, R: Future<Output = Result<(), BoxError>>>(
        &self,
        message: &Message,
        ack_wait: Duration,
        ttl: Duration,
        probe: &impl Probe,
        renew: impl Fn(Option<Uuid>) -> R,
        work: F,
    ) -> Option<(Option<Uuid>, T)> {
        let task = async {
            let (probe_id, ordering_key) = probe.probe(&message.payload);
            let interval = keepalive_interval(ack_wait, ttl);
            let renewal_timeout = self.durable.renewal.min(interval);
            let progress_message = message.clone();
            let progress = Arc::clone(&self.progress);
            let observer = Arc::clone(&self.observer);
            let route = self.durable.filter.clone();
            // Broker progress acks and heartbeats run on a separate abort-on-drop task so a
            // stalled ack never delays handler polling or database lease renewal.
            let _broker_keepalive = AbortOnDrop(tokio::spawn(async move {
                let mut ticks =
                    tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
                ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    ticks.tick().await;
                    progress();
                    let sent = tokio::time::timeout(
                        interval,
                        progress_message.ack_with(AckKind::Progress),
                    )
                    .await;
                    if !matches!(sent, Ok(Ok(()))) {
                        observer.event(Event::ProgressFailed(&route));
                    }
                }
            }));
            let work = async {
                let _guard = self.gate.acquire(ordering_key).await;
                work.await
            };
            let renew_loop = keep_renewing(interval, renewal_timeout, probe_id, renew, || {
                self.observer
                    .event(Event::RenewFailed(&self.durable.filter));
            });
            tokio::select! {
                value = work => (probe_id, value),
                never = renew_loop => match never {},
            }
        };
        AssertUnwindSafe(task).catch_unwind().await.ok()
    }
    async fn settle(
        &self,
        message: &Message,
        message_id: Option<Uuid>,
        settlement: Settlement,
        replayable: bool,
    ) {
        let kind = match settlement {
            Settlement::Settled => return,
            Settlement::Ack => AckKind::Ack,
            Settlement::Retry(delay) => AckKind::Nak(Some(delay)),
            Settlement::Archive(code) => {
                let route = self.durable.filter.as_str();
                let archived = async {
                    let Some(archive) = self.archive.as_deref() else {
                        return Ok(false);
                    };
                    archive_dead_letter(
                        &self.js,
                        archive,
                        DeadLetter {
                            route: message.subject.as_str(),
                            message_id,
                            attempts: message.info()?.delivered.max(1) as u64,
                            code,
                            replayable,
                        },
                        &message.payload,
                        None,
                    )
                    .await?;
                    Ok::<_, BoxError>(true)
                }
                .await;
                match archived {
                    Ok(true) => {
                        self.observer.event(Event::Archived(route, code));
                        AckKind::Term
                    }
                    // No archive is configured, so bare callers keep retrying on
                    // `archive_retry` instead of blocking on `park`.
                    Ok(false) => AckKind::Nak(Some(self.durable.archive_retry)),
                    Err(error) => {
                        self.observer
                            .event(Event::ArchiveFailed(route, code, &error));
                        AckKind::Nak(Some(self.durable.archive_retry))
                    }
                }
            }
        };
        if let Err(error) = message.ack_with(kind).await {
            self.observer
                .event(Event::SettleFailed(&self.durable.filter, &error));
        }
    }
    /// Commands receive only bytes, counter, owner and optional replay metadata.
    pub async fn commands<P, H, A>(
        &self,
        executor: &Executor<P, H, A>,
        store: &impl CommandStore,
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
            || executor.policy.lease < MIN_WAIT
            || P::ROUTE != self.durable.filter
            || executor.policy.malformed > self.durable.budget as u64
        {
            return Err("invalid command registration".into());
        }
        let replay = &replay;
        self.pump(|message, ack_wait| async move {
            let owner = Uuid::new_v4();
            let ttl = executor.policy.lease;
            let work = async {
                let deliveries = message.info()?.delivered.max(1) as u64;
                executor
                    .handle(
                        store,
                        publisher,
                        Input {
                            raw: &message.payload,
                            deliveries,
                            owner,
                            replay: replay(&message.message),
                        },
                        self.observer.as_ref(),
                    )
                    .await
            };
            let result = self
                .protect(
                    &message,
                    ack_wait,
                    ttl,
                    probe,
                    |probe_id| async move {
                        if let Some(message_id) = probe_id {
                            store.renew(Lease { message_id, owner }, ttl).await?;
                        }
                        Ok(())
                    },
                    work,
                )
                .await;
            // Discard the advisory probe id; poison checks and archive records must use the
            // validated message_id returned by Executor::handle.
            let (message_id, settlement, confirmed) = classify_command(
                store,
                self.observer.as_ref(),
                &self.durable,
                P::ROUTE,
                &message.payload,
                result.map(|(_, outcome)| outcome),
            )
            .await;
            self.settle(&message, message_id, settlement, confirmed)
                .await;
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
        self.pump(|message, ack_wait| async move {
            let result = self
                .protect(
                    &message,
                    ack_wait,
                    ack_wait,
                    probe,
                    |_| async { Ok(()) },
                    async { handler(message.clone()).await },
                )
                .await;
            let (message_id, settlement) = match result {
                Some((probe_id, Ok(settlement))) => (probe_id, settlement),
                Some((_, Err(_))) => (None, Settlement::Retry(self.durable.retry)),
                None => {
                    self.observer.event(Event::DeliveryFailed(
                        &self.durable.filter,
                        Failure::Panicked,
                    ));
                    (None, Settlement::Retry(self.durable.retry))
                }
            };
            self.settle(&message, message_id, settlement, false).await;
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
    let Recovery::Ready(route, current_generation, code) = store.recovery(id, hash).await? else {
        return Err("ineligible redrive".into());
    };
    let next = generation.checked_add(1).ok_or("generation exhausted")?;
    if current_generation == generation && code.as_deref() == Some(expected) {
        if !store.redrive(id, hash, expected, generation).await? {
            return Err("stale redrive".into());
        }
    } else if current_generation != next || code.is_some() {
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
/// Decodes and validates the command identity with the command [`Protocol`] instead of
/// relying on an optional probe. When the matching row is poisoned and an archive is
/// supplied, completes exact hash-verified archival before deleting the exhausted
/// original so redrive can proceed.
/// False means retry after the live lease or poison has been resolved.
pub async fn recover_advisory<P: Protocol>(
    js: &jetstream::Context,
    durable: &Durable,
    protocol: &P,
    store: &impl CommandStore,
    archive: Option<&dyn DeadLetters>,
    bytes: &[u8],
) -> Result<bool, BoxError> {
    if P::ROUTE != durable.filter {
        return Err("foreign route".into());
    }
    let advisory: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| "invalid advisory")?;
    if advisory["type"] != "io.nats.jetstream.advisory.v1.max_deliver"
        || advisory["stream"] != durable.stream
        || advisory["consumer"] != durable.name
    {
        return Err("foreign advisory".into());
    }
    let seq = advisory["stream_seq"]
        .as_u64()
        .filter(|value| *value > 0)
        .ok_or("invalid sequence")?;
    durable.verify(js).await?;
    let stream = js.get_stream(&durable.stream).await?;
    if stream.cached_info().config.retention != jetstream::stream::RetentionPolicy::WorkQueue {
        return Err("expected work queue".into());
    }
    let source = match stream.get_raw_message(seq).await {
        Ok(message) => message,
        Err(err) if err.kind() == RawMessageErrorKind::NoMessageFound => return Ok(true),
        Err(err) => return Err(err.into()),
    };
    if source.subject.as_str() != durable.filter {
        return Err("foreign subject".into());
    }
    let (_, identity) =
        decode_identity(protocol, &source.payload).map_err(|_| "invalid command")?;
    let id = identity.message_id;
    match store.recovery(id, digest(&source.payload)).await? {
        Recovery::Busy => return Ok(false),
        Recovery::Ready(route, _, _) if route != durable.filter => {
            return Err("foreign route".into());
        }
        Recovery::Ready(_, _, Some(_)) => {
            let Some(archive) = archive else {
                return Ok(false);
            };
            let attempts = advisory["deliveries"]
                .as_u64()
                .filter(|value| *value > 0)
                .unwrap_or(1);
            let dedup = format!("recover-archive:{}:{seq}", durable.stream);
            archive_dead_letter(
                js,
                archive,
                DeadLetter {
                    route: source.subject.as_str(),
                    message_id: Some(id),
                    attempts,
                    code: "poisoned",
                    replayable: true,
                },
                &source.payload,
                Some(&dedup),
            )
            .await?;
            stream.delete_message(seq).await?;
            return Ok(true);
        }
        Recovery::Missing | Recovery::Ready(_, _, None) => {}
    }
    let mut headers = source.headers;
    headers.insert("Nats-Msg-Id", format!("recover:{}:{seq}", durable.stream));
    headers.insert("Nats-Expected-Stream", durable.stream.as_str());
    let ack = js
        .publish_with_headers(source.subject, headers, source.payload)
        .await?
        .await?;
    if ack.stream != durable.stream || ack.sequence == seq {
        return Err("replacement unconfirmed".into());
    }
    stream.delete_message(seq).await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrs_es_flow::messaging::{Envelope, Message, observation::NoopObserver};
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    struct TestCommand(String);
    impl Message for TestCommand {
        const KIND: &'static str = "TestCommand";
        const ROUTE: &'static str = "test.command";
        const VERSION: u16 = 1;
    }

    #[derive(Serialize, Deserialize)]
    struct TestReply(String);
    impl Message for TestReply {
        const KIND: &'static str = "TestReply";
        const ROUTE: &'static str = "test.reply";
        const VERSION: u16 = 1;
    }

    struct AlwaysFail;
    impl CommandHandler for AlwaysFail {
        type Message = Envelope;
        type Response = (Terminal, TestReply);
        type Code = ();
        const CODES: &'static [((), &'static str)] = &[((), "offline")];

        async fn business_key(&self, message: &Envelope) -> Result<String, ()> {
            Ok(message.key.clone())
        }

        fn ordering_key(&self, message: &Envelope) -> String {
            message.key.clone()
        }

        async fn recover(&self, _: &Envelope, _: Attempt) -> Result<Option<Self::Response>, ()> {
            Ok(None)
        }

        async fn execute(&self, _: &Envelope, _: Attempt) -> Outcome<Self::Response, ()> {
            Outcome::Transient(())
        }
    }

    struct AllowAll;
    impl Admission<Envelope> for AllowAll {
        fn authorized(&self, _: &Envelope) -> bool {
            true
        }

        async fn writable(&self) -> bool {
            true
        }

        async fn around<T: Send>(
            &self,
            _: &Envelope,
            _: Lease,
            run: impl Future<Output = T> + Send,
        ) -> Result<T, AdmissionError> {
            Ok(run.await)
        }
    }

    struct BlindProbe;
    impl Probe for BlindProbe {
        fn probe(&self, _: &[u8]) -> (Option<Uuid>, Option<String>) {
            (None, None)
        }
    }

    struct NoopPublisher;
    impl Publisher for NoopPublisher {
        async fn publish(&self, _: &str, _: Uuid, _: &[u8]) -> Result<(), BoxError> {
            Ok(())
        }
    }

    fn make_executor(
        lease: Duration,
    ) -> Executor<JsonProtocol<TestCommand, TestReply, 42>, AlwaysFail, AllowAll> {
        Executor {
            protocol: JsonProtocol::new("service"),
            handler: AlwaysFail,
            admission: AllowAll,
            policy: Policy {
                lease,
                limit: 1,
                initial: Duration::from_millis(10),
                cap: Duration::from_millis(10),
                ..Default::default()
            },
        }
    }

    #[tokio::test]
    async fn poisoned_command_uses_authoritative_id_without_probe_id() -> Result<(), BoxError> {
        let executor = make_executor(Duration::from_millis(300));
        let durable = Durable::for_command("COMMANDS", "reader", &executor)?;
        let store = MemoryCommands::default();
        let message_id = Uuid::new_v4();
        let envelope = Envelope::new("caller", message_id, "order-1", &TestCommand("abc".into()))?;
        let raw = serde_json::to_vec(&envelope)?;

        assert_eq!(BlindProbe.probe(&raw), (None, None));
        let handled = executor
            .handle(
                &store,
                &NoopPublisher,
                Input {
                    raw: &raw,
                    deliveries: 1,
                    owner: Uuid::new_v4(),
                    replay: None,
                },
                &NoopObserver,
            )
            .await?;
        assert_eq!(handled.message_id, Some(message_id));
        assert_eq!(handled.action, Action::Poisoned);

        let (settled_id, settlement, confirmed) = classify_command(
            &store,
            &NoopObserver,
            &durable,
            TestCommand::ROUTE,
            &raw,
            Some(Ok(handled)),
        )
        .await;
        assert_eq!(settled_id, Some(message_id));
        assert!(matches!(settlement, Settlement::Archive("poisoned")));
        assert!(confirmed);
        Ok(())
    }

    #[derive(Default)]
    struct Recorder(Mutex<Vec<String>>);
    impl Observe for Recorder {
        fn event(&self, event: Event<'_>) {
            let entry = match event {
                Event::DeliveryFailed(route, Failure::Panicked) => format!("panicked {route}"),
                Event::DeliveryFailed(route, Failure::Error(error)) => format!("{route}: {error}"),
                Event::RenewFailed(route) => format!("renew {route}"),
                _ => return,
            };
            self.0.lock().unwrap().push(entry);
        }
    }

    #[tokio::test]
    async fn retried_failures_reach_the_observer_with_their_cause() {
        let durable = Durable::new("S", "C", TestCommand::ROUTE);
        let store = MemoryCommands::default();
        let observer = Recorder::default();
        for outcome in [None, Some(Err("grant revoked".into()))] {
            let (id, settlement, confirmed) = classify_command(
                &store,
                &observer,
                &durable,
                TestCommand::ROUTE,
                b"raw",
                outcome,
            )
            .await;
            assert!(id.is_none() && !confirmed);
            assert!(matches!(settlement, Settlement::Retry(delay) if delay == durable.retry));
        }
        assert_eq!(
            *observer.0.lock().unwrap(),
            ["panicked test.command", "test.command: grant revoked"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn renewal_errors_and_timeouts_are_reported() {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let failures = std::sync::atomic::AtomicUsize::new(0);
        let renewing = keep_renewing(
            Duration::from_secs(10),
            Duration::from_secs(2),
            None,
            |_| {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    match call {
                        0 => Ok(()),
                        1 => Err("database down".into()),
                        _ => std::future::pending().await,
                    }
                }
            },
            || {
                failures.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            },
        );
        let stopped = tokio::time::timeout(Duration::from_secs(35), renewing).await;
        assert!(stopped.is_err());
        assert_eq!(calls.into_inner(), 3);
        assert_eq!(failures.into_inner(), 2);
    }

    #[test]
    fn short_lease_and_invalid_settings_are_rejected() -> Result<(), BoxError> {
        assert!(Durable::for_command("S", "C", &make_executor(Duration::from_millis(3))).is_err());
        assert!(
            Durable::for_command("S", "C", &make_executor(Duration::from_millis(299))).is_err()
        );
        assert!(Durable::for_command("S", "C", &make_executor(Duration::from_millis(300))).is_ok());

        assert_eq!(
            keepalive_interval(Duration::from_millis(300), Duration::from_millis(300)),
            MIN_KEEPALIVE_INTERVAL
        );
        assert_eq!(
            keepalive_interval(Duration::from_secs(60), Duration::from_secs(60)),
            MAX_KEEPALIVE_INTERVAL
        );

        let base = Durable::new("S", "C", TestCommand::ROUTE);
        assert!(base.validate_settings().is_ok());

        let mut bad = base.clone();
        bad.renewal = Duration::ZERO;
        assert!(bad.validate_settings().is_err());

        let mut bad = base.clone();
        bad.expiry = Duration::ZERO;
        assert!(bad.validate_settings().is_err());

        let mut bad = base.clone();
        bad.concurrency = 0;
        assert!(bad.validate_settings().is_err());

        let mut bad = base;
        bad.concurrency = 65;
        assert!(bad.validate_settings().is_err());
        Ok(())
    }

    #[test]
    fn consumer_ack_wait_floor_is_enforced() {
        let durable = Durable::new("S", "C", TestCommand::ROUTE);
        let mut config = jetstream::consumer::Config {
            durable_name: Some("C".into()),
            ack_policy: AckPolicy::Explicit,
            filter_subject: TestCommand::ROUTE.into(),
            ack_wait: Duration::from_millis(299),
            max_deliver: durable.budget,
            ..Default::default()
        };
        assert!(durable.validate_consumer("S", &config).is_err());
        config.ack_wait = Duration::from_millis(300);
        assert!(durable.validate_consumer("S", &config).is_ok());
    }
}
