//! Recoverable command and publication contracts. Use only disposable test stores.
//! Run each public scenario independently or call [`commands`] for the command suite.
//! A panic indicates a contract failure. Crash injection requires panic unwinding.

use crate::messaging::{observation::NoopObserver, recoverable::*, *};
use futures::FutureExt;
use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use uuid::Uuid;
#[derive(serde::Serialize, serde::Deserialize)]
struct Data(u32);
impl Message for Data {
    const KIND: &'static str = "Data";
    const VERSION: u16 = 1;
    const ROUTE: &'static str = "data";
}
#[derive(Default)]
struct App {
    mode: AtomicUsize,
    effects: AtomicUsize,
    sent: Mutex<Vec<(Uuid, Vec<u8>)>>,
}
impl Admission<Envelope> for App {
    fn authorized(&self, m: &Envelope) -> bool {
        m.source != "denied"
    }
    async fn writable(&self) -> bool {
        true
    }
    async fn around<T: Send>(
        &self,
        m: &Envelope,
        _: Lease,
        run: impl Future<Output = T> + Send,
    ) -> Result<T, AdmissionError> {
        if m.source == "foreign" {
            return Err(AdmissionError::SourceViolation);
        }
        Ok(run.await)
    }
}
impl Publisher for App {
    async fn publish(&self, _: &str, id: Uuid, bytes: &[u8]) -> Result<(), BoxError> {
        if self.mode.load(SeqCst) == 3 {
            return Err("offline".into());
        }
        self.sent.lock().unwrap().push((id, bytes.to_owned()));
        if self.mode.load(SeqCst) == 4 {
            panic!("lost confirmation")
        }
        Ok(())
    }
}
impl CommandHandler for App {
    type Message = Envelope;
    type Response = (Terminal, Data);
    type Code = ();
    const CODES: &'static [((), &'static str)] = &[((), "offline")];
    async fn business_key(&self, m: &Envelope) -> Result<String, ()> {
        Ok(m.key.clone())
    }
    fn ordering_key(&self, m: &Envelope) -> String {
        m.key.clone()
    }
    async fn recover(&self, _: &Envelope, _: Attempt) -> Result<Option<Self::Response>, ()> {
        Ok((self.effects.load(SeqCst) > 0).then_some((Terminal::Completed, Data(42))))
    }
    async fn execute(&self, _: &Envelope, _: Attempt) -> Outcome<Self::Response, ()> {
        let mode = self.mode.load(SeqCst);
        if mode == 1 {
            panic!("before effect")
        }
        if mode == 5 {
            return Outcome::Pending {
                delay: Duration::from_secs(1),
            };
        }
        if mode == 6 {
            return Outcome::Transient(());
        }
        self.effects.fetch_add(1, SeqCst);
        if mode == 2 {
            panic!("after effect")
        }
        Outcome::Done((Terminal::Completed, Data(42)))
    }
}
fn executor() -> Executor<JsonProtocol<Data, Data, 1>, App, App> {
    Executor {
        protocol: JsonProtocol::new("service"),
        handler: App::default(),
        admission: App::default(),
        policy: Policy::default(),
    }
}
fn bytes(id: Uuid, source: &str, n: u32) -> Vec<u8> {
    serde_json::to_vec(&Envelope::new(source, id, "one", &Data(n)).unwrap()).unwrap()
}
fn input(raw: &[u8]) -> Input<'_> {
    Input {
        raw,
        deliveries: 1,
        owner: Uuid::new_v4(),
        replay: None,
    }
}

/// Test-only controls for the same isolated store used throughout a scenario.
/// The suite uses a synthetic Data command and JSON result.
pub trait CommandFixture {
    /// Implementation under test.
    type Store: CommandStore;
    /// Clear all command rows and conflict records before each independent case.
    fn reset(&mut self) -> impl Future<Output = Result<(), BoxError>>;
    /// Return the isolated command store.
    fn store(&self) -> &Self::Store;
    /// Move the fixture clock or age its retry deadlines and leases.
    fn advance(&self, by: Duration) -> impl Future<Output = Result<(), BoxError>>;
    /// Number of durable identity conflict records since reset.
    fn conflicts(&self) -> impl Future<Output = Result<usize, BoxError>>;
}

/// Run all recovery, replay, poisoning, fencing and sweep fairness checks.
pub async fn commands(fixture: &mut impl CommandFixture) {
    crash_windows(fixture).await;
    identity_and_replays(fixture).await;
    poison_and_redrive(fixture).await;
    stale_owner(fixture).await;
    lease_exhaustion_poisons_without_running(fixture).await;
    sweep_fairness(fixture).await;
}

/// A worker replaced after expiry cannot renew, release, fail or finalize the row.
pub async fn stale_owner(fixture: &mut impl CommandFixture) {
    fixture.reset().await.unwrap();
    let db = fixture.store();
    let raw = bytes(Uuid::new_v4(), "client", 1);
    let exec = executor();
    let message = exec.protocol.decode(&raw).unwrap();
    let mut claim = Claim {
        owner: Uuid::new_v4(),
        identity: exec.protocol.identity(&message),
        payload_hash: digest(&raw),
        command_hash: digest(&exec.protocol.command_bytes(&message).unwrap()),
        business_key: "one".into(),
        ordering_key: "one".into(),
        result_route: "data",
        ttl: Duration::from_secs(60),
        limit: 5,
    };
    let Decision::Run(old) = db.claim(&claim).await.unwrap() else {
        panic!("initial claim rejected")
    };
    claim.owner = Uuid::new_v4();
    assert!(matches!(db.claim(&claim).await.unwrap(), Decision::Defer));
    fixture.advance(Duration::from_secs(61)).await.unwrap();
    let Decision::Run(current) = db.claim(&claim).await.unwrap() else {
        panic!("expired claim was not reclaimable")
    };
    assert!(current.delivery_count > old.delivery_count);
    assert_eq!(current.lease.owner, claim.owner);
    let result = Uuid::new_v4();
    let answer = Answer {
        state: Terminal::Completed,
        bytes: raw,
    };
    assert!(matches!(
        db.renew(old.lease, claim.ttl).await.unwrap(),
        Write::Lost
    ));
    assert!(matches!(
        db.release(old.lease, Duration::ZERO).await.unwrap(),
        Write::Lost
    ));
    assert!(matches!(
        db.fail(old.lease, "offline", Duration::ZERO, 1)
            .await
            .unwrap(),
        Write::Lost
    ));
    assert!(matches!(
        db.commit(old.lease, result, &answer).await.unwrap(),
        Write::Lost
    ));
    assert!(db.sweep(1).await.unwrap().is_empty());
    assert!(matches!(
        db.commit(current.lease, result, &answer).await.unwrap(),
        Write::Applied
    ));
    assert_eq!(db.sweep(1).await.unwrap()[0].result_id, result);
}

/// A crash loop exhausting `limit` poisons on claim without running or counting a delivery.
pub async fn lease_exhaustion_poisons_without_running(fixture: &mut impl CommandFixture) {
    fixture.reset().await.unwrap();
    let db = fixture.store();
    let id = Uuid::new_v4();
    let raw = bytes(id, "client", 1);
    let exec = executor();
    let message = exec.protocol.decode(&raw).unwrap();
    let payload_hash = digest(&raw);
    let make_claim = || Claim {
        owner: Uuid::new_v4(),
        identity: exec.protocol.identity(&message),
        payload_hash,
        command_hash: digest(&exec.protocol.command_bytes(&message).unwrap()),
        business_key: "one".into(),
        ordering_key: "one".into(),
        result_route: "data",
        ttl: Duration::from_secs(60),
        limit: 2,
    };
    let Decision::Run(first) = db.claim(&make_claim()).await.unwrap() else {
        panic!("first claim rejected")
    };
    assert_eq!((first.attempt, first.delivery_count), (1, 1));
    fixture.advance(Duration::from_secs(61)).await.unwrap();
    let Decision::Run(second) = db.claim(&make_claim()).await.unwrap() else {
        panic!("second claim rejected")
    };
    assert_eq!((second.attempt, second.delivery_count), (2, 2));
    fixture.advance(Duration::from_secs(61)).await.unwrap();
    assert!(matches!(
        db.claim(&make_claim()).await.unwrap(),
        Decision::Poisoned
    ));
    let rows = db.inspect(1).await.unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.attempts, 2);
    assert!(row.poisoned);
    assert_eq!(row.owner, None);
    assert_eq!(row.last_code.as_deref(), Some("lease_exhausted"));
    assert!(
        db.redrive(id, payload_hash, "lease_exhausted", 0)
            .await
            .unwrap()
    );
    let Decision::Run(after_redrive) = db.claim(&make_claim()).await.unwrap() else {
        panic!("claim after redrive rejected")
    };
    assert_eq!(after_redrive.attempt, 1);
    assert_eq!(after_redrive.delivery_count, 3);
}

/// Recover before and after the effect, after commit and after broker confirmation.
pub async fn crash_windows(fixture: &mut impl CommandFixture) {
    for mode in 1..=4 {
        let exec = executor();
        fixture.reset().await.unwrap();
        let db = fixture.store();
        let sink = App::default();
        let id = Uuid::new_v4();
        let raw = bytes(id, "client", 1);
        exec.handler.mode.store(mode, SeqCst);
        sink.mode.store(mode, SeqCst);
        let first =
            std::panic::AssertUnwindSafe(exec.handle(db, &sink, input(&raw), &NoopObserver))
                .catch_unwind()
                .await;
        assert_eq!(first.is_err(), mode != 3);
        fixture.advance(Duration::from_secs(61)).await.unwrap();
        exec.handler.mode.store(0, SeqCst);
        sink.mode.store(0, SeqCst);
        if mode == 3 {
            assert_eq!(sweep(db, &sink, 128).await.unwrap(), 1)
        }
        assert_eq!(
            exec.handle(db, &sink, input(&raw), &NoopObserver)
                .await
                .unwrap(),
            Handled {
                message_id: Some(id),
                action: Action::Ack,
            }
        );
        assert_eq!(exec.handler.effects.load(SeqCst), 1);
        let sent = sink.sent.lock().unwrap();
        assert!(!sent.is_empty());
        assert!(sent.iter().all(|entry| entry == &sent[0]));
        let envelope: Envelope = serde_json::from_slice(&sent[0].1).unwrap();
        assert_eq!(envelope.decode::<Data>().unwrap().0, 42);
    }
}

/// Check both identity rules, admission, requested replay and readdressed resend.
pub async fn identity_and_replays(fixture: &mut impl CommandFixture) {
    let exec = executor();
    fixture.reset().await.unwrap();
    let db = fixture.store();
    let sink = App::default();
    let id = Uuid::new_v4();
    let raw = bytes(id, "client", 1);
    let other = Uuid::new_v4();
    let resend = bytes(other, "client", 1);
    for source in ["denied", "foreign"] {
        assert_eq!(
            exec.handle(db, &sink, input(&bytes(id, source, 1)), &NoopObserver)
                .await
                .unwrap(),
            Handled {
                message_id: Some(id),
                action: Action::SourceViolation,
            }
        )
    }
    assert_eq!(
        exec.handle(
            db,
            &sink,
            Input {
                deliveries: 5,
                ..input(b"?")
            },
            &NoopObserver,
        )
        .await
        .unwrap(),
        Handled {
            message_id: None,
            action: Action::Invalid,
        }
    );
    assert!(db.inspect(1).await.unwrap().is_empty());
    exec.handler.mode.store(5, SeqCst);
    assert_eq!(
        exec.handle(db, &sink, input(&raw), &NoopObserver)
            .await
            .unwrap(),
        Handled {
            message_id: Some(id),
            action: Action::Retry(Duration::from_secs(1)),
        }
    );
    assert_eq!(db.counts().await.unwrap().expired_leases, 0);
    assert_eq!(
        exec.handle(db, &sink, input(&resend), &NoopObserver)
            .await
            .unwrap(),
        Handled {
            message_id: Some(other),
            action: Action::Retry(exec.policy.defer),
        }
    );
    for (bad_id, bad) in [
        (id, bytes(id, "client", 2)),
        (other, bytes(other, "client", 2)),
        (other, bytes(other, "different", 1)),
    ] {
        assert_eq!(
            exec.handle(db, &sink, input(&bad), &NoopObserver)
                .await
                .unwrap(),
            Handled {
                message_id: Some(bad_id),
                action: Action::Conflict,
            }
        )
    }
    assert_eq!(fixture.conflicts().await.unwrap(), 3);
    exec.handler.mode.store(0, SeqCst);
    fixture.advance(Duration::from_secs(1)).await.unwrap();
    assert_eq!(
        exec.handle(db, &sink, input(&raw), &NoopObserver)
            .await
            .unwrap(),
        Handled {
            message_id: Some(id),
            action: Action::Ack,
        }
    );
    let replay = Uuid::new_v4();
    for (expected_id, attempt_input) in [
        (other, input(&resend)),
        (
            id,
            Input {
                replay: Some(replay),
                ..input(&raw)
            },
        ),
    ] {
        sink.mode.store(3, SeqCst);
        assert_eq!(
            exec.handle(db, &sink, attempt_input, &NoopObserver)
                .await
                .unwrap(),
            Handled {
                message_id: Some(expected_id),
                action: Action::Retry(exec.policy.defer),
            }
        );
        sink.mode.store(0, SeqCst);
        assert_eq!(
            exec.handle(db, &sink, attempt_input, &NoopObserver)
                .await
                .unwrap(),
            Handled {
                message_id: Some(expected_id),
                action: Action::Ack,
            }
        );
    }
    let sent = sink.sent.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[1].0, result_id(Uuid::from_u128(1), other, "data"));
    assert_eq!(sent[2].0, Uuid::new_v5(&sent[0].0, replay.as_bytes()));
    assert_eq!(exec.handler.effects.load(SeqCst), 1);
}

/// Check consecutive failure budgets, poison evidence and guarded redrive.
pub async fn poison_and_redrive(fixture: &mut impl CommandFixture) {
    let mut exec = executor();
    exec.policy.limit = 2;
    fixture.reset().await.unwrap();
    let db = fixture.store();
    let sink = App::default();
    let id = Uuid::new_v4();
    let raw = bytes(id, "client", 1);
    for mode in [6, 5, 6, 6] {
        exec.handler.mode.store(mode, SeqCst);
        exec.handle(db, &sink, input(&raw), &NoopObserver)
            .await
            .unwrap();
        assert_eq!(db.counts().await.unwrap().expired_leases, 0);
        fixture.advance(Duration::from_secs(5)).await.unwrap();
    }
    let resend_id = Uuid::new_v4();
    assert_eq!(
        exec.handle(
            db,
            &sink,
            input(&bytes(resend_id, "client", 1)),
            &NoopObserver
        )
        .await
        .unwrap(),
        Handled {
            message_id: Some(resend_id),
            action: Action::Poisoned,
        }
    );
    assert!(db.poisoned(id, [0; 32]).await.unwrap().is_none());
    assert!(!db.redrive(id, digest(&raw), "wrong", 0).await.unwrap());
    assert!(!db.redrive(id, digest(&raw), "offline", 1).await.unwrap());
    assert!(db.redrive(id, digest(&raw), "offline", 0).await.unwrap());
    assert!(!db.redrive(id, digest(&raw), "offline", 0).await.unwrap());
    for _ in 0..2 {
        exec.handler.mode.store(6, SeqCst);
        exec.handle(db, &sink, input(&raw), &NoopObserver)
            .await
            .unwrap();
        fixture.advance(Duration::from_secs(5)).await.unwrap();
    }
    // A stale generation-0 redrive must not reset a command that poisoned again at generation 1.
    assert!(!db.redrive(id, digest(&raw), "offline", 0).await.unwrap());
    assert!(db.redrive(id, digest(&raw), "offline", 1).await.unwrap());
    exec.handler.mode.store(0, SeqCst);
    assert_eq!(
        exec.handle(db, &sink, input(&raw), &NoopObserver)
            .await
            .unwrap(),
        Handled {
            message_id: Some(id),
            action: Action::Ack,
        }
    );
}

/// Persistently failing result publications must not starve later unpublished results.
pub async fn sweep_fairness(fixture: &mut impl CommandFixture) {
    struct SelectiveSink {
        blocked: Uuid,
        allow_blocked: std::sync::atomic::AtomicBool,
        published: Mutex<Vec<Uuid>>,
    }
    impl Publisher for SelectiveSink {
        async fn publish(&self, _: &str, id: Uuid, _: &[u8]) -> Result<(), BoxError> {
            if id == self.blocked && !self.allow_blocked.load(SeqCst) {
                return Err("destination unavailable".into());
            }
            self.published.lock().unwrap().push(id);
            Ok(())
        }
    }

    fixture.reset().await.unwrap();
    let db = fixture.store();
    let exec = executor();
    let first_id = Uuid::new_v4();
    let second_id = Uuid::new_v4();
    let first_raw =
        serde_json::to_vec(&Envelope::new("client", first_id, "bad", &Data(1)).unwrap()).unwrap();
    let second_raw =
        serde_json::to_vec(&Envelope::new("client", second_id, "good", &Data(2)).unwrap()).unwrap();
    let offline = App::default();
    offline.mode.store(3, SeqCst);

    assert_eq!(
        exec.handle(db, &offline, input(&first_raw), &NoopObserver)
            .await
            .unwrap(),
        Handled {
            message_id: Some(first_id),
            action: Action::Ack,
        }
    );
    fixture.advance(Duration::from_secs(1)).await.unwrap();
    assert_eq!(
        exec.handle(db, &offline, input(&second_raw), &NoopObserver)
            .await
            .unwrap(),
        Handled {
            message_id: Some(second_id),
            action: Action::Ack,
        }
    );

    let first_result_id = result_id(Uuid::from_u128(1), first_id, "data");
    let second_result_id = result_id(Uuid::from_u128(1), second_id, "data");
    let sink = SelectiveSink {
        blocked: first_result_id,
        allow_blocked: std::sync::atomic::AtomicBool::new(false),
        published: Mutex::new(Vec::new()),
    };

    let mut total = 0;
    for _ in 0..3 {
        total += sweep(db, &sink, 1).await.unwrap();
    }
    assert_eq!(total, 1, "healthy result starved behind failing result");
    assert_eq!(*sink.published.lock().unwrap(), vec![second_result_id]);

    sink.allow_blocked.store(true, SeqCst);
    // Even with continuous new arrivals on every sweep, a bounded pass must still
    // wrap back and publish the previously failed result.
    let mut arrivals = Vec::new();
    for seq in 3..=8u32 {
        fixture.advance(Duration::from_secs(1)).await.unwrap();
        let next_id = Uuid::new_v4();
        let next_raw = serde_json::to_vec(
            &Envelope::new("client", next_id, &format!("arrival-{seq}"), &Data(seq)).unwrap(),
        )
        .unwrap();
        assert_eq!(
            exec.handle(db, &offline, input(&next_raw), &NoopObserver)
                .await
                .unwrap(),
            Handled {
                message_id: Some(next_id),
                action: Action::Ack,
            }
        );
        arrivals.push(result_id(Uuid::from_u128(1), next_id, "data"));
        let _ = sweep(db, &sink, 1).await.unwrap();
    }
    assert!(
        sink.published.lock().unwrap().contains(&first_result_id),
        "previously failed result starved under continuous arrivals"
    );
    while sweep(db, &sink, 1).await.unwrap() > 0 {}
    let published = sink.published.lock().unwrap();
    assert!(published.contains(&first_result_id));
    assert!(published.contains(&second_result_id));
    for arrival in arrivals {
        assert!(published.contains(&arrival));
    }
}

use crate::LogEvent;
use publication::{Refusal, Resolution, ViolationStore};
use std::collections::BTreeMap;

/// Test driver for an isolated outbox and a mapping that emits two ordered facts.
/// Supply source events already present in the log. Each scenario needs a fresh database.
pub trait PublicationFixture {
    /// Actual violation store used by the mapping.
    type Store: ViolationStore;
    /// Read committed violation state.
    fn store(&self) -> &Self::Store;
    /// Translate the source with the live registry without staging it.
    fn expected(&self, event: &LogEvent) -> impl Future<Output = Result<[Envelope; 2], BoxError>>;
    /// Encode with the registered wire codec.
    fn encode(&self, fact: &Envelope) -> Result<Vec<u8>, BoxError>;
    /// Run the real live transaction.
    fn apply(&self, event: &LogEvent) -> impl Future<Output = Result<(), BoxError>>;
    /// Insert a different body under the given fact identity.
    fn conflict(&self, fact: &Envelope) -> impl Future<Output = Result<(), BoxError>>;
    /// Remove only the injected conflict.
    fn clear_conflict(&self, id: Uuid) -> impl Future<Output = Result<(), BoxError>>;
    /// Return all retained logical ids and wire bytes.
    fn rows(&self) -> impl Future<Output = Result<BTreeMap<Uuid, Vec<u8>>, BoxError>>;
    /// Record a violation for this mapping or an unrelated subscription.
    fn record(
        &self,
        event: &LogEvent,
        other_subscription: bool,
    ) -> impl Future<Output = Result<(), BoxError>>;
    /// Resolve atomically using the adapter under test.
    fn resolve(
        &self,
        id: i64,
        action: Resolution,
    ) -> impl Future<Output = Result<Result<(), Refusal>, BoxError>>;
    /// Acknowledge and age out all retained facts while preserving source events.
    fn publish_and_purge(&self) -> impl Future<Output = Result<(), BoxError>>;
}

/// A second-fact conflict rolls back both live staging and repair. Repair and replay use identical bytes.
pub async fn transactional_publication(
    f: &impl PublicationFixture,
    event: &LogEvent,
) -> Result<(), BoxError> {
    let facts = f.expected(event).await?;
    assert_ne!(facts[0].logical_id, facts[1].logical_id);
    let mut expected = BTreeMap::new();
    for fact in &facts {
        expected.insert(fact.logical_id, f.encode(fact)?);
    }
    f.conflict(&facts[1]).await?;
    let before = f.rows().await?;
    assert_eq!(before.len(), 1);
    assert!(before.contains_key(&facts[1].logical_id));
    assert!(f.apply(event).await.is_err());
    assert!(f.rows().await? == before, "partial live publication");
    f.record(event, false).await?;
    let id = f.store().list(true, 1).await?[0].id;
    assert!(f.resolve(id, Resolution::Repaired).await.is_err());
    assert!(f.rows().await? == before, "partial repair");
    assert_eq!(f.store().list(true, 1).await?[0].id, id);
    f.clear_conflict(facts[1].logical_id).await?;
    assert_eq!(f.resolve(id, Resolution::Repaired).await?, Ok(()));
    assert!(f.store().list(true, 1).await?.is_empty());
    assert!(f.rows().await? == expected, "incorrect repair bytes");
    f.apply(event).await?;
    assert!(f.rows().await? == expected, "replay changed facts");
    Ok(())
}

/// A published successor still blocks repair after retention, even with an unrelated open violation.
pub async fn ordered_repair(
    f: &impl PublicationFixture,
    first: &LogEvent,
    later: &LogEvent,
) -> Result<(), BoxError> {
    assert!(
        later.sequence > first.sequence
            && first.aggregate_id == later.aggregate_id
            && first.aggregate_type == later.aggregate_type
    );
    f.record(first, false).await?;
    let id = f.store().list(true, 1).await?[0].id;
    f.apply(later).await?;
    assert_eq!(f.rows().await?.len(), 2);
    f.publish_and_purge().await?;
    assert!(f.rows().await?.is_empty());
    f.record(later, true).await?;
    assert_eq!(
        f.resolve(id, Resolution::Repaired).await?,
        Err(Refusal::Superseded)
    );
    assert!(f.rows().await?.is_empty());
    assert_eq!(f.resolve(id, Resolution::Dismissed).await?, Ok(()));
    assert_eq!(
        f.resolve(id, Resolution::Repaired).await?,
        Err(Refusal::Closed)
    );
    Ok(())
}
