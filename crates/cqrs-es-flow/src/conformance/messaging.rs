//! Recoverable command and publication contracts. Use only disposable test stores.
//! Run each public scenario independently or call [`commands`] for the command suite.
//! A panic indicates a contract failure. Crash injection requires panic unwinding.

use crate::messaging::{recoverable::*, *};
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
    type Store: Commit;
    /// Clear all command rows and conflict records before each independent case.
    fn reset(&mut self) -> impl Future<Output = Result<(), BoxError>>;
    /// Return the isolated command store.
    fn store(&self) -> &Self::Store;
    /// Move the fixture clock or age its retry deadlines and leases.
    fn advance(&self, by: Duration) -> impl Future<Output = Result<(), BoxError>>;
    /// Number of durable identity conflict records since reset.
    fn conflicts(&self) -> impl Future<Output = Result<usize, BoxError>>;
}

/// Run all recovery, replay, poisoning and fencing checks.
pub async fn commands(f: &mut impl CommandFixture) {
    crash_windows(f).await;
    identity_and_replays(f).await;
    poison_and_redrive(f).await;
    stale_owner(f).await;
}

/// A worker replaced after expiry cannot renew, release, fail or finalize the row.
pub async fn stale_owner(f: &mut impl CommandFixture) {
    f.reset().await.unwrap();
    let db = f.store();
    let raw = bytes(Uuid::new_v4(), "client", 1);
    let x = executor();
    let message = x.protocol.decode(&raw).unwrap();
    let mut q = Claim {
        owner: Uuid::new_v4(),
        identity: x.protocol.identity(&message),
        payload_hash: digest(&raw),
        command_hash: digest(&x.protocol.command_bytes(&message).unwrap()),
        business_key: "one".into(),
        ordering_key: "one".into(),
        result_route: "data",
        ttl: Duration::from_secs(60),
        limit: 5,
    };
    let Decision::Run(old) = db.claim(&q).await.unwrap() else {
        panic!("initial claim rejected")
    };
    q.owner = Uuid::new_v4();
    assert!(matches!(db.claim(&q).await.unwrap(), Decision::Defer));
    f.advance(Duration::from_secs(61)).await.unwrap();
    let Decision::Run(current) = db.claim(&q).await.unwrap() else {
        panic!("expired claim was not reclaimable")
    };
    assert!(current.delivery_count > old.delivery_count);
    assert_eq!(current.lease.owner, q.owner);
    let result = Uuid::new_v4();
    let answer = Answer {
        state: Terminal::Completed,
        bytes: raw,
    };
    assert!(matches!(
        db.renew(old.lease, q.ttl).await.unwrap(),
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

/// Recover before and after the effect, after commit and after broker confirmation.
pub async fn crash_windows(f: &mut impl CommandFixture) {
    for mode in 1..=4 {
        let x = executor();
        f.reset().await.unwrap();
        let db = f.store();
        let sink = App::default();
        let raw = bytes(Uuid::new_v4(), "client", 1);
        x.handler.mode.store(mode, SeqCst);
        sink.mode.store(mode, SeqCst);
        let first = std::panic::AssertUnwindSafe(x.handle(db, &sink, input(&raw)))
            .catch_unwind()
            .await;
        assert_eq!(first.is_err(), mode != 3);
        f.advance(Duration::from_secs(61)).await.unwrap();
        x.handler.mode.store(0, SeqCst);
        sink.mode.store(0, SeqCst);
        if mode == 3 {
            assert_eq!(sweep(db, &sink, 128).await.unwrap(), 1)
        }
        assert_eq!(x.handle(db, &sink, input(&raw)).await.unwrap(), Action::Ack);
        assert_eq!(x.handler.effects.load(SeqCst), 1);
        let sent = sink.sent.lock().unwrap();
        assert!(!sent.is_empty());
        assert!(sent.iter().all(|v| v == &sent[0]));
        let m: Envelope = serde_json::from_slice(&sent[0].1).unwrap();
        assert_eq!(m.decode::<Data>().unwrap().0, 42);
    }
}
/// Check both identity rules, admission, requested replay and readdressed resend.
pub async fn identity_and_replays(f: &mut impl CommandFixture) {
    let x = executor();
    f.reset().await.unwrap();
    let db = f.store();
    let sink = App::default();
    let id = Uuid::new_v4();
    let raw = bytes(id, "client", 1);
    let other = Uuid::new_v4();
    let resend = bytes(other, "client", 1);
    for source in ["denied", "foreign"] {
        assert_eq!(
            x.handle(db, &sink, input(&bytes(id, source, 1)))
                .await
                .unwrap(),
            Action::SourceViolation
        )
    }
    assert_eq!(
        x.handle(
            db,
            &sink,
            Input {
                deliveries: 5,
                ..input(b"?")
            }
        )
        .await
        .unwrap(),
        Action::Invalid
    );
    assert!(db.inspect(1).await.unwrap().is_empty());
    x.handler.mode.store(5, SeqCst);
    assert_eq!(
        x.handle(db, &sink, input(&raw)).await.unwrap(),
        Action::Retry(Duration::from_secs(1))
    );
    assert_eq!(
        x.handle(db, &sink, input(&resend)).await.unwrap(),
        Action::Retry(x.policy.defer)
    );
    for bad in [
        bytes(id, "client", 2),
        bytes(other, "client", 2),
        bytes(other, "different", 1),
    ] {
        assert_eq!(
            x.handle(db, &sink, input(&bad)).await.unwrap(),
            Action::Conflict
        )
    }
    assert_eq!(f.conflicts().await.unwrap(), 3);
    x.handler.mode.store(0, SeqCst);
    f.advance(Duration::from_secs(1)).await.unwrap();
    assert_eq!(x.handle(db, &sink, input(&raw)).await.unwrap(), Action::Ack);
    let replay = Uuid::new_v4();
    for i in [
        input(&resend),
        Input {
            replay: Some(replay),
            ..input(&raw)
        },
    ] {
        sink.mode.store(3, SeqCst);
        assert_eq!(
            x.handle(db, &sink, i).await.unwrap(),
            Action::Retry(x.policy.defer)
        );
        sink.mode.store(0, SeqCst);
        assert_eq!(x.handle(db, &sink, i).await.unwrap(), Action::Ack);
    }
    let sent = sink.sent.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[1].0, result_id(Uuid::from_u128(1), other, "data"));
    assert_eq!(sent[2].0, Uuid::new_v5(&sent[0].0, replay.as_bytes()));
    assert_eq!(x.handler.effects.load(SeqCst), 1);
}
/// Check consecutive failure budgets, poison evidence and guarded redrive.
pub async fn poison_and_redrive(f: &mut impl CommandFixture) {
    let mut x = executor();
    x.policy.limit = 2;
    f.reset().await.unwrap();
    let db = f.store();
    let sink = App::default();
    let id = Uuid::new_v4();
    let raw = bytes(id, "client", 1);
    for mode in [6, 5, 6, 6] {
        x.handler.mode.store(mode, SeqCst);
        x.handle(db, &sink, input(&raw)).await.unwrap();
        f.advance(Duration::from_secs(5)).await.unwrap();
    }
    assert_eq!(
        x.handle(db, &sink, input(&bytes(Uuid::new_v4(), "client", 1)))
            .await
            .unwrap(),
        Action::Poisoned
    );
    assert!(db.poisoned(id, [0; 32]).await.unwrap().is_none());
    assert!(!db.redrive(id, digest(&raw), "wrong").await.unwrap());
    assert!(db.redrive(id, digest(&raw), "offline").await.unwrap());
    x.handler.mode.store(0, SeqCst);
    assert_eq!(x.handle(db, &sink, input(&raw)).await.unwrap(), Action::Ack);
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
