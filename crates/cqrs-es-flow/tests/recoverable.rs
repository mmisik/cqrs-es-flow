//! Deterministic crash windows and identity arbitration.
#![cfg(feature = "mem")]
#![allow(clippy::unwrap_used)]
use cqrs_es_flow::messaging::{recoverable::*, *};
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
#[tokio::test]
async fn crash_windows() {
    for mode in 1..=4 {
        let x = executor();
        let db = MemoryCommands::default();
        let sink = App::default();
        let raw = bytes(Uuid::new_v4(), "client", 1);
        x.handler.mode.store(mode, SeqCst);
        sink.mode.store(mode, SeqCst);
        let first = std::panic::AssertUnwindSafe(x.handle(&db, &sink, input(&raw)))
            .catch_unwind()
            .await;
        assert_eq!(first.is_err(), mode != 3);
        db.advance(Duration::from_secs(61));
        x.handler.mode.store(0, SeqCst);
        sink.mode.store(0, SeqCst);
        if mode == 3 {
            assert_eq!(sweep(&db, &sink, 128).await.unwrap(), 1)
        }
        assert_eq!(
            x.handle(&db, &sink, input(&raw)).await.unwrap(),
            Action::Ack
        );
        assert_eq!(x.handler.effects.load(SeqCst), 1);
        let sent = sink.sent.lock().unwrap();
        assert!(!sent.is_empty());
        assert!(sent.iter().all(|v| v == &sent[0]));
        let m: Envelope = serde_json::from_slice(&sent[0].1).unwrap();
        assert_eq!(m.decode::<Data>().unwrap().0, 42);
    }
}
#[tokio::test]
async fn identity_and_replays() {
    let x = executor();
    let db = MemoryCommands::default();
    let sink = App::default();
    let id = Uuid::new_v4();
    let raw = bytes(id, "client", 1);
    let other = Uuid::new_v4();
    let resend = bytes(other, "client", 1);
    for source in ["denied", "foreign"] {
        assert_eq!(
            x.handle(&db, &sink, input(&bytes(id, source, 1)))
                .await
                .unwrap(),
            Action::SourceViolation
        )
    }
    assert_eq!(
        x.handle(
            &db,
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
        x.handle(&db, &sink, input(&raw)).await.unwrap(),
        Action::Retry(Duration::from_secs(1))
    );
    assert_eq!(
        x.handle(&db, &sink, input(&resend)).await.unwrap(),
        Action::Retry(x.policy.defer)
    );
    for bad in [
        bytes(id, "client", 2),
        bytes(other, "client", 2),
        bytes(other, "different", 1),
    ] {
        assert_eq!(
            x.handle(&db, &sink, input(&bad)).await.unwrap(),
            Action::Conflict
        )
    }
    assert_eq!(db.conflicts(), 3);
    x.handler.mode.store(0, SeqCst);
    db.advance(Duration::from_secs(1));
    assert_eq!(
        x.handle(&db, &sink, input(&raw)).await.unwrap(),
        Action::Ack
    );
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
            x.handle(&db, &sink, i).await.unwrap(),
            Action::Retry(x.policy.defer)
        );
        sink.mode.store(0, SeqCst);
        assert_eq!(x.handle(&db, &sink, i).await.unwrap(), Action::Ack);
    }
    let sent = sink.sent.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[1].0, result_id(Uuid::from_u128(1), other, "data"));
    assert_eq!(sent[2].0, Uuid::new_v5(&sent[0].0, replay.as_bytes()));
    assert_eq!(x.handler.effects.load(SeqCst), 1);
}
#[tokio::test]
async fn poison_and_redrive() {
    let mut x = executor();
    x.policy.limit = 2;
    let db = MemoryCommands::default();
    let sink = App::default();
    let id = Uuid::new_v4();
    let raw = bytes(id, "client", 1);
    for mode in [6, 5, 6, 6] {
        x.handler.mode.store(mode, SeqCst);
        x.handle(&db, &sink, input(&raw)).await.unwrap();
        db.advance(Duration::from_secs(5));
    }
    assert_eq!(
        x.handle(&db, &sink, input(&bytes(Uuid::new_v4(), "client", 1)))
            .await
            .unwrap(),
        Action::Poisoned
    );
    assert!(db.poisoned(id, [0; 32]).await.unwrap().is_none());
    assert!(!db.redrive(id, digest(&raw), "wrong").await.unwrap());
    assert!(db.redrive(id, digest(&raw), "offline").await.unwrap());
    x.handler.mode.store(0, SeqCst);
    assert_eq!(
        x.handle(&db, &sink, input(&raw)).await.unwrap(),
        Action::Ack
    );
}
