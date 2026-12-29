//! Run with a disposable JetStream service.
use async_nats::jetstream::{self, consumer::pull, stream};
use cqrs_es_flow::messaging::{
    BoxError, Envelope, Message, Publisher,
    delivery::*,
    observation::{Event, Failure, NoopObserver, Observe},
    recoverable::*,
};
use nats_es_flow::{JetStreamPublisher, driver::*};
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Default)]
struct Recorder(Mutex<Vec<String>>);
impl Observe for Recorder {
    fn event(&self, event: Event<'_>) {
        let entry = match event {
            Event::Archived(_, code) => format!("archived {code}"),
            Event::ArchiveFailed(_, code, _) => format!("archive failed {code}"),
            Event::DeliveryFailed(_, Failure::Panicked) => "panicked".into(),
            _ => return,
        };
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push(entry);
    }
}

struct Binary;
impl Probe for Binary {
    fn probe(&self, b: &[u8]) -> (Option<Uuid>, Option<String>) {
        (Uuid::from_slice(b).ok(), Some("same".into()))
    }
}
struct Archive(String);
impl DeadLetters for Archive {
    fn record_stream(&self) -> &str {
        &self.0
    }
    fn replay_stream(&self) -> &str {
        &self.0
    }
    fn record_subject(&self) -> &str {
        &self.0
    }
    fn replay_subject(&self, _: Uuid) -> String {
        self.0.clone()
    }
    fn record_body(&self, _: DeadLetter<'_>) -> Result<Vec<u8>, BoxError> {
        Ok(vec![1])
    }
}
async fn setup() -> Result<(async_nats::Client, Driver), BoxError> {
    let client = async_nats::connect(std::env::var("NATS_URL")?).await?;
    let js = jetstream::new(client.clone());
    let name = format!("DRIVER_{}", Uuid::new_v4().simple());
    let stream = js
        .create_stream(stream::Config {
            name: name.clone(),
            subjects: vec![name.clone()],
            retention: stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await?;
    let _: jetstream::consumer::PullConsumer = stream
        .create_consumer(pull::Config {
            durable_name: Some("reader".into()),
            filter_subject: name.clone(),
            ack_wait: Duration::from_millis(450),
            ..Default::default()
        })
        .await?;
    let mut durable = Durable::new(&name, "reader", &name);
    durable.expiry = Duration::from_millis(200);
    durable.archive_retry = Duration::from_millis(100);
    Ok((
        client,
        Driver {
            js,
            durable,
            stop: CancellationToken::new(),
            gate: Gate::default(),
            observer: Arc::new(cqrs_es_flow::messaging::observation::Metrics),
            progress: Arc::new(|| {}),
            archive: None,
        },
    ))
}
#[tokio::test]
#[ignore = "requires NATS_URL"]
async fn bare_no_archive_lost_ack_and_reconnect() -> Result<(), BoxError> {
    let (client, driver) = setup().await?;
    let mut wrong = driver.durable.clone();
    wrong.filter = "wrong".into();
    assert!(wrong.verify(&driver.js).await.is_err());
    let name = driver.durable.stream.clone();
    driver
        .js
        .publish(name.clone(), Uuid::new_v4().as_bytes().to_vec().into())
        .await?
        .await?;
    let stop = driver.stop.clone();
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let run = driver.drive(Binary, move |m| {
        let stop = stop.clone();
        let client = client.clone();
        let n = calls.fetch_add(1, SeqCst);
        async move {
            match n {
                0 => Ok::<_, BoxError>(Settlement::Archive("no_destination")),
                1 => {
                    client.force_reconnect().await?;
                    Ok(Settlement::Settled)
                }
                _ => {
                    m.double_ack().await?;
                    stop.cancel();
                    Ok(Settlement::Settled)
                }
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(15), run).await??;
    assert_eq!(count.load(SeqCst), 3);
    driver.js.delete_stream(name).await?;
    Ok(())
}
#[tokio::test]
#[ignore = "requires NATS_URL"]
async fn full_archive_retains_original() -> Result<(), BoxError> {
    let (_, mut driver) = setup().await?;
    let name = driver.durable.stream.clone();
    let archive = format!("A{name}");
    driver
        .js
        .create_stream(stream::Config {
            name: archive.clone(),
            subjects: vec![archive.clone()],
            max_messages: 1,
            discard: stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await?;
    driver.archive = Some(Arc::new(Archive(archive.clone())));
    let recorder = Arc::new(Recorder::default());
    driver.observer = recorder.clone();
    let js = driver.js.clone();
    let full = archive.clone();
    driver
        .js
        .publish(archive.clone(), vec![1].into())
        .await?
        .await?;
    driver
        .js
        .publish(name.clone(), vec![1].into())
        .await?
        .await?;
    let stop = driver.stop.clone();
    let n = AtomicUsize::new(0);
    let run = driver.drive(Binary, move |m| {
        let stop = stop.clone();
        let i = n.fetch_add(1, SeqCst);
        let (js, full) = (js.clone(), full.clone());
        async move {
            match i {
                0 => Ok::<_, BoxError>(Settlement::Archive("invalid")),
                1 => panic!("handler bug"),
                2 => {
                    js.get_stream(&full).await?.purge().await?;
                    js.publish(m.subject.clone(), vec![2].into()).await?.await?;
                    Ok(Settlement::Archive("invalid"))
                }
                _ => {
                    m.double_ack().await?;
                    stop.cancel();
                    Ok(Settlement::Settled)
                }
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(20), run).await??;
    assert_eq!(
        *recorder
            .0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()),
        ["archive failed invalid", "panicked", "archived invalid"]
    );
    driver.js.delete_stream(name).await?;
    driver.js.delete_stream(archive).await?;
    Ok(())
}
struct Down;
impl Publisher for Down {
    async fn publish(&self, _: &str, _: Uuid, _: &[u8]) -> Result<(), BoxError> {
        Err("unavailable".into())
    }
}
#[tokio::test]
#[ignore = "requires NATS_URL"]
async fn advisory_and_interrupted_redrive() -> Result<(), BoxError> {
    #[derive(Serialize, Deserialize)]
    struct AdvisoryCommand(String);
    impl Message for AdvisoryCommand {
        const KIND: &'static str = "AdvisoryCommand";
        const ROUTE: &'static str = "driver_test.advisory";
        const VERSION: u16 = 1;
    }
    #[derive(Serialize, Deserialize)]
    struct AdvisoryReply(String);
    impl Message for AdvisoryReply {
        const KIND: &'static str = "AdvisoryReply";
        const ROUTE: &'static str = "driver_test.advisory_reply";
        const VERSION: u16 = 1;
    }

    let client = async_nats::connect(std::env::var("NATS_URL")?).await?;
    let js = jetstream::new(client);
    let name = format!("ADV_{}", Uuid::new_v4().simple());
    let stream = js
        .create_stream(stream::Config {
            name: name.clone(),
            subjects: vec![AdvisoryCommand::ROUTE.into()],
            retention: stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await?;
    let _: jetstream::consumer::PullConsumer = stream
        .create_consumer(pull::Config {
            durable_name: Some("reader".into()),
            filter_subject: AdvisoryCommand::ROUTE.into(),
            ack_wait: Duration::from_millis(450),
            ..Default::default()
        })
        .await?;
    let durable = Durable::new(&name, "reader", AdvisoryCommand::ROUTE);
    let protocol = JsonProtocol::<AdvisoryCommand, AdvisoryReply, 77>::new("service");
    let store = MemoryCommands::default();
    let id = Uuid::new_v4();
    let envelope = Envelope::new("source", id, "key", &AdvisoryCommand("go".into()))?;
    let bytes = serde_json::to_vec(&envelope)?;
    let hash = digest(&bytes);
    let seq = js
        .publish(AdvisoryCommand::ROUTE, bytes.clone().into())
        .await?
        .await?
        .sequence;
    let advisory = serde_json::to_vec(
        &serde_json::json!({"type":"io.nats.jetstream.advisory.v1.max_deliver","stream":name,"consumer":"reader","stream_seq":seq}),
    )?;
    let q = Claim {
        identity: protocol.identity(&envelope),
        payload_hash: hash,
        command_hash: digest(
            &protocol
                .command_bytes(&envelope)
                .map_err(|_| "command bytes")?,
        ),
        business_key: "key".into(),
        ordering_key: "lock".into(),
        result_route: AdvisoryReply::ROUTE,
        owner: Uuid::new_v4(),
        ttl: Duration::from_secs(1),
        limit: 1,
    };
    let Decision::Run(attempt) = store.claim(&q).await? else {
        panic!()
    };
    assert!(!recover_advisory(&js, &durable, &protocol, &store, None, &advisory).await?);
    store.advance(Duration::from_secs(2));
    assert!(matches!(
        store
            .fail(attempt.lease, "offline", Duration::ZERO, 1)
            .await?,
        Write::Lost
    ));
    assert!(recover_advisory(&js, &durable, &protocol, &store, None, &advisory).await?);
    assert!(recover_advisory(&js, &durable, &protocol, &store, None, &advisory).await?);
    assert!(matches!(store.claim(&q).await?, Decision::Poisoned));
    let archive = Archive(format!("A{name}"));
    js.create_stream(stream::Config {
        name: archive.0.clone(),
        subjects: vec![archive.0.clone()],
        ..Default::default()
    })
    .await?;
    let sink = JetStreamPublisher(js.clone());
    assert!(
        redrive(&js, &store, &archive, id, "lease_exhausted", 0, &sink)
            .await
            .is_err()
    );
    js.publish(archive.0.clone(), vec![9].into()).await?.await?;
    assert!(
        redrive(&js, &store, &archive, id, "lease_exhausted", 0, &sink)
            .await
            .is_err()
    );
    js.publish(archive.0.clone(), bytes.into()).await?.await?;
    assert!(
        redrive(&js, &store, &archive, id, "wrong", 0, &sink)
            .await
            .is_err()
    );
    assert!(
        redrive(&js, &store, &archive, id, "lease_exhausted", 0, &Down)
            .await
            .is_err()
    );
    redrive(&js, &store, &archive, id, "lease_exhausted", 0, &sink).await?;
    assert_eq!(store.inspect(1).await?[0].redrives, 1);
    js.delete_stream(name).await?;
    js.delete_stream(archive.0).await?;
    Ok(())
}

/// Each child exits after confirming a different delivery on the same durable.
#[tokio::test]
#[ignore = "requires NATS_URL"]
async fn two_processes_one_durable() -> Result<(), BoxError> {
    const CHILD: &str = "FLOW_TEST_SHARED_DURABLE";
    if let Ok(name) = std::env::var(CHILD) {
        let js = jetstream::new(async_nats::connect(std::env::var("NATS_URL")?).await?);
        let mut durable = Durable::new(&name, "reader", &name);
        durable.concurrency = 1;
        let stop = CancellationToken::new();
        let driver = Driver {
            js,
            durable,
            stop: stop.clone(),
            progress: Arc::new(|| {}),
            gate: Gate::default(),
            observer: Arc::new(cqrs_es_flow::messaging::observation::Metrics),
            archive: None,
        };
        let run = driver.drive(Binary, move |m| {
            let stop = stop.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(750)).await;
                m.double_ack().await?;
                stop.cancel();
                Ok::<_, BoxError>(Settlement::Settled)
            }
        });
        tokio::time::timeout(Duration::from_secs(15), run).await??;
        return Ok(());
    }
    let (_, d) = setup().await?;
    let name = d.durable.stream.clone();
    let launch = || -> Result<_, BoxError> {
        Ok(std::process::Command::new(std::env::current_exe()?)
            .args(["--ignored", "--exact", "two_processes_one_durable"])
            .env(CHILD, &name)
            .spawn()?)
    };
    let mut a = launch()?;
    let mut b = launch()?;
    for _ in 0..2 {
        d.js.publish(name.clone(), Uuid::new_v4().as_bytes().to_vec().into())
            .await?
            .await?;
    }
    let (a, b) = tokio::task::spawn_blocking(move || (a.wait(), b.wait())).await?;
    let mut durable = d.durable.verify(&d.js).await?;
    let info = durable.info().await?;
    assert_eq!(info.num_ack_pending, 0);
    assert_eq!(info.delivered.consumer_sequence, 2);
    d.js.delete_stream(name).await?;
    assert!(a?.success() && b?.success());
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct FailingCommand(String);
impl Message for FailingCommand {
    const KIND: &'static str = "FailingCommand";
    const ROUTE: &'static str = "driver_test.fail";
    const VERSION: u16 = 1;
}

#[derive(Serialize, Deserialize)]
struct FailingReply(String);
impl Message for FailingReply {
    const KIND: &'static str = "FailingReply";
    const ROUTE: &'static str = "driver_test.reply";
    const VERSION: u16 = 1;
}

struct AlwaysFail;
impl CommandHandler for AlwaysFail {
    type Message = Envelope;
    type Response = (Terminal, FailingReply);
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

type RecordedLetter = (Option<Uuid>, &'static str, bool);

#[derive(Clone)]
struct RecordingArchive {
    stream: String,
    record_subject: String,
    records: Arc<Mutex<Vec<RecordedLetter>>>,
}
impl DeadLetters for RecordingArchive {
    fn record_stream(&self) -> &str {
        &self.stream
    }
    fn replay_stream(&self) -> &str {
        &self.stream
    }
    fn record_subject(&self) -> &str {
        &self.record_subject
    }
    fn replay_subject(&self, message_id: Uuid) -> String {
        format!("{}.replay.{message_id}", self.stream)
    }
    fn record_body(&self, record: DeadLetter<'_>) -> Result<Vec<u8>, BoxError> {
        self.records
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push((record.message_id, record.code, record.replayable));
        Ok(vec![1])
    }
}

#[tokio::test]
#[ignore = "requires NATS_URL"]
async fn poisoned_command_archives_without_probe_id() -> Result<(), BoxError> {
    let client = async_nats::connect(std::env::var("NATS_URL")?).await?;
    let js = jetstream::new(client);
    let stream_name = format!("POISON_{}", Uuid::new_v4().simple());
    let archive_name = format!("A{stream_name}");
    let stream = js
        .create_stream(stream::Config {
            name: stream_name.clone(),
            subjects: vec![FailingCommand::ROUTE.into()],
            retention: stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await?;
    let _: jetstream::consumer::PullConsumer = stream
        .create_consumer(pull::Config {
            durable_name: Some("reader".into()),
            filter_subject: FailingCommand::ROUTE.into(),
            ack_wait: Duration::from_millis(450),
            ..Default::default()
        })
        .await?;
    let archive_stream = js
        .create_stream(stream::Config {
            name: archive_name.clone(),
            subjects: vec![format!("{archive_name}.>")],
            ..Default::default()
        })
        .await?;
    let executor = Executor {
        protocol: JsonProtocol::<FailingCommand, FailingReply, 99>::new("service"),
        handler: AlwaysFail,
        admission: AllowAll,
        policy: Policy {
            lease: Duration::from_millis(300),
            limit: 1,
            initial: Duration::from_millis(10),
            cap: Duration::from_millis(10),
            ..Default::default()
        },
    };
    let mut durable = Durable::for_command(&stream_name, "reader", &executor)?;
    durable.expiry = Duration::from_millis(200);
    let archive = RecordingArchive {
        stream: archive_name.clone(),
        record_subject: format!("{archive_name}.records"),
        records: Arc::new(Mutex::new(Vec::new())),
    };
    let stop = CancellationToken::new();
    let driver = Driver {
        js: js.clone(),
        durable,
        stop: stop.clone(),
        progress: Arc::new(|| {}),
        gate: Gate::default(),
        observer: Arc::new(NoopObserver),
        archive: Some(Arc::new(archive.clone())),
    };
    let store = MemoryCommands::default();
    let message_id = Uuid::new_v4();
    let raw = serde_json::to_vec(&Envelope::new(
        "caller",
        message_id,
        "key-1",
        &FailingCommand("boom".into()),
    )?)?;
    js.publish(FailingCommand::ROUTE, raw.clone().into())
        .await?
        .await?;

    let publisher = JetStreamPublisher(js.clone());
    let run = driver.commands(&executor, &store, &publisher, &BlindProbe, |_| None);
    let watch = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            while archive_stream
                .get_last_raw_message_by_subject(&archive.replay_subject(message_id))
                .await
                .is_err()
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await?;
        stop.cancel();
        Ok::<_, BoxError>(())
    };
    let (run_res, watch_res) = tokio::join!(run, watch);
    run_res?;
    watch_res?;

    let records = archive
        .records
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone();
    assert_eq!(records, vec![(Some(message_id), "poisoned", true)]);
    let replayed = archive_stream
        .get_last_raw_message_by_subject(&archive.replay_subject(message_id))
        .await?;
    assert_eq!(replayed.payload.as_ref(), raw.as_slice());

    js.delete_stream(stream_name).await?;
    js.delete_stream(archive_name).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires NATS_URL"]
async fn short_ack_wait_rejected_by_verify() -> Result<(), BoxError> {
    let client = async_nats::connect(std::env::var("NATS_URL")?).await?;
    let js = jetstream::new(client);
    let name = format!("SHORT_{}", Uuid::new_v4().simple());
    let stream = js
        .create_stream(stream::Config {
            name: name.clone(),
            subjects: vec![name.clone()],
            retention: stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await?;
    let _: jetstream::consumer::PullConsumer = stream
        .create_consumer(pull::Config {
            durable_name: Some("reader".into()),
            filter_subject: name.clone(),
            ack_wait: Duration::from_millis(100),
            ..Default::default()
        })
        .await?;
    let durable = Durable::new(&name, "reader", &name);
    assert!(durable.verify(&js).await.is_err());
    js.delete_stream(name).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires NATS_URL"]
async fn max_deliver_after_failed_archive_recovers_and_redrives() -> Result<(), BoxError> {
    #[derive(Serialize, Deserialize)]
    struct StuckCommand(String);
    impl Message for StuckCommand {
        const KIND: &'static str = "StuckCommand";
        const ROUTE: &'static str = "driver_test.stuck";
        const VERSION: u16 = 1;
    }

    #[derive(Serialize, Deserialize)]
    struct StuckReply(String);
    impl Message for StuckReply {
        const KIND: &'static str = "StuckReply";
        const ROUTE: &'static str = "driver_test.stuck_reply";
        const VERSION: u16 = 1;
    }

    struct ToggleHandler(Arc<std::sync::atomic::AtomicBool>);
    impl CommandHandler for ToggleHandler {
        type Message = Envelope;
        type Response = (Terminal, StuckReply);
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
            if self.0.load(SeqCst) {
                Outcome::Transient(())
            } else {
                Outcome::Done((Terminal::Completed, StuckReply("recovered".into())))
            }
        }
    }

    let client = async_nats::connect(std::env::var("NATS_URL")?).await?;
    let js = jetstream::new(client);
    let stream_name = format!("MAXDELIV_{}", Uuid::new_v4().simple());
    let archive_name = format!("A{stream_name}");
    let reply_stream_name = format!("R{stream_name}");
    let stream = js
        .create_stream(stream::Config {
            name: stream_name.clone(),
            subjects: vec![StuckCommand::ROUTE.into()],
            retention: stream::RetentionPolicy::WorkQueue,
            ..Default::default()
        })
        .await?;
    let _: jetstream::consumer::PullConsumer = stream
        .create_consumer(pull::Config {
            durable_name: Some("reader".into()),
            filter_subject: StuckCommand::ROUTE.into(),
            ack_wait: Duration::from_millis(450),
            max_deliver: 1,
            ..Default::default()
        })
        .await?;
    let archive_stream = js
        .create_stream(stream::Config {
            name: archive_name.clone(),
            subjects: vec![format!("{archive_name}.>")],
            max_messages: 2,
            discard: stream::DiscardPolicy::New,
            ..Default::default()
        })
        .await?;
    let _reply_stream = js
        .create_stream(stream::Config {
            name: reply_stream_name.clone(),
            subjects: vec![StuckReply::ROUTE.into()],
            ..Default::default()
        })
        .await?;
    // Fill archive stream to capacity so initial archival fails on the final delivery.
    for n in 0..2 {
        js.publish(format!("{archive_name}.filler.{n}"), vec![1].into())
            .await?
            .await?;
    }

    let failing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let executor = Executor {
        protocol: JsonProtocol::<StuckCommand, StuckReply, 101>::new("service"),
        handler: ToggleHandler(failing.clone()),
        admission: AllowAll,
        policy: Policy {
            lease: Duration::from_millis(300),
            limit: 1,
            malformed: 1,
            initial: Duration::from_millis(10),
            cap: Duration::from_millis(10),
            ..Default::default()
        },
    };
    let mut durable = Durable::for_command(&stream_name, "reader", &executor)?;
    durable.expiry = Duration::from_millis(200);
    durable.archive_retry = Duration::from_millis(50);

    let archive = RecordingArchive {
        stream: archive_name.clone(),
        record_subject: format!("{archive_name}.records"),
        records: Arc::new(Mutex::new(Vec::new())),
    };
    let store = MemoryCommands::default();
    let message_id = Uuid::new_v4();
    let raw = serde_json::to_vec(&Envelope::new(
        "caller",
        message_id,
        "stuck-1",
        &StuckCommand("boom".into()),
    )?)?;
    let seq = js
        .publish(StuckCommand::ROUTE, raw.clone().into())
        .await?
        .await?
        .sequence;

    let stop = CancellationToken::new();
    let driver = Driver {
        js: js.clone(),
        durable: durable.clone(),
        stop: stop.clone(),
        progress: Arc::new(|| {}),
        gate: Gate::default(),
        observer: Arc::new(NoopObserver),
        archive: Some(Arc::new(archive.clone())),
    };
    let publisher = JetStreamPublisher(js.clone());
    // Run with an ID-less probe to prove neither poisoning nor advisory recovery depends on Probe.
    let run = driver.commands(&executor, &store, &publisher, &BlindProbe, |_| None);
    let watch = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let rows = store.inspect(1).await?;
                if rows.first().is_some_and(|row| row.poisoned) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            // Give settle a brief moment to fail archiving and Nak on max_deliver=1.
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok::<_, BoxError>(())
        })
        .await??;
        stop.cancel();
        Ok::<_, BoxError>(())
    };
    let (run_res, watch_res) = tokio::join!(run, watch);
    run_res?;
    watch_res?;

    // Original message is still on the WorkQueue stream while archive is full.
    assert!(stream.get_raw_message(seq).await.is_ok());
    let advisory = serde_json::to_vec(&serde_json::json!({
        "type": "io.nats.jetstream.advisory.v1.max_deliver",
        "stream": stream_name,
        "consumer": "reader",
        "stream_seq": seq,
        "deliveries": 1
    }))?;
    // Without an archive, advisory recovery defers.
    assert!(!recover_advisory(&js, &durable, &executor.protocol, &store, None, &advisory).await?);
    // While archive is full, archival fails and preserves the original.
    assert!(
        recover_advisory(
            &js,
            &durable,
            &executor.protocol,
            &store,
            Some(&archive),
            &advisory
        )
        .await
        .is_err()
    );
    assert!(stream.get_raw_message(seq).await.is_ok());
    assert!(
        redrive(&js, &store, &archive, message_id, "offline", 0, &publisher)
            .await
            .is_err()
    );

    // Free archive capacity, then recover the advisory using the protocol's validated identity.
    archive_stream.purge().await?;
    assert!(
        recover_advisory(
            &js,
            &durable,
            &executor.protocol,
            &store,
            Some(&archive),
            &advisory
        )
        .await?
    );
    assert!(stream.get_raw_message(seq).await.is_err());
    // Re-running advisory recovery is idempotent once the original is gone.
    assert!(
        recover_advisory(
            &js,
            &durable,
            &executor.protocol,
            &store,
            Some(&archive),
            &advisory
        )
        .await?
    );

    // Now redrive succeeds and the command completes.
    failing.store(false, SeqCst);
    redrive(&js, &store, &archive, message_id, "offline", 0, &publisher).await?;
    let stop2 = CancellationToken::new();
    let driver2 = Driver {
        js: js.clone(),
        durable,
        stop: stop2.clone(),
        progress: Arc::new(|| {}),
        gate: Gate::default(),
        observer: Arc::new(NoopObserver),
        archive: Some(Arc::new(archive)),
    };
    let run2 = driver2.commands(&executor, &store, &publisher, &BlindProbe, |_| None);
    let watch2 = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let rows = store.inspect(1).await?;
                if rows.first().is_some_and(|row| row.published_at.is_some()) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, BoxError>(())
        })
        .await??;
        stop2.cancel();
        Ok::<_, BoxError>(())
    };
    let (r2, w2) = tokio::join!(run2, watch2);
    r2?;
    w2?;

    let final_row = store.inspect(1).await?.remove(0);
    assert!(!final_row.poisoned);
    assert_eq!(final_row.redrives, 1);
    assert!(final_row.published_at.is_some());

    js.delete_stream(stream_name).await?;
    js.delete_stream(archive_name).await?;
    js.delete_stream(reply_stream_name).await?;
    Ok(())
}
