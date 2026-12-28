//! Run with a disposable JetStream service.
use async_nats::jetstream::{self, consumer::pull, stream};
use cqrs_es_flow::messaging::{BoxError, Publisher, delivery::*, recoverable::*};
use nats_es_flow::{JetStreamPublisher, driver::*};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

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
        async move {
            if i == 0 {
                Ok::<_, BoxError>(Settlement::Archive("invalid"))
            } else {
                m.double_ack().await?;
                stop.cancel();
                Ok(Settlement::Settled)
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(10), run).await??;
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
    let (_, d) = setup().await?;
    let store = MemoryCommands::default();
    let id = Uuid::new_v4();
    let bytes = id.as_bytes().to_vec();
    let hash = digest(&bytes);
    let name = d.durable.stream.clone();
    let seq =
        d.js.publish(name.clone(), bytes.clone().into())
            .await?
            .await?
            .sequence;
    let advisory = serde_json::to_vec(
        &serde_json::json!({"type":"io.nats.jetstream.advisory.v1.max_deliver","stream":name,"consumer":"reader","stream_seq":seq}),
    )?;
    let q = Claim {
        identity: Identity {
            message_id: id,
            logical_id: id,
            correlation_id: id,
            route: name.clone(),
            source: "source".into(),
            kind: "binary".into(),
            version: 1,
            causation_id: None,
            replay_id: None,
        },
        payload_hash: hash,
        command_hash: hash,
        business_key: "key".into(),
        ordering_key: "lock".into(),
        result_route: "result",
        owner: Uuid::new_v4(),
        ttl: Duration::from_secs(1),
        limit: 1,
    };
    let Decision::Run(attempt) = store.claim(&q).await? else {
        panic!()
    };
    assert!(!recover_advisory(&d.js, &d.durable, &store, &Binary, &advisory).await?);
    store.advance(Duration::from_secs(2));
    assert!(matches!(
        store
            .fail(attempt.lease, "offline", Duration::ZERO, 1)
            .await?,
        Write::Lost
    ));
    assert!(recover_advisory(&d.js, &d.durable, &store, &Binary, &advisory).await?);
    assert!(recover_advisory(&d.js, &d.durable, &store, &Binary, &advisory).await?);
    assert!(matches!(store.claim(&q).await?, Decision::Poisoned));
    let archive = Archive(format!("A{name}"));
    d.js.create_stream(stream::Config {
        name: archive.0.clone(),
        subjects: vec![archive.0.clone()],
        ..Default::default()
    })
    .await?;
    let sink = JetStreamPublisher(d.js.clone());
    assert!(
        redrive(&d.js, &store, &archive, id, "lease_exhausted", 0, &sink)
            .await
            .is_err()
    );
    d.js.publish(archive.0.clone(), vec![9].into())
        .await?
        .await?;
    assert!(
        redrive(&d.js, &store, &archive, id, "lease_exhausted", 0, &sink)
            .await
            .is_err()
    );
    d.js.publish(archive.0.clone(), bytes.into()).await?.await?;
    assert!(
        redrive(&d.js, &store, &archive, id, "wrong", 0, &sink)
            .await
            .is_err()
    );
    assert!(
        redrive(&d.js, &store, &archive, id, "lease_exhausted", 0, &Down)
            .await
            .is_err()
    );
    redrive(&d.js, &store, &archive, id, "lease_exhausted", 0, &sink).await?;
    assert_eq!(store.inspect(1).await?[0].redrives, 1);
    d.js.delete_stream(name).await?;
    d.js.delete_stream(archive.0).await?;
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
