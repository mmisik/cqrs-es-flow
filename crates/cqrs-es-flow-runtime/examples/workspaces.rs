//! Run against disposable PostgreSQL and JetStream instances only.
//! The application provisions the demo resources. The driver only verifies them.
use async_nats::jetstream::{self, consumer::pull, stream};
use cqrs_es_flow::{
    Filter, LogEvent,
    messaging::{delivery::*, publication::*, recoverable::*, *},
};
use cqrs_es_flow_runtime::{Metrics, Settings, Workers};
use nats_es_flow::{JetStreamPublisher, driver::*};
use postgres_es_flow::messaging::{self, Commands, PgMessaging, publication::Publication};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Provision(Uuid);
#[derive(Serialize, Deserialize)]
struct Ready(Uuid);
impl Message for Provision {
    const KIND: &'static str = "Provision";
    const ROUTE: &'static str = "demo.provision";
    const VERSION: u16 = 1;
}
impl Message for Ready {
    const KIND: &'static str = "Ready";
    const ROUTE: &'static str = "demo.ready";
    const VERSION: u16 = 1;
}

struct Wire;
impl Probe for Wire {
    fn probe(&self, b: &[u8]) -> (Option<Uuid>, Option<String>) {
        serde_json::from_slice::<Envelope>(b).map_or((None, None), |m| (Some(m.id), Some(m.key)))
    }
}
impl Admission<Envelope> for Wire {
    fn authorized(&self, m: &Envelope) -> bool {
        m.source == "launcher"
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
impl DeadLetters for Wire {
    fn record_stream(&self) -> &str {
        "DEMO"
    }
    fn replay_stream(&self) -> &str {
        "DEMO"
    }
    fn record_subject(&self) -> &str {
        "demo.errors"
    }
    fn replay_subject(&self, id: Uuid) -> String {
        format!("demo.archive.{id}")
    }
    fn record_body(&self, r: DeadLetter<'_>) -> Result<Vec<u8>, BoxError> {
        Ok(serde_json::to_vec(&(r.message_id, r.code))?)
    }
}
/// Simulates an independent service. Each write commits outside the inbox transaction.
struct Service {
    pool: PgPool,
    crash: AtomicBool,
    offline: Arc<AtomicBool>,
}
impl CommandHandler for Service {
    type Message = Envelope;
    type Response = (Terminal, Ready);
    type Code = ();
    const CODES: &'static [((), &'static str)] = &[((), "offline")];
    async fn business_key(&self, m: &Envelope) -> Result<String, ()> {
        Ok(m.decode::<Provision>().ok_or(())?.0.to_string())
    }
    fn ordering_key(&self, m: &Envelope) -> String {
        m.key.clone()
    }
    async fn recover(&self, m: &Envelope, attempt: Attempt) -> Result<Option<Self::Response>, ()> {
        let id = m.decode::<Provision>().ok_or(())?.0;
        let found: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT FROM demo_resources WHERE id=$1)")
                .bind(id)
                .fetch_one(&self.pool)
                .await
                .map_err(|_| ())?;
        // Force a lost lease after recovering evidence. The stale attempt must never publish.
        if found && attempt.delivery_count == 2 {
            sqlx::query(
                "UPDATE flow_command_inbox
            SET lease_expires_at=clock_timestamp()
            WHERE message_id=$1 AND lease_owner=$2",
            )
            .bind(m.id)
            .bind(attempt.lease.owner)
            .execute(&self.pool)
            .await
            .map_err(|_| ())?;
            return Ok(Some((Terminal::Failed, Ready(Uuid::nil()))));
        }
        Ok(found.then_some((Terminal::Completed, Ready(id))))
    }
    async fn execute(&self, m: &Envelope, _: Attempt) -> Outcome<Self::Response, ()> {
        let Some(Provision(id)) = m.decode::<Provision>() else {
            return Outcome::Transient(());
        };
        if self.offline.load(SeqCst)
            || sqlx::query("INSERT INTO demo_resources VALUES ($1) ON CONFLICT DO NOTHING")
                .bind(id)
                .execute(&self.pool)
                .await
                .is_err()
        {
            return Outcome::Transient(());
        }
        if self.crash.swap(false, SeqCst) {
            panic!("simulated crash after independent commit")
        }
        Outcome::Done((Terminal::Completed, Ready(id)))
    }
}
struct MappingDemo(AtomicBool);
impl Mapping for MappingDemo {
    const SUBSCRIPTION: &'static str = "demo.workspaces";
    type Public = ();
    type Connection = PgConnection;
    fn filter(&self) -> Filter {
        Filter::all()
    }
    fn public(&self, a: &str, e: &str) -> Option<()> {
        (a == "Workspace" && e == "Created").then_some(())
    }
    async fn map(&self, _: (), event: &LogEvent, _: &mut PgConnection) -> Result<Mapped, MapError> {
        if self.0.load(SeqCst) {
            return Err(MapError::Malformed("unsupported"));
        }
        Ok(Mapped::Facts(vec![Draft {
            kind: Ready::KIND,
            version: 1,
            body: event.payload.clone(),
            occurred_at: None,
        }]))
    }
}
async fn wait_for(
    mut condition: impl AsyncFnMut() -> Result<bool, BoxError>,
) -> Result<(), BoxError> {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !condition().await? {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok::<_, BoxError>(())
    })
    .await?
}
async fn demo(pool: PgPool, js: jetstream::Context) -> Result<(), BoxError> {
    postgres_es_flow::migrate(&pool).await?;
    messaging::migrate(&pool).await?;
    messaging::migrate_commands(&pool).await?;
    sqlx::query("CREATE TABLE demo_resources(id uuid PRIMARY KEY)")
        .execute(&pool)
        .await?;
    let store = Commands::new(pool.clone()).await?;
    let mut stream = js
        .create_stream(stream::Config {
            name: "DEMO".into(),
            subjects: vec!["demo.>".into()],
            ..Default::default()
        })
        .await?;
    let _: jetstream::consumer::PullConsumer = stream
        .create_consumer(pull::Config {
            durable_name: Some("provision".into()),
            filter_subject: Provision::ROUTE.into(),
            ack_wait: Duration::from_secs(2),
            ..Default::default()
        })
        .await?;
    let offline = Arc::new(AtomicBool::new(false));
    let executor = Executor {
        protocol: JsonProtocol::<Provision, Ready, 123>::new("provisioner"),
        handler: Service {
            pool: pool.clone(),
            crash: AtomicBool::new(true),
            offline: offline.clone(),
        },
        admission: Wire,
        policy: Policy {
            lease: Duration::from_millis(300),
            limit: 3,
            defer: Duration::from_millis(100),
            initial: Duration::from_millis(50),
            ..Default::default()
        },
    };
    let mut d = Durable::for_command("DEMO", "provision", &executor)?;
    d.retry = Duration::from_millis(400);
    d.expiry = Duration::from_millis(500);
    let mut wrong = d.clone();
    wrong.filter = "demo.other".into();
    assert!(wrong.verify(&js).await.is_err());
    let mut workers = Workers::default();
    let stop = CancellationToken::new();
    let (check, ctx, db, subject) = (js.clone(), js.clone(), store.clone(), d.clone());
    workers.command(
        "provision",
        None,
        executor,
        async move {
            subject.verify(&check).await?;
            Ok(())
        },
        move |exec, stop, progress| async move {
            let driver = Driver {
                js: ctx.clone(),
                durable: d,
                stop,
                progress,
                gate: Gate::default(),
                observer: Arc::new(cqrs_es_flow::messaging::observation::Metrics),
                archive: Some(Arc::new(Wire)),
            };
            driver
                .commands(&exec, &db, &JetStreamPublisher(ctx), &Wire, |m| {
                    m.headers.as_ref()?.get("Replay")?.as_str().parse().ok()
                })
                .await
        },
    );
    let supervisor = workers.run(stop.clone(), |_| Arc::new(|| {}), &Metrics);
    let scenario = async {
        let id = Uuid::new_v4();
        let command = |id| -> Result<Vec<u8>, BoxError> {
            Ok(serde_json::to_vec(&Envelope::new(
                "launcher",
                id,
                &id.to_string(),
                &Provision(id),
            )?)?)
        };
        let raw = command(id)?;
        js.publish(Provision::ROUTE, raw.clone().into())
            .await?
            .await?;
        wait_for(async || {
            Ok(store
                .inspect(2)
                .await?
                .iter()
                .any(|r| r.published_at.is_some()))
        })
        .await?;
        let row = store.inspect(1).await?.pop().ok_or("missing answer")?;
        assert!(matches!(
            row.result.map(|r| r.answer.state),
            Some(Terminal::Completed)
        ));
        assert_eq!(row.attempts, 3);
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Replay", Uuid::new_v4().to_string());
        js.publish_with_headers(Provision::ROUTE, headers, raw.into())
            .await?
            .await?;
        wait_for(async || Ok(stream.info().await?.state.messages >= 4)).await?;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM demo_resources")
                .fetch_one(&pool)
                .await?,
            1
        );
        offline.store(true, SeqCst);
        let second = Uuid::new_v4();
        js.publish(Provision::ROUTE, command(second)?.into())
            .await?
            .await?;
        wait_for(async || {
            Ok(stream
                .get_last_raw_message_by_subject("demo.errors")
                .await
                .is_ok())
        })
        .await?;
        offline.store(false, SeqCst);
        let sink = JetStreamPublisher(js.clone());
        redrive(&js, &store, &Wire, second, "offline", 0, &sink).await?;
        wait_for(async || {
            Ok(store
                .inspect(2)
                .await?
                .iter()
                .filter(|r| r.published_at.is_some())
                .count()
                == 2)
        })
        .await?;
        let pg = PgMessaging(pool.clone());
        let publisher = Publication {
            store: pg.clone(),
            translator: Translator {
                mapping: MappingDemo(AtomicBool::new(true)),
                facts: Facts::new(
                    "provisioner",
                    vec![Entry::new::<Ready>(true)],
                    4096,
                    Codec::JSON,
                )?,
            },
        };
        let event_id = Uuid::new_v4();
        let mut c = pool.acquire().await?;
        sqlx::query(
            "INSERT INTO flow_log(aggregate_type, aggregate_id, sequence, event_type,
                event_version, payload, metadata, event_id)
            VALUES('Workspace', $1, 1, 'Created', '1', $2, '{}', $3)",
        )
        .bind(id.to_string())
        .bind(serde_json::json!(id))
        .bind(event_id)
        .execute(&mut *c)
        .await?;
        let event = LogEvent::new(
            cqrs_es_flow::LogPosition::new(1, 1),
            "Workspace",
            id.to_string(),
            1,
            "Created",
            serde_json::json!(id),
            chrono::Utc::now(),
        )
        .with_event_id(event_id);
        publisher.apply(&mut c, &event).await?;
        let row = pg.list(true, 1).await?.pop().ok_or("missing violation")?;
        publisher.translator.mapping.0.store(false, SeqCst);
        let repaired = publisher
            .resolve(&mut c, row.id, Resolution::Repaired, "mapping enabled")
            .await?
            .map_err(|refusal| format!("repair refused: {refusal:?}"))?;
        assert_eq!(repaired, 1);
        publisher.apply(&mut c, &event).await?;
        let settings = Settings::default();
        assert_eq!(
            settings
                .drain(&pg, &sink, &publisher.translator.facts, 10, &Metrics)
                .await?,
            1
        );
        assert!(pg.list(true, 1).await?.is_empty());
        stop.cancel();
        Ok::<_, BoxError>(())
    };
    tokio::try_join!(supervisor, scenario)?;
    Ok(())
}
#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    let js = jetstream::new(async_nats::connect(std::env::var("NATS_URL")?).await?);
    demo(pool, js).await
}
