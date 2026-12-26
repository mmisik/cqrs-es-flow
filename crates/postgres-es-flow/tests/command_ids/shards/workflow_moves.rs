//! Phase 11.13. Only the worker creates workflows, intents and reply waits.
use super::*;
#[path = "online_load.rs"]
mod load;
use chrono::{DateTime, Utc};
use cqrs_es_flow::workflow::RemoteCommand;
use messages::{Message, Receiver, Reply};
use serde_json::Value;

#[derive(Serialize, Deserialize)]
#[serde(tag = "step", content = "state")]
enum Payment {
    Charge(bool),
    Waiting(Uuid, DateTime<Utc>),
    Reconcile(Uuid),
    Refunding(Uuid),
}

impl Sleeps for Payment {}
impl WorkflowState for Payment {
    fn step(&self) -> &'static str {
        match self {
            Self::Charge(_) => "Charge",
            Self::Waiting(..) => "Waiting",
            Self::Reconcile(_) => "Reconcile",
            Self::Refunding(_) => "Refunding",
        }
    }

    fn encode(&self) -> Result<Value, serde_json::Error> {
        encode_adjacent(self)
    }

    fn decode(step: &str, state: Value) -> Result<Self, cqrs_es_flow::error::StateDecodeError> {
        decode_adjacent(step, state)
    }

    fn is_compensating(&self) -> bool {
        matches!(self, Self::Reconcile(_) | Self::Refunding(_))
    }
}

struct Payments(PgPool);
impl Workflow for Payments {
    const NAME: &'static str = "moving_payments";
    type State = Payment;

    async fn step(
        &self,
        ctx: &StepCtx,
        state: Payment,
        _: Wake,
    ) -> Result<Next<Payment>, StepError> {
        use Payment::*;
        // Only the correlation carries a physical generation. Re-read it after every move.
        let command = |cause: Option<Uuid>| RemoteCommand {
            source: ctx.correlation_id().unwrap().into(),
            target: "gsouth/1/ledger".into(),
            kind: if cause.is_some() { "refund" } else { "charge" }.into(),
            cause,
            expires_at: None,
            payload: Value::Null,
        };
        let check = ctx.now() + chrono::Duration::seconds(1);
        Ok(match state {
            Charge(short) => {
                let deadline = if short {
                    check
                } else {
                    ctx.now() + chrono::Duration::hours(1)
                };
                Next::remote(Waiting(ctx.command_id(), deadline), command(None), check)
            }
            Waiting(id, deadline) if ctx.now() >= deadline => Next::go(Reconcile(id)),
            Waiting(id, _) | Reconcile(id) | Refunding(id) => {
                match messages::reply(&self.0, ctx.instance_id(), id)
                    .await
                    .map_err(StepError::transient)?
                {
                    None => Next::until(state, check),
                    Some(Reply::Applied) if matches!(state, Reconcile(_)) => {
                        Next::remote(Refunding(ctx.command_id()), command(Some(id)), check)
                    }
                    Some(Reply::Applied) => Next::done(),
                    Some(_) => Next::fail("unexpected payment outcome"),
                }
            }
        })
    }
}

struct Placed;
impl WorkflowStarter for Placed {
    type Workflow = Payments;
    const NAME: &'static str = "start_moving_payments";
    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }
    fn start(&self, e: &LogEvent) -> Option<Start<Payment>> {
        Some(
            Start::from_event::<Payments>(e, Payment::Charge(e.aggregate_id.ends_with("/late")))
                .correlated(e.aggregate_id.clone()),
        )
    }
}

struct Ledger;
impl Receiver for Ledger {
    fn accepts(&self, m: &Message) -> bool {
        m.workflow == Payments::NAME
            && m.command.target == "gsouth/1/ledger"
            && m.command.source.starts_with("gnorth/")
            && matches!(m.command.kind.as_str(), "charge" | "refund")
    }
    async fn apply(&self, c: &mut sqlx::PgConnection, m: &Message) -> Result<Reply, FlowError> {
        sqlx::query("INSERT INTO effects VALUES ($1,$2,$3,$4)")
            .bind(m.id)
            .bind(m.instance)
            .bind(&m.command.kind)
            .bind(m.command.cause)
            .execute(c)
            .await
            .unwrap();
        Ok(Reply::Applied)
    }
}

async fn drive(pool: &PgPool, clock: &ManualClock, condition: &str) {
    // Use one clock for both the workflow and due-item selection.
    // The dispatcher still observes real PostgreSQL delivery leases.
    let store = PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_use_worker_clock(true),
    );
    let worker = Worker::builder(store)
        .clock(clock.clone())
        .workflow(Payments(pool.clone()))
        .starter(Placed)
        .build()
        .unwrap();
    eventually(condition, Duration::from_secs(8), || async {
        worker.run_once().await.unwrap();
        sqlx::query_scalar::<_, bool>(condition)
            .fetch_one(pool)
            .await
            .unwrap()
    })
    .await;
}

async fn transfer(op: &Authority, g: i64) {
    let mut d = op.current().await.unwrap();
    assert_eq!(d.generation(), g);
    if g % 2 == 1 {
        for phase in [
            Phase::Planned,
            Phase::Fenced,
            Phase::Staged,
            Phase::Granted,
            Phase::Active,
        ] {
            d = op.advance(&d).await.unwrap();
            assert_eq!(d.phase(), phase);
        }
    } else {
        let limits = authority::CopyLimits {
            base_bytes: 8 << 20,
            journal_bytes: 8 << 20,
            batch_bytes: 1 << 20,
            bytes_per_second: 4 << 20,
            pause_ms: 30000,
        };
        let id = op.start_online(&d, limits).await.unwrap();
        while op.copy_online(&d, id).await.unwrap().remaining > 0 {}
        d = op.finish_online(&d, id).await.unwrap();
        op.discard_online(&d, id).await.unwrap();
    }
    assert_eq!(d.generation(), g + 1);
}

async fn installation() -> (Endpoint, Endpoint, Authority) {
    let (a, b, c) = tokio::join!(endpoint("A"), endpoint("B"), endpoint("C"));
    for (shard, pool) in [&a, &b] {
        postgres_es_flow::migrate(pool).await.unwrap();
        setup(pool).await;
        soak::map(&a, &b, 1)
            .provision(&shard.name, pool)
            .await
            .unwrap();
    }
    let initial = soak::router(&a, &b, 1).await;
    for name in ["A", "B"] {
        initial.install_messages(name).await.unwrap();
    }
    let op = Authority::new(c, a.clone(), b.clone()).unwrap();
    op.install_stopped("north", 1).await.unwrap();
    // Deliberately allow duplicate effects so they fail the final comparison.
    sqlx::query("CREATE TABLE effects(id uuid, instance uuid, kind text, cause uuid)")
        .execute(&b.1)
        .await
        .unwrap();
    (a, b, op)
}

#[tokio::test]
#[ignore = "requires fresh primaries via tests/topology/shards.py --workflow-moves"]
async fn round_trip() {
    let (a, b, op) = installation().await;
    let clock = ManualClock::new(Utc::now());
    for name in ["late", "timely"] {
        orders(&a.1)
            .execute(&format!("gnorth/1/{name}"), OrderCmd::Place)
            .await
            .unwrap();
    }
    drive(
        &a.1,
        &clock,
        "SELECT count(*)=2 FROM flow_outbox WHERE reply IS NULL",
    )
    .await;
    let charges: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT o.id,s.id FROM flow_outbox o JOIN flow_sagas s ON s.id=o.instance_id
         WHERE s.step='Waiting' ORDER BY s.correlation_id",
    )
    .fetch_all(&a.1)
    .await
    .unwrap();
    assert_eq!(charges.len(), 2);
    async fn placed_id(pool: &sqlx::PgPool, generation: i64) -> Uuid {
        sqlx::query_scalar("SELECT event_id FROM flow_log WHERE aggregate_id=$1 AND sequence=1")
            .bind(format!("gnorth/{generation}/late"))
            .fetch_one(pool)
            .await
            .unwrap()
    }
    let original = placed_id(&a.1, 1).await;
    // Pending sends become local. Lose both acknowledgements after commit.
    transfer(&op, 1).await;
    assert_eq!(placed_id(&b.1, 2).await, original);
    let local = soak::router(&a, &b, 2).await;
    sqlx::raw_sql("CREATE FUNCTION lose_ack() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$;
        CREATE TRIGGER lose_ack BEFORE UPDATE OF reply ON flow_outbox FOR EACH ROW EXECUTE FUNCTION lose_ack()")
        .execute(&b.1).await.unwrap();
    for _ in 0..2 {
        assert!(local.dispatch("B", "B", &Ledger).await.is_err());
    }
    sqlx::raw_sql("DROP TRIGGER lose_ack ON flow_outbox; DROP FUNCTION lose_ack()")
        .execute(&b.1)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM effects")
            .fetch_one(&b.1)
            .await
            .unwrap(),
        2
    );
    // Split the inbox and outbox again. Only the short deadline expires.
    transfer(&op, 2).await;
    assert_eq!(placed_id(&a.1, 3).await, original);
    clock.advance(Duration::from_secs(2));
    drive(
        &a.1,
        &clock,
        "SELECT count(*)=1 FROM flow_sagas WHERE step='Reconcile'",
    )
    .await;
    let remote = soak::router(&a, &b, 3).await;
    for _ in 0..2 {
        eventually(
            "redeliver after the real lease expires",
            Duration::from_secs(15),
            || async { remote.dispatch("A", "B", &Ledger).await.unwrap() },
        )
        .await;
    }
    // Carry both durable replies before either workflow can read them.
    transfer(&op, 3).await;
    clock.advance(Duration::from_secs(2));
    drive(
        &b.1,
        &clock,
        "SELECT count(*)=1 FROM flow_outbox WHERE reply IS NULL",
    )
    .await;
    let refund: Uuid =
        sqlx::query_scalar("SELECT id FROM flow_outbox WHERE reply IS NULL AND instance_id=$1")
            .bind(charges[0].1)
            .fetch_one(&b.1)
            .await
            .unwrap();
    // A refund created while colocated must dispatch remotely after return.
    transfer(&op, 4).await;
    let final_router = soak::router(&a, &b, 5).await;
    assert!(final_router.dispatch("A", "B", &Ledger).await.unwrap());
    clock.advance(Duration::from_secs(2));
    drive(
        &a.1,
        &clock,
        "SELECT count(*)=2 FROM flow_sagas WHERE status='completed'",
    )
    .await;
    let mut expected = Vec::new();
    for &(id, instance) in &charges {
        expected.push((id, instance, String::from("charge"), None));
    }
    expected.push((
        refund,
        charges[0].1,
        String::from("refund"),
        Some(charges[0].0),
    ));
    expected.sort();
    let effects: Vec<(Uuid, Uuid, String, Option<Uuid>)> =
        sqlx::query_as("SELECT * FROM effects ORDER BY id")
            .fetch_all(&b.1)
            .await
            .unwrap();
    assert_eq!(effects, expected);
    let mut ids: Vec<_> = expected.iter().map(|row| row.0).collect();
    ids.sort();
    for (pool, query) in [
        (
            &a.1,
            "SELECT id FROM flow_outbox WHERE reply IS NOT NULL ORDER BY id",
        ),
        (
            &b.1,
            "SELECT id FROM flow_inbox WHERE reply IS NOT NULL ORDER BY id",
        ),
    ] {
        let actual: Vec<Uuid> = sqlx::query_scalar(query).fetch_all(pool).await.unwrap();
        assert_eq!(actual, ids);
    }
    assert!(sqlx::query_scalar::<_,bool>(
        "SELECT count(*)=2 AND bool_and(status='completed' AND correlation_id LIKE 'gnorth/5/%')
         AND (SELECT count(*)=3 AND bool_and(attempts=CASE WHEN id=$1 THEN 1 ELSE 2 END) FROM flow_outbox)
         AND NOT EXISTS(SELECT FROM flow_inbox)
         FROM flow_sagas"
    ).bind(refund).fetch_one(&a.1).await.unwrap());
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT NOT EXISTS(SELECT FROM flow_sagas) AND NOT EXISTS(SELECT FROM flow_outbox)
            AND (SELECT count(*)=3 FROM flow_inbox)"
        )
        .fetch_one(&b.1)
        .await
        .unwrap()
    );
}
