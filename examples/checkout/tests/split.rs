//! Run with python tests/topology/shards.py 16 --checkout on disposable primaries.
#![allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "split/qualification.rs"]
mod qualification;
use checkout::{
    domain::OrderCommand,
    pg::PgApp,
    split::{Billing, SplitCheckout, SplitStarter},
};
use chrono::Utc;
use cqrs_es_flow::{Handle, ManualClock, Worker};
use postgres_es_flow::{PgFlowStore, PgFlowStoreOptions, shards::*};
use sqlx::PgPool;
use std::{collections::BTreeMap, time::Duration};

async fn sql(pool: &PgPool, query: &str) {
    sqlx::raw_sql(query).execute(pool).await.unwrap();
}
async fn assert_scalar(pool: &PgPool, expected: i64, query: &str) {
    let actual: i64 = sqlx::query_scalar(query).fetch_one(pool).await.unwrap();
    assert_eq!(actual, expected, "{query}");
}

async fn step(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT step FROM flow_sagas")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn place(app: &PgApp, id: &str, cents: u64) {
    Handle::new(app.orders.clone())
        .send(OrderCommand::Place {
            order_id: format!("gshop/1/{id}"),
            customer: "fixture".into(),
            total_cents: cents,
        })
        .await
        .unwrap();
}

// Terminate just the connection writing the selected row before COMMIT.
const TRAP: &str = "CREATE SEQUENCE trap_hits; CREATE FUNCTION crash() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN PERFORM nextval('trap_hits'); PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$";

use postgres_es_flow::shards::messages::{Message, Receiver, Reply, pending, redrive};
struct Increment(Reply);
impl Receiver for Increment {
    fn accepts(&self, m: &Message) -> bool {
        Billing.accepts(m)
    }
    async fn apply(
        &self,
        c: &mut sqlx::PgConnection,
        _: &Message,
    ) -> Result<Reply, cqrs_es_flow::FlowError> {
        sqlx::query("UPDATE effects SET n=n+1")
            .execute(c)
            .await
            .unwrap();
        Ok(self.0.clone())
    }
}

#[tokio::test]
#[ignore = "tests/topology/shards.py restarts each shard between phases"]
async fn split_checkout() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    let transfer = matches!(phase.as_str(), "seed" | "traffic" | "resume" | "recover");
    let fixture = Fixture::setup(&phase, transfer).await;
    match phase.as_str() {
        "seed" => fixture.seed().await,
        "traffic" => fixture.traffic().await,
        "resume" => fixture.resume().await,
        "recover" => fixture.recover().await,
        "before_source" => fixture.before_source().await,
        "after_source" => fixture.after_source().await,
        "before_destination" => fixture.before_destination().await,
        "before_ack" => fixture.before_ack().await,
        "after_ack" => fixture.after_ack().await,
        "finish" => fixture.finish().await,
        _ => panic!("invalid drill phase"),
    }
}

const RETRY: &str = "UPDATE flow_outbox SET ready_at=clock_timestamp() WHERE reply IS NULL";

struct Fixture {
    source: PgPool,
    billing: PgPool,
    router: Router<PgFlowStore>,
    app: PgApp,
    worker: Worker,
    clock: ManualClock,
}

impl Fixture {
    async fn setup(phase: &str, transfer: bool) -> Self {
        let first = matches!(phase, "before_source" | "seed");
        let moved = matches!(phase, "resume" | "recover");
        let revision = if moved { 2 } else { 1 };
        let mut stores = BTreeMap::new();
        let mut shards = vec![];
        let mut routes = vec![];
        let mut participants = vec![("A", "shop"), ("B", "billing")];
        if !transfer {
            participants.push(("C", "offline"));
        }
        for (name, group) in participants {
            let pool = PgPool::connect(&std::env::var(format!("FLOW_URL_{name}")).unwrap())
                .await
                .unwrap();
            shards.push(Shard {
                name: name.into(),
                system: std::env::var(format!("FLOW_SYSTEM_{name}"))
                    .unwrap()
                    .parse()
                    .unwrap(),
                database: "flow".into(),
            });
            routes.push(Placement {
                owner: Owner::Group(group.into()),
                shard: name.into(),
                generation: 1,
            });
            if first {
                PgApp::install(pool.clone()).await.unwrap();
                if name == "B" && !transfer {
                    sql(&pool, postgres_es_flow::snapshot::SNAPSHOTS_DDL).await;
                }
                sql(&pool, TRAP).await;
            }
            stores.insert(
                name.to_string(),
                PgFlowStore::with_options(
                    pool,
                    PgFlowStoreOptions::default().with_use_worker_clock(true),
                ),
            );
        }
        let map = Ownership::new(revision, shards, routes).unwrap();
        let (source, billing) = (stores["A"].pool().clone(), stores["B"].pool().clone());
        if first {
            map.provision("A", &source).await.unwrap();
            map.provision("B", &billing).await.unwrap();
            if !transfer {
                map.provision("C", stores["C"].pool()).await.unwrap();
            }
        }
        let router = map.connect(stores, |store| store).await.unwrap();
        let home = router.group(revision, "shop", 1, "late").unwrap();
        let app = PgApp::install(source.clone()).await.unwrap();
        let offset = match phase {
            "before_source" | "seed" | "traffic" | "resume" | "recover" => 0,
            "after_source" | "before_destination" | "before_ack" => 1800,
            _ => 25 * 3600,
        };
        let clock = ManualClock::new(Utc::now() + chrono::Duration::seconds(offset));
        let worker = Worker::builder(home.app.clone())
            .clock(clock.clone())
            .workflow(SplitCheckout {
                home: source.clone(),
                orders: Handle::new(app.orders.clone()),
                window: chrono::Duration::minutes(15),
            })
            .typed_event_handler::<checkout::domain::Order, _>(checkout::projection::OrderSummary)
            .starter(SplitStarter);
        // Transfer exercises scheduled and cancelled rows only. Never register
        // an owner that can expire the order behind the split workflow's back.
        let worker = if transfer {
            worker.typed_event_handler::<checkout::domain::Order, _>(
                checkout::deadline::ExpiryScheduler {
                    expire_after: chrono::Duration::days(1),
                },
            )
        } else {
            worker
        };
        let worker = worker.build().unwrap();
        Self {
            source,
            billing,
            router,
            app,
            worker,
            clock,
        }
    }

    async fn deliver(&self) -> Result<bool, cqrs_es_flow::FlowError> {
        self.router.dispatch("A", "B", &Billing).await
    }

    #[allow(clippy::print_stdout)] // The transfer driver reads the receipt from stdout.
    async fn seed(&self) {
        let home = self.router.group(1, "shop", 1, "late").unwrap();
        self.router.install_messages("A").await.unwrap();
        self.router.install_messages("B").await.unwrap();
        let sent = home
            .send(
                |_| Handle::new(self.app.orders.clone()),
                OrderCommand::Place {
                    order_id: home.id.clone(),
                    customer: "fixture".into(),
                    total_cents: 500,
                },
                uuid::Uuid::from_u128(42),
            )
            .await
            .unwrap();
        println!(
            "RECEIPT {}",
            self.router.token(&sent).await.unwrap().unwrap()
        );
        self.worker.run_once().await.unwrap();
        assert!(self.deliver().await.unwrap());
        // Lost acknowledgement. The billing effect has already committed.
        sql(
            &self.source,
            "UPDATE flow_outbox SET reply=NULL,ready_at=clock_timestamp();
               INSERT INTO events VALUES ('Private','gshop/1/remove',1,'Secret','1','{}','{}')",
        )
        .await;
    }

    async fn traffic(&self) {
        sql(
            &self.source,
            "BEGIN; DELETE FROM events WHERE aggregate_type='Private';
                 SELECT * FROM flow_erase_aggregate('Private','gshop/1/remove'); COMMIT",
        )
        .await;
        place(&self.app, "new", 600).await;
        self.worker.run_once().await.unwrap();
        assert_scalar(
            &self.source,
            2,
            "SELECT count(*) FROM flow_outbox WHERE reply IS NULL",
        )
        .await;
        // The late order polls on a timer. Arm an additional wake hint for a
        // new event on the other stream, after its reservation is visible.
        sql(&self.source,"INSERT INTO flow_waits(instance_id,kind,aggregate_type,aggregate_id,transition,after_snapshot)
                SELECT instance_id,'hint','Order','gshop/1/new',s.transitions,pg_current_snapshot()
                FROM flow_outbox o JOIN flow_sagas s ON s.id=o.instance_id
                WHERE message->'command'->>'source'='gshop/1/late';
                UPDATE flow_sagas SET run_at=now()+interval '1 hour' WHERE id IN (SELECT instance_id FROM flow_waits)").await;
    }

    fn reject_old_route(&self) {
        assert!(self.router.group(1, "shop", 1, "late").is_err());
        let old: ShardToken = std::env::var("FLOW_RECEIPT").unwrap().parse().unwrap();
        assert!(self.router.validate(&old).is_err());
    }

    async fn resume(&self) {
        self.reject_old_route();
        assert_scalar(
            &self.source,
            2,
            "SELECT count(*) FROM flow_waits w JOIN flow_log l USING(aggregate_type,aggregate_id)
                    WHERE pg_visible_in_snapshot(l.tx,w.after_snapshot)",
        )
        .await;
        assert_scalar(
            &self.source,
            2,
            "SELECT count(*) FROM flow_deadlines WHERE status='scheduled' AND generation=1",
        )
        .await;
        assert_scalar(&self.source, 0, "SELECT count(*) FROM order_summary").await;
        assert!(self.deliver().await.unwrap());
    }

    async fn recover(&self) {
        self.reject_old_route();
        while self.deliver().await.unwrap() {}
        self.clock.advance(Duration::from_secs(10));
        self.worker.run_once().await.unwrap();
        assert_scalar(&self.source, 0, "SELECT count(*) FROM flow_waits").await;
        assert_scalar(
            &self.source,
            2,
            "SELECT count(*) FROM flow_deadlines WHERE status='cancelled'",
        )
        .await;
        assert_scalar(
            &self.source,
            2,
            "SELECT count(*) FROM flow_sagas WHERE status='completed'",
        )
        .await;
        assert_scalar(
            &self.source,
            2,
            "SELECT count(*) FROM order_summary WHERE status='confirmed'",
        )
        .await;
        assert_scalar(
            &self.source,
            2,
            "SELECT count(*) FROM events WHERE sequence=3 AND event_type='Confirmed'",
        )
        .await;
        assert_scalar(&self.source, 6, "SELECT count(*) FROM events").await;
        assert_scalar(&self.source, 6, "SELECT count(*) FROM flow_log").await;
        assert_scalar(
            &self.billing,
            2,
            "SELECT count(*) FROM events WHERE event_type='Charged'",
        )
        .await;
        assert_scalar(&self.billing, 2, "SELECT count(*) FROM flow_inbox").await;
    }

    async fn before_source(&self) {
        self.router.install_messages("A").await.unwrap();
        self.router.install_messages("B").await.unwrap();
        self.router.install_messages("C").await.unwrap();
        // Invalidate the token returned to the worker before it can persist
        // its decision, as if a second worker had reclaimed the step.
        sql(
            &self.source,
            "CREATE FUNCTION steal() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN UPDATE flow_sagas SET claim_token=gen_random_uuid() WHERE id=NEW.id;
            RETURN NEW; END $$;
            CREATE TRIGGER steal_claim AFTER UPDATE ON flow_sagas FOR EACH ROW
            WHEN (NEW.step='Charge' AND NEW.status='running' AND OLD.status<>'running')
            EXECUTE FUNCTION steal()",
        )
        .await;
        place(&self.app, "late", 500).await;
        self.worker.run_once().await.unwrap();
        assert_eq!(step(&self.source).await, "Charge");
        assert_scalar(&self.source, 0, "SELECT count(*) FROM flow_outbox").await;
        sql(&self.source, "DROP TRIGGER steal_claim ON flow_sagas").await;
        for (index, (table, event)) in [
            ("flow_outbox", "INSERT"),
            ("flow_sagas", "UPDATE"),
            ("flow_history", "INSERT"),
        ]
        .into_iter()
        .enumerate()
        {
            let when = if table == "flow_outbox" {
                ""
            } else {
                "WHEN (NEW.step='Waiting')"
            };
            sql(
                &self.source,
                &format!(
                    "CREATE TRIGGER stop_source AFTER {event} ON {table}
                FOR EACH ROW {when} EXECUTE FUNCTION crash()"
                ),
            )
            .await;
            self.clock.advance(Duration::from_secs(360));
            self.worker.run_once().await.unwrap();
            assert_scalar(
                &self.source,
                index as i64 + 1,
                "SELECT last_value FROM trap_hits WHERE is_called",
            )
            .await;
            assert_eq!(step(&self.source).await, "Charge");
            assert_scalar(&self.source, 0, "SELECT count(*) FROM flow_outbox").await;
            assert_scalar(
                &self.source,
                0,
                "SELECT count(*) FROM flow_history WHERE step='Waiting'",
            )
            .await;
            sql(
                &self.source,
                &format!("DROP TRIGGER stop_source ON {table}"),
            )
            .await;
        }
    }

    async fn after_source(&self) {
        self.worker.run_once().await.unwrap();
        assert_eq!(step(&self.source).await, "Waiting");
        assert_scalar(&self.source,1,"SELECT count(*) FROM flow_sagas s JOIN flow_outbox o ON o.instance_id=s.id
            WHERE s.run_at IS NOT NULL AND s.transitions=o.transition+1 AND s.state::text LIKE '%'||o.id::text||'%'").await;
        assert_scalar(
            &self.source,
            1,
            "SELECT count(*) FROM flow_history WHERE step='Waiting'",
        )
        .await;
        assert_scalar(
            &self.source,
            1,
            "SELECT count(*) FROM flow_outbox WHERE reply IS NULL",
        )
        .await;
    }

    async fn before_destination(&self) {
        sql(&self.billing,"CREATE TRIGGER stop_dest AFTER UPDATE ON flow_inbox FOR EACH ROW EXECUTE FUNCTION crash()").await;
        assert!(self.deliver().await.is_err());
        assert_scalar(
            &self.billing,
            1,
            "SELECT last_value FROM trap_hits WHERE is_called",
        )
        .await;
        assert_scalar(&self.billing, 0, "SELECT count(*) FROM flow_inbox").await;
        assert_scalar(&self.billing, 0, "SELECT count(*) FROM events").await;
    }

    async fn before_ack(&self) {
        sql(&self.billing, "DROP TRIGGER stop_dest ON flow_inbox").await;
        sql(
            &self.source,
            "CREATE TRIGGER stop_ack AFTER UPDATE ON flow_outbox FOR EACH ROW
                WHEN (NEW.reply IS NOT NULL) EXECUTE FUNCTION crash()",
        )
        .await;
        sql(&self.source, RETRY).await;
        assert!(self.deliver().await.is_err());
        assert_scalar(
            &self.billing,
            1,
            "SELECT count(*) FROM events WHERE event_type='Charged'",
        )
        .await;
        assert_scalar(
            &self.billing,
            1,
            "SELECT count(*) FROM flow_inbox WHERE reply=to_jsonb('Applied'::text)",
        )
        .await;
        assert_scalar(
            &self.source,
            1,
            "SELECT count(*) FROM flow_outbox WHERE reply IS NULL",
        )
        .await;
    }

    async fn after_ack(&self) {
        assert_scalar(
            &self.source,
            4,
            "SELECT last_value FROM trap_hits WHERE is_called",
        )
        .await;
        sql(&self.source, "DROP TRIGGER stop_ack ON flow_outbox").await;
        // Home timeout while the earlier charge outcome is unknown.
        self.worker.run_once().await.unwrap();
        assert_eq!(step(&self.source).await, "Reconcile");
        assert_scalar(
            &self.source,
            1,
            "SELECT count(*) FROM events WHERE event_type='Cancelled'",
        )
        .await;
        sql(&self.source, RETRY).await;
        for (pool, statement) in [
            (&self.billing, "DELETE FROM flow_inbox"),
            (&self.source, "TRUNCATE flow_outbox"),
        ] {
            assert!(sqlx::query(statement).execute(pool).await.is_err());
        }
        // A reused key with altered payload cannot consume the old reply.
        sql(
            &self.source,
            "UPDATE flow_outbox SET message=jsonb_set(message,'{command,payload}','501')",
        )
        .await;
        assert!(self.deliver().await.is_err());
        sql(
            &self.source,
            "UPDATE flow_outbox SET message=jsonb_set(message,'{command,payload}','500')",
        )
        .await;
        sql(&self.source, RETRY).await;
        // An unsupported wire version consumes the last lease without delivery.
        sql(&self.source,"UPDATE flow_outbox SET attempts=attempt_limit-1,message=jsonb_set(message,'{version}','2')").await;
        assert!(self.deliver().await.is_err());
        let leased = pending(&self.source, "B").await.unwrap();
        assert!(!leased[0].exhausted);
        assert!(!redrive(&self.source, &leased[0]).await.unwrap());
        sql(&self.source,"UPDATE flow_outbox SET ready_at=clock_timestamp(),message=jsonb_set(message,'{version}','1')").await;
        assert!(!self.deliver().await.unwrap());
        let blocked = pending(&self.source, "B").await.unwrap();
        assert!(blocked[0].exhausted);
        let (first, second) = tokio::join!(
            redrive(&self.source, &blocked[0]),
            redrive(&self.source, &blocked[0])
        );
        assert_ne!(first.unwrap(), second.unwrap());
        let (left, right) = tokio::join!(self.deliver(), self.deliver());
        assert_ne!(left.unwrap(), right.unwrap());
        assert_scalar(
            &self.source,
            1,
            "SELECT count(*) FROM flow_outbox WHERE reply IS NOT NULL",
        )
        .await;
        assert_scalar(&self.billing, 1, "SELECT count(*) FROM events").await;
    }

    async fn reject_duplicate_admission(&self) {
        // A non-idempotent receiver makes any duplicate admission visible.
        sql(
            &self.billing,
            "CREATE TABLE effects(n int); INSERT INTO effects VALUES(0)",
        )
        .await;
        place(&self.app, "rejected", 600).await;
        self.worker.run_once().await.unwrap();
        assert!(
            self.router
                .dispatch("A", "B", &Increment(Reply::Rejected))
                .await
                .unwrap()
        );
        assert_scalar(&self.billing, 0, "SELECT n::bigint FROM effects").await;
        sql(&self.source,"UPDATE flow_outbox SET reply=NULL,ready_at=clock_timestamp() WHERE message->'command'->>'target'='gbilling/1/rejected'").await;
        assert!(
            self.router
                .dispatch("A", "B", &Increment(Reply::Applied))
                .await
                .unwrap()
        );
        assert_scalar(&self.billing, 0, "SELECT n::bigint FROM effects").await;
        place(&self.app, "counter", 600).await;
        self.worker.run_once().await.unwrap();
        assert!(
            self.router
                .dispatch("A", "B", &Increment(Reply::Applied))
                .await
                .unwrap()
        );
        // A successful zero-event delivery must also return its stored result.
        sql(&self.source,"UPDATE flow_outbox SET reply=NULL,ready_at=clock_timestamp() WHERE message->'command'->>'target'='gbilling/1/counter'").await;
        assert!(
            self.router
                .dispatch("A", "B", &Increment(Reply::Applied))
                .await
                .unwrap()
        );
        assert_scalar(&self.billing, 1, "SELECT n::bigint FROM effects").await;
        sql(
            &self.billing,
            "ALTER TABLE flow_inbox DROP CONSTRAINT flow_inbox_pkey",
        )
        .await;
        sql(&self.source,"UPDATE flow_outbox SET reply=NULL,ready_at=clock_timestamp() WHERE message->'command'->>'target'='gbilling/1/counter'").await;
        assert!(
            self.router
                .dispatch("A", "B", &Increment(Reply::Applied))
                .await
                .is_err()
        );
        assert_scalar(&self.billing, 1, "SELECT n::bigint FROM effects").await;
    }

    async fn refund_visible_charge(&self) {
        // This time the charge reply is visible throughout the outage.
        place(&self.app, "visible", 500).await;
        self.worker.run_once().await.unwrap();
        assert!(self.deliver().await.unwrap());
        self.clock.advance(Duration::from_secs(25 * 3600));
        self.worker.run_once().await.unwrap();
        assert!(self.deliver().await.unwrap());
        self.clock.advance(Duration::from_secs(5));
        self.worker.run_once().await.unwrap();
        assert!(!self.deliver().await.unwrap());
        assert_scalar(
            &self.source,
            5,
            "SELECT count(*) FROM flow_sagas WHERE status='completed'",
        )
        .await;
        assert_scalar(&self.source, 1, "SELECT count(*) FROM events WHERE event_type='Cancelled' AND aggregate_id='gshop/1/visible'").await;
        assert_scalar(&self.billing, 1, "SELECT count(*) FROM events WHERE event_type='Refunded' AND aggregate_id='gbilling/1/visible'").await;
    }

    async fn expire_command(&self) {
        // Simulate an admission deadline already in the past.
        place(&self.app, "expired", 100).await;
        self.worker.run_once().await.unwrap();
        sql(
            &self.source,
            "UPDATE flow_outbox SET message=jsonb_set(message,'{command,expires_at}',
               to_jsonb('2000-01-01T00:00:00Z'::text)) WHERE reply IS NULL",
        )
        .await;
        assert!(self.deliver().await.unwrap());
        assert_scalar(
            &self.billing,
            1,
            "SELECT count(*) FROM flow_inbox WHERE reply=to_jsonb('Expired'::text)",
        )
        .await;
        self.clock.advance(Duration::from_secs(5));
        self.worker.run_once().await.unwrap();
        assert_scalar(
            &self.source,
            4,
            "SELECT count(*) FROM flow_sagas WHERE status='completed'",
        )
        .await;
        assert_scalar(&self.billing, 3, "SELECT count(*) FROM events").await;
        assert_scalar(&self.billing, 3, "SELECT count(*) FROM flow_log").await;
        assert_scalar(&self.billing, 3, "SELECT count(*) FROM flow_commands").await;
        assert_scalar(&self.billing, 1, "SELECT count(*) FROM events WHERE event_type='Refunded' AND aggregate_id='gbilling/1/late'").await;
    }

    async fn finish(&self) {
        self.clock.advance(Duration::from_secs(5));
        self.worker.run_once().await.unwrap();
        assert_eq!(step(&self.source).await, "Refunding");
        // Deliver the newer charge before the older refund.
        place(&self.app, "paid", 600).await;
        place(&self.app, "refused", 0).await;
        self.worker.run_once().await.unwrap();
        sql(&self.source,"UPDATE flow_outbox SET ready_at='-infinity' WHERE message->'command'->>'target'='gbilling/1/paid'").await;
        assert!(self.deliver().await.unwrap());
        assert_scalar(
            &self.billing,
            0,
            "SELECT count(*) FROM events WHERE event_type='Refunded'",
        )
        .await;
        assert!(self.deliver().await.unwrap());
        assert!(self.deliver().await.unwrap());
        // Replay old charge and refund after their durable outcomes, in reverse order.
        sql(&self.source,"UPDATE flow_outbox SET reply=NULL,attempt_limit=attempt_limit+1,ready_at=clock_timestamp() WHERE message->'command'->>'target'='gbilling/1/late';
                    UPDATE flow_outbox SET ready_at='-infinity' WHERE message->'command'->>'kind'='refund.v1'").await;
        assert!(self.deliver().await.unwrap());
        assert!(self.deliver().await.unwrap());
        assert!(!self.deliver().await.unwrap());
        self.clock.advance(Duration::from_secs(5));
        self.worker.run_once().await.unwrap();
        assert_scalar(
            &self.source,
            3,
            "SELECT count(*) FROM flow_sagas WHERE status='completed'",
        )
        .await;
        assert_scalar(&self.source, 1, "SELECT count(*) FROM events WHERE event_type='Confirmed' AND aggregate_id='gshop/1/paid'").await;
        assert_scalar(&self.billing, 4, "SELECT count(*) FROM flow_inbox").await;
        self.expire_command().await;
        self.refund_visible_charge().await;
        self.race_timeout().await;
        self.maintenance().await;
        self.snapshot_replay().await;
        self.isolate_outage().await;
        self.reject_duplicate_admission().await;
    }
}

#[test]
fn message_contract() {
    use cqrs_es_flow::workflow::StepCtx;
    let fixtures: serde_json::Value = serde_json::from_str(include_str!("messages.json")).unwrap();
    let decode = |key: &str| {
        let wire = fixtures[key].clone();
        let m: Message = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&m).unwrap(), wire);
        assert!(Billing.accepts(&m));
        assert_eq!(
            m.id,
            StepCtx::transition_command_id(m.instance, m.transition, 0)
        );
        assert!(!format!("{m:?}").contains("gshop/1/example"));
        assert!(!format!("{m:?}").contains("500"));
        m
    };
    let mut charge = decode("command");
    let refund = decode("compensation");
    assert_eq!(refund.command.cause, Some(charge.id));
    assert_ne!(charge.id, refund.id);
    assert_eq!(
        fixtures["reply"],
        serde_json::json!({"origin":charge.origin,"id":charge.id,"reply":Reply::Applied})
    );
    charge.command.kind = "charge.v2".into();
    assert!(!Billing.accepts(&charge));
    charge.command.kind = "charge.v1".into();
    charge.command.target = "gbilling/1/other".into();
    assert!(!Billing.accepts(&charge));
    let mut unknown = fixtures["command"].clone();
    unknown["command"]["unexpected"] = true.into();
    assert!(serde_json::from_value::<Message>(unknown).is_err());
}

struct SnapshotReceiver {
    repo: postgres_es_flow::snapshot::PgSnapshotRepository,
    token: String,
}

impl Receiver for SnapshotReceiver {
    fn accepts(&self, m: &Message) -> bool {
        Billing.accepts(m)
            && m.command.target == "gbilling/1/snapshot"
            && m.command.kind == "charge.v1"
    }

    async fn apply(
        &self,
        conn: &mut sqlx::PgConnection,
        m: &Message,
    ) -> Result<Reply, cqrs_es_flow::FlowError> {
        use cqrs_es_flow::FlowError;
        use cqrs_es_flow_snapshot::{CommitRequest, SnapshotWrite};
        use sqlx::Connection;
        let events = [cqrs_es::persist::SerializedEvent::new(
            m.command.target.clone(),
            1,
            "Billing".into(),
            "Charged".into(),
            "1".into(),
            m.command.payload.clone(),
            serde_json::json!({"flow.command_id":m.id.to_string()}),
        )];
        let mut tx = conn.begin().await.map_err(FlowError::storage)?;
        self.repo
            .append_in_transaction(
                &mut tx,
                CommitRequest {
                    aggregate_type: "Billing",
                    aggregate_id: &m.command.target,
                    expected_head: 0,
                    expected_tail_from: 0,
                    expected_tail_token: &self.token,
                    events: &events,
                    expected_snapshot: None,
                    verify_loaded_snapshot: false,
                    discard_invalid_snapshot: false,
                    new_snapshot: Some(SnapshotWrite {
                        last_sequence: 1,
                        schema_version: 1,
                        state: m.command.payload.clone(),
                    }),
                },
            )
            .await
            .map_err(FlowError::storage)?;
        tx.commit().await.map_err(FlowError::storage)?;
        Ok(Reply::Applied)
    }
}

impl Fixture {
    async fn snapshot_replay(&self) {
        use cqrs_es_flow_snapshot::SnapshotRepository;
        use postgres_es_flow::snapshot::PgSnapshotRepository;
        let id = "gbilling/1/snapshot";
        let repo = PgSnapshotRepository::new(self.billing.clone());
        let token = repo
            .load_full_stream("Billing", id)
            .await
            .unwrap()
            .stream_token;
        let receiver = SnapshotReceiver { repo, token };
        place(&self.app, "snapshot", 725).await;
        self.worker.run_once().await.unwrap();
        sql(&self.billing,"CREATE TRIGGER stop_snapshot AFTER UPDATE ON flow_inbox FOR EACH ROW EXECUTE FUNCTION crash()").await;
        assert!(self.router.dispatch("A", "B", &receiver).await.is_err());
        assert_scalar(&self.billing, 2, "SELECT last_value FROM trap_hits").await;
        assert_scalar(&self.billing, 0, "SELECT count(*) FROM aggregate_snapshots").await;
        assert_scalar(
            &self.billing,
            0,
            "SELECT count(*) FROM events WHERE aggregate_id='gbilling/1/snapshot'",
        )
        .await;
        sql(&self.billing, "DROP TRIGGER stop_snapshot ON flow_inbox").await;
        sql(&self.source, RETRY).await;
        assert!(self.router.dispatch("A", "B", &receiver).await.unwrap());
        sql(&self.source,"UPDATE flow_outbox SET reply=NULL,ready_at=clock_timestamp() WHERE message->'command'->>'target'='gbilling/1/snapshot'").await;
        assert!(self.router.dispatch("A", "B", &receiver).await.unwrap());
        let loaded = receiver
            .repo
            .load_snapshot_stream("Billing", id, 1)
            .await
            .unwrap();
        assert_eq!(loaded.head_sequence, 1);
        assert!(loaded.events.is_empty());
        assert_eq!(loaded.snapshot.unwrap().state, Some(serde_json::json!(725)));
        assert_scalar(
            &self.billing,
            1,
            "SELECT count(*) FROM flow_log WHERE aggregate_id='gbilling/1/snapshot'",
        )
        .await;
    }
}
