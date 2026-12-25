//! Run with python benchmarks/shards.py 16 --checkout on disposable primaries.
#![allow(clippy::unwrap_used, clippy::expect_used)]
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
async fn count(pool: &PgPool, query: &str) -> i64 {
    sqlx::query_scalar(query).fetch_one(pool).await.unwrap()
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

#[tokio::test]
#[ignore = "benchmarks/shards.py restarts each shard between phases"]
async fn split_checkout() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    let first = matches!(phase.as_str(), "before_source" | "seed");
    let moved = matches!(phase.as_str(), "resume" | "recover");
    let revision = if moved { 2 } else { 1 };
    let mut stores = BTreeMap::new();
    let mut shards = vec![];
    let mut routes = vec![];
    for (name, group) in [("A", "shop"), ("B", "billing")] {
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
    let (a, b) = (stores["A"].pool().clone(), stores["B"].pool().clone());
    if first {
        map.provision("A", &a).await.unwrap();
        map.provision("B", &b).await.unwrap();
    }
    let router = map.connect(stores, |store| store).await.unwrap();
    let home = router.group(revision, "shop", 1, "late").unwrap();
    let app = PgApp::install(a.clone()).await.unwrap();
    let offset = match phase.as_str() {
        "before_source" | "seed" | "traffic" | "resume" | "recover" => 0,
        "after_source" | "before_destination" | "before_ack" => 600,
        _ => 2400,
    };
    let clock = ManualClock::new(Utc::now() + chrono::Duration::seconds(offset));
    let worker = Worker::builder(home.app.clone())
        .clock(clock.clone())
        .workflow(SplitCheckout {
            home: a.clone(),
            orders: Handle::new(app.orders.clone()),
            window: chrono::Duration::minutes(15),
        })
        .typed_event_handler::<checkout::domain::Order, _>(checkout::projection::OrderSummary)
        .typed_event_handler::<checkout::domain::Order, _>(checkout::deadline::ExpiryScheduler {
            expire_after: chrono::Duration::days(1),
        })
        .deadline_owner(checkout::deadline::order_expiry_owner(Handle::new(
            app.orders.clone(),
        )))
        .starter(SplitStarter)
        .build()
        .unwrap();
    let deliver = || router.dispatch("A", "B", &Billing);
    let retry = "UPDATE flow_outbox SET ready_at=clock_timestamp() WHERE reply IS NULL";
    match phase.as_str() {
        // Ownership transfer phases run in separate processes on disposable databases.
        "seed" => {
            router.install_messages("A").await.unwrap();
            router.install_messages("B").await.unwrap();
            let sent = home
                .send(
                    |_| Handle::new(app.orders.clone()),
                    OrderCommand::Place {
                        order_id: home.id.clone(),
                        customer: "fixture".into(),
                        total_cents: 500,
                    },
                    uuid::Uuid::from_u128(42),
                )
                .await
                .unwrap();
            println!("RECEIPT {}", router.token(&sent).await.unwrap().unwrap());
            worker.run_once().await.unwrap();
            assert!(deliver().await.unwrap());
            // Lost acknowledgement. The billing effect has already committed.
            sql(
                &a,
                "UPDATE flow_outbox SET reply=NULL,ready_at=clock_timestamp();
               INSERT INTO events VALUES ('Private','gshop/1/remove',1,'Secret','1','{}','{}')",
            )
            .await;
        }
        "traffic" => {
            sql(
                &a,
                "BEGIN; DELETE FROM events WHERE aggregate_type='Private';
                 SELECT * FROM flow_erase_aggregate('Private','gshop/1/remove'); COMMIT",
            )
            .await;
            place(&app, "new", 600).await;
            worker.run_once().await.unwrap();
            assert_eq!(
                count(&a, "SELECT count(*) FROM flow_outbox WHERE reply IS NULL").await,
                2
            );
            // The late order polls on a timer. Arm an additional wake hint for a
            // new event on the other stream, after its reservation is visible.
            sql(&a,"INSERT INTO flow_waits(instance_id,kind,aggregate_type,aggregate_id,transition,after_snapshot)
                SELECT instance_id,'hint','Order','gshop/1/new',s.transitions,pg_current_snapshot()
                FROM flow_outbox o JOIN flow_sagas s ON s.id=o.instance_id
                WHERE message->'command'->>'source'='gshop/1/late';
                UPDATE flow_sagas SET run_at=now()+interval '1 hour' WHERE id IN (SELECT instance_id FROM flow_waits)").await;
        }
        "resume" | "recover" => {
            assert!(router.group(1, "shop", 1, "late").is_err());
            let old: ShardToken = std::env::var("FLOW_RECEIPT").unwrap().parse().unwrap();
            assert!(router.validate(&old).is_err());
            if phase == "resume" {
                assert_eq!(count(&a,"SELECT count(*) FROM flow_waits w JOIN flow_log l USING(aggregate_type,aggregate_id)
                    WHERE pg_visible_in_snapshot(l.tx,w.after_snapshot)").await,2);
                assert_eq!(count(&a,"SELECT count(*) FROM flow_deadlines WHERE status='scheduled' AND generation=1").await,2);
                assert_eq!(count(&a, "SELECT count(*) FROM order_summary").await, 0);
                assert!(deliver().await.unwrap());
            } else {
                while deliver().await.unwrap() {}
                clock.advance(Duration::from_secs(10));
                worker.run_once().await.unwrap();
                assert_eq!(count(&a, "SELECT count(*) FROM flow_waits").await, 0);
                assert_eq!(
                    count(
                        &a,
                        "SELECT count(*) FROM flow_deadlines WHERE status='cancelled'"
                    )
                    .await,
                    2
                );
                assert_eq!(
                    count(
                        &a,
                        "SELECT count(*) FROM flow_sagas WHERE status='completed'"
                    )
                    .await,
                    2
                );
                assert_eq!(
                    count(
                        &a,
                        "SELECT count(*) FROM order_summary WHERE status='confirmed'"
                    )
                    .await,
                    2
                );
                assert_eq!(
                    count(
                        &a,
                        "SELECT count(*) FROM events WHERE sequence=3 AND event_type='Confirmed'"
                    )
                    .await,
                    2
                );
                assert_eq!(count(&a, "SELECT count(*) FROM events").await, 6);
                assert_eq!(count(&a, "SELECT count(*) FROM flow_log").await, 6);
                assert_eq!(
                    count(&b, "SELECT count(*) FROM events WHERE event_type='Charged'").await,
                    2
                );
                assert_eq!(count(&b, "SELECT count(*) FROM flow_inbox").await, 2);
            }
        }
        "before_source" => {
            router.install_messages("A").await.unwrap();
            router.install_messages("B").await.unwrap();
            sql(
                &a,
                "CREATE TRIGGER stop_source AFTER UPDATE ON flow_sagas FOR EACH ROW
                WHEN (NEW.step='Waiting') EXECUTE FUNCTION crash()",
            )
            .await;
            place(&app, "late", 500).await;
            worker.run_once().await.unwrap();
            assert_eq!(
                count(&a, "SELECT last_value FROM trap_hits WHERE is_called").await,
                1
            );
            assert_eq!(step(&a).await, "Charge");
            assert_eq!(count(&a, "SELECT count(*) FROM flow_outbox").await, 0);
        }
        "after_source" => {
            sql(&a, "DROP TRIGGER stop_source ON flow_sagas").await;
            worker.run_once().await.unwrap();
            assert_eq!(step(&a).await, "Waiting");
            assert_eq!(
                count(&a, "SELECT count(*) FROM flow_outbox WHERE reply IS NULL").await,
                1
            );
        }
        "before_destination" => {
            sql(&b,"CREATE TRIGGER stop_dest AFTER UPDATE ON flow_inbox FOR EACH ROW EXECUTE FUNCTION crash()").await;
            assert!(deliver().await.is_err());
            assert_eq!(
                count(&b, "SELECT last_value FROM trap_hits WHERE is_called").await,
                1
            );
            assert_eq!(count(&b, "SELECT count(*) FROM flow_inbox").await, 0);
            assert_eq!(count(&b, "SELECT count(*) FROM events").await, 0);
        }
        "before_ack" => {
            sql(&b, "DROP TRIGGER stop_dest ON flow_inbox").await;
            sql(
                &a,
                "CREATE TRIGGER stop_ack AFTER UPDATE ON flow_outbox FOR EACH ROW
                WHEN (NEW.reply IS NOT NULL) EXECUTE FUNCTION crash()",
            )
            .await;
            sql(&a, retry).await;
            assert!(deliver().await.is_err());
            assert_eq!(
                count(&b, "SELECT count(*) FROM events WHERE event_type='Charged'").await,
                1
            );
            assert_eq!(
                count(
                    &b,
                    "SELECT count(*) FROM flow_inbox WHERE reply=to_jsonb('Applied'::text)"
                )
                .await,
                1
            );
            assert_eq!(
                count(&a, "SELECT count(*) FROM flow_outbox WHERE reply IS NULL").await,
                1
            );
        }
        "after_ack" => {
            assert_eq!(
                count(&a, "SELECT last_value FROM trap_hits WHERE is_called").await,
                2
            );
            sql(&a, "DROP TRIGGER stop_ack ON flow_outbox").await;
            // Home timeout while the earlier charge outcome is unknown.
            worker.run_once().await.unwrap();
            assert_eq!(step(&a).await, "Reconcile");
            assert_eq!(
                count(
                    &a,
                    "SELECT count(*) FROM events WHERE event_type='Cancelled'"
                )
                .await,
                1
            );
            sql(&a, retry).await;
            // A reused key with altered payload cannot consume the old reply.
            sql(
                &a,
                "UPDATE flow_outbox SET message=jsonb_set(message,'{command,payload}','501')",
            )
            .await;
            assert!(deliver().await.is_err());
            sql(
                &a,
                "UPDATE flow_outbox SET message=jsonb_set(message,'{command,payload}','500')",
            )
            .await;
            sql(&a, retry).await;
            let (left, right) = tokio::join!(deliver(), deliver());
            assert_ne!(left.unwrap(), right.unwrap());
            assert_eq!(
                count(
                    &a,
                    "SELECT count(*) FROM flow_outbox WHERE reply IS NOT NULL"
                )
                .await,
                1
            );
            assert_eq!(count(&b, "SELECT count(*) FROM events").await, 1);
        }
        "finish" => {
            clock.advance(Duration::from_secs(5));
            worker.run_once().await.unwrap();
            assert_eq!(step(&a).await, "Refunding");
            // Deliver the newer charge before the older refund.
            place(&app, "paid", 600).await;
            place(&app, "refused", 0).await;
            worker.run_once().await.unwrap();
            sql(&a,"UPDATE flow_outbox SET ready_at='-infinity' WHERE message->'command'->>'target'='gbilling/1/paid'").await;
            assert!(deliver().await.unwrap());
            assert_eq!(
                count(
                    &b,
                    "SELECT count(*) FROM events WHERE event_type='Refunded'"
                )
                .await,
                0
            );
            assert!(deliver().await.unwrap());
            assert!(deliver().await.unwrap());
            // Replay old charge and refund after their durable outcomes, in reverse order.
            sql(&a,"UPDATE flow_outbox SET reply=NULL,ready_at=clock_timestamp() WHERE message->'command'->>'target'='gbilling/1/late';
                    UPDATE flow_outbox SET ready_at='-infinity' WHERE message->'command'->>'kind'='refund.v1'").await;
            assert!(deliver().await.unwrap());
            assert!(deliver().await.unwrap());
            assert!(!deliver().await.unwrap());
            clock.advance(Duration::from_secs(5));
            worker.run_once().await.unwrap();
            assert_eq!(
                count(
                    &a,
                    "SELECT count(*) FROM flow_sagas WHERE status='completed'"
                )
                .await,
                3
            );
            assert_eq!(count(&a,"SELECT count(*) FROM events WHERE event_type='Confirmed' AND aggregate_id='gshop/1/paid'").await,1);
            assert_eq!(count(&b, "SELECT count(*) FROM flow_inbox").await, 4);
            // Simulate an admission deadline already in the past.
            place(&app, "expired", 100).await;
            worker.run_once().await.unwrap();
            sql(
                &a,
                "UPDATE flow_outbox SET message=jsonb_set(message,'{command,expires_at}',
               to_jsonb('2000-01-01T00:00:00Z'::text)) WHERE reply IS NULL",
            )
            .await;
            assert!(deliver().await.unwrap());
            assert_eq!(
                count(
                    &b,
                    "SELECT count(*) FROM flow_inbox WHERE reply=to_jsonb('Expired'::text)"
                )
                .await,
                1
            );
            clock.advance(Duration::from_secs(5));
            worker.run_once().await.unwrap();
            assert_eq!(
                count(
                    &a,
                    "SELECT count(*) FROM flow_sagas WHERE status='completed'"
                )
                .await,
                4
            );
            assert_eq!(count(&b, "SELECT count(*) FROM events").await, 3);
            assert_eq!(count(&b, "SELECT count(*) FROM flow_log").await, 3);
            assert_eq!(count(&b, "SELECT count(*) FROM flow_commands").await, 3);
            assert_eq!(count(&b,"SELECT count(*) FROM events WHERE event_type='Refunded' AND aggregate_id='gbilling/1/late'").await,1);
        }
        _ => panic!("invalid drill phase"),
    }
}
