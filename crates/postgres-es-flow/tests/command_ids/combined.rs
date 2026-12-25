//! Destination B also serves its own independent source.
use super::*;
use cqrs_es_flow::{FlowError, Handle, LogEvent};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};

#[path = "import_crash.rs"]
mod crash;

struct Count;
static FAIL_SECOND: AtomicBool = AtomicBool::new(false);

impl CombinedView for Count {
    const NAME: &'static str = "counts";
    fn apply(previous: Option<Value>, event: &LogEvent) -> Result<Option<Value>, FlowError> {
        if event.sequence == 2 && FAIL_SECOND.swap(false, Ordering::SeqCst) {
            return Err(FlowError::Invalid("injected fold failure".into()));
        }
        let count = previous.map(|v| v.as_i64().unwrap()).unwrap_or_default();
        Ok(Some(Value::from(count + 1)))
    }
}

fn handle(app: &App) -> Handle<Order> {
    Handle::new(orders(&app.pool))
}

async fn xid(pool: &PgPool) -> u64 {
    sqlx::query_scalar::<_, String>("SELECT pg_current_xact_id()::text")
        .fetch_one(pool)
        .await
        .unwrap()
        .parse()
        .unwrap()
}

type StreamCount = (String, String, String, i64);

async fn count_cursor(dest: &PgPool, shard: &str) -> (String, i64) {
    sqlx::query_as(
        "SELECT tx::text,position FROM flow_imports WHERE projection='counts' AND shard=$1",
    )
    .bind(shard)
    .fetch_one(dest)
    .await
    .unwrap()
}

async fn reference(pool: &PgPool, shard: &str) -> Vec<StreamCount> {
    sqlx::query_as(
        "SELECT $1::text,aggregate_type,aggregate_id,count(*) FROM events
                    GROUP BY aggregate_type,aggregate_id ORDER BY 2,3",
    )
    .bind(shard)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn rows(pool: &PgPool) -> Vec<StreamCount> {
    sqlx::query_as(
        "SELECT shard,aggregate_type,aggregate_id,state::bigint FROM flow_import_rows
                    WHERE projection='counts' ORDER BY 1,2,3",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

const SHORT: Duration = Duration::from_millis(150);
const BUDGET: Duration = Duration::from_secs(3);

#[tokio::test]
#[ignore = "tests/topology/shards.py --combined drives a restart and outage"]
async fn projection() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    let router = manifest()
        .connect(stores(&phase).await, build)
        .await
        .unwrap();
    let north = router.group(4, "north", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    let (a, b) = (&north.app.pool, &south.app.pool);
    if phase == "prepare" {
        sqlx::raw_sql(COMBINED_DDL).execute(b).await.unwrap();
    }
    let view = Combined::<_, Count>::open(&router, b.clone())
        .await
        .unwrap();
    if phase == "prepare" {
        // Align real XIDs on fresh databases before their first log inserts.
        let (mut x, mut y) = (xid(a).await, xid(b).await);
        for _ in 0..100 {
            if x == y {
                break;
            }
            if x < y {
                x = xid(a).await;
            } else {
                y = xid(b).await;
            }
        }
        assert_eq!(x, y);
    }
    let one = north
        .send(handle, OrderCmd::Place, Uuid::nil())
        .await
        .unwrap();
    let two = south
        .send(handle, OrderCmd::Place, Uuid::nil())
        .await
        .unwrap();
    let ta = router.token(&one).await.unwrap().unwrap();
    let tb = router.token(&two).await.unwrap().unwrap();
    if phase == "prepare" {
        assert_eq!(one.local().executed, Executed::Applied);
        assert!(one.local().write_id.is_some());
        assert_eq!(ta.local(), tb.local());
        assert_ne!(ta, tb);
        println!("equal positions {}", ta.local());
        assert!(ta.local().to_string().parse::<ShardToken>().is_err());
        assert_eq!(
            serde_json::from_str::<ShardToken>(&serde_json::to_string(&ta).unwrap()).unwrap(),
            ta
        );
        let stale: ShardToken = ta
            .to_string()
            .replace(r#""generation":7"#, r#""generation":8"#)
            .parse()
            .unwrap();
        assert!(view.wait(&[Target::Token(&stale)], BUDGET).await.is_err());
        assert_eq!(view.import("A", 10).await.unwrap(), 1);
        view.wait(&[Target::Sent(&one)], BUDGET).await.unwrap();
        let both = [Target::all([
            Target::Token(&ta),
            Target::all([Target::Token(&tb), Target::Sent(&one)]),
        ])];
        let keys = [CombinedRow::of::<Count>("A", "Order", &north.id)];
        assert!(
            view.ask(
                &[Target::all([Target::Token(&stale)])],
                &keys,
                BUDGET,
                |_| panic!()
            )
            .await
            .is_err()
        );
        assert!(matches!(
            view.wait(&both, SHORT).await,
            Err(CombinedError::Timeout)
        ));
        view.set_parked("B", true).await.unwrap();
        assert!(matches!(view.ask(&both, &keys, BUDGET, |_| panic!()).await,
            Err(CombinedError::Parked(shard)) if shard == "B"));
        assert!(matches!(
            view.import("B", 10).await,
            Err(CombinedError::Parked(_))
        ));
        assert!(matches!(
            view.wait(&both, BUDGET).await,
            Err(CombinedError::Parked(_))
        ));
        south
            .send(handle, OrderCmd::Cancel, Uuid::new_v4())
            .await
            .unwrap();
        assert_eq!(router.token(&two).await.unwrap(), Some(tb));
        return;
    }
    assert_eq!(one.local().executed, Executed::Duplicate);
    assert_eq!(two.local().executed, Executed::Duplicate);
    assert_eq!(view.import("A", 10).await.unwrap(), 0);
    let parked = count_cursor(b, "B").await;
    assert!(matches!(
        view.import("B", 10).await,
        Err(CombinedError::Parked(_))
    ));
    assert_eq!(count_cursor(b, "B").await, parked);
    view.set_parked("B", false).await.unwrap();
    FAIL_SECOND.store(true, Ordering::SeqCst);
    assert!(matches!(
        view.import("B", 10).await,
        Err(CombinedError::Flow(_))
    ));
    assert_eq!(rows(b).await, reference(a, "A").await);
    let (first, second) = tokio::join!(view.import("B", 10), view.import("B", 10));
    assert_eq!(first.unwrap() + second.unwrap(), 2);
    assert_eq!(view.import("B", 10).await.unwrap(), 0);
    let both = [Target::Token(&tb), Target::Sent(&one), Target::Token(&ta)];
    view.wait(&both, BUDGET).await.unwrap();
    let mut expected = reference(a, "A").await;
    expected.extend(reference(b, "B").await);
    assert_eq!(rows(b).await, expected);
    use common::snapshot_fixture::{CounterCommand, DeterministicCounter};
    let counter = router.group(4, "south", 7, "many").unwrap();
    let counters = |app: &App| {
        Handle::<DeterministicCounter>::new(Arc::new(postgres_cqrs(app.pool.clone(), vec![], ())))
    };
    let empty = counter
        .send(counters, CounterCommand::NoOp, Uuid::new_v4())
        .await
        .unwrap();
    let many = counter
        .send(
            counters,
            CounterCommand::IncrementMany { deltas: vec![2, 3] },
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    assert!(router.token(&empty).await.unwrap().is_none());
    let nested = [Target::all([Target::Sent(&empty), Target::all([])])];
    view.wait(&nested, BUDGET).await.unwrap();
    let keys = [CombinedRow::of::<Count>("A", "Order", &north.id)];
    assert_eq!(
        view.ask(&nested, &keys, BUDGET, |rows| rows).await.unwrap(),
        [Some(Value::from(1))]
    );
    assert_eq!(view.import("B", 1).await.unwrap(), 1);
    assert!(matches!(
        view.wait(
            &[Target::all([
                Target::Sent(&many),
                Target::all([Target::Token(&tb), Target::Sent(&empty)])
            ])],
            SHORT
        )
        .await,
        Err(CombinedError::Timeout)
    ));
    assert_eq!(view.import("B", 1).await.unwrap(), 1);
    view.wait(&[Target::Sent(&many)], BUDGET).await.unwrap();
    let mut expected = reference(a, "A").await;
    expected.extend(reference(b, "B").await);
    assert_eq!(rows(b).await, expected);
    let pending = north
        .send(handle, OrderCmd::Cancel, Uuid::new_v4())
        .await
        .unwrap();
    let missing = router.token(&pending).await.unwrap().unwrap();
    let before_outage = count_cursor(b, "A").await;
    stop_a();
    let next = south
        .send(handle, OrderCmd::Expire, Uuid::new_v4())
        .await
        .unwrap();
    assert_eq!(view.import("B", 10).await.unwrap(), 1);
    view.wait(&[Target::Sent(&next), Target::Token(&ta)], BUDGET)
        .await
        .unwrap();
    let targets = [
        Target::Token(&missing),
        Target::Token(&ta),
        Target::Sent(&next),
    ];
    assert!(matches!(
        view.wait(&targets, SHORT).await,
        Err(CombinedError::Timeout)
    ));
    assert!(view.wait(&[Target::Sent(&pending)], SHORT).await.is_err());
    assert!(
        view.ask(&[Target::Token(&ta)], &keys, SHORT, |_| panic!())
            .await
            .is_err()
    );
    let south_key = [CombinedRow::of::<Count>("B", "Order", &south.id)];
    assert_eq!(
        view.ask(&[Target::Sent(&next)], &south_key, BUDGET, |rows| rows)
            .await
            .unwrap(),
        [Some(Value::from(3))]
    );
    assert!(view.import("A", 10).await.is_err());
    assert_eq!(count_cursor(b, "A").await, before_outage);
}

struct LastEvent;
impl CombinedView for LastEvent {
    const NAME: &'static str = "last";
    fn apply(_: Option<Value>, event: &LogEvent) -> Result<Option<Value>, FlowError> {
        Ok(Some(serde_json::json!([event.event_type, event.metadata])))
    }
}

async fn standby(name: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var(format!("FLOW_STANDBY_{name}")).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "tests/topology/shards.py --combined-replica drives two physical standbys"]
async fn replica() {
    let router = manifest()
        .connect(stores("prepare").await, build)
        .await
        .unwrap();
    let north = router.group(4, "north", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    let (a, b) = (&north.app.pool, &south.app.pool);
    sqlx::raw_sql(COMBINED_DDL).execute(b).await.unwrap();
    let counts = Combined::<_, Count>::open(&router, b.clone())
        .await
        .unwrap();
    let last = Combined::<_, LastEvent>::open(&router, b.clone())
        .await
        .unwrap();
    let first = north
        .send(handle, OrderCmd::Place, Uuid::new_v4())
        .await
        .unwrap();
    let second = south
        .send(handle, OrderCmd::Place, Uuid::new_v4())
        .await
        .unwrap();
    let old = router.token(&second).await.unwrap().unwrap();
    for source in ["A", "B"] {
        assert_eq!(counts.import(source, 10).await.unwrap(), 1);
        assert_eq!(last.import(source, 10).await.unwrap(), 1);
    }
    let latest = south
        .send(handle, OrderCmd::Cancel, Uuid::new_v4())
        .await
        .unwrap();
    let token = router.token(&latest).await.unwrap().unwrap();
    let targets = [Target::all([
        Target::Sent(&first),
        Target::all([
            Target::Token(&token),
            Target::Sent(&latest),
            Target::Token(&old),
        ]),
    ])];
    let keys = [
        CombinedRow::of::<Count>("A", "Order", &north.id),
        CombinedRow::of::<Count>("B", "Order", &south.id),
        CombinedRow::of::<LastEvent>("B", "Order", &south.id),
    ];
    assert_eq!(counts.import("B", 10).await.unwrap(), 1);
    // Both rows in Count are ready, but LastEvent still lacks B's second event.
    assert!(matches!(
        counts.ask(&targets, &keys, SHORT, |_| panic!()).await,
        Err(CombinedError::Timeout)
    ));
    let reader = standby("B").await;
    let lsn: String = sqlx::query_scalar("SELECT pg_current_wal_flush_lsn()::text")
        .fetch_one(b)
        .await
        .unwrap();
    eventually("standby catches up", BUDGET, || async {
        sqlx::query_scalar("SELECT pg_last_wal_replay_lsn() >= $1::text::pg_lsn")
            .bind(&lsn)
            .fetch_one(&reader)
            .await
            .unwrap()
    })
    .await;
    sqlx::query("SELECT pg_wal_replay_pause()")
        .execute(&reader)
        .await
        .unwrap();
    assert_eq!(last.import("B", 10).await.unwrap(), 1);
    let expected = counts
        .ask(&targets, &keys, BUDGET, |rows| rows)
        .await
        .unwrap();
    assert_eq!(expected[0], Some(1.into()));
    assert_eq!(expected[1], Some(2.into()));
    assert_eq!(expected[2].as_ref().unwrap()[0], "Cancelled");
    for wrong in [b, &standby("A").await] {
        assert!(matches!(
            counts
                .ask_replica(wrong, &targets, &keys, BUDGET, |_| panic!())
                .await,
            Err(CombinedError::Endpoint)
        ));
    }
    // At the older boundary the standby still serves Placed, while the
    // destination primary already serves Cancelled.
    let earlier = counts
        .ask_replica(&reader, &[Target::Token(&old)], &keys, BUDGET, |rows| rows)
        .await
        .unwrap();
    assert_eq!(earlier[2].as_ref().unwrap()[0], "Placed");
    let lag = counts
        .ask_replica(&reader, &targets, &keys, SHORT, |_| panic!())
        .await;
    assert!(matches!(lag, Err(CombinedError::Timeout)), "{lag:?}");
    // Drop a pending request, then reuse the only standby connection.
    assert!(
        tokio::time::timeout(
            SHORT,
            counts.ask_replica(&reader, &targets, &keys, BUDGET, |_| panic!())
        )
        .await
        .is_err()
    );
    sqlx::query("SELECT pg_wal_replay_resume()")
        .execute(&reader)
        .await
        .unwrap();
    assert_eq!(
        counts
            .ask_replica(&reader, &targets, &keys, BUDGET, |rows| rows)
            .await
            .unwrap(),
        expected
    );
    let missing = [CombinedRow::of::<Count>("missing", "Order", &north.id)];
    assert!(
        counts
            .ask(&targets, &missing, BUDGET, |_| panic!())
            .await
            .is_err()
    );
    postgres_es_flow::tombstone_aggregate(a, "Order", &north.id, None)
        .await
        .unwrap();
    // A row still needs a live erasure check even if every target is on B.
    let erased = counts
        .ask_replica(
            &reader,
            &[Target::Token(&token)],
            &keys,
            BUDGET,
            |_| panic!(),
        )
        .await;
    assert!(
        matches!(&erased, Err(CombinedError::Replay(shard)) if shard == "A"),
        "{erased:?}"
    );
}

#[tokio::test]
#[ignore = "tests/topology/shards.py --recovery drives erasure, backup and replacement"]
async fn recovery() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    let stores = stores(&phase).await;
    if phase == "recover" {
        stores["A"].rebase_after_logical_restore().await.unwrap();
    }
    let router = manifest().connect(stores, build).await.unwrap();
    let north = router.group(4, "north", 7, "42").unwrap();
    let west = router.group(4, "west", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    let (a, b) = (&north.app.pool, &south.app.pool);
    if phase == "prepare" {
        sqlx::raw_sql(COMBINED_DDL).execute(b).await.unwrap();
        sqlx::query("CREATE TABLE proof(history uuid,token text,revision bigint)")
            .execute(b)
            .await
            .unwrap();
    }
    if phase == "recover" {
        let (history, wire, revision): (Uuid, String, i64) =
            sqlx::query_as("SELECT history,token,revision FROM proof")
                .fetch_one(b)
                .await
                .unwrap();
        let stale = wire.parse::<ShardToken>().unwrap();
        assert!(router.validate(&stale).is_err());
        assert!(
            Combined::<_, Count>::open(&router, b.clone())
                .await
                .is_err()
        );
        assert!(
            Combined::<_, Count>::recover(&router, b.clone(), "A", Uuid::nil(), revision)
                .await
                .is_err()
        );
        assert!(
            Combined::<_, Count>::recover(&router, b.clone(), "A", history, revision + 1)
                .await
                .is_err()
        );
        let view = Combined::<_, Count>::recover(&router, b.clone(), "A", history, revision)
            .await
            .unwrap();
        assert!(view.wait(&[Target::Token(&stale)], BUDGET).await.is_err());
        assert!(view.load("A", "Order", &north.id).await.is_err());
        assert_eq!(
            view.load("B", "Order", &south.id).await.unwrap(),
            Some(Value::from(2))
        );
        let last = Combined::<_, LastEvent>::recover(&router, b.clone(), "A", history, revision)
            .await
            .unwrap();
        assert_eq!(view.import("A", 10).await.unwrap(), 2);
        assert_eq!(last.import("A", 10).await.unwrap(), 2);
        assert_eq!(
            view.load("A", "Order", &north.id).await.unwrap(),
            Some(Value::from(1))
        );
        assert_eq!(
            last.load("A", "Order", &north.id).await.unwrap().unwrap()[0],
            "Cancelled"
        );
        assert!(view.pending_erasure("A").await.unwrap().is_empty());
        let next = north
            .send(handle, OrderCmd::Expire, Uuid::new_v4())
            .await
            .unwrap();
        assert_eq!(view.import("A", 10).await.unwrap(), 1);
        view.wait(&[Target::Sent(&next)], BUDGET).await.unwrap();
        return;
    }
    let view = Combined::<_, Count>::open(&router, b.clone())
        .await
        .unwrap();
    if phase == "outage" {
        sqlx::query("UPDATE proof SET revision=$1")
            .bind(view.erasure_revision("A").await.unwrap())
            .execute(b)
            .await
            .unwrap();
        stop_a();
        assert!(view.load("A", "Order", &north.id).await.is_err());
        let next = south
            .send(handle, OrderCmd::Cancel, Uuid::new_v4())
            .await
            .unwrap();
        assert_eq!(view.import("B", 10).await.unwrap(), 1);
        view.wait(&[Target::Sent(&next)], BUDGET).await.unwrap();
        return;
    }
    let last = Combined::<_, LastEvent>::open(&router, b.clone())
        .await
        .unwrap();
    if phase == "prepare" {
        for route in [&north, &west, &south] {
            route
                .send(handle, OrderCmd::Place, Uuid::new_v4())
                .await
                .unwrap();
        }
        for shard in ["A", "B"] {
            view.import(shard, 10).await.unwrap();
            last.import(shard, 10).await.unwrap();
        }
        assert_eq!(
            last.load("A", "Order", &north.id).await.unwrap().unwrap()[0],
            "Placed"
        );
        return;
    }
    if phase == "erase" {
        last.set_parked("A", true).await.unwrap();
        let mut tx = a.begin().await.unwrap();
        sqlx::query("DELETE FROM events WHERE aggregate_id=$1")
            .bind(&north.id)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert_eq!(
            postgres_es_flow::erase_aggregate(&mut *tx, "Order", &north.id)
                .await
                .unwrap()
                .log,
            1
        );
        tx.commit().await.unwrap();
        let fresh = north
            .send(handle, OrderCmd::Cancel, Uuid::new_v4())
            .await
            .unwrap();
        let token = router.token(&fresh).await.unwrap().unwrap();
        sqlx::query("INSERT INTO proof VALUES ($1,$2)")
            .bind(
                postgres_es_flow::reads::current_generation(a)
                    .await
                    .unwrap(),
            )
            .bind(token.to_string())
            .execute(b)
            .await
            .unwrap();
        // Another invalidation behind both consumers.
        assert_eq!(
            postgres_es_flow::tombstone_aggregate(a, "Order", &west.id, None)
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(view.pending_erasure("A").await.unwrap().len(), 2);
    assert!(matches!(
        last.load("A", "Order", &north.id).await,
        Err(CombinedError::Replay(_))
    ));
    assert_eq!(
        view.load("B", "Order", &south.id).await.unwrap(),
        Some(Value::from(1))
    );
    assert!(matches!(
        view.import("A", 10).await,
        Err(CombinedError::Replay(_))
    ));
    assert_eq!(view.pending_erasure("A").await.unwrap().len(), 1);
    assert_eq!(view.import("A", 1).await.unwrap(), 1);
    assert!(view.load("A", "Order", &north.id).await.is_err());
    assert_eq!(view.import("A", 10).await.unwrap(), 1);
    assert_eq!(view.import("A", 10).await.unwrap(), 0);
    assert_eq!(view.load("A", "Order", &west.id).await.unwrap(), None);
    assert_eq!(
        view.load("A", "Order", &north.id).await.unwrap(),
        Some(Value::from(1))
    );
    assert!(matches!(
        last.import("A", 10).await,
        Err(CombinedError::Replay(_))
    ));
    assert!(view.pending_erasure("A").await.unwrap().is_empty());
    assert!(last.load("A", "Order", &north.id).await.is_err());
    last.set_parked("A", false).await.unwrap();
    assert_eq!(last.import("A", 10).await.unwrap(), 2);
    assert_eq!(
        last.load("A", "Order", &north.id).await.unwrap().unwrap()[0],
        "Cancelled"
    );
}
