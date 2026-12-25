//! Run only on fresh disposable databases via benchmarks/shards.py.
#![allow(clippy::print_stdout)] // Machine-readable results and the outage handshake.
use super::*;
use cqrs_es_flow_snapshot::Snapshot;
use postgres_es_flow::shards::*;
use postgres_es_flow::snapshot::{SNAPSHOTS_DDL, pg_snapshot_cqrs};
use sqlx::postgres::PgPoolOptions;
use std::{collections::BTreeMap, time::Instant};

#[path = "shards/authority_drill.rs"]
mod authority_drill;

impl Snapshot for Order {
    const EVERY: std::num::NonZeroU64 = std::num::NonZeroU64::MIN;
}

struct App {
    pool: PgPool,
    worker: Worker,
    clock: ManualClock,
}

fn build(store: PgFlowStore) -> App {
    let pool = store.pool().clone();
    let orders = orders(&pool);
    let clock = ManualClock::default();
    let worker = Worker::builder(store)
        .clock(clock.clone())
        .workflow(Wf {
            orders: orders.clone(),
            log: Arc::default(),
        })
        .starter(St)
        .event_handler(ScheduleOnPlaced)
        .deadline_owner(Reminder {
            orders,
            seen: Arc::default(),
        })
        .build()
        .unwrap();
    App {
        pool,
        worker,
        clock,
    }
}

fn manifest() -> Ownership {
    let shards = ["A", "B"].map(|name| Shard {
        name: name.into(),
        database: "flow".into(),
        system: std::env::var(format!("FLOW_SYSTEM_{name}"))
            .unwrap()
            .parse()
            .unwrap(),
    });
    let mut routes: Vec<_> = [("north", "A"), ("west", "A"), ("south", "B")]
        .into_iter()
        .map(|(group, shard)| Placement {
            owner: Owner::Group(group.into()),
            shard: shard.into(),
            generation: 7,
        })
        .collect();
    routes.push(Placement {
        owner: Owner::Bucket(postgres_es_flow::partition_v1("Order", "solo", 256).unwrap() as u8),
        shard: "B".into(),
        generation: 7,
    });
    Ownership::new(4, shards.into(), routes)
        .unwrap()
        .require_snapshots()
}

async fn place(route: &Routed<'_, App>) -> Executed {
    execute_command(
        &pg_snapshot_cqrs::<Order>(route.app.pool.clone(), vec![], ()),
        &route.id,
        OrderCmd::Place,
        [("flow.command_id".into(), "same".into())].into(),
    )
    .await
    .unwrap()
}

async fn drain(app: &App, ids: &[&str]) {
    eventually("workflow cancels", Duration::from_secs(10), || async {
        app.worker.run_once().await.unwrap();
        for id in ids {
            if order_events(&app.pool, id).await.len() < 2 {
                return false;
            }
        }
        true
    })
    .await;
    app.clock.advance(Duration::from_secs(3600));
    eventually("deadline commands", Duration::from_secs(10), || async {
        app.worker.run_once().await.unwrap();
        for id in ids {
            if order_events(&app.pool, id).await.len() < 3 {
                return false;
            }
        }
        true
    })
    .await;
    for id in ids {
        assert_eq!(
            order_events(&app.pool, id).await,
            ["Placed", "Cancelled", "Cancelled"]
        );
        let counts: (i64,i64,i64,i64,i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM flow_log WHERE aggregate_id=$1),
                    (SELECT count(*) FROM flow_commands WHERE aggregate_id=$1),
                    (SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id=$1 AND last_sequence=1),
                    (SELECT count(*) FROM flow_sagas WHERE initial_state->>'o'=$1 AND status='failed'),
                    (SELECT count(*) FROM flow_deadlines WHERE owner_id=$1)")
            .bind(id).fetch_one(&app.pool).await.unwrap();
        assert_eq!(counts, (3, 3, 1, 1, 1));
    }
}

// Fixed concurrency across both topologies, same number of fresh single-event streams.
async fn load(router: &Router<App>, two: bool, skew: bool) {
    use futures::{StreamExt, stream};
    let start = Instant::now();
    let mut times = stream::iter(0..200)
        .map(|i| async move {
            let cold = i % (if skew { 10 } else { 2 }) == 0;
            let group = match (cold, two) {
                (false, _) => "north",
                (true, false) => "west",
                (true, true) => "south",
            };
            let t = Instant::now();
            let route = router
                .group(4, group, 7, &format!("load-{two}-{skew}-{i}"))
                .unwrap();
            orders(&route.app.pool)
                .execute(&route.id, OrderCmd::Cancel)
                .await
                .unwrap();
            (cold, t.elapsed().as_micros())
        })
        .buffer_unordered(8)
        .collect::<Vec<_>>()
        .await;
    let elapsed = start.elapsed().as_secs_f64();
    times.sort_unstable_by_key(|x| x.1);
    let cold: Vec<_> = times.iter().filter(|x| x.0).collect();
    println!(
        "LOAD {}",
        serde_json::json!({"primaries":if two {2} else {1},"skew":skew,
        "commands":times.len(),"seconds":elapsed,"p99_us":times[197].1,
        "cold_p99_us":cold[cold.len()-1].1,"b_commands":if two {cold.len()} else {0}})
    );
}

#[tokio::test]
#[ignore = "benchmarks/shards.py orchestrates two disposable primaries"]
async fn fixed() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    let stores = stores(&phase).await;
    let router = manifest().connect(stores.clone(), build).await.unwrap();
    let north = router.group(4, "north", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    if phase == "prepare" {
        for group in ["north", "west", "south"] {
            let r = router.group(4, group, 7, "42").unwrap();
            assert_eq!(r.id, format!("g{group}/7/42"));
            assert_eq!(place(&r).await, Executed::Applied);
        }
        return;
    }
    for args in [
        (3, "north", 7, "42"),
        (4, "north", 6, "42"),
        (4, "lost", 7, "42"),
        (4, "west", 7, "x/y"),
    ] {
        assert!(router.group(args.0, args.1, args.2, args.3).is_err());
    }
    for group in ["north", "west", "south"] {
        assert_eq!(
            place(&router.group(4, group, 7, "42").unwrap()).await,
            Executed::Duplicate
        );
    }
    for (name, app) in router.applications() {
        let ids = if name == "A" {
            vec!["gnorth/7/42", "gwest/7/42"]
        } else {
            vec!["gsouth/7/42"]
        };
        let all: Vec<String> = sqlx::query_scalar("SELECT aggregate_id FROM events ORDER BY 1")
            .fetch_all(&app.pool)
            .await
            .unwrap();
        assert_eq!(all, ids);
        drain(app, &ids).await;
    }
    let solo = router.independent(4, "Order", 7, "solo").unwrap();
    assert_eq!(solo.placement.shard, "B");
    orders(&solo.app.pool)
        .execute(&solo.id, OrderCmd::Cancel)
        .await
        .unwrap();
    assert!(
        orders(&south.app.pool)
            .execute(&north.id, OrderCmd::Cancel)
            .await
            .is_err()
    );
    if std::env::var_os("FLOW_LOAD").is_some() {
        for (_, app) in router.applications() {
            let mut connections = Vec::new();
            for _ in 0..8 {
                connections.push(app.pool.acquire().await.unwrap());
            }
        }
        for skew in [false, true] {
            for two in [false, true] {
                load(&router, two, skew).await;
            }
        }
    }
    let mut revoke = north.app.pool.begin().await.unwrap();
    sqlx::query("UPDATE flow_owners SET generation=8 WHERE owner='gnorth'")
        .execute(&mut *revoke)
        .await
        .unwrap();
    let writer = orders(&north.app.pool);
    let mut pending = std::pin::pin!(writer.execute(&north.id, OrderCmd::Expire));
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut pending)
            .await
            .is_err()
    );
    revoke.commit().await.unwrap();
    assert!(pending.await.is_err());
    assert!(manifest().connect(stores, build).await.is_err());
    let stale = router.group(4, "north", 7, "new").unwrap();
    assert!(
        pg_snapshot_cqrs::<Order>(north.app.pool.clone(), vec![], ())
            .execute(&stale.id, OrderCmd::Place)
            .await
            .is_err()
    );
    assert_eq!(order_events(&north.app.pool, &north.id).await.len(), 3);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id=$1"
        )
        .bind(stale.id)
        .fetch_one(&north.app.pool)
        .await
        .unwrap(),
        0
    );
    stop_a();
    let healthy = router.group(4, "south", 7, "outage").unwrap();
    let (failed, ok) = tokio::join!(north.app.pool.acquire(), place(&healthy));
    assert!(failed.is_err());
    assert_eq!(ok, Executed::Applied);
    drain(healthy.app, &[&healthy.id]).await;
}

async fn partitioned_tables(pool: &PgPool) {
    for (table, ddl) in [
        ("events", EVENTS_DDL),
        ("aggregate_snapshots", SNAPSHOTS_DDL),
    ] {
        let mut sql = format!("{ddl} PARTITION BY HASH (aggregate_type, aggregate_id);");
        for i in 0..4 {
            sql.push_str(&format!(
                "CREATE TABLE {table}_p{i} PARTITION OF {table} FOR VALUES WITH (MODULUS 4, REMAINDER {i});"
            ));
        }
        sqlx::raw_sql(&sql).execute(pool).await.unwrap();
    }
    postgres_es_flow::install_capture(pool, "events", Default::default())
        .await
        .unwrap();
}

async fn stores(phase: &str) -> BTreeMap<String, PgFlowStore> {
    let mut stores = BTreeMap::new();
    for name in ["A", "B"] {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .acquire_timeout(Duration::from_secs(3))
            .connect(&std::env::var(format!("FLOW_URL_{name}")).unwrap())
            .await
            .unwrap();
        if phase == "prepare" {
            postgres_es_flow::migrate(&pool).await.unwrap();
            if std::env::var_os("FLOW_PARTITIONED").is_some() {
                partitioned_tables(&pool).await;
            } else {
                setup(&pool).await;
                sqlx::query(SNAPSHOTS_DDL).execute(&pool).await.unwrap();
            }
            assert!(
                manifest()
                    .provision(if name == "A" { "B" } else { "A" }, &pool)
                    .await
                    .is_err()
            );
            manifest().provision(name, &pool).await.unwrap();
        }
        stores.insert(
            name.into(),
            PgFlowStore::with_options(
                pool,
                PgFlowStoreOptions::default().with_use_worker_clock(true),
            ),
        );
    }
    stores
}

fn stop_a() {
    println!("STOP_PRIMARY_A");
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "stopped");
}

#[path = "combined.rs"]
mod combined;

#[path = "placement.rs"]
mod placement;

#[path = "receipts.rs"]
mod receipts;

#[path = "isolation.rs"]
mod isolation;
