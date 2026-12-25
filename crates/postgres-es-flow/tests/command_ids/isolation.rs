//! Lost commit reply, startup validation and maintenance isolation.
use super::*;
use common::snapshot_fixture::{CounterCommand, DeterministicCounter};
use cqrs_es_flow::Handle;
use postgres_es_flow::snapshot::discard_snapshot_in_transaction;

impl Snapshot for DeterministicCounter {
    const EVERY: std::num::NonZeroU64 = std::num::NonZeroU64::MIN;
}

fn counter(app: &App) -> Handle<DeterministicCounter> {
    Handle::new(Arc::new(pg_snapshot_cqrs(app.pool.clone(), vec![], ())))
}

fn pair() -> CounterCommand {
    CounterCommand::IncrementMany { deltas: vec![2, 3] }
}

async fn inspect(route: &Routed<'_, App>, expected: i64) {
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events WHERE aggregate_id=$1),
                (SELECT count(*) FROM flow_log WHERE aggregate_id=$1),
                (SELECT count(*) FROM flow_commands WHERE aggregate_id=$1),
                (SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id=$1 AND last_sequence=2
                 AND state->'state'='{\"total\":5,\"last_delta\":3,\"applied_events\":2}'::jsonb)",
    )
    .bind(&route.id)
    .fetch_one(&route.app.pool)
    .await
    .unwrap();
    assert_eq!(counts, (2 * expected, 2 * expected, expected, expected));
}

async fn verify_startup(stores: &BTreeMap<String, PgFlowStore>) {
    assert!(
        manifest()
            .connect_bounded(stores.clone(), 19, build)
            .await
            .is_err()
    );
    let swapped = [
        ("A".into(), stores["B"].clone()),
        ("B".into(), stores["A"].clone()),
    ]
    .into();
    assert!(manifest().connect(swapped, build).await.is_err());
    let mut alias = stores.clone();
    alias.insert("B".into(), stores["A"].clone());
    assert!(manifest().connect(alias, build).await.is_err());
    let a = stores["A"].pool();
    for (break_it, restore) in [
        (
            "ALTER TABLE aggregate_snapshots RENAME TO missing_snapshots",
            "ALTER TABLE missing_snapshots RENAME TO aggregate_snapshots",
        ),
        (
            "UPDATE flow_schema_migrations SET version=999",
            "UPDATE flow_schema_migrations SET version=1",
        ),
        (
            "ALTER TABLE events DISABLE TRIGGER flow_log_capture",
            "ALTER TABLE events ENABLE TRIGGER flow_log_capture",
        ),
        (
            "ALTER TABLE aggregate_snapshots DISABLE TRIGGER flow_require_owner",
            "ALTER TABLE aggregate_snapshots ENABLE TRIGGER flow_require_owner",
        ),
        (
            "ALTER TABLE flow_commands DISABLE TRIGGER flow_require_owner",
            "ALTER TABLE flow_commands ENABLE TRIGGER flow_require_owner",
        ),
    ] {
        sqlx::query(break_it).execute(a).await.unwrap();
        assert!(
            manifest().connect(stores.clone(), build).await.is_err(),
            "{break_it}"
        );
        sqlx::query(restore).execute(a).await.unwrap();
    }
}

#[tokio::test]
#[ignore = "tests/topology/shards.py --isolation drops the first commit response"]
async fn retry() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    let mut stores = stores(&phase).await;
    if phase == "prepare" {
        let proxy = PgPoolOptions::new()
            .max_connections(1)
            .connect(&std::env::var("FLOW_PROXY").unwrap())
            .await
            .unwrap();
        stores.insert("A".into(), PgFlowStore::new(proxy));
    } else {
        verify_startup(&stores).await;
    }
    let router = manifest().connect_bounded(stores, 20, build).await.unwrap();
    let north = router.group(4, "north", 7, "42").unwrap();
    let west = router.group(4, "west", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    let command = Uuid::from_u128(42);
    if phase == "prepare" {
        assert!(north.send(counter, pair(), command).await.is_err());
        return;
    }
    inspect(&north, 1).await;
    inspect(&west, 0).await;
    inspect(&south, 0).await;
    let retry = north.send(counter, pair(), command).await.unwrap();
    assert_eq!(retry.local().executed, Executed::Duplicate);
    inspect(&north, 1).await;
    assert_eq!(
        west.send(counter, pair(), command)
            .await
            .unwrap()
            .local()
            .executed,
        Executed::Applied
    );

    let a = &north.app.pool;
    let mut held = Vec::new();
    for _ in 0..10 {
        held.push(a.acquire().await.unwrap());
    }
    assert!(a.try_acquire().is_none());
    tokio::time::timeout(Duration::from_secs(5), async {
        assert_eq!(place(&south).await, Executed::Applied);
        drain(south.app, &[&south.id]).await;
    })
    .await
    .unwrap();
    drop(held);

    let kind = DeterministicCounter::TYPE;
    let mut tx = west.maintenance(kind).await.unwrap();
    assert!(
        discard_snapshot_in_transaction(&mut tx, kind, &west.id)
            .await
            .unwrap()
    );
    sqlx::query("DELETE FROM events WHERE aggregate_type=$1 AND aggregate_id=$2")
        .bind(kind)
        .bind(&west.id)
        .execute(&mut *tx)
        .await
        .unwrap();
    let erased = postgres_es_flow::erase_aggregate(&mut *tx, kind, &west.id)
        .await
        .unwrap();
    assert_eq!((erased.log, erased.commands), (2, 1));
    tx.commit().await.unwrap();
    inspect(&west, 0).await;
    inspect(&north, 1).await;

    sqlx::query("UPDATE flow_owners SET generation=8 WHERE owner='gnorth'")
        .execute(a)
        .await
        .unwrap();
    assert!(north.maintenance(kind).await.is_err());
    for sql in [
        "DELETE FROM events WHERE aggregate_id=$1",
        "UPDATE events SET aggregate_id='gwest/7/42' WHERE aggregate_id=$1",
        "DELETE FROM flow_commands WHERE aggregate_id=$1",
        "UPDATE flow_log SET erased=true WHERE aggregate_id=$1",
        "DELETE FROM aggregate_snapshots WHERE aggregate_id=$1",
        "UPDATE aggregate_snapshots SET last_sequence=0 WHERE aggregate_id=$1",
    ] {
        let err = sqlx::query(sql)
            .bind(&north.id)
            .execute(a)
            .await
            .unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("FLW11"),
            "{sql}"
        );
    }
    assert!(
        postgres_es_flow::erase_aggregate(a, kind, &north.id)
            .await
            .is_err()
    );
    inspect(&north, 1).await;
}
