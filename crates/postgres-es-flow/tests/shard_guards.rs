//! Shard ownership and combined projection regressions on disposable databases.
#![allow(clippy::unwrap_used)]
mod common;
use common::{eventually, store};
use postgres_es_flow::{CaptureOptions, install_capture};
use sqlx::PgPool;
use std::time::Duration;

async fn horizon(pool: &PgPool) {
    eventually("the log settles", Duration::from_secs(30), || async {
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM flow_log WHERE tx >= pg_snapshot_xmin(pg_current_snapshot()))",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    })
    .await;
}

async fn shop_map(pool: &PgPool) -> postgres_es_flow::shards::Ownership {
    use postgres_es_flow::shards::*;
    let (system, database) = sqlx::query_as::<_, (i64, String)>(
        "SELECT system_identifier,current_database()::text FROM pg_control_system()",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    Ownership::new(
        1,
        vec![Shard {
            name: "A".into(),
            system,
            database,
        }],
        vec![Placement {
            owner: Owner::Group("shop".into()),
            shard: "A".into(),
            generation: 1,
        }],
    )
    .unwrap()
}

#[sqlx::test(migrations = false)]
async fn disabled_leaf_owner_guard_blocks_router(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    sqlx::raw_sql(&format!(
        "{} PARTITION BY HASH (aggregate_type,aggregate_id);
         CREATE TABLE events_p0 PARTITION OF events FOR VALUES WITH (MODULUS 1, REMAINDER 0)",
        common::EVENTS_DDL
    ))
    .execute(&pool)
    .await
    .unwrap();
    install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    let map = shop_map(&pool).await;
    map.provision("A", &pool).await.unwrap();
    sqlx::query("ALTER TABLE events_p0 DISABLE TRIGGER flow_require_owner")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        map.connect([("A".into(), store(&pool))].into(), |s| s)
            .await
            .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn combined_import_skips_erased_events_and_advances(pool: PgPool) {
    use postgres_es_flow::shards::*;
    struct Count;
    impl CombinedView for Count {
        const NAME: &'static str = "count";
        fn apply(
            _: Option<serde_json::Value>,
            e: &cqrs_es_flow::LogEvent,
        ) -> Result<Option<serde_json::Value>, cqrs_es_flow::FlowError> {
            assert!(!e.erased);
            assert_eq!(e.sequence, 2);
            Ok(Some(serde_json::json!(1)))
        }
    }
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    let map = shop_map(&pool).await;
    map.provision("A", &pool).await.unwrap();
    let router = map
        .connect([("A".into(), store(&pool))].into(), |s| s)
        .await
        .unwrap();
    common::append(&pool, "Foo", "gshop/1/x", 1, None)
        .await
        .unwrap();
    store(&pool)
        .tombstone_aggregate("Foo", "gshop/1/x", None)
        .await
        .unwrap();
    horizon(&pool).await;
    sqlx::raw_sql(COMBINED_DDL).execute(&pool).await.unwrap();
    let view = Combined::<_, Count>::open(&router, pool.clone())
        .await
        .unwrap();
    assert_eq!(view.import("A", 5).await.unwrap(), 1);
    assert_eq!(view.import("A", 5).await.unwrap(), 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM flow_import_rows")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    common::append(&pool, "Foo", "gshop/1/x", 1, None)
        .await
        .unwrap();
    horizon(&pool).await;
    assert_eq!(view.import("A", 5).await.unwrap(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM flow_import_rows")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
}

#[sqlx::test(migrations = false)]
async fn router_rejects_missing_inbox_key_at_startup(pool: PgPool) {
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    let map = shop_map(&pool).await;
    map.provision("A", &pool).await.unwrap();
    let stores = || [("A".into(), store(&pool))].into();
    let router = map.connect(stores(), |s| s).await.unwrap();
    router.install_messages("A").await.unwrap();
    shop_map(&pool)
        .await
        .connect(stores(), |s| s)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE flow_inbox DROP CONSTRAINT flow_inbox_pkey")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        shop_map(&pool)
            .await
            .connect(stores(), |s| s)
            .await
            .is_err()
    );
}

#[sqlx::test(migrations = false)]
async fn combined_redaction_is_atomic_and_retries_after_a_lost_ack(pool: PgPool) {
    use postgres_es_flow::shards::*;
    use serde_json::{Value, json};
    struct Attribution;
    impl CombinedView for Attribution {
        const NAME: &'static str = "attribution";
        fn apply(
            _: Option<Value>,
            event: &cqrs_es_flow::LogEvent,
        ) -> Result<Option<Value>, cqrs_es_flow::FlowError> {
            Ok(Some(event.metadata.clone()))
        }
    }
    postgres_es_flow::migrate(&pool).await.unwrap();
    common::setup(&pool).await;
    let map = shop_map(&pool).await;
    map.provision("A", &pool).await.unwrap();
    let router = map
        .connect([("A".into(), store(&pool))].into(), |s| s)
        .await
        .unwrap();
    sqlx::raw_sql(COMBINED_DDL).execute(&pool).await.unwrap();
    for id in ["gshop/1/x", "gshop/1/y"] {
        common::append(&pool, "Foo", id, 1, None).await.unwrap();
    }
    sqlx::query("UPDATE flow_log SET metadata=jsonb_build_object('actor',aggregate_id)")
        .execute(&pool)
        .await
        .unwrap();
    horizon(&pool).await;
    let view = Combined::<_, Attribution>::open(&router, pool.clone())
        .await
        .unwrap();
    assert_eq!(view.import("A", 10).await.unwrap(), 2);
    let load = |id| view.load("A", "Foo", id);
    let before = view.erasure_revision("A").await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    postgres_es_flow::erase_event_metadata(&mut *tx, "actor", "gshop/1/x")
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(view.erasure_revision("A").await.unwrap(), before);
    assert_eq!(
        load("gshop/1/x").await.unwrap(),
        Some(json!({"actor":"gshop/1/x"}))
    );
    postgres_es_flow::erase_event_metadata(&pool, "actor", "gshop/1/x")
        .await
        .unwrap();
    assert!(matches!(
        load("gshop/1/x").await,
        Err(CombinedError::Replay(_))
    ));
    // Force an error only in the source acknowledgement, after the purge commits.
    sqlx::query(
        "ALTER TABLE flow_erasure_consumers ADD CONSTRAINT lost_ack CHECK(false) NOT VALID",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        view.import("A", 10).await,
        Err(CombinedError::Database(_))
    ));
    assert_eq!(view.pending_erasure("A").await.unwrap().len(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM flow_import_rows")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    sqlx::query("ALTER TABLE flow_erasure_consumers DROP CONSTRAINT lost_ack")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(view.import("A", 10).await.unwrap(), 2);
    assert!(view.pending_erasure("A").await.unwrap().is_empty());
    assert_eq!(load("gshop/1/x").await.unwrap(), Some(json!({})));
    assert_eq!(
        load("gshop/1/y").await.unwrap(),
        Some(json!({"actor":"gshop/1/y"}))
    );
    sqlx::query("ALTER TABLE flow_log DISABLE TRIGGER flow_import_update")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        shop_map(&pool)
            .await
            .connect([("A".into(), store(&pool))].into(), |s| s)
            .await
            .is_err()
    );
}
