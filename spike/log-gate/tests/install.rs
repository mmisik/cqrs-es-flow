//! Installer behaviour: identifier validation, idempotence, backfill, jsonb
//! normalization.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

mod common;

use std::time::{Duration, Instant};

use common::{SinkHandler, TestDb, append, create_events_table, create_sink, delivery_report};
use log_gate::guard::OrderingViolation;
use log_gate::{
    BatchOutcome, CaptureOptions, FlowError, Subscription, SubscriptionConfig, install_capture,
    install_schema,
};
use sqlx::PgPool;

/// Runs batches until `expected` events were delivered or the subscription
/// fails. Idle rounds are tolerated: any transaction holding an xid anywhere
/// in the cluster delays visibility.
async fn deliver(
    sub: &Subscription,
    h: &mut SinkHandler,
    expected: usize,
) -> Result<usize, FlowError> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut n = 0;
    while n < expected {
        assert!(Instant::now() < deadline, "delivered {n}/{expected}");
        match sub.run_once(h).await? {
            BatchOutcome::Delivered { events, .. } => n += events,
            BatchOutcome::Idle | BatchOutcome::Contended => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    Ok(n)
}

async fn trigger_count(pool: &PgPool, table: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_trigger WHERE tgrelid = $1::regclass AND tgname = 'flow_log_capture'",
    )
    .bind(table)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn rejects_bad_identifiers_and_is_idempotent() {
    let db = TestDb::new("install", 4).await;
    let pool = db.pool.clone();
    sqlx::raw_sql("CREATE SCHEMA app")
        .execute(&pool)
        .await
        .unwrap();
    create_events_table(&pool, "app.events").await;
    for bad in [
        "events; DROP TABLE app.events",
        "app.events.x",
        "\"app\".events",
        "1x",
    ] {
        assert!(
            matches!(
                install_capture(&pool, bad, CaptureOptions::default()).await,
                Err(FlowError::InvalidIdentifier(_))
            ),
            "{bad}"
        );
    }
    for _ in 0..2 {
        install_schema(&pool).await.unwrap();
        install_capture(&pool, "App.Events", CaptureOptions::default())
            .await
            .unwrap();
    }
    assert_eq!(trigger_count(&pool, "app.events").await, 1);
    append(&pool, "app.events", "T", "a", 3, None)
        .await
        .unwrap();
    let logged: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(logged, 3);
    // A missing table is a clean error, not an injection vector.
    assert!(matches!(
        install_capture(&pool, "nope", CaptureOptions::default()).await,
        Err(FlowError::Database(_))
    ));
    db.drop_db().await;
}

/// Installing on a table that already has events: without backfill the
/// guard parks on the first captured event of a pre-existing aggregate; with
/// backfill (same transaction as CREATE TRIGGER) everything is delivered.
#[tokio::test]
async fn backfill_on_install() {
    for backfill in [false, true] {
        let db = TestDb::new("backfill", 4).await;
        let pool = db.pool.clone();
        create_events_table(&pool, "events").await;
        create_sink(&pool).await;
        for agg in ["a", "b", "c"] {
            append(&pool, "events", "T", agg, 3, None).await.unwrap();
        }
        install_schema(&pool).await.unwrap();
        let copied = install_capture(
            &pool,
            "events",
            CaptureOptions {
                backfill,
                ..CaptureOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(copied, if backfill { 9 } else { 0 });
        append(&pool, "events", "T", "a", 1, None).await.unwrap(); // a#4
        let sub = Subscription::new(pool.clone(), "s", SubscriptionConfig::default())
            .await
            .unwrap();
        let mut h = SinkHandler::new("s", "c");
        let result = deliver(&sub, &mut h, 10).await;
        if backfill {
            assert_eq!(result.unwrap(), 10);
            delivery_report(&pool, "events", "s")
                .await
                .assert_exactly_once_in_order(10);
        } else {
            let err = result.unwrap_err();
            println!("without backfill: {err}");
            assert!(matches!(
                err,
                FlowError::Parked {
                    violation: OrderingViolation::MissingPredecessor { sequence: 4, .. },
                    ..
                }
            ));
        }
        db.drop_db().await;
    }
}

/// payload/metadata are copied json -> jsonb: whitespace and key order are
/// normalized and duplicate keys collapse (last wins).
#[tokio::test]
async fn payload_is_normalized_to_jsonb() {
    let db = TestDb::new("jsonb", 4).await;
    let pool = db.pool.clone();
    create_events_table(&pool, "events").await;
    install_schema(&pool).await.unwrap();
    install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    sqlx::query(
        r#"INSERT INTO events VALUES ('T', 'a', 1, 'E', '1', '{"b": 1,  "a": 2, "a": 3}', '{}')"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let (raw, logged): (String, String) = sqlx::query_as(
        "SELECT e.payload::text, l.payload::text FROM events e JOIN flow_log l USING (aggregate_type, aggregate_id, sequence)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    println!("events.payload {raw}  ->  flow_log.payload {logged}");
    assert_eq!(logged, r#"{"a": 3, "b": 1}"#);
    db.drop_db().await;
}
