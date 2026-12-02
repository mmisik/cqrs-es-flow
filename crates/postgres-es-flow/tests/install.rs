//! `install_capture`: validation, name folding, backfill, refusal, re-install, trigger options.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;
use cqrs_es_flow::FlowError;
use postgres_es_flow::{CaptureOptions, install_capture};
use sqlx::PgPool;

async fn flow_log_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn trigger_def(pool: &PgPool, table: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT pg_get_triggerdef(t.oid) FROM pg_trigger t
          WHERE t.tgrelid = $1::regclass AND t.tgname = 'flow_log_capture'",
    )
    .bind(table)
    .fetch_optional(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn rejects_names_postgres_es_would_not_splice_safely(pool: PgPool) {
    create_events_table(&pool).await;
    for bad in [
        "",
        "1events",
        "ev ents",
        "events;drop table events",
        "a.b.c",
        "\"events\"",
        ".events",
        "events.",
        &"x".repeat(64),
    ] {
        let err = install_capture(&pool, bad, CaptureOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, FlowError::Invalid(_)), "{bad:?}: {err:?}");
    }
    let err = install_capture(&pool, "no_such_table", CaptureOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(err, FlowError::Invalid(_)), "{err:?}");
    assert!(trigger_def(&pool, "events").await.is_none());
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn folds_to_lower_case_and_accepts_schema_qualified_names(pool: PgPool) {
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA app; {}",
        EVENTS_DDL.replace("TABLE events", "TABLE app.domain_events")
    ))
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        install_capture(&pool, "App.Domain_Events", CaptureOptions::default())
            .await
            .unwrap(),
        0
    );
    assert!(trigger_def(&pool, "app.domain_events").await.is_some());
    sqlx::query("INSERT INTO app.domain_events VALUES ('T', 'x', 1, 'E', '1', '{\"a\":1}', '{}')")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(flow_log_count(&pool).await, 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn refuses_a_non_empty_table_without_backfill(pool: PgPool) {
    create_events_table(&pool).await;
    sqlx::query("INSERT INTO events VALUES ('T', 'x', 1, 'E', '1', '{}', '{}')")
        .execute(&pool)
        .await
        .unwrap();
    let err = install_capture(
        &pool,
        "events",
        CaptureOptions::default().with_backfill(false),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, FlowError::Invalid(m) if m.contains("not empty")),
        "{err:?}"
    );
    assert!(trigger_def(&pool, "events").await.is_none(), "rolled back");
    assert_eq!(flow_log_count(&pool).await, 0);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn backfills_existing_events_in_aggregate_order(pool: PgPool) {
    create_events_table(&pool).await;
    // Insert out of order on purpose.
    sqlx::query(
        "INSERT INTO events VALUES
            ('T', 'b', 2, 'E', '1', '{\"b\": 1,  \"a\": 2}', '{\"k\":\"v\"}'),
            ('T', 'b', 1, 'E', '1', '{}', '{}'),
            ('T', 'a', 1, 'E', '1', '{}', '{}')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let copied = install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    assert_eq!(copied, 3);
    let rows: Vec<(String, i64)> =
        sqlx::query_as("SELECT aggregate_id, sequence FROM flow_log ORDER BY position")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        [
            ("a".to_owned(), 1),
            ("b".to_owned(), 1),
            ("b".to_owned(), 2)
        ]
    );
    let payload: serde_json::Value = sqlx::query_scalar(
        "SELECT payload FROM flow_log WHERE aggregate_id = 'b' AND sequence = 2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(payload, serde_json::json!({"a": 2, "b": 1}));
    append(&pool, "T", "a", 1, None).await.unwrap();
    assert_eq!(flow_log_count(&pool).await, 4);
    // Backfilled and live rows pass the ordering guard end to end (see hazards.rs for parking).
    let live_tx: String = sqlx::query_scalar(
        "SELECT tx::text FROM flow_log WHERE aggregate_id = 'a' AND sequence = 2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let backfill_tx: String = sqlx::query_scalar(
        "SELECT tx::text FROM flow_log WHERE aggregate_id = 'a' AND sequence = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(live_tx.parse::<u64>().unwrap() > backfill_tx.parse::<u64>().unwrap());
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn reinstall_changes_options_and_never_double_captures(pool: PgPool) {
    setup(&pool).await;
    let def = trigger_def(&pool, "events").await.unwrap();
    assert!(
        !def.contains("notify") && !def.contains("strict_order"),
        "{def}"
    );

    append(&pool, "T", "a", 1, None).await.unwrap();
    // Re-install over the existing trigger with options; no backfill is needed (and nothing is
    // copied twice) even though the table is not empty.
    let copied = install_capture(
        &pool,
        "events",
        CaptureOptions::default()
            .with_notify(true)
            .with_strict_order(true)
            .with_backfill(false)
            .with_dedupe_commands(false),
    )
    .await
    .unwrap();
    assert_eq!(copied, 0);
    let def = trigger_def(&pool, "events").await.unwrap();
    assert!(
        def.contains("'notify'") && def.contains("'strict_order'") && !def.contains("dedupe"),
        "{def}"
    );
    // A backfilling re-install is idempotent too (ON CONFLICT DO NOTHING).
    let copied = install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    assert_eq!(copied, 0);
    assert_eq!(flow_log_count(&pool).await, 1);
    let triggers: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'events'::regclass AND NOT tgisinternal",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(triggers, 2);
}

/// Without the `notify` option the trigger sends no NOTIFY; with it, one per transaction.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn notify_is_opt_in(pool: PgPool) {
    use sqlx::postgres::PgListener;
    setup(&pool).await;
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen("flow_log").await.unwrap();
    append(&pool, "T", "a", 2, None).await.unwrap();
    let got = tokio::time::timeout(std::time::Duration::from_millis(400), listener.recv()).await;
    assert!(got.is_err(), "default install must not NOTIFY");

    install_capture(
        &pool,
        "events",
        CaptureOptions::default()
            .with_notify(true)
            .with_backfill(false),
    )
    .await
    .unwrap();
    append(&pool, "T", "b", 3, None).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv())
        .await
        .expect("notified")
        .unwrap();
    // Folded: three events in one transaction, one notification.
    let more = tokio::time::timeout(std::time::Duration::from_millis(300), listener.recv()).await;
    assert!(more.is_err(), "notifications are folded per transaction");
}

/// Services storing their event payload/metadata as `jsonb`
/// plan the backfill and the trigger's `flow_json_to_jsonb(NEW.…)` calls against the `jsonb`
/// overload from migration 0002. Function resolution is static, so without it `install_capture`
/// fails before any row is copied — the overload is what makes such tables installable.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn captures_jsonb_event_tables(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE events
        (
            aggregate_type text                         NOT NULL,
            aggregate_id   text                         NOT NULL,
            sequence       bigint CHECK (sequence >= 0) NOT NULL,
            event_type     text                         NOT NULL,
            event_version  text                         NOT NULL,
            payload        jsonb                        NOT NULL,
            metadata       jsonb                        NOT NULL,
            PRIMARY KEY (aggregate_type, aggregate_id, sequence)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    // One existing event, so the backfill's INSERT .. SELECT must plan (and run).
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('T', 'a', 1, 'E', '1', '{\"k\":1}', '{\"flow.command_id\":\"c-1\"}')",
    )
    .execute(&pool)
    .await
    .unwrap();

    let copied = install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    assert_eq!(copied, 1, "the existing jsonb event is backfilled");
    let (log_payload, log_metadata): (serde_json::Value, serde_json::Value) = sqlx::query_as(
        "SELECT payload, metadata FROM flow_log WHERE aggregate_type = 'T' AND aggregate_id = 'a'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(log_payload, serde_json::json!({ "k": 1 }));
    assert_eq!(
        log_metadata,
        serde_json::json!({ "flow.command_id": "c-1" })
    );

    // Live appends resolve the trigger's jsonb calls against the same overload.
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('T', 'a', 2, 'E', '1', '{\"k\":2}', '{}')",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(flow_log_count(&pool).await, 2);
}
