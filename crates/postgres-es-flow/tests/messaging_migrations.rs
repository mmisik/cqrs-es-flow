//! Optional messaging migrations, including adoption of application-managed DDL.
#![allow(clippy::unwrap_used)]
use cqrs_es_flow::FlowError;
use postgres_es_flow::messaging;
use sqlx::PgPool;

async fn installed(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT tablename::text FROM pg_tables
         WHERE schemaname = current_schema() AND tablename LIKE 'flow_%' ORDER BY 1",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = false)]
async fn outbox_inside_service_baseline(pool: PgPool) {
    let mut tx = pool.begin().await.unwrap();
    messaging::migrate_outbox(&mut tx).await.unwrap();
    sqlx::query("CREATE VIEW facts AS SELECT body FROM flow_integration_outbox")
        .execute(&mut *tx)
        .await
        .unwrap();
    messaging::verify_outbox(&mut tx).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(installed(&pool).await.is_empty());

    messaging::migrate_outbox(&pool).await.unwrap();
    assert_eq!(
        installed(&pool).await,
        ["flow_integration_outbox", "flow_messaging_migrations"]
    );
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION READ ONLY")
        .execute(&mut *tx)
        .await
        .unwrap();
    messaging::verify_outbox(&mut tx).await.unwrap();
}

#[sqlx::test(migrations = false)]
async fn adopts_manual_outbox_and_preserves_pending_rows(pool: PgPool) {
    sqlx::raw_sql(messaging::OUTBOX_SCHEMA)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO flow_integration_outbox (logical_id,message_id,body)
                 VALUES (gen_random_uuid(),gen_random_uuid(),'pending')",
    )
    .execute(&pool)
    .await
    .unwrap();
    messaging::migrate_outbox(&pool).await.unwrap();
    messaging::migrate(&pool).await.unwrap();
    messaging::migrate_outbox(&pool).await.unwrap();
    let body: Vec<u8> =
        sqlx::query_scalar("SELECT body FROM flow_integration_outbox WHERE published_at IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(body, b"pending");
    assert_eq!(
        installed(&pool).await,
        [
            "flow_integration_inbox",
            "flow_integration_outbox",
            "flow_integration_receipts",
            "flow_integration_violations",
            "flow_messaging_migrations"
        ]
    );
}

#[sqlx::test(migrations = false)]
async fn concurrent_partial_and_full_installs_coexist_with_core(pool: PgPool) {
    messaging::migrate_inbox(&pool).await.unwrap();
    assert_eq!(
        installed(&pool).await,
        [
            "flow_integration_inbox",
            "flow_integration_receipts",
            "flow_messaging_migrations"
        ]
    );
    tokio::try_join!(
        messaging::migrate(&pool),
        messaging::migrate_outbox(&pool),
        messaging::migrate_violations(&pool),
        postgres_es_flow::migrate(&pool),
    )
    .unwrap();
    postgres_es_flow::migrate(&pool).await.unwrap();
    // Published scripts are immutable. Append new versions and pin their hashes here.
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT component || ':' || version || ':' || encode(checksum, 'hex')
         FROM flow_messaging_migrations ORDER BY component, version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        [
            "inbox:1:6dc4d23fc49625511510c4e66a64354c3222519aca5639f9b55cadc17f61404b",
            "outbox:1:a0aa6964972061343e8d28c210cfeda6318d359e65e01c79099b42e09932c146",
            "violations:1:cc3086ef892e0abdccb59b1572edde6660711a77441401941c1d5d08a96838e3",
            "violations:2:13bd688ece26f14b25ab4ccffa1d09b21326e37a22ad677e9925d0a8d511d3b7",
        ]
    );
}

#[sqlx::test(migrations = false)]
async fn incompatible_manual_schema_rolls_back_full_install(pool: PgPool) {
    sqlx::raw_sql(messaging::SCHEMA)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(
        "DROP TABLE flow_integration_outbox;
                   ALTER TABLE flow_integration_violations DROP COLUMN event_id;",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        messaging::migrate(&pool).await,
        Err(FlowError::Invalid(_))
    ));
    assert_eq!(
        installed(&pool).await,
        [
            "flow_integration_inbox",
            "flow_integration_receipts",
            "flow_integration_violations"
        ]
    );
}

#[sqlx::test(migrations = false)]
async fn detects_history_and_index_drift(pool: PgPool) {
    messaging::migrate_outbox(&pool).await.unwrap();
    for change in [
        "UPDATE flow_messaging_migrations SET checksum = 'changed'",
        "UPDATE flow_messaging_migrations SET version = 99",
        "DROP INDEX flow_integration_ready",
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(change).execute(&mut *tx).await.unwrap();
        assert!(matches!(
            messaging::verify_outbox(&mut tx).await,
            Err(FlowError::Invalid(_))
        ));
        assert!(matches!(
            messaging::migrate_outbox(&mut tx).await,
            Err(FlowError::Invalid(_))
        ));
        tx.rollback().await.unwrap();
    }
}
