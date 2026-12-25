#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]
use postgres_es_flow::{CaptureOptions, SchemaDrift, install_capture, migrate, status, verify};
use sqlx::PgPool;
mod common;

async fn setup(pool: &PgPool) {
    migrate(pool).await.unwrap();
    sqlx::query(common::EVENTS_DDL).execute(pool).await.unwrap();
    install_capture(pool, "events", CaptureOptions::default())
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
async fn healthy_and_qualified(pool: PgPool) {
    setup(&pool).await;
    sqlx::raw_sql("CREATE SCHEMA app; CREATE TABLE app.events (LIKE public.events INCLUDING ALL)")
        .execute(&pool)
        .await
        .unwrap();
    install_capture(
        &pool,
        "app.events",
        CaptureOptions::default().with_notify(true),
    )
    .await
    .unwrap();
    verify(
        &pool,
        "app.events",
        CaptureOptions::default().with_notify(true),
    )
    .await
    .unwrap();
    verify(
        &pool,
        "events",
        CaptureOptions::default().with_backfill(false),
    )
    .await
    .unwrap();
    assert!(matches!(
        verify(&pool, "app.events", CaptureOptions::default()).await,
        Err(SchemaDrift::CaptureOptionsDiffer { .. })
    ));
    let s = status(&pool, "events").await.unwrap();
    let ledger = s.ledger.as_ref().unwrap();
    assert_eq!(ledger.len(), postgres_es_flow::MIGRATIONS.len());
    assert_eq!(ledger[0].description, "initial");
    assert_eq!(ledger[0].checksum.len(), 32);
    assert!(ledger[0].applied_at <= chrono::Utc::now());
    assert_eq!(s.capture_enabled, Some('O'));
    assert_eq!(s.capture_options.unwrap(), ["dedupe_commands"]);
    assert!(s.restore_guard && s.truncate_trigger == Some(true) && s.registered == Some(true));
    sqlx::query("ALTER TABLE events ENABLE ALWAYS TRIGGER flow_log_capture")
        .execute(&pool)
        .await
        .unwrap();
    verify(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
}

macro_rules! drift_test {
    ($name:ident, $sql:expr, $pattern:pat) => {
        #[sqlx::test(migrations = false)]
        async fn $name(pool: PgPool) {
            setup(&pool).await;
            sqlx::raw_sql($sql).execute(&pool).await.unwrap();
            let err = verify(&pool, "events", CaptureOptions::default())
                .await
                .unwrap_err();
            assert!(matches!(err, $pattern), "{err:?}");
            status(&pool, "events").await.unwrap();
        }
    };
}
drift_test!(
    ledger_missing,
    "DROP TABLE flow_schema_migrations",
    SchemaDrift::LedgerMissing
);
drift_test!(
    migration_missing,
    "DELETE FROM flow_schema_migrations WHERE version = 1",
    SchemaDrift::MigrationMissing { version: 1 }
);
drift_test!(
    migration_unknown,
    "INSERT INTO flow_schema_migrations VALUES (999,'future','\\x00',now())",
    SchemaDrift::MigrationUnknown { version: 999 }
);
drift_test!(
    checksum_mismatch,
    "UPDATE flow_schema_migrations SET checksum='\\x00' WHERE version = 1",
    SchemaDrift::ChecksumMismatch { version: 1 }
);
drift_test!(
    missing_generation_fence,
    "DROP INDEX flow_one_active_projection",
    SchemaDrift::ProjectionRouting
);
drift_test!(
    events_missing,
    "DROP TABLE events",
    SchemaDrift::EventsTableMissing { .. }
);
drift_test!(
    capture_missing,
    "DROP TRIGGER flow_log_capture ON events",
    SchemaDrift::CaptureTriggerMissing { .. }
);
drift_test!(
    capture_disabled,
    "ALTER TABLE events DISABLE TRIGGER flow_log_capture",
    SchemaDrift::CaptureTriggerDisabled { tgenabled: 'D', .. }
);
drift_test!(
    capture_replica,
    "ALTER TABLE events ENABLE REPLICA TRIGGER flow_log_capture",
    SchemaDrift::CaptureTriggerDisabled { tgenabled: 'R', .. }
);
drift_test!(
    options_differ,
    "SELECT flow_install_capture('public','events',ARRAY['notify'],false)",
    SchemaDrift::CaptureOptionsDiffer { .. }
);
drift_test!(
    truncate_missing,
    "DROP TRIGGER flow_log_truncate ON events",
    SchemaDrift::TruncateTriggerMissing { .. }
);
drift_test!(
    truncate_disabled,
    "ALTER TABLE events DISABLE TRIGGER flow_log_truncate",
    SchemaDrift::TruncateTriggerMissing { .. }
);
drift_test!(
    guard_missing,
    "DROP TRIGGER flow_log_refuse_restored ON flow_log",
    SchemaDrift::RestoreGuardMissing
);
drift_test!(
    guard_disabled,
    "ALTER TABLE flow_log DISABLE TRIGGER flow_log_refuse_restored",
    SchemaDrift::RestoreGuardMissing
);
drift_test!(
    not_registered,
    "DELETE FROM flow_capture_tables",
    SchemaDrift::NotRegistered { .. }
);
drift_test!(
    capture_impostor,
    "DROP TRIGGER flow_log_capture ON events; CREATE TRIGGER flow_log_capture AFTER TRUNCATE ON events FOR EACH STATEMENT EXECUTE FUNCTION flow_log_truncate()",
    SchemaDrift::CaptureTriggerMissing { .. }
);

#[sqlx::test(migrations = false)]
async fn missing_helper_is_reported(pool: PgPool) {
    setup(&pool).await;
    sqlx::query("DROP FUNCTION flow_capture_status(regclass)")
        .execute(&pool)
        .await
        .unwrap();
    let s = status(&pool, "events").await.unwrap();
    assert!(!s.helper_exists && s.capture_options.is_none());
    assert!(matches!(
        verify(&pool, "events", CaptureOptions::default()).await,
        Err(SchemaDrift::Storage(_))
    ));
}

#[sqlx::test(migrations = false)]
async fn read_only_role(pool: PgPool) {
    setup(&pool).await;
    let role = format!("verify_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE ROLE \"{role}\" NOLOGIN"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("GRANT USAGE ON SCHEMA public TO \"{role}\""))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!(
        "GRANT SELECT ON flow_schema_migrations, flow_capture_tables TO \"{role}\""
    ))
    .execute(&pool)
    .await
    .unwrap();
    let role_for_connection = role.clone();
    let readonly = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(move |conn, _| {
            let statement = format!("SET ROLE \"{role_for_connection}\"");
            Box::pin(async move {
                sqlx::query(&statement).execute(conn).await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let verification = verify(&readonly, "events", CaptureOptions::default()).await;
    let write = sqlx::query("DELETE FROM flow_capture_tables")
        .execute(&readonly)
        .await;
    readonly.close().await;
    sqlx::query(&format!("DROP OWNED BY \"{role}\""))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("DROP ROLE \"{role}\""))
        .execute(&pool)
        .await
        .unwrap();
    verification.unwrap();
    assert!(write.is_err(), "read-only role could write");
}

#[sqlx::test(migrations = false)]
async fn option_bytes_and_missing_registry(pool: PgPool) {
    setup(&pool).await;
    sqlx::raw_sql("DROP TRIGGER flow_log_capture ON events; CREATE TRIGGER flow_log_capture AFTER INSERT ON events FOR EACH ROW EXECUTE FUNCTION flow_log_capture('', E'a\\\\b')")
        .execute(&pool).await.unwrap();
    let s = status(&pool, "events").await.unwrap();
    assert_eq!(s.capture_options.unwrap(), ["", "a\\b"]);
    sqlx::query("DROP TABLE flow_capture_tables")
        .execute(&pool)
        .await
        .unwrap();
    let s = status(&pool, "events").await.unwrap();
    assert_eq!(s.registered, Some(false));
    assert_eq!(s.capture_options.unwrap(), ["", "a\\b"]);
}

drift_test!(
    missing_routing,
    "DROP FUNCTION flow_partition_v1(text,text,integer)",
    SchemaDrift::ProjectionRouting
);

#[sqlx::test(migrations = false)]
async fn hash_capture_and_receipt_checks_need_only_parent_access(pool: PgPool) {
    use sqlx::Executor;
    migrate(&pool).await.unwrap();
    pool.execute(
        format!(
            "{} PARTITION BY HASH (aggregate_type,aggregate_id);
        CREATE TABLE part0 PARTITION OF events FOR VALUES WITH (MODULUS 2,REMAINDER 0);
        CREATE TABLE part1 PARTITION OF events FOR VALUES WITH (MODULUS 2,REMAINDER 1)",
            common::EVENTS_DDL
        )
        .as_str(),
    )
    .await
    .unwrap();
    install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    let role = format!("writer_{}", uuid::Uuid::new_v4().simple());
    let mut tx = pool.begin().await.unwrap();
    tx.execute(
        format!(
            "CREATE ROLE {role};
        GRANT USAGE ON SCHEMA public TO {role};
        GRANT SELECT, INSERT ON events, flow_log, flow_commands TO {role};
        GRANT USAGE ON SEQUENCE flow_log_position_seq TO {role};
        GRANT SELECT ON flow_capture_tables, flow_checkpoints TO {role};
        SET LOCAL ROLE {role}"
        )
        .as_str(),
    )
    .await
    .unwrap();
    common::insert_event(&mut tx, "A", "x", 1).await.unwrap();
    let captured: bool = sqlx::query_scalar(
        "SELECT flow_check_capture_of('A','x',1)
        AND (SELECT count(*) FROM flow_log)=1",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert!(captured);
    let error = tx
        .execute("INSERT INTO part0 DEFAULT VALUES")
        .await
        .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
    tx.rollback().await.unwrap();
}
