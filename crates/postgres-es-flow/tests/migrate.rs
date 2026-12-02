//! `migrate` and its private ledger: coexistence with an application's own sqlx migrations in
//! both orders, idempotence, concurrent callers, checksum protection, the raw scripts, and the
//! pin that freezes the released scripts.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

use std::path::PathBuf;

use cqrs_es_flow::FlowError;
use postgres_es_flow::{MIGRATE_LOCK_KEY, MIGRATIONS, migrate};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use sqlx::migrate::Migrator;

mod common;

/// An application's sqlx migrations, numbered from 1 so the first collides with ours.
async fn app_migrator(dir: &str) -> Migrator {
    let path: PathBuf = std::env::temp_dir().join(format!(
        "postgres-es-flow-app-migrations-{}-{dir}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();
    for (name, sql) in [
        (
            "1_orders.sql",
            "CREATE TABLE app_orders (id int PRIMARY KEY);",
        ),
        (
            "2_items.sql",
            "CREATE TABLE app_items (id int PRIMARY KEY);",
        ),
        (
            "3_audit.sql",
            "CREATE TABLE app_audit (id int PRIMARY KEY);",
        ),
        ("4_more.sql", "CREATE TABLE app_more (id int PRIMARY KEY);"),
    ] {
        std::fs::write(path.join(name), sql).unwrap();
    }
    Migrator::new(path.as_path()).await.unwrap()
}

async fn count(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

async fn ledger_versions(pool: &PgPool) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM flow_schema_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn app_ledger_versions(pool: &PgPool) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

fn all_versions() -> Vec<i64> {
    MIGRATIONS.iter().map(|m| m.version).collect()
}

#[sqlx::test(migrations = false)]
async fn capture_registration_keeps_independent_logs_separate(pool: PgPool) {
    let mut conn = pool.acquire().await.unwrap();
    sqlx::raw_sql("CREATE SCHEMA flow_a; CREATE SCHEMA flow_b; CREATE SCHEMA app")
        .execute(&mut *conn)
        .await
        .unwrap();
    for schema in ["flow_a", "flow_b"] {
        sqlx::query(&format!("SET search_path TO {schema}"))
            .execute(&mut *conn)
            .await
            .unwrap();
        for migration in MIGRATIONS {
            sqlx::raw_sql(migration.sql)
                .execute(&mut *conn)
                .await
                .unwrap();
        }
        sqlx::query(common::EVENTS_DDL)
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query("SELECT flow_install_capture($1, 'events')")
            .bind(schema)
            .execute(&mut *conn)
            .await
            .unwrap();
        let head = if schema == "flow_a" { 2_i64 } else { 1 };
        sqlx::query(
            "INSERT INTO events SELECT 'T', 'shared-id', n, 'E', '1', '{}', '{}'
               FROM generate_series(1, $1) AS n",
        )
        .bind(head)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    // Flow B also captures a table outside its own schema, so the registry must follow the
    // trigger function's identity across schema boundaries.
    sqlx::raw_sql(
        r#"CREATE TABLE app."order.events" (LIKE flow_b.events INCLUDING ALL);
           SELECT flow_install_capture('app', 'order.events')"#,
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let registered: Vec<String> =
        sqlx::query_scalar("SELECT events_table FROM flow_capture_tables ORDER BY events_table")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    assert_eq!(registered, [r#"app."order.events""#, "flow_b.events"]);
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT flow_check_capture_of('T', 'shared-id', 1)")
            .fetch_one(&mut *conn)
            .await
            .unwrap()
    );

    sqlx::raw_sql(
        r#"DROP TRIGGER flow_log_capture ON app."order.events";
           INSERT INTO app."order.events" VALUES ('T', 'missed', 1, 'E', '1', '{}', '{}')"#,
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let err = sqlx::query_scalar::<_, bool>("SELECT flow_check_capture_of('T', 'missed', NULL)")
        .fetch_one(&mut *conn)
        .await
        .unwrap_err();
    assert!(
        err.as_database_error().is_some_and(|db| {
            db.code().as_deref() == Some("FLW04") && db.message().contains(r#"app."order.events""#)
        }),
        "{err:?}"
    );
}

async fn assert_flow_schema_usable(pool: &PgPool) {
    for table in [
        "flow_log",
        "flow_checkpoints",
        "flow_sagas",
        "flow_commands",
        "flow_capture_tables",
        "flow_view_rows",
    ] {
        assert_eq!(
            count(pool, &format!("SELECT count(*) FROM {table}")).await,
            0,
            "{table} exists"
        );
    }
}

#[sqlx::test(migrations = false)]
async fn migrate_after_the_applications_sqlx_migrations_coexists(pool: PgPool) {
    let app = app_migrator("after").await;
    app.run(&pool).await.unwrap();
    migrate(&pool).await.unwrap();

    assert_flow_schema_usable(&pool).await;
    assert_eq!(ledger_versions(&pool).await, all_versions());
    assert_eq!(
        app_ledger_versions(&pool).await,
        vec![1, 2, 3, 4],
        "application ledger untouched"
    );
    app.run(&pool)
        .await
        .expect("the application's migrator still accepts its ledger");
}

#[sqlx::test(migrations = false)]
async fn the_applications_sqlx_migrations_after_migrate_coexist(pool: PgPool) {
    migrate(&pool).await.unwrap();
    let app = app_migrator("before").await;
    app.run(&pool).await.unwrap();

    assert_flow_schema_usable(&pool).await;
    assert_eq!(app_ledger_versions(&pool).await, vec![1, 2, 3, 4]);
    assert_eq!(ledger_versions(&pool).await, all_versions());
    migrate(&pool)
        .await
        .expect("migrate is still a no-op next to the application's ledger");
}

#[sqlx::test(migrations = false)]
async fn migrate_is_idempotent_and_records_one_row_per_migration(pool: PgPool) {
    migrate(&pool).await.unwrap();
    migrate(&pool).await.unwrap();
    assert_eq!(ledger_versions(&pool).await, all_versions());
    let described: Vec<(i64, String, i32)> = sqlx::query_as(
        "SELECT version, description, octet_length(checksum) FROM flow_schema_migrations
          ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    for (row, migration) in described.iter().zip(MIGRATIONS) {
        assert_eq!(row.0, migration.version);
        assert_eq!(row.1, migration.description);
        assert_eq!(row.2, 32, "a sha256 checksum");
    }
    assert!(
        sqlx::query("SELECT 1 FROM _sqlx_migrations")
            .fetch_optional(&pool)
            .await
            .is_err(),
        "migrate does not create sqlx's ledger"
    );
}

#[sqlx::test(migrations = false)]
async fn migrate_upgrades_v1_in_place_without_rewriting_its_checksum(pool: PgPool) {
    let v1 = &MIGRATIONS[0];
    sqlx::raw_sql(v1.sql).execute(&pool).await.unwrap();
    sqlx::query(
        "CREATE TABLE flow_schema_migrations (
            version bigint PRIMARY KEY,
            description text NOT NULL,
            checksum bytea NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO flow_schema_migrations (version, description, checksum)
         VALUES ($1, $2, sha256(convert_to($3, 'UTF8')))",
    )
    .bind(v1.version)
    .bind(v1.description)
    .bind(v1.sql)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "CREATE TABLE events (
            aggregate_type text NOT NULL,
            aggregate_id text NOT NULL,
            sequence bigint NOT NULL,
            event_type text NOT NULL,
            event_version text NOT NULL,
            payload jsonb NOT NULL,
            metadata jsonb NOT NULL,
            PRIMARY KEY (aggregate_type, aggregate_id, sequence)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO events VALUES ('T', 'a', 1, 'E', '1', '{\"value\":1}', '{}')")
        .execute(&pool)
        .await
        .unwrap();

    migrate(&pool).await.unwrap();
    assert_eq!(ledger_versions(&pool).await, vec![1, 2, 3, 4]);
    let v1_checksum: String = sqlx::query_scalar(
        "SELECT encode(checksum, 'hex') FROM flow_schema_migrations WHERE version=1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        v1_checksum, "858cf39f68d364e2a3c83119c97a60efb4f66844bf271b0515b4e7d7528d3531",
        "the released v1 script checksum remains unchanged"
    );

    let copied = postgres_es_flow::install_capture(&pool, "events", Default::default())
        .await
        .unwrap();
    assert_eq!(copied, 1, "the v1 database backfills its jsonb event");
    sqlx::query("INSERT INTO events VALUES ('T', 'a', 2, 'E', '1', '{\"value\":2}', '{}')")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM flow_log WHERE aggregate_type='T' AND aggregate_id='a'"
        )
        .await,
        2,
        "the upgraded capture trigger accepts further jsonb events"
    );
}

#[sqlx::test(migrations = false)]
async fn concurrent_migrate_calls_are_serialized(pool: PgPool) {
    let calls: Vec<_> = (0..6)
        .map(|_| {
            let pool = pool.clone();
            tokio::spawn(async move { migrate(&pool).await })
        })
        .collect();
    for call in calls {
        call.await
            .unwrap()
            .expect("every concurrent migrate succeeds");
    }
    assert_eq!(ledger_versions(&pool).await, all_versions());
    assert_flow_schema_usable(&pool).await;
}

#[sqlx::test(migrations = false)]
async fn migrate_waits_for_the_advisory_lock(pool: PgPool) {
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATE_LOCK_KEY)
        .execute(&mut *holder)
        .await
        .unwrap();
    let running = tokio::spawn({
        let pool = pool.clone();
        async move { migrate(&pool).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(
        !running.is_finished(),
        "migrate blocks while another process holds the lock"
    );
    holder.rollback().await.unwrap();
    running.await.unwrap().unwrap();
    assert_eq!(ledger_versions(&pool).await, all_versions());
}

#[sqlx::test(migrations = false)]
async fn a_changed_applied_migration_is_refused_and_names_the_version(pool: PgPool) {
    migrate(&pool).await.unwrap();
    sqlx::query("UPDATE flow_schema_migrations SET checksum = '\\x00'::bytea WHERE version = 1")
        .execute(&pool)
        .await
        .unwrap();
    let err = migrate(&pool).await.unwrap_err();
    let FlowError::Invalid(message) = &err else {
        panic!("expected Invalid, got {err:?}");
    };
    assert!(message.contains("migration 1 "), "{message}");
    assert!(message.contains("checksum"), "{message}");
}

#[sqlx::test(migrations = false)]
async fn a_migration_this_version_does_not_know_is_refused(pool: PgPool) {
    migrate(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO flow_schema_migrations (version, description, checksum)
         VALUES (999, 'from_the_future', '\\x00')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = migrate(&pool).await.unwrap_err();
    assert!(
        matches!(&err, FlowError::Invalid(m) if m.contains("migration 999")),
        "{err:?}"
    );
}

#[sqlx::test(migrations = false)]
async fn a_failing_baseline_rolls_back_and_can_be_retried(pool: PgPool) {
    // Block an index on flow_sagas after the baseline has created the log tables.
    sqlx::query("CREATE VIEW flow_sagas AS SELECT 1 AS id")
        .execute(&pool)
        .await
        .unwrap();
    assert!(migrate(&pool).await.is_err());
    assert!(ledger_versions(&pool).await.is_empty());
    let log_exists: bool = sqlx::query_scalar("SELECT to_regclass('flow_log') IS NOT NULL")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!log_exists, "the early log DDL rolled back");
    sqlx::query("DROP VIEW flow_sagas")
        .execute(&pool)
        .await
        .unwrap();
    migrate(&pool)
        .await
        .expect("a later call applies the baseline");
    assert_eq!(ledger_versions(&pool).await, all_versions());
}

#[sqlx::test(migrations = false)]
async fn the_raw_scripts_apply_with_any_other_tool(pool: PgPool) {
    assert_eq!(
        all_versions(),
        (1..=i64::try_from(MIGRATIONS.len()).unwrap()).collect::<Vec<_>>(),
        "consecutive from 1"
    );
    for migration in MIGRATIONS {
        sqlx::raw_sql(migration.sql).execute(&pool).await.unwrap();
    }
    assert_flow_schema_usable(&pool).await;
    assert!(
        sqlx::query("SELECT 1 FROM flow_schema_migrations")
            .fetch_optional(&pool)
            .await
            .is_err(),
        "applying the scripts yourself skips our ledger"
    );
}

#[test]
fn the_hidden_sqlx_migrator_matches_the_public_scripts() {
    let hidden = &postgres_es_flow::MIGRATOR.migrations;
    assert_eq!(hidden.len(), MIGRATIONS.len());
    for (a, b) in hidden.iter().zip(MIGRATIONS) {
        assert_eq!(a.version, b.version);
        assert_eq!(a.sql.as_ref(), b.sql);
        assert!(
            a.description.replace(' ', "_").ends_with(b.description)
                || a.description == b.description
        );
    }
}

/// `(version, description, sha256 hex of the script)` of every shipped migration.
///
/// The hash is over the UTF-8 bytes of the script, the same bytes the ledger's checksum covers
/// (`sha256(convert_to(sql, 'UTF8'))` in `migrate`).
const PINNED: &[(i64, &str, &str)] = &[
    (
        1,
        "initial",
        "858cf39f68d364e2a3c83119c97a60efb4f66844bf271b0515b4e7d7528d3531",
    ),
    (
        2,
        "jsonb capture columns",
        "dfd3c8f7afb3bb4e7ee9ffd565e139046e701217276f75fb0f3321b5fa86dc89",
    ),
    (
        3,
        "event metadata erasure",
        "7c3db71670af609bc0c190b138574df40dca440e4c313931771856f2a331072b",
    ),
    (
        4,
        "flow log tombstone",
        "7f13a656b48e9b44e3b7af63225838b028225f28ec0f4adb88292c00d9fbe465",
    ),
];

const FROZEN: &str = "A database stores the checksum it applied, and `migrate` refuses to \
    continue on a mismatch. An intentional pre-production baseline reset must update the pin \
    and document that existing local databases need reprovisioning.";

/// Hex sha256 of a script's UTF-8 bytes.
fn sha256_hex(sql: &str) -> String {
    format!("{:x}", Sha256::digest(sql.as_bytes()))
}

#[test]
fn the_shipped_migration_scripts_match_the_pin() {
    for (migration, (version, description, hash)) in MIGRATIONS.iter().zip(PINNED) {
        assert_eq!(
            (migration.version, migration.description),
            (*version, *description),
            "migration {version} (`{description}`) changed its version or name. {FROZEN}"
        );
        assert_eq!(
            sha256_hex(migration.sql),
            *hash,
            "the script of migration {version} (`{description}`) changed. {FROZEN}"
        );
    }
    assert_eq!(
        MIGRATIONS.len(),
        PINNED.len(),
        "MIGRATIONS has {} entries but PINNED has {}. {FROZEN}",
        MIGRATIONS.len(),
        PINNED.len()
    );
}

/// The pin hashes the same bytes as the runtime ledger: what `migrate` stores equals the pin.
#[sqlx::test(migrations = false)]
async fn the_ledger_checksums_equal_the_pin(pool: PgPool) {
    migrate(&pool).await.unwrap();
    let rows: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT version, description, encode(checksum, 'hex')
           FROM flow_schema_migrations ORDER BY version",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let pinned: Vec<(i64, String, String)> = PINNED
        .iter()
        .map(|(v, d, h)| (*v, (*d).to_owned(), (*h).to_owned()))
        .collect();
    assert_eq!(
        rows, pinned,
        "the checksums `migrate` stores differ from PINNED (or from the bytes the test hashes). \
         {FROZEN}"
    );
}
