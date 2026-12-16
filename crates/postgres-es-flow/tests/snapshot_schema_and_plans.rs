//! Tasks 5.4 — Consumer-owned snapshot DDL, schema verification, event-only compatibility,
//! and indexed range tail-read query plans on a long stream.
#![cfg(feature = "snapshot")]
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout
)]

mod common;

use common::snapshot_fixture::UPSTREAM_SNAPSHOTS_DDL;
use common::*;
use postgres_es_flow::snapshot::{
    DEFAULT_SNAPSHOTS_TABLE, PgSnapshotRepository, SNAPSHOTS_DDL, SnapshotSchemaDrift,
    install_snapshot_events_guard, snapshots_table_ddl, status_snapshot_table,
    verify_snapshot_table,
};
use postgres_es_flow::{CaptureOptions, migrate, verify};
use sqlx::{Executor, PgPool};

#[sqlx::test(migrations = false)]
async fn clean_provisioning_and_custom_table_verify_cleanly(pool: PgPool) {
    migrate(&pool).await.unwrap();
    setup(&pool).await;
    // Event-only verification passes without any snapshot table present.
    verify(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();

    // Missing table is detected.
    let err = verify_snapshot_table(&pool, DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::TableMissing { .. }),
        "{err}"
    );

    // Default DDL provisions cleanly and passes verification.
    sqlx::query(SNAPSHOTS_DDL).execute(&pool).await.unwrap();
    verify_snapshot_table(&pool, DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();

    let status = status_snapshot_table(&pool, DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();
    assert!(status.table_exists);
    assert_eq!(
        status.primary_key.as_deref(),
        Some(&["aggregate_type".to_owned(), "aggregate_id".to_owned(),][..])
    );
    assert_eq!(status.columns.len(), 5);

    // Custom table DDL also verifies cleanly.
    let custom_ddl = snapshots_table_ddl("custom_agg_snapshots").unwrap();
    sqlx::query(&custom_ddl).execute(&pool).await.unwrap();
    verify_snapshot_table(&pool, "custom_agg_snapshots")
        .await
        .unwrap();

    // Existing event-only verifier remains unaffected.
    verify(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn wrong_key_and_missing_or_wrong_columns_are_detected(pool: PgPool) {
    // 1. Upstream three-column `snapshots` key: missing `schema_version`/`state` AND wrong PK.
    sqlx::query(UPSTREAM_SNAPSHOTS_DDL)
        .execute(&pool)
        .await
        .unwrap();
    let err = verify_snapshot_table(&pool, "snapshots").await.unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::MissingColumn { .. }),
        "{err}"
    );

    // 2. Same columns as `aggregate_snapshots`, but 3-column PK `(aggregate_type, aggregate_id, last_sequence)`.
    sqlx::query(
        "CREATE TABLE bad_pk_snapshots (
            aggregate_type text NOT NULL,
            aggregate_id   text NOT NULL,
            last_sequence  bigint NOT NULL,
            schema_version bigint NOT NULL,
            state          jsonb NOT NULL,
            PRIMARY KEY (aggregate_type, aggregate_id, last_sequence)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = verify_snapshot_table(&pool, "bad_pk_snapshots")
        .await
        .unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::WrongPrimaryKey { ref actual, .. } if actual == &["aggregate_type", "aggregate_id", "last_sequence"]),
        "{err}"
    );

    // 3. Reversed PK order `(aggregate_id, aggregate_type)`.
    sqlx::query(
        "CREATE TABLE reversed_pk_snapshots (
            aggregate_type text NOT NULL,
            aggregate_id   text NOT NULL,
            last_sequence  bigint NOT NULL,
            schema_version bigint NOT NULL,
            state          jsonb NOT NULL,
            PRIMARY KEY (aggregate_id, aggregate_type)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = verify_snapshot_table(&pool, "reversed_pk_snapshots")
        .await
        .unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::WrongPrimaryKey { .. }),
        "{err}"
    );

    // 4. Missing primary key.
    sqlx::query(
        "CREATE TABLE no_pk_snapshots (
            aggregate_type text NOT NULL,
            aggregate_id   text NOT NULL,
            last_sequence  bigint NOT NULL,
            schema_version bigint NOT NULL,
            state          jsonb NOT NULL
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = verify_snapshot_table(&pool, "no_pk_snapshots")
        .await
        .unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::PrimaryKeyMissing { .. }),
        "{err}"
    );

    // 5. Missing column (`schema_version` omitted).
    sqlx::query(
        "CREATE TABLE missing_col_snapshots (
            aggregate_type text NOT NULL,
            aggregate_id   text NOT NULL,
            last_sequence  bigint NOT NULL,
            state          jsonb NOT NULL,
            PRIMARY KEY (aggregate_type, aggregate_id)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = verify_snapshot_table(&pool, "missing_col_snapshots")
        .await
        .unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::MissingColumn { ref column, .. } if column == "schema_version"),
        "{err}"
    );

    // 6. Wrong column type (`state` is `json` instead of `jsonb`).
    sqlx::query(
        "CREATE TABLE wrong_type_snapshots (
            aggregate_type text NOT NULL,
            aggregate_id   text NOT NULL,
            last_sequence  bigint NOT NULL,
            schema_version bigint NOT NULL,
            state          json NOT NULL,
            PRIMARY KEY (aggregate_type, aggregate_id)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = verify_snapshot_table(&pool, "wrong_type_snapshots")
        .await
        .unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::InvalidColumnType { ref column, .. } if column == "state"),
        "{err}"
    );

    // 7. Nullable column (`state` nullable).
    sqlx::query(
        "CREATE TABLE nullable_col_snapshots (
            aggregate_type text NOT NULL,
            aggregate_id   text NOT NULL,
            last_sequence  bigint NOT NULL,
            schema_version bigint NOT NULL,
            state          jsonb,
            PRIMARY KEY (aggregate_type, aggregate_id)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = verify_snapshot_table(&pool, "nullable_col_snapshots")
        .await
        .unwrap_err();
    assert!(
        matches!(err, SnapshotSchemaDrift::NullableColumn { ref column, .. } if column == "state"),
        "{err}"
    );

    // 8. Deferrable primary key (`DEFERRABLE INITIALLY IMMEDIATE` / `DEFERRED`), which
    //    PostgreSQL rejects on `ON CONFLICT`.
    for mode in ["INITIALLY IMMEDIATE", "INITIALLY DEFERRED"] {
        let name = if mode.ends_with("IMMEDIATE") {
            "deferrable_imm_snapshots"
        } else {
            "deferrable_def_snapshots"
        };
        sqlx::query(&format!(
            "CREATE TABLE {name} (
                aggregate_type text NOT NULL,
                aggregate_id   text NOT NULL,
                last_sequence  bigint CHECK (last_sequence >= 1) NOT NULL,
                schema_version bigint CHECK (schema_version >= 1) NOT NULL,
                state          jsonb NOT NULL,
                PRIMARY KEY (aggregate_type, aggregate_id) DEFERRABLE {mode}
            )"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let err = verify_snapshot_table(&pool, name).await.unwrap_err();
        assert!(
            matches!(err, SnapshotSchemaDrift::DeferrablePrimaryKey { ref table } if table == name),
            "{mode}: {err}"
        );
    }

    // 9. Valid NOT DEFERRABLE primary key + additional DEFERRABLE UNIQUE constraint on the same
    //    columns (e.g. reverse order or same order), which PostgreSQL also rejects on ON CONFLICT.
    for (suffix, mode) in [
        (
            "rev_imm",
            "UNIQUE (aggregate_id, aggregate_type) DEFERRABLE INITIALLY IMMEDIATE",
        ),
        (
            "rev_def",
            "UNIQUE (aggregate_id, aggregate_type) DEFERRABLE INITIALLY DEFERRED",
        ),
        (
            "same_imm",
            "UNIQUE (aggregate_type, aggregate_id) DEFERRABLE INITIALLY IMMEDIATE",
        ),
    ] {
        let name = format!("extra_deferrable_uq_{suffix}");
        sqlx::query(&format!(
            "CREATE TABLE {name} (
                aggregate_type text NOT NULL,
                aggregate_id   text NOT NULL,
                last_sequence  bigint CHECK (last_sequence >= 1) NOT NULL,
                schema_version bigint CHECK (schema_version >= 1) NOT NULL,
                state          jsonb NOT NULL,
                PRIMARY KEY (aggregate_type, aggregate_id),
                CONSTRAINT uq_{suffix} {mode}
            )"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let status = status_snapshot_table(&pool, &name).await.unwrap();
        assert!(!status.primary_key_deferrable);
        assert_eq!(
            status.deferrable_unique_constraints,
            vec![format!("uq_{suffix}")]
        );

        let err = verify_snapshot_table(&pool, &name).await.unwrap_err();
        assert!(
            matches!(
                err,
                SnapshotSchemaDrift::DeferrableUniqueConstraint { ref table, ref constraint, .. }
                if table == &name && constraint == &format!("uq_{suffix}")
            ),
            "{suffix}: {err}"
        );
    }

    // 10. Non-deferrable additional unique constraint on the same columns is fine for ON CONFLICT.
    sqlx::query(
        "CREATE TABLE extra_immediate_uq_snapshots (
            aggregate_type text NOT NULL,
            aggregate_id   text NOT NULL,
            last_sequence  bigint CHECK (last_sequence >= 1) NOT NULL,
            schema_version bigint CHECK (schema_version >= 1) NOT NULL,
            state          jsonb NOT NULL,
            PRIMARY KEY (aggregate_type, aggregate_id),
            CONSTRAINT uq_immediate_rev UNIQUE (aggregate_id, aggregate_type)
        )",
    )
    .execute(&pool)
    .await
    .unwrap();
    verify_snapshot_table(&pool, "extra_immediate_uq_snapshots")
        .await
        .unwrap();
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn tail_read_uses_indexed_range_scan_on_long_stream(pool: PgPool) {
    create_events_table(&pool).await;
    sqlx::query(SNAPSHOTS_DDL).execute(&pool).await.unwrap();

    // Populate 150,000 events across 150 aggregates (1,000 events per aggregate).
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         SELECT 'Counter', 'agg-' || (g / 1000), (g % 1000) + 1, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":1}}'::json, '{}'::json
           FROM generate_series(0, 149999) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE events").execute(&pool).await.unwrap();

    let repo = PgSnapshotRepository::new(pool.clone());
    let tail_sql = repo.__tail_events_sql().to_owned();

    let mut conn = pool.acquire().await.unwrap();
    conn.execute("SET plan_cache_mode = force_generic_plan")
        .await
        .unwrap();
    conn.execute(format!("PREPARE tail_q(text, text, bigint) AS {tail_sql}").as_str())
        .await
        .unwrap();
    let lines: Vec<String> =
        sqlx::query_scalar("EXPLAIN (COSTS OFF) EXECUTE tail_q('Counter', 'agg-42', 900)")
            .persistent(false)
            .fetch_all(&mut *conn)
            .await
            .unwrap();
    conn.execute("DEALLOCATE tail_q").await.unwrap();
    let plan = lines.join("\n");
    println!("tail plan:\n{plan}");

    assert!(!plan.contains("Seq Scan"), "{plan}");
    assert!(!plan.contains("Sort"), "{plan}");
    assert!(plan.contains("events_pkey"), "{plan}");
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn head_validation_and_empty_tail_stay_o1_on_100k_single_aggregate_stream(pool: PgPool) {
    create_events_table(&pool).await;
    sqlx::query(SNAPSHOTS_DDL).execute(&pool).await.unwrap();

    // Populate 100,000 events all on ONE aggregate (worst case where a full stream scan would hit
    // the entire table).
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         SELECT 'Counter', 'single-100k', g, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":1}}'::json, '{}'::json
           FROM generate_series(1, 100000) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("VACUUM ANALYZE events")
        .execute(&pool)
        .await
        .unwrap();

    let repo = PgSnapshotRepository::new(pool.clone());
    let head_sql = repo.__head_bounds_sql().to_owned();
    let tail_sql = repo.__tail_events_sql().to_owned();

    let mut conn = pool.acquire().await.unwrap();
    conn.execute(format!("PREPARE head_q(text, text) AS {head_sql}").as_str())
        .await
        .unwrap();
    let head_lines: Vec<String> = sqlx::query_scalar(
        "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) EXECUTE head_q('Counter', 'single-100k')",
    )
    .persistent(false)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    conn.execute("DEALLOCATE head_q").await.unwrap();
    let head_plan = head_lines.join("\n");
    println!("100k head bounds plan:\n{head_plan}");

    assert!(!head_plan.contains("Seq Scan"), "{head_plan}");
    assert!(head_plan.contains("Index Only Scan"), "{head_plan}");
    assert!(head_plan.contains("events_pkey"), "{head_plan}");

    // Parse top-level buffer count: `Buffers: shared hit=N ...` -> must stay O(1) (<= 32 buffers).
    let root_buffers_line = head_lines
        .iter()
        .find(|line| line.trim_start().starts_with("Buffers:"))
        .expect("root Buffers line in EXPLAIN ANALYZE");
    let shared_hits: usize = root_buffers_line
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("hit=")?.parse::<usize>().ok())
        .unwrap_or(0);
    assert!(
        shared_hits <= 32,
        "expected O(1) buffer hits on 100k stream, got {shared_hits} in:\n{head_plan}"
    );

    conn.execute(format!("PREPARE tail_empty_q(text, text, bigint) AS {tail_sql}").as_str())
        .await
        .unwrap();
    let tail_lines: Vec<String> = sqlx::query_scalar(
        "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) EXECUTE tail_empty_q('Counter', 'single-100k', 100000)",
    )
    .persistent(false)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    conn.execute("DEALLOCATE tail_empty_q").await.unwrap();
    let tail_plan = tail_lines.join("\n");
    println!("100k empty tail plan:\n{tail_plan}");

    assert!(!tail_plan.contains("Seq Scan"), "{tail_plan}");
    assert!(tail_plan.contains("events_pkey"), "{tail_plan}");
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn update_guard_invalidates_via_primary_key_index_on_100k_snapshots(pool: PgPool) {
    create_events_table(&pool).await;
    sqlx::query(SNAPSHOTS_DDL).execute(&pool).await.unwrap();
    install_snapshot_events_guard(&pool, "events", DEFAULT_SNAPSHOTS_TABLE)
        .await
        .unwrap();

    // Populate 100,001 snapshot rows, flush stats, and reset counters on one connection so
    // background/pooled connections do not skew `pg_stat_user_tables` after reset.
    let mut conn = pool.acquire().await.unwrap().detach();
    sqlx::query(
        "INSERT INTO aggregate_snapshots (aggregate_type, aggregate_id, last_sequence, schema_version, state)
         SELECT 'Counter', 'snap-' || lpad(g::text, 6, '0'), 1, 1, '{\"total\":1}'::jsonb
           FROM generate_series(0, 100000) AS g",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('Counter', 'snap-000042', 1, 'Incremented', '1.0', '{\"Incremented\":{\"delta\":1}}'::json, '{}'::json)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("VACUUM ANALYZE aggregate_snapshots")
        .execute(&mut conn)
        .await
        .unwrap();

    let has_flush: bool =
        sqlx::query_scalar("SELECT to_regprocedure('pg_stat_force_next_flush()') IS NOT NULL")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    if has_flush {
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&mut conn)
            .await
            .unwrap();
    }
    sqlx::query("SELECT pg_stat_reset_single_table_counters('aggregate_snapshots'::regclass)")
        .execute(&mut conn)
        .await
        .unwrap();

    sqlx::query(
        "UPDATE events
            SET payload = '{\"Incremented\":{\"delta\":0}}'::json
          WHERE aggregate_type = 'Counter' AND aggregate_id = 'snap-000042' AND sequence = 1",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    if has_flush {
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&mut conn)
            .await
            .unwrap();
    }
    sqlx::Connection::close(conn).await.unwrap();

    // Confirm PostgreSQL invalidated via the primary-key index with zero sequential scans
    // (check stats BEFORE running `SELECT count(*) FROM aggregate_snapshots`).
    let mut seq_scan = 0i64;
    let mut seq_tup_read = 0i64;
    let mut idx_scan = 0i64;
    let mut idx_tup_fetch = 0i64;
    for _ in 0..40 {
        sqlx::query("SELECT pg_stat_clear_snapshot()")
            .execute(&pool)
            .await
            .unwrap();
        let row: (Option<i64>, Option<i64>, Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT seq_scan, seq_tup_read, idx_scan, idx_tup_fetch
               FROM pg_stat_user_tables
              WHERE relid = 'aggregate_snapshots'::regclass",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        seq_scan = row.0.unwrap_or(0);
        seq_tup_read = row.1.unwrap_or(0);
        idx_scan = row.2.unwrap_or(0);
        idx_tup_fetch = row.3.unwrap_or(0);
        if idx_scan >= 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    assert_eq!(seq_scan, 0, "expected 0 seq_scan, got {seq_scan}");
    assert_eq!(
        seq_tup_read, 0,
        "expected 0 sequential tuple reads, got {seq_tup_read}"
    );
    assert!(
        idx_scan >= 1,
        "expected indexed deletion, got idx_scan={idx_scan}"
    );
    assert!(
        idx_tup_fetch <= 5,
        "expected O(1) index fetches, got idx_tup_fetch={idx_tup_fetch}"
    );

    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM aggregate_snapshots")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(remaining, 100_000);
}
