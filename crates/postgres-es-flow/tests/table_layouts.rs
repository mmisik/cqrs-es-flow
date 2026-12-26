//! Disposable consumer schema experiment. Run via tests/topology/table_layouts.py.
#![cfg(feature = "snapshot")]
#![allow(clippy::unwrap_used, clippy::print_stdout, missing_docs)]

mod common;

use postgres_es_flow::snapshot::{
    self, PgSnapshotRepository, SNAPSHOTS_DDL, verify_snapshot_table,
};
use postgres_es_flow::{
    CaptureOptions, erase_aggregate, install_capture, migrate, rebase_after_logical_restore, verify,
};
use sqlx::{Executor, PgConnection, PgPool};
use std::time::Instant;

const SNAP: &str = "aggregate_snapshots";
const REPLACE: &str = "INSERT INTO aggregate_snapshots VALUES ('A','1',10,1,'10')
 ON CONFLICT (aggregate_type,aggregate_id) DO UPDATE SET last_sequence=excluded.last_sequence,state=excluded.state";
const APPEND: &str =
    r#"INSERT INTO events VALUES ('A','1',$1,'Add','1','1','{"flow.command_id":"once"}')"#;
const BYTES: &str = "SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class
 WHERE relnamespace='public'::regnamespace AND relkind='r'
 AND (relname IN ('events','aggregate_snapshots','events_old','aggregate_snapshots_old')
      OR relname ~ '^(events|aggregate_snapshots)_p[0-9]+$')";

async fn check(pool: &PgPool) {
    verify(pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    verify_snapshot_table(pool, SNAP).await.unwrap();
    let roots: Vec<String> = sqlx::query_scalar("SELECT flow_captured_tables()::text")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(roots, ["events"]);
    let equal: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (
        SELECT FROM events e FULL JOIN flow_log l USING(aggregate_type,aggregate_id,sequence)
        WHERE e.sequence IS NULL OR l.sequence IS NULL OR e.payload::jsonb<>l.payload
           OR e.metadata::jsonb<>l.metadata OR e.event_type<>l.event_type OR e.event_version<>l.event_version)")
        .fetch_one(pool).await.unwrap();
    assert!(equal);
}

// The old and new tables coexist only in this offline transaction. LIKE
// covers this fixture's keys and checks, not arbitrary consumer dependencies.
async fn copy(conn: &mut PgConnection, table: &str, n: i32) {
    let clause = if n == 0 {
        ""
    } else {
        " PARTITION BY HASH (aggregate_type,aggregate_id)"
    };
    conn.execute(
        format!(
            "ALTER TABLE {table} RENAME TO {table}_old;
        CREATE TABLE {table} (LIKE {table}_old INCLUDING ALL){clause}"
        )
        .as_str(),
    )
    .await
    .unwrap();
    for i in 0..n {
        conn.execute(
            format!(
                "CREATE TABLE {table}_p{i} PARTITION OF {table}
            FOR VALUES WITH (MODULUS {n}, REMAINDER {i})"
            )
            .as_str(),
        )
        .await
        .unwrap();
    }
    conn.execute(format!("INSERT INTO {table} SELECT * FROM {table}_old").as_str())
        .await
        .unwrap();
    let equal: bool = sqlx::query_scalar(&format!(
        "SELECT NOT EXISTS (
        SELECT FROM {table} a FULL JOIN {table}_old b USING(aggregate_type,aggregate_id{})
        WHERE to_jsonb(a) IS DISTINCT FROM to_jsonb(b))",
        if table == "events" { ",sequence" } else { "" }
    ))
    .fetch_one(conn)
    .await
    .unwrap();
    assert!(equal);
}

async fn switch(pool: &PgPool, e: i32, s: i32, abort: bool) {
    let mut tx = pool.begin().await.unwrap();
    tx.execute("SET LOCAL lock_timeout='2s'; SET LOCAL statement_timeout='30s'")
        .await
        .unwrap();
    let start = Instant::now();
    tx.execute("LOCK TABLE events,aggregate_snapshots IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let locked = Instant::now();
    let lsn: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let before: i64 = sqlx::query_scalar(BYTES).fetch_one(&mut *tx).await.unwrap();
    copy(&mut tx, "events", e).await;
    copy(&mut tx, SNAP, s).await;
    let both: i64 = sqlx::query_scalar(BYTES).fetch_one(&mut *tx).await.unwrap();
    tx.execute("DROP TABLE events_old,aggregate_snapshots_old")
        .await
        .unwrap();
    assert_eq!(
        install_capture(&mut *tx, "events", CaptureOptions::default())
            .await
            .unwrap(),
        0
    );
    tx.execute(
        snapshot::snapshot_events_guard_ddl("events", SNAP)
            .unwrap()
            .as_str(),
    )
    .await
    .unwrap();
    let wal: i64 = sqlx::query_scalar(
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::text::pg_lsn)::bigint",
    )
    .bind(lsn)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let finish = Instant::now();
    if abort {
        tx.rollback().await.unwrap()
    } else {
        tx.commit().await.unwrap()
    }
    let end = Instant::now();
    println!(
        "RESULT {}",
        serde_json::json!({"events":e,"snapshots":s,"abort":abort,
        "lock_wait_us":(locked-start).as_micros(),"held_us":(end-locked).as_micros(),
        "finish_us":(end-finish).as_micros(),"before":before,"copy":both-before,"wal":wal})
    );
    check(pool).await;
}

async fn seed(pool: &PgPool) {
    migrate(pool).await.unwrap();
    pool.execute(common::EVENTS_DDL).await.unwrap();
    pool.execute(SNAPSHOTS_DDL).await.unwrap();
    pool.execute("INSERT INTO events SELECT 'A',id::text,n,'Add','1','1','{}'
        FROM generate_series(1,1000) id CROSS JOIN generate_series(1,10) n;
        INSERT INTO aggregate_snapshots SELECT 'A',id::text,10,1,'10' FROM generate_series(1,1000) id").await.unwrap();
    assert_eq!(
        install_capture(pool, "events", CaptureOptions::default())
            .await
            .unwrap(),
        10000
    );
    check(pool).await;
}

async fn plans(pool: &PgPool) {
    let repo = PgSnapshotRepository::new(pool.clone());
    let mut tx = pool.begin().await.unwrap();
    tx.execute("ANALYZE events; ANALYZE aggregate_snapshots")
        .await
        .unwrap();
    for (name, table, sql) in [
        ("head", "events", repo.__head_bounds_sql()),
        ("tail", "events", repo.__tail_events_sql()),
        (
            "full",
            "events",
            "SELECT * FROM events WHERE aggregate_type=$1 AND aggregate_id=$2 ORDER BY sequence",
        ),
        (
            "replace",
            SNAP,
            "UPDATE aggregate_snapshots SET state='10' WHERE aggregate_type=$1 AND aggregate_id=$2",
        ),
        (
            "erase",
            "events",
            "DELETE FROM events WHERE aggregate_type=$1 AND aggregate_id=$2",
        ),
    ] {
        let leaf: String = sqlx::query_scalar(&format!(
            "SELECT tableoid::regclass::text FROM {table}
            WHERE aggregate_type='A' AND aggregate_id='1' LIMIT 1"
        ))
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let args = if name == "tail" {
            "'A','1',8"
        } else {
            "'A','1'"
        };
        tx.execute(format!("PREPARE {name}_q AS {sql}").as_str())
            .await
            .unwrap();
        for mode in ["force_generic_plan", "force_custom_plan"] {
            tx.execute(format!("SET LOCAL plan_cache_mode={mode}").as_str())
                .await
                .unwrap();
            tx.execute("SAVEPOINT plan").await.unwrap();
            let plan = sqlx::query_scalar::<_, String>(&format!(
                "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) EXECUTE {name}_q({args})"
            ))
            .fetch_all(&mut *tx)
            .await
            .unwrap()
            .join("\n");
            tx.execute("ROLLBACK TO plan").await.unwrap();
            let scans: Vec<_> = plan
                .lines()
                .filter(|l| {
                    l.contains("Scan") && !l.contains("Bitmap Index") && l.contains("loops=")
                })
                .filter_map(|line| line.split_once(" on ")?.1.split_whitespace().next())
                .collect();
            assert!(scans.contains(&leaf.as_str()), "{plan}");
            let pruned = scans.iter().all(|w| *w == leaf);
            // PostgreSQL 13 generic ModifyTable plans can visit every leaf.
            if mode == "force_custom_plan" || !matches!(name, "replace" | "erase") {
                assert!(pruned, "{plan}");
            }
            println!(
                "PLAN {}",
                serde_json::json!({"query":name,"mode":mode,"leaf":leaf,
                "pruned":pruned,"scans":scans,"plan":plan})
            );
        }
        tx.execute(format!("DEALLOCATE {name}_q").as_str())
            .await
            .unwrap();
    }
    tx.rollback().await.unwrap();
}

// Exercise capture installation on an already populated partition tree.
// Roll back the deliberately uncaptured event and all trigger changes.
async fn backfill(pool: &PgPool) {
    let mut tx = pool.begin().await.unwrap();
    tx.execute(
        "DROP TRIGGER flow_log_capture ON events;
        INSERT INTO events VALUES ('A','1',11,'Add','1','1','{}')",
    )
    .await
    .unwrap();
    for expected in [1, 0] {
        assert_eq!(
            install_capture(&mut *tx, "events", CaptureOptions::default())
                .await
                .unwrap(),
            expected
        );
    }
    tx.rollback().await.unwrap();
}

async fn race(pool: &PgPool) {
    let append = || sqlx::query(APPEND).bind(11_i64).execute(pool);
    let (a, b) = tokio::join!(append(), append());
    let ((Ok(_), Err(err)) | (Err(err), Ok(_))) = (a, b) else {
        panic!("expected one winner")
    };
    assert_eq!(
        err.as_database_error().unwrap().code().as_deref(),
        Some("23505")
    );
    let duplicate = sqlx::query(APPEND)
        .bind(12_i64)
        .execute(pool)
        .await
        .unwrap_err();
    assert_eq!(
        duplicate.as_database_error().unwrap().code().as_deref(),
        Some("FLW01")
    );
    pool.execute("UPDATE aggregate_snapshots SET last_sequence=9,state='9' WHERE aggregate_id='1'")
        .await
        .unwrap();
    let (a, b) = tokio::join!(pool.execute(REPLACE), pool.execute(REPLACE));
    assert_eq!(
        (a.unwrap().rows_affected(), b.unwrap().rows_affected()),
        (1, 1)
    );
    let mut tx = pool.begin().await.unwrap();
    tx.execute("INSERT INTO events VALUES ('A','1',2,'Add','1','1','{}') ON CONFLICT DO NOTHING")
        .await
        .unwrap();
    let kept:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM aggregate_snapshots WHERE aggregate_id='1' AND last_sequence=10)")
        .fetch_one(&mut *tx).await.unwrap();
    assert!(kept);
    tx.execute("UPDATE events SET payload='2' WHERE aggregate_id='1' AND sequence=2")
        .await
        .unwrap();
    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*) FROM aggregate_snapshots WHERE aggregate_id='1'")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    assert_eq!(remaining, 0);
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    tx.execute("TRUNCATE events").await.unwrap();
    let clean: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT FROM aggregate_snapshots) AND NOT EXISTS(SELECT FROM flow_log)",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert!(clean);
    tx.rollback().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(
        snapshot::discard_snapshot_in_transaction(&mut tx, "A", "2")
            .await
            .unwrap()
    );
    tx.execute("DELETE FROM events WHERE aggregate_type='A' AND aggregate_id='2'")
        .await
        .unwrap();
    assert_eq!(erase_aggregate(&mut *tx, "A", "2").await.unwrap().log, 10);
    tx.commit().await.unwrap();
}

async fn validate(pool: &PgPool) {
    check(pool).await;
    let counts: (i64, i64, i64, bool) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events),
        (SELECT count(*) FROM aggregate_snapshots),(SELECT count(*) FROM flow_commands),
        NOT EXISTS(SELECT FROM events WHERE aggregate_id='2') AND
        NOT EXISTS(SELECT FROM aggregate_snapshots WHERE aggregate_id='2') AND
        (SELECT bool_and(s.state::text::bigint=t.n) FROM aggregate_snapshots s JOIN
        (SELECT aggregate_id,sum(payload::text::bigint) n FROM events WHERE sequence<=10 GROUP BY aggregate_id) t USING(aggregate_id))")
        .fetch_one(pool).await.unwrap();
    assert_eq!(counts, (9991, 999, 1, true));
}

async fn drift(pool: &PgPool, table: &str) {
    let leaf = format!("{table}_p0");
    let mut conn = pool.acquire().await.unwrap();
    conn.execute(
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO layout_writer").as_str(),
    )
    .await
    .unwrap();
    conn.execute("SET ROLE layout_writer").await.unwrap();
    let parent_count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(parent_count > 0);
    for action in [
        format!("INSERT INTO {leaf} DEFAULT VALUES"),
        format!("DELETE FROM {leaf}"),
        format!("TRUNCATE {leaf}"),
        format!("ALTER TABLE {table} DETACH PARTITION {leaf}"),
    ] {
        let err = conn.execute(action.as_str()).await.unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("42501")
        );
    }
    conn.execute("RESET ROLE").await.unwrap();
    let mut faults = vec![
        (
            format!("GRANT UPDATE ON {leaf} TO layout_writer"),
            format!("REVOKE UPDATE ON {leaf} FROM layout_writer"),
        ),
        (
            format!("ALTER TABLE {table} DETACH PARTITION {leaf}"),
            String::new(),
        ),
    ];
    if table == "events" {
        faults.insert(
            0,
            (
                format!("ALTER TABLE {leaf} DISABLE TRIGGER flow_log_capture"),
                format!("ALTER TABLE {leaf} ENABLE TRIGGER flow_log_capture"),
            ),
        );
    }
    for (fault, repair) in faults {
        conn.execute(fault.as_str()).await.unwrap();
        if table == "events" {
            assert!(matches!(
                verify(pool, table, CaptureOptions::default()).await,
                Err(postgres_es_flow::SchemaDrift::StreamPartitions)
            ));
        } else {
            assert!(matches!(
                verify_snapshot_table(pool, table).await,
                Err(snapshot::SnapshotSchemaDrift::StreamPartitions)
            ));
        }
        if !repair.is_empty() {
            conn.execute(repair.as_str()).await.unwrap();
        }
    }
}

#[tokio::test]
#[ignore = "tests/topology/table_layouts.py provisions an isolated database"]
async fn layout() {
    let pool = PgPool::connect(&std::env::var("LAYOUT_TEST_URL").unwrap())
        .await
        .unwrap();
    let e = std::env::var("EVENT_PARTS")
        .unwrap()
        .parse::<i32>()
        .unwrap();
    let s = std::env::var("SNAP_PARTS").unwrap().parse::<i32>().unwrap();
    match std::env::var("LAYOUT_PHASE").unwrap().as_str() {
        "seed" => {
            seed(&pool).await;
            switch(&pool, e, s, true).await;
            switch(&pool, e, s, false).await;
            backfill(&pool).await;
            plans(&pool).await;
            race(&pool).await;
            validate(&pool).await;
        }
        "restart" => validate(&pool).await,
        "restore" => {
            rebase_after_logical_restore(&pool).await.unwrap();
            validate(&pool).await;
            switch(&pool, 0, 0, false).await;
            validate(&pool).await;
            pool.execute("INSERT INTO events VALUES ('A','1',12,'Add','1','1','{}')")
                .await
                .unwrap();
            check(&pool).await;
        }
        "drift" => {
            if e > 0 {
                drift(&pool, "events").await;
            }
            if s > 0 {
                drift(&pool, SNAP).await;
            }
        }
        _ => unreachable!(),
    }
    pool.close().await;
}

#[sqlx::test(migrations = false)]
async fn hash_layout_checks_capture_backfill_and_leaf_drift(pool: PgPool) {
    migrate(&pool).await.unwrap();
    pool.execute(common::EVENTS_DDL).await.unwrap();
    pool.execute(SNAPSHOTS_DDL).await.unwrap();
    let mut conn = pool.acquire().await.unwrap();
    copy(&mut conn, "events", 4).await;
    copy(&mut conn, SNAP, 4).await;
    drop(conn);
    install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    check(&pool).await;
    backfill(&pool).await;
    pool.execute(
        "ALTER TABLE events_p0 DISABLE TRIGGER flow_log_capture;
        GRANT UPDATE(state) ON aggregate_snapshots_p0 TO PUBLIC",
    )
    .await
    .unwrap();
    assert!(matches!(
        verify(&pool, "events", CaptureOptions::default()).await,
        Err(postgres_es_flow::SchemaDrift::StreamPartitions)
    ));
    assert!(matches!(
        verify_snapshot_table(&pool, SNAP).await,
        Err(snapshot::SnapshotSchemaDrift::StreamPartitions)
    ));
    pool.execute(
        "ALTER TABLE events_p0 ENABLE TRIGGER flow_log_capture;
        REVOKE UPDATE(state) ON aggregate_snapshots_p0 FROM PUBLIC",
    )
    .await
    .unwrap();
    check(&pool).await;
    pool.execute("ALTER TABLE events DETACH PARTITION events_p0")
        .await
        .unwrap();
    assert!(matches!(
        verify(&pool, "events", CaptureOptions::default()).await,
        Err(postgres_es_flow::SchemaDrift::StreamPartitions)
    ));
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn log_partition_candidates_lose_a_global_key(pool: PgPool) {
    // Use real column types. Preserve whichever unique key PostgreSQL allows.
    pool.execute(
        "CREATE TABLE by_position (LIKE flow_log INCLUDING DEFAULTS) PARTITION BY RANGE(position);
        ALTER TABLE by_position ADD PRIMARY KEY(position);
        CREATE TABLE early PARTITION OF by_position FOR VALUES FROM (0) TO (100);
        CREATE TABLE late PARTITION OF by_position FOR VALUES FROM (100) TO (200);
        CREATE TABLE by_stream (LIKE flow_log INCLUDING DEFAULTS) PARTITION BY HASH(aggregate_type,aggregate_id);
        ALTER TABLE by_stream ADD UNIQUE(aggregate_type,aggregate_id,sequence);
        CREATE TABLE even_streams PARTITION OF by_stream FOR VALUES WITH (MODULUS 2,REMAINDER 0);
        CREATE TABLE odd_streams PARTITION OF by_stream FOR VALUES WITH (MODULUS 2,REMAINDER 1)",
    )
    .await
    .unwrap();
    for ddl in [
        "ALTER TABLE by_position ADD UNIQUE(aggregate_type,aggregate_id,sequence)",
        "ALTER TABLE by_stream ADD PRIMARY KEY(position)",
    ] {
        let err = pool.execute(ddl).await.unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("0A000")
        );
    }
    pool.execute("INSERT INTO by_position SELECT n,pg_current_xact_id(),'A','same',1,'Add','1','1','{}',now(),false FROM (VALUES(1),(101)) p(n);
        INSERT INTO by_stream SELECT 1,pg_current_xact_id(),'A',n::text,1,'Add','1','1','{}',now(),false FROM generate_series(1,64) n").await.unwrap();
    for relation in ["by_position", "by_stream"] {
        let leaves: i64 =
            sqlx::query_scalar(&format!("SELECT count(DISTINCT tableoid) FROM {relation}"))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(leaves, 2);
    }
}
