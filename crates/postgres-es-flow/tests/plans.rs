//! The batch read and the peek must use the `(tx, position)` index under generic plans
//! (sqlx switches to them after five executions).
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout
)]

mod common;

use postgres_es_flow::__sql::{PEEK, latest_position, read_batch, write_position};
use sqlx::{Executor, PgPool};

async fn explain(conn: &mut sqlx::PgConnection, sql: &str, call: &str) -> String {
    conn.execute(format!("PREPARE q(text, bigint, bigint) AS {sql}").as_str())
        .await
        .unwrap();
    let lines: Vec<String> = sqlx::query_scalar(&format!("EXPLAIN (COSTS OFF) EXECUTE q({call})"))
        .persistent(false)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    conn.execute("DEALLOCATE q").await.unwrap();
    lines.join("\n")
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn batch_read_and_peek_never_seq_scan_flow_log(pool: PgPool) {
    // 200k rows over 400 transactions (explicit small tx ids, all below any real xmin); the
    // cursor sits in the middle, so the readable tail is large.
    sqlx::query(
        "INSERT INTO flow_log (tx, aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         SELECT (3 + g / 500)::text::xid8, 'T', 'agg-' || (g % 5000), g / 5000 + 1, 'E', '1', '{}', '{}'
           FROM generate_series(0, 199999) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE flow_log")
        .execute(&pool)
        .await
        .unwrap();

    let mut conn = pool.acquire().await.unwrap();
    conn.execute("SET plan_cache_mode = force_generic_plan")
        .await
        .unwrap();
    // Cursor (tx 203, position of the 100,000th row).
    let batch = explain(&mut conn, &read_batch(500), "'203', 100000, 0").await;
    println!("{batch}");
    assert!(!batch.contains("Seq Scan on flow_log"), "{batch}");
    assert!(
        !batch.contains("Hash Join") && !batch.contains("Sort"),
        "{batch}"
    );
    assert!(batch.contains("flow_log_tx_position"), "{batch}");
    assert!(
        batch.contains("flow_log_aggregate_type_aggregate_id_sequence_key"),
        "predecessor probe uses the unique index:\n{batch}"
    );

    let peek = explain(&mut conn, PEEK, "'203', 100000, 0").await;
    println!("{peek}");
    assert!(!peek.contains("Seq Scan"), "{peek}");
    assert!(peek.contains("flow_log_tx_position"), "{peek}");
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn latest_position_uses_the_aggregate_sequence_index(pool: PgPool) {
    sqlx::query(
        "INSERT INTO flow_log (tx, aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         SELECT (3 + g / 500)::text::xid8, 'T', 'agg-' || (g % 5000), g / 5000 + 1, 'E', '1', '{}', '{}'
           FROM generate_series(0, 199999) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ANALYZE flow_log")
        .execute(&pool)
        .await
        .unwrap();

    let mut conn = pool.acquire().await.unwrap();
    conn.execute("SET plan_cache_mode = force_generic_plan")
        .await
        .unwrap();
    for (sql, params, call) in [
        (latest_position(), "text, text", "'T', 'agg-42'"),
        (write_position(), "text, text, text", "'T', 'agg-42', 'w-1'"),
    ] {
        conn.execute(format!("PREPARE q({params}) AS {sql}").as_str())
            .await
            .unwrap();
        let lines: Vec<String> =
            sqlx::query_scalar(&format!("EXPLAIN (COSTS OFF) EXECUTE q({call})"))
                .persistent(false)
                .fetch_all(&mut *conn)
                .await
                .unwrap();
        conn.execute("DEALLOCATE q").await.unwrap();
        let plan = lines.join("\n");
        println!("{plan}");
        // The catalog probe (capture readiness) scans pg_trigger, which is small.
        assert!(!plan.contains("Seq Scan on flow_log"), "{plan}");
        assert!(!plan.contains("Sort"), "{plan}");
        assert!(
            plan.contains("flow_log_aggregate_type_aggregate_id_sequence_key"),
            "{plan}"
        );
    }
}
