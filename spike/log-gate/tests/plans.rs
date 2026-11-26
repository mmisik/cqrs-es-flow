//! Query plans of the reader on a 200k-row log.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

mod common;

use common::{TestDb, setup};
use log_gate::CaptureOptions;
use log_gate::reader::{PEEK_SQL, READ_BATCH_SQL};
use sqlx::{PgConnection, Row};

async fn explain(conn: &mut PgConnection, sql: &str) -> String {
    let rows = sqlx::raw_sql(sql).fetch_all(&mut *conn).await.unwrap();
    rows.iter()
        .map(|r| r.get::<String, _>(0))
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn reader_uses_tx_position_index() {
    let db = TestDb::new("plans", 4).await;
    let pool = db.pool.clone();
    setup(&pool, "events", CaptureOptions::default()).await;
    // 400 transactions x 500 rows, each with its own xid.
    for t in 0..400 {
        sqlx::query(
            "INSERT INTO flow_log (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
             SELECT 'T', $1 || '-' || (g % 50), g / 50 + 1, 'E', '1', '{\"x\": 1}', '{}'
               FROM generate_series(0, 499) g",
        )
        .bind(format!("t{t}"))
        .execute(&pool)
        .await
        .unwrap();
    }
    sqlx::raw_sql("VACUUM ANALYZE flow_log")
        .execute(&pool)
        .await
        .unwrap();
    let (mid_tx, mid_pos): (String, i64) = sqlx::query_as(
        "SELECT l.tx::text, l.position FROM flow_log l ORDER BY l.tx, l.position OFFSET 100000 LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    let mut conn = pool.acquire().await.unwrap();
    sqlx::raw_sql(&format!(
        "PREPARE read_batch(text, bigint, bigint) AS {READ_BATCH_SQL};
         PREPARE peek(text, bigint) AS {PEEK_SQL};"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();

    let mut report = String::new();
    for mode in ["force_custom_plan", "force_generic_plan"] {
        sqlx::raw_sql(&format!("SET plan_cache_mode = {mode}"))
            .execute(&mut *conn)
            .await
            .unwrap();
        let batch = explain(
            &mut conn,
            &format!(
                "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON) EXECUTE read_batch('{mid_tx}', {mid_pos}, 500)"
            ),
        )
        .await;
        let peek = explain(
            &mut conn,
            &format!(
                "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON) EXECUTE peek('{mid_tx}', {mid_pos})"
            ),
        )
        .await;
        report.push_str(&format!(
            "--- {mode}: read_batch (cursor mid-log, 200k rows, LIMIT 500)\n{batch}\n--- {mode}: peek\n{peek}\n"
        ));
        for plan in [&batch, &peek] {
            assert!(
                plan.contains("Index Scan using flow_log_tx_position_idx")
                    || plan.contains("Index Only Scan using flow_log_tx_position_idx"),
                "{plan}"
            );
            assert!(!plan.contains("Seq Scan on flow_log"), "{plan}");
        }
    }
    println!("{report}");
    drop(conn);
    db.drop_db().await;
}
