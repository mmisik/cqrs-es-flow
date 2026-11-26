//! End to end: a store with a large pre-existing log. The built-in wait matcher starts at the
//! head instead of replaying it, and a live payment still wakes the workflow that awaits it.
//! The checkpoint-level rules are unit tests in `src/matcher_start_tests.rs`.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod flowfix;

use cqrs_es_flow::store::WorkflowStatus;
use flowfix::*;
use sqlx::PgPool;

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_live_payment_wakes_the_checkout_over_a_large_backlog(pool: PgPool) {
    let w = World::new(pool.clone()).await;
    sqlx::query(
        "INSERT INTO events
         SELECT 'Acct', 'a' || (g / 10), g % 10 + 1, 'E', '1.0', '{}', '{}'
           FROM generate_series(0, 4999) g",
    )
    .execute(&pool)
    .await
    .unwrap();
    w.settle().await;
    let rt = w
        .builder()
        .workflow(CheckoutWorkflow {
            orders: std::sync::Arc::clone(&w.orders),
            window: chrono::Duration::minutes(30),
        })
        .starter(CheckoutStarter)
        .build()
        .unwrap();

    w.place("o1").await;
    w.tick(&rt).await.unwrap();
    assert_eq!(
        w.only("checkout").await.meta.status,
        WorkflowStatus::Waiting
    );

    let position: (String, i64) =
        sqlx::query_as("SELECT tx::text, position FROM flow_checkpoints WHERE name = 'flow.waits'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let backlog_head: (String, i64) = sqlx::query_as(
        "SELECT tx::text, position FROM flow_log WHERE aggregate_type = 'Acct'
          ORDER BY tx DESC, position DESC LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        (position.0.parse::<u64>().unwrap(), position.1)
            >= (backlog_head.0.parse::<u64>().unwrap(), backlog_head.1),
        "the matcher is at or past the backlog"
    );

    w.payments.execute("pay-o1", Capture(10)).await.unwrap();
    w.tick(&rt).await.unwrap();
    assert_eq!(
        w.only("checkout").await.meta.status,
        WorkflowStatus::Completed
    );
    assert_eq!(w.order_events("o1").await, ["Placed", "Confirmed"]);
}
