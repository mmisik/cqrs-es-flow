//! The example on a real Postgres: aggregates through stock postgres-es, the capture trigger,
//! the worker, the projection written in the checkpoint transaction.
//!
//! Needs `DATABASE_URL` (see the example's README). `#[sqlx::test]` creates a fresh database
//! for each test, so tests do not see each other's tables.
//!
//! The store runs with `use_worker_clock`, so the worker's `ManualClock` also drives due times
//! in SQL: the payment window passes with `advance`, not with sleeping.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use checkout::app::Settings;
use checkout::domain::{OrderCommand, PaymentCommand, payment_id};
use checkout::pg::PgApp;
use cqrs_es_flow::{ManualClock, Worker};
use postgres_es_flow::PgFlowStoreOptions;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

#[path = "postgres/facts.rs"]
mod facts;
#[path = "postgres/local.rs"]
mod local;

async fn app(pool: PgPool) -> (PgApp, Worker, ManualClock) {
    app_with(pool, Settings::default()).await
}

async fn app_with(pool: PgPool, settings: Settings) -> (PgApp, Worker, ManualClock) {
    let options = PgFlowStoreOptions::default()
        .with_use_worker_clock(true)
        .with_peek_interval(Duration::from_millis(5));
    let app = PgApp::install_with(pool, options).await.unwrap();
    let clock = ManualClock::default();
    let worker = app.worker(settings).clock(clock.clone()).build().unwrap();
    (app, worker, clock)
}

/// Runs the worker until a pass finds nothing to do.
///
/// The log reader only takes rows older than every running transaction in the *cluster*, so a
/// freshly committed event can stay hidden for a moment, and a step's own events (a `Confirmed`
/// for the projection) need another pass. A deterministic test therefore waits for the horizon
/// and repeats `run_once` until it is idle. (`Worker::run` needs no such care: it keeps polling.)
async fn settle(app: &PgApp, worker: &Worker) {
    let started = std::time::Instant::now();
    loop {
        while sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM flow_log
                             WHERE tx >= pg_snapshot_xmin(pg_current_snapshot()))",
        )
        .fetch_one(&app.pool)
        .await
        .unwrap()
        {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "log never settled"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let report = worker.run_once().await.unwrap();
        if report.events_handled + report.steps_run + report.deliveries == 0 {
            return;
        }
    }
}

async fn place(app: &PgApp, id: &str) {
    let place = OrderCommand::Place {
        order_id: id.to_owned(),
        customer: "ada".to_owned(),
        total_cents: 4_200,
    };
    app.orders.execute(id, place).await.unwrap();
}

async fn summary(app: &PgApp, id: &str) -> Option<(String, i64)> {
    sqlx::query_as("SELECT status, total_cents FROM order_summary WHERE order_id = $1")
        .bind(id)
        .fetch_optional(&app.pool)
        .await
        .unwrap()
}

async fn order_events(app: &PgApp, id: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT event_type FROM events WHERE aggregate_type = 'Order' AND aggregate_id = $1
          ORDER BY sequence",
    )
    .bind(id)
    .fetch_all(&app.pool)
    .await
    .unwrap()
}

/// Polls the read model until the order has `status`.
async fn wait_for(app: &PgApp, id: &str, status: &str) {
    let started = std::time::Instant::now();
    while summary(app, id).await.is_none_or(|(s, _)| s != status) {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "{id} never became {status}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `(status, step)` of the checkout instances. The table is still called `flow_sagas`: storage
/// names keep the old vocabulary on purpose.
async fn checkouts(app: &PgApp) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT status, step FROM flow_sagas WHERE saga = 'checkout' ORDER BY created_at",
    )
    .fetch_all(&app.pool)
    .await
    .unwrap()
}

#[sqlx::test]
async fn paid_orders_are_confirmed_and_unpaid_orders_cancelled(pool: PgPool) {
    let (app, worker, clock) = app(pool).await;

    place(&app, "paid").await;
    place(&app, "unpaid").await;
    settle(&app, &worker).await;

    assert_eq!(
        summary(&app, "paid").await,
        Some(("reserved".into(), 4_200))
    );
    assert_eq!(
        order_events(&app, "paid").await,
        ["Placed", "StockReserved"]
    );

    clock.advance(Duration::from_secs(120));
    let capture = PaymentCommand::Capture {
        amount_cents: 4_200,
    };
    app.payments
        .execute(&payment_id("paid"), capture)
        .await
        .unwrap();
    settle(&app, &worker).await;
    assert_eq!(summary(&app, "paid").await.unwrap().0, "confirmed");

    clock.advance(Duration::from_secs(14 * 60));
    settle(&app, &worker).await;
    assert_eq!(summary(&app, "unpaid").await.unwrap().0, "cancelled");
    assert_eq!(
        order_events(&app, "unpaid").await,
        ["Placed", "StockReserved", "Cancelled"]
    );
    assert_eq!(
        order_events(&app, "paid").await.last().unwrap(),
        "Confirmed"
    );

    let finished = checkouts(&app).await;
    assert_eq!(finished.len(), 2);
    assert!(finished.iter().all(|(status, _)| status == "completed"));
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM flow_deadlines WHERE status = 'scheduled'")
            .fetch_one(&app.pool)
            .await
            .unwrap();
    assert_eq!(pending, 0);

    let report = worker.run_once().await.unwrap();
    assert_eq!(report.steps_run + report.deliveries, 0);
}

/// Review finding P2-1, on Postgres: the customer pays before the checkout has run its first
/// step. The checkout looks at the payment, so the order is confirmed, not cancelled.
#[sqlx::test]
async fn a_payment_captured_before_the_checkout_first_runs_confirms_the_order(pool: PgPool) {
    let (app, worker, clock) = app(pool).await;

    place(&app, "early").await;
    let capture = PaymentCommand::Capture {
        amount_cents: 4_200,
    };
    app.payments
        .execute(&payment_id("early"), capture)
        .await
        .unwrap();
    settle(&app, &worker).await; // the worker has not run anything before this

    assert_eq!(summary(&app, "early").await.unwrap().0, "confirmed");
    clock.advance(Duration::from_secs(16 * 60));
    settle(&app, &worker).await;
    assert_eq!(
        order_events(&app, "early").await,
        ["Placed", "StockReserved", "Confirmed"]
    );
}

/// The payment event is a hint that works: with an hour between looks, a captured payment
/// confirms the order at once, with the clock two minutes in.
#[sqlx::test]
async fn a_payment_event_nudges_the_checkout_long_before_the_poll_interval(pool: PgPool) {
    let settings = Settings {
        poll_every: Duration::from_secs(3600),
        payment_window: chrono::Duration::hours(3),
        ..Settings::default()
    };
    let (app, worker, clock) = app_with(pool, settings).await;

    place(&app, "nudged").await;
    settle(&app, &worker).await;
    clock.advance(Duration::from_secs(120));
    settle(&app, &worker).await;
    assert_eq!(
        order_events(&app, "nudged").await,
        ["Placed", "StockReserved"],
        "nothing to do until the next look, an hour away"
    );
    let polls: i32 = sqlx::query_scalar("SELECT polls FROM flow_sagas WHERE saga = 'checkout'")
        .fetch_one(&app.pool)
        .await
        .unwrap();
    assert_eq!(polls, 1);

    let capture = PaymentCommand::Capture {
        amount_cents: 4_200,
    };
    app.payments
        .execute(&payment_id("nudged"), capture)
        .await
        .unwrap();
    settle(&app, &worker).await; // no clock movement

    assert_eq!(summary(&app, "nudged").await.unwrap().0, "confirmed");
    assert_eq!(
        checkouts(&app).await,
        [("completed".to_owned(), "Confirm".to_owned())]
    );
}

#[sqlx::test]
async fn an_order_nobody_finishes_is_expired_by_the_deadline(pool: PgPool) {
    let options = PgFlowStoreOptions::default()
        .with_use_worker_clock(true)
        .with_peek_interval(Duration::from_millis(5));
    let app = PgApp::install_with(pool, options).await.unwrap();
    let clock = ManualClock::default();
    // A payment window longer than the expiry: the deadline is what ends the order.
    let settings = Settings {
        payment_window: chrono::Duration::days(7),
        expire_after: chrono::Duration::hours(24),
        ..Settings::default()
    };
    let worker = app.worker(settings).clock(clock.clone()).build().unwrap();

    place(&app, "stuck").await;
    settle(&app, &worker).await;
    clock.advance(Duration::from_secs(25 * 3600));
    settle(&app, &worker).await;

    assert_eq!(summary(&app, "stuck").await.unwrap().0, "expired");
    let ledger: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM flow_commands WHERE aggregate_type = 'Order' AND aggregate_id = 'stuck'",
    )
    .fetch_one(&app.pool)
    .await
    .unwrap();
    assert_eq!(ledger, 2, "the Reserve step and the Expire delivery");
}

#[sqlx::test]
async fn run_and_graceful_shutdown(pool: PgPool) {
    // The production loop: `run` with a token, no manual clock, real time. The payment
    // arrives, the worker confirms, cancelling the token stops it cleanly.
    let app = PgApp::install(pool).await.unwrap();
    let worker = app.worker(Settings::default()).build().unwrap();
    let shutdown = CancellationToken::new();
    let running = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });

    // The customer pays right away, possibly before the worker has even started the checkout:
    // the checkout looks at the payment, so it does not matter when.
    place(&app, "live").await;
    let capture = PaymentCommand::Capture {
        amount_cents: 4_200,
    };
    app.payments
        .execute(&payment_id("live"), capture)
        .await
        .unwrap();
    wait_for(&app, "live", "confirmed").await;

    shutdown.cancel();
    running.await.unwrap().unwrap();
}

/// Read-your-writes: `ask_after` with the `Sent` of the placing command returns the summary row
/// that the worker writes, never an empty answer.
#[sqlx::test]
async fn ask_after_reads_the_summary_of_the_command_it_follows(pool: PgPool) {
    use checkout::projection::GetOrderSummary;
    use cqrs_es_flow::Handle;

    let (app, worker, _clock) = app(pool).await;
    // The subscriptions exist once the worker has looked at the (empty) log.
    worker.run_once().await.unwrap();
    let reads = app.summaries(Duration::from_secs(30));
    let orders = Handle::new(app.orders.clone());
    let place = OrderCommand::Place {
        order_id: "ryw".to_owned(),
        customer: "ada".to_owned(),
        total_cents: 4_200,
    };
    let sent = orders.send(place).await.unwrap();
    assert_eq!(
        summary(&app, "ryw").await,
        None,
        "the worker has not run yet"
    );

    let ask = tokio::spawn(async move {
        reads
            .ask_after(
                GetOrderSummary {
                    order_id: "ryw".to_owned(),
                },
                &sent,
            )
            .await
    });
    settle(&app, &worker).await;
    let row = ask.await.unwrap().unwrap().expect("the summary row");
    assert_eq!((row.customer.as_str(), row.total_cents), ("ada", 4_200));
}
