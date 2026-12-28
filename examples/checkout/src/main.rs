//! Runs the checkout scenario on Postgres, or in memory with `--mem`.
//!
//! ```text
//! cargo run -p checkout                 # Postgres at $DATABASE_URL
//! cargo run -p checkout -- --serve      # ... and keep the worker running until Ctrl-C
//! cargo run -p checkout -- --mem        # in memory, with a manual clock
//! ```

#![allow(clippy::print_stdout)]

use std::time::Duration;

use checkout::app::Settings;
use checkout::domain::{OrderCommand, PaymentCommand, payment_id};
use checkout::mem::MemApp;
use checkout::pg::PgApp;
use checkout::projection::GetOrderSummary;
use chrono::Duration as Span;
use cqrs_es_flow::Handle;
use sqlx::postgres::PgPoolOptions;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const LOCAL_COMPOSE_URL: &str = "postgres://flow:flow@localhost:5432/flow";

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--mem") {
        return in_memory().await;
    }
    postgres(args.iter().any(|a| a == "--serve")).await
}

/// The same scenario without a database. Time is a `ManualClock`, so it takes no time.
async fn in_memory() -> Result<()> {
    let app = MemApp::new(Settings::default())?;
    println!("in memory, manual clock at {}", app.now());

    app.place("order-a", 4_200).await?;
    app.settle().await?;
    app.advance(Span::minutes(3));
    app.pay("order-a", 4_200).await?;
    app.settle().await?;

    app.place("order-b", 1_999).await?;
    app.settle().await?;
    app.advance(Span::minutes(16));
    app.settle().await?;

    for order in ["order-a", "order-b"] {
        println!("{order}: {}", app.order_events(order).join(" -> "));
    }

    // The safety net. With the workflow switched off nothing confirms or cancels this order, so
    // it stays open until the 24-hour deadline expires it.
    let app = MemApp::expiry_only(Settings::default())?;
    app.place("order-c", 2_500).await?;
    app.settle().await?;
    app.advance(Span::hours(23));
    app.settle().await?;
    println!(
        "order-c after 23 h: {}",
        app.order_events("order-c").join(" -> ")
    );
    app.advance(Span::hours(1));
    app.settle().await?;
    println!(
        "order-c after 24 h: {}",
        app.order_events("order-c").join(" -> ")
    );
    Ok(())
}

/// The scenario on Postgres with a real worker.
async fn postgres(serve: bool) -> Result<()> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| LOCAL_COMPOSE_URL.to_owned());
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&url)
        .await?;
    let app = PgApp::install(pool.clone()).await?;

    // Short windows so the demo finishes quickly. Production would use minutes.
    let settings = Settings {
        payment_window: Span::seconds(5),
        poll_every: Duration::from_secs(1),
        ..Settings::default()
    };
    let worker = app.worker(settings).build()?;

    // The worker runs until the token is cancelled; in-flight steps finish first.
    let shutdown = CancellationToken::new();
    let running = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });

    let orders = Handle::new(app.orders.clone());
    let payments = Handle::new(app.payments.clone());
    let summaries = app.summaries(Duration::from_secs(30));

    let scenario = async {
        let run = &Uuid::new_v4().to_string()[..8];
        let (paid, unpaid) = (format!("order-{run}-paid"), format!("order-{run}-unpaid"));
        for id in [&paid, &unpaid] {
            let place = OrderCommand::Place {
                order_id: id.clone(),
                customer: "ada".to_owned(),
                total_cents: 4_200,
            };
            let sent = orders.send(place).await?;
            println!("placed {id}");
            // Read your writes: the summary row is written by the worker, so a plain read right
            // now could find nothing. `ask_after` waits until the projection has handled the
            // events of this command, then reads.
            let summary = summaries
                .ask_after(
                    GetOrderSummary {
                        order_id: id.clone(),
                    },
                    &sent,
                )
                .await?
                .ok_or("the summary row is missing after ask_after")?;
            println!(
                "summary right after placing: {} is {} ({} cents for {})",
                summary.order_id, summary.status, summary.total_cents, summary.customer
            );
        }
        // The customer pays right away, probably before the worker has even reserved the stock.
        // The checkout looks at the payment when it gets there, so the order is still confirmed.
        // `PaymentCommand` is a plain command: `send_to` takes the aggregate id.
        let capture = PaymentCommand::Capture {
            amount_cents: 4_200,
        };
        payments.send_to(&payment_id(&paid), capture).await?;
        println!("captured the payment of {paid}; {unpaid} is left to time out in 5s");

        // The read model is written by the worker. Wait until both orders are final.
        let started = tokio::time::Instant::now();
        loop {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT order_id, status FROM order_summary WHERE order_id IN ($1, $2) ORDER BY 1",
            )
            .bind(&paid)
            .bind(&unpaid)
            .fetch_all(&pool)
            .await?;
            let done = rows.len() == 2
                && rows
                    .iter()
                    .all(|(_, s)| s == "confirmed" || s == "cancelled");
            if done {
                for (id, status) in rows {
                    println!("order_summary: {id} is {status}");
                }
                return Result::Ok(());
            }
            if started.elapsed() > Duration::from_secs(60) {
                return Err("timed out waiting for the worker".into());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };

    tokio::select! {
        outcome = scenario => {
            outcome?;
            if serve {
                println!("worker running, Ctrl-C to stop");
                ctrl_c().await;
            }
        }
        () = ctrl_c() => println!("Ctrl-C"),
    }

    println!("shutting down");
    shutdown.cancel();
    running.await??;
    Ok(())
}

/// Resolves on Ctrl-C. If the handler cannot be installed it never resolves, and the scenario
/// alone decides when to stop.
async fn ctrl_c() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}
