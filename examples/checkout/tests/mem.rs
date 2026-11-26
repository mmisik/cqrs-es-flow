//! The checkout, tested deterministically: in-memory store, manual clock, no database.
//!
//! Time moves only through `advance`, and `settle` runs the worker until nothing more is due,
//! so a test reads like the story it checks.
//!
//! Note: the in-memory event store of cqrs-es 0.5 logs every load and store to stdout; run with
//! `--nocapture` to see it.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

use checkout::app::Settings;
use checkout::deadline::{ExpiryScheduler, order_expiry_owner};
use checkout::domain::{Order, OrderCommand, PaymentCommand, payment_id};
use checkout::mem::MemApp;
use chrono::Duration;
use cqrs_es::CqrsFramework;
use cqrs_es_flow::store::FlowStore;
use cqrs_es_flow::store::{DeadlineStatus, WorkflowStatus};
use cqrs_es_flow::{Handle, ManualClock, MemFlowStore, Worker};
use std::sync::Arc;

fn app() -> MemApp {
    MemApp::new(Settings::default()).unwrap()
}

#[tokio::test]
async fn a_paid_order_is_confirmed_and_its_expiry_is_cancelled() {
    let app = app();

    app.place("o-1", 4_200).await.unwrap();
    app.settle().await.unwrap();
    assert_eq!(app.order_events("o-1"), ["Placed", "StockReserved"]);

    app.advance(Duration::minutes(2));
    app.pay("o-1", 4_200).await.unwrap();
    app.settle().await.unwrap();

    assert_eq!(
        app.order_events("o-1"),
        ["Placed", "StockReserved", "Confirmed"]
    );
    let [checkout] = &app.store.instances()[..] else {
        panic!("one checkout instance");
    };
    assert_eq!(checkout.meta.status, WorkflowStatus::Completed);
    assert_eq!(checkout.meta.step, "Confirm");

    let [expiry] = &app.store.deadlines()[..] else {
        panic!("one deadline");
    };
    assert_eq!(expiry.status, DeadlineStatus::Cancelled);
}

#[tokio::test]
async fn an_unpaid_order_is_cancelled_when_the_window_closes() {
    let app = app();
    app.place("o-2", 1_999).await.unwrap();
    app.settle().await.unwrap();

    // One minute too early: nothing happens.
    app.advance(Duration::minutes(14));
    app.settle().await.unwrap();
    assert_eq!(app.order_events("o-2"), ["Placed", "StockReserved"]);

    // The window closes: the wait expires, the compensating step cancels the order.
    app.advance(Duration::minutes(2));
    app.settle().await.unwrap();
    assert_eq!(
        app.order_events("o-2"),
        ["Placed", "StockReserved", "Cancelled"]
    );

    let [checkout] = &app.store.instances()[..] else {
        panic!("one checkout instance");
    };
    assert_eq!(checkout.meta.status, WorkflowStatus::Completed);
    assert!(checkout.meta.step == "ReleaseReservation");
}

#[tokio::test]
async fn a_declined_payment_cancels_at_once_without_waiting() {
    let app = app();
    app.place("o-3", 500).await.unwrap();
    app.settle().await.unwrap();

    let decline = PaymentCommand::Decline {
        reason: "card expired".to_owned(),
    };
    app.payments
        .execute(&payment_id("o-3"), decline)
        .await
        .unwrap();
    app.settle().await.unwrap(); // no clock movement

    let cancelled = app
        .store
        .log()
        .into_iter()
        .find(|e| e.event_type == "Cancelled")
        .unwrap();
    assert_eq!(cancelled.payload["Cancelled"]["reason"], "card expired");
}

#[tokio::test]
async fn running_the_worker_again_changes_nothing() {
    let app = app();
    app.place("o-4", 100).await.unwrap();
    app.settle().await.unwrap();
    app.pay("o-4", 100).await.unwrap();
    app.settle().await.unwrap();
    let before = app.store.log().len();

    let report = app.settle().await.unwrap();

    assert_eq!(
        report.steps_run + report.deliveries + report.events_handled,
        0
    );
    assert_eq!(app.store.log().len(), before);
}

#[tokio::test]
async fn the_expiry_deadline_expires_an_order_nobody_is_working_on() {
    // A deployment with the checkout workflow switched off: only the expiry pieces run.
    let clock = ManualClock::default();
    let store = MemFlowStore::with_clock(clock.clone());
    let orders = Arc::new(CqrsFramework::new(store.event_store::<Order>(), vec![], ()));
    let worker = Worker::builder(store.clone())
        .clock(clock.clone())
        .typed_event_handler::<Order, _>(ExpiryScheduler {
            expire_after: Duration::hours(24),
        })
        .deadline_owner(order_expiry_owner(Handle::new(orders.clone())))
        .build()
        .unwrap();

    let place = OrderCommand::Place {
        order_id: "o-5".to_owned(),
        customer: "ada".to_owned(),
        total_cents: 100,
    };
    orders.execute("o-5", place).await.unwrap();
    worker.run_once().await.unwrap();

    clock.advance(std::time::Duration::from_secs(23 * 3600));
    worker.run_once().await.unwrap();
    assert_eq!(store.log().len(), 1, "not due yet");

    clock.advance(std::time::Duration::from_secs(2 * 3600));
    let report = worker.run_once().await.unwrap();

    assert_eq!(report.deliveries, 1);
    let types: Vec<_> = store.log().into_iter().map(|e| e.event_type).collect();
    assert_eq!(types, ["Placed", "Expired"]);
    assert!(store.log()[1].metadata_str("flow.command_id").is_some());
}

/// Review finding P2-1. The customer pays before the checkout has even reserved the stock (the
/// starter, the claim and the step are all asynchronous). An await would never see that event
/// and the paid order would be cancelled when the window closed. The checkout looks at the
/// payment instead, so the order is confirmed, whenever the payment happened.
#[tokio::test]
async fn a_payment_captured_before_the_checkout_first_runs_confirms_the_order() {
    let app = app();
    app.place("o-6", 4_200).await.unwrap();
    app.pay("o-6", 4_200).await.unwrap(); // before the worker has run anything
    app.settle().await.unwrap();

    assert_eq!(
        app.order_events("o-6"),
        ["Placed", "StockReserved", "Confirmed"]
    );

    app.advance(Duration::minutes(16));
    app.settle().await.unwrap();
    assert_eq!(
        app.order_events("o-6"),
        ["Placed", "StockReserved", "Confirmed"]
    );
    let [checkout] = &app.store.instances()[..] else {
        panic!("one checkout instance");
    };
    assert_eq!(checkout.meta.status, WorkflowStatus::Completed);
    assert_eq!(checkout.meta.step, "Confirm");
}

/// The payment event is only a hint, but it works: with a poll interval of an hour, a captured
/// payment confirms the order two minutes in, not at the next poll.
#[tokio::test]
async fn a_payment_event_nudges_the_checkout_long_before_the_poll_interval() {
    let app = MemApp::new(Settings {
        poll_every: std::time::Duration::from_secs(3600),
        payment_window: Duration::hours(3),
        ..Settings::default()
    })
    .unwrap();
    app.place("o-7", 4_200).await.unwrap();
    app.settle().await.unwrap();

    // Looked at the open payment once and sleeps until the next poll, an hour away.
    let [checkout] = &app.store.instances()[..] else {
        panic!("one checkout instance");
    };
    assert_eq!(checkout.meta.step, "AwaitPayment");
    assert_eq!(checkout.meta.status, WorkflowStatus::Ready);
    assert_eq!(
        checkout.meta.run_at,
        Some(app.now() + Duration::hours(1)),
        "the next look is an hour away"
    );

    app.advance(Duration::minutes(2));
    app.settle().await.unwrap();
    assert_eq!(app.order_events("o-7"), ["Placed", "StockReserved"]);

    app.pay("o-7", 4_200).await.unwrap();
    app.settle().await.unwrap(); // the clock has not moved: the event nudged the checkout

    assert_eq!(
        app.order_events("o-7"),
        ["Placed", "StockReserved", "Confirmed"]
    );
    let [checkout] = &app.store.instances()[..] else {
        panic!("one checkout instance");
    };
    assert_eq!(checkout.meta.status, WorkflowStatus::Completed);
}

/// A checkout that polls for a long time leaves no trace per round: the unchanged state is not
/// recorded, the instance counts the rounds.
#[tokio::test]
async fn polling_an_open_payment_writes_no_history() {
    let app = app();
    app.place("o-8", 100).await.unwrap();
    app.settle().await.unwrap();
    let id = app.store.instances()[0].meta.id;
    let rows_after_the_first_look = app.store.history(id, 1_000).await.unwrap().len();

    for _ in 0..20 {
        app.advance(Duration::seconds(30));
        app.settle().await.unwrap();
    }

    let meta = app.store.instances()[0].meta.clone();
    assert_eq!(meta.step, "AwaitPayment");
    assert_eq!(meta.polls, 21, "the first look and twenty more");
    assert_eq!(
        app.store.history(id, 1_000).await.unwrap().len(),
        rows_after_the_first_look,
        "twenty polls added no history"
    );
}
