//! cargo test -p checkout --test postgres facts:: -- --nocapture
//! SQLx isolates the demo so the console relay cannot acknowledge another service's rows.
#![allow(clippy::print_stdout)]

use super::{place, settle};
use checkout::{
    app::Settings,
    domain::{Order, PaymentCommand, payment_id},
    pg::PgApp,
};
use cqrs_es_flow::{
    Filter, LogEvent, Message, RetryPolicy,
    messaging::{
        BoxError, Codec, Envelope, PublishOutcome, Publisher,
        publication::{
            Draft, Entry, Facts, MapError, Mapped, Mapping, Resolution, Translator, ViolationStore,
        },
        publish_one,
    },
};
use cqrs_es_flow_runtime::{
    Event, Gauge, Observe, OutboxHealth, OutboxSamples, StallTracker, WorkerHealth,
};
use postgres_es_flow::messaging::{self, PgMessaging, publication::Publication};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use std::{
    collections::BTreeMap,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::watch;
use tokio_util::sync::{CancellationToken, DropGuard};
use uuid::Uuid;

const REASON: &str = "unknown_order_format";

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "ReadyToShip", route = "shipping.ready", version = 1)]
struct ReadyToShip {
    order_id: String,
}

struct Shipping {
    simulate_bug: bool,
}

impl Mapping for Shipping {
    const SUBSCRIPTION: &'static str = "checkout.shipping";
    type Connection = PgConnection;
    type Public = ();

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>()
    }

    fn public(&self, aggregate: &str, event: &str) -> Option<()> {
        (aggregate == "Order" && event == "Confirmed").then_some(())
    }

    async fn map(
        &self,
        (): (),
        event: &LogEvent,
        _: &mut PgConnection,
    ) -> Result<Mapped, MapError> {
        if self.simulate_bug {
            return Err(MapError::Malformed(REASON));
        }
        // Shipping only needs the ID. Keep customer and payment details private.
        Ok(Mapped::Facts(vec![Draft {
            kind: "ReadyToShip",
            version: 1,
            body: serde_json::json!({ "order_id": event.aggregate_id }),
            occurred_at: None,
        }]))
    }
}

struct Console;
impl Publisher for Console {
    async fn publish(&self, route: &str, _: Uuid, bytes: &[u8]) -> Result<(), BoxError> {
        let envelope: Envelope = serde_json::from_slice(bytes)?;
        let fact = envelope
            .decode::<ReadyToShip>()
            .ok_or("invalid shipping fact")?;
        assert_eq!(route, "shipping.ready");
        assert_eq!(fact.order_id, "order-a");
        println!("{route} received {}", fact.order_id);
        Ok(())
    }
}

/// Keeps the latest gauges. A service would pass `Metrics` and export them instead.
#[derive(Default)]
struct Dashboard(Mutex<BTreeMap<Gauge, f64>>);
impl Observe for Dashboard {
    fn event(&self, event: Event<'_>) {
        if let Event::Gauge(gauge, value) = event {
            self.0.lock().unwrap().insert(gauge.clone(), value);
        }
    }
}
impl Dashboard {
    fn read(&self, gauge: &Gauge) -> Option<f64> {
        self.0.lock().unwrap().get(gauge).copied()
    }
}

/// What one complete poll saw.
#[derive(Debug)]
struct Report {
    worker: WorkerHealth,
    backlog: i64,
    unpublished: f64,
    open: f64,
    /// Absent until the reason is first seen, then an explicit zero once repaired.
    open_for_reason: Option<f64>,
}

/// Polls until cancelled. The tracker and samples live as long as the loop: one needs the
/// previous cursors to notice a stall, the other the previous reasons to reset them.
async fn monitor(pool: PgPool, reports: watch::Sender<Option<Report>>, stop: CancellationToken) {
    let store = PgMessaging(pool.clone());
    let names = [Shipping::SUBSCRIPTION.to_owned()];
    let dashboard = Dashboard::default();
    let mut tracker = StallTracker::new(Duration::from_secs(90));
    let mut samples = OutboxSamples::default();
    // A demo interval. Seconds are enough in production.
    let mut ticks = tokio::time::interval(Duration::from_millis(50));
    while stop.run_until_cancelled(ticks.tick()).await.is_some() {
        let poll = async {
            let status = messaging::subscription_health(&pool, &names, 100).await?;
            samples.refresh(&store, &dashboard).await?;
            Ok::<_, BoxError>(status)
        };
        // A failed poll reports nothing. The last complete report stands.
        let status = match poll.await {
            Ok(status) => status,
            Err(why) => {
                println!("Monitor: poll failed: {why}");
                continue;
            }
        };
        reports.send_replace(Some(Report {
            worker: tracker.assess(&status, Instant::now()),
            backlog: status.iter().map(|s| s.backlog).sum(),
            unpublished: dashboard.read(&Gauge::Unpublished).unwrap_or_default(),
            open: dashboard.read(&Gauge::OpenViolations).unwrap_or_default(),
            open_for_reason: dashboard.read(&Gauge::ViolationsOpen(REASON.into())),
        }));
    }
}

/// Waits until the running monitor reports a caught-up, healthy worker with these counts.
async fn reported(
    reports: &mut watch::Receiver<Option<Report>>,
    open: f64,
    unpublished: f64,
    open_for_reason: Option<f64>,
) -> Result<(), BoxError> {
    let seen = reports.wait_for(|report| {
        report.as_ref().is_some_and(|r| {
            r.worker == WorkerHealth::default()
                && r.backlog == 0
                && (r.open, r.unpublished) == (open, unpublished)
                && r.open_for_reason == open_for_reason
        })
    });
    tokio::time::timeout(Duration::from_secs(30), seen).await??;
    println!("Monitor: worker healthy, open violations: {open}, unpublished: {unpublished}");
    Ok(())
}

#[sqlx::test]
async fn repair_and_publish(pool: PgPool) -> Result<(), BoxError> {
    let app = PgApp::install(pool.clone()).await.unwrap();
    messaging::migrate_outbox(&pool).await?;
    messaging::migrate_violations(&pool).await?;
    let store = PgMessaging(pool.clone());
    let facts = Facts::new(
        "checkout",
        vec![Entry::new::<ReadyToShip>(true)],
        4096,
        Codec::JSON,
    )?;
    let publication = |simulate_bug| Publication {
        store: store.clone(),
        translator: Translator {
            mapping: Shipping { simulate_bug },
            facts: facts.clone(),
        },
    };
    let worker = app
        .worker(Settings::default())
        .event_handler(publication(true))
        .build()?;

    // Monitoring runs beside the worker for the whole scenario.
    let stop = CancellationToken::new();
    let _stop_on_failure: DropGuard = stop.clone().drop_guard();
    let (sender, mut reports) = watch::channel(None);
    let monitoring = tokio::spawn(monitor(pool.clone(), sender, stop.clone()));
    reported(&mut reports, 0., 0., None).await?;

    place(&app, "order-a").await;
    app.payments
        .execute(
            &payment_id("order-a"),
            PaymentCommand::Capture { amount_cents: 4200 },
        )
        .await?;
    settle(&app, &worker).await;

    // The bad mapping advances its checkpoint. The violation is a separate work item.
    reported(&mut reports, 1., 0., Some(1.)).await?;

    // An operator runs the corrected mapping against the original event.
    let violation = store
        .list(true, 1)
        .await?
        .pop()
        .ok_or("missing violation")?;
    let mut conn = pool.acquire().await?;
    let staged = publication(false)
        .resolve(
            &mut conn,
            violation.id,
            Resolution::Repaired,
            "order format supported",
        )
        .await?
        .map_err(|why| format!("repair refused: {why:?}"))?;
    drop(conn);
    assert_eq!(staged, 1);
    let repaired = store.snapshot().await?;
    let counts = repaired.reasons[REASON];
    assert_eq!((counts.recorded, counts.open), (1, 0));
    println!("Repair staged one fact.");
    reported(&mut reports, 0., 1., Some(0.)).await?;

    let retry = RetryPolicy::default();
    let relay = || publish_one(&store, &Console, &facts, Duration::from_secs(60), &retry);
    assert!(matches!(relay().await?, PublishOutcome::Published));
    assert!(matches!(relay().await?, PublishOutcome::Idle));
    reported(&mut reports, 0., 0., Some(0.)).await?;
    stop.cancel();
    monitoring.await?;
    Ok(())
}
