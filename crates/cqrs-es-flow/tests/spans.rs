//! The `flow.*` tracing spans carry the workflow's correlation id.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use common::*;
use serde::{Deserialize, Serialize};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

type Fields = HashMap<String, String>;

#[derive(Default)]
struct Collect {
    next: Mutex<u64>,
    spans: Mutex<Vec<(u64, &'static str, Fields)>>,
}

struct Rec<'a>(&'a mut Fields);
impl Visit for Rec<'_> {
    fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
        self.0.insert(f.name().to_owned(), format!("{v:?}"));
    }
    fn record_str(&mut self, f: &Field, v: &str) {
        self.0.insert(f.name().to_owned(), v.to_owned());
    }
}

struct Sub(Arc<Collect>);
impl Subscriber for Sub {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, a: &Attributes<'_>) -> Id {
        let mut n = self.0.next.lock().unwrap();
        *n += 1;
        let mut fields = Fields::new();
        a.record(&mut Rec(&mut fields));
        self.0
            .spans
            .lock()
            .unwrap()
            .push((*n, a.metadata().name(), fields));
        Id::from_u64(*n)
    }
    fn record(&self, id: &Id, values: &Record<'_>) {
        let mut spans = self.0.spans.lock().unwrap();
        if let Some((_, _, f)) = spans.iter_mut().find(|(n, ..)| *n == id.into_u64()) {
            values.record(&mut Rec(f));
        }
    }
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

#[tokio::test]
async fn step_and_react_spans_carry_the_correlation_id() {
    let collect = Arc::new(Collect::default());
    let _guard = tracing::subscriber::set_default(Sub(Arc::clone(&collect)));

    let w = World::new();
    let rt = w
        .builder()
        .workflow(CheckoutWorkflow {
            orders: Arc::clone(&w.orders),
            window: chrono::Duration::minutes(30),
        })
        .starter(CheckoutStarter)
        .build()
        .unwrap();
    let meta = HashMap::from([("correlation_id".to_owned(), "corr-42".to_owned())]);
    w.orders
        .execute_with_metadata("o1", OrderCmd::Place, meta)
        .await
        .unwrap();
    rt.run_once().await.unwrap();

    let spans = collect.spans.lock().unwrap();
    let steps: Vec<_> = spans.iter().filter(|(_, n, _)| *n == "flow.step").collect();
    assert!(!steps.is_empty(), "no flow.step span: {spans:?}");
    for (_, _, f) in &steps {
        assert_eq!(
            f.get("correlation_id").map(String::as_str),
            Some("corr-42"),
            "{f:?}"
        );
    }
    let reacts: Vec<_> = spans
        .iter()
        .filter(|(_, n, _)| *n == "flow.react")
        .collect();
    assert!(!reacts.is_empty(), "no flow.react span");
    for (_, _, f) in &reacts {
        assert_eq!(
            f.get("correlation_id").map(String::as_str),
            Some("corr-42"),
            "{f:?}"
        );
        assert!(
            f.contains_key("aggregate_type"),
            "the span names what kind of aggregate reacted: {f:?}"
        );
        // The aggregate id is subject-linked for several aggregate types (a privacy
        // request's id is the subject's id), so the runtime never attaches it to a span:
        // a log line outlives even the erasure that deletes the same id from the flow
        // tables. `tx` + `position` identify the exact log row instead.
        assert!(
            !f.contains_key("aggregate_id"),
            "flow.react must not carry the aggregate id: {f:?}"
        );
    }
}

// ---- deadline fixtures for the span tests ---------------------------------------------------------

/// A deadline whose payload may carry the correlation id under the configured key.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TraceExpiry {
    note: String,
    #[serde(default)]
    trace_id: Option<String>,
}

impl cqrs_es_flow::Deadline for TraceExpiry {
    const KIND: &'static str = "trace_expiry";
}

/// Schedules one `TraceExpiry` per placed order, due now. The payload of `o1` carries
/// `trace_id`; every other order's does not.
struct TraceDeadlineHandler;

impl EventHandler for TraceDeadlineHandler {
    const NAME: &'static str = "trace_deadlines";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let trace_id = (event.aggregate_id == "o1").then(|| "t-9".to_owned());
        let now = tx.now();
        tx.deadlines()
            .schedule(
                DeadlineKey::<TraceExpiry>::for_aggregate::<Order>(&event.aggregate_id),
                now,
                &TraceExpiry {
                    note: event.aggregate_id.clone(),
                    trace_id,
                },
            )
            .await?;
        Ok(())
    }
}

/// Applies every delivery.
struct TraceOwner;

impl DeadlineOwner for TraceOwner {
    type Deadline = TraceExpiry;

    async fn elapsed(&self, _: Elapsed<TraceExpiry>) -> Result<Outcome, DeliveryError> {
        Ok(Outcome::Applied)
    }
}

#[tokio::test]
async fn custom_key_feeds_react_step_and_deadline_spans() {
    let collect = Arc::new(Collect::default());
    let _guard = tracing::subscriber::set_default(Sub(Arc::clone(&collect)));

    let w = World::new();
    let rt = w
        .builder()
        .config(test_config().with_correlation_key("trace_id"))
        .workflow(CheckoutWorkflow {
            orders: Arc::clone(&w.orders),
            window: chrono::Duration::minutes(30),
        })
        .starter(CheckoutStarter)
        .event_handler(TraceDeadlineHandler)
        .deadline_owner(TraceOwner)
        .build()
        .unwrap();
    // `o1`: no metadata at all; its awaited event carries the configured key.
    w.orders.execute("o1", OrderCmd::Place).await.unwrap();
    // `o2`: placed under both keys. `trace_id` is the configured one: the react span reads it and
    // the started instance stores it; `correlation_id` is just another metadata key.
    w.orders
        .execute_with_metadata(
            "o2",
            OrderCmd::Place,
            HashMap::from([
                ("correlation_id".to_owned(), "wrong".to_owned()),
                ("trace_id".to_owned(), "t-2".to_owned()),
            ]),
        )
        .await
        .unwrap();
    // The first pass runs the Begin steps (arming the waits) and the deadlines; waits only
    // match events committed after the arming claim, so the awaited capture happens next.
    rt.run_once().await.unwrap();
    w.payments
        .execute_with_metadata(
            "pay-o1",
            Capture(100),
            HashMap::from([("trace_id".to_owned(), "t-9".to_owned())]),
        )
        .await
        .unwrap();
    rt.run_once().await.unwrap();

    // Sorted so the assertion is order-independent.
    let correlations = |spans: &[(u64, &'static str, Fields)], name: &str, step: &str| {
        let mut found: Vec<Option<String>> = spans
            .iter()
            .filter(|(_, n, f)| {
                *n == name && (step.is_empty() || f.get("step").map(String::as_str) == Some(step))
            })
            .map(|(_, _, f)| f.get("correlation_id").cloned())
            .collect();
        found.sort();
        found
    };
    let spans = collect.spans.lock().unwrap();
    // React spans (two subscriptions handle each Placed event): only `trace_id` is read;
    // the `correlation_id` metadata of `o2` reaches no react span.
    let reacts = correlations(&spans, "flow.react", "");
    assert_eq!(
        reacts.len(),
        4,
        "both subscriptions react to both events: {spans:?}"
    );
    assert_eq!(
        reacts,
        vec![None, None, Some("t-2".to_owned()), Some("t-2".to_owned())]
    );
    // Step spans: a Started run has only the stored id (o2, inherited under the configured key),
    // an event-woken run falls back to the waking event's `trace_id` (o1's WaitPay).
    let begins = correlations(&spans, "flow.step", "Begin");
    assert_eq!(begins.len(), 2, "both instances should start: {spans:?}");
    assert_eq!(begins, vec![None, Some("t-2".to_owned())]);
    let wait_pay = correlations(&spans, "flow.step", "WaitPay");
    assert_eq!(wait_pay, vec![Some("t-9".to_owned())], "{spans:?}");
    // Deadline spans: the payload of `o1` carries `trace_id`, the payload of `o2` does not.
    let deadlines = correlations(&spans, "flow.deadline", "");
    assert_eq!(
        deadlines.len(),
        2,
        "both deadlines should deliver: {spans:?}"
    );
    assert_eq!(deadlines, vec![None, Some("t-9".to_owned())]);
}

#[tokio::test]
async fn a_custom_correlation_key_survives_every_hop() {
    // Every test in this file installs a subscriber: spans hit first with none installed can
    // leave their callsite cached as disabled for the tests running in parallel.
    let collect = Arc::new(Collect::default());
    let _guard = tracing::subscriber::set_default(Sub(Arc::clone(&collect)));

    let w = World::new();
    let rt = w
        .builder()
        .config(test_config().with_correlation_key("trace_id"))
        .workflow(CheckoutWorkflow {
            orders: Arc::clone(&w.orders),
            window: chrono::Duration::minutes(30),
        })
        .starter(CheckoutStarter)
        .build()
        .unwrap();
    w.orders
        .execute_with_metadata(
            "o1",
            OrderCmd::Place,
            HashMap::from([
                ("trace_id".to_owned(), "t-1".to_owned()),
                ("correlation_id".to_owned(), "other".to_owned()),
            ]),
        )
        .await
        .unwrap();
    rt.run_once().await.unwrap();
    // Hop 1: the starter's `Start::from_event` stores the value under the configured key.
    assert_eq!(
        w.only("checkout").meta.correlation_id.as_deref(),
        Some("t-1")
    );

    w.payments.execute("pay-o1", Capture(10)).await.unwrap();
    rt.run_once().await.unwrap();
    // Hop 2: the step's command is stamped under the configured key, so the event it produced
    // carries the id into the next reaction; the default key is not stamped.
    let confirmed = w
        .store
        .log()
        .into_iter()
        .find(|e| e.event_type == "Confirmed")
        .expect("the workflow confirmed the order");
    assert_eq!(confirmed.metadata_str("trace_id"), Some("t-1"));
    assert_eq!(confirmed.metadata_str("correlation_id"), None);
}

#[tokio::test]
async fn absent_key_leaves_the_field_unrecorded() {
    let collect = Arc::new(Collect::default());
    let _guard = tracing::subscriber::set_default(Sub(Arc::clone(&collect)));

    let w = World::new();
    let rt = w
        .builder()
        .workflow(CheckoutWorkflow {
            orders: Arc::clone(&w.orders),
            window: chrono::Duration::minutes(30),
        })
        .starter(CheckoutStarter)
        .build()
        .unwrap();
    w.orders.execute("o1", OrderCmd::Place).await.unwrap();
    rt.run_once().await.unwrap();

    let spans = collect.spans.lock().unwrap();
    let steps = spans.iter().filter(|(_, n, _)| *n == "flow.step").count();
    let reacts = spans.iter().filter(|(_, n, _)| *n == "flow.react").count();
    assert!(steps > 0 && reacts > 0, "no spans captured: {spans:?}");
    for (name, _, f) in spans
        .iter()
        .filter(|(_, n, _)| *n == "flow.step" || *n == "flow.react")
    {
        assert!(
            !f.contains_key("correlation_id"),
            "{name} recorded a correlation id without any metadata: {f:?}"
        );
    }
}
