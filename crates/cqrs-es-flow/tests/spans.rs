//! The `flow.*` tracing spans carry the workflow's correlation id.
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use common::*;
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
    }
}
