//! Read-your-writes over the in-memory backend: `ask_after` waits for a `ViewHandler`
//! subscription that only a worker pass advances (I11, I16).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use common::{Order, OrderCmd, OrderEvent, World};
use cqrs_es::persist::{PersistenceError, ViewContext, ViewRepository};
use cqrs_es::{EventEnvelope, View};
use cqrs_es_flow::consistency::{Consistency, Sources};
use cqrs_es_flow::query::{
    ProjectedView, QueryError, QueryHandle, QueryHandler, ReadQuery, ViewHandler,
};
use cqrs_es_flow::{Handle, WaitError};
use serde::{Deserialize, Serialize};

/// The events an order has had, as the view saw them.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct History {
    events: Vec<String>,
}

impl View<Order> for History {
    fn update(&mut self, event: &EventEnvelope<Order>) {
        self.events.push(format!("{:?}", event.payload));
    }
}

impl ProjectedView<Order> for History {
    const SUBSCRIPTION: &'static str = "order_history";
}

/// A `ViewRepository` in memory (payload and version per view id). `fail` makes the named
/// call (`"load"` or `"update"`) return an error.
#[derive(Default)]
struct MemViews {
    rows: Mutex<HashMap<String, (i64, serde_json::Value)>>,
    fail: Mutex<Option<&'static str>>,
}

impl MemViews {
    fn failing(call: &'static str) -> Self {
        Self {
            fail: Mutex::new(Some(call)),
            ..Self::default()
        }
    }

    fn check(&self, call: &'static str) -> Result<(), PersistenceError> {
        if *self.fail.lock().unwrap_or_else(PoisonError::into_inner) == Some(call) {
            return Err(PersistenceError::UnknownError(
                format!("repository {call} failed").into(),
            ));
        }
        Ok(())
    }
}

impl ViewRepository<History, Order> for MemViews {
    async fn load(&self, id: &str) -> Result<Option<History>, PersistenceError> {
        Ok(self.load_with_context(id).await?.map(|(view, _)| view))
    }

    async fn load_with_context(
        &self,
        id: &str,
    ) -> Result<Option<(History, ViewContext)>, PersistenceError> {
        self.check("load")?;
        let rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
        rows.get(id)
            .map(|(version, payload)| {
                Ok((
                    serde_json::from_value(payload.clone())?,
                    ViewContext::new(id.to_owned(), *version),
                ))
            })
            .transpose()
    }

    async fn update_view(&self, view: History, ctx: ViewContext) -> Result<(), PersistenceError> {
        self.check("update")?;
        let mut rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
        rows.insert(
            ctx.view_instance_id,
            (ctx.version + 1, serde_json::to_value(view)?),
        );
        Ok(())
    }
}

struct GetHistory(String);

impl ReadQuery for GetHistory {
    type Output = Option<History>;
    type Error = PersistenceError;
}

struct HistoryReader(Arc<MemViews>);

impl QueryHandler<GetHistory> for HistoryReader {
    async fn handle(&self, q: GetHistory) -> Result<Option<History>, PersistenceError> {
        self.0.load(&q.0).await
    }
    fn sources(&self) -> Sources {
        Sources::new().view::<Order, History>()
    }
}

#[tokio::test]
async fn ask_after_waits_for_the_worker_and_sees_the_command() {
    let world = World::new();
    let views = Arc::new(MemViews::default());
    let worker = world
        .builder()
        .typed_event_handler::<Order, _>(ViewHandler::<Order, History, _>::new(views.clone()))
        .build()
        .unwrap();
    // The subscription exists once the worker has looked at the log.
    worker.run_once().await.unwrap();

    let reads = QueryHandle::new(HistoryReader(views)).with_consistency(
        Consistency::new(Arc::new(world.store.clone())).with_timeout(Duration::from_secs(20)),
    );
    let orders = Handle::new(world.orders.clone());
    let sent = orders.send_to("o-1", OrderCmd::Place).await.unwrap();

    // Eventual read: the worker has not run, so the view is empty.
    assert_eq!(reads.ask(GetHistory("o-1".into())).await.unwrap(), None);

    let waiting = tokio::spawn({
        let reads = reads.clone();
        async move { reads.ask_after(GetHistory("o-1".into()), &sent).await }
    });
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        !waiting.is_finished(),
        "answered before the view was written"
    );

    worker.run_once().await.unwrap();
    let history = waiting.await.unwrap().unwrap().expect("the view row");
    assert_eq!(history.events, [format!("{:?}", OrderEvent::Placed)]);
}

// I12, I16: a source that never catches up fails the read; the caller can fall back to `ask`.
#[tokio::test]
async fn a_timeout_is_an_error_and_ask_is_the_fallback() {
    let world = World::new();
    let views = Arc::new(MemViews::default());
    let worker = world
        .builder()
        .typed_event_handler::<Order, _>(ViewHandler::<Order, History, _>::new(views.clone()))
        .build()
        .unwrap();
    worker.run_once().await.unwrap();
    let reads = QueryHandle::new(HistoryReader(views)).with_consistency(
        Consistency::new(Arc::new(world.store.clone())).with_timeout(Duration::from_millis(80)),
    );
    let sent = Handle::new(world.orders.clone())
        .send_to("o-2", OrderCmd::Place)
        .await
        .unwrap();
    let err = reads
        .ask_after(GetHistory("o-2".into()), sent)
        .await
        .unwrap_err();
    assert!(matches!(err, QueryError::Wait(WaitError::Timeout { .. })));
    assert_eq!(reads.ask(GetHistory("o-2".into())).await.unwrap(), None);
}

// §7.2: a repository error fails the event (it is never swallowed): with one attempt allowed,
// the subscription parks on it, the view stays empty, and `ask_after` reports the parked source.
#[tokio::test]
async fn a_repository_error_fails_the_event_and_parks_the_subscription() {
    use cqrs_es_flow::store::FlowStore;
    for call in ["load", "update"] {
        let world = World::new();
        let views = Arc::new(MemViews::failing(call));
        let worker = world
            .builder()
            .config(common::test_config().with_subscription_retry(common::policy(1)))
            .typed_event_handler::<Order, _>(ViewHandler::<Order, History, _>::new(views.clone()))
            .build()
            .unwrap();
        let sent = Handle::new(world.orders.clone())
            .send_to("o-3", OrderCmd::Place)
            .await
            .unwrap();
        worker.run_once().await.unwrap();

        let info = world
            .store
            .subscription(History::SUBSCRIPTION)
            .await
            .unwrap()
            .expect("the subscription exists");
        assert!(info.parked, "{call}: {info:?}");
        let last_error = info.last_error.unwrap_or_default();
        assert!(
            last_error.contains(&format!("repository {call} failed")),
            "{call}: {last_error}"
        );
        *views.fail.lock().unwrap() = None;
        assert_eq!(views.load("o-3").await.unwrap(), None, "{call}");

        let reads = QueryHandle::new(HistoryReader(views)).with_consistency(
            Consistency::new(Arc::new(world.store.clone())).with_timeout(Duration::from_secs(5)),
        );
        let err = reads
            .ask_after(GetHistory("o-3".into()), &sent)
            .await
            .unwrap_err();
        assert!(
            matches!(err, QueryError::Wait(WaitError::SourceParked { .. })),
            "{call}: {err}"
        );
    }
}
