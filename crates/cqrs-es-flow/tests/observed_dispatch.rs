//! An observing wrapper around the framework plugged into a [`Handle`] with
//! `Handle::from_dispatch`: the wrapper sees every command (aggregate id, command, metadata)
//! before the framework runs it, and the events still reach the event store. This is how a
//! telemetry wrapper integrates — it implements `Dispatch<A>` and sits between the handle and
//! the framework; observation never moves into the event store.
//!
//! Through `Handle::send` with a metadata hook, and through `StepCtx::send` (whose repeat is
//! still a duplicate, because the store sees the command id that passed through the wrapper).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError, CqrsFramework};
use cqrs_es_flow::command::{Dispatch, Handle};
use cqrs_es_flow::deadline::COMMAND_ID_KEY;
use cqrs_es_flow::{Command, DomainEvent, Executed, MemFlowStore, StepCtx, WRITE_ID_KEY};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq)]
struct Bump {
    counter: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum CounterEvent {
    Bumped,
}

#[derive(Debug, thiserror::Error)]
#[error("counter error")]
struct CounterError;

#[derive(Default, Serialize, Deserialize)]
struct Counter;

impl Aggregate for Counter {
    const TYPE: &'static str = "Counter";
    type Command = Bump;
    type Event = CounterEvent;
    type Error = CounterError;
    type Services = ();

    async fn handle(
        &mut self,
        _: Bump,
        _: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), CounterError> {
        sink.write(CounterEvent::Bumped, self).await;
        Ok(())
    }
    fn apply(&mut self, _: CounterEvent) {}
}

impl Command for Bump {
    type Aggregate = Counter;
    fn aggregate_id(&self) -> String {
        self.counter.clone()
    }
}

/// A command the wrapper saw: the id it was sent to, the command and the metadata.
struct Observed<A: Aggregate> {
    aggregate_id: String,
    command: A::Command,
    metadata: HashMap<String, String>,
}

/// An observing dispatcher around any other `Dispatch<A>`: it records every command, then
/// delegates unchanged. `CqrsFramework` implements `Dispatch`, so this wraps the framework
/// without naming its event store — and a wrapper that stores a framework directly (generic
/// over `ES`, the `ObservedCqrs` shape) implements `Dispatch` the same way.
struct Observing<A: Aggregate> {
    inner: Arc<dyn Dispatch<A>>,
    seen: Mutex<Vec<Observed<A>>>,
}

impl<A> Observing<A>
where
    A: Aggregate + 'static,
    A::Command: Clone + Send,
    A::Error: Send,
{
    /// A wrapper around `inner` (the framework, or anything else that dispatches).
    fn around(inner: Arc<dyn Dispatch<A>>) -> Self {
        Self {
            inner,
            seen: Mutex::new(Vec::new()),
        }
    }

    /// Takes everything observed so far, oldest first.
    fn take(&self) -> Vec<Observed<A>> {
        std::mem::take(
            &mut *self
                .seen
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// A [`Handle`] that sends through this wrapper.
    fn handle(self: &Arc<Self>) -> Handle<A> {
        Handle::from_dispatch(Arc::clone(self) as Arc<dyn Dispatch<A>>)
    }
}

impl<A> Dispatch<A> for Observing<A>
where
    A: Aggregate + 'static,
    A::Command: Clone + Send,
    A::Error: Send,
{
    fn execute<'a>(
        &'a self,
        aggregate_id: &'a str,
        command: A::Command,
        metadata: HashMap<String, String>,
    ) -> BoxFuture<'a, Result<(), AggregateError<A::Error>>> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Observed {
                aggregate_id: aggregate_id.to_owned(),
                command: command.clone(),
                metadata: metadata.clone(),
            });
        self.inner.execute(aggregate_id, command, metadata)
    }
}

fn bump(id: &str) -> Bump {
    Bump { counter: id.into() }
}

fn observed_counter() -> (MemFlowStore, Arc<Observing<Counter>>, Handle<Counter>) {
    let store = MemFlowStore::new();
    let cqrs = Arc::new(CqrsFramework::new(
        store.event_store::<Counter>(),
        vec![],
        (),
    ));
    let observing = Arc::new(Observing::around(cqrs));
    let handle = observing.handle();
    (store, observing, handle)
}

// `Handle::send` with a metadata hook: the wrapper sees the routed id, the command and the
// composed metadata, and the events reach the store with the write id the send returned.
#[tokio::test]
async fn handle_send_observes_and_the_events_reach_the_store() {
    let (store, observing, handle) = observed_counter();
    let handle = handle.with_metadata(Arc::new(|m: &mut HashMap<String, String>| {
        m.insert("user_id".to_owned(), "u-1".to_owned());
    }));

    let command = bump("c-1");
    let sent = handle.send(command.clone()).await.unwrap();
    assert_eq!(
        (
            sent.aggregate_type,
            sent.aggregate_id.as_str(),
            sent.executed
        ),
        ("Counter", "c-1", Executed::Applied)
    );

    let seen = observing.take();
    assert_eq!(seen.len(), 1, "the wrapper saw exactly one dispatch");
    assert_eq!(seen[0].aggregate_id, "c-1");
    assert_eq!(seen[0].command, command);
    let write = sent.write_id.expect("every handle send names its write");
    assert_eq!(
        seen[0].metadata,
        HashMap::from([
            ("user_id".to_owned(), "u-1".to_owned()),
            (WRITE_ID_KEY.to_owned(), write.to_string()),
        ])
    );

    let log = store.log();
    assert_eq!(log.len(), 1, "the event reached the store");
    assert_eq!(log[0].aggregate_type, "Counter");
    assert_eq!(log[0].aggregate_id, "c-1");
    assert_eq!(log[0].event_type, "Bumped");
    assert_eq!(
        log[0].metadata.get(WRITE_ID_KEY).and_then(|v| v.as_str()),
        Some(write.to_string().as_str()),
        "the store stamped the write id the send returned"
    );
}

// `StepCtx::send` through the wrapper: the step's metadata (command id, workflow keys,
// correlation) reaches the framework unchanged, and a retry of the step is still a duplicate,
// because the store dedupes on the command id that passed through the wrapper.
#[tokio::test]
async fn step_send_observes_and_a_retry_is_still_a_duplicate() {
    let (store, observing, handle) = observed_counter();

    let ctx = StepCtx::new("checkout", Uuid::from_u128(9), "Charge", Utc::now())
        .with_transition(2)
        .with_correlation_id(Some("corr-9".to_owned()));

    let command = bump("c-2");
    let executed = ctx.send(&handle, command.clone()).await.unwrap();
    assert_eq!(executed, Executed::Applied);

    let seen = observing.take();
    assert_eq!(seen.len(), 1, "the wrapper saw exactly one dispatch");
    assert_eq!(seen[0].aggregate_id, "c-2");
    assert_eq!(seen[0].command, command);
    // A step send adds a command id but no write id (`StepCtx::send` docs), so the metadata
    // the wrapper saw is exactly the step's.
    let expected = ctx.command_metadata_for(0);
    assert_eq!(seen[0].metadata, expected);

    let log = store.log();
    assert_eq!(log.len(), 1, "the event reached the store");
    assert_eq!(log[0].event_type, "Bumped");
    assert_eq!(
        log[0].metadata.get(COMMAND_ID_KEY).and_then(|v| v.as_str()),
        expected.get(COMMAND_ID_KEY).map(String::as_str),
        "the store stamped the step's command id"
    );

    // The same step again: the wrapper sees the repeat (observation covers every dispatch,
    // deduplicated or not), the store dedupes it, no second event lands.
    let again = ctx.send(&handle, command).await.unwrap();
    assert_eq!(again, Executed::Duplicate);
    assert_eq!(observing.take().len(), 1);
    assert_eq!(store.log().len(), 1);
}
