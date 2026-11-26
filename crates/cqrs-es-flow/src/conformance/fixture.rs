//! The aggregate the checks append events with, and the command bus a harness provides for it.

use std::collections::HashMap;

use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError, CqrsFramework, EventStore};
use cqrs_es_flow_derive::DomainEvent;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

/// A counter. `Add(n)` emits `n` `Added` events in one command (one commit); `Reset` emits one
/// `Reset` event; `Reject` is refused by the aggregate and emits nothing.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Counter {
    total: u64,
}

/// Commands of [`Counter`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CounterCommand {
    /// Emit this many `Added` events in one command. `Add(0)` commits no events.
    Add(u64),
    /// Emit one `Reset` event.
    Reset,
    /// Fail with [`CounterError`] before emitting anything.
    Reject,
}

/// Events of [`Counter`]. Their `event_type`s are `"Added"` and `"Reset"`, version `"1.0"`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum CounterEvent {
    /// One more.
    Added {
        /// The total after this event.
        total: u64,
    },
    /// Back to zero.
    Reset,
}

/// The only domain error of [`Counter`].
#[derive(Debug, thiserror::Error)]
#[error("the conformance counter refused the command")]
pub struct CounterError;

impl Aggregate for Counter {
    const TYPE: &'static str = "Counter";
    type Command = CounterCommand;
    type Event = CounterEvent;
    type Error = CounterError;
    type Services = ();

    async fn handle(
        &mut self,
        command: CounterCommand,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), CounterError> {
        match command {
            CounterCommand::Add(n) => {
                for _ in 0..n {
                    let total = self.total + 1;
                    sink.write(CounterEvent::Added { total }, self).await;
                }
            }
            CounterCommand::Reset => sink.write(CounterEvent::Reset, self).await,
            CounterCommand::Reject => return Err(CounterError),
        }
        Ok(())
    }

    fn apply(&mut self, event: CounterEvent) {
        match event {
            CounterEvent::Added { total } => self.total = total,
            CounterEvent::Reset => self.total = 0,
        }
    }
}

/// Sends [`Counter`] commands through the backend's real event store, so the events reach the
/// flow log the way application events do. A harness gets one from its `CqrsFramework`:
/// `CqrsFramework<Counter, ES>` implements it for every event store whose aggregate context is
/// `Send`.
pub trait Commands: Send + Sync + 'static {
    /// `CqrsFramework::execute_with_metadata`.
    fn execute<'a>(
        &'a self,
        aggregate_id: &'a str,
        command: CounterCommand,
        metadata: HashMap<String, String>,
    ) -> BoxFuture<'a, Result<(), AggregateError<CounterError>>>;
}

impl<ES> Commands for CqrsFramework<Counter, ES>
where
    ES: EventStore<Counter> + 'static,
    ES::AC: Send,
{
    fn execute<'a>(
        &'a self,
        aggregate_id: &'a str,
        command: CounterCommand,
        metadata: HashMap<String, String>,
    ) -> BoxFuture<'a, Result<(), AggregateError<CounterError>>> {
        Box::pin(self.execute_with_metadata(aggregate_id, command, metadata))
    }
}
