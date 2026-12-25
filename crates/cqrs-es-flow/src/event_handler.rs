//! Event handlers for checkpointed subscriptions to the global log.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use cqrs_es::persist::EventUpcaster;
use cqrs_es::{Aggregate, EventEnvelope};
use futures::future::BoxFuture;

use crate::error::EventHandlerError;
use crate::log::{Filter, LogEvent};
use crate::store::ProjectionRouting;
use crate::tx::FlowTx;

/// Handles log events inside the checkpoint transaction.
///
/// Each registered handler runs under the subscription named [`NAME`](Self::NAME).
/// Events matching [`filter`](Self::filter) are delivered at least once, in log order (so in
/// order per aggregate). A failing event is retried with backoff and then parks the
/// subscription; it is never skipped. A call that runs longer than
/// [`WorkerConfig::handler_timeout`](crate::WorkerConfig::handler_timeout) is cancelled, rolled
/// back and counted as a failed attempt on its event; a slow batch is merely cut short after
/// [`WorkerConfig::batch_budget`](crate::WorkerConfig::batch_budget) and continues.
pub trait EventHandler: Send + Sync + 'static {
    /// Subscription name. Stable: renaming it restarts the subscription from the beginning.
    const NAME: &'static str;

    /// Backend registration for a stream-owned projection.
    fn projection_routing(&self) -> Option<&ProjectionRouting> {
        None
    }

    /// Which events to receive.
    fn filter(&self) -> Filter;

    /// Handles one event.
    fn handle(
        &self,
        tx: &mut FlowTx<'_>,
        event: &LogEvent,
    ) -> impl Future<Output = Result<(), EventHandlerError>> + Send;
}

/// A handler for one aggregate's decoded and upcast events.
///
/// Register it with [`Typed::new`] or the worker builder's `typed_event_handler`.
pub trait TypedEventHandler<A: Aggregate>: Send + Sync + 'static {
    /// Subscription name.
    const NAME: &'static str;

    /// Backend registration for a stream-owned projection.
    fn projection_routing(&self) -> Option<&ProjectionRouting> {
        None
    }

    /// Event types to receive; `None` means all of `A`'s events.
    fn event_types(&self) -> Option<Vec<String>> {
        None
    }

    /// Handles one decoded event. `log` gives its position and raw metadata.
    fn handle(
        &self,
        tx: &mut FlowTx<'_>,
        event: &EventEnvelope<A>,
        log: &LogEvent,
    ) -> impl Future<Output = Result<(), EventHandlerError>> + Send;
}

/// Adapts a [`TypedEventHandler`] into a [`EventHandler`].
pub struct Typed<A, R> {
    inner: R,
    upcasters: Arc<Vec<Box<dyn EventUpcaster>>>,
    _aggregate: PhantomData<fn() -> A>,
}

impl<A, R> Typed<A, R> {
    /// Wraps `inner`, decoding with `upcasters`.
    pub fn new(inner: R, upcasters: Arc<Vec<Box<dyn EventUpcaster>>>) -> Self {
        Self {
            inner,
            upcasters,
            _aggregate: PhantomData,
        }
    }
}

impl<A, R> EventHandler for Typed<A, R>
where
    A: Aggregate + 'static,
    R: TypedEventHandler<A>,
{
    const NAME: &'static str = R::NAME;

    fn projection_routing(&self) -> Option<&ProjectionRouting> {
        self.inner.projection_routing()
    }

    fn filter(&self) -> Filter {
        let filter = Filter::aggregate::<A>();
        match self.inner.event_types() {
            Some(types) => filter.events(types),
            None => filter,
        }
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let envelope = event.decode::<A>(&self.upcasters)?;
        self.inner.handle(tx, &envelope, event).await
    }
}

/// Object-safe form of [`EventHandler`], used by the worker registry.
pub trait DynEventHandler: Send + Sync + 'static {
    /// Backend registration for a stream-owned projection.
    fn projection_routing(&self) -> Option<&ProjectionRouting> {
        None
    }
    /// Subscription name.
    fn name(&self) -> &'static str;
    /// Which events to receive.
    fn filter(&self) -> Filter;
    /// Handles one event.
    fn handle<'a, 'b: 'a>(
        &'a self,
        tx: &'a mut FlowTx<'b>,
        event: &'a LogEvent,
    ) -> BoxFuture<'a, Result<(), EventHandlerError>>;
}

impl<R: EventHandler> DynEventHandler for R {
    fn projection_routing(&self) -> Option<&ProjectionRouting> {
        EventHandler::projection_routing(self)
    }

    fn name(&self) -> &'static str {
        R::NAME
    }

    fn filter(&self) -> Filter {
        EventHandler::filter(self)
    }

    fn handle<'a, 'b: 'a>(
        &'a self,
        tx: &'a mut FlowTx<'b>,
        event: &'a LogEvent,
    ) -> BoxFuture<'a, Result<(), EventHandlerError>> {
        Box::pin(EventHandler::handle(self, tx, event))
    }
}
