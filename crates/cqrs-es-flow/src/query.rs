//! Reads: a small, store-erased query API, and cqrs-es views kept up to date by subscriptions.
//!
//! * [`ReadQuery`] / [`QueryHandler`] / [`QueryHandle`] are the read-side twin of
//!   [`Handle`](crate::Handle): a handler answers one query type, and a cloneable
//!   [`QueryHandle`] hides it. [`QueryHandle::ask_after`] waits (through [`Consistency`]) until the
//!   subscriptions the handler reads have handled a command's events, so a client reads its own
//!   writes.
//! * [`ProjectedView`] and [`ViewHandler`] run a cqrs-es [`View`] as a flow subscription, through
//!   any [`ViewRepository`]. On Postgres, `postgres_es_flow::PgViewHandler` does the same inside
//!   the subscription transaction (exactly once).
//!
//! There is no query bus: a handle per query type is checked at compile time.
//!
//! ```
//! use std::sync::Arc;
//! use cqrs_es_flow::MemFlowStore;
//! use cqrs_es_flow::consistency::{Consistency, Sources};
//! use cqrs_es_flow::query::{QueryHandle, QueryHandler, ReadQuery};
//!
//! struct Count;
//! impl ReadQuery for Count {
//!     type Output = u32;
//!     type Error = std::convert::Infallible;
//! }
//!
//! struct Counter;
//! impl QueryHandler<Count> for Counter {
//!     async fn handle(&self, _: Count) -> Result<u32, std::convert::Infallible> {
//!         Ok(7)
//!     }
//!     // Reads nothing that a subscription writes.
//!     fn sources(&self) -> Sources {
//!         Sources::new()
//!     }
//! }
//!
//! let reads = QueryHandle::new(Counter)
//!     .with_consistency(Consistency::new(Arc::new(MemFlowStore::new())));
//! assert_eq!(futures::executor::block_on(reads.ask(Count)).unwrap(), 7);
//! ```

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use cqrs_es::persist::{ViewContext, ViewRepository};
use cqrs_es::{Aggregate, EventEnvelope, View};
use futures::future::BoxFuture;

use crate::command::Sent;
use crate::consistency::{Consistency, ConsistencyToken, Sources, WaitError};
use crate::error::{EventHandlerError, FlowError};
use crate::event_handler::TypedEventHandler;
use crate::log::LogEvent;
use crate::tx::FlowTx;

/// A read request. The output and error types are part of the query, so a [`QueryHandle<Q>`]
/// can be named with one type parameter.
///
/// Named `ReadQuery` because cqrs-es already uses `Query` for projection updaters.
pub trait ReadQuery: Send + 'static {
    /// What the query returns.
    type Output: Send + 'static;
    /// Why it can fail.
    type Error: std::error::Error + Send + Sync + 'static;
}

/// Answers `Q`, usually by reading a view that an event handler writes.
pub trait QueryHandler<Q: ReadQuery>: Send + Sync + 'static {
    /// Answers `query`.
    fn handle(&self, query: Q) -> impl Future<Output = Result<Q::Output, Q::Error>> + Send;

    /// The subscriptions whose writes this handler reads. [`QueryHandle::ask_after`] waits for
    /// them.
    ///
    /// There is no default: an implicit empty list would make every `ask_after` fail at run time
    /// ([`WaitError::NoSources`]). Return [`Sources::new()`] for a handler that reads nothing a
    /// subscription writes; `ask_after` then fails, and the caller uses
    /// [`ask`](QueryHandle::ask).
    ///
    /// The wait only gives a guarantee when this list is complete: a subscription that is not
    /// listed gives none for its writes, and one whose [`Filter`](crate::Filter) excludes the
    /// command's events gives none for those events. The two other preconditions are in
    /// [`QueryHandle::ask_after`].
    fn sources(&self) -> Sources;
}

/// Object-safe twin of [`QueryHandler`].
trait DynQueryHandler<Q: ReadQuery>: Send + Sync + 'static {
    fn handle(&self, query: Q) -> BoxFuture<'_, Result<Q::Output, Q::Error>>;
}

impl<Q: ReadQuery, H: QueryHandler<Q>> DynQueryHandler<Q> for H {
    fn handle(&self, query: Q) -> BoxFuture<'_, Result<Q::Output, Q::Error>> {
        Box::pin(QueryHandler::handle(self, query))
    }
}

/// A store-erased, cloneable handle on one [`QueryHandler<Q>`]. `Send + Sync`.
pub struct QueryHandle<Q: ReadQuery> {
    handler: Arc<dyn DynQueryHandler<Q>>,
    sources: Sources,
    consistency: Option<Consistency>,
}

impl<Q: ReadQuery> Clone for QueryHandle<Q> {
    fn clone(&self) -> Self {
        Self {
            handler: Arc::clone(&self.handler),
            sources: self.sources.clone(),
            consistency: self.consistency.clone(),
        }
    }
}

impl<Q: ReadQuery> fmt::Debug for QueryHandle<Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryHandle")
            .field("query", &std::any::type_name::<Q>())
            .field("sources", &self.sources)
            .field("consistency", &self.consistency.is_some())
            .finish_non_exhaustive()
    }
}

impl<Q: ReadQuery> QueryHandle<Q> {
    /// A handle on `handler`. Its [`sources`](QueryHandler::sources) are captured now.
    ///
    /// Without [`with_consistency`](Self::with_consistency), only [`ask`](Self::ask) works.
    pub fn new(handler: impl QueryHandler<Q>) -> Self {
        let sources = handler.sources();
        Self {
            handler: Arc::new(handler),
            sources,
            consistency: None,
        }
    }

    /// Lets [`ask_after`](Self::ask_after) wait through `consistency`.
    #[must_use]
    pub fn with_consistency(mut self, consistency: Consistency) -> Self {
        self.consistency = Some(consistency);
        self
    }

    /// The subscriptions [`ask_after`](Self::ask_after) waits for.
    pub fn sources(&self) -> &Sources {
        &self.sources
    }

    /// Runs the handler now (eventual consistency).
    ///
    /// # Errors
    ///
    /// [`QueryError::Handler`] with the handler's error.
    pub async fn ask(&self, query: Q) -> Result<Q::Output, QueryError<Q::Error>> {
        self.handler
            .handle(query)
            .await
            .map_err(QueryError::Handler)
    }

    /// Waits until the handler's [sources](QueryHandler::sources) reflect `after`, then runs the
    /// handler: read-your-writes (`docs/notes/runtime.md`, "Read-your-writes").
    ///
    /// `after` is a [`ConsistencyToken`] (for example one a client sent back), a [`Sent`] (what a
    /// [`Handle`](crate::Handle) returned), or several of them ([`After::all`]). A `Sent` is
    /// resolved now, with [`Consistency::token`]: a send that ran resolves to the position of its
    /// own write's events (found by [`Sent::write_id`]), whatever the aggregate committed
    /// since; a duplicate, or a `Sent` without a write id, to the aggregate's newest event, which
    /// can only lengthen the wait. A command that produced no events, or `after` that resolves
    /// to no token, leaves nothing to wait for and the handler runs at once.
    ///
    /// "Nothing to wait for" is never a guess: a store that does not see the writes fails the
    /// lookup. On Postgres, a `Sent` (or [`Consistency::token_for`]) whose events are in an events
    /// table but not in `flow_log` (capture disabled or missing there) is [`QueryError::Flow`],
    /// not a stale answer; a command that emitted no events resolves to nothing to wait for.
    ///
    /// The handler is not called when the wait fails, or when the token cannot be resolved.
    /// There is no mode that answers from a stale view: a caller that prefers one to an error
    /// calls [`ask`](Self::ask) after a [`WaitError::Timeout`].
    ///
    /// What a successful wait guarantees holds under three preconditions:
    ///
    /// 1. The handler reads from the primary (or a synchronously replicated standby). A read
    ///    from an asynchronously replicated replica can be behind a checkpoint the wait has
    ///    already seen. The same holds for the store of the [`Consistency`]: a `Sent` resolved
    ///    on a lagging replica gives an older token (or none), and the wait passes early.
    /// 2. A source's checkpoint passing an event means its handler returned `Ok` for it. What
    ///    the handler wrote through the [`FlowTx`], and anything else it stored synchronously
    ///    before returning, is committed. Anything asynchronous it triggered (a queued job, the
    ///    effects of an external API) is not waited for.
    /// 3. [`QueryHandler::sources`] lists every subscription whose writes the handler reads.
    ///    A source whose [`Filter`](crate::Filter) excludes the command's events gives no
    ///    guarantee for those events.
    ///
    /// # Errors
    ///
    /// * [`QueryError::ConsistencyUnavailable`] if the handle has no [`Consistency`].
    /// * [`QueryError::Flow`] if a [`Sent`] could not be resolved.
    /// * [`QueryError::Wait`] if the wait failed (including [`WaitError::NoSources`] for a
    ///   handler with no sources, when there is something to wait for).
    /// * [`QueryError::Handler`] with the handler's error.
    pub async fn ask_after(
        &self,
        query: Q,
        after: impl Into<After>,
    ) -> Result<Q::Output, QueryError<Q::Error>> {
        let consistency = self
            .consistency
            .as_ref()
            .ok_or(QueryError::ConsistencyUnavailable)?;
        // I16: the handler runs only after `wait` succeeded, or with nothing to wait for.
        if let Some(target) = after.into().resolve(consistency).await? {
            consistency.wait(&self.sources, target).await?;
        }
        self.ask(query).await
    }
}

/// What [`QueryHandle::ask_after`] waits for.
///
/// Build one with `From` (a [`ConsistencyToken`], a [`Sent`] or a `&Sent`) or [`After::all`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum After {
    /// A token, for example one a client sent back.
    Token(ConsistencyToken),
    /// Everything the aggregate of this send has committed (resolved at query time).
    Sent(Sent),
    /// All of them: the wait targets the latest of the resolved parts. Parts that resolve to no
    /// token (an aggregate without events) are ignored; with none left, nothing is waited for.
    All(Vec<After>),
}

impl After {
    /// Waits for all of `parts` (see [`After::All`]).
    pub fn all(parts: impl IntoIterator<Item = After>) -> Self {
        Self::All(parts.into_iter().collect())
    }

    /// The single target, or `None` when there is nothing to wait for.
    async fn resolve(
        self,
        consistency: &Consistency,
    ) -> Result<Option<ConsistencyToken>, FlowError> {
        let mut pending = vec![self];
        let mut max: Option<ConsistencyToken> = None;
        while let Some(part) = pending.pop() {
            let token = match part {
                Self::Token(token) => Some(token),
                Self::Sent(sent) => consistency.token(&sent).await?,
                Self::All(parts) => {
                    pending.extend(parts);
                    None
                }
            };
            max = max.max(token);
        }
        Ok(max)
    }
}

impl From<ConsistencyToken> for After {
    fn from(token: ConsistencyToken) -> Self {
        Self::Token(token)
    }
}

impl From<Sent> for After {
    fn from(sent: Sent) -> Self {
        Self::Sent(sent)
    }
}

impl From<&Sent> for After {
    fn from(sent: &Sent) -> Self {
        Self::Sent(sent.clone())
    }
}

/// Why a [`QueryHandle`] call failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum QueryError<E: std::error::Error + 'static> {
    /// The query handler failed.
    #[error(transparent)]
    Handler(E),
    /// The wait for the sources failed; the handler was not called.
    #[error(transparent)]
    Wait(#[from] WaitError),
    /// The [`Sent`] could not be turned into a token ([`Consistency::token_for`] failed); the
    /// handler was not called.
    #[error(transparent)]
    Flow(#[from] FlowError),
    /// [`ask_after`](QueryHandle::ask_after) on a handle without a [`Consistency`].
    #[error("this handle has no Consistency; build it with `with_consistency`")]
    ConsistencyUnavailable,
}

/// A cqrs-es [`View`] that flow keeps up to date from a subscription.
pub trait ProjectedView<A: Aggregate>: View<A> {
    /// Subscription name. Stable: renaming it rebuilds the view from the start of the log.
    const SUBSCRIPTION: &'static str;

    /// Bump for incompatible fold, row mapping or upcaster changes. Registered
    /// projections require a fresh subscription and empty table on a change.
    const REVISION: i64 = 1;

    /// Which view instance an event updates; `None` skips the event. Default: the aggregate id.
    fn view_id(event: &EventEnvelope<A>) -> Option<String> {
        Some(event.aggregate_id.clone())
    }

    /// Event types to receive; `None` means all of `A`'s events.
    fn event_types() -> Option<Vec<String>> {
        None
    }
}

/// Runs `V` through any [`ViewRepository`], as the subscription [`ProjectedView::SUBSCRIPTION`].
///
/// At least once: the repository writes outside the subscription transaction, so after a crash
/// the events of the last uncommitted batch are applied again. Use it for views that tolerate
/// that, or in tests. On Postgres, `postgres_es_flow::PgViewHandler` writes inside the
/// transaction and applies every event exactly once.
///
/// A repository error fails the event: it is retried with backoff and the subscription parks, as
/// for any handler. It is never swallowed (unlike `GenericQuery`, which ignores it).
pub struct ViewHandler<A, V, R> {
    repo: Arc<R>,
    _view: PhantomData<fn() -> (A, V)>,
}

impl<A, V, R> ViewHandler<A, V, R> {
    /// A handler that keeps `V` in `repo`.
    pub fn new(repo: Arc<R>) -> Self {
        Self {
            repo,
            _view: PhantomData,
        }
    }
}

impl<A, V, R> TypedEventHandler<A> for ViewHandler<A, V, R>
where
    A: Aggregate + 'static,
    V: ProjectedView<A> + 'static,
    R: ViewRepository<V, A> + 'static,
{
    const NAME: &'static str = V::SUBSCRIPTION;

    fn event_types(&self) -> Option<Vec<String>> {
        V::event_types()
    }

    async fn handle(
        &self,
        _tx: &mut FlowTx<'_>,
        event: &EventEnvelope<A>,
        _log: &LogEvent,
    ) -> Result<(), EventHandlerError> {
        let Some(id) = V::view_id(event) else {
            return Ok(());
        };
        let (mut view, context) = match self
            .repo
            .load_with_context(&id)
            .await
            .map_err(EventHandlerError::other)?
        {
            Some(found) => found,
            None => (V::default(), ViewContext::new(id, 0)),
        };
        view.update(event);
        self.repo
            .update_view(view, context)
            .await
            .map_err(EventHandlerError::other)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::log::LogPosition;
    use crate::mem::MemFlowStore;
    use crate::store::FlowStore;

    struct Get;
    impl ReadQuery for Get {
        type Output = usize;
        type Error = std::convert::Infallible;
    }

    /// Counts its calls.
    struct Counting {
        calls: Arc<AtomicUsize>,
        sources: Sources,
    }

    impl QueryHandler<Get> for Counting {
        async fn handle(&self, _: Get) -> Result<usize, std::convert::Infallible> {
            Ok(self.calls.fetch_add(1, Ordering::SeqCst) + 1)
        }
        fn sources(&self) -> Sources {
            self.sources.clone()
        }
    }

    fn handle(sources: Sources, store: &MemFlowStore) -> (QueryHandle<Get>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let reads = QueryHandle::new(Counting {
            calls: Arc::clone(&calls),
            sources,
        })
        .with_consistency(
            Consistency::new(Arc::new(store.clone())).with_timeout(Duration::from_millis(60)),
        );
        (reads, calls)
    }

    fn token(tx: u64, position: i64) -> ConsistencyToken {
        ConsistencyToken::new(LogPosition::new(tx, position))
    }

    /// Creates subscription `name` with its checkpoint at `at`.
    async fn checkpoint(store: &MemFlowStore, name: &str, at: LogPosition) {
        let mut tx = store
            .begin_subscription(name, chrono::Utc::now())
            .await
            .unwrap()
            .unwrap();
        tx.advance(at).await.unwrap();
        tx.commit().await.unwrap();
    }

    // I16
    #[tokio::test]
    async fn without_consistency_ask_after_fails_and_skips_the_handler() {
        let calls = Arc::new(AtomicUsize::new(0));
        let reads = QueryHandle::new(Counting {
            calls: Arc::clone(&calls),
            sources: Sources::new().named("v"),
        });
        let err = reads.ask_after(Get, token(1, 1)).await.unwrap_err();
        assert!(matches!(err, QueryError::ConsistencyUnavailable));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(reads.ask(Get).await.unwrap(), 1);
    }

    // I16
    #[tokio::test]
    async fn a_wait_error_skips_the_handler() {
        let store = MemFlowStore::new();
        let (reads, calls) = handle(Sources::new().named("missing"), &store);
        let err = reads.ask_after(Get, token(1, 1)).await.unwrap_err();
        assert!(matches!(
            err,
            QueryError::Wait(WaitError::UnknownSource { name: "missing" })
        ));
        let (reads, calls_empty) = handle(Sources::new(), &store);
        let err = reads.ask_after(Get, token(1, 1)).await.unwrap_err();
        assert!(matches!(err, QueryError::Wait(WaitError::NoSources)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(calls_empty.load(Ordering::SeqCst), 0);
    }

    // I16
    #[tokio::test]
    async fn the_handler_runs_after_the_wait_succeeded() {
        let store = MemFlowStore::new();
        checkpoint(&store, "v", LogPosition::new(5, 50)).await;
        let (reads, calls) = handle(Sources::new().named("v"), &store);
        assert_eq!(reads.ask_after(Get, token(5, 50)).await.unwrap(), 1);
        assert_eq!(reads.ask_after(Get, token(4, 10)).await.unwrap(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn all_waits_for_the_latest_part() {
        let store = MemFlowStore::new();
        checkpoint(&store, "v", LogPosition::new(5, 50)).await;
        let (reads, calls) = handle(Sources::new().named("v"), &store);
        // The source is past the first part and before the second: the max decides.
        let after = After::all([token(5, 10).into(), token(6, 1).into(), token(1, 1).into()]);
        let err = reads.ask_after(Get, after).await.unwrap_err();
        assert!(matches!(err, QueryError::Wait(WaitError::Timeout { .. })));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let after = After::all([After::all([token(5, 50).into()]), token(2, 2).into()]);
        assert_eq!(reads.ask_after(Get, after).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn nothing_to_wait_for_runs_the_handler_at_once() {
        let store = MemFlowStore::new();
        // The source does not exist: a wait would fail with `UnknownSource`.
        let (reads, calls) = handle(Sources::new().named("missing"), &store);
        // A `Sent` for an aggregate with no events resolves to no token.
        let sent = Sent::new("Order", "o-1", crate::Executed::Applied);
        assert_eq!(reads.ask_after(Get, &sent).await.unwrap(), 1);
        assert_eq!(reads.ask_after(Get, sent).await.unwrap(), 2);
        assert_eq!(reads.ask_after(Get, After::all([])).await.unwrap(), 3);
        let sent = Sent::new("Order", "o-2", crate::Executed::Applied);
        assert_eq!(
            reads
                .ask_after(Get, After::all([sent.into()]))
                .await
                .unwrap(),
            4
        );
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn view_sources_use_the_subscription_name() {
        #[derive(Default, Debug, serde::Serialize, serde::Deserialize)]
        struct Nothing;
        #[derive(Default, serde::Serialize, serde::Deserialize)]
        struct Agg;
        #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
        struct Ev;
        impl cqrs_es::DomainEvent for Ev {
            fn event_type(&self) -> String {
                "Ev".into()
            }
            fn event_version(&self) -> String {
                "1.0".into()
            }
        }
        #[derive(Debug, thiserror::Error)]
        #[error("e")]
        struct Err;
        impl Aggregate for Agg {
            const TYPE: &'static str = "Agg";
            type Command = ();
            type Event = Ev;
            type Error = Err;
            type Services = ();
            async fn handle(
                &mut self,
                _: (),
                _: &(),
                _: &cqrs_es::event_sink::EventSink<Self>,
            ) -> Result<(), Err> {
                Ok(())
            }
            fn apply(&mut self, _: Ev) {}
        }
        impl View<Agg> for Nothing {
            fn update(&mut self, _: &EventEnvelope<Agg>) {}
        }
        impl ProjectedView<Agg> for Nothing {
            const SUBSCRIPTION: &'static str = "nothing_view";
        }
        let sources = Sources::new().view::<Agg, Nothing>().view::<Agg, Nothing>();
        assert_eq!(sources.iter().collect::<Vec<_>>(), ["nothing_view"]);
    }
}
