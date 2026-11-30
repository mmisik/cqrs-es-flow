//! Command routing: commands that know their aggregate, and store-erased senders.
//!
//! cqrs-es separates a command from the id of the aggregate it is for: `execute` takes both.
//! This module closes that gap:
//!
//! * [`Command`] is a command that can tell its aggregate type and instance id.
//!   `#[derive(Command)]` implements it.
//! * [`Handle`] is a cloneable sender for one aggregate type that hides the event store type
//!   (`CqrsFramework<A, ES>` becomes `Handle<A>`), so a workflow or an HTTP handler can hold one
//!   without being generic.
//! * [`Dispatch`] is the boundary [`Handle`] sends through: [`CqrsFramework`] implements it, and
//!   a wrapper — telemetry over every command, or a fake — implements it too and plugs in with
//!   [`Handle::from_dispatch`], between the handle and the framework. Observation belongs at this
//!   boundary, never inside an event store: a store backend stays telemetry-free, wrappers
//!   compose (`Handle` → wrapper → framework), and a send is observed whether or not the store
//!   ends up deduplicating it.
//! * [`CommandBus`] is an optional registry of handles, one per aggregate type, for code that
//!   wants to send by command type alone. [`Handle`] is the path that is checked at compile time;
//!   the bus checks at the first send.
//!
//! # Metadata
//!
//! Every send builds the command's metadata in the same order, later steps overwriting earlier
//! ones:
//!
//! 1. an empty map;
//! 2. the handle's hook ([`Handle::with_metadata`]);
//! 3. per-send extra metadata, when provided, overrides the hook. Every key starting with
//!    `flow.` is removed from the combined application metadata, with one warning per key
//!    (target `cqrs_es_flow::command`);
//! 4. flow's own keys for the path. Every [`Handle`] send adds [`WRITE_ID_KEY`] (a fresh id
//!    that names this one write, so a read-your-writes wait can find exactly its events; it is
//!    returned in [`Sent::write_id`]). [`Handle::send`] and [`Handle::send_to`] add nothing else,
//!    so they are not deduplicated. [`Handle::send_with_id`] and [`Handle::send_to_with_id`]
//!    also add `flow.command_id`. `StepCtx::send` adds what `StepCtx::execute` adds (a command
//!    id, no write id), so moving a step from one to the other changes no command id.
//!
//! A path that stamps a command id reports a repeat as [`Executed::Duplicate`], as
//! [`execute_command`](crate::execute_command) does (see [`crate::idempotency`]): either a
//! refused commit whose command id was already committed, or the aggregate's own
//! [`AlreadyDone`](crate::AlreadyDone) rejection. A send without a command id is never
//! classified: its domain errors come back as they are.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use cqrs_es::{Aggregate, AggregateError, CqrsFramework, EventStore};
use futures::future::BoxFuture;
use uuid::Uuid;

use crate::deadline::COMMAND_ID_KEY;

/// Metadata key that [`Handle`] sends stamp with a fresh id per send (a UUID), naming that one
/// write. [`Consistency::token`](crate::Consistency::token) looks the write's own events up by it
/// ([`FlowStore::write_position`](crate::store::FlowStore::write_position)).
pub const WRITE_ID_KEY: &str = "flow.write_id";
use crate::error::FlowError;
use crate::idempotency::{Executed, classify};

/// A command that knows which aggregate instance it is for.
///
/// `#[derive(Command)]` implements it (see the derive's documentation for the attributes).
/// `type Aggregate` ties the command to the one aggregate whose `Aggregate::Command` it is, so
/// `C: Command` implies `<C::Aggregate as Aggregate>::Command == C`.
///
/// Commands that stay plain (no flow dependency in the domain crate) are sent with
/// [`Handle::send_to`], which takes the id explicitly.
///
/// The derive's helper attribute is `command`, which clap also uses, so a type cannot derive both
/// this trait and clap's `Parser` or `Subcommand`: wrap the clap type, or build the command from
/// the parsed arguments.
pub trait Command: Send + 'static {
    /// The aggregate this command is sent to.
    type Aggregate: Aggregate<Command = Self>;

    /// The id of the aggregate instance. Pure and deterministic: the same command value always
    /// gives the same id.
    fn aggregate_id(&self) -> String;
}

/// Executes commands for aggregate `A`.
///
/// The dispatch boundary a [`Handle`] sends through: object-safe (a `BoxFuture`, no generics in
/// the method) and store-erased, so a handle holds an `Arc<dyn Dispatch<A>>` and a workflow can
/// stay generic-free. Implemented for every `CqrsFramework<A, ES>`, so a handle hides the event
/// store type.
///
/// Implement it for anything that should sit between a handle and the framework:
///
/// * a **wrapper that observes every command** (tracing, metrics): record the id, command and
///   metadata, then delegate to the framework's impl. This is the `ObservedCqrs` pattern — either
///   wrap the framework directly (generic over `ES`) or wrap `Arc<dyn Dispatch<A>>` like
///   `Handle` does; both compose (`Handle` → wrapper → framework). Observation belongs here, not
///   in an event-store wrapper: a send is seen before the store deduplicates it, and a backend
///   stays free of telemetry.
/// * a **fake** that answers from a script (`testing::RecordingDispatch`, feature `testing`).
///
/// A wrapper must delegate the metadata unchanged: composition of the metadata (the handle's
/// hook, flow's own keys) is [`Handle`]'s job, so every path stamps the same keys no matter
/// which dispatcher is behind the handle.
pub trait Dispatch<A: Aggregate>: Send + Sync + 'static {
    /// `CqrsFramework::execute_with_metadata`.
    fn execute<'a>(
        &'a self,
        aggregate_id: &'a str,
        command: A::Command,
        metadata: HashMap<String, String>,
    ) -> BoxFuture<'a, Result<(), AggregateError<A::Error>>>;
}

impl<A, ES> Dispatch<A> for CqrsFramework<A, ES>
where
    A: Aggregate + 'static,
    A::Command: Send,
    A::Services: 'static,
    ES: EventStore<A> + 'static,
    ES::AC: Send,
{
    fn execute<'a>(
        &'a self,
        aggregate_id: &'a str,
        command: A::Command,
        metadata: HashMap<String, String>,
    ) -> BoxFuture<'a, Result<(), AggregateError<A::Error>>> {
        Box::pin(self.execute_with_metadata(aggregate_id, command, metadata))
    }
}

/// Adds application metadata (user id, request id, ...) to every command a [`Handle`] sends.
///
/// Keys that start with `flow.` are dropped after the hook ran.
pub type MetadataHook = Arc<dyn Fn(&mut HashMap<String, String>) + Send + Sync>;

/// A store-erased, cloneable sender for aggregate `A`. `Send + Sync`.
///
/// Build one from the `CqrsFramework` with [`Handle::new`], or from any [`Dispatch`] — an
/// observing wrapper, a fake — with [`Handle::from_dispatch`].
pub struct Handle<A: Aggregate> {
    dispatch: Arc<dyn Dispatch<A>>,
    hook: Option<MetadataHook>,
    _aggregate: PhantomData<fn() -> A>,
}

impl<A: Aggregate> Clone for Handle<A> {
    fn clone(&self) -> Self {
        Self {
            dispatch: Arc::clone(&self.dispatch),
            hook: self.hook.clone(),
            _aggregate: PhantomData,
        }
    }
}

impl<A: Aggregate> fmt::Debug for Handle<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Handle<{}>", A::TYPE)
    }
}

impl<A: Aggregate + 'static> Handle<A> {
    /// A handle that sends to `cqrs`.
    pub fn new<ES>(cqrs: Arc<CqrsFramework<A, ES>>) -> Self
    where
        ES: EventStore<A>,
        CqrsFramework<A, ES>: Dispatch<A>,
    {
        Self::from_dispatch(cqrs)
    }

    /// A handle that sends through `dispatch` (a fake in tests, or a wrapper).
    pub fn from_dispatch(dispatch: Arc<dyn Dispatch<A>>) -> Self {
        Self {
            dispatch,
            hook: None,
            _aggregate: PhantomData,
        }
    }

    /// Returns a handle that runs `hook` before every send. Replaces an earlier hook.
    ///
    /// The hook adds application metadata. It cannot set a key that starts with `flow.`: those
    /// are removed after it ran.
    #[must_use]
    pub fn with_metadata(mut self, hook: MetadataHook) -> Self {
        self.hook = Some(hook);
        self
    }

    /// Chains `hook` after the existing hook. Its changes take precedence on conflicts.
    /// Unlike this method, [`with_metadata`](Self::with_metadata) replaces an earlier hook.
    #[must_use]
    pub fn and_metadata(mut self, hook: MetadataHook) -> Self {
        self.hook = Some(match self.hook.take() {
            Some(previous) => Arc::new(move |metadata| {
                previous(metadata);
                hook(metadata);
            }),
            None => hook,
        });
        self
    }

    /// Sends a plain command to `aggregate_id`.
    ///
    /// No `flow.command_id` is added, so the send is not deduplicated and
    /// [`Sent::executed`] is always [`Executed::Applied`]. Domain errors come back unchanged —
    /// including an [`AlreadyDone`](crate::AlreadyDone) rejection, which only the stamped sends
    /// classify.
    pub async fn send_to(
        &self,
        aggregate_id: &str,
        command: A::Command,
    ) -> Result<Sent, AggregateError<A::Error>> {
        self.send_to_with_metadata(aggregate_id, command, HashMap::new())
            .await
    }

    /// Like [`send_to`](Self::send_to), with application metadata for this send only.
    /// `extra` overrides the hook; reserved `flow.` keys are warned and removed before
    /// flow's own keys are added.
    pub async fn send_to_with_metadata(
        &self,
        aggregate_id: &str,
        command: A::Command,
        extra: HashMap<String, String>,
    ) -> Result<Sent, AggregateError<A::Error>> {
        let write = Uuid::new_v4();
        let metadata = self.metadata_with_extra(
            extra,
            HashMap::from([(WRITE_ID_KEY.to_owned(), write.to_string())]),
        );
        self.dispatch
            .execute(aggregate_id, command, metadata)
            .await?;
        Ok(Sent::new(A::TYPE, aggregate_id, Executed::Applied).with_write_id(write))
    }

    /// Like [`send_to`](Self::send_to), stamped with `flow.command_id = command_id`: an
    /// idempotency key, for example an HTTP `Idempotency-Key` header that the application maps to
    /// a UUID. A repeat is reported as [`Executed::Duplicate`] (this needs an event store that
    /// deduplicates by command id, see [`crate::idempotency`]); so is an
    /// [`AlreadyDone`](crate::AlreadyDone) rejection by the aggregate, which makes a retried
    /// request with the same key succeed once its effect is in place.
    pub async fn send_to_with_id(
        &self,
        aggregate_id: &str,
        command: A::Command,
        command_id: Uuid,
    ) -> Result<Sent, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        self.send_to_with_id_and_metadata(aggregate_id, command, command_id, HashMap::new())
            .await
    }

    /// Like [`send_to_with_id`](Self::send_to_with_id), with per-send `extra` overriding the
    /// hook. Reserved `flow.` keys are warned and removed before flow's own keys are added.
    pub async fn send_to_with_id_and_metadata(
        &self,
        aggregate_id: &str,
        command: A::Command,
        command_id: Uuid,
        extra: HashMap<String, String>,
    ) -> Result<Sent, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        let write = Uuid::new_v4();
        let flow = HashMap::from([
            (COMMAND_ID_KEY.to_owned(), command_id.to_string()),
            (WRITE_ID_KEY.to_owned(), write.to_string()),
        ]);
        let executed = self
            .send_stamped(aggregate_id, command, extra, flow)
            .await?;
        Ok(Sent::new(A::TYPE, aggregate_id, executed).with_write_id(write))
    }

    /// Merges the hook and extra application metadata, scrubs reserved keys, then stamps
    /// flow metadata and classifies duplicate outcomes.
    pub(crate) async fn send_stamped(
        &self,
        aggregate_id: &str,
        command: A::Command,
        extra: HashMap<String, String>,
        flow: HashMap<String, String>,
    ) -> Result<Executed, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        debug_assert!(
            flow.contains_key(COMMAND_ID_KEY),
            "commands sent without `{COMMAND_ID_KEY}` cannot be deduplicated"
        );
        let metadata = self.metadata_with_extra(extra, flow);
        classify(self.dispatch.execute(aggregate_id, command, metadata).await)
    }

    /// The hook and extra application metadata are scrubbed, then flow metadata is applied.
    fn metadata_with_extra(
        &self,
        extra: HashMap<String, String>,
        flow: HashMap<String, String>,
    ) -> HashMap<String, String> {
        let mut metadata = HashMap::new();
        if let Some(hook) = &self.hook {
            hook(&mut metadata);
        }
        metadata.extend(extra);
        metadata.retain(|key, _| {
            let reserved = key.starts_with("flow.");
            if reserved {
                tracing::warn!(
                    target: "cqrs_es_flow::command",
                    key = %key,
                    aggregate = A::TYPE,
                    "application metadata set a reserved `flow.` key; it was dropped"
                );
            }
            !reserved
        });
        metadata.extend(flow);
        metadata
    }
}

impl<A> Handle<A>
where
    A: Aggregate + 'static,
    A::Command: Command<Aggregate = A>,
{
    /// `send_to(&command.aggregate_id(), command)`.
    pub async fn send(&self, command: A::Command) -> Result<Sent, AggregateError<A::Error>> {
        let id = command.aggregate_id();
        self.send_to(&id, command).await
    }

    /// [`send_to_with_metadata`](Self::send_to_with_metadata), routed by the command.
    pub async fn send_with_metadata(
        &self,
        command: A::Command,
        extra: HashMap<String, String>,
    ) -> Result<Sent, AggregateError<A::Error>> {
        let id = command.aggregate_id();
        self.send_to_with_metadata(&id, command, extra).await
    }

    /// [`send_to_with_id_and_metadata`](Self::send_to_with_id_and_metadata), routed by the command.
    pub async fn send_with_id_and_metadata(
        &self,
        command: A::Command,
        command_id: Uuid,
        extra: HashMap<String, String>,
    ) -> Result<Sent, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        let id = command.aggregate_id();
        self.send_to_with_id_and_metadata(&id, command, command_id, extra)
            .await
    }

    /// `send_to_with_id(&command.aggregate_id(), command, command_id)`.
    pub async fn send_with_id(
        &self,
        command: A::Command,
        command_id: Uuid,
    ) -> Result<Sent, AggregateError<A::Error>>
    where
        A::Error: 'static,
    {
        let id = command.aggregate_id();
        self.send_to_with_id(&id, command, command_id).await
    }
}

/// What a send did. The input for read-your-writes (a consistency token is built from it).
///
/// Non-exhaustive: build one with [`new`](Self::new).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Sent {
    /// The aggregate type the command went to (`Aggregate::TYPE`).
    pub aggregate_type: &'static str,
    /// The aggregate instance id.
    pub aggregate_id: String,
    /// Whether the command ran or was a duplicate.
    pub executed: Executed,
    /// The id this send stamped as [`WRITE_ID_KEY`] (every [`Handle`] send has one). With it, a
    /// read-your-writes wait targets this write's own events instead of whatever the aggregate
    /// committed last. `None` for a `Sent` built by hand.
    pub write_id: Option<Uuid>,
}

impl Sent {
    /// A send of a command to `aggregate_type` / `aggregate_id` with outcome `executed`.
    pub fn new(
        aggregate_type: &'static str,
        aggregate_id: impl Into<String>,
        executed: Executed,
    ) -> Self {
        Self {
            aggregate_type,
            aggregate_id: aggregate_id.into(),
            executed,
            write_id: None,
        }
    }

    /// Names the write: the value its events carry under [`WRITE_ID_KEY`].
    #[must_use]
    pub fn with_write_id(mut self, write_id: Uuid) -> Self {
        self.write_id = Some(write_id);
        self
    }
}

/// A registry of [`Handle`]s, one per aggregate type. Cheap to clone.
///
/// [`Handle`] stays the main path, because it is checked at compile time. The bus is for code
/// that sends by command type and does not want to pass handles around; a missing registration
/// shows at the first send. Call [`handle`](Self::handle) at startup and keep the result to
/// move that failure to startup.
#[derive(Clone)]
pub struct CommandBus {
    handles: Arc<HashMap<TypeId, Box<dyn Any + Send + Sync>>>,
}

impl fmt::Debug for CommandBus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandBus")
            .field("aggregates", &self.handles.len())
            .finish()
    }
}

impl CommandBus {
    /// A builder to register handles.
    pub fn builder() -> CommandBusBuilder {
        CommandBusBuilder::default()
    }

    /// The handle registered for `A`.
    ///
    /// Call it at startup and keep the result: a missing registration then fails at startup,
    /// not at the first send.
    pub fn handle<A: Aggregate + 'static>(&self) -> Result<Handle<A>, NotRegistered> {
        match self.handles.get(&TypeId::of::<A>()) {
            None => Err(NotRegistered::new(A::TYPE)),
            Some(boxed) => match boxed.downcast_ref::<Handle<A>>() {
                Some(handle) => Ok(handle.clone()),
                None => unreachable!(
                    "the handle registered under the TypeId of `{}` is not a `Handle` of it",
                    A::TYPE
                ),
            },
        }
    }

    /// Sends `command` to the handle of its aggregate, routed by [`Command::aggregate_id`].
    pub async fn send<C: Command>(
        &self,
        command: C,
    ) -> Result<Sent, SendError<<C::Aggregate as Aggregate>::Error>> {
        let handle = self.handle::<C::Aggregate>()?;
        handle.send(command).await.map_err(SendError::Aggregate)
    }

    /// Sends a plain command to `aggregate_id` of aggregate `A`.
    pub async fn send_to<A: Aggregate + 'static>(
        &self,
        aggregate_id: &str,
        command: A::Command,
    ) -> Result<Sent, SendError<A::Error>> {
        let handle = self.handle::<A>()?;
        handle
            .send_to(aggregate_id, command)
            .await
            .map_err(SendError::Aggregate)
    }
}

/// Builds a [`CommandBus`].
#[derive(Default)]
pub struct CommandBusBuilder {
    entries: Vec<(TypeId, &'static str, Box<dyn Any + Send + Sync>)>,
}

impl fmt::Debug for CommandBusBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandBusBuilder")
            .field("registered", &self.entries.len())
            .finish()
    }
}

impl CommandBusBuilder {
    /// Registers `handle` for aggregate `A`. A second registration for `A` makes
    /// [`build`](Self::build) fail.
    #[must_use]
    pub fn register<A: Aggregate + 'static>(mut self, handle: Handle<A>) -> Self {
        self.entries
            .push((TypeId::of::<A>(), A::TYPE, Box::new(handle)));
        self
    }

    /// Builds the bus.
    ///
    /// # Errors
    ///
    /// [`FlowError::Invalid`] (`aggregate `Order` registered twice`) when two handles were
    /// registered for one aggregate type.
    pub fn build(self) -> Result<CommandBus, FlowError> {
        let mut handles = HashMap::with_capacity(self.entries.len());
        for (id, name, handle) in self.entries {
            if handles.insert(id, handle).is_some() {
                return Err(FlowError::Invalid(format!(
                    "aggregate `{name}` registered twice"
                )));
            }
        }
        Ok(CommandBus {
            handles: Arc::new(handles),
        })
    }
}

/// No [`Handle`] is registered for an aggregate type.
///
/// Non-exhaustive: build one with [`new`](Self::new).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("no handle registered for aggregate `{aggregate_type}`")]
#[non_exhaustive]
pub struct NotRegistered {
    /// `Aggregate::TYPE` of the missing aggregate.
    pub aggregate_type: &'static str,
}

impl NotRegistered {
    /// No handle for `aggregate_type`.
    pub fn new(aggregate_type: &'static str) -> Self {
        Self { aggregate_type }
    }
}

/// Why a [`CommandBus`] send failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SendError<E: std::error::Error + 'static> {
    /// The command's aggregate has no handle on the bus.
    #[error(transparent)]
    NotRegistered(#[from] NotRegistered),
    /// The aggregate (or the event store) failed the command.
    #[error(transparent)]
    Aggregate(AggregateError<E>),
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::sync::Mutex;

    use cqrs_es::event_sink::EventSink;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::mem::MemFlowStore;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, crate::DomainEvent)]
    enum CounterEvent {
        Bumped,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("counter error")]
    struct CounterError;

    #[derive(Debug, Clone, PartialEq)]
    struct Bump {
        counter: String,
    }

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

    #[derive(Default, Serialize, Deserialize)]
    struct Other;

    impl Aggregate for Other {
        const TYPE: &'static str = "Other";
        type Command = ();
        type Event = CounterEvent;
        type Error = CounterError;
        type Services = ();

        async fn handle(&mut self, _: (), _: &(), _: &EventSink<Self>) -> Result<(), CounterError> {
            Ok(())
        }
        fn apply(&mut self, _: CounterEvent) {}
    }

    /// Records the metadata of each dispatched command.
    #[derive(Default)]
    struct Spy(Mutex<Vec<(String, HashMap<String, String>)>>);

    impl Dispatch<Counter> for Spy {
        fn execute<'a>(
            &'a self,
            aggregate_id: &'a str,
            _command: Bump,
            metadata: HashMap<String, String>,
        ) -> BoxFuture<'a, Result<(), AggregateError<CounterError>>> {
            self.0
                .lock()
                .unwrap()
                .push((aggregate_id.to_owned(), metadata));
            Box::pin(async { Ok(()) })
        }
    }

    fn bump(id: &str) -> Bump {
        Bump { counter: id.into() }
    }

    fn real_handle() -> Handle<Counter> {
        let cqrs =
            cqrs_es::CqrsFramework::new(MemFlowStore::new().event_store::<Counter>(), vec![], ());
        Handle::new(Arc::new(cqrs))
    }

    #[test]
    fn handle_and_bus_are_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Handle<Counter>>();
        assert_send_sync::<CommandBus>();
        assert_send_sync::<CommandBusBuilder>();
        assert_send_sync::<Sent>();
        assert_send_sync::<NotRegistered>();
    }

    // The futures a handle returns are `Send` (the worker spawns steps).
    #[test]
    fn send_futures_are_send() {
        fn assert_send<T: Send>(_: &T) {}
        let handle = real_handle();
        assert_send(&handle.send(bump("c")));
        assert_send(&handle.send_to("c", bump("c")));
        assert_send(&handle.send_with_id(bump("c"), Uuid::nil()));
    }

    // I8
    #[tokio::test]
    async fn hook_cannot_set_flow_keys() {
        let spy = Arc::new(Spy::default());
        let handle = Handle::from_dispatch(spy.clone()).with_metadata(Arc::new(|m| {
            m.insert("flow.command_id".into(), "forged".into());
            m.insert("flow.saga".into(), "forged".into());
            m.insert("user_id".into(), "u-1".into());
        }));

        let plain = handle.send_to("c-1", bump("c-1")).await.unwrap();
        let id = Uuid::from_u128(7);
        let with_id = handle
            .send_to_with_id("c-1", bump("c-1"), id)
            .await
            .unwrap();

        let sent = spy.0.lock().unwrap().clone();
        let write = |s: &Sent| {
            s.write_id
                .expect("every handle send names its write")
                .to_string()
        };
        assert_eq!(
            sent[0].1,
            HashMap::from([
                ("user_id".into(), "u-1".into()),
                (WRITE_ID_KEY.into(), write(&plain)),
            ])
        );
        assert_eq!(
            sent[1].1,
            HashMap::from([
                ("user_id".into(), "u-1".into()),
                (COMMAND_ID_KEY.into(), id.to_string()),
                (WRITE_ID_KEY.into(), write(&with_id)),
            ])
        );
        assert_ne!(plain.write_id, with_id.write_id, "a fresh id per send");
    }

    // I7
    #[tokio::test]
    async fn send_with_id_twice_is_applied_then_duplicate() {
        let handle = real_handle();
        let id = Uuid::from_u128(1);

        let first = handle.send_with_id(bump("c-1"), id).await.unwrap();
        assert_eq!(
            (
                first.aggregate_type,
                first.aggregate_id.as_str(),
                first.executed
            ),
            ("Counter", "c-1", Executed::Applied)
        );
        let second = handle.send_with_id(bump("c-1"), id).await.unwrap();
        assert_eq!(
            (
                second.aggregate_type,
                second.aggregate_id.as_str(),
                second.executed
            ),
            ("Counter", "c-1", Executed::Duplicate)
        );

        // A different id is a different command; a send without an id is never a duplicate.
        let other = handle
            .send_with_id(bump("c-1"), Uuid::from_u128(2))
            .await
            .unwrap();
        assert_eq!(other.executed, Executed::Applied);
        assert_eq!(
            handle.send(bump("c-1")).await.unwrap().executed,
            Executed::Applied
        );
        assert_eq!(
            handle.send(bump("c-1")).await.unwrap().executed,
            Executed::Applied
        );
    }

    #[tokio::test]
    async fn send_routes_by_the_commands_aggregate_id() {
        let spy = Arc::new(Spy::default());
        let handle = Handle::from_dispatch(spy.clone());
        let sent = handle.send(bump("c-9")).await.unwrap();
        assert_eq!(sent.aggregate_id, "c-9");
        assert_eq!(sent.aggregate_type, "Counter");
        assert_eq!(spy.0.lock().unwrap()[0].0, "c-9");
        assert_eq!(format!("{handle:?}"), "Handle<Counter>");
    }

    // I9
    #[tokio::test]
    async fn bus_refuses_a_duplicate_registration_and_returns_the_registered_handle() {
        let err = CommandBus::builder()
            .register(real_handle())
            .register(real_handle())
            .build()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("aggregate `Counter` registered twice"),
            "{err}"
        );

        let spy = Arc::new(Spy::default());
        let bus = CommandBus::builder()
            .register(Handle::from_dispatch(spy.clone()))
            .build()
            .unwrap();
        bus.handle::<Counter>()
            .unwrap()
            .send(bump("c-1"))
            .await
            .unwrap();
        bus.send(bump("c-2")).await.unwrap();
        bus.send_to::<Counter>("c-3", bump("ignored"))
            .await
            .unwrap();
        let ids: Vec<_> = spy.0.lock().unwrap().iter().map(|e| e.0.clone()).collect();
        assert_eq!(ids, ["c-1", "c-2", "c-3"]);

        let missing = bus.handle::<Other>().unwrap_err();
        assert_eq!(missing, NotRegistered::new("Other"));
        let sent = bus.send_to::<Other>("o", ()).await;
        assert!(matches!(sent, Err(SendError::NotRegistered(_))));
    }
}
