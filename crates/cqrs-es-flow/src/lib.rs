//! # cqrs-es-flow
//!
//! Durable reactions for [cqrs-es](https://docs.rs/cqrs-es): a gap-safe global event log,
//! checkpointed subscriptions, event-driven workflows with timers, and generic deadlines.
//!
//! cqrs-es commits events in one transaction and dispatches queries afterwards, best effort.
//! This crate closes that gap below cqrs-es: the backend copies every committed event into a
//! global log in the same transaction (Postgres: a trigger). An event handler's transactional
//! writes commit together with its subscription's checkpoint.
//!
//! | Piece | What it is |
//! |---|---|
//! | [`EventHandler`] / [`TypedEventHandler`] | A callback invoked inside its subscription's checkpoint transaction |
//! | Subscription | A named consumer with its own checkpoint and retry state |
//! | [`Workflow`] / [`State`] | A durable state machine that polls, sleeps and awaits; an event can be a hint to poll sooner |
//! | [`WorkflowStarter`] | Starts workflows from events, idempotently |
//! | [`DeadlineOwner`] / [`Deadline`] | "Call owner X at time T", with generations so stale deliveries are no-ops |
//! | [`Command`] / [`Handle`] / [`CommandBus`] | A command that knows its aggregate and id, and a store-erased sender (`Handle<Order>` instead of `CqrsFramework<Order, ES>`); see [`command`] |
//! | [`QueryHandle`] / [`ViewHandler`] | A store-erased read API whose `ask_after` waits until the projections it reads have handled a command (read-your-writes); cqrs-es views as subscriptions; see [`query`] and [`consistency`] |
//! | [`Worker`] | Runs subscriptions and one due queue for steps, wait expiries and deadlines |
//! | [`store::FlowStore`] | Backend SPI (`MemFlowStore`, `postgres-es-flow`), including the instance queries operator tooling reads |
//! | `conformance` (feature) | The backend-author kit: one conformance suite every [`store::FlowStore`] must pass |
//!
//! Effects are at-least-once; commands sent with [`StepCtx::send`] or stamped with
//! [`StepCtx::command_metadata`] or
//! [`Elapsed::command_metadata`] are deduplicated by the receiving event store (see
//! [`idempotency`]), which makes their effect effectively exactly-once. A strict aggregate that
//! rejects a replay because the effect already happened says so with [`AlreadyDone`], and such
//! a rejection satisfies the send exactly like a duplicate.
//!
//! # Naming
//!
//! The API says *workflow*, *event handler* and *worker*. Storage keeps the older vocabulary on
//! purpose, so existing data and dashboards keep working: the Postgres table is `flow_sagas`,
//! stored JSON and command metadata use `saga` keys, and the metrics are named
//! `flow_saga_steps_total`, `flow_saga_step_duration_seconds` and `flow_react_failures_total`
//! (see [`worker::metric`]).
//!
//! # Where to start
//!
//! The README has a workflow with its test; the `checkout` example in the repository runs a
//! workflow, a projection and a deadline end to end on Postgres, and again in memory.

/// The crate README, compiled as doctests so its snippets cannot rot.
#[cfg(all(doctest, feature = "macros", feature = "testing"))]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

pub mod clock;
pub mod command;
pub mod consistency;
pub mod deadline;
pub mod erasure;
pub mod error;
pub mod event_handler;
pub mod idempotency;
pub mod log;
pub mod messaging;
pub mod query;
pub mod retry;
pub mod store;
pub mod tx;
pub mod worker;
pub mod workflow;

#[cfg(feature = "conformance")]
pub mod conformance;
#[cfg(feature = "mem")]
pub mod mem;
#[cfg(feature = "testing")]
pub mod testing;

pub use clock::{Clock, ManualClock, SystemClock};
pub use command::{Command, CommandBus, Dispatch, Handle, Sent, WRITE_ID_KEY};
pub use consistency::{Consistency, ConsistencyToken, Sources, WaitError};
pub use deadline::{
    CommandDeadline, Deadline, DeadlineKey, DeadlineOwner, Elapsed, Outcome, RawDeadlineKey,
    stable_deadline_id,
};
pub use erasure::{CAPTURE_CONFLICT_MARKER, CAPTURE_CONFLICT_SQLSTATE, is_capture_conflict};
pub use error::{DeliveryError, EventHandlerError, FlowError, StepError};
pub use event_handler::{EventHandler, Typed, TypedEventHandler};
pub use idempotency::{
    AlreadyDone, DuplicateCommand, Executed, execute_command, is_already_done, is_duplicate_command,
};
pub use log::{Filter, LogEvent, LogPosition};
pub use messaging::Message;
pub use query::{
    After, ProjectedView, QueryError, QueryHandle, QueryHandler, ReadQuery, ViewHandler,
};
pub use retry::RetryPolicy;
pub use tx::FlowTx;
pub use worker::{TickLoop, TickOutcome, Worker, WorkerConfig};
pub use workflow::{
    AwaitSpec, Awaiting, Awaits, Next, Sleeps, Start, State, StepCtx, Ticked, Wake, Workflow,
    WorkflowStarter, WorkflowState,
};

#[cfg(feature = "mem")]
pub use mem::{MemEventStore, MemFlowStore};

#[cfg(feature = "macros")]
pub use cqrs_es_flow_derive::DomainEvent;
#[cfg(feature = "macros")]
pub use cqrs_es_flow_macros::{
    Command, Deadline, MessageRegistry, event_handler, inbox, outbox, workflow,
};

/// Everything an application usually needs.
pub mod prelude {
    pub use crate::Message;
    pub use crate::{
        AlreadyDone, AwaitSpec, Awaiting, Awaits, Command, Deadline, DeadlineKey, DeadlineOwner,
        Elapsed, EventHandler, EventHandlerError, Filter, FlowTx, Handle, LogEvent, Next, Outcome,
        Sleeps, Start, State, StepCtx, StepError, Ticked, TypedEventHandler, Wake, Worker,
        Workflow, WorkflowStarter, WorkflowState,
    };
    #[cfg(feature = "macros")]
    pub use crate::{MessageRegistry, inbox, outbox};
}

/// Support items for generated code. Not public API.
#[doc(hidden)]
pub mod __private {
    pub use crate::messaging::{
        OutboxTarget, assert_registered, assert_unambiguous_outputs, assert_unique_contracts,
        assert_unique_events, stage_mapped,
    };
    pub use cqrs_es;
    pub use serde;
    pub use serde_json;

    use crate::workflow::{State, Workflow};

    /// Implemented by every typestate step `T` of workflow `S` whose `State::Next` is `N`.
    /// `#[workflow]` asserts it for each variant to produce a readable error.
    #[diagnostic::on_unimplemented(
        message = "`{Self}` is a state of a `#[workflow]` but does not implement `State<{S}, Next = {N}>`",
        label = "needs `impl State<{S}> for {Self}` with `type Next = {N};`",
        note = "`{N}` is generated by `#[workflow]` from the transitions (`= A | B`) declared for this state"
    )]
    pub trait StepOf<S, N> {}

    impl<S: Workflow, T: State<S, Next = N>, N> StepOf<S, N> for T {}

    /// Compile-time assertion helper used by `#[workflow]`.
    pub fn assert_step_of<T: StepOf<S, N>, S, N>() {}
}
