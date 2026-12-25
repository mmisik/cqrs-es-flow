use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es::Aggregate;
use serde::{Deserialize, Serialize};

/// One durable command between fixed owners. The store supplies the message
/// ID from the workflow instance and transition (StepCtx::command_id).
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteCommand {
    /// Scoped aggregate ID on the workflow's home primary.
    pub source: String,
    /// Scoped aggregate ID on the receiving primary.
    pub target: String,
    /// Versioned command name agreed by sender and receiver.
    pub kind: String,
    /// Application data. Keep secrets out of retained messages.
    pub payload: serde_json::Value,
    /// Last admission time at the receiver. None for indefinite recovery work.
    pub expires_at: Option<DateTime<Utc>>,
    /// Earlier message this command compensates, if any.
    pub cause: Option<uuid::Uuid>,
}

impl std::fmt::Debug for RemoteCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteCommand")
            .field("expires_at", &self.expires_at)
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

/// Marker: a state that may be entered with a timer (`Next::sleep`, `Next::until`, `Next::poll`).
///
/// A polling state is entered by its own timer, so it carries this marker too: `Next::poll`
/// needs no marker of its own. What `poll` adds is only "the target is the state itself", and
/// the generated `Next` enum already enforces which states a state may move to, itself included.
pub trait Sleeps {}

/// Marker: a state that may be entered awaiting an event (`Next::await_event`).
pub trait Awaits {}

/// What a step decided. Build it with the constructors; the marker bounds on
/// [`sleep`](Self::sleep), [`until`](Self::until), [`poll`](Self::poll) and
/// [`await_event`](Self::await_event) make "wait" transitions compile only into states that
/// declare them.
#[derive(Clone, Debug, PartialEq)]
#[must_use]
pub struct Next<T> {
    transition: Transition<T>,
}

/// The decision inside a [`Next`].
///
/// Non-exhaustive, and so are the variants that wait: later releases add decisions and options
/// to the timer and await variants. Match it with a `_` arm and those variants with `..`, for
/// example `Transition::Sleep { state, delay, .. }`. Build decisions with [`Next`]'s constructors.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Transition<T> {
    /// Persist the new state and run it right away.
    Go(T),
    /// Persist and run after a delay. [`Next::poll`] is this variant with the current state as
    /// the target.
    #[non_exhaustive]
    Sleep {
        /// The sleeping state.
        state: T,
        /// How long to sleep.
        delay: Duration,
        /// An explicit wake-up hint for this sleep. `None`: the worker asks the target state
        /// ([`WorkflowState::wake_on`](super::WorkflowState::wake_on)).
        wake_on: Option<AwaitSpec>,
    },
    /// Persist and run at a time.
    #[non_exhaustive]
    Until {
        /// The sleeping state.
        state: T,
        /// When it runs.
        at: DateTime<Utc>,
        /// An explicit wake-up hint, as for `Sleep`.
        wake_on: Option<AwaitSpec>,
    },
    /// Persist and run when a matching event is committed, or when `until` passes.
    #[non_exhaustive]
    Await {
        /// The waiting state.
        state: T,
        /// What to wait for.
        on: AwaitSpec,
        /// Optional expiry; the step then receives `WaitExpired`.
        until: Option<DateTime<Utc>>,
    },
    /// Commit an outgoing command and schedule a reply check.
    #[non_exhaustive]
    Remote {
        /// State holding the expected message ID.
        state: T,
        /// Intent to persist.
        command: Box<RemoteCommand>,
        /// First time to poll for the outcome.
        check_at: DateTime<Utc>,
    },
    /// The instance completed.
    Done,
    /// The instance failed (terminal; an operator may retry or advance it).
    Fail(String),
}

impl<T> Next<T> {
    /// Move to `state` and run it now.
    pub fn go(state: impl Into<T>) -> Self {
        Self {
            transition: Transition::Go(state.into()),
        }
    }

    /// Move to `state` and run it after `delay`.
    pub fn sleep<S: Into<T> + Sleeps>(state: S, delay: Duration) -> Self {
        Self {
            transition: Transition::Sleep {
                state: state.into(),
                delay,
                wake_on: None,
            },
        }
    }

    /// Move to `state` and run it at `at`.
    pub fn until<S: Into<T> + Sleeps>(state: S, at: DateTime<Utc>) -> Self {
        Self {
            transition: Transition::Until {
                state: state.into(),
                at,
                wake_on: None,
            },
        }
    }

    /// Run the same state again after `every`: **the default way to wait for something someone
    /// else produces.** The step checks the current state first and either moves on or returns
    /// `Next::poll(self, every)`; [`State::wake_on`](super::State::wake_on) can name an event
    /// that makes the next round run sooner. A missed event then costs at most `every`.
    ///
    /// Pass the state itself (`self`, or `Self { .. }` with updated fields). It is a
    /// self-transition: persisted like a [`sleep`](Self::sleep) (the worker stores the run time),
    /// counted as a new logical transition (`transitions` + 1, so commands sent in the next round
    /// get new command ids) and allowed only if the workflow lets the state move to itself: list
    /// the state among its own targets (`AwaitPayment(AwaitPayment) = AwaitPayment | Confirm`),
    /// otherwise this does not compile. The state is `Sleeps` because its own timer enters it.
    ///
    /// A round that returns to the same step with an unchanged state writes no history; the
    /// instance's `polls` counter counts those rounds instead.
    pub fn poll<S: Into<T> + Sleeps>(state: S, every: Duration) -> Self {
        Self::sleep(state, every)
    }

    /// Sets the wake-up hint of a [`sleep`](Self::sleep), [`until`](Self::until) or
    /// [`poll`](Self::poll), overriding the target state's
    /// [`State::wake_on`](super::State::wake_on). Other decisions are returned unchanged.
    pub fn with_wake_on(mut self, hint: Option<AwaitSpec>) -> Self {
        if let Transition::Sleep { wake_on, .. } | Transition::Until { wake_on, .. } =
            &mut self.transition
        {
            *wake_on = hint;
        }
        self
    }

    /// Move to `state` and run it when `on` matches a committed event (or at `until`).
    ///
    /// **Use it only for an event your own step causes**, such as the reply to a command the step
    /// sent: that event cannot precede the step. A wait only sees events committed after the
    /// step that arms it started its first attempt, so for an event that others produce (a payment
    /// captured by a webhook, which may even happen before the workflow exists) it would miss
    /// the event and time out. For those, check the current state and [`poll`](Self::poll), with
    /// [`State::wake_on`](super::State::wake_on) as the hint.
    pub fn await_event<S: Into<T> + Awaits>(
        state: S,
        on: AwaitSpec,
        until: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            transition: Transition::Await {
                state: state.into(),
                on,
                until,
            },
        }
    }

    /// Save a remote command atomically with the transition to a timer.
    /// Keep ctx.command_id() in the next state for reply correlation.
    /// Requires a store with durable messaging enabled.
    pub fn remote<S: Into<T> + Sleeps>(
        state: S,
        command: RemoteCommand,
        check_at: DateTime<Utc>,
    ) -> Self {
        Self {
            transition: Transition::Remote {
                state: state.into(),
                command: Box::new(command),
                check_at,
            },
        }
    }

    /// Complete the instance.
    pub fn done() -> Self {
        Self {
            transition: Transition::Done,
        }
    }

    /// Fail the instance.
    pub fn fail(reason: impl Into<String>) -> Self {
        Self {
            transition: Transition::Fail(reason.into()),
        }
    }

    /// The decision.
    pub fn transition(&self) -> &Transition<T> {
        &self.transition
    }

    /// Consumes into the decision.
    pub fn into_transition(self) -> Transition<T> {
        self.transition
    }

    /// Maps the target state (used to lift a typestate's targets into the workflow's state enum).
    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Next<U> {
        let transition = match self.transition {
            Transition::Go(s) => Transition::Go(f(s)),
            Transition::Sleep {
                state,
                delay,
                wake_on,
            } => Transition::Sleep {
                state: f(state),
                delay,
                wake_on,
            },
            Transition::Until { state, at, wake_on } => Transition::Until {
                state: f(state),
                at,
                wake_on,
            },
            Transition::Await { state, on, until } => Transition::Await {
                state: f(state),
                on,
                until,
            },
            Transition::Remote {
                state,
                command,
                check_at,
            } => Transition::Remote {
                state: f(state),
                command,
                check_at,
            },
            Transition::Done => Transition::Done,
            Transition::Fail(r) => Transition::Fail(r),
        };
        Next { transition }
    }

    /// The target state, if the decision has one.
    pub fn state(&self) -> Option<&T> {
        match &self.transition {
            Transition::Go(s) => Some(s),
            Transition::Sleep { state, .. }
            | Transition::Until { state, .. }
            | Transition::Remote { state, .. }
            | Transition::Await { state, .. } => Some(state),
            Transition::Done | Transition::Fail(_) => None,
        }
    }
}

/// What an awaiting state waits for: events of given types on one aggregate instance.
///
/// Non-exhaustive: build one with [`on`](Self::on) (typed) or [`new`](Self::new) (by name) and
/// [`events`](Self::events).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AwaitSpec {
    /// Aggregate type.
    pub aggregate_type: String,
    /// Aggregate id.
    pub aggregate_id: String,
    /// Event types; empty means any event of that aggregate.
    pub event_types: Vec<String>,
}

impl AwaitSpec {
    /// Wait on aggregates of type `aggregate_type` with id `aggregate_id`, for any event type.
    pub fn new(aggregate_type: impl Into<String>, aggregate_id: impl Into<String>) -> Self {
        Self {
            aggregate_type: aggregate_type.into(),
            aggregate_id: aggregate_id.into(),
            event_types: Vec::new(),
        }
    }

    /// Wait on aggregate `A` with id `aggregate_id`.
    pub fn on<A: Aggregate>(aggregate_id: impl Into<String>) -> Self {
        Self::new(A::TYPE, aggregate_id)
    }

    /// Only these event types.
    pub fn events<I, S>(mut self, event_types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.event_types
            .extend(event_types.into_iter().map(Into::into));
        self
    }
}
