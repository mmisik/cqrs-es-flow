use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::WakeMismatch;
use crate::log::LogEvent;

/// Why a step runs.
///
/// Non-exhaustive: later releases add reasons to wake a step. Match it with a `_` arm.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "event", rename_all = "snake_case")]
#[non_exhaustive]
#[allow(clippy::large_enum_variant)] // Keep the public Event(LogEvent) constructor allocation-free.
pub enum Wake {
    /// First step of a new instance.
    Started,
    /// The previous step returned [`Next::go`](super::Next::go).
    Continued,
    /// A timer (`Next::sleep`, `Next::until`, `Next::poll`) elapsed.
    Timer,
    /// A wake-up hint matched before the timer elapsed (see
    /// [`State::wake_on`](super::State::wake_on)). Carries no payload: the event is only a
    /// reason to run sooner, so the step looks at the current state, as it does on every round.
    Nudged,
    /// An awaited event arrived (upcasters already applied to the payload).
    Event(LogEvent),
    /// An await's `until` passed before the event arrived.
    WaitExpired,
}

impl Wake {
    /// A short name for logs, metrics and [`WakeMismatch`].
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Continued => "continued",
            Self::Timer => "timer",
            Self::Nudged => "nudged",
            Self::Event(_) => "event",
            Self::WaitExpired => "wait_expired",
        }
    }
}

/// Converts the worker's [`Wake`] into the wake type a typestate step declares.
///
/// The worker only ever delivers wakes that match what the previous step asked for (an
/// awaiting state gets an event or expiry, a running state gets started/continued/timer), so a
/// mismatch is a bug and fails the instance. An operator retry of a waiting instance re-arms the
/// wait instead of waking it.
pub trait FromWake: Sized {
    /// Converts, or reports the wake this type cannot receive.
    fn from_wake(wake: Wake) -> Result<Self, WakeMismatch>;
}

impl FromWake for Wake {
    fn from_wake(wake: Wake) -> Result<Self, WakeMismatch> {
        Ok(wake)
    }
}

/// The wake of a state that runs actively (not awaiting an event).
///
/// Non-exhaustive: later releases add reasons to wake a step. Match it with a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Ticked {
    /// First step of a new instance.
    Started,
    /// Reached via `Next::go`.
    Continued,
    /// A timer elapsed.
    Timer,
    /// A wake-up hint matched before the timer elapsed ([`State::wake_on`](super::State::wake_on)).
    Nudged,
}

impl FromWake for Ticked {
    fn from_wake(wake: Wake) -> Result<Self, WakeMismatch> {
        match wake {
            Wake::Started => Ok(Self::Started),
            Wake::Continued => Ok(Self::Continued),
            Wake::Timer => Ok(Self::Timer),
            Wake::Nudged => Ok(Self::Nudged),
            other => Err(WakeMismatch::new(other.kind())),
        }
    }
}

/// The wake of a state awaiting an event of type `E` (usually an aggregate's event enum).
///
/// Deliberately exhaustive: an await ends in exactly one of two ways, the event or the expiry,
/// and a step that awaits handles both. Match it without a `_` arm.
#[derive(Clone, Debug, PartialEq)]
pub enum Awaiting<E> {
    /// The awaited event, decoded.
    Event(E),
    /// The await's deadline passed first.
    Expired,
}

impl<E: DeserializeOwned> FromWake for Awaiting<E> {
    fn from_wake(wake: Wake) -> Result<Self, WakeMismatch> {
        match wake {
            Wake::Event(event) => serde_json::from_value(event.payload)
                .map(Self::Event)
                .map_err(|_| WakeMismatch::new("event (undecodable payload)")),
            Wake::WaitExpired => Ok(Self::Expired),
            other => Err(WakeMismatch::new(other.kind())),
        }
    }
}
