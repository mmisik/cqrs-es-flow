//! Deadlines: stored records and delivery results.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::deadline::{Outcome, RawDeadlineKey};

/// Lifecycle of a deadline.
///
/// Non-exhaustive: match it with a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DeadlineStatus {
    /// Waiting for `due_at`.
    Scheduled,
    /// Claimed by a worker.
    Delivering,
    /// The owner applied it or found it stale.
    Delivered,
    /// Cancelled before delivery.
    Cancelled,
    /// Fatal delivery error or exhausted retries.
    Failed,
}

impl DeadlineStatus {
    /// Storage name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Delivering => "delivering",
            Self::Delivered => "delivered",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }

    /// Parses a storage name.
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "scheduled" => Self::Scheduled,
            "delivering" => Self::Delivering,
            "delivered" => Self::Delivered,
            "cancelled" => Self::Cancelled,
            "failed" => Self::Failed,
            _ => return None,
        })
    }
}

/// A stored deadline.
///
/// Non-exhaustive: a backend builds one with [`new`](Self::new) and the `with_*` setters.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DeadlineRecord {
    /// Stable id.
    pub id: Uuid,
    /// Key.
    pub key: RawDeadlineKey,
    /// Current generation.
    pub generation: u64,
    /// Delivery round within the generation: 0 after (re)scheduling, +1 each time the owner
    /// answers [`Outcome::Reschedule`]. Part of the command id, see [`Elapsed::command_id`].
    ///
    /// [`Elapsed::command_id`]: crate::deadline::Elapsed::command_id
    pub round: u32,
    /// When it is due.
    pub due_at: DateTime<Utc>,
    /// Payload.
    pub payload: Value,
    /// Status.
    pub status: DeadlineStatus,
    /// Delivery attempts of the current generation.
    pub attempts: u32,
    /// Last error.
    pub last_error: Option<String>,
}

impl DeadlineRecord {
    /// A freshly scheduled deadline: `id` is the key's [`stable id`](RawDeadlineKey::stable_id),
    /// round 0, status [`Scheduled`](DeadlineStatus::Scheduled), no attempts, no error.
    pub fn new(
        id: Uuid,
        key: RawDeadlineKey,
        generation: u64,
        due_at: DateTime<Utc>,
        payload: Value,
    ) -> Self {
        Self {
            id,
            key,
            generation,
            round: 0,
            due_at,
            payload,
            status: DeadlineStatus::Scheduled,
            attempts: 0,
            last_error: None,
        }
    }

    /// Sets [`round`](Self::round).
    pub fn with_round(mut self, round: u32) -> Self {
        self.round = round;
        self
    }

    /// Sets [`status`](Self::status).
    pub fn with_status(mut self, status: DeadlineStatus) -> Self {
        self.status = status;
        self
    }

    /// Sets [`attempts`](Self::attempts).
    pub fn with_attempts(mut self, attempts: u32) -> Self {
        self.attempts = attempts;
        self
    }

    /// Sets [`last_error`](Self::last_error).
    pub fn with_last_error(mut self, last_error: Option<String>) -> Self {
        self.last_error = last_error;
        self
    }
}

/// Result of a deadline delivery, as the store records it.
///
/// Built by the worker; a backend matches it. Non-exhaustive, as are its struct variants: match
/// it with a `_` arm and the variants with `..`. Tests of a backend build the variants with
/// [`delivered`](Self::delivered), [`rescheduled`](Self::rescheduled),
/// [`retry`](Self::retry) and [`failed`](Self::failed).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum DeliveryRecord {
    /// The owner returned `Applied` or `Stale`.
    #[non_exhaustive]
    Delivered {
        /// Generation that was delivered.
        generation: u64,
        /// What the owner said.
        outcome: DeliveredOutcome,
    },
    /// The owner asked for a later delivery (same generation, next round).
    #[non_exhaustive]
    Rescheduled {
        /// Generation that was delivered.
        generation: u64,
        /// New due time.
        due_at: DateTime<Utc>,
    },
    /// Transient error; deliver again at `run_at`.
    #[non_exhaustive]
    Retry {
        /// Generation that was delivered.
        generation: u64,
        /// Cause.
        error: String,
        /// When.
        run_at: DateTime<Utc>,
    },
    /// Fatal error or exhausted retries.
    #[non_exhaustive]
    Failed {
        /// Generation that was delivered.
        generation: u64,
        /// Cause.
        error: String,
    },
}

impl DeliveryRecord {
    /// [`Delivered`](Self::Delivered): the owner answered `outcome` for `generation`.
    pub fn delivered(generation: u64, outcome: DeliveredOutcome) -> Self {
        Self::Delivered {
            generation,
            outcome,
        }
    }

    /// [`Rescheduled`](Self::Rescheduled) to `due_at`.
    pub fn rescheduled(generation: u64, due_at: DateTime<Utc>) -> Self {
        Self::Rescheduled { generation, due_at }
    }

    /// [`Retry`](Self::Retry) at `run_at` after `error`.
    pub fn retry(generation: u64, error: impl Into<String>, run_at: DateTime<Utc>) -> Self {
        Self::Retry {
            generation,
            error: error.into(),
            run_at,
        }
    }

    /// [`Failed`](Self::Failed) with `error`.
    pub fn failed(generation: u64, error: impl Into<String>) -> Self {
        Self::Failed {
            generation,
            error: error.into(),
        }
    }
}

/// The final outcomes of [`Outcome`].
///
/// Non-exhaustive, like [`Outcome`]: match it with a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DeliveredOutcome {
    /// Applied.
    Applied,
    /// Stale.
    Stale,
}

impl DeliveredOutcome {
    /// From an owner [`Outcome`]; `None` for a reschedule.
    pub fn from_outcome(outcome: Outcome) -> Option<Self> {
        match outcome {
            Outcome::Applied => Some(Self::Applied),
            Outcome::Stale => Some(Self::Stale),
            Outcome::Reschedule(_) => None,
        }
    }
}
