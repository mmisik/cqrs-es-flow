//! The due queue: claims and the items `claim_due` hands out.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{DeadlineRecord, WorkflowRecord};
use crate::workflow::Wake;

/// A claim on a due item.
///
/// Stamped by the backend's `claim_due`. Non-exhaustive: build one with [`new`](Self::new).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Claim {
    /// Instance or deadline id.
    pub id: Uuid,
    /// Fencing token stamped by `claim_due`.
    pub token: Uuid,
    /// Attempt being made, 1-based.
    pub attempt: u32,
}

impl Claim {
    /// A claim on `id` with fencing `token`, for the `attempt`-th attempt (1-based).
    pub fn new(id: Uuid, token: Uuid, attempt: u32) -> Self {
        Self { id, token, attempt }
    }
}

/// Which due items a [`FlowStore::claim_due`](super::FlowStore::claim_due) call may take.
///
/// A worker claims only workflows and deadline kinds it has registered, so an item it cannot
/// run stays in the queue, untouched, for a worker that can. Without this, a worker that does
/// not know a workflow yet (an older version during a rolling deploy) would claim it, fail to
/// route it and retry it later, and each such claim counts as an attempt: the upgraded worker
/// would find the retry budget spent and fail the instance before its step ever ran.
///
/// Every claim branch filters, including the lease-recovery branches (an item whose lease
/// expired is taken over only by a worker that can run it). Non-exhaustive: build one with
/// [`only`](Self::only) or [`any`](Self::any).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct DueRoutes {
    workflows: Option<Vec<String>>,
    deadline_kinds: Option<Vec<String>>,
}

impl DueRoutes {
    /// Only workflows named in `workflows` (their `Workflow::NAME`, as stored) and deadlines
    /// whose kind is in `deadline_kinds`. Empty lists claim nothing of that type.
    pub fn only<W, K>(
        workflows: impl IntoIterator<Item = W>,
        deadline_kinds: impl IntoIterator<Item = K>,
    ) -> Self
    where
        W: Into<String>,
        K: Into<String>,
    {
        let sorted = |names: Vec<String>| {
            let mut names = names;
            names.sort();
            names.dedup();
            names
        };
        Self {
            workflows: Some(sorted(workflows.into_iter().map(Into::into).collect())),
            deadline_kinds: Some(sorted(deadline_kinds.into_iter().map(Into::into).collect())),
        }
    }

    /// Every due item, whatever its workflow or kind. For tests and tools that inspect the
    /// queue; a worker never uses it.
    pub fn any() -> Self {
        Self {
            workflows: None,
            deadline_kinds: None,
        }
    }

    /// The workflow names that may be claimed, sorted; `None` means any.
    pub fn workflows(&self) -> Option<&[String]> {
        self.workflows.as_deref()
    }

    /// The deadline kinds that may be claimed, sorted; `None` means any.
    pub fn deadline_kinds(&self) -> Option<&[String]> {
        self.deadline_kinds.as_deref()
    }

    /// Whether an instance of workflow `name` may be claimed.
    pub fn takes_workflow(&self, name: &str) -> bool {
        self.workflows
            .as_ref()
            .is_none_or(|names| names.binary_search_by(|n| n.as_str().cmp(name)).is_ok())
    }

    /// Whether a deadline of `kind` may be claimed.
    pub fn takes_deadline(&self, kind: &str) -> bool {
        self.deadline_kinds
            .as_ref()
            .is_none_or(|kinds| kinds.binary_search_by(|k| k.as_str().cmp(kind)).is_ok())
    }
}

/// Something the worker has to run now.
///
/// Returned by [`FlowStore::claim_due`](super::FlowStore::claim_due); build items with
/// [`DueItem::workflow`] and [`DueItem::deadline`]. Non-exhaustive: match it with a `_` arm.
#[allow(clippy::large_enum_variant)] // short-lived, claimed in small batches
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum DueItem {
    /// A workflow step.
    #[non_exhaustive]
    Workflow {
        /// The claim.
        claim: Claim,
        /// The instance.
        record: WorkflowRecord,
        /// Why it runs.
        wake: Wake,
    },
    /// A deadline delivery.
    #[non_exhaustive]
    Deadline {
        /// The claim.
        claim: Claim,
        /// The deadline.
        record: DeadlineRecord,
    },
}

impl DueItem {
    /// A workflow step to run: `record` claimed with `claim`, woken with `wake`.
    pub fn workflow(claim: Claim, record: WorkflowRecord, wake: Wake) -> Self {
        Self::Workflow {
            claim,
            record,
            wake,
        }
    }

    /// A deadline delivery: `record` claimed with `claim`.
    pub fn deadline(claim: Claim, record: DeadlineRecord) -> Self {
        Self::Deadline { claim, record }
    }
}
