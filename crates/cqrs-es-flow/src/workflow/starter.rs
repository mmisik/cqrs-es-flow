use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::{StepCtx, Workflow};
use crate::error::EventHandlerError;
use crate::event_handler::EventHandler;
use crate::log::{Filter, LogEvent};
use crate::tx::FlowTx;

/// A new workflow instance to create.
///
/// Non-exhaustive: build one with [`new`](Self::new) or [`from_event`](Self::from_event) and the
/// setters.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Start<S> {
    /// Instance id. Starting twice with the same id is a no-op.
    pub id: Uuid,
    /// Initial state.
    pub state: S,
    /// When to run the first step; `None` means now.
    pub run_at: Option<DateTime<Utc>>,
    /// Correlation id.
    pub correlation_id: Option<String>,
    /// Parent instance for child workflows.
    pub parent_id: Option<Uuid>,
}

impl<S> Start<S> {
    /// Start with an explicit id.
    pub fn new(id: Uuid, state: S) -> Self {
        Self {
            id,
            state,
            run_at: None,
            correlation_id: None,
            parent_id: None,
        }
    }

    /// Start with a deterministic id derived from workflow `G` and the triggering event, carrying
    /// the event's `correlation_id` metadata if present.
    pub fn from_event<G: Workflow>(event: &LogEvent, state: S) -> Self {
        Self {
            id: StepCtx::instance_id_for(G::NAME, event),
            state,
            run_at: None,
            correlation_id: event.metadata_str("correlation_id").map(str::to_owned),
            parent_id: None,
        }
    }

    /// Delays the first step.
    pub fn at(mut self, run_at: DateTime<Utc>) -> Self {
        self.run_at = Some(run_at);
        self
    }

    /// Sets the correlation id.
    pub fn correlated(mut self, correlation_id: impl Into<String>) -> Self {
        self.correlation_id = Some(correlation_id.into());
        self
    }

    /// Makes the instance a child of `parent_id`.
    pub fn child_of(mut self, parent_id: Uuid) -> Self {
        self.parent_id = Some(parent_id);
        self
    }
}

/// Starts workflows from log events, inside the checkpoint transaction.
///
/// This replaces "spawn after the command returned" and the reconciler scans that patch it.
pub trait WorkflowStarter: Send + Sync + 'static {
    /// The workflow it starts.
    type Workflow: Workflow;

    /// Subscription name.
    const NAME: &'static str;

    /// Which events can start an instance.
    fn filter(&self) -> Filter;

    /// Decides whether `event` starts an instance. Use [`Start::from_event`] for idempotency.
    fn start(&self, event: &LogEvent) -> Option<Start<<Self::Workflow as Workflow>::State>>;
}

/// Runs a [`WorkflowStarter`] as a [`EventHandler`].
#[derive(Debug)]
pub struct StarterEventHandler<T>(pub T);

impl<T: WorkflowStarter> EventHandler for StarterEventHandler<T> {
    const NAME: &'static str = T::NAME;

    fn filter(&self) -> Filter {
        self.0.filter()
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        if let Some(start) = self.0.start(event) {
            tx.spawn::<T::Workflow>(start).await?;
        }
        Ok(())
    }
}
