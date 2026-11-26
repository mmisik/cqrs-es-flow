//! Receiver-side command deduplication: the contract between flow deliveries and event stores.
//!
//! Workflow steps and deadline deliveries are at-least-once, so a command can be sent twice.
//! cqrs-es hands the command metadata to the event store only *after* the aggregate has handled
//! the command, so the aggregate itself cannot see a duplicate. The store can, because it
//! commits events and metadata together. The contract:
//!
//! 1. The sender stamps the command with the deterministic metadata key
//!    [`COMMAND_ID_KEY`] (`flow.command_id`): [`StepCtx::command_metadata`](crate::StepCtx) and
//!    [`Elapsed::command_metadata`](crate::Elapsed) do.
//! 2. The event store records `(aggregate type, aggregate id, command id)` **atomically with the
//!    events** it commits for that command. A commit whose command id was already recorded by
//!    an earlier commit fails, and writes nothing.
//! 3. The failure is an [`AggregateError::UnexpectedError`] whose chain contains
//!    [`DuplicateCommand`], or (for stores that cannot carry a Rust type, such as a database
//!    trigger) whose message contains [`DUPLICATE_COMMAND_MARKER`]. [`is_duplicate_command`]
//!    recognises both.
//! 4. The sender treats a duplicate as success: the effect is already there.
//!
//! Only commands that carried the key *and produced events* are recorded. See the "Idempotency
//! contract" section of the README for what that does and does not cover.

use std::collections::HashMap;
use std::error::Error as StdError;

use cqrs_es::{Aggregate, AggregateError, CqrsFramework, EventStore};

use crate::deadline::COMMAND_ID_KEY;

/// Substring present in the message of every duplicate-command failure, whichever backend
/// raised it. Stable.
pub const DUPLICATE_COMMAND_MARKER: &str = "flow_duplicate_command";

/// SQLSTATE the Postgres capture trigger raises for a duplicate command. It is a custom code
/// (class `FL`), deliberately not `23505`, which postgres-es turns into a retryable
/// `AggregateConflict`.
pub const DUPLICATE_COMMAND_SQLSTATE: &str = "FLW01";

/// A command with this id was already committed for this aggregate instance, so the new commit
/// was refused and wrote nothing.
///
/// Event stores that deduplicate by `flow.command_id` raise it; build one with
/// [`new`](Self::new). Non-exhaustive: read the fields.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[error(
    "flow_duplicate_command: command {command_id} was already committed for {aggregate_type}/{aggregate_id}"
)]
pub struct DuplicateCommand {
    /// Aggregate type.
    pub aggregate_type: String,
    /// Aggregate instance id.
    pub aggregate_id: String,
    /// The repeated `flow.command_id`.
    pub command_id: String,
}

impl DuplicateCommand {
    /// The refusal of a repeated `command_id` on `aggregate_type` / `aggregate_id`.
    pub fn new(
        aggregate_type: impl Into<String>,
        aggregate_id: impl Into<String>,
        command_id: impl Into<String>,
    ) -> Self {
        Self {
            aggregate_type: aggregate_type.into(),
            aggregate_id: aggregate_id.into(),
            command_id: command_id.into(),
        }
    }
}

/// Whether `err` says the commit was refused because its command id was already committed
/// (see the [module docs](self) for the contract). Never true for domain rejections
/// ([`AggregateError::UserError`]), conflicts, or connection errors.
pub fn is_duplicate_command<E: StdError>(err: &AggregateError<E>) -> bool {
    match err {
        AggregateError::UnexpectedError(inner) => {
            let mut cur: Option<&(dyn StdError + 'static)> = Some(inner.as_ref());
            while let Some(e) = cur {
                if e.is::<DuplicateCommand>() || e.to_string().contains(DUPLICATE_COMMAND_MARKER) {
                    return true;
                }
                cur = e.source();
            }
            false
        }
        _ => false,
    }
}

/// What [`execute_command`] did.
///
/// Non-exhaustive: match it with a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Executed {
    /// The command ran (it may have produced no events).
    Applied,
    /// An earlier delivery of the same command id already committed; nothing was written.
    Duplicate,
}

/// Executes `command` on `aggregate_id` with `metadata` (which should carry
/// [`COMMAND_ID_KEY`]) and reports a duplicate as [`Executed::Duplicate`] instead of an error.
///
/// Every other error is returned unchanged.
pub async fn execute_command<A, ES>(
    cqrs: &CqrsFramework<A, ES>,
    aggregate_id: &str,
    command: A::Command,
    metadata: HashMap<String, String>,
) -> Result<Executed, AggregateError<A::Error>>
where
    A: Aggregate,
    ES: EventStore<A>,
{
    debug_assert!(
        metadata.contains_key(COMMAND_ID_KEY),
        "commands sent without `{COMMAND_ID_KEY}` cannot be deduplicated"
    );
    classify(
        cqrs.execute_with_metadata(aggregate_id, command, metadata)
            .await,
    )
}

/// The one mapping of a command stamped with `flow.command_id`: success is
/// [`Executed::Applied`], a duplicate commit is [`Executed::Duplicate`], any other error is
/// returned unchanged.
pub(crate) fn classify<E: StdError>(
    result: Result<(), AggregateError<E>>,
) -> Result<Executed, AggregateError<E>> {
    match result {
        Ok(()) => Ok(Executed::Applied),
        Err(e) if is_duplicate_command(&e) => Ok(Executed::Duplicate),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("domain")]
    struct Domain;

    #[derive(Debug, thiserror::Error)]
    #[error("wrapped: {0}")]
    struct Wrapper(#[source] Box<dyn StdError + Send + Sync>);

    fn dup() -> DuplicateCommand {
        DuplicateCommand {
            aggregate_type: "T".into(),
            aggregate_id: "a".into(),
            command_id: "c".into(),
        }
    }

    #[test]
    fn recognises_the_type_the_marker_and_wrapped_chains() {
        let e: AggregateError<Domain> = AggregateError::UnexpectedError(Box::new(dup()));
        assert!(is_duplicate_command(&e));
        let e: AggregateError<Domain> = AggregateError::UnexpectedError(
            "error returned from database: flow_duplicate_command: x".into(),
        );
        assert!(is_duplicate_command(&e));
        // A wrapper that hides the text but keeps the source chain.
        struct Opaque(DuplicateCommand);
        impl std::fmt::Debug for Opaque {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("Opaque")
            }
        }
        impl std::fmt::Display for Opaque {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("opaque")
            }
        }
        impl StdError for Opaque {
            fn source(&self) -> Option<&(dyn StdError + 'static)> {
                Some(&self.0)
            }
        }
        let e: AggregateError<Domain> = AggregateError::UnexpectedError(Box::new(Opaque(dup())));
        assert!(is_duplicate_command(&e));
        let _ = Wrapper(Box::new(dup()));
    }

    #[test]
    fn ignores_everything_else() {
        assert!(!is_duplicate_command(&AggregateError::UserError(Domain)));
        assert!(!is_duplicate_command::<Domain>(
            &AggregateError::AggregateConflict
        ));
        assert!(!is_duplicate_command::<Domain>(
            &AggregateError::UnexpectedError("boom".into())
        ));
        // A domain error is never inspected, even if its text mentions the marker.
        #[derive(Debug, thiserror::Error)]
        #[error("flow_duplicate_command")]
        struct Sneaky;
        assert!(!is_duplicate_command(&AggregateError::UserError(Sneaky)));
    }
}
