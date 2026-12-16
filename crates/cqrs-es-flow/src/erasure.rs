//! Erasing an aggregate and writing its id again: the contract between an erasure workflow and
//! the event store's second copy.
//!
//! An event store built on flow keeps a second, permanent copy of every event's payload and
//! metadata (Postgres: the `flow_log` table the capture trigger writes). Deleting an aggregate's
//! events does not delete that copy, so an erasure ("right to be forgotten" and the like) has to
//! remove both: the events, and the copy through the store's forget hook (Postgres:
//! `flow_forget_aggregate` / `postgres_es_flow::forget_aggregate`), in one transaction if
//! possible.
//!
//! If the events are deleted but the copy is not, the aggregate's id is not writable any more:
//! the first new event of the re-created aggregate collides with the stale copy's key, and the
//! capture trigger refuses the commit with SQLSTATE [`CAPTURE_CONFLICT_SQLSTATE`] and the stable
//! message marker [`CAPTURE_CONFLICT_MARKER`]. The refusal is deliberate and the trigger does
//! not erase the stale rows itself: at that moment they are the last copy of the erased events,
//! and dropping them silently would be data destruction, not erasure. The stale copy must be
//! erased explicitly (`flow_forget_aggregate`), after which the id is writable again.
//!
//! The SQLSTATE is a custom code, deliberately not `23505`: an event-store driver turns `23505`
//! into a retryable aggregate conflict (`AggregateError::AggregateConflict`), and a caller
//! would retry a conflict forever — the stale copy never goes away on its own. postgres-es
//! surfaces the refusal as [`AggregateError::UnexpectedError`], which loses the SQLSTATE; the
//! message carries the marker, and [`is_capture_conflict`] walks the error chain for it. Unlike
//! [`crate::idempotency::DuplicateCommand`] there is no typed error: the trigger is the only
//! producer, and no store-side Rust type can carry it.
//!
//! # The remedy
//!
//! An erasure workflow that receives [`is_capture_conflict`] from a send erased the aggregate's
//! events without forgetting its copy (or another writer did). The fix is the erasure, not the
//! retry: call the forget hook for the aggregate named in the error, then send again.
//!
//! In **event-only** Postgres SQL (no snapshots, or offline with snapshot writers and rebuilders
//! stopped):
//!
//! ```sql
//! -- If snapshots are enabled offline while writers/rebuilders are quiesced:
//! -- DELETE FROM aggregate_snapshots WHERE aggregate_type = $1 AND aggregate_id = $2;
//! DELETE FROM events WHERE aggregate_type = $1 AND aggregate_id = $2;
//! SELECT flow_forget_aggregate($1, $2);
//! ```
//!
//! In **concurrent snapshot-enabled** deployments, standalone SQL `DELETE FROM aggregate_snapshots`
//! is **unsafe** because it omits the per-stream advisory lock (allowing a concurrent
//! `force_replace_snapshot` or append on a below-threshold stream to insert erased state before
//! `DELETE FROM events` runs). Instead, run the erasure from Rust inside a `READ COMMITTED`
//! transaction using `postgres_es_flow::snapshot::discard_snapshot_in_transaction` (or
//! `lock_snapshot_stream_in_transaction` plus `DELETE`) **before** `DELETE FROM events` and
//! `postgres_es_flow::forget_aggregate` / `postgres_es_flow::erase_aggregate` on `&mut *tx`.
//! Omitting `aggregate_snapshots` cleanup or the stream lock leaves stale cached state that can be
//! resurrected if the aggregate ID is recreated later and loaded through a snapshot store. The forget hook erases the aggregate's rows in
//! **every** flow table (`flow_log`, `flow_waits`,
//! `flow_commands`, its `flow_deadlines` and their history) — `postgres_es_flow::erase_aggregate`
//! is the same erasure with a per-table report — and `postgres_es_flow::erase_instance` erases
//! the workflow instances that carried the subject's data separately.

use std::error::Error as StdError;

use cqrs_es::AggregateError;

/// SQLSTATE the Postgres capture trigger raises when an aggregate's events were deleted while
/// its `flow_log` copy stayed. A custom code (class `FL`), deliberately not `23505`, which
/// postgres-es turns into a retryable `AggregateConflict`. Stable.
pub const CAPTURE_CONFLICT_SQLSTATE: &str = "FLW02";

/// Substring at the start of the message of every capture-conflict refusal (see the [module
/// docs](self)).
pub const CAPTURE_CONFLICT_MARKER: &str = "flow_capture_conflict";

/// Whether `err` says the commit was refused because the aggregate's events were deleted while
/// the store's second copy (`flow_log`) still held them — the [capture conflict](self).
///
/// True when the error is an [`AggregateError::UnexpectedError`] whose source chain carries the
/// [`CAPTURE_CONFLICT_MARKER`] in its message (the shape postgres-es returns for SQLSTATE
/// [`CAPTURE_CONFLICT_SQLSTATE`]). Never true for domain rejections
/// ([`AggregateError::UserError`]), conflicts, or connection errors — and never for a domain
/// error whose text happens to contain the marker.
pub fn is_capture_conflict<E: StdError>(err: &AggregateError<E>) -> bool {
    let AggregateError::UnexpectedError(inner) = err else {
        return false;
    };
    let mut cur: Option<&(dyn StdError + 'static)> = Some(inner.as_ref());
    while let Some(e) = cur {
        if e.to_string().contains(CAPTURE_CONFLICT_MARKER) {
            return true;
        }
        cur = e.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("domain")]
    struct Domain;

    /// The message postgres-es 0.5 renders for the trigger's FLW02 refusal.
    fn refusal(aggregate_id: &str) -> AggregateError<Domain> {
        AggregateError::UnexpectedError(Box::new(std::io::Error::other(format!(
            "error returned from database: flow_capture_conflict: Note/{aggregate_id} sequence 1 \
             is already in flow_log; the aggregate's events were deleted without forgetting it"
        ))))
    }

    #[test]
    fn recognises_the_trigger_refusal() {
        let e = refusal("gone");
        assert!(is_capture_conflict(&e));
        // SQLSTATE and marker agree (what the trigger raises is what the message says).
        assert_eq!(CAPTURE_CONFLICT_SQLSTATE, "FLW02");
    }

    #[test]
    fn recognises_a_marker_deeper_in_the_chain() {
        #[derive(Debug, thiserror::Error)]
        #[error("wrapped")]
        struct Wrapper(#[source] Box<dyn StdError + Send + Sync>);

        let e: AggregateError<Domain> =
            AggregateError::UnexpectedError(Box::new(Wrapper(Box::new(refusal("gone")))));
        assert!(is_capture_conflict(&e));
    }

    #[test]
    fn ignores_everything_else() {
        // The same shape of infrastructure error, without the marker.
        let e: AggregateError<Domain> =
            AggregateError::UnexpectedError(Box::new(std::io::Error::other(
                "error returned from database: some other refusal of Note/gone sequence 1",
            )));
        assert!(!is_capture_conflict(&e));
        assert!(!is_capture_conflict(
            &AggregateError::<Domain>::AggregateConflict
        ));
        assert!(!is_capture_conflict(&AggregateError::UserError(Domain)));
        // A domain rejection is never inspected, even if its text mentions the marker.
        #[derive(Debug, thiserror::Error)]
        #[error("flow_capture_conflict")]
        struct Sneaky;
        assert!(!is_capture_conflict(&AggregateError::UserError(Sneaky)));
    }
}
