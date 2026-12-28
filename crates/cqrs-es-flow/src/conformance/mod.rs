//! The backend-author kit: one store-agnostic conformance suite for [`FlowStore`] and the
//! event-store side of the idempotency contract.
//!
//! Every backend (`MemFlowStore`, `PgFlowStore`, yours) is tested by the same checks, so the SPI
//! contract in `docs/notes/runtime.md` has one executable statement instead of one
//! re-implementation per backend. Enable the `conformance` feature of `cqrs-es-flow` in your
//! dev-dependencies, implement [`Harness`] for a fresh-store fixture, and expand
//! [`conformance_tests!`](crate::conformance_tests) once.
//!
//! # What a harness provides
//!
//! * a fresh, empty store ([`Harness::store`]) - one harness value is one isolated backend;
//! * a [`ManualClock`] ([`Harness::clock`]) the store follows: every due time, lease and
//!   `retry_at` must be compared against the `now` the suite passes in, not the backend's own
//!   clock (Postgres: `PgFlowStoreOptions::use_worker_clock`);
//! * a command bus for the suite's [`Counter`] aggregate ([`Harness::commands`]) over the
//!   backend's real event store with its capture / log hook and command-id deduplication
//!   active (Mem: `MemFlowStore::event_store`; Postgres: `postgres_cqrs` after
//!   `install_capture`). The checks append events only through it, so "the log" is whatever the
//!   backend really produces;
//! * [`Harness::settle`]: wait until everything committed so far is readable through
//!   `read_batch` (Postgres only reads below the cluster-wide xmin horizon; Mem returns at
//!   once);
//! * optionally [`Harness::inject_ordering_violation`] for backends that can detect per-aggregate
//!   ordering violations.
//!
//! # Wiring it up
//!
//! ```ignore
//! use cqrs_es::CqrsFramework;
//! use cqrs_es_flow::conformance::{Commands, Counter, Harness};
//! use cqrs_es_flow::{ManualClock, MemFlowStore};
//!
//! struct MemHarness {
//!     store: MemFlowStore,
//!     clock: ManualClock,
//!     bus: std::sync::Arc<CqrsFramework<Counter, cqrs_es_flow::MemEventStore<Counter>>>,
//! }
//!
//! impl MemHarness {
//!     fn new() -> Self {
//!         let clock = ManualClock::default();
//!         let store = MemFlowStore::with_clock(clock.clone());
//!         let bus = std::sync::Arc::new(CqrsFramework::new(store.event_store::<Counter>(), vec![], ()));
//!         Self { store, clock, bus }
//!     }
//! }
//!
//! impl Harness for MemHarness {
//!     type Store = MemFlowStore;
//!     fn store(&self) -> &MemFlowStore { &self.store }
//!     fn clock(&self) -> &ManualClock { &self.clock }
//!     fn commands(&self) -> std::sync::Arc<dyn Commands> { self.bus.clone() }
//!     async fn settle(&self) {}
//! }
//!
//! // One #[tokio::test] per check, named after the scenario: `subscriptions::one_consumer_at_a_time`, ...
//! cqrs_es_flow::conformance_tests! {
//!     #[tokio::test]
//!     fn() => MemHarness::new()
//! }
//! ```
//!
//! The macro takes the test attributes, the parameter list of the generated test functions and
//! the expression that builds the harness (it may `.await`). For Postgres that is
//! `#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")] fn(pool: PgPool) => PgHarness::new(pool).await`.
//! A check that fails panics with a message naming what differed; the test's name is the
//! scenario.
//!
//! # Notes for backend authors
//!
//! * A backend may return an *idle* transaction from `begin_subscription` when nothing is
//!   readable (Postgres does, to avoid burning an xid); consumer exclusion is therefore only
//!   checked while events are readable.
//! * `record_subscription_failure` against a held checkpoint may answer `Stale` at once (Mem) or
//!   wait for the holder (Postgres); the checks only require `Stale` once the holder moved on.
//! * Dropping a subscription transaction must roll back, but may finish in the background: the
//!   checks call `rollback()` explicitly everywhere except in the one check about dropping.

#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::missing_panics_doc,
    clippy::similar_names
)]

pub mod messaging;

use std::future::Future;
use std::sync::Arc;

use crate::clock::ManualClock;
use crate::store::FlowStore;

mod fixture;
mod support;

pub mod commands;
pub mod deadlines;
pub mod hints;
pub mod operators;
pub mod positions;
pub mod queries;
pub mod subscriptions;
pub mod waits;
pub mod workflows;

pub use fixture::{Commands, Counter, CounterCommand, CounterError, CounterEvent};

/// What a backend implements so the checks can run against it. See the [module docs](self).
///
/// One value is one fresh, isolated backend (an empty store, an empty log, no leftovers from
/// other checks).
pub trait Harness: Send + Sync + 'static {
    /// The store under test.
    type Store: FlowStore + Clone;

    /// The store. It must compare due times, leases and `retry_at` with the `now` passed to its
    /// methods, i.e. follow [`clock`](Self::clock).
    fn store(&self) -> &Self::Store;

    /// The worker clock. The checks read "now" from it and may advance it.
    fn clock(&self) -> &ManualClock;

    /// Sends [`Counter`] commands (with metadata) through the backend's event store, with the
    /// backend's log capture and command-id deduplication active.
    fn commands(&self) -> Arc<dyn Commands>;

    /// Resolves once every event committed so far is readable through
    /// [`SubscriptionTx::read_batch`](crate::store::SubscriptionTx::read_batch).
    fn settle(&self) -> impl Future<Output = ()> + Send;

    /// For backends that can detect per-aggregate ordering violations: make the log contain, after
    /// the events committed so far (the "safe prefix"), an event of `aggregate_id` with sequence 2
    /// that sorts before its predecessor, sequence 1 (and which the backend's reader refuses to
    /// deliver). Return `true` if that was done. The default returns `false`: the backend cannot
    /// produce a violation, and the check passes trivially.
    fn inject_ordering_violation(&self, aggregate_id: &str) -> impl Future<Output = bool> + Send {
        let _ = aggregate_id;
        async { false }
    }
}

/// Expands to one test function per conformance check, grouped in modules named after the
/// area (`subscriptions::`, `workflows::`, `waits::`, `hints::`, `deadlines::`, `operators::`,
/// `positions::`, `commands::`, `queries::`), so a failure names its scenario. See the [module docs](crate::conformance).
///
/// ```ignore
/// cqrs_es_flow::conformance_tests! {
///     #[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
///     fn(pool: PgPool) => PgHarness::new(pool).await
/// }
/// ```
#[macro_export]
macro_rules! conformance_tests {
    ($(#[$attr:meta])+ fn($($arg:ident : $ty:ty),* $(,)?) => $harness:expr $(,)?) => {
        $crate::__conformance_suite! {
            [$(#[$attr])+] [$($arg : $ty),*] [$harness]
            subscriptions {
                begin_creates_the_checkpoint_at_start,
                one_consumer_at_a_time,
                checkpoints_are_per_subscription,
                read_batch_orders_and_limits_events,
                log_events_carry_identity_and_command_metadata,
                advance_and_commit_apply_the_writes_with_the_checkpoint,
                checkpoint_is_the_locked_one_until_commit,
                rollback_leaves_nothing,
                dropping_a_transaction_rolls_back,
                failure_recording_is_fenced_on_the_observed_checkpoint,
                failure_attempts_backoff_and_park,
                a_failure_on_a_subscription_that_never_began_creates_it,
                advance_and_commit_clear_the_failure_state,
                resume_unparks_and_resets_the_budget,
                a_failure_against_a_lock_holder_is_stale_once_it_moves_on,
                wait_for_log_resolves_when_events_arrive,
                wait_for_log_returns_by_max_when_idle,
                an_ordering_violation_delivers_the_safe_prefix_then_reports_it,
            }
            workflows {
                spawn_is_idempotent_by_id,
                spawn_records_lineage,
                claim_due_takes_due_items_oldest_first_up_to_the_limit,
                claim_due_takes_only_routed_items,
                an_expired_lease_is_reclaimed_and_the_stale_finish_is_fenced,
                an_expired_delivery_lease_is_reclaimed,
                a_claim_for_an_unknown_item_is_lost,
                finish_step_retry_keeps_the_transition,
                finish_step_advanced_now_and_timer,
                finish_step_completed_is_terminal,
                finish_step_failed_is_terminal,
                finish_step_wait_parks_the_instance,
            }
            waits {
                a_wait_is_woken_only_by_a_matching_event,
                an_empty_event_type_list_matches_any_event,
                a_wait_expiry_wakes_with_wait_expired_and_drops_the_wait,
                arming_a_wait_catches_up_events_logged_since_the_claim,
                arming_leaves_events_the_matcher_has_not_reached_to_the_matcher,
                a_retry_keeps_the_boundary,
                lease_recovery_keeps_the_boundary,
                an_event_from_before_the_first_claim_never_wakes_the_wait,
                a_lagging_matcher_does_not_wake_a_wait_with_an_old_event,
                a_new_transition_takes_a_fresh_boundary,
                an_expired_wait_starts_a_new_transition_with_a_fresh_boundary,
                operator_retry_keeps_the_boundary,
                an_operator_retry_of_a_failed_step_keeps_the_boundary,
                operator_restart_clears_the_boundary,
                operator_advance_clears_the_boundary,
            }
            hints {
                a_poll_reruns_the_same_step_after_the_interval_with_a_new_transition,
                a_poll_without_a_hint_runs_only_at_the_interval,
                a_matching_event_after_the_boundary_nudges,
                an_event_committed_before_the_boundary_does_not_nudge,
                arming_a_hint_catches_up_an_event_committed_since_the_boundary,
                arming_a_hint_leaves_events_the_matcher_has_not_reached_to_the_matcher,
                a_hint_from_a_previous_transition_does_not_nudge,
                leaving_the_state_drops_the_hint,
                an_unchanged_state_poll_bumps_polls_and_writes_no_history,
            }
            deadlines {
                scheduling_creates_generation_one_under_the_stable_id,
                reschedule_bumps_the_generation_and_a_stale_delivery_is_a_no_op,
                cancel_prevents_delivery_fences_the_worker_and_rearming_works,
                generations_continue_within_one_transaction,
                delivery_results_retry_reschedule_fail_and_deliver,
                a_rescheduled_deadline_delivery_gets_a_new_command_id,
            }
            operators {
                operator_retry_is_idempotent_recorded_and_fences_a_running_worker,
                operator_retry_on_a_waiting_instance_keeps_the_wait,
                operator_terminate_cancels_and_fences,
                operator_advance_moves_the_instance_and_fences,
                operator_restart_returns_to_the_initial_state,
                operator_advance_and_restart_start_a_new_command_id,
                operator_retry_keeps_the_command_id,
                operation_ids_are_idempotent_and_errors_do_not_consume_them,
                an_operation_id_spent_elsewhere_is_refused,
                history_is_newest_first_and_limited,
            }
            positions {
                none_for_an_unknown_aggregate,
                newest_event_of_the_aggregate,
                at_or_after_every_event_of_the_command,
                checkpoint_reaches_the_token,
                parked_coverage_is_target_specific,
                wait_on_a_parked_source_fails_fast,
                write_position_is_the_writes_own,
            }
            commands {
                a_repeated_command_id_is_a_recognised_duplicate_and_writes_nothing,
                dedupe_is_scoped_per_aggregate_instance,
                a_command_with_several_events_dedupes_as_one,
                commands_without_an_id_or_without_events_are_not_deduplicated,
                concurrent_duplicate_commits_commit_exactly_once,
            }
            queries {
                list_pages_newest_first_by_keyset_and_is_stable,
                list_filters_by_workflow_status_and_time,
                list_filters_compare_microsecond_instants,
                instance_view_reports_state_wake_kind_and_redacts_history,
                instance_summary_counts_by_status_per_workflow,
            }
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __conformance_suite {
    (
        $attrs:tt $args:tt [$harness:expr]
        $($group:ident { $($check:ident),* $(,)? })*
    ) => {
        $(
            mod $group {
                #[allow(unused_imports)]
                use super::*;
                $(
                    $crate::__conformance_test! { $attrs $args [$harness] $group $check }
                )*
            }
        )*
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __conformance_test {
    (
        [$(#[$attr:meta])+] [$($arg:ident : $ty:ty),*] [$harness:expr] $group:ident $check:ident
    ) => {
        $(#[$attr])+
        async fn $check($($arg : $ty),*) {
            let harness = $harness;
            $crate::conformance::$group::$check(&harness).await;
        }
    };
}
