//! # checkout: an end-to-end example for cqrs-es-flow
//!
//! A shop takes orders. When an order is placed:
//!
//! 1. a **workflow** ([`workflow`]) reserves stock, waits for the payment for a limited time,
//!    then confirms the order, or cancels it as the compensating step;
//! 2. an **event handler** ([`projection`], Postgres only) keeps an `order_summary` read model,
//!    written in the same transaction that advances its checkpoint;
//! 3. a **deadline** ([`deadline`]) expires any order that is still open after a day.
//!
//! The aggregates ([`domain`]) are plain cqrs-es 0.5 with stock `postgres-es`. Everything else
//! reads the event log that [`postgres_es_flow`] fills from a trigger on the events table, so no
//! reaction depends on the command's process surviving the commit.
//!
//! | Module | What it shows |
//! |---|---|
//! | [`domain`] | Two aggregates, nothing flow-specific |
//! | [`workflow`] | `#[workflow]`, typestate steps, await with a timeout, compensation, `WorkflowTest` |
//! | [`projection`] | `#[event_handler]` and `FlowTx::backend::<PgTx>()` |
//! | [`deadline`] | `#[derive(Deadline)]`, scheduling in a handler, `CommandDeadline` |
//! | [`app`] | Registering everything on a [`Worker`](cqrs_es_flow::Worker) |
//! | [`pg`] | `migrate`, `install_capture`, running on Postgres |
//! | [`mem`] | `MemFlowStore` and `ManualClock`: deterministic tests |
//!
//! Run it with `cargo run -p checkout` (Postgres, see the README) or
//! `cargo run -p checkout -- --mem` (no database).

pub mod app;
pub mod deadline;
pub mod domain;
pub mod mem;
pub mod pg;
pub mod projection;
pub mod split;
pub mod workflow;

// The READMEs that need the whole workspace (macros, backend, application code) are compiled as
// doctests here, in the one crate that depends on all of it, so their snippets cannot rot.
// (The `cqrs-es-flow` and `postgres-es-flow` READMEs are compiled by their own crates.)

/// The repository README.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct RootReadme;

/// The `cqrs-es-flow-macros` README.
#[cfg(doctest)]
#[doc = include_str!("../../../crates/cqrs-es-flow-macros/README.md")]
struct MacrosReadme;
