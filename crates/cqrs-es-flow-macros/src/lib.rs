//! Procedural macros for cqrs-es-flow. Use them through `cqrs_es_flow::{workflow, event_handler, Deadline}`.
//!
//! The macros are only sugar: everything they generate is a public trait you can implement by
//! hand (`Workflow`, `WorkflowState`, `State`, `TypedEventHandler`, `Deadline`). The generated code refers
//! to `::cqrs_es_flow::..` only, so users need no direct dependency on `serde`, `serde_json`
//! or `cqrs-es` for it.
//!
//! # About the examples in these docs
//!
//! The code blocks here are marked `ignore` because a proc-macro crate cannot use its own macros
//! in doctests without depending on `cqrs-es-flow`, which depends on it. Complete, compiled
//! versions are in the crate README (compiled as doctests by `examples/checkout`),
//! `crates/cqrs-es-flow/tests/macros.rs` and the `checkout` example.

mod check;
mod command;
mod deadline;
mod event_handler;
mod messaging;
mod workflow;
mod workflow_model;

use proc_macro::TokenStream;
use syn::{DeriveInput, parse_macro_input};

/// Implement the messaging contract with `#[message(kind = "Placed", route = "orders.placed", version = 1)]`.
/// Optional `validate = path` calls a `fn(&Self) -> bool`. Derive serde traits separately.
#[proc_macro_derive(Message, attributes(message))]
pub fn derive_message(input: TokenStream) -> TokenStream {
    messaging::message(parse_macro_input!(input as DeriveInput))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Derive a registry for an enum with one message per tuple variant. Use
/// `Enum::REGISTRY` to validate and `Enum::decode(&envelope)` for typed dispatch.
#[proc_macro_derive(MessageRegistry)]
pub fn derive_message_registry(input: TokenStream) -> TokenStream {
    messaging::registry(parse_macro_input!(input as DeriveInput))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Generate a checkpointed event handler from async `#[publish]` methods.
/// Supply `subscription` and `source`, optionally `aggregate` and `registry`. Each published
/// type must be listed in the registry. `malformed = record` records and skips an event that
/// can never be mapped, where the default `malformed = park` stops the subscription.
#[proc_macro_attribute]
pub fn outbox(args: TokenStream, item: TokenStream) -> TokenStream {
    messaging::outbox(args.into(), parse_macro_input!(item as syn::ItemImpl))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Generate an inbox handler from async `#[consume]` methods and expose the
/// `consumer = "..."` argument as the handler's `CONSUMER` constant.
#[proc_macro_attribute]
pub fn inbox(args: TokenStream, item: TokenStream) -> TokenStream {
    messaging::inbox(args.into(), parse_macro_input!(item as syn::ItemImpl))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Typestate workflow definition, written as an enum with transition syntax.
///
/// ```ignore
/// #[workflow(name = "checkout", workflow = CheckoutWorkflow)]
/// pub enum Checkout {
///     #[start]
///     Gate(Gate) = AwaitPayment | Retrying | CompensateUnpaid,
///     #[awaits(Payment: Captured | Failed)]
///     AwaitPayment(AwaitPayment) = Renamed | CompensateUnpaid,
///     #[sleeps]
///     #[wakes_on(Payment: Captured, id = self.order_id.clone())]
///     Retrying(Retrying) = Retrying | AwaitPayment, // lists itself: it can `Next::poll(self, ..)`
///     Confirm(Confirm),
///     #[compensating]
///     CompensateUnpaid(CompensateUnpaid) = Failed,
///     #[compensating]
///     Failed(Failed),
///     #[workflow(tag = "OldName")]
///     Renamed(Renamed) = Confirm,
/// }
/// ```
///
/// # Arguments
///
/// * `name = "checkout"`: the stored workflow name (required).
/// * `workflow = CheckoutWorkflow`: the type that gets `impl Workflow` (required; you define it, it holds
///   the workflow's services).
/// * `retry = path::to::fn`: optional `fn(&CheckoutWorkflow) -> RetryPolicy` used as `Workflow::retry`.
/// * `module = name`: optional name of the generated module (default: the enum name in
///   snake case, `checkout`).
///
/// # Variants
///
/// `Name(Type)` wraps a state struct you define; `Name { field: Ty, .. }` (or just `Name`)
/// defines it inline, as `pub struct` inside the generated module with `Debug`, `Clone`,
/// `Serialize` and `Deserialize`, re-exported next to the enum. Fields marked `#[sensitive]`
/// are redacted in `Debug` and listed in `Name::SENSITIVE_FIELDS`.
///
/// `= A | B` lists the states it may move to; without it the state is terminal. (The arrow is
/// `=`, not `=>`: rustc parses the enum before an attribute macro sees it, and `Variant(T) = A | B`
/// is the closest valid enum syntax, a discriminant-like expression. `=>` is also accepted by the
/// parser.)
///
/// Attributes: `#[start]`, `#[compensating]`, `#[sleeps]` (entered with `Next::sleep/until`, and
/// with `Next::poll` when the state lists itself among its targets),
/// `#[awaits(Aggregate: Event | Event)]` (entered with `Next::await_event`, for an event the
/// state's own step causes; repeatable),
/// `#[wakes_on(Aggregate: Event | Event, id = expr)]` (needs `#[sleeps]`: the event is a hint that
/// makes the timer run sooner, `self` in `expr` is the state being entered; this generates the
/// state's `wake_on`, so do not also implement `State::wake_on`) and
/// `#[workflow(tag = "Stable")]` (stored step name when it differs from the variant name).
///
/// # Generated
///
/// * the enum itself (doc comments and other attributes are passed through; add your own
///   `#[derive(Debug)]` if your states are `Debug`),
/// * `impl WorkflowState` (step names, per-variant JSON encode/decode, `is_compensating`,
///   `wake_on`),
/// * a module with one `<State>Next` enum per state plus its `From` impls,
/// * `Sleeps` / `Awaits` marker impls on the state types,
/// * `Enum::GRAPH` and `impl Workflow for CheckoutWorkflow` (dispatching to each state's
///   `State<CheckoutWorkflow>` impl),
/// * compile-time checks: every state must implement `State<CheckoutWorkflow, Next = <State>Next>`,
///   and every awaited or hinted event must be a variant of the aggregate's event enum.
#[proc_macro_attribute]
pub fn workflow(args: TokenStream, item: TokenStream) -> TokenStream {
    workflow::expand(args.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Generates `TypedEventHandler` for an inherent impl with an event handler method.
///
/// ```ignore
/// #[event_handler(name = "quotation_deadlines", on = Quotation, events(OfferRevisionIssued, OfferAccepted))]
/// impl QuotationDeadlines {
///     async fn handle(
///         &self,
///         tx: &mut FlowTx<'_>,
///         event: &EventEnvelope<Quotation>,
///         log: &LogEvent,
///     ) -> Result<(), EventHandlerError> {
///         Ok(())
///     }
/// }
/// ```
///
/// The impl block is kept unchanged; `impl TypedEventHandler<Quotation> for QuotationDeadlines` is
/// added, forwarding to your `handle`. `events(..)` lists variants of `Quotation`'s event enum;
/// each is checked at compile time, and its name is used as the event type filter (cqrs-es
/// convention: `DomainEvent::event_type()` returns the variant name). Omit `events` to receive
/// all events of the aggregate.
#[proc_macro_attribute]
pub fn event_handler(args: TokenStream, item: TokenStream) -> TokenStream {
    event_handler::expand(args.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `cqrs_es_flow::Deadline` for a payload type (a struct or enum; derive `Serialize`
/// and `Deserialize` yourself).
///
/// ```ignore
/// #[derive(Serialize, Deserialize, Deadline)]
/// #[deadline(kind = "offer_expiry")]
/// pub struct OfferExpiry { pub revision: u32 }
///
/// #[derive(Serialize, Deserialize, Deadline)]
/// #[deadline(kind = "reminder")]
/// pub enum Reminder { First, Second }
/// ```
#[proc_macro_derive(Deadline, attributes(deadline))]
pub fn derive_deadline(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    deadline::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `cqrs_es_flow::Command` for a command type: which aggregate it is sent to, and
/// where its aggregate id is.
///
/// ```ignore
/// #[derive(Clone, Debug, PartialEq, Command)]
/// #[command(aggregate = Order, id = order_id)]
/// pub enum OrderCommand {
///     Place { order_id: String, customer: String },
///     Reserve { order_id: String },
///     // The id is not named `order_id` here: mark it, or name it on the variant.
///     Cancel(#[command(id)] String, String),
///     #[command(id = 0)]
///     Expire(String),
///     Audit { #[command(id)] subject: String },
/// }
/// ```
///
/// # Attributes
///
/// ```text
/// container: #[command( aggregate = <type>, id = <field>? )]   enum or struct; `aggregate` required
/// variant:   #[command( id = <field> | <index> )]              a name for struct variants, an index for tuple variants
/// field:     #[command(id)]                                    marks the id field directly
/// ```
///
/// The id field of each variant (or of the struct) is the first rule that applies:
///
/// 1. a field marked `#[command(id)]` (two in one variant is an error);
/// 2. the variant's `id = ..`;
/// 3. the container's `id = ..`, which must name a field of that variant;
/// 4. otherwise an error that says which variant needs one. A unit variant is always an error.
///
/// `aggregate_id()` formats the field with `Display`, so the id's type can be a `String`, a
/// `Uuid`, an integer or a newtype with `Display`. `type Aggregate` is the `aggregate = ..` type
/// and must have this type as its `Aggregate::Command`, or rustc reports the mismatch at the
/// `aggregate = ..` argument. Generics are carried over.
///
/// # Not together with clap
///
/// The helper attribute is called `command`, like clap's container and variant attribute
/// (`#[command(name = "..")]`). A type therefore cannot derive both this `Command` and clap's
/// `Parser` or `Subcommand`: wrap the clap type in your own command type, or build the command
/// from the parsed arguments.
///
/// The code blocks here are `ignore`d for the reason given in the crate docs; see
/// `crates/cqrs-es-flow/tests/macros.rs` for compiled cases.
#[proc_macro_derive(Command, attributes(command))]
pub fn derive_command(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    command::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
