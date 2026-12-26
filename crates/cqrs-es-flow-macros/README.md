# cqrs-es-flow-macros

`#[workflow]`, `#[event_handler]`, `#[derive(Deadline)]` and `#[derive(Command)]` for
[`cqrs-es-flow`](https://crates.io/crates/cqrs-es-flow). **Use them through
`cqrs_es_flow::{workflow, event_handler, Deadline, Command}`** (the `macros` feature, on by default); this
crate is not meant to be depended on directly. The generated code only names `::cqrs_es_flow::..`
(including a hidden `__private` re-export of `serde`, `serde_json`, `cqrs_es`), so your crate needs
no extra dependency for it. Everything generated is plain public trait impls you could write by
hand.

Every Rust block below is compiled as a doctest (each on its own, so each repeats its imports),
except the grammar overview, which says why.

## Integration messaging

Derive `Message` on a serde payload and `MessageRegistry` on an enum of payloads.
Mark async methods with `#[publish]` inside an `#[outbox]` impl or `#[consume]`
inside an `#[inbox]` impl. The [compiled example](../nats-es-flow/README.md)
shows both sides of delivery. The generated code uses the core traits and
works with any transport.

## `#[workflow(name = "..", workflow = Type)]`

A workflow is an enum. Each variant is a state; the type after `=` lists the states it may move
to, and the macro checks that every step only returns one of them. A state with no `=` is
terminal. This one has an inline state (the macro defines its struct), a timer, a compensating
state and a redacted field:

```rust
use std::time::Duration;

use cqrs_es_flow::prelude::*;
use serde::{Deserialize, Serialize};

/// The type that receives `impl Workflow`. It holds the workflow's services (none here).
pub struct OnboardingWorkflow;

#[derive(Debug, Serialize, Deserialize)]
pub struct Invite {
    email: String,
}

#[cqrs_es_flow::workflow(name = "onboarding", workflow = OnboardingWorkflow)]
#[derive(Debug)]
pub enum Onboarding {
    #[start]
    Invite(Invite) = Nudge | Abandon,
    #[sleeps]
    Nudge { email: String } = Abandon, // inline: the macro defines `struct Nudge`
    #[compensating]
    Abandon {
        email: String,
        #[sensitive] // shown as `<redacted>` in `Debug`
        token: String,
    },
}

impl State<OnboardingWorkflow> for Invite {
    type Next = onboarding::InviteNext; // generated: the states `Invite` may return
    type Wake = Ticked;

    async fn step(
        self,
        _: &OnboardingWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<onboarding::InviteNext>, StepError> {
        let email = self.email;
        Ok(Next::sleep(Nudge { email }, Duration::from_secs(3 * 86_400)))
    }
}

impl State<OnboardingWorkflow> for Nudge {
    type Next = onboarding::NudgeNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &OnboardingWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<onboarding::NudgeNext>, StepError> {
        Ok(Next::go(Abandon { email: self.email, token: "t-1".into() }))
    }
}

impl State<OnboardingWorkflow> for Abandon {
    type Next = onboarding::AbandonNext; // terminal: an uninhabited enum
    type Wake = Ticked;

    async fn step(
        self,
        _: &OnboardingWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<onboarding::AbandonNext>, StepError> {
        Ok(Next::fail(format!("{} never replied", self.email)))
    }
}

fn main() {
    // The transition graph is a constant, handy for docs and operator tooling.
    let invite = Onboarding::GRAPH.step("Invite").expect("a declared step");
    assert!(invite.start);
    assert_eq!(invite.next, ["Nudge", "Abandon"]);
}
```

### Waiting for something someone else does: poll, with a hint

The default way to wait for something that others produce (a payment captured by a webhook, a
document signed) is to **look at the current state and poll**, not to wait for an event. The step
checks first and either moves on or returns `Next::poll(self, every)`; an event that happened
earlier, even before the workflow existed, is simply found by the look. A state that polls lists
**itself** among its targets and is `#[sleeps]` (its own timer enters it). A state may declare an
event as a *hint* with `#[wakes_on(Aggregate: Event | Event, id = expression)]`: when one is
committed, the next look happens at once instead of at the end of the interval. A missed hint
costs latency (at most the interval), never correctness. `self` in `id = ..` is the state being
entered; the macro checks that each event is a variant of the aggregate's event enum and generates
the hint (`WorkflowState::wake_on`). Writing `State::wake_on` by hand is the same thing without
the sugar, but do not do both for one state (debug builds refuse). `#[wakes_on]` needs `#[sleeps]`.

The next block polls a wallet, together with the event handler below, over a minimal aggregate:

```rust
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, DomainEvent, EventEnvelope};
use cqrs_es_flow::prelude::*;
use serde::{Deserialize, Serialize};

// ---- an aggregate: plain cqrs-es -----------------------------------------------------------

#[derive(Default, Serialize, Deserialize)]
pub struct Wallet;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WalletEvent {
    Credited { cents: u64 },
    Rejected { reason: String },
}

impl DomainEvent for WalletEvent {
    // The variant name: workflows and handlers select events by it.
    fn event_type(&self) -> String {
        match self {
            Self::Credited { .. } => "Credited".to_owned(),
            Self::Rejected { .. } => "Rejected".to_owned(),
        }
    }
    fn event_version(&self) -> String {
        "1.0".to_owned()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("wallet error")]
pub struct WalletError;

impl Aggregate for Wallet {
    const TYPE: &'static str = "Wallet";
    type Command = ();
    type Event = WalletEvent;
    type Error = WalletError;
    type Services = ();

    async fn handle(&mut self, _: (), _: &(), _: &EventSink<Self>) -> Result<(), WalletError> {
        Ok(())
    }
    fn apply(&mut self, _: WalletEvent) {}
}

// ---- a workflow that waits for it ----------------------------------------------------------

/// How the workflow looks at the world. (A real one loads the `Wallet` aggregate.)
pub trait Wallets: Send + Sync + 'static {
    /// Whether the wallet was credited, whenever that happened.
    fn credited(&self, wallet: &str) -> bool;
}

pub struct FundingWorkflow {
    wallets: std::sync::Arc<dyn Wallets>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Ask {
    wallet: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct AwaitFunds {
    wallet: String,
    give_up_at: chrono::DateTime<chrono::Utc>,
}

#[cqrs_es_flow::workflow(name = "funding", workflow = FundingWorkflow)]
#[derive(Debug)]
pub enum Funding {
    #[start]
    Ask(Ask) = AwaitFunds,
    // Polls itself (`= AwaitFunds`), and a wallet event makes the next look happen at once.
    #[sleeps]
    #[wakes_on(Wallet: Credited | Rejected, id = self.wallet.clone())]
    AwaitFunds(AwaitFunds) = AwaitFunds | Done | GiveUp,
    Done { wallet: String },
    #[compensating]
    GiveUp { wallet: String, note: String },
}

impl State<FundingWorkflow> for Ask {
    type Next = funding::AskNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &FundingWorkflow,
        ctx: &StepCtx,
        _: Ticked,
    ) -> Result<Next<funding::AskNext>, StepError> {
        // Give up after a week. The first look is immediate (`go`).
        let give_up_at = ctx.now() + chrono::Duration::days(7);
        Ok(Next::go(AwaitFunds { wallet: self.wallet, give_up_at }))
    }
}

impl State<FundingWorkflow> for AwaitFunds {
    type Next = funding::AwaitFundsNext;
    type Wake = Ticked; // started, timer or nudged by the hint: the step looks either way

    async fn step(
        self,
        workflow: &FundingWorkflow,
        ctx: &StepCtx,
        _: Ticked,
    ) -> Result<Next<funding::AwaitFundsNext>, StepError> {
        let wallet = self.wallet.clone();
        Ok(if workflow.wallets.credited(&wallet) {
            Next::go(Done { wallet })
        } else if ctx.now() >= self.give_up_at {
            Next::go(GiveUp { wallet, note: "timed out".into() })
        } else {
            // Look again in five minutes, or sooner if the wallet gets an event. This round
            // returns the same state, so it leaves no history row.
            Next::poll(self, std::time::Duration::from_secs(300))
        })
    }
}

impl State<FundingWorkflow> for Done {
    type Next = funding::DoneNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &FundingWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<funding::DoneNext>, StepError> {
        Ok(Next::done())
    }
}

impl State<FundingWorkflow> for GiveUp {
    type Next = funding::GiveUpNext;
    type Wake = Ticked;

    async fn step(
        self,
        _: &FundingWorkflow,
        _: &StepCtx,
        _: Ticked,
    ) -> Result<Next<funding::GiveUpNext>, StepError> {
        Ok(Next::fail(format!("no funds for {}: {}", self.wallet, self.note)))
    }
}

// ---- an event handler ------------------------------------------------------------------------

pub struct Audit;

#[cqrs_es_flow::event_handler(name = "wallet_audit", on = Wallet, events(Credited))]
impl Audit {
    async fn handle(
        &self,
        tx: &mut FlowTx<'_>,
        event: &EventEnvelope<Wallet>,
        log: &LogEvent,
    ) -> Result<(), EventHandlerError> {
        // `tx` is the checkpoint transaction. With postgres-es-flow, `tx.backend::<PgTx>()`
        // gives its sqlx connection for projection rows; `tx.deadlines()` and `tx.spawn()`
        // are transactional on every backend.
        let _ = (tx, &event.payload, log.position);
        Ok(())
    }
}

fn main() {
    assert_eq!(Funding::GRAPH.workflow, "funding");
    assert!(Funding::GRAPH.allows("AwaitFunds", "AwaitFunds"));
}
```

`#[awaits(Aggregate: Event | Event)]` marks a state that is entered with `Next::await_event` and
woken by one of those events of `Aggregate` (or by the `until` time). **Use it only for an event
your own step causes**, such as the reply to a command the step sent: that event cannot precede
the step. An await only sees events committed after the arming step's first claim, so for an event
that others produce it would miss earlier ones and time out; poll instead (above). The macro
checks that each event is a variant of the aggregate's event enum.

The complete grammar in one enum. It is not a doctest because its state types and `State`
impls would double the page; the same enum is compiled in
`crates/cqrs-es-flow/tests/macros.rs`.

```rust,ignore
#[workflow(name = "checkout", workflow = CheckoutWorkflow)]
pub enum Checkout {
    #[start]
    Gate(Gate) = AwaitPayment | Retrying | CompensateUnpaid,
    #[awaits(Payment: Captured | Failed)]  // for an event this state's own step causes
    AwaitPayment(AwaitPayment) = Renamed | CompensateUnpaid,
    #[sleeps]                              // entered by a timer; polling lists itself: `= Retrying | ..`
    #[wakes_on(Payment: Captured, id = self.order_id.clone())] // optional hint (needs `#[sleeps]`)
    Retrying(Retrying) = AwaitPayment,
    Confirm(Confirm),                          // no `=`: terminal
    #[compensating]
    CompensateUnpaid { reason: String, #[sensitive] card: String } = Failed, // inline state
    #[compensating]
    Failed,                                    // inline unit state
    #[workflow(tag = "OldName")]
    Renamed(Renamed) = Confirm,                // stored step name differs from the variant
}
```

**Arrow is `=`, not `=>`.** rustc parses the enum before an attribute macro runs, so `=>` is a syntax
error before the macro sees it. `Variant(T) = A | B` is valid enum syntax (a discriminant with a bit-or
expression), so that is what the macro reads. (`=>` is accepted by the parser for completeness.)

The `name` argument sets the stored workflow name. The `workflow` argument identifies the type
that holds services and receives the generated `impl Workflow`. Pass `retry = path::to::fn` to
override the retry policy. Use `module = name` to override the generated module name, which
defaults to the enum name in snake case.

Variants: `Name(Type)` (you define `Type`), `Name { fields }` or `Name` (the macro defines it).
Attributes: `#[start]`, `#[compensating]`, `#[sleeps]`, `#[awaits(Agg: Ev | Ev)]` (repeatable),
`#[wakes_on(Agg: Ev | Ev, id = expr)]`, `#[workflow(tag = "..")]`. Other attributes (docs, `#[derive(Debug)]` on the enum, ...) pass through.

### Generated

* The enum, unchanged apart from stripping the macro syntax. Derives are yours: add
  `#[derive(Debug)]` if your state types are `Debug` (the macro adds no derives, and the enum needs
  no serde).
* `impl WorkflowState`: step name = tag or variant name; `encode` = the inner type as JSON via serde_json
  (only the current step's fields); `decode` by step name (unknown step -> `StateDecodeError`);
  `is_compensating`, `wake_on` (each state's `State::wake_on`, or the `#[wakes_on]` spec).
* A module (`checkout`) holding, for every state, `<State>Next` (`GateNext`, ...), an enum of its
  allowed targets with `From<Target>` and `From<GateNext> for Checkout`. Terminal states get an
  uninhabited `enum ConfirmNext {}`. Your `impl State<CheckoutWorkflow> for Gate` uses
  `type Next = checkout::GateNext;`, so returning an undeclared target (`Next::go(Other)`) fails with
  `the trait bound GateNext: From<Other> is not satisfied`.
* Inline states: `pub struct` in that module, re-exported next to the enum, deriving `Clone`,
  `Serialize`, `Deserialize` (paths via `cqrs_es_flow::__private::serde`) and `Debug`. Fields without
  a visibility get the enum's visibility. Fields marked `#[sensitive]` print as `<redacted>` in
  `Debug` (a manual impl is generated then) and are listed in `Name::SENSITIVE_FIELDS`.
* `impl Sleeps for X {}` / `impl Awaits for X {}` on the target state types (so the state types must
  be local to your crate, orphan rule).
* `Checkout::GRAPH: WorkflowGraph` (also `Workflow::graph()`), with step names (tags applied), awaits as
  `"Payment: Captured | Failed"`.
* `impl Workflow for CheckoutWorkflow`: `step` matches the enum and calls `workflow::dispatch`. Every state,
  terminal ones too, must implement `State<CheckoutWorkflow>`.
* Static assertions: every state implements `State<CheckoutWorkflow, Next = <State>Next>` (custom
  `on_unimplemented` message), and each awaited event exists on `<Agg as Aggregate>::Event`.

### Compile errors

| Mistake | Message (span) |
|---|---|
| no `#[start]` | `workflow `Flow` has no start state: mark the entry state with `#[start]`` (enum name) |
| unreachable state | `state `B` is unreachable: it is not `#[start]` and no transition path ...` (variant) |
| unknown target | `unknown transition target `X`: `X` is not a state of `Flow`` (target) |
| duplicate variant / tag / target | `duplicate state`, `duplicate step name `Same` (already used by ...)`, `duplicate transition target` |
| `#[sleeps]` + `#[awaits]` | `a state cannot be both ...` |
| `#[wakes_on(..)]` without `#[sleeps]` | `` `#[wakes_on(..)]` on `A` needs `#[sleeps]`: ... `` |
| `Next::poll(self, ..)` in a state that does not list itself | ``the trait bound `ANext: From<A>` is not satisfied`` |
| `#[sleeps]`/`#[awaits]` on a state nothing transitions to | `... never entered with a timer / awaiting an event` |
| bad attribute arguments, generics on the enum, `#[sensitive]` on a variant | explained in place |
| state without `impl State<Workflow>` / wrong `Next` | `` `A` is a state of a `#[workflow]` but does not implement `State<S, Next = ANext>` `` (type in the variant) |
| awaited / hinted event typo | rustc: ``associated type `Captrued` not found for `Self` `` pointing at the ident in `#[awaits(..)]` or `#[wakes_on(..)]` |

### Limitations

* The attribute must be on a plain enum item with the arrow written `=`.
* Variant types `self::X` / `super::X` are rewritten for the generated module; other relative forms
  are not. Types are resolved from the enum's scope by `use super::*` inside the module.
* The generated module name must not collide with an existing module (use `module = ..`).
* Step names in the graph are the stored names (tags), not variant names.

## `#[event_handler(name = "..", on = Aggregate, events(A, B))]`

Apply the attribute to an inherent impl containing `async fn handle(&self, tx, event, log)` (see
the block above). The generated `TypedEventHandler<Aggregate>` implementation forwards to that
method and supplies the subscription name and event filter. The filter uses the enum variant
names, following the cqrs-es convention for `DomainEvent::event_type()`. The macro checks each
listed variant at compile time. Omit `events` to receive all events for the aggregate. Register
the handler with `Worker::builder(store).typed_event_handler::<Wallet, _>(Audit)`.

The subscription `name` is stored with the checkpoint: renaming it starts a new subscription from
the beginning of the log.

## `#[derive(Deadline)]`

`#[deadline(kind = "offer_expiry")]` sets `Deadline::KIND`, the name stored with every scheduled
deadline. Works on any struct or enum (generics are carried over); derive `Serialize` and
`Deserialize` yourself. A missing or empty kind is a compile error.

```rust
use cqrs_es_flow::Deadline;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Deadline)]
#[deadline(kind = "offer_expiry")]
pub struct OfferExpiry {
    pub revision: u32,
}

#[derive(Serialize, Deserialize, Deadline)]
#[deadline(kind = "reminder")]
pub enum Reminder {
    First,
    Second,
}
```

## `#[derive(Command)]`

Implements `cqrs_es_flow::Command`: which aggregate a command is sent to, and where its aggregate
id is, so `Handle::send` and `StepCtx::send` route it without the caller repeating the id.
`#[command(aggregate = Type)]` is required. The id field of each variant (or of the struct) is the
first rule that applies:

1. a field marked `#[command(id)]` (two in one variant is an error);
2. the variant's `#[command(id = field)]` (a name for a struct variant, an index for a tuple
   variant);
3. the type's `#[command(id = field)]`, which must name a field of that variant;
4. otherwise a compile error that names the variant. A unit variant is always an error.

The field only needs `Display` (`String`, `Uuid`, integers, newtypes). The `aggregate = ..` type
must have this type as its `Aggregate::Command`; if not, rustc points at the `aggregate = ..`
argument.

```rust
use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::{Command, DomainEvent};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Order;

#[derive(Clone, Debug, PartialEq, Command)]
#[command(aggregate = Order, id = order_id)]
pub enum OrderCommand {
    Place { order_id: String, total_cents: u64 },
    Cancel(#[command(id)] String, String), // the marked field, in a tuple variant
    #[command(id = 0)]
    Expire(String), // the variant names the index
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum OrderEvent {
    Placed,
}

#[derive(Debug, thiserror::Error)]
#[error("order error")]
pub struct OrderError;

impl Aggregate for Order {
    const TYPE: &'static str = "Order";
    type Command = OrderCommand;
    type Event = OrderEvent;
    type Error = OrderError;
    type Services = ();

    async fn handle(&mut self, _: OrderCommand, _: &(), sink: &EventSink<Self>) -> Result<(), OrderError> {
        sink.write(OrderEvent::Placed, self).await;
        Ok(())
    }
    fn apply(&mut self, _: OrderEvent) {}
}

fn main() {
    let place = OrderCommand::Place { order_id: "o-1".into(), total_cents: 100 };
    assert_eq!(place.aggregate_id(), "o-1");
    assert_eq!(OrderCommand::Cancel("o-2".into(), "late".into()).aggregate_id(), "o-2");
    assert_eq!(OrderCommand::Expire("o-3".into()).aggregate_id(), "o-3");
}
```

**Not together with clap.** The helper attribute is called `command`, like clap's container and
variant attribute (`#[command(name = "..")]`), so one type cannot derive both this `Command` and
clap's `Parser` or `Subcommand`. Wrap the clap type in your own command type, or build the command
from the parsed arguments. A command type that must stay free of flow can stay plain and be sent
with `Handle::send_to(id, command)`.

## License

Licensed under either of Apache License, Version 2.0 or
MIT license at your option.
