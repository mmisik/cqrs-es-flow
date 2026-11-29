//! Shared fixtures: two small aggregates, a checkout workflow, a scriptable probe workflow, handlers and
//! deadline owners, all over `MemFlowStore` and `ManualClock`.
// Test fixtures shared by several test crates: not every item is used by each of them.
#![allow(dead_code, unused_imports, unreachable_pub, missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, CqrsFramework};
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::deadline::{COMMAND_ID_KEY, Deadline};
pub use cqrs_es_flow::prelude::*;
use cqrs_es_flow::store::WorkflowRecord;
use cqrs_es_flow::worker::WorkerBuilder;
use cqrs_es_flow::workflow::{FromWake, WorkflowState, decode_adjacent, encode_adjacent};
pub use cqrs_es_flow::{
    Clock, DeliveryError, FlowError, ManualClock, MemEventStore, MemFlowStore, RetryPolicy,
    StepError, WorkerConfig,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

// ---- aggregates -----------------------------------------------------------------------------

#[derive(Default, Serialize, Deserialize)]
pub struct Order {
    placed: bool,
    closed: bool,
}

#[derive(Debug)]
pub enum OrderCmd {
    Place,
    Confirm,
    Cancel,
    Expire,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum OrderEvent {
    Placed,
    Confirmed,
    Cancelled,
    Expired,
}

#[derive(Debug, thiserror::Error)]
#[error("order rejected: {0}")]
pub struct OrderError(pub &'static str);

impl Aggregate for Order {
    const TYPE: &'static str = "Order";
    type Command = OrderCmd;
    type Event = OrderEvent;
    type Error = OrderError;
    type Services = ();

    async fn handle(
        &mut self,
        cmd: OrderCmd,
        _: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), OrderError> {
        match cmd {
            OrderCmd::Place if self.placed => return Err(OrderError("already placed")),
            OrderCmd::Place => sink.write(OrderEvent::Placed, self).await,
            _ if !self.placed => return Err(OrderError("not placed")),
            _ if self.closed => return Err(OrderError("closed")),
            OrderCmd::Confirm => sink.write(OrderEvent::Confirmed, self).await,
            OrderCmd::Cancel => sink.write(OrderEvent::Cancelled, self).await,
            OrderCmd::Expire => sink.write(OrderEvent::Expired, self).await,
        }
        Ok(())
    }

    fn apply(&mut self, event: OrderEvent) {
        match event {
            OrderEvent::Placed => self.placed = true,
            OrderEvent::Confirmed | OrderEvent::Expired => self.closed = true,
            OrderEvent::Cancelled => {}
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
pub struct Payment;

#[derive(Debug)]
pub struct Capture(pub u64);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum PaymentEvent {
    Captured { amount: u64 },
}

#[derive(Debug, thiserror::Error)]
#[error("payment error")]
pub struct PaymentError;

impl Aggregate for Payment {
    const TYPE: &'static str = "Payment";
    type Command = Capture;
    type Event = PaymentEvent;
    type Error = PaymentError;
    type Services = ();

    async fn handle(
        &mut self,
        cmd: Capture,
        _: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), PaymentError> {
        sink.write(PaymentEvent::Captured { amount: cmd.0 }, self)
            .await;
        Ok(())
    }

    fn apply(&mut self, _: PaymentEvent) {}
}

pub type Orders = Arc<CqrsFramework<Order, MemEventStore<Order>>>;
pub type Payments = Arc<CqrsFramework<Payment, MemEventStore<Payment>>>;

// ---- world ----------------------------------------------------------------------------------

pub struct World {
    pub store: MemFlowStore,
    pub clock: ManualClock,
    pub orders: Orders,
    pub payments: Payments,
}

impl World {
    pub fn new() -> Self {
        let clock = ManualClock::default();
        let store = MemFlowStore::with_clock(clock.clone());
        let orders = Arc::new(CqrsFramework::new(store.event_store::<Order>(), vec![], ()));
        let payments = Arc::new(CqrsFramework::new(
            store.event_store::<Payment>(),
            vec![],
            (),
        ));
        Self {
            store,
            clock,
            orders,
            payments,
        }
    }

    pub fn builder(&self) -> WorkerBuilder {
        Worker::builder(self.store.clone())
            .clock(self.clock.clone())
            .config(test_config())
    }

    pub async fn place(&self, id: &str) {
        self.orders.execute(id, OrderCmd::Place).await.unwrap();
    }

    pub fn instances(&self, workflow: &str) -> Vec<WorkflowRecord> {
        self.store
            .instances()
            .into_iter()
            .filter(|r| r.meta.workflow == workflow)
            .collect()
    }

    pub fn only(&self, workflow: &str) -> WorkflowRecord {
        let mut all = self.instances(workflow);
        assert_eq!(all.len(), 1, "expected one `{workflow}` instance: {all:?}");
        all.remove(0)
    }

    pub fn order_events(&self, id: &str) -> Vec<String> {
        self.store
            .log()
            .into_iter()
            .filter(|e| e.aggregate_type == "Order" && e.aggregate_id == id)
            .map(|e| e.event_type)
            .collect()
    }
}

pub fn test_config() -> WorkerConfig {
    WorkerConfig::default()
        .with_lease(Duration::from_secs(60))
        .with_step_timeout(Duration::from_secs(30))
        .with_poll_interval(Duration::from_millis(10))
        .with_subscription_retry(
            RetryPolicy::default()
                .with_max_attempts(3)
                .with_base(Duration::from_secs(10))
                .with_cap(Duration::from_secs(60))
                .with_jitter(0.0),
        )
}

pub fn policy(max_attempts: u32) -> RetryPolicy {
    RetryPolicy::default()
        .with_max_attempts(max_attempts)
        .with_base(Duration::from_secs(10))
        .with_cap(Duration::from_secs(600))
        .with_jitter(0.0)
}

// ---- checkout workflow (plain style) --------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", content = "state")]
pub enum CheckoutState {
    Begin { order_id: String },
    WaitPay { order_id: String },
    Confirm { order_id: String },
    Compensate { order_id: String },
}

impl Awaits for CheckoutState {}
impl Sleeps for CheckoutState {}

impl WorkflowState for CheckoutState {
    fn step(&self) -> &'static str {
        match self {
            Self::Begin { .. } => "Begin",
            Self::WaitPay { .. } => "WaitPay",
            Self::Confirm { .. } => "Confirm",
            Self::Compensate { .. } => "Compensate",
        }
    }
    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        encode_adjacent(self)
    }
    fn decode(
        step: &str,
        state: serde_json::Value,
    ) -> Result<Self, cqrs_es_flow::error::StateDecodeError> {
        decode_adjacent(step, state)
    }
    fn is_compensating(&self) -> bool {
        matches!(self, Self::Compensate { .. })
    }
}

pub struct CheckoutWorkflow {
    pub orders: Orders,
    pub window: chrono::Duration,
}

impl Workflow for CheckoutWorkflow {
    const NAME: &'static str = "checkout";
    type State = CheckoutState;

    async fn step(
        &self,
        ctx: &StepCtx,
        state: CheckoutState,
        wake: Wake,
    ) -> Result<Next<CheckoutState>, StepError> {
        match state {
            CheckoutState::Begin { order_id } => {
                let on = AwaitSpec::on::<Payment>(format!("pay-{order_id}")).events(["Captured"]);
                Ok(Next::await_event(
                    CheckoutState::WaitPay { order_id },
                    on,
                    Some(ctx.now() + self.window),
                ))
            }
            CheckoutState::WaitPay { order_id } => {
                match Awaiting::<PaymentEvent>::from_wake(wake).map_err(StepError::fatal)? {
                    Awaiting::Event(PaymentEvent::Captured { .. }) => {
                        Ok(Next::go(CheckoutState::Confirm { order_id }))
                    }
                    Awaiting::Expired => Ok(Next::go(CheckoutState::Compensate { order_id })),
                }
            }
            CheckoutState::Confirm { order_id } => {
                ctx.execute(&self.orders, &order_id, OrderCmd::Confirm)
                    .await
                    .map_err(StepError::from_aggregate)?;
                Ok(Next::done())
            }
            CheckoutState::Compensate { order_id } => {
                ctx.execute(&self.orders, &order_id, OrderCmd::Cancel)
                    .await
                    .map_err(StepError::from_aggregate)?;
                Ok(Next::done())
            }
        }
    }
}

pub struct CheckoutStarter;

impl WorkflowStarter for CheckoutStarter {
    type Workflow = CheckoutWorkflow;
    const NAME: &'static str = "checkout_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<CheckoutState>> {
        Some(Start::from_event::<CheckoutWorkflow>(
            event,
            CheckoutState::Begin {
                order_id: event.aggregate_id.clone(),
            },
        ))
    }
}

// ---- probe workflow: scripted behaviour -----------------------------------------------------------

#[derive(Debug, Clone)]
pub enum Behavior {
    Done,
    Fail(String),
    Transient(String),
    RetryAfter(Duration),
    Fatal(String),
    Panic(String),
    Hang(Duration),
    SleepFor(Duration),
    UntilAt(chrono::DateTime<chrono::Utc>),
    Go,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", content = "state")]
pub enum ProbeState {
    Probe { label: String },
}

impl Awaits for ProbeState {}
impl Sleeps for ProbeState {}

impl WorkflowState for ProbeState {
    fn step(&self) -> &'static str {
        "Probe"
    }
    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        encode_adjacent(self)
    }
    fn decode(
        step: &str,
        state: serde_json::Value,
    ) -> Result<Self, cqrs_es_flow::error::StateDecodeError> {
        decode_adjacent(step, state)
    }
}

/// `(step, attempt, wake kind)` of every probe step run.
pub type Calls = Arc<Mutex<Vec<(String, u32, &'static str)>>>;

pub type Script = Arc<dyn Fn(&StepCtx, &Wake) -> Behavior + Send + Sync>;

pub fn script(f: impl Fn(&StepCtx, &Wake) -> Behavior + Send + Sync + 'static) -> Script {
    Arc::new(f)
}

pub struct ProbeWorkflow {
    pub script: Script,
    pub retry: RetryPolicy,
    pub calls: Calls,
}

impl ProbeWorkflow {
    pub fn new(script: Script) -> Self {
        Self {
            script,
            retry: policy(5),
            calls: Arc::default(),
        }
    }

    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.retry = retry;
        self
    }
}

impl Workflow for ProbeWorkflow {
    const NAME: &'static str = "probe";
    type State = ProbeState;

    fn retry(&self) -> RetryPolicy {
        self.retry
    }

    async fn step(
        &self,
        ctx: &StepCtx,
        state: ProbeState,
        wake: Wake,
    ) -> Result<Next<ProbeState>, StepError> {
        self.calls
            .lock()
            .unwrap()
            .push((ctx.step().to_owned(), ctx.attempt(), wake.kind()));
        match (self.script)(ctx, &wake) {
            Behavior::Done => Ok(Next::done()),
            Behavior::Fail(r) => Ok(Next::fail(r)),
            Behavior::Transient(m) => Err(StepError::transient(m)),
            Behavior::RetryAfter(d) => Err(StepError::retry_after("slow down", d)),
            Behavior::Fatal(m) => Err(StepError::fatal(m)),
            Behavior::Panic(m) => panic!("{m}"),
            Behavior::Hang(d) => {
                tokio::time::sleep(d).await;
                Ok(Next::done())
            }
            Behavior::SleepFor(d) => Ok(Next::sleep(state, d)),
            Behavior::UntilAt(at) => Ok(Next::until(state, at)),
            Behavior::Go => Ok(Next::go(state)),
        }
    }
}

/// Starts one probe per placed order.
pub struct ProbeStarter;

impl WorkflowStarter for ProbeStarter {
    type Workflow = ProbeWorkflow;
    const NAME: &'static str = "probe_starter";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    fn start(&self, event: &LogEvent) -> Option<Start<ProbeState>> {
        Some(Start::from_event::<ProbeWorkflow>(
            event,
            ProbeState::Probe {
                label: event.aggregate_id.clone(),
            },
        ))
    }
}

pub fn counter() -> Arc<AtomicU32> {
    Arc::new(AtomicU32::new(0))
}

pub fn bump(c: &AtomicU32) -> u32 {
    c.fetch_add(1, Ordering::SeqCst) + 1
}

// ---- handlers ---------------------------------------------------------------------------------

/// Records every `Order` event it sees; fails on aggregate ids in `fail_on`, panics on those in
/// `panic_on` (its payload lands in no record: the worker turns it into `handler panicked`), and
/// panics in `filter` while `panic_filter` is set.
pub struct Recorder {
    pub seen: Arc<Mutex<Vec<String>>>,
    pub fail_on: Arc<Mutex<Option<String>>>,
    pub panic_on: Arc<Mutex<Option<String>>>,
    pub panic_filter: Arc<Mutex<bool>>,
}

impl Recorder {
    pub fn new() -> Self {
        Self {
            seen: Arc::default(),
            fail_on: Arc::default(),
            panic_on: Arc::default(),
            panic_filter: Arc::default(),
        }
    }
}

impl EventHandler for Recorder {
    const NAME: &'static str = "recorder";

    fn filter(&self) -> Filter {
        if *self.panic_filter.lock().unwrap() {
            panic!("filter secret-token-12345");
        }
        Filter::aggregate::<Order>().events(["Placed"])
    }

    async fn handle(&self, _: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        if self.fail_on.lock().unwrap().as_deref() == Some(event.aggregate_id.as_str()) {
            return Err(EventHandlerError::other(OrderError("boom")));
        }
        if self.panic_on.lock().unwrap().as_deref() == Some(event.aggregate_id.as_str()) {
            panic!("handler secret-token-12345");
        }
        // Idempotent like a real handler: an event is re-delivered after a rollback.
        let mut seen = self.seen.lock().unwrap();
        if !seen.contains(&event.aggregate_id) {
            seen.push(event.aggregate_id.clone());
        }
        Ok(())
    }
}

/// Spawns a probe workflow, then fails.
pub struct SpawnThenFail;

impl EventHandler for SpawnThenFail {
    const NAME: &'static str = "spawn_then_fail";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        tx.spawn::<ProbeWorkflow>(Start::from_event::<ProbeWorkflow>(
            event,
            ProbeState::Probe {
                label: "doomed".into(),
            },
        ))
        .await?;
        let key = DeadlineKey::<OfferExpiry>::for_aggregate::<Order>(&event.aggregate_id);
        let now = tx.now();
        tx.deadlines()
            .schedule(
                key,
                now,
                &OfferExpiry {
                    note: "doomed".into(),
                },
            )
            .await?;
        Err(EventHandlerError::other(OrderError("after spawn")))
    }
}

// ---- deadlines --------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OfferExpiry {
    pub note: String,
}

impl Deadline for OfferExpiry {
    const KIND: &'static str = "offer_expiry";
}

pub fn offer_key(id: &str) -> DeadlineKey<OfferExpiry> {
    DeadlineKey::for_aggregate::<Order>(id)
}

/// Placed: schedule at now + 1h. Cancelled: reschedule at now + 3h. Confirmed: cancel.
pub struct OfferEventHandler;

impl EventHandler for OfferEventHandler {
    const NAME: &'static str = "offer_deadlines";

    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed", "Cancelled", "Confirmed"])
    }

    async fn handle(&self, tx: &mut FlowTx<'_>, event: &LogEvent) -> Result<(), EventHandlerError> {
        let key = offer_key(&event.aggregate_id);
        let now = tx.now();
        match event.event_type.as_str() {
            "Placed" => {
                tx.deadlines()
                    .schedule(
                        key,
                        now + chrono::Duration::hours(1),
                        &OfferExpiry {
                            note: "first".into(),
                        },
                    )
                    .await?;
            }
            "Cancelled" => {
                tx.deadlines()
                    .schedule(
                        key,
                        now + chrono::Duration::hours(3),
                        &OfferExpiry {
                            note: "second".into(),
                        },
                    )
                    .await?;
            }
            _ => {
                tx.deadlines().cancel(key).await?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Reply {
    Applied,
    Stale,
    Reschedule(chrono::Duration),
    Transient,
    Fatal,
    Panic,
}

pub struct ScriptedOwner {
    pub reply: Arc<Mutex<Reply>>,
    /// `(generation, attempt)` of every delivery.
    pub calls: Arc<Mutex<Vec<(u64, u32)>>>,
    pub retry: RetryPolicy,
}

impl ScriptedOwner {
    pub fn new(reply: Reply) -> Self {
        Self {
            reply: Arc::new(Mutex::new(reply)),
            calls: Arc::default(),
            retry: policy(3),
        }
    }
}

impl DeadlineOwner for ScriptedOwner {
    type Deadline = OfferExpiry;

    fn retry(&self) -> RetryPolicy {
        self.retry
    }

    async fn elapsed(&self, d: Elapsed<OfferExpiry>) -> Result<Outcome, DeliveryError> {
        self.calls.lock().unwrap().push((d.generation, d.attempt));
        let reply = self.reply.lock().unwrap().clone();
        match reply {
            Reply::Applied => Ok(Outcome::Applied),
            Reply::Stale => Ok(Outcome::Stale),
            Reply::Reschedule(by) => Ok(Outcome::Reschedule(d.now + by)),
            Reply::Transient => Err(DeliveryError::Transient("later".into())),
            Reply::Fatal => Err(DeliveryError::Fatal("never".into())),
            Reply::Panic => panic!("owner secret"),
        }
    }
}

pub fn command_id_of(event: &LogEvent) -> Option<Uuid> {
    event
        .metadata_str(COMMAND_ID_KEY)
        .and_then(|s| s.parse().ok())
}
