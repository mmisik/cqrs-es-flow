//! In-memory store for tests and examples.
//!
//! [`MemEventStore`] wraps cqrs-es's `MemStore` and appends every committed event to the
//! shared [`MemFlowStore`] log in the same critical section, so the in-memory backend has the
//! same "commit and log together" guarantee as the Postgres trigger.
//!
//! The store is a faithful model of the backend SPI, including the parts a database gives for
//! free: subscription transactions buffer every write and apply it atomically on commit (a
//! dropped transaction leaves no trace), claims are fenced by token, and operator actions are
//! idempotent by operation id. Semantics that backends must match are listed in
//! `docs/notes/runtime.md`. One of them is timestamp precision: every timestamp the store
//! keeps (`created_at`, `updated_at`, `run_at`, deadline `due_at`, log stamps) is truncated to
//! a whole microsecond — the precision the Postgres backend's own binds carry
//! (`store::query::stored_instant`) — so both backends store, order and filter identical instants no
//! matter how fine the input clock ticks.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es::mem_store::MemStore;
use cqrs_es::persist::SerializedEvent;
use cqrs_es::{Aggregate, AggregateError, EventEnvelope, EventStore};
use futures::FutureExt;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::watch;
use uuid::Uuid;

use crate::clock::{Clock, SystemClock};
use crate::deadline::{COMMAND_ID_KEY, RawDeadlineKey, ScheduledDeadline};
use crate::error::FlowError;
use crate::idempotency::DuplicateCommand;
use crate::log::{LogEvent, LogPosition};
use crate::store::stored_instant;
use crate::store::{
    Claim, DeadlineRecord, DeadlineStatus, DeliveryRecord, DueItem, DueRoutes, FailureOutcome,
    FlowStore, HistoryEntry, InstanceCounts, InstanceCursor, InstanceFilter, InstanceMeta,
    InstancePage, InstanceView, InstanceViewOptions, NextRun, Operation, OperationOutcome,
    OperatorAction, StepRecord, SubscriptionFailure, SubscriptionInfo, SubscriptionTx,
    WorkflowRecord, WorkflowStatus,
};
use crate::tx::{ScheduleDeadline, SpawnWorkflow, TxOps};
use crate::worker::WAITS_SUBSCRIPTION;
use crate::workflow::{AwaitSpec, Wake};

/// In-memory flow store. Cheap to clone; clones share state.
#[derive(Clone)]
pub struct MemFlowStore {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for MemFlowStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemFlowStore").finish_non_exhaustive()
    }
}

impl Default for MemFlowStore {
    fn default() -> Self {
        Self::with_clock(SystemClock)
    }
}

struct Shared {
    state: Mutex<MemState>,
    /// Version counter bumped on every log append; `wait_for_log` listens on it.
    log_signal: watch::Sender<u64>,
    /// Serializes "commit to the event store + append to the log" across aggregates, so the log
    /// order equals the commit order.
    commit_lock: tokio::sync::Mutex<()>,
    /// Stamps `occurred_at` on logged events.
    clock: Arc<dyn Clock>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, MemState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Default)]
struct MemState {
    log: Vec<LogEvent>,
    next_tx: u64,
    next_position: i64,
    subs: HashMap<String, SubRow>,
    workflows: HashMap<Uuid, WorkflowRow>,
    waits: HashMap<Uuid, WaitRow>,
    deadlines: HashMap<Uuid, DeadlineRow>,
    history: Vec<HistoryEntry>,
}

#[derive(Default)]
struct SubRow {
    position: LogPosition,
    parked: bool,
    attempts: u32,
    last_error: Option<String>,
    retry_at: Option<DateTime<Utc>>,
    locked: bool,
}

struct WorkflowRow {
    rec: WorkflowRecord,
    initial_step: String,
    initial_state: Value,
    /// Why the next (or current, while running) step runs.
    wake: Wake,
    claim_token: Option<Uuid>,
    claimed_until: Option<DateTime<Utc>>,
    /// Event boundary of the current logical transition: the log head at its first claim.
    /// Kept across retries, timeouts and lease recovery; cleared whenever a new transition
    /// begins. A wait armed by the transition only matches events after it (catch-up and live).
    claim_head: Option<LogPosition>,
}

/// What a [`WaitRow`] does when an event matches it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WaitKind {
    /// Wake a `waiting` instance with the event.
    Wait,
    /// Make a `ready` (timer) instance due now, woken with `Nudged`; the event is not delivered.
    Hint,
}

struct WaitRow {
    kind: WaitKind,
    on: AwaitSpec,
    /// The instance's transition count when the wait was armed (fencing).
    transition: u64,
    /// The arming transition's event boundary: only events after it match.
    after: LogPosition,
}

struct DeadlineRow {
    rec: DeadlineRecord,
    /// When the next delivery attempt runs (`due_at`, or later after a retry).
    run_at: DateTime<Utc>,
    claim_token: Option<Uuid>,
    claimed_until: Option<DateTime<Utc>>,
}

fn add(now: DateTime<Utc>, by: Duration) -> DateTime<Utc> {
    chrono::Duration::from_std(by)
        .ok()
        .and_then(|d| now.checked_add_signed(d))
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn wait_matches(on: &AwaitSpec, event: &LogEvent) -> bool {
    on.aggregate_type == event.aggregate_type
        && on.aggregate_id == event.aggregate_id
        && (on.event_types.is_empty() || on.event_types.contains(&event.event_type))
}

impl MemState {
    fn history(
        &mut self,
        at: DateTime<Utc>,
        subject_id: Uuid,
        kind: &str,
        step: Option<String>,
        detail: Value,
        operation_id: Option<Uuid>,
    ) {
        self.history.push(HistoryEntry {
            at,
            subject_id,
            kind: kind.to_owned(),
            step,
            detail,
            operation_id,
        });
    }

    fn head(&self) -> LogPosition {
        self.log.last().map_or(LogPosition::START, |e| e.position)
    }

    fn append(&mut self, events: Vec<SerializedEvent>, at: DateTime<Utc>) {
        if events.is_empty() {
            return;
        }
        self.next_tx += 1;
        let tx = self.next_tx;
        for e in events {
            self.next_position += 1;
            self.log.push(LogEvent {
                event_id: Some(uuid::Uuid::new_v4()),
                position: LogPosition::new(tx, self.next_position),
                aggregate_type: e.aggregate_type,
                aggregate_id: e.aggregate_id,
                sequence: u64::try_from(e.sequence).unwrap_or(u64::MAX),
                event_type: e.event_type,
                event_version: e.event_version,
                payload: e.payload,
                metadata: e.metadata,
                occurred_at: at,
                erased: false,
            });
        }
    }

    fn apply_spawn(&mut self, req: SpawnWorkflow, now: DateTime<Utc>) -> bool {
        if self.workflows.contains_key(&req.id) {
            return false;
        }
        let meta = InstanceMeta {
            id: req.id,
            workflow: req.workflow.to_owned(),
            step: req.step.to_owned(),
            status: WorkflowStatus::Ready,
            compensating: false,
            attempts: 0,
            transitions: 0,
            polls: 0,
            // Stored timestamps are microsecond instants (what the Postgres binds carry);
            // `now` was truncated when the transaction committed.
            run_at: Some(stored_instant(req.run_at)),
            correlation_id: req.correlation_id,
            parent_id: req.parent_id,
            root_id: req.parent_id.map(|p| {
                self.workflows
                    .get(&p)
                    .and_then(|s| s.rec.meta.root_id)
                    .unwrap_or(p)
            }),
            last_error: None,
            created_at: now,
            updated_at: now,
        };
        self.workflows.insert(
            req.id,
            WorkflowRow {
                rec: WorkflowRecord {
                    meta,
                    state: req.state.clone(),
                },
                initial_step: req.step.to_owned(),
                initial_state: req.state,
                wake: Wake::Started,
                claim_token: None,
                claimed_until: None,
                claim_head: None,
            },
        );
        self.history(
            now,
            req.id,
            "saga.spawned",
            Some(req.step.to_owned()),
            json!({ "saga": req.workflow }),
            None,
        );
        true
    }

    fn apply_schedule(
        &mut self,
        req: ScheduleDeadline,
        generation_hint: u64,
        now: DateTime<Utc>,
    ) -> ScheduledDeadline {
        let id = req.key.stable_id();
        let due_at = stored_instant(req.due_at);
        let generation = match self.deadlines.get_mut(&id) {
            Some(row) => {
                let generation = generation_hint.max(row.rec.generation + 1);
                row.rec.generation = generation;
                row.rec.round = 0;
                row.rec.due_at = due_at;
                row.rec.payload = req.payload;
                row.rec.status = DeadlineStatus::Scheduled;
                row.rec.attempts = 0;
                row.rec.last_error = None;
                row.run_at = due_at;
                // The claim token is deliberately kept: a worker still delivering the old
                // generation finishes into a recorded no-op instead of overwriting this.
                row.claimed_until = None;
                generation
            }
            None => {
                self.deadlines.insert(
                    id,
                    DeadlineRow {
                        rec: DeadlineRecord {
                            id,
                            key: req.key,
                            generation: 1,
                            round: 0,
                            due_at,
                            payload: req.payload,
                            status: DeadlineStatus::Scheduled,
                            attempts: 0,
                            last_error: None,
                        },
                        run_at: due_at,
                        claim_token: None,
                        claimed_until: None,
                    },
                );
                1
            }
        };
        self.history(
            now,
            id,
            "deadline.scheduled",
            None,
            json!({ "generation": generation, "due_at": due_at }),
            None,
        );
        ScheduledDeadline { id, generation }
    }

    fn apply_cancel(&mut self, key: &RawDeadlineKey, now: DateTime<Utc>) -> bool {
        let id = key.stable_id();
        let Some(row) = self.deadlines.get_mut(&id) else {
            return false;
        };
        if !matches!(
            row.rec.status,
            DeadlineStatus::Scheduled | DeadlineStatus::Delivering
        ) {
            return false;
        }
        row.rec.status = DeadlineStatus::Cancelled;
        row.claim_token = None;
        row.claimed_until = None;
        let generation = row.rec.generation;
        self.history(
            now,
            id,
            "deadline.cancelled",
            None,
            json!({ "generation": generation }),
            None,
        );
        true
    }

    /// Wakes `id` (which must be waiting) with `event`.
    fn wake_instance(&mut self, id: Uuid, event: &LogEvent, now: DateTime<Utc>) {
        self.waits.remove(&id);
        let Some(row) = self.workflows.get_mut(&id) else {
            return;
        };
        row.rec.meta.status = WorkflowStatus::Ready;
        row.rec.meta.run_at = Some(now);
        row.rec.meta.updated_at = now;
        row.wake = Wake::Event(event.clone());
        let step = row.rec.meta.step.clone();
        self.history(
            now,
            id,
            "step.woken",
            Some(step),
            json!({
                "aggregate_type": event.aggregate_type,
                "aggregate_id": event.aggregate_id,
                "event_type": event.event_type,
                "sequence": event.sequence,
            }),
            None,
        );
    }

    /// Makes the (ready, timer-armed) instance `id` due now, woken with `Nudged`. No history.
    fn nudge_instance(&mut self, id: Uuid, now: DateTime<Utc>) {
        self.waits.remove(&id);
        let Some(row) = self.workflows.get_mut(&id) else {
            return;
        };
        let meta = &mut row.rec.meta;
        meta.run_at = Some(meta.run_at.map_or(now, |at| at.min(now)));
        meta.updated_at = now;
        row.wake = Wake::Nudged;
    }

    /// Armed rows matching `event`, with what each does. A wait needs its instance `waiting`, a
    /// hint needs it `ready`; both are fenced on the arming transition.
    fn waiting_matches(&self, event: &LogEvent) -> Vec<(Uuid, WaitKind)> {
        let mut ids: Vec<(Uuid, WaitKind)> = self
            .waits
            .iter()
            .filter(|(id, w)| {
                event.position > w.after
                    && wait_matches(&w.on, event)
                    && self.workflows.get(id).is_some_and(|s| {
                        let wanted = match w.kind {
                            WaitKind::Wait => WorkflowStatus::Waiting,
                            WaitKind::Hint => WorkflowStatus::Ready,
                        };
                        s.rec.meta.status == wanted && s.rec.meta.transitions == w.transition
                    })
            })
            .map(|(id, w)| (*id, w.kind))
            .collect();
        ids.sort_by_key(|(id, _)| *id);
        ids
    }

    fn apply_wake_event(&mut self, event: &LogEvent, now: DateTime<Utc>) -> u64 {
        let ids = self.waiting_matches(event);
        for (id, kind) in &ids {
            match kind {
                WaitKind::Wait => self.wake_instance(*id, event, now),
                WaitKind::Hint => self.nudge_instance(*id, now),
            }
        }
        ids.len() as u64
    }
}

impl MemFlowStore {
    /// An empty store whose logged events are stamped by the system clock.
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty store whose logged events are stamped by `clock` (use the worker's clock).
    pub fn with_clock(clock: impl Clock) -> Self {
        let (log_signal, _) = watch::channel(0);
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(MemState::default()),
                log_signal,
                commit_lock: tokio::sync::Mutex::new(()),
                clock: Arc::new(clock),
            }),
        }
    }

    /// An event store for aggregate `A` whose commits append to this store's log.
    pub fn event_store<A: Aggregate>(&self) -> MemEventStore<A> {
        MemEventStore {
            inner: Arc::new(MemStore::default()),
            flow: self.clone(),
            commands: Arc::default(),
        }
    }

    /// A snapshot of the log, for assertions.
    pub fn log(&self) -> Vec<LogEvent> {
        self.shared.lock().log.clone()
    }

    /// Snapshot of every workflow instance, for assertions.
    pub fn instances(&self) -> Vec<WorkflowRecord> {
        let mut all: Vec<WorkflowRecord> = self
            .shared
            .lock()
            .workflows
            .values()
            .map(|r| r.rec.clone())
            .collect();
        all.sort_by_key(|r| (r.meta.created_at, r.meta.id));
        all
    }

    /// Snapshot of every deadline, for assertions.
    pub fn deadlines(&self) -> Vec<DeadlineRecord> {
        let mut all: Vec<DeadlineRecord> = self
            .shared
            .lock()
            .deadlines
            .values()
            .map(|r| r.rec.clone())
            .collect();
        all.sort_by_key(|r| (r.due_at, r.id));
        all
    }

    fn append_envelopes<A: Aggregate>(
        &self,
        envelopes: &[EventEnvelope<A>],
    ) -> Result<(), AggregateError<A::Error>> {
        let serialized = envelopes
            .iter()
            .map(SerializedEvent::try_from)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| AggregateError::UnexpectedError(Box::new(e)))?;
        let at = stored_instant(self.shared.clock.now());
        self.shared.lock().append(serialized, at);
        self.shared.log_signal.send_modify(|v| *v += 1);
        Ok(())
    }
}

fn ready<'a, T: Send + 'a>(value: T) -> BoxFuture<'a, T> {
    futures::future::ready(value).boxed()
}

impl FlowStore for MemFlowStore {
    fn begin_subscription<'a>(
        &'a self,
        name: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn SubscriptionTx>>, FlowError>> {
        let mut st = self.shared.lock();
        let row = st.subs.entry(name.to_owned()).or_default();
        if row.locked || row.parked || row.retry_at.is_some_and(|at| at > now) {
            return ready(Ok(None));
        }
        row.locked = true;
        let checkpoint = row.position;
        drop(st);
        let tx: Box<dyn SubscriptionTx> = Box::new(MemTx {
            shared: Arc::clone(&self.shared),
            name: name.to_owned(),
            now,
            checkpoint,
            advanced: None,
            ops: Vec::new(),
            dl_overlay: HashMap::new(),
            spawned: HashSet::new(),
            finished: false,
        });
        ready(Ok(Some(tx)))
    }

    fn wait_for_log(&self, max: Duration) -> BoxFuture<'_, ()> {
        let mut rx = self.shared.log_signal.subscribe();
        Box::pin(async move {
            let _ = tokio::time::timeout(max, rx.changed()).await;
        })
    }

    fn record_subscription_failure<'a>(
        &'a self,
        name: &'a str,
        at: LogPosition,
        failure: SubscriptionFailure<'a>,
    ) -> BoxFuture<'a, Result<FailureOutcome, FlowError>> {
        let mut st = self.shared.lock();
        let row = st.subs.entry(name.to_owned()).or_default();
        // A consumer that holds the lock is about to advance (or roll back and fail again
        // itself): this failure is stale just like one behind a moved checkpoint.
        if row.position != at || row.locked {
            return ready(Ok(FailureOutcome::Stale));
        }
        let attempts = row.attempts + 1;
        let parked = failure.park_now || failure.policy.exhausted(attempts);
        let retry_at = if failure.park_now {
            failure.now
        } else {
            failure.policy.retry_at(failure.now, attempts)
        };
        row.attempts = attempts;
        row.last_error = Some(failure.error.to_owned());
        row.retry_at = Some(retry_at);
        row.parked = parked;
        ready(Ok(FailureOutcome::Recorded {
            attempts,
            parked,
            retry_at,
        }))
    }

    fn subscription<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SubscriptionInfo>, FlowError>> {
        let st = self.shared.lock();
        let info = st.subs.get(name).map(|r| SubscriptionInfo {
            name: name.to_owned(),
            position: r.position,
            parked: r.parked,
            parked_position: None,
            attempts: r.attempts,
            last_error: r.last_error.clone(),
            retry_at: r.retry_at,
        });
        ready(Ok(info))
    }

    fn latest_position<'a>(
        &'a self,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<LogPosition>, FlowError>> {
        let st = self.shared.lock();
        let newest = st
            .log
            .iter()
            .filter(|e| e.aggregate_type == aggregate_type && e.aggregate_id == aggregate_id)
            .max_by_key(|e| e.sequence)
            .map(|e| e.position);
        ready(Ok(newest))
    }

    fn write_position<'a>(
        &'a self,
        aggregate_type: &'a str,
        aggregate_id: &'a str,
        write_id: Uuid,
    ) -> BoxFuture<'a, Result<Option<LogPosition>, FlowError>> {
        let st = self.shared.lock();
        let id = write_id.to_string();
        let newest = st
            .log
            .iter()
            .filter(|e| {
                e.aggregate_type == aggregate_type
                    && e.aggregate_id == aggregate_id
                    && e.metadata_str(crate::command::WRITE_ID_KEY) == Some(id.as_str())
            })
            .max_by_key(|e| e.sequence)
            .map(|e| e.position);
        ready(Ok(newest))
    }

    fn resume_subscription<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(), FlowError>> {
        let mut st = self.shared.lock();
        let result = match st.subs.get_mut(name) {
            Some(row) => {
                row.parked = false;
                row.attempts = 0;
                row.retry_at = None;
                Ok(())
            }
            None => Err(FlowError::NotFound(format!("subscription `{name}`"))),
        };
        ready(result)
    }

    fn claim_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
        lease: Duration,
        routes: &'a DueRoutes,
    ) -> BoxFuture<'a, Result<Vec<DueItem>, FlowError>> {
        // Stamps stored below are microsecond instants (see `store::query::stored_instant`).
        let now = stored_instant(now);
        let mut st = self.shared.lock();
        let mut due: Vec<(DateTime<Utc>, bool, Uuid)> = Vec::new();
        for (id, row) in &st.workflows {
            let m = &row.rec.meta;
            if !routes.takes_workflow(&m.workflow) {
                continue;
            }
            let at = match m.status {
                WorkflowStatus::Ready => match m.run_at {
                    Some(at) => (at <= now).then_some(at),
                    None => Some(now),
                },
                WorkflowStatus::Waiting => m.run_at.filter(|at| *at <= now),
                WorkflowStatus::Running => row.claimed_until.filter(|at| *at <= now),
                _ => None,
            };
            if let Some(at) = at {
                due.push((at.min(now), false, *id));
            }
        }
        for (id, row) in &st.deadlines {
            if !routes.takes_deadline(&row.rec.key.kind) {
                continue;
            }
            let at = match row.rec.status {
                DeadlineStatus::Scheduled => Some(row.run_at).filter(|at| *at <= now),
                DeadlineStatus::Delivering => row.claimed_until.filter(|at| *at <= now),
                _ => None,
            };
            if let Some(at) = at {
                due.push((at, true, *id));
            }
        }
        due.sort();
        due.truncate(limit);
        let until = add(now, lease);
        let head = st.head();
        let mut items = Vec::with_capacity(due.len());
        for (_, is_deadline, id) in due {
            let token = Uuid::new_v4();
            if is_deadline {
                let Some(row) = st.deadlines.get_mut(&id) else {
                    continue;
                };
                row.rec.status = DeadlineStatus::Delivering;
                row.rec.attempts += 1;
                row.claim_token = Some(token);
                row.claimed_until = Some(until);
                items.push(DueItem::Deadline {
                    claim: Claim {
                        id,
                        token,
                        attempt: row.rec.attempts,
                    },
                    record: row.rec.clone(),
                });
            } else {
                let expired_wait = st
                    .workflows
                    .get(&id)
                    .is_some_and(|r| r.rec.meta.status == WorkflowStatus::Waiting);
                // A wait that expired, and a hint (the step is about to look at the state
                // anyway), are done.
                st.waits.remove(&id);
                let Some(row) = st.workflows.get_mut(&id) else {
                    continue;
                };
                if expired_wait {
                    // An expired wait starts a new transition: fresh boundary.
                    row.wake = Wake::WaitExpired;
                    row.claim_head = None;
                }
                row.rec.meta.status = WorkflowStatus::Running;
                row.rec.meta.attempts += 1;
                row.rec.meta.updated_at = now;
                row.claim_token = Some(token);
                row.claimed_until = Some(until);
                row.claim_head.get_or_insert(head);
                items.push(DueItem::Workflow {
                    claim: Claim {
                        id,
                        token,
                        attempt: row.rec.meta.attempts,
                    },
                    record: row.rec.clone(),
                    wake: row.wake.clone(),
                });
            }
        }
        ready(Ok(items))
    }

    fn finish_step(
        &self,
        claim: Claim,
        record: StepRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>> {
        let mut st = self.shared.lock();
        ready(finish_step(&mut st, claim, record, stored_instant(now)))
    }

    fn finish_delivery(
        &self,
        claim: Claim,
        record: DeliveryRecord,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<(), FlowError>> {
        let mut st = self.shared.lock();
        ready(finish_delivery(&mut st, claim, record, stored_instant(now)))
    }

    fn instance(&self, id: Uuid) -> BoxFuture<'_, Result<Option<WorkflowRecord>, FlowError>> {
        ready(Ok(self
            .shared
            .lock()
            .workflows
            .get(&id)
            .map(|r| r.rec.clone())))
    }

    fn deadline(&self, id: Uuid) -> BoxFuture<'_, Result<Option<DeadlineRecord>, FlowError>> {
        ready(Ok(self
            .shared
            .lock()
            .deadlines
            .get(&id)
            .map(|r| r.rec.clone())))
    }

    fn operate(
        &self,
        action: OperatorAction,
        now: DateTime<Utc>,
    ) -> BoxFuture<'_, Result<OperationOutcome, FlowError>> {
        let mut st = self.shared.lock();
        ready(operate(&mut st, action, stored_instant(now)))
    }

    fn history(
        &self,
        subject: Uuid,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<HistoryEntry>, FlowError>> {
        let st = self.shared.lock();
        let entries = st
            .history
            .iter()
            .rev()
            .filter(|h| h.subject_id == subject)
            .take(limit)
            .cloned()
            .collect();
        ready(Ok(entries))
    }

    fn list_instances<'a>(
        &'a self,
        filter: &'a InstanceFilter,
    ) -> BoxFuture<'a, Result<InstancePage, FlowError>> {
        let st = self.shared.lock();
        let mut all: Vec<InstanceMeta> = st
            .workflows
            .values()
            .filter(|row| filter.matches(&row.rec.meta))
            .map(|row| row.rec.meta.clone())
            .collect();
        // The listing's order: (created_at, id) descending, the same tuple the keyset compares.
        all.sort_by_key(|meta| std::cmp::Reverse((meta.created_at, meta.id)));
        let limit = filter.page_size();
        let mut next_cursor = None;
        if all.len() > limit {
            all.truncate(limit);
            if let Some(last) = all.last() {
                next_cursor = Some(InstanceCursor::new(last.created_at, last.id));
            }
        }
        ready(Ok(InstancePage::new(all, next_cursor)))
    }

    fn instance_view<'a>(
        &'a self,
        id: Uuid,
        options: &'a InstanceViewOptions,
    ) -> BoxFuture<'a, Result<Option<InstanceView>, FlowError>> {
        let st = self.shared.lock();
        let Some(row) = st.workflows.get(&id) else {
            return ready(Ok(None));
        };
        let history = st
            .history
            .iter()
            .rev()
            .filter(|h| h.subject_id == id)
            .take(options.history_size())
            .map(|e| {
                let detail = options.history_detail.then(|| e.detail.clone());
                HistoryEntry::new(e.at, e.subject_id, &e.kind)
                    .with_step(e.step.clone())
                    .with_detail(detail.unwrap_or(Value::Null))
                    .with_operation_id(e.operation_id)
            })
            .collect();
        ready(Ok(Some(InstanceView::new(
            row.rec.meta.clone(),
            row.rec.state.clone(),
            row.wake.kind().to_owned(),
            history,
        ))))
    }

    fn instance_summary<'a>(
        &'a self,
        workflow: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<InstanceCounts>, FlowError>> {
        let st = self.shared.lock();
        let mut per_workflow: HashMap<String, [u64; 6]> = HashMap::new();
        for row in st.workflows.values() {
            if let Some(wanted) = workflow
                && row.rec.meta.workflow != wanted
            {
                continue;
            }
            let slot = match row.rec.meta.status {
                WorkflowStatus::Ready => 0,
                WorkflowStatus::Running => 1,
                WorkflowStatus::Waiting => 2,
                WorkflowStatus::Completed => 3,
                WorkflowStatus::Failed => 4,
                WorkflowStatus::Cancelled => 5,
            };
            let counts = per_workflow
                .entry(row.rec.meta.workflow.clone())
                .or_default();
            counts[slot] += 1;
        }
        let mut counts: Vec<InstanceCounts> = per_workflow
            .into_iter()
            .map(|(workflow, c)| InstanceCounts::new(workflow, c[0], c[1], c[2], c[3], c[4], c[5]))
            .collect();
        counts.sort_by(|a, b| a.workflow.cmp(&b.workflow));
        ready(Ok(counts))
    }
}

fn finish_step(
    st: &mut MemState,
    claim: Claim,
    record: StepRecord,
    now: DateTime<Utc>,
) -> Result<(), FlowError> {
    let row = st
        .workflows
        .get_mut(&claim.id)
        .ok_or(FlowError::ClaimLost)?;
    if row.claim_token != Some(claim.token) || row.rec.meta.status != WorkflowStatus::Running {
        return Err(FlowError::ClaimLost);
    }
    if matches!(
        &record,
        StepRecord::Advanced {
            next: NextRun::Remote { .. },
            ..
        }
    ) {
        return Err(FlowError::Invalid(
            "remote commands require a durable outbox".into(),
        ));
    }
    row.claim_token = None;
    row.claimed_until = None;
    let meta = &mut row.rec.meta;
    meta.updated_at = now;
    let from_step = meta.step.clone();
    let id = claim.id;
    match record {
        StepRecord::Advanced {
            step,
            state,
            compensating,
            next,
        } => {
            // A poll round: a timer back into the same step with nothing changed. It is not
            // recorded in history (that would be thousands of rows for a long poll); the
            // instance counts it instead.
            let quiet = matches!(next, NextRun::At { .. })
                && meta.step == step
                && meta.compensating == compensating
                && row.rec.state == state;
            meta.step.clone_from(&step);
            meta.compensating = compensating;
            meta.transitions += 1;
            meta.polls = if quiet {
                meta.polls.saturating_add(1)
            } else {
                0
            };
            meta.attempts = 0;
            meta.last_error = None;
            row.rec.state = state;
            let boundary = row.claim_head.take().unwrap_or(LogPosition::START);
            let mut arm: Option<(AwaitSpec, WaitKind)> = None;
            let kind = match next {
                NextRun::Remote { .. } => {
                    return Err(FlowError::Invalid(
                        "remote commands require a durable outbox".into(),
                    ));
                }
                NextRun::Now => {
                    meta.status = WorkflowStatus::Ready;
                    meta.run_at = Some(now);
                    row.wake = Wake::Continued;
                    "now"
                }
                NextRun::At { at, wake_on } => {
                    meta.status = WorkflowStatus::Ready;
                    meta.run_at = Some(stored_instant(at));
                    row.wake = Wake::Timer;
                    arm = wake_on.map(|on| (on, WaitKind::Hint));
                    "timer"
                }
                NextRun::Wait { on, until } => {
                    meta.status = WorkflowStatus::Waiting;
                    meta.run_at = until.map(stored_instant);
                    row.wake = Wake::WaitExpired;
                    arm = Some((on, WaitKind::Wait));
                    "wait"
                }
            };
            let detail = json!({ "from": from_step, "to": step, "next": kind });
            let transition = meta.transitions;
            if !quiet {
                st.history(now, id, "step.advanced", Some(step), detail, None);
            }
            if let Some((on, wait_kind)) = arm {
                arm_wait(st, id, wait_kind, on, transition, boundary, now);
            }
        }
        StepRecord::Completed => {
            meta.status = WorkflowStatus::Completed;
            meta.run_at = None;
            meta.transitions += 1;
            meta.attempts = 0;
            meta.last_error = None;
            row.claim_head = None;
            st.history(
                now,
                id,
                "step.completed",
                Some(from_step),
                Value::Null,
                None,
            );
        }
        StepRecord::Failed { error } => {
            meta.status = WorkflowStatus::Failed;
            meta.run_at = None;
            meta.last_error = Some(error.clone());
            st.history(
                now,
                id,
                "step.failed",
                Some(from_step),
                json!({ "error": error, "attempt": claim.attempt }),
                None,
            );
        }
        StepRecord::Retry { error, run_at } => {
            meta.status = WorkflowStatus::Ready;
            meta.run_at = Some(stored_instant(run_at));
            meta.last_error = Some(error.clone());
            st.history(
                now,
                id,
                "step.retry",
                Some(from_step),
                json!({ "error": error, "attempt": claim.attempt, "run_at": run_at }),
                None,
            );
        }
    }
    Ok(())
}

/// Registers the wait (or wake-up hint) of a freshly advanced instance. Events committed after
/// the transition's event boundary (its first claim) that the wait matcher has already passed
/// would otherwise be missed (the step's own command usually produces the awaited event), so
/// they wake the instance right away: a wait is woken with the event, a hint makes the instance
/// due now and leaves no row behind.
fn arm_wait(
    st: &mut MemState,
    id: Uuid,
    kind: WaitKind,
    on: AwaitSpec,
    transition: u64,
    boundary: LogPosition,
    now: DateTime<Utc>,
) {
    let matched_to = st
        .subs
        .get(WAITS_SUBSCRIPTION)
        .map_or(LogPosition::START, |s| s.position);
    let missed = st
        .log
        .iter()
        .find(|e| e.position > boundary && e.position <= matched_to && wait_matches(&on, e))
        .cloned();
    st.waits.insert(
        id,
        WaitRow {
            kind,
            on,
            transition,
            after: boundary,
        },
    );
    if let Some(event) = missed {
        match kind {
            WaitKind::Wait => st.wake_instance(id, &event, now),
            WaitKind::Hint => st.nudge_instance(id, now),
        }
    }
}

fn finish_delivery(
    st: &mut MemState,
    claim: Claim,
    record: DeliveryRecord,
    now: DateTime<Utc>,
) -> Result<(), FlowError> {
    let row = st
        .deadlines
        .get_mut(&claim.id)
        .ok_or(FlowError::ClaimLost)?;
    if row.claim_token != Some(claim.token) {
        return Err(FlowError::ClaimLost);
    }
    let generation = match &record {
        DeliveryRecord::Delivered { generation, .. }
        | DeliveryRecord::Rescheduled { generation, .. }
        | DeliveryRecord::Retry { generation, .. }
        | DeliveryRecord::Failed { generation, .. } => *generation,
    };
    if row.rec.generation != generation || row.rec.status != DeadlineStatus::Delivering {
        // Rescheduled (or otherwise moved on) while this worker was delivering: leave the
        // newer schedule alone and only note it.
        let current = row.rec.generation;
        st.history(
            now,
            claim.id,
            "deadline.stale_delivery",
            None,
            json!({ "delivered_generation": generation, "current_generation": current }),
            None,
        );
        return Ok(());
    }
    row.claim_token = None;
    row.claimed_until = None;
    let (kind, detail) = match record {
        DeliveryRecord::Delivered { outcome, .. } => {
            row.rec.status = DeadlineStatus::Delivered;
            row.rec.last_error = None;
            (
                "deadline.delivered",
                json!({ "outcome": outcome, "generation": generation }),
            )
        }
        DeliveryRecord::Rescheduled { due_at, .. } => {
            row.rec.status = DeadlineStatus::Scheduled;
            row.rec.due_at = stored_instant(due_at);
            row.run_at = stored_instant(due_at);
            row.rec.attempts = 0;
            row.rec.round += 1;
            (
                "deadline.rescheduled",
                json!({ "due_at": due_at, "generation": generation, "round": row.rec.round }),
            )
        }
        DeliveryRecord::Retry { error, run_at, .. } => {
            row.rec.status = DeadlineStatus::Scheduled;
            row.run_at = stored_instant(run_at);
            row.rec.last_error = Some(error.clone());
            (
                "deadline.retry",
                json!({ "error": error, "run_at": run_at, "attempt": claim.attempt }),
            )
        }
        DeliveryRecord::Failed { error, .. } => {
            row.rec.status = DeadlineStatus::Failed;
            row.rec.last_error = Some(error.clone());
            (
                "deadline.failed",
                json!({ "error": error, "attempt": claim.attempt }),
            )
        }
    };
    st.history(now, claim.id, kind, None, detail, None);
    Ok(())
}

fn operate(
    st: &mut MemState,
    action: OperatorAction,
    now: DateTime<Utc>,
) -> Result<OperationOutcome, FlowError> {
    if let Some(prev) = st
        .history
        .iter()
        .find(|e| e.operation_id == Some(action.operation_id))
    {
        let kind = match &action.operation {
            Operation::Retry => "operator.retry",
            Operation::Advance { .. } => "operator.advance",
            Operation::Terminate { .. } => "operator.terminate",
            Operation::Restart => "operator.restart",
        };
        if prev.subject_id != action.instance_id || prev.kind != kind {
            return Err(FlowError::Invalid(format!(
                "operation id {} was already used for {} on instance {}",
                action.operation_id, prev.kind, prev.subject_id
            )));
        }
        return Ok(OperationOutcome::AlreadyApplied);
    }
    let id = action.instance_id;
    let row = st
        .workflows
        .get_mut(&id)
        .ok_or_else(|| FlowError::NotFound(id.to_string()))?;
    let status = row.rec.meta.status;
    let from_step = row.rec.meta.step.clone();
    let (kind, detail) = match action.operation {
        Operation::Retry => {
            match status {
                WorkflowStatus::Completed | WorkflowStatus::Cancelled => {
                    return Err(FlowError::Invalid(format!(
                        "cannot retry a {} instance",
                        status.as_str()
                    )));
                }
                WorkflowStatus::Waiting => {
                    // Keep the armed wait and its expiry.
                }
                WorkflowStatus::Ready | WorkflowStatus::Running | WorkflowStatus::Failed => {
                    row.rec.meta.status = WorkflowStatus::Ready;
                    row.rec.meta.run_at = Some(now);
                    row.rec.meta.attempts = 0;
                    row.claim_token = None;
                    row.claimed_until = None;
                    // Same logical transition: `claim_head` (the event boundary) is kept.
                    // A wake-up hint is moot: the step runs now.
                    st.waits.remove(&id);
                }
            }
            ("operator.retry", json!({ "from_status": status.as_str() }))
        }
        Operation::Advance { step, state } => {
            row.rec.meta.step.clone_from(&step);
            row.rec.state = state;
            row.rec.meta.compensating = false;
            row.rec.meta.status = WorkflowStatus::Ready;
            row.rec.meta.run_at = Some(now);
            row.rec.meta.attempts = 0;
            row.rec.meta.last_error = None;
            // A new logical transition: a new command id, and any wait armed under the old
            // count is fenced.
            row.rec.meta.transitions += 1;
            row.rec.meta.polls = 0;
            row.wake = Wake::Continued;
            row.claim_token = None;
            row.claim_head = None;
            row.claimed_until = None;
            st.waits.remove(&id);
            ("operator.advance", json!({ "from": from_step, "to": step }))
        }
        Operation::Terminate { reason } => {
            if matches!(
                status,
                WorkflowStatus::Completed | WorkflowStatus::Cancelled
            ) {
                return Err(FlowError::Invalid(format!(
                    "cannot terminate a {} instance",
                    status.as_str()
                )));
            }
            row.rec.meta.status = WorkflowStatus::Cancelled;
            row.rec.meta.run_at = None;
            row.claim_token = None;
            row.claim_head = None;
            row.claimed_until = None;
            st.waits.remove(&id);
            ("operator.terminate", json!({ "reason": reason }))
        }
        Operation::Restart => {
            row.rec.meta.step.clone_from(&row.initial_step);
            row.rec.state = row.initial_state.clone();
            row.rec.meta.compensating = false;
            row.rec.meta.status = WorkflowStatus::Ready;
            row.rec.meta.run_at = Some(now);
            row.rec.meta.attempts = 0;
            row.rec.meta.last_error = None;
            // As for `Advance`: the initial step must not reuse the failed step's command id.
            row.rec.meta.transitions += 1;
            row.rec.meta.polls = 0;
            row.wake = Wake::Started;
            row.claim_token = None;
            row.claim_head = None;
            row.claimed_until = None;
            let to = row.initial_step.clone();
            st.waits.remove(&id);
            ("operator.restart", json!({ "from": from_step, "to": to }))
        }
    };
    let Some(row) = st.workflows.get_mut(&id) else {
        return Err(FlowError::NotFound(id.to_string()));
    };
    row.rec.meta.updated_at = now;
    let step = row.rec.meta.step.clone();
    let mut detail = detail;
    if let (Some(actor), Some(obj)) = (&action.actor, detail.as_object_mut()) {
        obj.insert("actor".to_owned(), Value::String(actor.clone()));
    }
    st.history(now, id, kind, Some(step), detail, Some(action.operation_id));
    Ok(OperationOutcome::Applied)
}

enum Pending {
    Spawn(SpawnWorkflow),
    Schedule {
        req: ScheduleDeadline,
        generation: u64,
    },
    Cancel(RawDeadlineKey),
    WakeEvent(LogEvent),
}

#[derive(Clone, Copy)]
enum Overlay {
    Scheduled(u64),
    Cancelled,
}

struct MemTx {
    shared: Arc<Shared>,
    name: String,
    now: DateTime<Utc>,
    checkpoint: LogPosition,
    advanced: Option<LogPosition>,
    ops: Vec<Pending>,
    dl_overlay: HashMap<Uuid, Overlay>,
    spawned: HashSet<Uuid>,
    finished: bool,
}

impl MemTx {
    fn release(&mut self) {
        if !self.finished {
            self.finished = true;
            let mut st = self.shared.lock();
            if let Some(row) = st.subs.get_mut(&self.name) {
                row.locked = false;
            }
        }
    }
}

impl Drop for MemTx {
    fn drop(&mut self) {
        self.release();
    }
}

impl TxOps for MemTx {
    fn now(&self) -> DateTime<Utc> {
        self.now
    }

    fn spawn_workflow(&mut self, req: SpawnWorkflow) -> BoxFuture<'_, Result<bool, FlowError>> {
        let exists =
            self.spawned.contains(&req.id) || self.shared.lock().workflows.contains_key(&req.id);
        if !exists {
            self.spawned.insert(req.id);
            self.ops.push(Pending::Spawn(req));
        }
        ready(Ok(!exists))
    }

    fn schedule_deadline(
        &mut self,
        req: ScheduleDeadline,
    ) -> BoxFuture<'_, Result<ScheduledDeadline, FlowError>> {
        let id = req.key.stable_id();
        let committed = self
            .shared
            .lock()
            .deadlines
            .get(&id)
            .map_or(0, |d| d.rec.generation);
        let base = match self.dl_overlay.get(&id) {
            Some(Overlay::Scheduled(g)) => *g,
            Some(Overlay::Cancelled) => committed.max(self.max_overlay_generation(id)),
            None => committed,
        };
        let generation = base + 1;
        self.dl_overlay.insert(id, Overlay::Scheduled(generation));
        self.ops.push(Pending::Schedule { req, generation });
        ready(Ok(ScheduledDeadline { id, generation }))
    }

    fn cancel_deadline(&mut self, key: RawDeadlineKey) -> BoxFuture<'_, Result<bool, FlowError>> {
        let id = key.stable_id();
        let pending = match self.dl_overlay.get(&id) {
            Some(Overlay::Scheduled(_)) => true,
            Some(Overlay::Cancelled) => false,
            None => self.shared.lock().deadlines.get(&id).is_some_and(|d| {
                matches!(
                    d.rec.status,
                    DeadlineStatus::Scheduled | DeadlineStatus::Delivering
                )
            }),
        };
        if pending {
            self.dl_overlay.insert(id, Overlay::Cancelled);
            self.ops.push(Pending::Cancel(key));
        }
        ready(Ok(pending))
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

impl MemTx {
    /// Highest generation this transaction has already handed out for `id`.
    fn max_overlay_generation(&self, id: Uuid) -> u64 {
        self.ops
            .iter()
            .filter_map(|op| match op {
                Pending::Schedule { req, generation } if req.key.stable_id() == id => {
                    Some(*generation)
                }
                _ => None,
            })
            .max()
            .unwrap_or(0)
    }
}

impl SubscriptionTx for MemTx {
    fn checkpoint(&self) -> LogPosition {
        self.checkpoint
    }

    fn read_batch(&mut self, limit: usize) -> BoxFuture<'_, Result<Vec<LogEvent>, FlowError>> {
        let after = self.advanced.unwrap_or(self.checkpoint);
        let st = self.shared.lock();
        // The log is appended in position order under the lock, so it is sorted.
        let start = st.log.partition_point(|e| e.position <= after);
        let batch = st.log[start..].iter().take(limit).cloned().collect();
        drop(st);
        ready(Ok(batch))
    }

    fn wake_waits<'a>(&'a mut self, event: &'a LogEvent) -> BoxFuture<'a, Result<u64, FlowError>> {
        // Matching happens at commit, against the waits that exist then, so a wait armed
        // while this transaction is open is not missed. The count is what matches now.
        let matching = self.shared.lock().waiting_matches(event).len() as u64;
        self.ops.push(Pending::WakeEvent(event.clone()));
        ready(Ok(matching))
    }

    fn advance(&mut self, to: LogPosition) -> BoxFuture<'_, Result<(), FlowError>> {
        self.advanced = Some(to);
        ready(Ok(()))
    }

    fn commit(mut self: Box<Self>) -> BoxFuture<'static, Result<(), FlowError>> {
        // Stored timestamps are microsecond instants (see `store::query::stored_instant`):
        // the same spawn begun at `T` stores the same `created_at` here and on Postgres.
        let now = stored_instant(self.now);
        let mut st = self.shared.lock();
        for op in std::mem::take(&mut self.ops) {
            match op {
                Pending::Spawn(req) => {
                    st.apply_spawn(req, now);
                }
                Pending::Schedule { req, generation } => {
                    st.apply_schedule(req, generation, now);
                }
                Pending::Cancel(key) => {
                    st.apply_cancel(&key, now);
                }
                Pending::WakeEvent(event) => {
                    st.apply_wake_event(&event, now);
                }
            }
        }
        if let Some(row) = st.subs.get_mut(&self.name) {
            if let Some(to) = self.advanced {
                row.position = to;
            }
            if self.advanced.is_some() {
                row.attempts = 0;
                row.last_error = None;
                row.retry_at = None;
            }
        }
        drop(st);
        self.release();
        ready(Ok(()))
    }
}

/// A cqrs-es event store whose commits also append to a [`MemFlowStore`] log.
///
/// It honours the receiver-side idempotency contract ([`crate::idempotency`]): a commit whose
/// metadata carries `flow.command_id` records `(aggregate id, command id)` in the same critical
/// section as the events, and a later commit with the same pair fails with
/// [`DuplicateCommand`] and writes nothing. Commits without the key, and commands that produced
/// no events, are not recorded. (The aggregate type is implicit: one store per aggregate.)
pub struct MemEventStore<A: Aggregate> {
    inner: Arc<MemStore<A>>,
    flow: MemFlowStore,
    /// `(aggregate id, command id)` of every committed command that carried an id.
    commands: Arc<Mutex<HashSet<(String, String)>>>,
}

/// Clones share the events and the command ledger (and append to the same log), so one clone can
/// serve a `CqrsFramework` and another read the aggregate.
impl<A: Aggregate> Clone for MemEventStore<A> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            flow: self.flow.clone(),
            commands: Arc::clone(&self.commands),
        }
    }
}

impl<A: Aggregate> std::fmt::Debug for MemEventStore<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemEventStore")
            .field("aggregate", &A::TYPE)
            .finish_non_exhaustive()
    }
}

impl<A: Aggregate + 'static> EventStore<A> for MemEventStore<A> {
    type AC = <MemStore<A> as EventStore<A>>::AC;

    async fn load_events(
        &self,
        aggregate_id: &str,
    ) -> Result<Vec<EventEnvelope<A>>, AggregateError<A::Error>> {
        self.inner.load_events(aggregate_id).await
    }

    async fn load_aggregate(
        &self,
        aggregate_id: &str,
    ) -> Result<Self::AC, AggregateError<A::Error>> {
        self.inner.load_aggregate(aggregate_id).await
    }

    async fn commit(
        &self,
        events: Vec<A::Event>,
        context: Self::AC,
        metadata: HashMap<String, String>,
    ) -> Result<Vec<EventEnvelope<A>>, AggregateError<A::Error>> {
        let _guard = self.flow.shared.commit_lock.lock().await;
        let command = if events.is_empty() {
            None
        } else {
            metadata
                .get(COMMAND_ID_KEY)
                .map(|id| (context.aggregate_id.clone(), id.clone()))
        };
        if let Some(key) = &command
            && self
                .commands
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(key)
        {
            return Err(AggregateError::UnexpectedError(Box::new(
                DuplicateCommand {
                    aggregate_type: A::TYPE.to_owned(),
                    aggregate_id: key.0.clone(),
                    command_id: key.1.clone(),
                },
            )));
        }
        let envelopes = self.inner.commit(events, context, metadata).await?;
        self.flow.append_envelopes(&envelopes)?;
        if let Some(key) = command {
            self.commands
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key);
        }
        Ok(envelopes)
    }
}
