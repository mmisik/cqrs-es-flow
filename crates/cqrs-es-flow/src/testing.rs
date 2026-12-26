//! Test helpers: given/wake/expect for workflow steps, without a database.
//!
//! [`WorkflowTest`] runs *one* step of a workflow against a [`ManualClock`] and lets you assert
//! the decision it made. To run a whole workflow with timers, use
//! [`MemFlowStore`](crate::MemFlowStore) with a `ManualClock` and
//! [`Worker::run_once`](crate::Worker::run_once).
//!
//! ```
//! # use std::time::Duration;
//! # use cqrs_es_flow::prelude::*;
//! # use cqrs_es_flow::testing::WorkflowTest;
//! # use serde::{Deserialize, Serialize};
//! # pub struct Greeter;
//! # #[derive(Debug, Serialize, Deserialize)]
//! # pub struct Hello { name: String }
//! # #[derive(Debug, Serialize, Deserialize)]
//! # pub struct Bye { name: String }
//! # #[cqrs_es_flow::workflow(name = "greeter", workflow = Greeter)]
//! # #[derive(Debug)]
//! # pub enum Greeting {
//! #     #[start]
//! #     Hello(Hello) = Bye,
//! #     Bye(Bye),
//! # }
//! # impl State<Greeter> for Hello {
//! #     type Next = greeting::HelloNext;
//! #     type Wake = Ticked;
//! #     async fn step(self, _: &Greeter, _: &StepCtx, _: Ticked)
//! #         -> Result<Next<greeting::HelloNext>, StepError> {
//! #         Ok(Next::go(Bye { name: self.name }))
//! #     }
//! # }
//! # impl State<Greeter> for Bye {
//! #     type Next = greeting::ByeNext;
//! #     type Wake = Ticked;
//! #     async fn step(self, _: &Greeter, _: &StepCtx, _: Ticked)
//! #         -> Result<Next<greeting::ByeNext>, StepError> { Ok(Next::done()) }
//! # }
//! # #[tokio::main]
//! # async fn main() {
//! WorkflowTest::new(Greeter)
//!     .given(Greeting::Hello(Hello { name: "ada".into() }))
//!     .wake(Wake::Started)
//!     .await
//!     .expect_step("Bye")
//!     .expect_go();
//! # }
//! ```
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use cqrs_es::{Aggregate, AggregateError, DomainEvent};
use futures::future::BoxFuture;
use uuid::Uuid;

use crate::clock::{Clock, ManualClock};
use crate::command::{Dispatch, Handle};
use crate::error::StepError;
use crate::log::{LogEvent, LogPosition};
use crate::workflow::{AwaitSpec, Next, StepCtx, Transition, Wake, Workflow, WorkflowState};

/// Builds a [`LogEvent`] for aggregate `A`'s event, as the log would hold it.
pub fn log_event<A: Aggregate>(
    aggregate_id: &str,
    sequence: u64,
    event: &A::Event,
    occurred_at: DateTime<Utc>,
) -> LogEvent {
    LogEvent {
        event_id: Some(uuid::Uuid::new_v4()),
        position: LogPosition::new(1, i64::try_from(sequence).unwrap_or(i64::MAX)),
        aggregate_type: A::TYPE.to_owned(),
        aggregate_id: aggregate_id.to_owned(),
        sequence,
        event_type: event.event_type(),
        event_version: event.event_version(),
        payload: serde_json::to_value(event).unwrap_or(serde_json::Value::Null),
        metadata: serde_json::json!({}),
        occurred_at,
        erased: false,
    }
}

/// A command that a [`RecordingDispatch`] received.
///
/// Non-exhaustive: the dispatch builds it.
#[non_exhaustive]
pub struct Recorded<A: Aggregate> {
    /// The aggregate id the command was sent to.
    pub aggregate_id: String,
    /// The command.
    pub command: A::Command,
    /// The metadata the receiving framework would have been given.
    pub metadata: HashMap<String, String>,
}

impl<A: Aggregate> fmt::Debug for Recorded<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Recorded")
            .field("aggregate", &A::TYPE)
            .field("aggregate_id", &self.aggregate_id)
            .field("metadata", &self.metadata)
            .finish_non_exhaustive()
    }
}

/// A fake [`Dispatch`] that records every command and answers from a script.
///
/// Use it behind a [`Handle`] to test code that sends commands without an event store:
///
/// ```
/// # use cqrs_es::{Aggregate, event_sink::EventSink};
/// # use cqrs_es_flow::{DomainEvent, testing::RecordingDispatch};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
/// # enum Ev { Done }
/// # #[derive(Debug, thiserror::Error)] #[error("x")] struct Err;
/// # #[derive(Default, Serialize, Deserialize)] struct Job;
/// # impl Aggregate for Job {
/// #     const TYPE: &'static str = "Job";
/// #     type Command = String; type Event = Ev; type Error = Err; type Services = ();
/// #     async fn handle(&mut self, _: String, _: &(), _: &EventSink<Self>) -> Result<(), Err> { Ok(()) }
/// #     fn apply(&mut self, _: Ev) {}
/// # }
/// # #[tokio::main] async fn main() {
/// let dispatch = RecordingDispatch::<Job>::new();
/// let handle = dispatch.handle();
/// handle.send_to("job-1", "run".to_owned()).await.unwrap();
///
/// let recorded = dispatch.take();
/// assert_eq!(recorded[0].aggregate_id, "job-1");
/// assert_eq!(recorded[0].command, "run");
/// # }
/// ```
pub struct RecordingDispatch<A: Aggregate> {
    recorded: Mutex<Vec<Recorded<A>>>,
    script: Mutex<VecDeque<Result<(), AggregateError<A::Error>>>>,
}

impl<A: Aggregate> fmt::Debug for RecordingDispatch<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecordingDispatch<{}>", A::TYPE)
    }
}

impl<A: Aggregate + 'static> RecordingDispatch<A>
where
    A::Command: Send,
    A::Error: Send,
{
    /// A dispatch with an empty script: every send succeeds.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            recorded: Mutex::new(Vec::new()),
            script: Mutex::new(VecDeque::new()),
        })
    }

    /// Answers for the next sends, in order. When the script is empty, sends succeed.
    pub fn script(&self, results: impl IntoIterator<Item = Result<(), AggregateError<A::Error>>>) {
        self.script
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(results);
    }

    /// Takes everything recorded so far, oldest first.
    pub fn take(&self) -> Vec<Recorded<A>> {
        std::mem::take(
            &mut *self
                .recorded
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// A [`Handle`] that sends to this dispatch.
    pub fn handle(self: &Arc<Self>) -> Handle<A> {
        Handle::from_dispatch(Arc::clone(self) as Arc<dyn Dispatch<A>>)
    }
}

impl<A> Dispatch<A> for RecordingDispatch<A>
where
    A: Aggregate + 'static,
    A::Command: Send,
    A::Error: Send,
{
    fn execute<'a>(
        &'a self,
        aggregate_id: &'a str,
        command: A::Command,
        metadata: HashMap<String, String>,
    ) -> BoxFuture<'a, Result<(), AggregateError<A::Error>>> {
        self.recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Recorded {
                aggregate_id: aggregate_id.to_owned(),
                command,
                metadata,
            });
        let answer = self
            .script
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Ok(()));
        Box::pin(std::future::ready(answer))
    }
}

/// Runs single steps of workflow `S` against a [`ManualClock`].
#[derive(Debug)]
pub struct WorkflowTest<S> {
    workflow: S,
    clock: ManualClock,
    instance_id: Uuid,
}

impl<S: Workflow> WorkflowTest<S> {
    /// A harness around `workflow`.
    pub fn new(workflow: S) -> Self {
        Self {
            workflow,
            clock: ManualClock::default(),
            instance_id: Uuid::nil(),
        }
    }

    /// The clock steps see.
    pub fn clock(&self) -> &ManualClock {
        &self.clock
    }

    /// The workflow under test.
    pub fn workflow(&self) -> &S {
        &self.workflow
    }

    /// Starts a step from `state`.
    pub fn given(&self, state: S::State) -> Given<'_, S> {
        let ctx = StepCtx::new(S::NAME, self.instance_id, state.step(), self.clock.now());
        Given {
            test: self,
            state,
            ctx,
        }
    }
}

/// A step about to run.
#[derive(Debug)]
pub struct Given<'a, S: Workflow> {
    test: &'a WorkflowTest<S>,
    state: S::State,
    ctx: StepCtx,
}

impl<S: Workflow> Given<'_, S> {
    /// Sets the transition count (affects [`StepCtx::command_id`]).
    pub fn transition(mut self, transition: u64) -> Self {
        self.ctx = self.ctx.with_transition(transition);
        self
    }

    /// Sets the attempt.
    pub fn attempt(mut self, attempt: u32) -> Self {
        self.ctx = self.ctx.with_attempt(attempt);
        self
    }

    /// Runs the step with `wake`.
    pub async fn wake(self, wake: Wake) -> Then<S::State> {
        let result = self.test.workflow.step(&self.ctx, self.state, wake).await;
        Then {
            result,
            ctx: self.ctx,
        }
    }

    /// Runs the step woken by `event` on aggregate `A` with id `aggregate_id`.
    pub async fn event<A: Aggregate>(self, aggregate_id: &str, event: A::Event) -> Then<S::State> {
        let now = self.ctx.now();
        self.wake(Wake::Event(log_event::<A>(aggregate_id, 1, &event, now)))
            .await
    }
}

/// The result of a step, with assertions. Assertions panic with a readable message.
#[derive(Debug)]
pub struct Then<T> {
    result: Result<Next<T>, StepError>,
    ctx: StepCtx,
}

impl<T: WorkflowState> Then<T> {
    /// The raw result.
    pub fn result(&self) -> &Result<Next<T>, StepError> {
        &self.result
    }

    /// The context the step ran with (command ids etc.).
    pub fn ctx(&self) -> &StepCtx {
        &self.ctx
    }

    fn next(&self) -> &Next<T> {
        match &self.result {
            Ok(next) => next,
            Err(e) => panic!("step returned an error: {e}"),
        }
    }

    fn describe(&self) -> String {
        match &self.result {
            Err(e) => format!("error: {e}"),
            Ok(n) => match n.transition() {
                Transition::Go(s) => format!("go {}", s.step()),
                Transition::Sleep { state, delay, .. } => {
                    let verb = if state.step() == self.ctx.step() {
                        "poll"
                    } else {
                        "sleep"
                    };
                    format!("{verb} {} for {delay:?}", state.step())
                }
                Transition::Until { state, at, .. } => {
                    format!("until {} at {at}", state.step())
                }
                Transition::Await { state, on, until } => {
                    format!("await {} on {on:?} until {until:?}", state.step())
                }
                Transition::Remote { state, .. } => format!("remote {}", state.step()),
                Transition::Done => "done".to_owned(),
                Transition::Fail(r) => format!("fail: {r}"),
            },
        }
    }

    /// Asserts the next step's name (for go, sleep, until and await).
    pub fn expect_step(self, step: &str) -> Self {
        let actual = self.next().state().map(WorkflowState::step);
        assert_eq!(
            actual,
            Some(step),
            "expected step {step}, got {}",
            self.describe()
        );
        self
    }

    /// Asserts `Next::go`.
    pub fn expect_go(self) -> Self {
        assert!(
            matches!(self.next().transition(), Transition::Go(_)),
            "expected go, got {}",
            self.describe()
        );
        self
    }

    /// Asserts `Next::sleep` with this delay.
    pub fn expect_sleep(self, delay: Duration) -> Self {
        let ok =
            matches!(self.next().transition(), Transition::Sleep { delay: d, .. } if *d == delay);
        assert!(ok, "expected sleep {delay:?}, got {}", self.describe());
        self
    }

    /// Asserts `Next::poll` (a sleep back into the step that just ran) with this interval.
    pub fn expect_poll(self, every: Duration) -> Self {
        let step = self.ctx.step();
        let ok = matches!(
            self.next().transition(),
            Transition::Sleep { state, delay, .. } if *delay == every && state.step() == step
        );
        assert!(ok, "expected poll every {every:?}, got {}", self.describe());
        self
    }

    /// Asserts that the timer the step chose (`poll`, `sleep` or `until`) carries the wake-up
    /// hint `on`: the decision's explicit hint, or else the target state's
    /// [`State::wake_on`](crate::workflow::State::wake_on).
    pub fn expect_wake_on(self, on: &AwaitSpec) -> Self {
        let hint = match self.next().transition() {
            Transition::Sleep { state, wake_on, .. } | Transition::Until { state, wake_on, .. } => {
                wake_on.clone().or_else(|| state.wake_on())
            }
            _ => None,
        };
        assert_eq!(
            hint.as_ref(),
            Some(on),
            "expected wake-up hint {on:?}, got {}",
            self.describe()
        );
        self
    }

    /// Asserts an await on `on`.
    pub fn expect_await(self, on: &AwaitSpec) -> Self {
        let ok = matches!(self.next().transition(), Transition::Await { on: o, .. } if o == on);
        assert!(ok, "expected await on {on:?}, got {}", self.describe());
        self
    }

    /// Asserts `Next::done`.
    pub fn expect_done(self) -> Self {
        assert!(
            matches!(self.next().transition(), Transition::Done),
            "expected done, got {}",
            self.describe()
        );
        self
    }

    /// Asserts `Next::fail`.
    pub fn expect_fail(self) -> Self {
        let ok = matches!(self.next().transition(), Transition::Fail(_));
        assert!(ok, "expected fail, got {}", self.describe());
        self
    }

    /// Asserts a step error.
    pub fn expect_error(self) -> Self {
        assert!(
            self.result.is_err(),
            "expected an error, got {}",
            self.describe()
        );
        self
    }

    /// Inspects the next state.
    pub fn inspect(self, f: impl FnOnce(&T)) -> Self {
        match self.next().state() {
            Some(state) => f(state),
            None => panic!("no next state: {}", self.describe()),
        }
        self
    }

    /// The decision.
    pub fn into_next(self) -> Next<T> {
        match self.result {
            Ok(next) => next,
            Err(e) => panic!("step returned an error: {e}"),
        }
    }
}
