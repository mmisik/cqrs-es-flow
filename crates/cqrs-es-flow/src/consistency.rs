//! Read-your-writes: wait until the subscriptions a read depends on have handled a command's
//! events.
//!
//! A command that returned has committed its events, so [`Consistency::token_for`] gives a
//! [`ConsistencyToken`] at or after each of them. A read then calls [`Consistency::wait`] with the
//! [`Sources`] it depends on: when it returns `Ok`, every source's checkpoint has passed the
//! token, so every handler has seen the command's events and its writes are committed
//! (`docs/notes/runtime.md`, "Read-your-writes").
//!
//! ```
//! use std::sync::Arc;
//! use cqrs_es_flow::MemFlowStore;
//! use cqrs_es_flow::consistency::{Consistency, Sources};
//!
//! let consistency = Consistency::new(Arc::new(MemFlowStore::new()));
//! // Nothing was ever written for this aggregate: there is no token, so nothing to wait for.
//! let token = futures::executor::block_on(consistency.token_for("Order", "o-1")).unwrap();
//! assert!(token.is_none());
//! // A wait names the subscriptions the read depends on, and refuses an empty list.
//! assert!(Sources::new().is_empty());
//! assert_eq!(Sources::new().named("orders").named("orders").iter().count(), 1);
//! ```

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use cqrs_es::Aggregate;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use tokio::time::Instant;
use tracing::Instrument;

use crate::command::Sent;
use crate::error::FlowError;
use crate::event_handler::{EventHandler, TypedEventHandler};
use crate::idempotency::Executed;
use crate::log::LogPosition;
use crate::query::ProjectedView;
use crate::store::FlowStore;
use crate::worker::metric;

/// A log position handed to clients so that a later read waits for it.
///
/// Opaque, and meaningful only against the database that issued it. The text form is
/// `"<tx>.<position>"`, for example `"1234567.890"`; [`Display`](fmt::Display) and
/// [`FromStr`] round-trip it, and so do serde (as that string) and, for ordering, the derived
/// [`Ord`], which compares like [`LogPosition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConsistencyToken(LogPosition);

impl ConsistencyToken {
    /// A token for `position`.
    pub const fn new(position: LogPosition) -> Self {
        Self(position)
    }

    /// The position the token stands for.
    pub const fn position(self) -> LogPosition {
        self.0
    }
}

impl From<LogPosition> for ConsistencyToken {
    fn from(position: LogPosition) -> Self {
        Self::new(position)
    }
}

impl fmt::Display for ConsistencyToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.0.tx, self.0.position)
    }
}

/// A string that is not a [`ConsistencyToken`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid consistency token `{0}`: expected `<tx>.<position>` (two decimal numbers)")]
pub struct InvalidToken(String);

/// Decimal digits only (`u64::from_str` would also accept a leading `+`).
fn digits(part: &str) -> bool {
    !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit())
}

impl FromStr for ConsistencyToken {
    type Err = InvalidToken;

    fn from_str(text: &str) -> Result<Self, InvalidToken> {
        let invalid = || InvalidToken(text.to_owned());
        let (tx, position) = text.split_once('.').ok_or_else(invalid)?;
        if !digits(tx) || !digits(position) {
            return Err(invalid());
        }
        let tx = tx.parse::<u64>().map_err(|_| invalid())?;
        let position = position.parse::<i64>().map_err(|_| invalid())?;
        Ok(Self(LogPosition::new(tx, position)))
    }
}

impl Serialize for ConsistencyToken {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ConsistencyToken {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// The subscriptions a read depends on: every subscription whose writes the read's handler
/// reads. Deduplicated, in insertion order.
///
/// A source missing from the list gives no guarantee for its writes, and a source whose
/// [`Filter`](crate::Filter) excludes the command's events gives none for those events.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sources(Vec<&'static str>);

impl Sources {
    /// No sources yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds the subscription of event handler `H` ([`EventHandler::NAME`]).
    #[must_use]
    pub fn handler<H: EventHandler>(self) -> Self {
        self.named(H::NAME)
    }

    /// Adds the subscription of typed event handler `H` ([`TypedEventHandler::NAME`]).
    #[must_use]
    pub fn typed<A: Aggregate, H: TypedEventHandler<A>>(self) -> Self {
        self.named(H::NAME)
    }

    /// Adds the subscription of view `V` ([`ProjectedView::SUBSCRIPTION`]).
    #[must_use]
    pub fn view<A: Aggregate, V: ProjectedView<A>>(self) -> Self {
        self.named(V::SUBSCRIPTION)
    }

    /// Adds the subscription called `name`.
    #[must_use]
    pub fn named(mut self, name: &'static str) -> Self {
        if !self.0.contains(&name) {
            self.0.push(name);
        }
        self
    }

    /// Whether there are no sources. [`Consistency::wait`] refuses an empty list.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The subscription names, in insertion order.
    pub fn iter(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.0.iter().copied()
    }
}

/// Why [`Consistency::wait`] did not return `Ok`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WaitError {
    /// The source list was empty. A wait on nothing would say nothing, so it is refused.
    #[error("no sources to wait for")]
    NoSources,
    /// A source is parked on a failing event, so it will not catch up until an operator
    /// resumes it.
    #[error("subscription `{name}` is parked: {last_error:?}")]
    SourceParked {
        /// The subscription.
        name: &'static str,
        /// Its last error, if it recorded one.
        last_error: Option<String>,
    },
    /// A source has no checkpoint row at the deadline: it never started (is its worker
    /// running?) or the name is wrong.
    #[error("subscription `{name}` does not exist")]
    UnknownSource {
        /// The subscription.
        name: &'static str,
    },
    /// Not consistent at the deadline: every source answered, and some were still behind.
    #[error("not consistent after {waited:?}: {behind:?}")]
    Timeout {
        /// How long the wait lasted.
        waited: Duration,
        /// The sources still behind, with their checkpoints at their last poll.
        behind: Vec<(&'static str, LogPosition)>,
    },
    /// The store did not answer: at the deadline, a source's last poll had failed.
    #[error(transparent)]
    Flow(#[from] FlowError),
}

impl WaitError {
    /// The `outcome` label of the wait metric.
    fn outcome(result: &Result<(), Self>) -> &'static str {
        match result {
            Ok(()) => "ok",
            Err(Self::NoSources) => "no_sources",
            Err(Self::SourceParked { .. }) => "parked",
            Err(Self::UnknownSource { .. }) => "unknown",
            Err(Self::Timeout { .. }) => "timeout",
            Err(Self::Flow(_)) => "error",
        }
    }
}

/// The deadline used when `now + timeout` does not fit an `Instant`: about 30 years, which every
/// platform's `Instant` can represent (tokio uses the same bound for its own far future).
const FAR_FUTURE: Duration = Duration::from_secs(86_400 * 365 * 30);

/// Polling schedule: the first delay, doubling up to `max`.
#[derive(Clone, Copy, Debug)]
struct PollConfig {
    first: Duration,
    max: Duration,
}

/// What the latest poll of one source said.
enum Status {
    /// Not polled yet.
    Pending,
    /// Its checkpoint is at or past the target (I11). Never polled again.
    Done,
    /// Checkpoint before the target.
    Behind(LogPosition),
    /// No checkpoint row.
    Missing,
    /// The poll failed (`.0` orders failures by time).
    Failing(u64, FlowError),
}

/// Waits for subscriptions to reach a position. Cheap to clone.
#[derive(Clone)]
pub struct Consistency {
    store: Arc<dyn FlowStore>,
    timeout: Duration,
    poll: PollConfig,
}

impl fmt::Debug for Consistency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consistency")
            .field("timeout", &self.timeout)
            .field("poll", &self.poll)
            .finish_non_exhaustive()
    }
}

impl Consistency {
    /// A waiter over `store`: timeout 5 s, polling every 2 ms and backing off (doubling) to 50 ms.
    ///
    /// The default timeout equals [`WorkerConfig::batch_budget`](crate::WorkerConfig): a
    /// subscription only reads rows below the xmin horizon, and one in-flight batch anywhere in
    /// the database can hold the horizon, and so a wait, for that long. Choose the timeout from
    /// the caller's own deadline ([`with_timeout`](Self::with_timeout)), and expect
    /// [`WaitError::Timeout`] on a busy system; the caller can fall back to a read that does not
    /// wait.
    pub fn new(store: Arc<dyn FlowStore>) -> Self {
        Self {
            store,
            timeout: Duration::from_secs(5),
            poll: PollConfig {
                first: Duration::from_millis(2),
                max: Duration::from_millis(50),
            },
        }
    }

    /// How long [`wait`](Self::wait) may take before it gives up. A timeout too large to add to
    /// the current time (such as `Duration::MAX`) is capped at about 30 years.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the polling schedule. For tests.
    #[doc(hidden)]
    #[must_use]
    pub fn with_poll(mut self, first: Duration, max: Duration) -> Self {
        self.poll = PollConfig { first, max };
        self
    }

    /// The token for everything aggregate `aggregate_type/aggregate_id` has committed so far
    /// ([`FlowStore::latest_position`]), or `None` if it has committed nothing: there is nothing
    /// to wait for.
    ///
    /// # Errors
    ///
    /// The store's error, including [`FlowError::Invalid`] from a store that does not implement
    /// `latest_position`, or that finds the aggregate's events missing from its log (Postgres:
    /// capture is disabled on their events table), so that "no events" is never reported for
    /// events that never reached the log.
    pub async fn token_for(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<Option<ConsistencyToken>, FlowError> {
        Ok(self
            .store
            .latest_position(aggregate_type, aggregate_id)
            .await?
            .map(ConsistencyToken::new))
    }

    /// The token for the write `sent` reports: what to hand to a client (for example in a
    /// response header) after a command, so that its next read can wait for it
    /// ([`QueryHandle::ask_after`](crate::query::QueryHandle::ask_after)).
    ///
    /// * A send that ran and names its write ([`Sent::write_id`], every [`Handle`](crate::Handle)
    ///   send does): the position of that write's own newest event
    ///   ([`FlowStore::write_position`]). Another command's events, earlier or later, do not
    ///   change it. `None` if the command produced no events: nothing to wait for.
    /// * A duplicate, or a `Sent` built without a write id: [`token_for`](Self::token_for) of
    ///   the aggregate, resolved now. It may be later than the command's own events, which only
    ///   lengthens a wait; `None` if the aggregate has no events.
    ///
    /// Neither answers "nothing to wait for" for events the log missed: on Postgres both lookups
    /// compare with the captured events tables and fail with [`FlowError::Invalid`] (SQLSTATE
    /// `FLW04`) when capture missed the write, instead of returning `None` or an older position.
    ///
    /// # Errors
    ///
    /// The store's error, including [`FlowError::Invalid`] from a store that does not implement
    /// the lookup or does not capture the writes.
    pub async fn token(&self, sent: &Sent) -> Result<Option<ConsistencyToken>, FlowError> {
        match (sent.executed, sent.write_id) {
            (Executed::Applied, Some(write_id)) => Ok(self
                .store
                .write_position(sent.aggregate_type, &sent.aggregate_id, write_id)
                .await?
                .map(ConsistencyToken::new)),
            // A duplicate wrote nothing now: its events are the original send's, which this
            // `Sent` cannot name, so wait for everything the aggregate has.
            _ => {
                self.token_for(sent.aggregate_type, &sent.aggregate_id)
                    .await
            }
        }
    }

    /// Waits until every source's checkpoint is at or past `target`.
    ///
    /// Returns `Ok` only if, for every source, its stored checkpoint was `>= target` at some
    /// instant during the call (I11); never for an empty list. Takes at most the timeout plus one
    /// poll interval: a store call still running at the deadline is abandoned. A store error does
    /// not end the wait; at the deadline a source whose last poll failed makes it
    /// [`WaitError::Flow`].
    ///
    /// What `Ok` means holds under three preconditions. The handler reads from the primary (or
    /// a synchronously replicated standby), because a replica can lag a checkpoint the wait has
    /// seen; so does this `Consistency`'s own store, because a token resolved on a lagging
    /// replica ([`token_for`](Self::token_for)) can be older than the command, and the wait
    /// then passes early. A checkpoint passing an event means the handler returned `Ok` for it,
    /// so work it started asynchronously is not waited for. And `sources` lists every
    /// subscription whose writes the read touches.
    ///
    /// # Errors
    ///
    /// [`WaitError`]: no sources, a parked or unknown source, a timeout, or a store failure.
    pub async fn wait(&self, sources: &Sources, target: ConsistencyToken) -> Result<(), WaitError> {
        let span = tracing::info_span!(
            "flow.consistency.wait",
            %target,
            sources = ?sources.0,
            waited_ms = tracing::field::Empty,
            outcome = tracing::field::Empty,
        );
        let started = Instant::now();
        let result = self
            .poll_sources(sources, target, started)
            .instrument(span.clone())
            .await;
        let waited = started.elapsed();
        let outcome = WaitError::outcome(&result);
        span.record(
            "waited_ms",
            u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
        );
        span.record("outcome", outcome);
        metrics::histogram!(metric::CONSISTENCY_WAIT, "outcome" => outcome)
            .record(waited.as_secs_f64());
        result
    }

    async fn poll_sources(
        &self,
        sources: &Sources,
        target: ConsistencyToken,
        started: Instant,
    ) -> Result<(), WaitError> {
        if sources.is_empty() {
            return Err(WaitError::NoSources);
        }
        let target = target.position();
        // A timeout too large for an `Instant` (`Duration::MAX`) means "no deadline" in practice.
        let deadline = started
            .checked_add(self.timeout)
            .unwrap_or_else(|| started + FAR_FUTURE);
        let mut delay = self.poll.first;
        let mut status: Vec<(&'static str, Status)> =
            sources.iter().map(|n| (n, Status::Pending)).collect();
        let mut failures = 0_u64;
        loop {
            for (name, status) in &mut status {
                if matches!(status, Status::Done) {
                    continue;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                let answer = tokio::time::timeout(remaining, self.store.subscription(name)).await;
                *status = match answer {
                    Ok(Ok(Some(info))) if info.position >= target => Status::Done,
                    Ok(Ok(Some(info)))
                        if info.parked && info.parked_position.is_none_or(|p| p < target) =>
                    {
                        return Err(WaitError::SourceParked {
                            name,
                            last_error: info.last_error,
                        });
                    }
                    Ok(Ok(Some(info))) => Status::Behind(info.position),
                    Ok(Ok(None)) => Status::Missing,
                    Ok(Err(error)) => {
                        tracing::debug!(source = *name, %error, "consistency poll failed");
                        failures += 1;
                        Status::Failing(failures, error)
                    }
                    Err(_elapsed) => {
                        tracing::debug!(source = *name, "consistency poll cut off at the deadline");
                        failures += 1;
                        Status::Failing(
                            failures,
                            FlowError::Invalid(format!(
                                "polling subscription `{name}` did not answer before the deadline"
                            )),
                        )
                    }
                };
            }
            if status.iter().all(|(_, s)| matches!(s, Status::Done)) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Self::give_up(status, started.elapsed()));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(delay.min(remaining)).await;
            // A final zero-budget database poll would replace a known
            // missing/behind status with a spurious storage failure.
            if Instant::now() >= deadline {
                return Err(Self::give_up(status, started.elapsed()));
            }
            delay = (delay * 2).min(self.poll.max);
        }
    }

    /// The error at the deadline: an unknown source first, then a failed poll, else behind.
    fn give_up(status: Vec<(&'static str, Status)>, waited: Duration) -> WaitError {
        if let Some((name, _)) = status.iter().find(|(_, s)| matches!(s, Status::Missing)) {
            return WaitError::UnknownSource { name };
        }
        let mut latest: Option<(u64, FlowError)> = None;
        let mut behind = Vec::new();
        for (name, s) in status {
            match s {
                Status::Failing(n, error) if latest.as_ref().is_none_or(|(m, _)| n > *m) => {
                    latest = Some((n, error));
                }
                Status::Behind(position) => behind.push((name, position)),
                _ => {}
            }
        }
        match latest {
            Some((_, error)) => WaitError::Flow(error),
            None => WaitError::Timeout { waited, behind },
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::too_many_lines)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    use chrono::{DateTime, Utc};
    use futures::future::BoxFuture;
    use uuid::Uuid;

    use super::*;
    use crate::store::{
        Claim, DeadlineRecord, DeliveryRecord, DueItem, FailureOutcome, HistoryEntry,
        OperationOutcome, OperatorAction, StepRecord, SubscriptionFailure, SubscriptionInfo,
        SubscriptionTx, WorkflowRecord,
    };

    fn pos(tx: u64, position: i64) -> LogPosition {
        LogPosition::new(tx, position)
    }

    fn token(tx: u64, position: i64) -> ConsistencyToken {
        ConsistencyToken::new(pos(tx, position))
    }

    /// One scripted answer of `subscription`.
    #[derive(Clone)]
    enum Answer {
        At(LogPosition),
        Parked(LogPosition, &'static str),
        Missing,
        Fail,
        Hang,
    }

    /// A store that only answers `subscription` (from a script: each call takes the next answer,
    /// the last one repeats) and counts the calls per name.
    #[derive(Default)]
    struct Fake {
        script: Mutex<HashMap<&'static str, VecDeque<Answer>>>,
        calls: Mutex<HashMap<String, usize>>,
    }

    impl Fake {
        fn with(answers: &[(&'static str, Vec<Answer>)]) -> Arc<Self> {
            let fake = Self::default();
            for (name, list) in answers {
                fake.script
                    .lock()
                    .unwrap()
                    .insert(name, list.iter().cloned().collect());
            }
            Arc::new(fake)
        }

        fn calls(&self, name: &str) -> usize {
            self.calls.lock().unwrap().get(name).copied().unwrap_or(0)
        }
    }

    impl FlowStore for Fake {
        fn subscription<'a>(
            &'a self,
            name: &'a str,
        ) -> BoxFuture<'a, Result<Option<SubscriptionInfo>, FlowError>> {
            *self
                .calls
                .lock()
                .unwrap()
                .entry(name.to_owned())
                .or_default() += 1;
            let answer = {
                let mut script = self.script.lock().unwrap();
                match script.get_mut(name) {
                    Some(list) if list.len() > 1 => list.pop_front(),
                    Some(list) => list.front().cloned(),
                    None => Some(Answer::Missing),
                }
            };
            Box::pin(async move {
                match answer.unwrap() {
                    Answer::At(p) => Ok(Some(SubscriptionInfo::new(name, p))),
                    Answer::Parked(p, why) => Ok(Some(
                        SubscriptionInfo::new(name, p)
                            .with_parked(true)
                            .with_last_error(Some(why.to_owned())),
                    )),
                    Answer::Missing => Ok(None),
                    Answer::Fail => Err(FlowError::Invalid("store down".into())),
                    Answer::Hang => futures::future::pending().await,
                }
            })
        }

        fn begin_subscription<'a>(
            &'a self,
            _: &'a str,
            _: DateTime<Utc>,
        ) -> BoxFuture<'a, Result<Option<Box<dyn SubscriptionTx>>, FlowError>> {
            unimplemented!()
        }
        fn wait_for_log(&self, _: Duration) -> BoxFuture<'_, ()> {
            unimplemented!()
        }
        fn record_subscription_failure<'a>(
            &'a self,
            _: &'a str,
            _: LogPosition,
            _: SubscriptionFailure<'a>,
        ) -> BoxFuture<'a, Result<FailureOutcome, FlowError>> {
            unimplemented!()
        }
        fn resume_subscription<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), FlowError>> {
            unimplemented!()
        }
        fn claim_due<'a>(
            &'a self,
            _: DateTime<Utc>,
            _: usize,
            _: Duration,
            _: &'a crate::store::DueRoutes,
        ) -> BoxFuture<'a, Result<Vec<DueItem>, FlowError>> {
            unimplemented!()
        }
        fn finish_step(
            &self,
            _: Claim,
            _: StepRecord,
            _: DateTime<Utc>,
        ) -> BoxFuture<'_, Result<(), FlowError>> {
            unimplemented!()
        }
        fn finish_delivery(
            &self,
            _: Claim,
            _: DeliveryRecord,
            _: DateTime<Utc>,
        ) -> BoxFuture<'_, Result<(), FlowError>> {
            unimplemented!()
        }
        fn instance(&self, _: Uuid) -> BoxFuture<'_, Result<Option<WorkflowRecord>, FlowError>> {
            unimplemented!()
        }
        fn deadline(&self, _: Uuid) -> BoxFuture<'_, Result<Option<DeadlineRecord>, FlowError>> {
            unimplemented!()
        }
        fn operate(
            &self,
            _: OperatorAction,
            _: DateTime<Utc>,
        ) -> BoxFuture<'_, Result<OperationOutcome, FlowError>> {
            unimplemented!()
        }
        fn history(
            &self,
            _: Uuid,
            _: usize,
        ) -> BoxFuture<'_, Result<Vec<HistoryEntry>, FlowError>> {
            unimplemented!()
        }
    }

    fn consistency(fake: &Arc<Fake>) -> Consistency {
        Consistency::new(fake.clone())
            .with_timeout(Duration::from_millis(500))
            .with_poll(Duration::from_millis(10), Duration::from_millis(40))
    }

    fn one(name: &'static str) -> Sources {
        Sources::new().named(name)
    }

    #[tokio::test]
    async fn empty_sources_are_refused() {
        // I12
        let fake = Fake::with(&[]);
        let err = consistency(&fake)
            .wait(&Sources::new(), token(1, 1))
            .await
            .unwrap_err();
        assert!(matches!(err, WaitError::NoSources), "{err:?}");
    }

    #[tokio::test]
    async fn a_source_already_past_is_one_poll_each() {
        // I11
        let fake = Fake::with(&[
            ("a", vec![Answer::At(pos(5, 9))]),
            ("b", vec![Answer::At(pos(9, 1))]),
        ]);
        consistency(&fake)
            .wait(&Sources::new().named("a").named("b"), token(5, 9))
            .await
            .unwrap();
        assert_eq!((fake.calls("a"), fake.calls("b")), (1, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn catching_up_on_the_third_poll_is_ok_and_done_sources_are_not_polled_again() {
        // I11
        let behind = Answer::At(pos(1, 1));
        let fake = Fake::with(&[
            ("slow", vec![behind.clone(), behind, Answer::At(pos(7, 7))]),
            ("fast", vec![Answer::At(pos(7, 7))]),
        ]);
        consistency(&fake)
            .wait(&Sources::new().named("slow").named("fast"), token(7, 7))
            .await
            .unwrap();
        assert_eq!(fake.calls("slow"), 3);
        assert_eq!(fake.calls("fast"), 1, "a done source is not polled again");
    }

    #[tokio::test(start_paused = true)]
    async fn a_source_that_never_catches_up_times_out_with_the_behind_list() {
        // I13
        let fake = Fake::with(&[("a", vec![Answer::At(pos(1, 1))])]);
        let started = Instant::now();
        let err = consistency(&fake)
            .wait(&one("a"), token(9, 9))
            .await
            .unwrap_err();
        let took = started.elapsed();
        match err {
            WaitError::Timeout { waited, behind } => {
                assert_eq!(behind, vec![("a", pos(1, 1))]);
                assert!(waited >= Duration::from_millis(500), "{waited:?}");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            took,
            Duration::from_millis(500),
            "the last sleep is cut to the deadline"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_does_not_start_another_poll() {
        let fake = Fake::with(&[("a", vec![Answer::Missing, Answer::Hang])]);
        let result = consistency(&fake)
            .with_timeout(Duration::from_millis(5))
            .wait(&one("a"), token(1, 1))
            .await;
        assert!(matches!(result, Err(WaitError::UnknownSource { .. })));
        assert_eq!(fake.calls("a"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_error_on_an_early_poll_does_not_end_the_wait() {
        // I12
        let fake = Fake::with(&[("a", vec![Answer::Fail, Answer::Fail, Answer::At(pos(3, 3))])]);
        consistency(&fake)
            .wait(&one("a"), token(3, 3))
            .await
            .unwrap();
        assert_eq!(fake.calls("a"), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn store_errors_on_every_poll_are_flow_not_timeout() {
        // I12
        let fake = Fake::with(&[("a", vec![Answer::Fail])]);
        let err = consistency(&fake)
            .wait(&one("a"), token(3, 3))
            .await
            .unwrap_err();
        assert!(matches!(err, WaitError::Flow(_)), "{err:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_poll_after_a_behind_one_is_flow_and_a_recovery_forgets_it() {
        // I12: the latest poll of a source decides.
        let behind = Answer::At(pos(1, 1));
        let fake = Fake::with(&[("a", vec![behind.clone(), Answer::Fail])]);
        let err = consistency(&fake)
            .wait(&one("a"), token(3, 3))
            .await
            .unwrap_err();
        assert!(matches!(err, WaitError::Flow(_)), "{err:?}");

        let fake = Fake::with(&[("a", vec![Answer::Fail, behind])]);
        let err = consistency(&fake)
            .wait(&one("a"), token(3, 3))
            .await
            .unwrap_err();
        assert!(matches!(err, WaitError::Timeout { .. }), "{err:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_store_call_that_never_answers_is_flow_at_the_deadline() {
        // I13: abandoned at the deadline, not awaited.
        let fake = Fake::with(&[("a", vec![Answer::Hang])]);
        let started = Instant::now();
        let err = tokio::time::timeout(
            Duration::from_secs(60),
            consistency(&fake).wait(&one("a"), token(3, 3)),
        )
        .await
        .expect("wait must not hang on a store call that never answers")
        .unwrap_err();
        assert!(matches!(err, WaitError::Flow(_)), "{err:?}");
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(500),
            "returned exactly at the deadline"
        );
        assert_eq!(fake.calls("a"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_hung_call_does_not_hold_back_a_source_that_is_fine() {
        // I13
        let fake = Fake::with(&[
            ("hung", vec![Answer::Hang]),
            ("ok", vec![Answer::At(pos(3, 3))]),
        ]);
        let err = tokio::time::timeout(
            Duration::from_secs(60),
            consistency(&fake).wait(&Sources::new().named("hung").named("ok"), token(3, 3)),
        )
        .await
        .expect("wait must not hang on a store call that never answers")
        .unwrap_err();
        assert!(matches!(err, WaitError::Flow(_)), "{err:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_parked_source_fails_at_the_first_poll_that_sees_it() {
        // I12
        let fake = Fake::with(&[("a", vec![Answer::Parked(pos(1, 1), "boom")])]);
        let started = Instant::now();
        let err = consistency(&fake)
            .wait(&one("a"), token(3, 3))
            .await
            .unwrap_err();
        match err {
            WaitError::SourceParked { name, last_error } => {
                assert_eq!(name, "a");
                assert_eq!(last_error.as_deref(), Some("boom"));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(fake.calls("a"), 1);
        assert_eq!(started.elapsed(), Duration::ZERO, "no sleep before failing");
    }

    #[tokio::test(start_paused = true)]
    async fn a_parked_source_past_the_target_is_still_ok() {
        // I11: the checkpoint is what counts.
        let fake = Fake::with(&[("a", vec![Answer::Parked(pos(9, 9), "boom")])]);
        consistency(&fake)
            .wait(&one("a"), token(3, 3))
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_source_missing_at_the_deadline_is_unknown() {
        // I12
        let fake = Fake::with(&[("a", vec![Answer::At(pos(9, 9))])]);
        let err = consistency(&fake)
            .wait(&Sources::new().named("a").named("ghost"), token(3, 3))
            .await
            .unwrap_err();
        assert!(
            matches!(err, WaitError::UnknownSource { name: "ghost" }),
            "{err:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_source_that_is_created_while_waiting_is_ok() {
        // I11
        let fake = Fake::with(&[(
            "a",
            vec![Answer::Missing, Answer::Missing, Answer::At(pos(4, 4))],
        )]);
        consistency(&fake)
            .wait(&one("a"), token(3, 3))
            .await
            .unwrap();
    }

    #[test]
    fn sources_are_deduplicated_in_insertion_order() {
        let s = Sources::new().named("b").named("a").named("b");
        assert_eq!(s.iter().collect::<Vec<_>>(), ["b", "a"]);
        assert!(!s.is_empty());
        assert!(Sources::new().is_empty());
    }

    #[test]
    fn token_text_round_trips() {
        // I14
        for t in [token(0, 0), token(1234567, 890), token(u64::MAX, i64::MAX)] {
            assert_eq!(t.to_string().parse::<ConsistencyToken>().unwrap(), t);
        }
        assert_eq!(token(1234567, 890).to_string(), "1234567.890");
    }

    #[test]
    fn malformed_token_text_is_rejected() {
        // I14
        for bad in [
            "",
            "1",
            "1.2.3",
            "-1.2",
            "1.-2",
            "a.b",
            ".",
            "1.",
            ".2",
            "+1.2",
            "1.+2",
            " 1.2",
            "1.2 ",
            "18446744073709551616.1",
            "1.9223372036854775808",
        ] {
            assert!(bad.parse::<ConsistencyToken>().is_err(), "accepted `{bad}`");
        }
    }

    #[test]
    fn token_serde_is_the_string_form() {
        // I14
        let t = token(12, 34);
        assert_eq!(serde_json::to_string(&t).unwrap(), "\"12.34\"");
        assert_eq!(
            serde_json::from_str::<ConsistencyToken>("\"12.34\"").unwrap(),
            t
        );
        assert!(serde_json::from_str::<ConsistencyToken>("\"12\"").is_err());
        assert!(serde_json::from_str::<ConsistencyToken>("12").is_err());
    }

    #[test]
    fn token_ordering_is_log_position_ordering() {
        // I14
        let ps = [pos(0, 0), pos(1, 5), pos(1, 6), pos(2, 1), pos(2, 2)];
        for a in ps {
            for b in ps {
                assert_eq!(
                    ConsistencyToken::new(a).cmp(&ConsistencyToken::new(b)),
                    a.cmp(&b)
                );
            }
        }
    }

    #[tokio::test]
    async fn a_timeout_too_large_for_an_instant_does_not_panic() {
        let fake = Fake::with(&[("a", vec![Answer::At(pos(5, 9))])]);
        consistency(&fake)
            .with_timeout(Duration::MAX)
            .wait(&one("a"), token(5, 9))
            .await
            .unwrap();
        // Through `ask_after` too.
        let reads = crate::query::QueryHandle::new(Calls::default())
            .with_consistency(consistency(&fake).with_timeout(Duration::MAX));
        assert_eq!(reads.ask_after(Probe, token(5, 9)).await.unwrap(), 1);
    }

    /// A query whose handler counts its calls and reads source `a`.
    struct Probe;
    impl crate::query::ReadQuery for Probe {
        type Output = usize;
        type Error = std::convert::Infallible;
    }

    #[derive(Default)]
    struct Calls(Arc<std::sync::atomic::AtomicUsize>);
    impl crate::query::QueryHandler<Probe> for Calls {
        async fn handle(&self, _: Probe) -> Result<usize, std::convert::Infallible> {
            Ok(self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1)
        }
        fn sources(&self) -> Sources {
            one("a")
        }
    }

    #[tokio::test]
    async fn a_token_that_cannot_be_resolved_fails_the_read_and_skips_the_handler() {
        // I16: `Fake` does not implement `latest_position`, so resolving a `Sent` fails.
        use crate::query::{After, QueryError, QueryHandle};
        let fake = Fake::with(&[("a", vec![Answer::At(pos(5, 9))])]);
        let calls = Calls::default();
        let counter = Arc::clone(&calls.0);
        let reads = QueryHandle::new(calls).with_consistency(consistency(&fake));
        let sent = Sent::new("Order", "o-1", crate::Executed::Applied);
        let err = reads.ask_after(Probe, &sent).await.unwrap_err();
        assert!(
            matches!(err, QueryError::Flow(FlowError::Invalid(_))),
            "{err:?}"
        );
        // One unresolvable part fails the whole `After::all`, even next to a token that is met.
        let err = reads
            .ask_after(Probe, After::all([token(5, 9).into(), sent.into()]))
            .await
            .unwrap_err();
        assert!(matches!(err, QueryError::Flow(_)), "{err:?}");
        assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(fake.calls("a"), 0, "no wait was started");
    }
}
