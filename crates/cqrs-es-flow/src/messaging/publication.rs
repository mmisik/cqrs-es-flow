//! Transactional multi-fact mapping and operator repair contracts.
use super::{BoxError, Envelope, Violation};
use crate::{Filter, LogEvent};
use chrono::{DateTime, Utc};
use uuid::Uuid;

/// Unvalidated fact. Its position in the mapping determines its stable id.
pub struct Draft {
    /// Registered message kind.
    pub kind: &'static str,
    /// Registered schema.
    pub version: u16,
    /// Serialized business body.
    pub body: serde_json::Value,
    /// None inherits the source event time.
    pub occurred_at: Option<DateTime<Utc>>,
}

/// Result for one public event.
pub enum Mapped {
    /// Nonempty, deterministically ordered, staged atomically.
    Facts(Vec<Draft>),
    /// Intentional omission with a bounded reason.
    Nothing(&'static str),
}

/// Never include source bytes in diagnostics.
pub enum MapError {
    /// Record a violation and advance.
    Malformed(&'static str),
    /// Roll back and retry.
    Failed(BoxError),
}

/// Select by name before decoding. Use the same mapping in live, drain and repair.
pub trait Mapping: Send + Sync + 'static {
    /// Stable checkpoint name.
    const SUBSCRIPTION: &'static str;
    /// Transactional lookup connection.
    type Connection: Send;
    /// Selected event discriminator.
    type Public: Send;
    /// Events visible to this subscription.
    fn filter(&self) -> Filter;
    /// None skips private events without decoding.
    fn public(&self, aggregate: &str, event: &str) -> Option<Self::Public>;
    /// Use the checkpoint transaction for all lookups. Never read wall time.
    fn map(
        &self,
        public: Self::Public,
        event: &LogEvent,
        conn: &mut Self::Connection,
    ) -> impl Future<Output = Result<Mapped, MapError>> + Send;
}

/// One registry and byte limit for all publication paths.
pub trait FactRegistry: Send + Sync {
    /// Validate, derive the standard event id, encode and enforce the wire limit.
    fn prepare(&self, event: &LogEvent, index: usize, draft: Draft) -> Result<Envelope, MapError>;
    /// True if publishing after a successor would break ordering.
    fn ordered(&self, fact: &Envelope) -> bool;
}

/// Evidence for the ordered repair decision.
pub enum LaterFact {
    /// Refuse repair.
    Published,
    /// Only valid with complete, unpurged evidence of no published successor.
    NotPublished,
    /// Required on a miss when retention can purge history. Scan later events.
    Unknown,
}

/// Audit outcome.
pub enum Resolution {
    /// Staged in this transaction.
    Repaired,
    /// Explicit operator decision.
    Dismissed,
}

/// Violation metadata, excluding event contents.
pub struct Record {
    /// Store key.
    pub id: i64,
    /// May be absent on legacy rows.
    pub subscription: Option<String>,
    /// May be absent on legacy rows.
    pub event_id: Option<Uuid>,
    /// Aggregate type.
    pub aggregate_type: String,
    /// Aggregate instance.
    pub aggregate_id: String,
    /// Aggregate version.
    pub sequence: u64,
    /// Source type discriminator.
    pub event_type: String,
    /// Safe failure code.
    pub reason: String,
    /// Database timestamp.
    pub detected_at: DateTime<Utc>,
    /// Resolution, timestamp and operator explanation if closed.
    pub resolution: Option<(Resolution, DateTime<Utc>, String)>,
}

/// Keep the row lock until staging and resolution commit together.
pub trait ViolationStore: Send + Sync {
    /// Caller-owned transaction.
    type Connection: Send;
    /// Record metadata only. Returns `true` if inserted, `false` if already present.
    fn record(
        &self,
        conn: &mut Self::Connection,
        violation: Violation<'_>,
    ) -> impl Future<Output = Result<bool, BoxError>> + Send;
    /// Bounded operator query.
    fn list(
        &self,
        open_only: bool,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<Record>, BoxError>> + Send;
    /// Lock by id before inspecting resolution.
    fn lock(
        &self,
        conn: &mut Self::Connection,
        id: i64,
    ) -> impl Future<Output = Result<Option<Record>, BoxError>> + Send;
    /// Serialize ordered repair decisions for this subscription and aggregate within
    /// the caller's transaction before inspecting source events or successors.
    fn lock_aggregate(
        &self,
        conn: &mut Self::Connection,
        record: &Record,
        subscription: &str,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Reload the source to verify identity, erasure and current translation.
    fn source(
        &self,
        conn: &mut Self::Connection,
        record: &Record,
    ) -> impl Future<Output = Result<Option<LogEvent>, BoxError>> + Send;
    /// Check publication evidence for this aggregate.
    fn later_fact(
        &self,
        conn: &mut Self::Connection,
        record: &Record,
        fact: &Envelope,
    ) -> impl Future<Output = Result<LaterFact, BoxError>> + Send;
    /// Page this aggregate in ascending sequence after the exclusive cursor.
    /// Exclude open and dismissed violations for this subscription only.
    /// Keep repaired events. On Unknown, retranslate until exhausted and
    /// refuse any successor facts, erased events, or invalid translations.
    /// Propagate lookup failures.
    fn later_events(
        &self,
        conn: &mut Self::Connection,
        record: &Record,
        subscription: &str,
        after: u64,
        limit: u32,
    ) -> impl Future<Output = Result<Vec<LogEvent>, BoxError>> + Send;
    /// Close an open row once.
    fn resolve(
        &self,
        conn: &mut Self::Connection,
        id: i64,
        resolution: Resolution,
        reason: &str,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
}

use super::{Codec, Message, Registry, encode_checked};

/// Typed entry in a publisher's contract list.
#[derive(Clone, Copy)]
pub struct Entry {
    kind: &'static str,
    version: u16,
    ordered: bool,
    accepts: fn(&Envelope) -> bool,
    build: fn(&str, &LogEvent, u32, Draft) -> Result<Envelope, MapError>,
}
impl Entry {
    /// Register a type and whether late repair must preserve aggregate order.
    pub fn new<M: Message>(ordered: bool) -> Self {
        Self {
            kind: M::KIND,
            version: M::VERSION,
            ordered,
            accepts: |m| m.decode::<M>().is_some(),
            build: |source, event, index, draft| {
                let body: M = serde_json::from_value(draft.body)
                    .map_err(|_| MapError::Malformed("undecodable"))?;
                if !body.valid() {
                    return Err(MapError::Malformed("invalid_contract"));
                }
                let mut env = Envelope::from_event(source, event, index, &body)
                    .map_err(|_| MapError::Malformed("invalid_event"))?
                    .ok_or(MapError::Malformed("erased"))?;
                if let (Some(origin), Some(at)) = (&mut env.event, draft.occurred_at) {
                    origin.occurred_at = at
                }
                Ok(env)
            },
        }
    }
}
/// Share across mappings, operator actions and relay.
#[derive(Clone)]
pub struct Facts {
    source: String,
    entries: Vec<Entry>,
    limit: usize,
    codec: Codec,
}
impl Facts {
    /// Reject ambiguous or incomplete registration.
    pub fn new(
        source: &str,
        entries: Vec<Entry>,
        limit: usize,
        codec: Codec,
    ) -> Result<Self, BoxError> {
        if source.trim().is_empty()
            || entries.is_empty()
            || limit == 0
            || entries.iter().enumerate().any(|(index, entry)| {
                entry.kind.is_empty()
                    || entry.version == 0
                    || entries[..index]
                        .iter()
                        .any(|prior| prior.kind == entry.kind && prior.version == entry.version)
            })
        {
            return Err("invalid facts registration".into());
        }
        Ok(Self {
            source: source.into(),
            entries,
            limit,
            codec,
        })
    }
    fn entry(&self, kind: &str, version: u16) -> Option<&Entry> {
        self.entries
            .iter()
            .find(|entry| entry.kind == kind && entry.version == version)
    }
}
impl Registry for Facts {
    fn accepts(&self, envelope: &Envelope) -> bool {
        envelope.source == self.source
            && self
                .entry(&envelope.kind, envelope.version)
                .is_some_and(|entry| (entry.accepts)(envelope))
    }
    fn codec(&self) -> Codec {
        self.codec
    }
}
impl FactRegistry for Facts {
    fn ordered(&self, envelope: &Envelope) -> bool {
        self.entry(&envelope.kind, envelope.version)
            .is_some_and(|entry| entry.ordered)
    }
    fn prepare(&self, event: &LogEvent, index: usize, draft: Draft) -> Result<Envelope, MapError> {
        let entry = self
            .entry(draft.kind, draft.version)
            .ok_or(MapError::Malformed("unknown_fact"))?;
        let envelope = (entry.build)(
            &self.source,
            event,
            index
                .try_into()
                .map_err(|_| MapError::Malformed("too_many_facts"))?,
            draft,
        )?;
        let bytes = encode_checked(self, &envelope)
            .map_err(|_| MapError::Failed("fact codec failed".into()))?;
        if bytes.len() > self.limit {
            return Err(MapError::Malformed("oversized"));
        }
        Ok(envelope)
    }
}
/// A publication step that could not run. `Display` shows the safe reason only, for operator
/// output. The cause may carry backend text and is available through
/// [`source`](std::error::Error::source).
#[derive(Debug, thiserror::Error)]
#[error("{reason}")]
pub struct Unavailable {
    reason: &'static str,
    source: BoxError,
}
impl Unavailable {
    /// Pair a safe reason with its cause.
    pub fn new(reason: &'static str, source: impl Into<BoxError>) -> Self {
        Self {
            reason,
            source: source.into(),
        }
    }
    /// Append the cause of an [`Unavailable`] error, for a sink that may hold backend text
    /// such as the subscription's stored failure. Other errors are returned unchanged.
    pub fn with_cause(error: BoxError) -> BoxError {
        match error.downcast::<Self>() {
            Ok(this) => format!("{}: {}", this.reason, this.source).into(),
            Err(other) => other,
        }
    }
}
/// One deterministic translation, shared by live subscriptions and repair.
pub enum Translation {
    /// No public output.
    Nothing(&'static str),
    /// Tombstone, whose previous output is unknown.
    Erased,
    /// Permanent error, safe code only.
    Invalid(&'static str),
    /// All messages validated before the first write.
    Facts(Vec<Envelope>),
}
/// A stable mapping bound to the publisher definition.
pub struct Translator<M, R> {
    /// Application mapping.
    pub mapping: M,
    /// Shared wire registry.
    pub facts: R,
}
impl<M: Mapping, R: FactRegistry> Translator<M, R> {
    /// Inspect names before decoding. Application errors arrive as [`Unavailable`].
    pub async fn translate(
        &self,
        conn: &mut M::Connection,
        event: &LogEvent,
    ) -> Result<Translation, BoxError> {
        if !self.mapping.filter().matches(event) {
            return Ok(Translation::Nothing("filtered"));
        }
        if event.erased {
            return Ok(Translation::Erased);
        }
        let Some(public) = self
            .mapping
            .public(&event.aggregate_type, &event.event_type)
        else {
            return Ok(Translation::Nothing("private"));
        };
        let mapped = self
            .mapping
            .map(public, event, conn)
            .await
            .and_then(|mapped| match mapped {
                Mapped::Nothing(reason) if !reason.is_empty() => Ok(Translation::Nothing(reason)),
                Mapped::Facts(drafts) if !drafts.is_empty() => drafts
                    .into_iter()
                    .enumerate()
                    .map(|(index, draft)| self.facts.prepare(event, index, draft))
                    .collect::<Result<Vec<_>, _>>()
                    .map(Translation::Facts),
                _ => Err(MapError::Malformed("empty_mapping")),
            });
        match mapped {
            Ok(translation) => Ok(translation),
            Err(MapError::Malformed(code)) => Ok(Translation::Invalid(code)),
            Err(MapError::Failed(cause)) => {
                Err(Unavailable::new("translation unavailable", cause).into())
            }
        }
    }
    /// Resolve a locked row to a complete publication plan. Caller owns commit.
    pub async fn plan(
        &self,
        conn: &mut M::Connection,
        store: &impl ViolationStore<Connection = M::Connection>,
        row: &Record,
    ) -> Result<Result<Vec<Envelope>, Refusal>, BoxError> {
        if row.resolution.is_some() {
            return Ok(Err(Refusal::Closed));
        }
        if row.subscription.as_deref() != Some(M::SUBSCRIPTION) {
            return Ok(Err(Refusal::Subscription));
        }
        store.lock_aggregate(conn, row, M::SUBSCRIPTION).await?;
        let Some(event) = store.source(conn, row).await? else {
            return Ok(Err(Refusal::Missing));
        };
        if row.event_id.is_none()
            || event.event_id != row.event_id
            || event.aggregate_type != row.aggregate_type
            || event.aggregate_id != row.aggregate_id
            || event.sequence != row.sequence
            || event.event_type != row.event_type
        {
            return Ok(Err(Refusal::Mismatch));
        }
        let facts = match self.translate(conn, &event).await? {
            Translation::Facts(facts) => facts,
            Translation::Erased => return Ok(Err(Refusal::Erased)),
            Translation::Invalid(code) => return Ok(Err(Refusal::Malformed(code))),
            Translation::Nothing(reason) => return Ok(Err(Refusal::NoFact(reason))),
        };
        let mut scan = false;
        for fact in facts.iter().filter(|fact| self.facts.ordered(fact)) {
            match store.later_fact(conn, row, fact).await? {
                LaterFact::Published => return Ok(Err(Refusal::Superseded)),
                LaterFact::Unknown => scan = true,
                LaterFact::NotPublished => {}
            }
        }
        if scan {
            let mut after = event.sequence;
            loop {
                let page = store
                    .later_events(conn, row, M::SUBSCRIPTION, after, 128)
                    .await?;
                if page.is_empty() {
                    break;
                }
                for later in page {
                    if later.sequence <= after {
                        return Err("invalid event cursor".into());
                    }
                    after = later.sequence;
                    if matches!(
                        self.translate(conn, &later).await?,
                        Translation::Facts(_) | Translation::Erased | Translation::Invalid(_)
                    ) {
                        return Ok(Err(Refusal::Superseded));
                    }
                }
            }
        }
        Ok(Ok(facts))
    }
}
/// Payload-free operator response.
#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No row or source.
    Missing,
    /// Already resolved.
    Closed,
    /// Unknown subscription.
    Subscription,
    /// Changed source identity.
    Mismatch,
    /// Source was erased.
    Erased,
    /// Still invalid, carrying the bounded safe reason code.
    Malformed(&'static str),
    /// No public output, carrying the bounded safe reason code.
    NoFact(&'static str),
    /// Repair could publish out of order.
    Superseded,
}
impl<'a> Violation<'a> {
    /// Build a metadata-only violation for a custom store.
    pub fn mapped(subscription: &'a str, event: &'a LogEvent, reason: &'static str) -> Self {
        Self {
            subscription,
            event,
            reason,
        }
    }
}
