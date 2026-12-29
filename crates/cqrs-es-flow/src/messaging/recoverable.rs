//! Contracts for commands whose effects commit independently of the inbox.
//! An expired lease can allow another execution. Use evidence or an idempotent effect.

use super::BoxError;
use chrono::{DateTime, Utc};
use std::{future::Future, time::Duration};
use uuid::Uuid;

/// Validated wire identity. The executor computes both hashes independently.
#[derive(Clone)]
pub struct Identity {
    /// Transport id, stable on redelivery.
    pub message_id: Uuid,
    /// Producer's logical command id.
    pub logical_id: Uuid,
    /// Scope of the business key.
    pub kind: String,
    /// Authenticated by admission before claim.
    pub source: String,
    /// Incoming route.
    pub route: String,
    /// Wire schema.
    pub version: u16,
    /// Conversation id.
    pub correlation_id: Uuid,
    /// Optional parent.
    pub causation_id: Option<Uuid>,
    /// Explicit request to publish under a new deduplication id.
    pub replay_id: Option<Uuid>,
}

/// A definite answer, including a negative one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Terminal {
    /// Business success.
    Completed,
    /// Business refusal.
    Rejected,
    /// Deadline passed.
    Expired,
    /// Definite failure, never retried as infrastructure failure.
    Failed,
}

/// Protocol output. Do not log the bytes.
#[derive(Clone)]
pub struct Answer {
    /// Durable terminal state.
    pub state: Terminal,
    /// Serialized response, including its application headers.
    pub bytes: Vec<u8>,
}

/// Wire policy for one command and its result. No transport handles are exposed.
pub trait Protocol: Send + Sync {
    /// Validated application envelope.
    type Message: Send + Sync;
    /// Business answer.
    type Response: Send;
    /// Command route derived from the command type.
    const ROUTE: &'static str;
    /// Route used in the deterministic result id.
    const RESULT_ROUTE: &'static str;
    /// Application's UUIDv5 namespace.
    const NAMESPACE: Uuid;
    /// Reject malformed or misrouted input before any write.
    fn decode(&self, raw: &[u8]) -> Result<Self::Message, Invalid>;
    /// Extract identity without reserializing the delivery.
    fn identity(&self, message: &Self::Message) -> Identity;
    /// Exact preimage for command SHA-256. Must remain stable across resends.
    fn command_bytes(&self, message: &Self::Message) -> Result<Vec<u8>, Invalid>;
    /// Address a new answer to this command.
    fn build(
        &self,
        message: &Self::Message,
        id: Uuid,
        response: Self::Response,
    ) -> Result<Answer, Invalid>;
    /// Preserve the stored outcome while addressing a resend.
    fn readdress(
        &self,
        message: &Self::Message,
        id: Uuid,
        stored: &StoredResult,
    ) -> Result<Answer, Invalid>;
}

/// Payload-free protocol failure.
#[derive(Debug)]
pub struct Invalid;

/// Counters supplied by the durable claim.
#[derive(Clone, Copy)]
pub struct Attempt {
    /// Same delivery token as the admission wrapper and inbox claim.
    pub lease: Lease,
    /// One plus consecutive transient failures.
    pub attempt: u32,
    /// Poison threshold, inclusive.
    pub limit: u32,
    /// Total executions including this one. Never reset, even by redrive.
    pub delivery_count: u64,
}

/// Result of an independently committed effect.
pub enum Outcome<R, C> {
    /// Store and publish this response.
    Done(R),
    /// Release and clear consecutive failures without spending retry budget.
    Pending {
        /// Earliest retry interval.
        delay: Duration,
    },
    /// Spend retry budget using an application code.
    Transient(C),
}

/// One business operation. Recovery is mandatory even for repeatable operations.
pub trait CommandHandler: Send + Sync + 'static {
    /// Application envelope, matching the protocol.
    type Message: Send + Sync;
    /// Answer accepted by the protocol.
    type Response: Send;
    /// Finite application vocabulary. Reject unlisted codes before logging or storing.
    type Code: Send + Copy + Eq + 'static;
    /// Unique code to safe operator label pairs.
    const CODES: &'static [(Self::Code, &'static str)];
    /// May require a lookup. Failure here cannot consume a claim.
    fn business_key(
        &self,
        message: &Self::Message,
    ) -> impl Future<Output = Result<String, Self::Code>> + Send;
    /// Local serialization key.
    fn ordering_key(&self, message: &Self::Message) -> String;
    /// Return None only when starting or repeating the effect is safe.
    fn recover(
        &self,
        message: &Self::Message,
        attempt: Attempt,
    ) -> impl Future<Output = Result<Option<Self::Response>, Self::Code>> + Send;
    /// Perform one attempt after recovery found no evidence.
    fn execute(
        &self,
        message: &Self::Message,
        attempt: Attempt,
    ) -> impl Future<Output = Outcome<Self::Response, Self::Code>> + Send;
}

/// Application authorization, live write gate and instrumentation.
pub trait Admission<M>: Send + Sync {
    /// Check the declared source against this route before touching storage.
    fn authorized(&self, message: &M) -> bool;
    /// Checked before decoding and again before the claim. A closed gate means standby: the
    /// delivery is retried later and never judged, archived or claimed.
    fn writable(&self) -> impl Future<Output = bool> + Send;
    /// Run before every claim, including replay. Acquire application leases here.
    /// Reject without polling the future or await it once and release on return.
    /// Only the driver may settle. Cancellation must be safe via lease expiry.
    fn around<T: Send>(
        &self,
        message: &M,
        lease: Lease,
        run: impl Future<Output = T> + Send,
    ) -> impl Future<Output = Result<T, AdmissionError>> + Send;
}

/// Pre-claim decision, with no broker authority.
pub enum AdmissionError {
    /// Terminate as a source violation without revealing a stored result.
    SourceViolation,
    /// Retry an unavailable authorization or operation store.
    Unavailable,
}

/// A fresh owner per claim fences stale attempts.
#[derive(Clone, Copy)]
pub struct Lease {
    /// Original transport id.
    pub message_id: Uuid,
    /// Unique acquisition token.
    pub owner: Uuid,
}

/// Inputs to atomic id and business-key arbitration.
#[derive(Clone)]
pub struct Claim {
    /// Generated before admission. Return unchanged on acquisition.
    pub owner: Uuid,
    /// Accepted headers.
    pub identity: Identity,
    /// SHA-256 of raw delivery.
    pub payload_hash: [u8; 32],
    /// SHA-256 of protocol command bytes.
    pub command_hash: [u8; 32],
    /// Unique within the command kind.
    pub business_key: String,
    /// Diagnostic key.
    pub ordering_key: String,
    /// Expected response route.
    pub result_route: &'static str,
    /// Lease duration from store time.
    pub ttl: Duration,
    /// Consecutive failure limit.
    pub limit: u32,
}

/// Persisted response ready for publication.
#[derive(Clone)]
pub struct StoredResult {
    /// Original command row.
    pub message_id: Uuid,
    /// Logical result id.
    pub result_id: Uuid,
    /// Publication destination.
    pub route: String,
    /// Exact stored answer.
    pub answer: Answer,
    /// Original completion instant.
    pub completed_at: DateTime<Utc>,
}

/// Only Run permits execution.
pub enum Decision {
    /// Acquired the original row.
    Run(Attempt),
    /// Compare ids to detect a resend. The flag indicates prior publication.
    Replay(StoredResult, bool),
    /// Busy, delayed or unfinished under another id. No attempt consumed.
    Defer,
    /// Verify the exact poisoned row before archiving.
    Poisoned,
    /// Store recorded an identity conflict.
    Conflict,
}

/// Guarded write outcome.
pub enum Write {
    /// Current lease accepted.
    Applied,
    /// Expired or replaced. Stop processing.
    Lost,
    /// Failure exhausted the budget.
    Poisoned,
}

/// Atomic recoverable inbox operations. Use store time and fence every leased write.
pub trait CommandStore: Send + Sync {
    /// Caller-owned transaction connection.
    type Connection: Send;
    /// Both conflicts record payload_hash_mismatch with stored and observed raw hashes.
    /// Match raw hash by id first, then command hash, source, route and version by business key.
    fn claim(&self, request: &Claim) -> impl Future<Output = Result<Decision, BoxError>> + Send;
    /// Extend a live lease only.
    fn renew(
        &self,
        lease: Lease,
        ttl: Duration,
    ) -> impl Future<Output = Result<Write, BoxError>> + Send;
    /// Store terminal answer atomically on the caller's connection. Never commit here.
    fn finalize(
        &self,
        conn: &mut Self::Connection,
        lease: Lease,
        id: Uuid,
        answer: &Answer,
    ) -> impl Future<Output = Result<Write, BoxError>> + Send;
    /// Open a transaction, finalize and commit before publishing.
    fn commit(
        &self,
        lease: Lease,
        id: Uuid,
        answer: &Answer,
    ) -> impl Future<Output = Result<Write, BoxError>> + Send;
    /// Release pending work and reset consecutive failures.
    fn release(
        &self,
        lease: Lease,
        delay: Duration,
    ) -> impl Future<Output = Result<Write, BoxError>> + Send;
    /// Count a transient failure and schedule retry or poison.
    /// A zero-row fenced update returns Ok(Write::Lost), never a database error.
    fn fail(
        &self,
        lease: Lease,
        code: &'static str,
        delay: Duration,
        limit: u32,
    ) -> impl Future<Output = Result<Write, BoxError>> + Send;
    /// Bounded fair scan for unpublished results. Repeated sweeps must advance past
    /// persistently failing rows instead of starving later unpublished results.
    fn sweep(&self, limit: u32)
    -> impl Future<Output = Result<Vec<StoredResult>, BoxError>> + Send;
    /// Mark only after publication. A resend's id may match zero rows, which succeeds.
    fn published(&self, message_id: Uuid) -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Verify exact row before archiving bytes. Return its safe code if poisoned.
    fn poisoned(
        &self,
        message_id: Uuid,
        hash: [u8; 32],
    ) -> impl Future<Output = Result<Option<String>, BoxError>> + Send;
    /// Atomically compare poison state, hash, code and expected redrive generation
    /// before resetting the retry budget.
    fn redrive(
        &self,
        message_id: Uuid,
        hash: [u8; 32],
        expected_code: &str,
        expected_generation: u32,
    ) -> impl Future<Output = Result<bool, BoxError>> + Send;
    /// Match archive evidence and inspect recovery eligibility by id.
    fn recovery(
        &self,
        id: Uuid,
        hash: [u8; 32],
    ) -> impl Future<Output = Result<Recovery, BoxError>> + Send;
    /// Bounded operator inspection. Never return raw commands.
    fn inspect(&self, limit: u32)
    -> impl Future<Output = Result<Vec<Inspection>, BoxError>> + Send;
    /// Read all gauges. Emit zeroes for label sets absent from a successful refresh.
    fn counts(&self) -> impl Future<Output = Result<Gauges, BoxError>> + Send;
}

/// A successful sample, including empty sets after drain or redrive.
pub struct Gauges {
    /// By command type and state.
    pub states: Vec<StateCount>,
    /// Poisoned rows per command type.
    pub poisoned: Vec<(String, u64)>,
    /// Oldest pending age per command type, from store time.
    pub oldest_pending: Vec<(String, Duration)>,
    /// Non-poisoned unfinished rows without a live lease.
    pub expired_leases: u64,
}

/// Operator details. Excludes Debug and raw command bytes.
#[derive(Clone)]
pub struct Inspection {
    /// Stored identifiers.
    pub identity: Identity,
    /// Original delivery fingerprint for redrive.
    pub payload_hash: [u8; 32],
    /// Local ordering group.
    pub ordering_key: String,
    /// Durable state.
    pub state: String,
    /// Current failure budget usage.
    pub attempts: u32,
    /// Poison flag, independent of state.
    pub poisoned: bool,
    /// Owner if held.
    pub owner: Option<Uuid>,
    /// Last safe code.
    pub last_code: Option<String>,
    /// Initial receipt.
    pub received_at: DateTime<Utc>,
    /// Operator interventions.
    pub redrives: u32,
    /// Terminal result, show bytes only on explicit request.
    pub result: Option<StoredResult>,
    /// Broker acknowledgement recorded at this time.
    pub published_at: Option<DateTime<Utc>>,
}

/// Aggregate operator view.
pub struct StateCount {
    /// Command kind.
    pub kind: String,
    /// Durable state.
    pub state: String,
    /// Number of matching rows.
    pub count: u64,
}

mod executor;
pub use executor::*;
#[cfg(feature = "mem")]
mod memory;
#[cfg(feature = "mem")]
pub use memory::MemoryCommands;
impl Terminal {
    /// Stable database representation.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
            Self::Expired => "expired",
        }
    }
}
/// Read-only eligibility for advisory recovery and interrupted redrive.
pub enum Recovery {
    /// No row yet.
    Missing,
    /// Another worker holds the lease.
    Busy,
    /// A matching command with its route, redrive generation and poison code.
    Ready(String, u32, Option<String>),
}
