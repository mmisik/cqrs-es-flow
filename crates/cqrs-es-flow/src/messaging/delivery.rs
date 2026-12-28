//! Bare delivery is separate from recoverable commands. Only bare handlers can settle.
use super::BoxError;
use std::time::Duration;
use uuid::Uuid;

/// Cheap format-specific hints for both bare and recoverable deliveries.
/// Neither hint authenticates a message. Never use a probe to authorize an effect.
pub trait Probe: Send + Sync {
    /// Optional transport id for fenced renewal and poison checks, and optional
    /// local serialization key. Malformed input must not panic.
    fn probe(&self, bytes: &[u8]) -> (Option<Uuid>, Option<String>);
}

/// Bare handler decision. Without an archive, terminal requests must park.
pub enum Settlement {
    /// The handler settled this delivery itself.
    Settled,
    /// Ask the driver to acknowledge.
    Ack,
    /// Ask for delayed redelivery.
    Retry(Duration),
    /// Request archive before termination.
    Archive(&'static str),
}

/// Transport extension for handlers that own settlement. No inbox is required.
/// The configured loop owns concurrency, cancellation, progress and optional archive.
pub trait BareLoop: Send + Sync {
    /// Owned transport delivery with acknowledgement capability.
    type Delivery: Send;
    /// Run until cancellation or a fatal fetch error. Handler failures are retried.
    fn drive<H, F, E>(
        &self,
        probe: impl Probe + 'static,
        handler: H,
    ) -> impl Future<Output = Result<(), BoxError>> + Send
    where
        H: Fn(Self::Delivery) -> F + Send + Sync + 'static,
        F: Future<Output = Result<Settlement, E>> + Send,
        E: Send;
}

/// Payload-free metadata for an archive record.
pub struct DeadLetter<'a> {
    /// Original route.
    pub route: &'a str,
    /// Absent for an undecodable delivery.
    pub message_id: Option<Uuid>,
    /// Broker delivery count.
    pub attempts: u64,
    /// Safe classification.
    pub code: &'static str,
    /// True only for an exact, confirmed poisoned row.
    pub replayable: bool,
}

/// Application-specific archive naming and serialization. Never provision resources.
pub trait DeadLetters: Send + Sync {
    /// Metadata stream.
    fn record_stream(&self) -> &str;
    /// Restricted raw delivery stream.
    fn replay_stream(&self) -> &str;
    /// Metadata destination.
    fn record_subject(&self) -> &str;
    /// Destination for a confirmed poisoned delivery.
    fn replay_subject(&self, message_id: Uuid) -> String;
    /// Encode metadata without access to the payload.
    fn record_body(&self, record: DeadLetter<'_>) -> Result<Vec<u8>, BoxError>;
}
