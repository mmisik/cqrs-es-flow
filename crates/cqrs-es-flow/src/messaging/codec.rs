use super::{Envelope, Registry};
use crate::FlowError;

/// Wire format of the outbox. Set it with
/// [`ContractRegistry::with_codec`](super::ContractRegistry::with_codec) and pass that same
/// registry to staging and to [`publish_one`](super::publish_one).
///
/// Encoding must be deterministic, because staging an event again compares bytes. Take times
/// from [`SourceEvent::occurred_at`](super::SourceEvent::occurred_at), not from a clock.
/// A format containing the stream ID changes when a shard move renames the stream, so staging
/// that event again is an identity conflict.
///
/// Decoding must restore every envelope field except `event`. A codec error in staging fails the
/// batch under the subscription's retry and parking policy, even with `malformed = record`,
/// because the codec is at fault and not the event.
///
/// The inbox accepts only [`Codec::JSON`] and rejects any other format.
#[derive(Debug, Clone, Copy)]
pub struct Codec {
    encode: fn(&Envelope) -> Result<Vec<u8>, FlowError>,
    decode: fn(&[u8]) -> Option<Envelope>,
}

impl Codec {
    /// The default format, [`Envelope`] as JSON.
    pub const JSON: Self = Self::new(
        |message| Ok(serde_json::to_vec(message)?),
        |bytes| serde_json::from_slice(bytes).ok(),
    );

    /// Pair an encoder with a decoder that reads its output.
    pub const fn new(
        encode: fn(&Envelope) -> Result<Vec<u8>, FlowError>,
        decode: fn(&[u8]) -> Option<Envelope>,
    ) -> Self {
        Self { encode, decode }
    }

    /// Encode without validation. Outbox stores use [`encode_checked`].
    pub fn encode(&self, message: &Envelope) -> Result<Vec<u8>, FlowError> {
        (self.encode)(message)
    }

    /// Decode without validation. None if the bytes are not in this format.
    pub fn decode(&self, bytes: &[u8]) -> Option<Envelope> {
        (self.decode)(bytes)
    }
}

/// Validate a message and return the bytes an [`Outbox`](super::Outbox) must store. The bytes
/// are decoded again, so a codec cannot stage what [`publish_one`](super::publish_one) with
/// this registry would never publish.
pub fn encode_checked(
    registry: &(impl Registry + ?Sized),
    message: &Envelope,
) -> Result<Vec<u8>, FlowError> {
    if !message.valid_header() || !registry.accepts(message) {
        return Err(FlowError::Invalid("unregistered or invalid message".into()));
    }
    let codec = registry.codec();
    let bytes = codec.encode(message)?;
    // Floats may not survive a round trip exactly, so the registry judges the payload.
    if !codec
        .decode(&bytes)
        .is_some_and(|m| m.same_header(message) && registry.accepts(&m))
    {
        return Err(FlowError::Invalid(
            "codec does not preserve the message".into(),
        ));
    }
    Ok(bytes)
}
