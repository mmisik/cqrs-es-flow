//! Transactional integration messaging. The database and transport vary independently.
//!
//! Derive `Message` and `MessageRegistry` with the `macros` feature, or use
//! [`message_contracts!`](crate::message_contracts). An `#[outbox]` subscription uses
//! [`Outbox`] to stage in the checkpoint transaction. [`publish_one`] relays the result.
//! [`consume_next`] runs an `#[inbox]` handler in the receiver's transaction. Only effects
//! written through that transaction share its deduplication guarantee.

mod codec;
mod contract;
pub mod delivery;
pub mod health;
mod inbox;
pub mod observation;
mod outbox;
pub mod publication;
pub mod recoverable;
pub use codec::*;
pub use contract::*;
pub use inbox::*;
pub use outbox::*;

use crate::{FlowError, LogEvent};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

#[cfg(feature = "macros")]
pub use cqrs_es_flow_macros::{Message, MessageRegistry, inbox, outbox};

/// Error returned by a broker client or application handler.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A public payload contract. Keep private events out of the transport.
pub trait Message: Serialize + DeserializeOwned + Send + Sync {
    /// Stable wire type.
    const KIND: &'static str;
    /// Logical destination. Adapters may map it to a physical topic or queue.
    const ROUTE: &'static str;
    /// Schema revision, starting at one.
    const VERSION: u16;
    /// Identifies the Rust type in compile-time checks. Empty when unknown.
    #[doc(hidden)]
    const TYPE: &'static str = "";
    /// Application invariants beyond deserialization.
    fn valid(&self) -> bool {
        true
    }
}

/// Shared contract check on both sides of outbox storage.
pub trait Registry: Sync {
    /// Check the type, version, destination and payload.
    fn accepts(&self, message: &Envelope) -> bool;

    /// Wire format of the outbox. Staging and relaying must agree on it.
    fn codec(&self) -> Codec {
        Codec::JSON
    }
}

/// A registry can be used without constructing a payload variant.
impl Registry for fn(&Envelope) -> bool {
    fn accepts(&self, message: &Envelope) -> bool {
        self(message)
    }
}

impl<T: Registry + ?Sized> Registry for &T {
    fn accepts(&self, message: &Envelope) -> bool {
        (**self).accepts(message)
    }

    fn codec(&self) -> Codec {
        (**self).codec()
    }
}

/// Where an event-derived envelope came from, for a [`Codec`] that publishes it.
/// The private payload is left out on purpose.
#[derive(Clone, PartialEq)]
#[non_exhaustive]
pub struct SourceEvent {
    /// `Aggregate::TYPE` of the source aggregate.
    pub aggregate_type: String,
    /// Id of the source aggregate. A shard move can change it.
    pub aggregate_id: String,
    /// Sequence of the event within its aggregate.
    pub sequence: u64,
    /// When the event was written.
    pub occurred_at: DateTime<Utc>,
    /// Private event metadata. Publish selected keys only.
    pub metadata: serde_json::Value,
}

impl std::fmt::Debug for SourceEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceEvent")
            .field("aggregate_type", &self.aggregate_type)
            .field("aggregate_id", &self.aggregate_id)
            .field("sequence", &self.sequence)
            .field("occurred_at", &self.occurred_at)
            .finish_non_exhaustive()
    }
}

/// Integration envelope, sent as JSON unless the outbox sets a [`Codec`].
/// Each retransmission of a delivery must use identical bytes.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    /// Identity of this delivery.
    pub id: Uuid,
    /// Stable broker deduplication ID across publication retries.
    pub logical_id: Uuid,
    /// Trace identity carried across services.
    pub correlation_id: Uuid,
    /// Producer identity, to be verified by the application's trust boundary.
    pub source: String,
    /// Unique operation within a logical consumer.
    pub key: String,
    /// Public contract name.
    pub kind: String,
    /// Contract revision.
    pub version: u16,
    /// Logical destination.
    pub route: String,
    /// Public payload only.
    pub payload: serde_json::Value,
    /// Set by [`Envelope::from_event`] for a [`Codec`]. Never part of the default format.
    #[serde(skip)]
    pub event: Option<SourceEvent>,
}

impl Envelope {
    /// Create a delivery. The logical and correlation IDs initially equal the delivery ID.
    pub fn new<M: Message>(source: &str, id: Uuid, key: &str, body: &M) -> Result<Self, FlowError> {
        let message = Self {
            id,
            logical_id: id,
            correlation_id: id,
            source: source.into(),
            key: key.into(),
            kind: M::KIND.into(),
            version: M::VERSION,
            route: M::ROUTE.into(),
            payload: serde_json::to_value(body)?,
            event: None,
        };
        if !message.valid_header() || !body.valid() {
            return Err(FlowError::Invalid("invalid integration message".into()));
        }
        Ok(message)
    }

    /// Build a repeatable fact from the source, stored event UUID, kind and output index.
    /// Missing or nil event IDs fail closed because stream keys can be reused.
    /// Keep the index stable when one event emits several facts. Skip tombstones.
    pub fn from_event<M: Message>(
        source: &str,
        event: &LogEvent,
        index: u32,
        body: &M,
    ) -> Result<Option<Self>, FlowError> {
        if event.erased {
            return Ok(None);
        }
        const NS: Uuid = Uuid::from_u128(0x4568ef3b_3d14_4d0d_9471_65ce5c05fe20);
        let id = event
            .event_id
            .filter(|id| !id.is_nil())
            .ok_or_else(|| FlowError::Invalid("outbox requires a persistent event UUID".into()))?;
        let origin = Uuid::new_v5(&NS, &serde_json::to_vec(&(source, id))?);
        let logical = Uuid::new_v5(&origin, &serde_json::to_vec(&(M::KIND, index))?);
        let mut message = Self::new(
            source,
            Uuid::new_v5(&logical, b"delivery"),
            &logical.to_string(),
            body,
        )?;
        message.logical_id = logical;
        message.correlation_id = event
            .metadata
            .get("correlation_id")
            .and_then(|v| v.as_str()?.parse::<Uuid>().ok())
            .filter(|id| !id.is_nil())
            .unwrap_or(origin);
        message.event = Some(SourceEvent {
            aggregate_type: event.aggregate_type.clone(),
            aggregate_id: event.aggregate_id.clone(),
            sequence: event.sequence,
            occurred_at: event.occurred_at,
            metadata: event.metadata.clone(),
        });
        Ok(Some(message))
    }

    /// Reject incomplete identity before using any keys.
    pub fn valid_header(&self) -> bool {
        !self.id.is_nil()
            && !self.logical_id.is_nil()
            && !self.correlation_id.is_nil()
            && self.version > 0
            && [&self.source, &self.key, &self.kind, &self.route]
                .iter()
                .all(|s| !s.trim().is_empty() && !s.contains('\0'))
    }

    // Everything the relay and receivers depend on, apart from the payload.
    fn same_header(&self, other: &Self) -> bool {
        self.id == other.id
            && self.logical_id == other.logical_id
            && self.correlation_id == other.correlation_id
            && self.source == other.source
            && self.key == other.key
            && self.kind == other.kind
            && self.version == other.version
            && self.route == other.route
    }

    /// Decode only a matching, valid contract.
    pub fn decode<M: Message>(&self) -> Option<M> {
        if self.kind != M::KIND
            || self.route != M::ROUTE
            || self.version != M::VERSION
            || !self.valid_header()
        {
            return None;
        }
        serde_json::from_value(self.payload.clone())
            .ok()
            .filter(M::valid)
    }
}

/// Implement [`Message`] and a [`Registry`] from one list of payload types.
/// Each entry is `Payload => ("kind", "route", version[, validator])`.
#[macro_export]
macro_rules! message_contracts {
    ($vis:vis $registry:ident { $($ty:ty => ($kind:literal, $route:literal, $version:literal $(, $check:expr)?)),+ $(,)? }) => {
        /// Public integration message contracts.
        $vis struct $registry;
        $(
            impl $crate::messaging::Message for $ty {
                const KIND: &'static str = $kind;
                const ROUTE: &'static str = $route;
                const VERSION: u16 = $version;
                const TYPE: &'static str = concat!(module_path!(), "::", stringify!($ty));
                $(fn valid(&self) -> bool { ($check)(self) })?
            }
        )+
        impl $registry {
            /// The registered contracts, checked by `#[outbox]` at compile time.
            pub const fn contracts(&self) -> &'static [$crate::messaging::Contract] {
                const CONTRACTS: &[$crate::messaging::Contract] =
                    &[$($crate::messaging::Contract::of::<$ty>()),+];
                CONTRACTS
            }
        }
        impl $crate::messaging::Registry for $registry {
            fn accepts(&self, message: &$crate::messaging::Envelope) -> bool {
                match (message.kind.as_str(), message.version) {
                    $(($kind, $version) => message.decode::<$ty>().is_some(),)+
                    _ => false,
                }
            }
        }
    };
}
