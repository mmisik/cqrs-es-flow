//! The global event log as handlers see it.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use cqrs_es::persist::{EventUpcaster, SerializedEvent};
use cqrs_es::{Aggregate, EventEnvelope};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::error::DecodeError;

/// A position in the global log: `(transaction id, position)`.
///
/// Readers only take rows from transactions older than the oldest one still running, ordered
/// by this pair, so a late-committing transaction can never be skipped.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct LogPosition {
    /// The writing transaction's id (`xid8` in Postgres).
    pub tx: u64,
    /// The row's position (`bigserial` in Postgres).
    pub position: i64,
}

impl LogPosition {
    /// Before the first event.
    pub const START: Self = Self { tx: 0, position: 0 };

    /// A position.
    pub const fn new(tx: u64, position: i64) -> Self {
        Self { tx, position }
    }
}

/// One committed event, as copied into the global log.
///
/// Non-exhaustive: a backend builds one with [`new`](Self::new) and the `with_*` setters;
/// handlers read the fields.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LogEvent {
    /// Durable event identity assigned at capture, preserved across replay and moves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<uuid::Uuid>,
    /// Where the event sits in the log.
    pub position: LogPosition,
    /// `Aggregate::TYPE` of the source aggregate.
    pub aggregate_type: String,
    /// Id of the source aggregate.
    pub aggregate_id: String,
    /// Sequence of the event within its aggregate (1-based, as in cqrs-es).
    pub sequence: u64,
    /// `DomainEvent::event_type`.
    pub event_type: String,
    /// `DomainEvent::event_version`.
    pub event_version: String,
    /// Serialized event payload.
    pub payload: serde_json::Value,
    /// Serialized cqrs-es metadata (a string map).
    pub metadata: serde_json::Value,
    /// When the event was written.
    pub occurred_at: DateTime<Utc>,
    /// Whether this log row was tombstoned in place (`payload`/`metadata` scrubbed, sequence kept).
    #[serde(default)]
    pub erased: bool,
}

impl LogEvent {
    /// An event at `position` from `aggregate_type` / `aggregate_id`, number `sequence` of that
    /// aggregate, of `event_type`, with `payload`, written at `occurred_at`. The event version is
    /// `"1.0"` (cqrs-es's default) and the metadata an empty object.
    pub fn new(
        position: LogPosition,
        aggregate_type: impl Into<String>,
        aggregate_id: impl Into<String>,
        sequence: u64,
        event_type: impl Into<String>,
        payload: serde_json::Value,
        occurred_at: DateTime<Utc>,
    ) -> Self {
        Self {
            event_id: None,
            position,
            aggregate_type: aggregate_type.into(),
            aggregate_id: aggregate_id.into(),
            sequence,
            event_type: event_type.into(),
            event_version: "1.0".to_owned(),
            payload,
            metadata: serde_json::json!({}),
            occurred_at,
            erased: false,
        }
    }

    /// Attach the stored identity. Backends must reuse it on every read.
    pub fn with_event_id(mut self, id: uuid::Uuid) -> Self {
        self.event_id = Some(id);
        self
    }

    /// Sets [`event_version`](Self::event_version).
    pub fn with_event_version(mut self, event_version: impl Into<String>) -> Self {
        self.event_version = event_version.into();
        self
    }

    /// Sets [`metadata`](Self::metadata).
    pub fn with_metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = metadata;
        self
    }

    /// Sets [`erased`](Self::erased).
    pub fn with_erased(mut self, erased: bool) -> Self {
        self.erased = erased;
        self
    }

    /// Whether the event comes from aggregate type `A`.
    pub fn is<A: Aggregate>(&self) -> bool {
        self.aggregate_type == A::TYPE
    }

    /// The event as cqrs-es's persistence layer represents it.
    pub fn to_serialized(&self) -> SerializedEvent {
        SerializedEvent::new(
            self.aggregate_id.clone(),
            usize::try_from(self.sequence).unwrap_or(usize::MAX),
            self.aggregate_type.clone(),
            self.event_type.clone(),
            self.event_version.clone(),
            self.payload.clone(),
            self.metadata.clone(),
        )
    }

    /// Applies matching upcasters, in order, then decodes into `A`'s event envelope.
    pub fn decode<A: Aggregate>(
        &self,
        upcasters: &[Box<dyn EventUpcaster>],
    ) -> Result<EventEnvelope<A>, DecodeError> {
        let serialized = upcast(self.to_serialized(), upcasters);
        EventEnvelope::<A>::try_from(serialized).map_err(|source| DecodeError {
            aggregate_type: self.aggregate_type.clone(),
            event_type: self.event_type.clone(),
            event_version: self.event_version.clone(),
            source,
        })
    }

    /// The raw payload as `T`, whose serde format must match the stored one. An enum in serde's
    /// default format is stored as `{"Variant": {..}}`, and as `{"type": "Variant", ..}` with
    /// `#[serde(tag = "type")]`.
    pub fn payload_as<T: DeserializeOwned>(&self) -> Result<T, DecodeError> {
        serde_json::from_value(self.payload.clone()).map_err(|error| DecodeError {
            aggregate_type: self.aggregate_type.clone(),
            event_type: self.event_type.clone(),
            event_version: self.event_version.clone(),
            source: error.into(),
        })
    }

    /// A metadata value, if the metadata is a string map containing `key`.
    pub fn metadata_str(&self, key: &str) -> Option<&str> {
        self.metadata.get(key).and_then(serde_json::Value::as_str)
    }
}

/// Applies every upcaster that accepts the event, in order (cqrs-es keeps its own fold private).
pub fn upcast(event: SerializedEvent, upcasters: &[Box<dyn EventUpcaster>]) -> SerializedEvent {
    upcasters.iter().fold(event, |event, upcaster| {
        if upcaster.can_upcast(&event.event_type, &event.event_version) {
            upcaster.upcast(event)
        } else {
            event
        }
    })
}

/// Which log events a handler wants. Empty sets mean "any".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filter {
    aggregate_types: BTreeSet<String>,
    event_types: BTreeSet<String>,
}

impl Filter {
    /// Every event.
    pub fn all() -> Self {
        Self::default()
    }

    /// Events of aggregate type `A`.
    pub fn aggregate<A: Aggregate>() -> Self {
        Self::all().and_aggregate::<A>()
    }

    /// Adds aggregate type `A`.
    pub fn and_aggregate<A: Aggregate>(self) -> Self {
        self.and_aggregate_type(A::TYPE)
    }

    /// Adds an aggregate type by name.
    pub fn and_aggregate_type(mut self, aggregate_type: impl Into<String>) -> Self {
        self.aggregate_types.insert(aggregate_type.into());
        self
    }

    /// Restricts to these event types (unioned with earlier calls).
    pub fn events<I, S>(mut self, event_types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.event_types
            .extend(event_types.into_iter().map(Into::into));
        self
    }

    /// The aggregate types, empty meaning any.
    pub fn aggregate_types(&self) -> &BTreeSet<String> {
        &self.aggregate_types
    }

    /// The event types, empty meaning any.
    pub fn event_types(&self) -> &BTreeSet<String> {
        &self.event_types
    }

    /// Whether `event` passes the filter.
    pub fn matches(&self, event: &LogEvent) -> bool {
        (self.aggregate_types.is_empty() || self.aggregate_types.contains(&event.aggregate_type))
            && (self.event_types.is_empty() || self.event_types.contains(&event.event_type))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(agg: &str, ty: &str) -> LogEvent {
        LogEvent {
            event_id: Some(uuid::Uuid::new_v4()),
            position: LogPosition::new(1, 1),
            aggregate_type: agg.into(),
            aggregate_id: "a1".into(),
            sequence: 1,
            event_type: ty.into(),
            event_version: "1.0".into(),
            payload: serde_json::json!({}),
            metadata: serde_json::json!({}),
            occurred_at: DateTime::<Utc>::UNIX_EPOCH,
            erased: false,
        }
    }

    #[test]
    fn filter_matches() {
        let f = Filter::all().and_aggregate_type("Order").events(["Paid"]);
        assert!(f.matches(&ev("Order", "Paid")));
        assert!(!f.matches(&ev("Order", "Placed")));
        assert!(!f.matches(&ev("Cart", "Paid")));
        assert!(Filter::all().matches(&ev("X", "Y")));
    }

    #[test]
    fn positions_order_by_tx_then_position() {
        assert!(LogPosition::new(1, 50) < LogPosition::new(2, 10));
        assert!(LogPosition::new(2, 10) < LogPosition::new(2, 11));
    }
}
