//! Behaviour of `#[derive(DomainEvent)]`. Tests name the invariant they cover (`// I1`).
#![allow(
    missing_docs,
    dead_code,
    non_camel_case_types,
    unreachable_pub,
    clippy::expect_used
)]

use cqrs_es::DomainEvent as _;
use cqrs_es::persist::{EventUpcaster, SemanticVersionEventUpcaster, SerializedEvent};
use cqrs_es_flow_derive::DomainEvent;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = "1.0")]
enum Order {
    Placed {
        customer: String,
        total_cents: u64,
    },
    #[domain_event(version = "2.0")]
    StockReserved,
    Paid(u64, String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
enum NoContainerVersion {
    Plain,
    #[domain_event(version = "3")]
    Versioned(u8),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = "7.1")]
struct Snapshot {
    n: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
struct Marker;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
struct Tuple(u8);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = "4.2")]
enum Never {}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
enum Raw {
    r#type,
    r#Match { r#fn: u8 },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
struct r#Loop;

// Several attributes on one item are merged.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = "9.0")]
#[domain_event(crate = ::cqrs_es)]
enum Merged {
    A,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[serde(bound(deserialize = ""))]
enum Generic<T: Clone + std::fmt::Debug + Serialize + serde::de::DeserializeOwned>
where
    T: PartialEq + Send + Sync,
{
    Item(T),
    Pair {
        left: T,
        right: T,
    },
    #[domain_event(version = "2.5")]
    Gone,
}

mod reexport {
    pub use cqrs_es;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(crate = reexport::cqrs_es, version = "5.0")]
enum Through {
    One,
    Two { x: u8 },
}

mod schema_version {
    pub const CANONICAL_EVENT_VERSION: &str = "1.0";
    pub const NEXT: &str = "2.0";
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = schema_version::CANONICAL_EVENT_VERSION)]
enum PathVersion {
    Placed {
        total_cents: u64,
    },
    #[domain_event(version = schema_version::NEXT)]
    Migrated,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = schema_version::CANONICAL_EVENT_VERSION)]
struct PathSnapshot {
    n: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = "1.0")]
enum MixedForms {
    Literal,
    #[domain_event(version = schema_version::NEXT)]
    Path,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = schema_version::CANONICAL_EVENT_VERSION)]
enum SamePathOnEveryVariant {
    A,
    B,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(crate = reexport::cqrs_es, version = schema_version::CANONICAL_EVENT_VERSION)]
enum PathThrough {
    One,
}

#[test]
fn event_type_is_the_variant_identifier() {
    // I1
    let placed = Order::Placed {
        customer: "c".into(),
        total_cents: 1,
    };
    assert_eq!(placed.event_type(), "Placed");
    assert_eq!(Order::StockReserved.event_type(), "StockReserved");
    assert_eq!(Order::Paid(1, "x".into()).event_type(), "Paid");
    assert_eq!(NoContainerVersion::Plain.event_type(), "Plain");
    assert_eq!(NoContainerVersion::Versioned(1).event_type(), "Versioned");
}

#[test]
fn event_type_on_structs_is_the_struct_identifier() {
    // I1
    assert_eq!(Snapshot { n: 1 }.event_type(), "Snapshot");
    assert_eq!(Marker.event_type(), "Marker");
    assert_eq!(Tuple(1).event_type(), "Tuple");
}

#[test]
fn raw_identifiers_lose_their_prefix() {
    // I1
    assert_eq!(Raw::r#type.event_type(), "type");
    assert_eq!(Raw::r#Match { r#fn: 1 }.event_type(), "Match");
    assert_eq!(r#Loop.event_type(), "Loop");
}

#[test]
fn variant_version_beats_container_version_beats_default() {
    // I2
    let placed = Order::Placed {
        customer: "c".into(),
        total_cents: 1,
    };
    assert_eq!(placed.event_version(), "1.0");
    assert_eq!(Order::StockReserved.event_version(), "2.0");
    assert_eq!(Order::Paid(1, "x".into()).event_version(), "1.0");
    assert_eq!(NoContainerVersion::Plain.event_version(), "1.0");
    assert_eq!(NoContainerVersion::Versioned(1).event_version(), "3");
}

#[test]
fn struct_versions() {
    // I2
    assert_eq!(Snapshot { n: 1 }.event_version(), "7.1");
    assert_eq!(Marker.event_version(), "1.0");
    assert_eq!(Tuple(1).event_version(), "1.0");
}

#[test]
fn attributes_merge() {
    // I2
    assert_eq!(Merged::A.event_version(), "9.0");
    assert_eq!(Merged::A.event_type(), "A");
}

#[test]
fn generic_enums_keep_their_bounds() {
    // I1, I2
    let item = Generic::Item(1_u8);
    assert_eq!(item.event_type(), "Item");
    assert_eq!(item.event_version(), "1.0");
    assert_eq!(Generic::Pair { left: 1, right: 2 }.event_type(), "Pair");
    assert_eq!(Generic::<u8>::Gone.event_version(), "2.5");
}

#[test]
fn an_enum_without_variants_compiles() {
    // I2: the methods exist; there is no value to call them on.
    fn assert_event<E: cqrs_es::DomainEvent>() {}
    assert_event::<Never>();
}

#[test]
fn crate_override_names_the_given_path() {
    // I3: the impl resolves `DomainEvent` through `reexport::cqrs_es`.
    assert_eq!(Through::One.event_type(), "One");
    assert_eq!(Through::Two { x: 1 }.event_type(), "Two");
    assert_eq!(Through::One.event_version(), "5.0");
    fn assert_event<E: cqrs_es::DomainEvent>() {}
    assert_event::<Through>();
}

#[test]
fn const_path_versions() {
    // I2: a path version binds the constant, and a variant path overrides the type's.
    assert_eq!(
        PathVersion::Placed { total_cents: 1 }.event_version(),
        "1.0"
    );
    assert_eq!(PathVersion::Migrated.event_version(), "2.0");
    fn assert_event<E: cqrs_es::DomainEvent>() {}
    assert_event::<PathVersion>();
}

#[test]
fn const_path_version_on_a_struct() {
    // I2
    let snapshot = PathSnapshot { n: 1 };
    assert_eq!(snapshot.event_type(), "PathSnapshot");
    assert_eq!(snapshot.event_version(), "1.0");
}

#[test]
fn literal_and_path_versions_mix() {
    // I2: some variants keep a literal, others point at a constant.
    assert_eq!(MixedForms::Literal.event_version(), "1.0");
    assert_eq!(MixedForms::Path.event_version(), "2.0");
}

#[test]
fn the_same_path_on_every_variant() {
    // I2: all variants share one path version; the generated body collapses to one `let`.
    assert_eq!(SamePathOnEveryVariant::A.event_version(), "1.0");
    assert_eq!(SamePathOnEveryVariant::B.event_version(), "1.0");
}

#[test]
fn a_path_version_with_a_crate_override() {
    // I2, I3: the version path resolves in the enum's module, the trait through the override.
    assert_eq!(PathThrough::One.event_version(), "1.0");
    assert_eq!(PathThrough::One.event_type(), "One");
    fn assert_event<E: cqrs_es::DomainEvent>() {}
    assert_event::<PathThrough>();
}

/// `OrderV2` gained `currency` at version 2.0; stored 1.0 events lack it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DomainEvent)]
#[domain_event(version = "1.0")]
enum Invoice {
    #[domain_event(version = "2.0")]
    Issued {
        total_cents: u64,
        currency: String,
    },
    Voided,
}

fn serialize(event: &Invoice, sequence: usize) -> SerializedEvent {
    SerializedEvent::new(
        "inv-1".into(),
        sequence,
        "Invoice".into(),
        event.event_type(),
        event.event_version(),
        serde_json::to_value(event).expect("serializes"),
        json!({}),
    )
}

#[test]
fn derived_type_and_version_drive_the_upcaster_round_trip() {
    // I1, I2
    let upcaster = SemanticVersionEventUpcaster::new(
        "Issued",
        "2.0",
        Box::new(|mut payload| {
            payload["Issued"]["currency"] = json!("USD");
            payload
        }),
    );

    // An event stored by the old code: same type name, version 1.0, no currency.
    let old = SerializedEvent::new(
        "inv-1".into(),
        1,
        "Invoice".into(),
        "Issued".into(),
        "1.0".into(),
        json!({"Issued": {"total_cents": 5}}),
        json!({}),
    );
    assert!(upcaster.can_upcast(&old.event_type, &old.event_version));
    let upcast = upcaster.upcast(old);
    // The upcaster normalises the version to three components.
    assert_eq!(upcast.event_version, "2.0.0");
    let read: Invoice = serde_json::from_value(upcast.payload).expect("deserializes");
    assert_eq!(
        read,
        Invoice::Issued {
            total_cents: 5,
            currency: "USD".into()
        }
    );

    // The current code's own output is recognised as current and left alone.
    let issued = Invoice::Issued {
        total_cents: 9,
        currency: "EUR".into(),
    };
    let stored = serialize(&issued, 2);
    assert_eq!(stored.event_type, "Issued");
    assert_eq!(stored.event_version, "2.0");
    assert!(!upcaster.can_upcast(&stored.event_type, &stored.event_version));
    let read: Invoice = serde_json::from_value(stored.payload).expect("deserializes");
    assert_eq!(read, issued);

    // Another event type is never upcast by it.
    let voided = serialize(&Invoice::Voided, 3);
    assert_eq!(voided.event_type, "Voided");
    assert_eq!(voided.event_version, "1.0");
    assert!(!upcaster.can_upcast(&voided.event_type, &voided.event_version));
}
