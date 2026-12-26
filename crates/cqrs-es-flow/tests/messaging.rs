//! Public contract identity and validation without a broker or database.
#![allow(clippy::unwrap_used)]
use chrono::{DateTime, Utc};
use cqrs_es_flow::{FlowError, LogEvent, LogPosition, message_contracts, messaging::*};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Count(u64);
#[derive(Serialize, Deserialize)]
struct Label(String);
message_contracts!(Public {
    Count => ("count", "catalog.totals", 1, |n: &Count| n.0 > 0),
    Label => ("label", "catalog.labels", 2),
});

#[test]
fn identity_follows_event_and_output_across_moves() {
    let mut event = LogEvent::new(
        LogPosition::new(1, 1),
        "sku",
        "a",
        9,
        "Added",
        json!({}),
        Utc::now(),
    );
    assert!(Envelope::from_event("catalog", &event, 0, &Count(1)).is_err());
    event = event.with_event_id(Uuid::new_v4());
    let fact = |e: &LogEvent, i| {
        Envelope::from_event("catalog", e, i, &Count(1))
            .unwrap()
            .unwrap()
    };
    let first = fact(&event, 0);
    event.aggregate_id = "moved/a".into();
    event.position = LogPosition::new(4, 8);
    event.metadata = json!({"correlation_id":Uuid::nil()});
    // The source position is not part of the identity or the default wire format.
    let wire = |m: &Envelope| Codec::JSON.encode(m).unwrap();
    assert_eq!(wire(&first), wire(&fact(&event, 0)));
    let second = fact(&event, 1);
    assert_ne!(first.id, second.id);
    assert_ne!(first.logical_id, second.logical_id);
    assert_ne!(first.key, second.key);
    assert_eq!(first.correlation_id, second.correlation_id);
    let trace = Uuid::new_v4();
    event.metadata = json!({"correlation_id":trace});
    assert_eq!(fact(&event, 0).correlation_id, trace);
    assert_eq!(fact(&event, 0).id, first.id);
    event.erased = true;
    assert!(
        Envelope::from_event("catalog", &event, 0, &Count(1))
            .unwrap()
            .is_none()
    );
}

#[test]
fn contracts_fail_closed() {
    let id = Uuid::new_v4();
    assert!(Envelope::new("source", id, "key", &Count(0)).is_err());
    let mut m = Envelope::new("source", id, "key", &Count(1)).unwrap();
    assert!(Public.accepts(&m));
    assert!(m.decode::<Label>().is_none());
    m.version = 2;
    assert!(!Public.accepts(&m));
    m.version = 1;
    m.route = Label::ROUTE.into();
    assert!(!Public.accepts(&m));
    m.route = Count::ROUTE.into();
    m.payload = json!(0);
    assert!(!Public.accepts(&m));
}

fn sourced() -> Envelope {
    let mut event = LogEvent::new(
        LogPosition::new(1, 1),
        "sku",
        "a",
        9,
        "Added",
        json!({"private": 1}),
        DateTime::UNIX_EPOCH,
    )
    .with_event_id(Uuid::from_u128(7));
    event.metadata = json!({"causation_id": "cause", "email": "secret"});
    Envelope::from_event("catalog", &event, 0, &Count(1))
        .unwrap()
        .unwrap()
}

#[test]
fn default_wire_bytes_are_pinned() {
    let id = Uuid::from_u128(7);
    let command = Envelope::new("catalog", id, "key", &Label("x".into())).unwrap();
    for (message, bytes) in [
        (
            command,
            r#"{"id":"00000000-0000-0000-0000-000000000007","logical_id":"00000000-0000-0000-0000-000000000007","correlation_id":"00000000-0000-0000-0000-000000000007","source":"catalog","key":"key","kind":"label","version":2,"route":"catalog.labels","payload":"x"}"#,
        ),
        (
            sourced(),
            r#"{"id":"0748d4f9-6dde-5024-a2e4-2297e0b008f2","logical_id":"5446692d-f2f8-5f69-8458-5f1e18770329","correlation_id":"a245e101-d1ef-5229-8e78-77f0e1ca5a21","source":"catalog","key":"5446692d-f2f8-5f69-8458-5f1e18770329","kind":"count","version":1,"route":"catalog.totals","payload":1}"#,
        ),
    ] {
        assert_eq!(serde_json::to_string(&message).unwrap(), bytes);
        assert_eq!(encode_checked(&Public, &message).unwrap(), bytes.as_bytes());
    }
}

#[derive(Serialize, Deserialize)]
struct Wire {
    fact: Envelope,
    stream: (String, String, u64),
    occurred_at: DateTime<Utc>,
    causation_id: Option<String>,
}

fn encode(m: &Envelope) -> Result<Vec<u8>, FlowError> {
    let event = m
        .event
        .as_ref()
        .ok_or_else(|| FlowError::Invalid("no source event".into()))?;
    Ok(serde_json::to_vec(&Wire {
        fact: m.clone(),
        stream: (
            event.aggregate_type.clone(),
            event.aggregate_id.clone(),
            event.sequence,
        ),
        occurred_at: event.occurred_at,
        causation_id: event.metadata["causation_id"].as_str().map(Into::into),
    })?)
}

fn decode(bytes: &[u8]) -> Option<Envelope> {
    Some(serde_json::from_slice::<Wire>(bytes).ok()?.fact)
}

const PUBLIC: ContractRegistry = ContractRegistry::new(Public.contracts(), |m| Public.accepts(m));
const FACTS: ContractRegistry = PUBLIC.with_codec(Codec::new(encode, decode));

#[test]
fn custom_codec_carries_the_source_event_through_references() {
    let fact = sourced();
    let bytes = encode_checked(&FACTS, &fact).unwrap();
    let wire: Wire = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(wire.stream, ("sku".into(), "a".into(), 9));
    assert_eq!(wire.occurred_at, DateTime::UNIX_EPOCH);
    assert_eq!(wire.causation_id.as_deref(), Some("cause"));
    let mut plain = fact.clone();
    plain.event = None;
    assert_eq!(FACTS.codec().decode(&bytes).unwrap(), plain);
    assert!(Codec::JSON.decode(&bytes).is_none());

    let dynamic: &dyn Registry = &FACTS;
    assert_eq!(encode_checked(&&FACTS, &fact).unwrap(), bytes);
    assert_eq!(encode_checked(dynamic, &fact).unwrap(), bytes);
    assert_eq!(encode_checked(&dynamic, &fact).unwrap(), bytes);

    // Encoder errors pass through. Debug output and the default format hide the source metadata.
    let error = encode_checked(&FACTS, &plain).unwrap_err();
    assert!(error.to_string().contains("no source event"));
    assert!(!format!("{fact:?}").contains("secret"));
}

type Decode = fn(&[u8]) -> Option<Envelope>;

fn damaged(bytes: &[u8], damage: fn(&mut Envelope)) -> Option<Envelope> {
    let mut message = Codec::JSON.decode(bytes)?;
    damage(&mut message);
    Some(message)
}

#[test]
fn staging_refuses_a_codec_the_relay_could_not_publish() {
    const ANY: ContractRegistry = ContractRegistry::new(&[], |_| true);
    let refused = |registry: ContractRegistry, decode| {
        let registry = registry.with_codec(Codec::new(|m| Codec::JSON.encode(m), decode));
        matches!(
            encode_checked(&registry, &sourced()),
            Err(FlowError::Invalid(_))
        )
    };
    let lossy: [Decode; 9] = [
        |_| None,
        |b| damaged(b, |m| m.id = Uuid::max()),
        |b| damaged(b, |m| m.logical_id = Uuid::max()),
        |b| damaged(b, |m| m.correlation_id = Uuid::max()),
        |b| damaged(b, |m| m.source.clear()),
        |b| damaged(b, |m| m.key.clear()),
        |b| damaged(b, |m| m.kind.clear()),
        |b| damaged(b, |m| m.version += 1),
        |b| damaged(b, |m| m.route.clear()),
    ];
    for (i, decode) in lossy.into_iter().enumerate() {
        assert!(refused(ANY, decode), "case {i}");
    }
    let invalid_payload = |b: &[u8]| damaged(b, |m| m.payload = json!(0));
    assert!(refused(PUBLIC, invalid_payload));
    assert!(!refused(ANY, invalid_payload));
}
