//! Derived contracts and method dispatch use the same traits as hand-written code.
#![cfg(feature = "macros")]
#![allow(clippy::unwrap_used)]

use chrono::Utc;
use cqrs_es_flow::{
    EventHandler, EventHandlerError, LogEvent, LogPosition, Message, MessageRegistry, inbox,
    messaging::{Disposition, Envelope, InboxHandler, Registry},
    outbox,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "quantity", route = "catalog.quantity", version = 1, validate = Self::positive)]
struct Quantity(u32);

impl Quantity {
    fn positive(&self) -> bool {
        self.0 > 0
    }
}

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "quantity", route = "catalog.quantity", version = 2)]
struct Revised(u32);

#[derive(MessageRegistry)]
enum Catalog {
    Original(Quantity),
    Revised(Revised),
}

#[test]
fn registry_distinguishes_versions_and_checks_invariants() {
    let id = Uuid::new_v4();
    let mut msg = Envelope::new("source", id, "key", &Quantity(3)).unwrap();
    assert!(matches!(
        Catalog::decode(&msg),
        Some(Catalog::Original(Quantity(3)))
    ));
    assert!(Catalog::REGISTRY.accepts(&msg));
    msg.payload = json!(0);
    assert!(!Catalog::REGISTRY.accepts(&msg));
    msg.version = 2;
    let revised = Catalog::decode(&msg).unwrap();
    assert!(matches!(revised, Catalog::Revised(Revised(0))));
    assert!(revised.accepts(&msg));
    msg.route = "other".into();
    assert!(Catalog::decode(&msg).is_none());
}

struct Stock(u32);

#[inbox(consumer = "stock")]
impl Stock {
    #[consume]
    async fn original(&self, db: &mut u32, body: Quantity) -> Result<Disposition, std::io::Error> {
        *db = self.0 + body.0;
        Ok(Disposition::Ack)
    }

    #[consume]
    async fn revised(
        &self,
        db: &mut u32,
        msg: &Envelope,
        body: Revised,
    ) -> Result<Disposition, std::io::Error> {
        assert_eq!(msg.key, "key");
        *db = body.0;
        Ok(Disposition::Ack)
    }
}

#[tokio::test]
async fn inbox_calls_only_the_matching_method() {
    assert_eq!(Stock::CONSUMER, "stock");
    let mut db = 0;
    let handler = Stock(1);
    let mut msg = Envelope::new("source", Uuid::new_v4(), "key", &Quantity(3)).unwrap();
    assert_eq!(
        handler.handle(&mut db, &msg).await.unwrap(),
        Disposition::Ack
    );
    assert_eq!(db, 4);
    msg.payload = json!(0);
    assert_eq!(
        handler.handle(&mut db, &msg).await.unwrap(),
        Disposition::Reject
    );
    assert_eq!(db, 4);
    msg.version = 2;
    assert_eq!(
        handler.handle(&mut db, &msg).await.unwrap(),
        Disposition::Ack
    );
    assert_eq!(db, 0);
}

struct Facts;
#[outbox(subscription = "catalog.facts", source = "catalog", registry = Catalog::REGISTRY)]
impl Facts {
    #[publish(event = "stock.changed")]
    async fn changed(&self, log: &LogEvent) -> Result<Option<Quantity>, EventHandlerError> {
        Ok(log.payload.as_u64().map(|n| Quantity(n as u32)))
    }

    #[publish]
    async fn stock_reset(&self, n: u32) -> Revised {
        Revised(n)
    }
}

#[test]
fn outbox_preserves_subscription_and_event_names() {
    let mut log = LogEvent::new(
        LogPosition::START,
        "sku",
        "a",
        9,
        "stock.changed",
        json!(1),
        Utc::now(),
    );
    assert_eq!(Facts::NAME, "catalog.facts");
    let filter = Facts.filter();
    assert!(filter.matches(&log));
    log.event_type = "StockReset".into();
    assert!(filter.matches(&log));
    log.event_type = "Private".into();
    assert!(!filter.matches(&log));
}

struct Shared;
#[outbox(subscription = "catalog.shared", source = "catalog", registry = Catalog::REGISTRY)]
impl Shared {
    #[publish]
    async fn added(&self, n: u32) -> Quantity {
        Quantity(n)
    }

    // Another path to the same type is not a second contract.
    #[publish]
    async fn removed(&self, n: u32) -> self::Quantity {
        Quantity(n)
    }

    #[cfg(any())]
    #[publish(event = "Added")]
    async fn disabled(&self, n: Missing) -> Missing {
        n
    }
}

struct Gated;
#[inbox(consumer = "gated")]
impl Gated {
    #[consume]
    async fn kept(&self, db: &mut u32, body: Quantity) -> Result<Disposition, std::io::Error> {
        *db = body.0;
        Ok(Disposition::Ack)
    }

    #[cfg(any())]
    #[consume]
    async fn disabled(&self, db: &mut u32, body: Missing) -> Missing {
        body
    }
}

struct Generic<T>(T);
#[inbox(consumer = "generic")]
impl<T: Message + Clone + Into<u32>> Generic<T> {
    #[consume]
    async fn apply(&self, db: &mut u32, body: T) -> Result<Disposition, std::io::Error> {
        *db = body.into();
        Ok(Disposition::Ack)
    }
}

#[outbox(subscription = "catalog.generic", source = "catalog")]
impl<T: Message + Clone + Into<u32> + 'static> Generic<T> {
    #[publish]
    async fn changed(&self, _log: &LogEvent) -> T {
        self.0.clone()
    }
}

#[derive(Message, Clone, Serialize, Deserialize)]
#[message(kind = "level", route = "catalog.level", version = 1)]
struct Level(u32);
impl From<Level> for u32 {
    fn from(level: Level) -> Self {
        level.0
    }
}

#[tokio::test]
async fn handlers_support_cfg_shared_outputs_and_generics() {
    let filter = Shared.filter();
    let events: Vec<_> = filter.event_types().iter().map(String::as_str).collect();
    assert_eq!(events, ["Added", "Removed"]);

    let mut db = 0;
    let quantity = Envelope::new("source", Uuid::new_v4(), "key", &Quantity(3)).unwrap();
    Gated.handle(&mut db, &quantity).await.unwrap();
    assert_eq!(db, 3);

    let level = Envelope::new("source", Uuid::new_v4(), "key", &Level(8)).unwrap();
    let handler = Generic(Level(8));
    assert!(handler.accepts(&level) && !handler.accepts(&quantity));
    InboxHandler::handle(&handler, &mut db, &level)
        .await
        .unwrap();
    assert_eq!(db, 8);
}
