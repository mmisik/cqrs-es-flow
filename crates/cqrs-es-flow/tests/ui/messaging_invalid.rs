#![allow(unused)]
use cqrs_es_flow::{Message, MessageRegistry, inbox, outbox};

#[derive(Message)]
#[message(kind = "Placed", route = "orders", version = 0)]
struct Invalid;

#[derive(MessageRegistry)]
enum BadRegistry {
    Placed,
}

struct Publisher;

#[outbox(subscription = "orders", source = "store")]
impl Publisher {
    #[publish]
    async fn placed(&self, event: Invalid) -> Invalid { event }

    #[publish(event = "Placed")]
    async fn again(&self, event: Invalid) -> Invalid { event }
}

struct Consumer;

#[inbox(consumer = "shipping")]
impl Consumer {
    #[consume]
    async fn placed(&self, tx: &(), body: Invalid) -> Invalid { body }
}

fn main() {}
