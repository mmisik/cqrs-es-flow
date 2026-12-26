#![allow(unused)]
use cqrs_es_flow::{LogEvent, Message, MessageRegistry, outbox};
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Placed", route = "orders", version = 1)]
struct Placed;

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Shipped", route = "orders", version = 1)]
struct Shipped;

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Shipped", route = "orders", version = 1)]
struct Sent;

#[derive(MessageRegistry)]
enum Orders {
    Placed(Placed),
}

struct Unregistered;

#[outbox(subscription = "a", source = "store", registry = Orders::REGISTRY)]
impl Unregistered {
    #[publish]
    async fn placed(&self, log: &LogEvent) -> Placed { Placed }

    #[publish]
    async fn shipped(&self, log: &LogEvent) -> Option<Shipped> { None }
}

struct Ambiguous;

#[outbox(subscription = "b", source = "store")]
impl Ambiguous {
    #[publish]
    async fn shipped(&self, log: &LogEvent) -> Shipped { Shipped }

    #[publish]
    async fn sent(&self, log: &LogEvent) -> Sent { Sent }
}

struct Policy;

#[outbox(subscription = "c", source = "store", malformed = skip)]
impl Policy {
    #[publish]
    async fn placed(&self, log: &LogEvent) -> Placed { Placed }
}

fn main() {}
