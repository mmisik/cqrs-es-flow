#![allow(unused)]
use cqrs_es_flow::{Message, MessageRegistry};
use serde::{Deserialize, Serialize};

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Placed", route = "orders", version = 1)]
struct OrderPlaced;

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Placed", route = "archive", version = 1)]
struct OtherPlaced;

#[derive(MessageRegistry)]
enum Orders {
    Placed(OrderPlaced),
    Other(OtherPlaced),
}

fn main() {}
