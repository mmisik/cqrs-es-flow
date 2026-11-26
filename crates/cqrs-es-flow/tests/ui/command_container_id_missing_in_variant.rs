#![allow(unused)]
use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::{Command, DomainEvent};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
pub enum OrderEvent {
    Placed,
}

#[derive(Debug, thiserror::Error)]
#[error("e")]
pub struct OrderError;

#[derive(Default, Serialize, Deserialize)]
pub struct Order;

impl Aggregate for Order {
    const TYPE: &'static str = "Order";
    type Command = OrderCommand;
    type Event = OrderEvent;
    type Error = OrderError;
    type Services = ();
    async fn handle(&mut self, _: OrderCommand, _: &(), _: &EventSink<Self>) -> Result<(), OrderError> {
        Ok(())
    }
    fn apply(&mut self, _: OrderEvent) {}
}

#[derive(Command)]
#[command(aggregate = Order, id = order_id)]
pub enum OrderCommand {
    Place { order_id: String },
    Reserve { id: String },
}

fn main() {}
