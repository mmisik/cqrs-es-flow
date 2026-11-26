#![allow(unused)]
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, DomainEvent, EventEnvelope};
use cqrs_es_flow::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize)]
pub struct Payment;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PaymentEvent {
    Captured,
    Failed,
}

impl DomainEvent for PaymentEvent {
    fn event_type(&self) -> String {
        format!("{self:?}")
    }
    fn event_version(&self) -> String {
        "1".into()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("e")]
pub struct PaymentError;

impl Aggregate for Payment {
    const TYPE: &'static str = "Payment";
    type Command = ();
    type Event = PaymentEvent;
    type Error = PaymentError;
    type Services = ();
    async fn handle(&mut self, _: (), _: &(), _: &EventSink<Self>) -> Result<(), PaymentError> {
        Ok(())
    }
    fn apply(&mut self, _: PaymentEvent) {}
}

pub struct S;

#[derive(Serialize, Deserialize)]
pub struct A;
#[derive(Serialize, Deserialize)]
pub struct B;

pub struct R;

#[cqrs_es_flow::event_handler(name = "r", on = Payment, events(Captured, Refunded))]
impl R {
    async fn handle(&self, _: &mut FlowTx<'_>, _: &EventEnvelope<Payment>, _: &LogEvent) -> Result<(), EventHandlerError> {
        Ok(())
    }
}
fn main() {}
