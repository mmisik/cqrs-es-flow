#![allow(unused)]
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, DomainEvent};
use cqrs_es_flow::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize)]
pub struct Payment;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PaymentEvent {
    Captured,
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
pub struct A {
    id: String,
}

// The event name is checked like `#[awaits]`: there is no `Captrued` variant.
#[cqrs_es_flow::workflow(name = "x", workflow = S)]
pub enum Flow {
    #[start]
    #[sleeps]
    #[wakes_on(Payment: Captrued, id = self.id.clone())]
    A(A) = A,
}

impl State<S> for A {
    type Next = flow::ANext;
    type Wake = Ticked;
    async fn step(self, _: &S, _: &StepCtx, _: Ticked) -> Result<Next<flow::ANext>, StepError> {
        Ok(Next::poll(self, std::time::Duration::from_secs(1)))
    }
}
fn main() {}
