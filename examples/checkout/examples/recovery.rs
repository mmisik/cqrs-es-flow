//! cargo run -p checkout --example recovery
//! A payment commits, its response is lost, then the result broker goes offline.
#![allow(clippy::print_stdout)]

use checkout::{
    app::Settings,
    domain::{Payment, PaymentCommand, PaymentOutcome, payment_id},
    mem::{MemApp, MemCqrs},
    workflow::PaymentStatus,
};
use cqrs_es_flow::{
    MemEventStore, Message,
    messaging::{
        BoxError, Envelope, Publisher,
        observation::NoopObserver,
        recoverable::{
            Action, Admission, AdmissionError, Attempt, CommandHandler, Executor, Input,
            JsonProtocol, Lease, MemoryCommands, Outcome, Policy, Terminal, sweep,
        },
    },
};
use serde::{Deserialize, Serialize};
use std::{future::Future, sync::Mutex};
use uuid::Uuid;

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Capture", route = "payments.capture", version = 1)]
struct Capture {
    cents: u64,
}

#[derive(Message, Serialize, Deserialize)]
#[message(kind = "Receipt", route = "payments.receipt", version = 1)]
struct Receipt {
    captured: bool,
}

struct Payments {
    events: MemEventStore<Payment>,
    commands: MemCqrs<Payment>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Failure {
    Store,
    LostResponse,
}

impl CommandHandler for Payments {
    type Message = Envelope;
    type Response = (Terminal, Receipt);
    type Code = Failure;
    const CODES: &'static [(Failure, &'static str)] = &[
        (Failure::Store, "store"),
        (Failure::LostResponse, "lost_response"),
    ];

    async fn business_key(&self, message: &Envelope) -> Result<String, Failure> {
        Ok(payment_id(&message.key))
    }

    fn ordering_key(&self, message: &Envelope) -> String {
        payment_id(&message.key)
    }

    async fn recover(
        &self,
        message: &Envelope,
        _: Attempt,
    ) -> Result<Option<Self::Response>, Failure> {
        let request = message.decode::<Capture>().ok_or(Failure::Store)?;
        let evidence = self
            .events
            .outcome(&payment_id(&message.key))
            .await
            .map_err(|_| Failure::Store)?;
        Ok(evidence.map(|outcome| {
            let captured = matches!(outcome, PaymentOutcome::Captured { amount_cents } if amount_cents == request.cents);
            let status = if captured { Terminal::Completed } else { Terminal::Rejected };
            (status, Receipt { captured })
        }))
    }

    async fn execute(&self, message: &Envelope, _: Attempt) -> Outcome<Self::Response, Failure> {
        let Some(request) = message.decode::<Capture>() else {
            return Outcome::Transient(Failure::Store);
        };
        let command = PaymentCommand::Capture {
            amount_cents: request.cents,
        };
        if self
            .commands
            .execute(&payment_id(&message.key), command)
            .await
            .is_err()
        {
            return Outcome::Transient(Failure::Store);
        }
        // Fault injection after the independent append. Payment can settle only once.
        Outcome::Transient(Failure::LostResponse)
    }
}

// The demo supplies its own input. A real driver must also authenticate the sender.
struct CheckoutOnly;
impl Admission<Envelope> for CheckoutOnly {
    fn authorized(&self, message: &Envelope) -> bool {
        message.source == "checkout"
    }
    async fn writable(&self) -> bool {
        true
    }
    async fn around<T: Send>(
        &self,
        _: &Envelope,
        _: Lease,
        run: impl Future<Output = T> + Send,
    ) -> Result<T, AdmissionError> {
        Ok(run.await)
    }
}

#[derive(Default)]
struct Broker {
    offline: bool,
    deliveries: Mutex<Vec<(Uuid, Vec<u8>)>>,
}

impl Publisher for Broker {
    async fn publish(&self, route: &str, id: Uuid, bytes: &[u8]) -> Result<(), BoxError> {
        if self.offline {
            return Err("broker offline".into());
        }
        assert_eq!(route, "payments.receipt");
        self.deliveries
            .lock()
            .map_err(|_| "broker lock")?
            .push((id, bytes.to_vec()));
        Ok(())
    }
}

#[cfg(not(test))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxError> {
    scenario().await
}

#[cfg_attr(test, tokio::test)]
async fn scenario() -> Result<(), BoxError> {
    let app = MemApp::new(Settings::default())?;
    let order = "order-a";
    app.place(order, 4200).await?;
    app.settle().await?;
    let executor = Executor {
        protocol: JsonProtocol::<Capture, Receipt, 1>::new("billing"),
        handler: Payments {
            events: app.payment_events.clone(),
            commands: app.payments.clone(),
        },
        admission: CheckoutOnly,
        policy: Policy::default(),
    };
    let store = MemoryCommands::default();
    let request = |cents| -> Result<Vec<u8>, BoxError> {
        let message = Envelope::new("checkout", Uuid::new_v4(), order, &Capture { cents })?;
        Ok(serde_json::to_vec(&message)?)
    };
    let raw = request(4200)?;
    let input = |deliveries, replay| Input {
        raw: &raw,
        deliveries,
        owner: Uuid::new_v4(),
        replay,
    };
    let offline = Broker {
        offline: true,
        ..Default::default()
    };
    let first = executor
        .handle(&store, &offline, input(1, None), &NoopObserver)
        .await?;
    let Action::Retry(delay) = first.action else {
        return Err("expected retry".into());
    };
    println!("Capture committed, response lost. Retry in {delay:?}.");
    store.advance(delay);
    let second = executor
        .handle(&store, &offline, input(2, None), &NoopObserver)
        .await?;
    assert_eq!(second.action, Action::Ack);
    println!("Recovered from Payment. Receipt stored while broker offline.");

    let online = Broker::default();
    assert_eq!(sweep(&store, &online, 10).await?, 1);
    assert_eq!(sweep(&store, &online, 10).await?, 0);
    // Ordinary redelivery is silent. Explicit replay gets a new broker deduplication ID.
    for (delivery, expected) in [(input(3, None), 1), (input(4, Some(Uuid::new_v4())), 2)] {
        assert_eq!(
            executor
                .handle(&store, &online, delivery, &NoopObserver)
                .await?
                .action,
            Action::Ack
        );
        assert_eq!(
            online.deliveries.lock().map_err(|_| "broker lock")?.len(),
            expected
        );
    }
    // A new message ID cannot change the amount for the same business key.
    let changed = request(5000)?;
    let conflict = executor
        .handle(
            &store,
            &online,
            Input {
                raw: &changed,
                ..input(1, None)
            },
            &NoopObserver,
        )
        .await?;
    assert_eq!(conflict.action, Action::Conflict);
    assert_eq!(store.conflicts(), 1);
    println!("Conflicting capture for the same order rejected.");
    let sent = online.deliveries.into_inner().map_err(|_| "broker lock")?;
    assert_eq!(sent.len(), 2);
    assert_ne!(sent[0].0, sent[1].0);
    assert_eq!(sent[0].1, sent[1].1);
    let receipt: Envelope = serde_json::from_slice(&sent[0].1)?;
    assert!(receipt.decode::<Receipt>().is_some_and(|r| r.captured));
    app.settle().await?;
    assert_eq!(
        app.store.log().iter().filter(|e| e.is::<Payment>()).count(),
        1
    );
    assert_eq!(
        app.order_events(order),
        ["Placed", "StockReserved", "Confirmed"]
    );
    println!("One capture, one receipt and one requested replay. {order} confirmed.");
    Ok(())
}
