//! Reference implementation of the public recovery suite.
#![cfg(feature = "mem")]
use cqrs_es_flow::{
    conformance::messaging::*,
    messaging::{BoxError, recoverable::MemoryCommands},
};
use std::time::Duration;

#[derive(Default)]
struct Fixture(MemoryCommands);
impl CommandFixture for Fixture {
    type Store = MemoryCommands;
    async fn reset(&mut self) -> Result<(), BoxError> {
        self.0 = MemoryCommands::default();
        Ok(())
    }
    fn store(&self) -> &Self::Store {
        &self.0
    }
    async fn advance(&self, by: Duration) -> Result<(), BoxError> {
        self.0.advance(by);
        Ok(())
    }
    async fn conflicts(&self) -> Result<usize, BoxError> {
        Ok(self.0.conflicts())
    }
}
#[tokio::test]
async fn crash_windows() {
    cqrs_es_flow::conformance::messaging::crash_windows(&mut Fixture::default()).await;
}
#[tokio::test]
async fn identity_and_replays() {
    cqrs_es_flow::conformance::messaging::identity_and_replays(&mut Fixture::default()).await;
}
#[tokio::test]
async fn poison_and_redrive() {
    cqrs_es_flow::conformance::messaging::poison_and_redrive(&mut Fixture::default()).await;
}
#[tokio::test]
async fn stale_owner() {
    cqrs_es_flow::conformance::messaging::stale_owner(&mut Fixture::default()).await;
}
#[tokio::test]
async fn lease_exhaustion_poisons_without_running() {
    cqrs_es_flow::conformance::messaging::lease_exhaustion_poisons_without_running(
        &mut Fixture::default(),
    )
    .await;
}
#[tokio::test]
async fn sweep_fairness() {
    cqrs_es_flow::conformance::messaging::sweep_fairness(&mut Fixture::default()).await;
}

#[cfg(test)]
mod unit {
    use chrono::Utc;
    use cqrs_es_flow::{
        Filter, FlowError, LogEvent, LogPosition, RetryPolicy,
        messaging::{
            BoxError, Codec, Envelope, Message, Publication, PublishOutcome, Publisher, Registry,
            Relay, Violation,
            observation::{
                Event, Failure, Observe, OutboxHealth, OutboxSamples, OutboxSnapshot,
                PublicationHealth, ViolationCounts, refresh_publications,
            },
            publication::{
                Draft, FactRegistry, LaterFact, MapError, Mapped, Mapping, Record, Refusal,
                Resolution, Translator, ViolationStore,
            },
            publish_one_observed,
            recoverable::{
                Action, Admission, AdmissionError, Attempt, CommandHandler, Executor, Handled,
                JsonProtocol, Lease, Outcome, Policy, Terminal,
            },
        },
    };
    use serde::{Deserialize, Serialize};
    use std::{
        collections::BTreeMap,
        future::Future,
        sync::{Arc, Mutex},
        time::Duration,
    };
    use uuid::Uuid;

    use super::MemoryCommands;

    #[derive(Serialize, Deserialize)]
    struct Ping(u32);
    impl Message for Ping {
        const KIND: &'static str = "Ping";
        const VERSION: u16 = 1;
        const ROUTE: &'static str = "ping";
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Code {
        LookupDown,
        Unregistered,
    }

    struct Recorder {
        events: Mutex<Vec<String>>,
    }

    impl Recorder {
        fn new() -> Self {
            Self {
                events: Mutex::new(Vec::new()),
            }
        }

        fn take(&self) -> Result<Vec<String>, BoxError> {
            let mut events = self.events.lock().map_err(|_| "poisoned")?;
            Ok(std::mem::take(&mut *events))
        }
    }

    impl Observe for Recorder {
        fn event(&self, event: Event<'_>) {
            let entry = match event {
                Event::Gauge(gauge, value) => format!("gauge:{gauge:?}={value}"),
                Event::Decision(route, action) => format!("decision:{route}:{action:?}"),
                Event::TransientFailure(route, code) => format!("transient:{route}:{code}"),
                Event::DeliveryFailed(route, Failure::Panicked) => format!("panicked:{route}"),
                Event::DeliveryFailed(route, Failure::Error(error)) => {
                    format!("delivery_failed:{route}:{error}")
                }
                Event::RenewFailed(route) => format!("renew_failed:{route}"),
                Event::ProgressFailed(route) => format!("progress_failed:{route}"),
                Event::Archived(route, code) => format!("archived:{route}:{code}"),
                Event::ArchiveFailed(route, code, _) => format!("archive_failed:{route}:{code}"),
                Event::SettleFailed(route, _) => format!("settle_failed:{route}"),
                Event::Published => "published".into(),
                Event::PublishFailed => "publish_failed".into(),
                Event::ClaimLost => "claim_lost".into(),
                Event::Swept(count) => format!("swept:{count}"),
                Event::Failed(worker) => format!("failed:{worker}"),
            };
            if let Ok(mut events) = self.events.lock() {
                events.push(entry);
            }
        }
    }

    struct Handler {
        key_err: Option<Code>,
        transient_on_execute: bool,
    }

    impl CommandHandler for Handler {
        type Message = Envelope;
        type Response = (Terminal, Ping);
        type Code = Code;
        const CODES: &'static [(Code, &'static str)] = &[(Code::LookupDown, "lookup_down")];

        async fn business_key(&self, message: &Envelope) -> Result<String, Code> {
            if let Some(code) = self.key_err {
                return Err(code);
            }
            Ok(message.key.clone())
        }

        fn ordering_key(&self, message: &Envelope) -> String {
            message.key.clone()
        }

        async fn recover(&self, _: &Envelope, _: Attempt) -> Result<Option<Self::Response>, Code> {
            Ok(None)
        }

        async fn execute(&self, _: &Envelope, _: Attempt) -> Outcome<Self::Response, Code> {
            if self.transient_on_execute {
                Outcome::Transient(Code::LookupDown)
            } else {
                Outcome::Done((Terminal::Completed, Ping(1)))
            }
        }
    }

    struct AllowAll;
    impl Admission<Envelope> for AllowAll {
        fn authorized(&self, _: &Envelope) -> bool {
            true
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

    struct Sink {
        fail: bool,
    }
    impl Publisher for Sink {
        async fn publish(&self, _: &str, _: Uuid, _: &[u8]) -> Result<(), BoxError> {
            if self.fail {
                Err("down".into())
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn policy_backoff_saturates_without_overflow() {
        let policy = Policy {
            initial: Duration::from_secs(2),
            cap: Duration::from_secs(10),
            ..Policy::default()
        };
        assert_eq!(policy.backoff(0), Duration::from_secs(2));
        assert_eq!(policy.backoff(1), Duration::from_secs(2));
        assert_eq!(policy.backoff(2), Duration::from_secs(4));
        assert_eq!(policy.backoff(3), Duration::from_secs(8));
        assert_eq!(policy.backoff(4), Duration::from_secs(10));
        assert_eq!(policy.backoff(32), Duration::from_secs(10));
        assert_eq!(policy.backoff(u32::MAX), Duration::from_secs(10));
    }

    #[tokio::test]
    async fn business_key_failure_emits_transient_and_applies_backoff() -> Result<(), BoxError> {
        let exec = Executor {
            protocol: JsonProtocol::<Ping, Ping, 7>::new("svc"),
            handler: Handler {
                key_err: Some(Code::LookupDown),
                transient_on_execute: false,
            },
            admission: AllowAll,
            policy: Policy {
                initial: Duration::from_secs(2),
                cap: Duration::from_secs(6),
                ..Policy::default()
            },
        };
        let store = MemoryCommands::default();
        let sink = Sink { fail: false };
        let observer = Arc::new(Recorder::new());
        let id = Uuid::new_v4();
        let raw = serde_json::to_vec(&Envelope::new("cli", id, "k1", &Ping(1))?)?;
        let dyn_observer: &dyn Observe = observer.as_ref();

        for (deliveries, expected_delay) in [(1, 2), (2, 4), (3, 6)] {
            let handled = exec
                .handle(
                    &store,
                    &sink,
                    cqrs_es_flow::messaging::recoverable::Input {
                        raw: &raw,
                        deliveries,
                        owner: Uuid::new_v4(),
                        replay: None,
                    },
                    dyn_observer,
                )
                .await?;
            assert_eq!(
                handled,
                Handled {
                    message_id: Some(id),
                    action: Action::Retry(Duration::from_secs(expected_delay)),
                }
            );
        }
        assert_eq!(
            observer.take()?,
            vec![
                "transient:ping:lookup_down",
                "transient:ping:lookup_down",
                "transient:ping:lookup_down",
            ]
        );
        Ok(())
    }

    /// A standby may run an older version than the active service. It must hand back a
    /// delivery it cannot decode or authorize, even past the malformed budget.
    #[tokio::test]
    async fn standby_never_judges_a_delivery() -> Result<(), BoxError> {
        struct Gate(bool);
        impl Admission<Envelope> for Gate {
            fn authorized(&self, _: &Envelope) -> bool {
                false
            }
            async fn writable(&self) -> bool {
                self.0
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
        let forged = serde_json::to_vec(&Envelope::new("cli", Uuid::new_v4(), "k1", &Ping(1))?)?;
        for (raw, active) in [
            (b"not json".as_slice(), Action::Invalid),
            (forged.as_slice(), Action::SourceViolation),
        ] {
            for (open, expected) in [
                (false, Action::Retry(Duration::from_secs(30))),
                (true, active),
            ] {
                let exec = Executor {
                    protocol: JsonProtocol::<Ping, Ping, 7>::new("svc"),
                    handler: Handler {
                        key_err: None,
                        transient_on_execute: false,
                    },
                    admission: Gate(open),
                    policy: Policy::default(),
                };
                let handled = exec
                    .handle(
                        &MemoryCommands::default(),
                        &Sink { fail: false },
                        cqrs_es_flow::messaging::recoverable::Input {
                            raw,
                            deliveries: 50,
                            owner: Uuid::new_v4(),
                            replay: None,
                        },
                        &Recorder::new(),
                    )
                    .await?;
                assert_eq!(handled.action, expected, "open={open}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn unregistered_business_key_error_fails_without_observing() -> Result<(), BoxError> {
        let exec = Executor {
            protocol: JsonProtocol::<Ping, Ping, 7>::new("svc"),
            handler: Handler {
                key_err: Some(Code::Unregistered),
                transient_on_execute: false,
            },
            admission: AllowAll,
            policy: Policy::default(),
        };
        let store = MemoryCommands::default();
        let sink = Sink { fail: false };
        let observer = Recorder::new();
        let raw = serde_json::to_vec(&Envelope::new("cli", Uuid::new_v4(), "k1", &Ping(1))?)?;
        let result = exec
            .handle(
                &store,
                &sink,
                cqrs_es_flow::messaging::recoverable::Input {
                    raw: &raw,
                    deliveries: 1,
                    owner: Uuid::new_v4(),
                    replay: None,
                },
                &observer,
            )
            .await;
        assert!(result.is_err());
        assert!(observer.take()?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn transient_outcome_emits_transient_failure() -> Result<(), BoxError> {
        let exec = Executor {
            protocol: JsonProtocol::<Ping, Ping, 7>::new("svc"),
            handler: Handler {
                key_err: None,
                transient_on_execute: true,
            },
            admission: AllowAll,
            policy: Policy::default(),
        };
        let store = MemoryCommands::default();
        let sink = Sink { fail: false };
        let observer = Arc::new(Recorder::new());
        let id = Uuid::new_v4();
        let raw = serde_json::to_vec(&Envelope::new("cli", id, "k1", &Ping(1))?)?;
        let handled = exec
            .handle(
                &store,
                &sink,
                cqrs_es_flow::messaging::recoverable::Input {
                    raw: &raw,
                    deliveries: 1,
                    owner: Uuid::new_v4(),
                    replay: None,
                },
                &observer,
            )
            .await?;
        assert_eq!(
            handled,
            Handled {
                message_id: Some(id),
                action: Action::Retry(Duration::from_secs(2)),
            }
        );
        assert_eq!(observer.take()?, vec!["transient:ping:lookup_down"]);
        Ok(())
    }

    struct StaticHealth(OutboxSnapshot);
    impl OutboxHealth for StaticHealth {
        async fn snapshot(&self) -> Result<OutboxSnapshot, BoxError> {
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn outbox_samples_emit_unified_gauges_and_zero_vanished_reasons() -> Result<(), BoxError>
    {
        let mut samples = OutboxSamples::default();
        let observer = Recorder::new();
        let first = StaticHealth(OutboxSnapshot {
            unpublished: 4,
            oldest: Duration::from_secs(9),
            reasons: BTreeMap::from([(
                "undecodable".into(),
                ViolationCounts {
                    recorded: 3,
                    open: 2,
                },
            )]),
        });
        samples.refresh(&first, &observer).await?;
        assert_eq!(
            observer.take()?,
            vec![
                "gauge:Unpublished=4",
                "gauge:OldestUnpublished=9",
                "gauge:OpenViolations=2",
                "gauge:ViolationsRecorded(\"undecodable\")=3",
                "gauge:ViolationsOpen(\"undecodable\")=2",
            ]
        );
        let second = StaticHealth(OutboxSnapshot::default());
        samples.refresh(&second, &observer).await?;
        assert_eq!(
            observer.take()?,
            vec![
                "gauge:Unpublished=0",
                "gauge:OldestUnpublished=0",
                "gauge:OpenViolations=0",
                "gauge:ViolationsRecorded(\"undecodable\")=0",
                "gauge:ViolationsOpen(\"undecodable\")=0",
            ]
        );
        Ok(())
    }

    struct StubRegistry;
    impl Registry for StubRegistry {
        fn accepts(&self, message: &Envelope) -> bool {
            message.decode::<Ping>().is_some()
        }
        fn codec(&self) -> Codec {
            Codec::JSON
        }
    }

    struct StubRelay {
        publication: Mutex<Option<Publication>>,
        finish_err: Option<fn() -> FlowError>,
    }

    impl Relay for StubRelay {
        async fn claim(&self, _: Duration) -> Result<Option<Publication>, FlowError> {
            Ok(self
                .publication
                .lock()
                .map_err(|_| FlowError::Invalid("poisoned".into()))?
                .take())
        }
        async fn finish(&self, _: &Publication, _: Option<Duration>) -> Result<(), FlowError> {
            match self.finish_err {
                Some(make) => Err(make()),
                None => Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn publish_one_observed_emits_publish_failed_and_claim_lost() -> Result<(), BoxError> {
        let envelope = Envelope::new("cli", Uuid::new_v4(), "k1", &Ping(1))?;
        let bytes = serde_json::to_vec(&envelope)?;
        let relay = StubRelay {
            publication: Mutex::new(Some(Publication {
                message_id: envelope.id,
                logical_id: envelope.logical_id,
                token: Uuid::new_v4(),
                attempt: 1,
                bytes,
            })),
            finish_err: Some(|| FlowError::ClaimLost),
        };
        let observer = Recorder::new();
        let result = publish_one_observed(
            &relay,
            &Sink { fail: true },
            &StubRegistry,
            Duration::from_secs(10),
            &RetryPolicy::default(),
            &observer,
        )
        .await;
        assert!(matches!(result, Err(FlowError::ClaimLost)));
        assert_eq!(observer.take()?, vec!["publish_failed", "claim_lost"]);

        let envelope = Envelope::new("cli", Uuid::new_v4(), "k2", &Ping(2))?;
        let relay = StubRelay {
            publication: Mutex::new(Some(Publication {
                message_id: envelope.id,
                logical_id: envelope.logical_id,
                token: Uuid::new_v4(),
                attempt: 1,
                bytes: serde_json::to_vec(&envelope)?,
            })),
            finish_err: None,
        };
        let outcome = publish_one_observed(
            &relay,
            &Sink { fail: true },
            &StubRegistry,
            Duration::from_secs(10),
            &RetryPolicy::default(),
            &observer,
        )
        .await?;
        assert!(matches!(outcome, PublishOutcome::Retry(_)));
        assert_eq!(observer.take()?, vec!["publish_failed"]);
        Ok(())
    }

    struct StubMapping {
        result: fn() -> Result<Mapped, MapError>,
    }
    impl Mapping for StubMapping {
        const SUBSCRIPTION: &'static str = "sub";
        type Connection = ();
        type Public = ();
        fn filter(&self) -> Filter {
            Filter::all()
        }
        fn public(&self, _: &str, _: &str) -> Option<()> {
            Some(())
        }
        async fn map(&self, (): (), _: &LogEvent, _: &mut ()) -> Result<Mapped, MapError> {
            (self.result)()
        }
    }

    struct StubFacts;
    impl FactRegistry for StubFacts {
        fn prepare(&self, _: &LogEvent, _: usize, _: Draft) -> Result<Envelope, MapError> {
            Err(MapError::Malformed("unused"))
        }
        fn ordered(&self, _: &Envelope) -> bool {
            false
        }
    }

    struct StubViolations {
        source: LogEvent,
        later: Vec<LogEvent>,
        later_fact: fn() -> LaterFact,
        locked: std::sync::atomic::AtomicUsize,
    }
    impl ViolationStore for StubViolations {
        type Connection = ();
        async fn record(&self, _: &mut (), _: Violation<'_>) -> Result<bool, BoxError> {
            Ok(true)
        }
        async fn list(&self, _: bool, _: u32) -> Result<Vec<Record>, BoxError> {
            Ok(Vec::new())
        }
        async fn lock(&self, _: &mut (), _: i64) -> Result<Option<Record>, BoxError> {
            Ok(None)
        }
        async fn lock_aggregate(&self, _: &mut (), _: &Record, _: &str) -> Result<(), BoxError> {
            self.locked
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn source(&self, _: &mut (), _: &Record) -> Result<Option<LogEvent>, BoxError> {
            Ok(Some(self.source.clone()))
        }
        async fn later_fact(
            &self,
            _: &mut (),
            _: &Record,
            _: &Envelope,
        ) -> Result<LaterFact, BoxError> {
            Ok((self.later_fact)())
        }
        async fn later_events(
            &self,
            _: &mut (),
            _: &Record,
            _: &str,
            after: u64,
            limit: u32,
        ) -> Result<Vec<LogEvent>, BoxError> {
            Ok(self
                .later
                .iter()
                .filter(|event| event.sequence > after)
                .take(limit as usize)
                .cloned()
                .collect())
        }
        async fn resolve(
            &self,
            _: &mut (),
            _: i64,
            _: Resolution,
            _: &str,
        ) -> Result<(), BoxError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn translator_plan_preserves_bounded_refusal_reasons() -> Result<(), BoxError> {
        let event_id = Uuid::new_v4();
        let event = LogEvent::new(
            LogPosition::new(1, 1),
            "Agg",
            "id-1",
            1,
            "Evt",
            serde_json::json!({}),
            Utc::now(),
        )
        .with_event_id(event_id);
        let row = Record {
            id: 1,
            subscription: Some("sub".into()),
            event_id: Some(event_id),
            aggregate_type: "Agg".into(),
            aggregate_id: "id-1".into(),
            sequence: 1,
            event_type: "Evt".into(),
            reason: "undecodable".into(),
            detected_at: Utc::now(),
            resolution: None,
        };
        let store = StubViolations {
            source: event,
            later: Vec::new(),
            later_fact: || LaterFact::NotPublished,
            locked: std::sync::atomic::AtomicUsize::new(0),
        };
        let malformed = Translator {
            mapping: StubMapping {
                result: || Err(MapError::Malformed("bad_shape")),
            },
            facts: StubFacts,
        };
        assert!(matches!(
            malformed.plan(&mut (), &store, &row).await?,
            Err(Refusal::Malformed("bad_shape"))
        ));
        let omitted = Translator {
            mapping: StubMapping {
                result: || Ok(Mapped::Nothing("ignored_state")),
            },
            facts: StubFacts,
        };
        assert!(matches!(
            omitted.plan(&mut (), &store, &row).await?,
            Err(Refusal::NoFact("ignored_state"))
        ));
        assert_eq!(store.locked.load(std::sync::atomic::Ordering::SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    async fn refresh_publications_emits_two_signal_gauges_and_zeroes() -> Result<(), BoxError> {
        struct StaticTwoSignal(Duration, u64);
        impl PublicationHealth for StaticTwoSignal {
            async fn health(&self) -> Result<(Duration, u64), BoxError> {
                Ok((self.0, self.1))
            }
        }
        let observer = Recorder::new();
        refresh_publications(&StaticTwoSignal(Duration::from_secs(7), 3), &observer).await?;
        assert_eq!(
            observer.take()?,
            vec!["gauge:OldestUnpublished=7", "gauge:OpenViolations=3",]
        );
        refresh_publications(&StaticTwoSignal(Duration::ZERO, 0), &observer).await?;
        assert_eq!(
            observer.take()?,
            vec!["gauge:OldestUnpublished=0", "gauge:OpenViolations=0",]
        );
        Ok(())
    }

    #[tokio::test]
    async fn ordered_repair_refuses_invalid_successor() -> Result<(), BoxError> {
        struct SeqMapping;
        impl Mapping for SeqMapping {
            const SUBSCRIPTION: &'static str = "sub";
            type Connection = ();
            type Public = ();
            fn filter(&self) -> Filter {
                Filter::all()
            }
            fn public(&self, _: &str, _: &str) -> Option<()> {
                Some(())
            }
            async fn map(&self, (): (), event: &LogEvent, _: &mut ()) -> Result<Mapped, MapError> {
                if event.sequence == 1 {
                    Ok(Mapped::Facts(vec![Draft {
                        kind: Ping::KIND,
                        version: Ping::VERSION,
                        body: serde_json::json!(1),
                        occurred_at: None,
                    }]))
                } else {
                    Err(MapError::Malformed("oversized"))
                }
            }
        }

        let first_id = Uuid::new_v4();
        let first = LogEvent::new(
            LogPosition::new(1, 1),
            "Agg",
            "id-1",
            1,
            "Evt",
            serde_json::json!({}),
            Utc::now(),
        )
        .with_event_id(first_id);
        let later = LogEvent::new(
            LogPosition::new(1, 2),
            "Agg",
            "id-1",
            2,
            "Evt",
            serde_json::json!({}),
            Utc::now(),
        )
        .with_event_id(Uuid::new_v4());
        let row = Record {
            id: 1,
            subscription: Some("sub".into()),
            event_id: Some(first_id),
            aggregate_type: "Agg".into(),
            aggregate_id: "id-1".into(),
            sequence: 1,
            event_type: "Evt".into(),
            reason: "undecodable".into(),
            detected_at: Utc::now(),
            resolution: None,
        };
        let store = StubViolations {
            source: first,
            later: vec![later],
            later_fact: || LaterFact::Unknown,
            locked: std::sync::atomic::AtomicUsize::new(0),
        };
        let facts = cqrs_es_flow::messaging::publication::Facts::new(
            "svc",
            vec![cqrs_es_flow::messaging::publication::Entry::new::<Ping>(
                true,
            )],
            4096,
            Codec::JSON,
        )?;
        let translator = Translator {
            mapping: SeqMapping,
            facts,
        };
        assert_eq!(
            translator.plan(&mut (), &store, &row).await?,
            Err(Refusal::Superseded)
        );
        assert_eq!(store.locked.load(std::sync::atomic::Ordering::SeqCst), 1);
        Ok(())
    }
}
