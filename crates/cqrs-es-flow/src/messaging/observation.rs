//! Typed, payload-free observations shared across adapters.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

/// Why a command delivery ended without a decision.
pub enum Failure<'a> {
    /// The handler, codec or store panicked. The panic hook has the message.
    Panicked,
    /// The store, publisher or admission returned an error. Its text comes from the
    /// application or the backend, so treat it as potentially sensitive before logging it.
    Error(&'a super::BoxError),
}

/// Payload-free observation. Error values are passed by reference for diagnosis and may
/// carry backend text. [`Metrics`] never records them.
pub enum Event<'a> {
    /// Current gauge sample, including explicit zeroes.
    Gauge(&'a Gauge, f64),
    /// Command settlement decision, labelled by registered route only.
    Decision(&'static str, super::recoverable::Action),
    /// Transient command failure, labelled by registered route and safe code only.
    TransientFailure(&'static str, &'static str),
    /// A delivery panicked or returned an error and is retried, labelled by route. Bare
    /// handlers report their own errors, so only their panics arrive here.
    DeliveryFailed(&'a str, Failure<'a>),
    /// A lease renewal returned an error or timed out. A lost lease is not a failure: the
    /// delivery may still wait for its key or may already be finalized.
    RenewFailed(&'a str),
    /// A broker progress acknowledgement failed or timed out.
    ProgressFailed(&'a str),
    /// A dead letter was archived, labelled by route and safe code.
    Archived(&'a str, &'static str),
    /// The configured archive refused a dead letter. The delivery stays queued.
    ArchiveFailed(&'a str, &'static str, &'a super::BoxError),
    /// The final ack, NAK or term could not be sent, so the broker will redeliver.
    SettleFailed(&'a str, &'a super::BoxError),
    /// Confirmed relay work.
    Published,
    /// One failed broker publish call, even if recording its retry subsequently fails.
    PublishFailed,
    /// Outbox relay claim was lost before recording completion or retry.
    ClaimLost,
    /// Successful result publications.
    Swept(usize),
    /// Worker stopped unexpectedly.
    Failed(&'a str),
}

/// Bounded signal names and dimensions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Gauge {
    /// Command kind and durable state.
    State(String, String),
    /// Poisoned commands by kind.
    Poisoned(String),
    /// Oldest pending command by kind.
    Pending(String),
    /// Total expired leases.
    Expired,
    /// All unpublished outbox rows, including leased or delayed work.
    Unpublished,
    /// Age of oldest unconfirmed publication.
    OldestUnpublished,
    /// Open translation violations.
    OpenViolations,
    /// Retained violation rows for one bounded mapping reason.
    ViolationsRecorded(String),
    /// Open violation rows for one bounded mapping reason.
    ViolationsOpen(String),
}

/// Override to retain application metric names.
pub trait Observe: Send + Sync {
    /// Called without business data.
    fn event(&self, event: Event<'_>);
}

impl<T: Observe + ?Sized> Observe for &T {
    fn event(&self, event: Event<'_>) {
        (**self).event(event);
    }
}

impl<T: Observe + ?Sized> Observe for Arc<T> {
    fn event(&self, event: Event<'_>) {
        (**self).event(event);
    }
}

/// No-op observer for tests and callers without metrics.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopObserver;

impl Observe for NoopObserver {
    fn event(&self, _: Event<'_>) {}
}

/// Built-in metrics facade.
pub struct Metrics;

impl Observe for Metrics {
    fn event(&self, event: Event<'_>) {
        match event {
            Event::Decision(route, action) => {
                use super::recoverable::Action;
                let label = match action {
                    Action::Ack => "ack",
                    Action::Retry(_) => "retry",
                    Action::Invalid => "invalid",
                    Action::Conflict => "conflict",
                    Action::SourceViolation => "forbidden",
                    Action::Poisoned => "poisoned",
                };
                metrics::counter!("flow_command_decisions_total", "route" => route, "action" => label)
                    .increment(1);
            }
            Event::TransientFailure(route, code) => {
                metrics::counter!("flow_command_transient_total", "route" => route, "code" => code)
                    .increment(1);
            }
            Event::DeliveryFailed(route, failure) => {
                let reason = match failure {
                    Failure::Panicked => "panic",
                    Failure::Error(_) => "error",
                };
                metrics::counter!("flow_delivery_failures_total", "route" => route.to_owned(), "reason" => reason)
                    .increment(1);
            }
            Event::RenewFailed(route) => {
                metrics::counter!("flow_lease_renewal_failures_total", "route" => route.to_owned())
                    .increment(1);
            }
            Event::ProgressFailed(route) => {
                metrics::counter!("flow_progress_failures_total", "route" => route.to_owned())
                    .increment(1);
            }
            Event::Archived(route, code) => {
                metrics::counter!("flow_dead_letters_archived_total", "route" => route.to_owned(), "code" => code)
                    .increment(1);
            }
            Event::ArchiveFailed(route, code, _) => {
                metrics::counter!("flow_dead_letter_failures_total", "route" => route.to_owned(), "code" => code)
                    .increment(1);
            }
            Event::SettleFailed(route, _) => {
                metrics::counter!("flow_settle_failures_total", "route" => route.to_owned())
                    .increment(1);
            }
            Event::Published => metrics::counter!("flow_published_total").increment(1),
            Event::PublishFailed => metrics::counter!("flow_publish_failures_total").increment(1),
            Event::ClaimLost => metrics::counter!("flow_outbox_claim_lost_total").increment(1),
            Event::Swept(count) => {
                metrics::counter!("flow_results_swept_total").increment(count as u64);
            }
            Event::Failed(worker) => {
                metrics::counter!("flow_worker_failed_total", "worker" => worker.to_owned())
                    .increment(1);
            }
            Event::Gauge(gauge, value) => match gauge {
                Gauge::State(kind, state) => {
                    metrics::gauge!("flow_inbox_state", "kind" => kind.clone(), "state" => state.clone())
                }
                Gauge::Poisoned(kind) => {
                    metrics::gauge!("flow_inbox_poisoned", "kind" => kind.clone())
                }
                Gauge::Pending(kind) => {
                    metrics::gauge!("flow_inbox_oldest_pending_seconds", "kind" => kind.clone())
                }
                Gauge::Expired => metrics::gauge!("flow_expired_leases"),
                Gauge::Unpublished => metrics::gauge!("flow_outbox_unpublished"),
                Gauge::OldestUnpublished => metrics::gauge!("flow_oldest_unpublished_seconds"),
                Gauge::OpenViolations => metrics::gauge!("flow_violations_open"),
                Gauge::ViolationsRecorded(reason) => {
                    metrics::gauge!("flow_violations_recorded", "reason" => reason.clone())
                }
                Gauge::ViolationsOpen(reason) => {
                    metrics::gauge!("flow_violations_open_by_reason", "reason" => reason.clone())
                }
            }
            .set(value),
        }
    }
}

/// Current publication state. Read both signals before emitting either.
pub trait PublicationHealth: Sync {
    /// Oldest unpublished age and unresolved violation count, including zeroes.
    fn health(&self) -> impl Future<Output = Result<(Duration, u64), super::BoxError>> + Send;
}

/// Report explicit zeroes after drain or resolution.
pub async fn refresh_publications(
    store: &impl PublicationHealth,
    observer: &(impl Observe + ?Sized),
) -> Result<(), super::BoxError> {
    let (age, count) = store.health().await?;
    observer.event(Event::Gauge(&Gauge::OldestUnpublished, age.as_secs_f64()));
    observer.event(Event::Gauge(&Gauge::OpenViolations, count as f64));
    Ok(())
}

/// Retained violations for one reason. Resolutions reduce only the open count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ViolationCounts {
    /// All retained rows.
    pub recorded: u64,
    /// Rows still requiring attention.
    pub open: u64,
}

/// One consistent read, without payloads or broker error text.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutboxSnapshot {
    /// Includes delayed and leased rows.
    pub unpublished: u64,
    /// Zero when drained.
    pub oldest: Duration,
    /// Use a bounded set of mapping codes as keys.
    pub reasons: BTreeMap<String, ViolationCounts>,
}

/// Consistent outbox and violation statistics for periodic sampling.
pub trait OutboxHealth: Sync {
    /// Read all dimensions together. Return an error on incomplete reads.
    fn snapshot(&self) -> impl Future<Output = Result<OutboxSnapshot, super::BoxError>> + Send;
}

/// Keep one instance per store and observer to reset vanished reasons.
#[derive(Default)]
pub struct OutboxSamples(BTreeSet<String>);

impl OutboxSamples {
    /// Emit only complete reads, zeroing out reasons absent from this snapshot.
    pub async fn refresh(
        &mut self,
        store: &impl OutboxHealth,
        observer: &(impl Observe + ?Sized),
    ) -> Result<(), super::BoxError> {
        let sample = store.snapshot().await?;
        let open: u64 = sample.reasons.values().map(|counts| counts.open).sum();
        observer.event(Event::Gauge(&Gauge::Unpublished, sample.unpublished as f64));
        observer.event(Event::Gauge(
            &Gauge::OldestUnpublished,
            sample.oldest.as_secs_f64(),
        ));
        observer.event(Event::Gauge(&Gauge::OpenViolations, open as f64));
        for reason in &self.0 {
            if !sample.reasons.contains_key(reason) {
                observer.event(Event::Gauge(
                    &Gauge::ViolationsRecorded(reason.clone()),
                    0.0,
                ));
                observer.event(Event::Gauge(&Gauge::ViolationsOpen(reason.clone()), 0.0));
            }
        }
        for (reason, counts) in &sample.reasons {
            observer.event(Event::Gauge(
                &Gauge::ViolationsRecorded(reason.clone()),
                counts.recorded as f64,
            ));
            observer.event(Event::Gauge(
                &Gauge::ViolationsOpen(reason.clone()),
                counts.open as f64,
            ));
        }
        self.0 = sample.reasons.into_keys().collect();
        Ok(())
    }
}
