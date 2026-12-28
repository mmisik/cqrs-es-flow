//! Typed, payload-free observations shared across adapters.
/// Payload-free observation.
pub enum Event<'a> {
    /// Current gauge sample, including explicit zeroes.
    Gauge(&'a Gauge, f64),
    /// Command settlement decision, labelled by registered route only.
    Decision(&'static str, super::recoverable::Action),
    /// Confirmed relay work.
    Published,
    /// Worker stopped unexpectedly.
    Failed(&'a str),
    /// Successful result publications.
    Swept(usize),
}
/// Bounded signal names and dimensions.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Gauge {
    /// Command kind and durable state.
    State(String, String),
    /// Poisoned commands by kind.
    Poisoned(String),
    /// Oldest pending command by kind.
    Pending(String),
    /// Total expired leases.
    Expired,
    /// Age of oldest unconfirmed publication.
    OldestUnpublished,
    /// Open translation violations.
    OpenViolations,
}
/// Override to retain application metric names.
pub trait Observe: Send + Sync {
    /// Called without business data.
    fn event(&self, event: Event<'_>);
    /// All unpublished rows, including leased or delayed work.
    fn unpublished(&self, _count: u64) {}
    /// Retained row counts for one bounded mapping reason, including zero resets.
    fn violations(&self, _reason: &str, _counts: ViolationCounts) {}
    /// One failed broker call, even if recording its retry subsequently fails.
    fn publish_failed(&self) {}
}
/// Built-in metrics facade.
pub struct Metrics;
impl Observe for Metrics {
    fn unpublished(&self, count: u64) {
        metrics::gauge!("flow_outbox_unpublished").set(count as f64);
    }
    fn violations(&self, reason: &str, counts: ViolationCounts) {
        metrics::gauge!("flow_violations_recorded","reason"=>reason.to_owned())
            .set(counts.recorded as f64);
        metrics::gauge!("flow_violations_open_by_reason","reason"=>reason.to_owned())
            .set(counts.open as f64);
    }
    fn publish_failed(&self) {
        metrics::counter!("flow_publish_failures_total").increment(1);
    }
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
                metrics::counter!("flow_command_decisions_total","route"=>route,"action"=>label)
                    .increment(1)
            }
            Event::Published => metrics::counter!("flow_published_total").increment(1),
            Event::Swept(n) => metrics::counter!("flow_results_swept_total").increment(n as u64),
            Event::Failed(worker) => {
                metrics::counter!("flow_worker_failed_total","worker"=>worker.to_owned())
                    .increment(1)
            }
            Event::Gauge(key, n) => match key {
                Gauge::State(k, s) => {
                    metrics::gauge!("flow_inbox_state","kind"=>k.clone(),"state"=>s.clone())
                }
                Gauge::Poisoned(k) => metrics::gauge!("flow_inbox_poisoned","kind"=>k.clone()),
                Gauge::Pending(k) => {
                    metrics::gauge!("flow_inbox_oldest_pending_seconds","kind"=>k.clone())
                }
                Gauge::Expired => metrics::gauge!("flow_expired_leases"),
                Gauge::OldestUnpublished => metrics::gauge!("flow_oldest_unpublished_seconds"),
                Gauge::OpenViolations => metrics::gauge!("flow_violations_open"),
            }
            .set(n),
        }
    }
}

/// Current publication state. Read both signals before emitting either.
pub trait PublicationHealth: Sync {
    /// Oldest unpublished age and unresolved violation count, including zeroes.
    fn health(
        &self,
    ) -> impl Future<Output = Result<(std::time::Duration, u64), super::BoxError>> + Send;
}
/// Report explicit zeroes after drain or resolution.
pub async fn refresh_publications(
    store: &impl PublicationHealth,
    observer: &impl Observe,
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
    pub oldest: std::time::Duration,
    /// Use a bounded set of mapping codes as keys.
    pub reasons: std::collections::BTreeMap<String, ViolationCounts>,
}

/// Detailed companion to [`PublicationHealth`] for adapters supporting per-reason statistics.
pub trait OutboxHealth: Sync {
    /// Read all dimensions together. Return an error on incomplete reads.
    fn snapshot(&self) -> impl Future<Output = Result<OutboxSnapshot, super::BoxError>> + Send;
}

/// Keep one instance per store and observer to reset vanished reasons.
#[derive(Default)]
pub struct OutboxSamples(std::collections::BTreeSet<String>);
impl OutboxSamples {
    /// Emit only complete reads. Call this instead of [`refresh_publications`] for detailed metrics.
    pub async fn refresh(
        &mut self,
        store: &impl OutboxHealth,
        observer: &impl Observe,
    ) -> Result<(), super::BoxError> {
        let sample = store.snapshot().await?;
        let open = sample
            .reasons
            .values()
            .map(|counts| counts.open)
            .sum::<u64>();
        observer.unpublished(sample.unpublished);
        observer.event(Event::Gauge(
            &Gauge::OldestUnpublished,
            sample.oldest.as_secs_f64(),
        ));
        observer.event(Event::Gauge(&Gauge::OpenViolations, open as f64));
        for key in &self.0 {
            if !sample.reasons.contains_key(key) {
                observer.violations(key, ViolationCounts::default());
            }
        }
        for (reason, counts) in &sample.reasons {
            observer.violations(reason, *counts);
        }
        self.0 = sample.reasons.into_keys().collect();
        Ok(())
    }
}
