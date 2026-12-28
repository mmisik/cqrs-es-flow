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
