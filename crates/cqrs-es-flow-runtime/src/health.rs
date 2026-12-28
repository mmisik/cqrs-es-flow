pub use cqrs_es_flow::messaging::health::SubscriptionStatus;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

/// Assessment of one complete observation. Alert and readiness policy belongs to the caller.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct WorkerHealth {
    /// Backlogged subscriptions without checkpoint progress past the configured bound.
    pub stalled: Vec<String>,
    /// Subscriptions requiring operator action, never also counted as stalled.
    pub parked: Vec<String>,
    /// Subscriptions waiting for a retry.
    pub backing_off: Vec<String>,
}

/// Track each subscription independently. Feed only successful, complete polls,
/// in monotonic time order. Use one tracker per worker.
#[derive(Debug)]
pub struct StallTracker {
    bound: Duration,
    waiting: HashMap<String, ((String, i64), Instant)>,
}
impl StallTracker {
    /// The bound is exclusive. A typical value is handler timeout plus batch budget plus polling interval.
    pub fn new(bound: Duration) -> Self {
        Self {
            bound,
            waiting: HashMap::new(),
        }
    }

    /// Movement of either cursor component resets the timer. Idle, absent,
    /// parked and backing-off subscriptions start fresh on their next active poll.
    pub fn assess(&mut self, status: &[SubscriptionStatus], now: Instant) -> WorkerHealth {
        let mut report = WorkerHealth::default();
        let mut next = HashMap::with_capacity(status.len());
        for sub in status {
            if sub.parked {
                report.parked.push(sub.name.clone());
            } else if sub.in_backoff {
                report.backing_off.push(sub.name.clone());
            } else if sub.backlog > 0 {
                let since = self
                    .waiting
                    .get(&sub.name)
                    .filter(|(cursor, _)| cursor == &sub.cursor)
                    .map_or(now, |(_, since)| *since);
                if now.saturating_duration_since(since) > self.bound {
                    report.stalled.push(sub.name.clone());
                }
                next.insert(sub.name.clone(), (sub.cursor.clone(), since));
            }
        }
        self.waiting = next;
        report
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn active(name: &str) -> SubscriptionStatus {
        SubscriptionStatus {
            name: name.into(),
            cursor: ("1".into(), 2),
            backlog: 1,
            parked: false,
            in_backoff: false,
            oldest_pending_secs: 100.,
        }
    }
    #[test]
    fn progress_is_independent_and_bound_exclusive() {
        let mut tracker = StallTracker::new(Duration::from_secs(2));
        let start = Instant::now();
        let mut subs = [active("one"), active("two"), active("three")];
        assert_eq!(tracker.assess(&subs, start), WorkerHealth::default());
        assert!(
            tracker
                .assess(&subs, start + Duration::from_secs(2))
                .stalled
                .is_empty()
        );
        subs[0].cursor.0 = "2".into();
        subs[1].cursor.1 += 1;
        assert_eq!(
            tracker
                .assess(&subs, start + Duration::from_secs(3))
                .stalled,
            ["three"]
        );
        subs[2].cursor.1 += 1;
        assert!(
            tracker
                .assess(&subs, start + Duration::from_secs(4))
                .stalled
                .is_empty()
        );
    }

    #[test]
    fn exemptions_clear_timers() {
        let mut tracker = StallTracker::new(Duration::from_secs(1));
        let now = Instant::now();
        let subs = [
            active("parked"),
            active("retry"),
            active("idle"),
            active("removed"),
        ];
        tracker.assess(&subs, now);
        let mut paused = subs.clone();
        paused[0].parked = true;
        paused[1].in_backoff = true;
        paused[2].backlog = 0;
        let health = tracker.assess(&paused[..3], now + Duration::from_secs(2));
        assert_eq!(health.parked, ["parked"]);
        assert_eq!(health.backing_off, ["retry"]);
        assert!(health.stalled.is_empty());
        assert_eq!(
            tracker.assess(&subs, now + Duration::from_secs(5)),
            WorkerHealth::default()
        );
    }
}
