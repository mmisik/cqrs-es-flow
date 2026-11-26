//! Retry policy shared by workflow steps, deadline deliveries and subscriptions.

use std::time::Duration;

/// Jittered exponential backoff with a cap and an attempt limit.
///
/// Non-exhaustive: start from [`RetryPolicy::default`] and change fields with the `with_*`
/// setters. The fields stay public for reading.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub struct RetryPolicy {
    /// Attempts before the instance, delivery or subscription is failed or parked.
    pub max_attempts: u32,
    /// Delay before the first retry.
    pub base: Duration,
    /// Upper bound for any single delay.
    pub cap: Duration,
    /// Fraction of the delay that is randomized, in `0.0..=1.0`. `0.2` means ±20 %.
    pub jitter: f64,
}

impl Default for RetryPolicy {
    /// 10 attempts, 5 s base, 1 h cap, ±20 % jitter (today's eshop-core runner values).
    fn default() -> Self {
        Self {
            max_attempts: 10,
            base: Duration::from_secs(5),
            cap: Duration::from_secs(3600),
            jitter: 0.2,
        }
    }
}

impl RetryPolicy {
    /// Sets [`max_attempts`](Self::max_attempts).
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Sets [`base`](Self::base).
    pub fn with_base(mut self, base: Duration) -> Self {
        self.base = base;
        self
    }

    /// Sets [`cap`](Self::cap).
    pub fn with_cap(mut self, cap: Duration) -> Self {
        self.cap = cap;
        self
    }

    /// Sets [`jitter`](Self::jitter).
    pub fn with_jitter(mut self, jitter: f64) -> Self {
        self.jitter = jitter;
        self
    }

    /// Whether `attempt` (1-based, the attempt that just failed) used up the budget.
    pub fn exhausted(&self, attempt: u32) -> bool {
        attempt >= self.max_attempts
    }

    /// Delay before the retry that follows failed attempt `attempt` (1-based).
    pub fn backoff(&self, attempt: u32) -> Duration {
        self.backoff_with(attempt, fastrand::f64())
    }

    /// When the retry that follows failed attempt `attempt` runs, given `now` (saturates).
    pub fn retry_at(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        attempt: u32,
    ) -> chrono::DateTime<chrono::Utc> {
        chrono::Duration::from_std(self.backoff(attempt))
            .ok()
            .and_then(|d| now.checked_add_signed(d))
            .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC)
    }

    /// Deterministic variant of [`backoff`](Self::backoff); `unit` is a sample in `0.0..1.0`.
    pub fn backoff_with(&self, attempt: u32, unit: f64) -> Duration {
        let exp = attempt.saturating_sub(1).min(31);
        let raw = self.base.saturating_mul(1u32 << exp).min(self.cap);
        let jitter = self.jitter.clamp(0.0, 1.0);
        let factor = 1.0 + jitter * (2.0 * unit.clamp(0.0, 1.0) - 1.0);
        raw.mul_f64(factor).min(self.cap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_and_caps() {
        let p = RetryPolicy::default().with_jitter(0.0);
        assert_eq!(p.backoff_with(1, 0.5), Duration::from_secs(5));
        assert_eq!(p.backoff_with(2, 0.5), Duration::from_secs(10));
        assert_eq!(p.backoff_with(30, 0.5), Duration::from_secs(3600));
    }

    #[test]
    fn jitter_stays_in_band() {
        let p = RetryPolicy::default();
        assert_eq!(p.backoff_with(1, 0.0), Duration::from_secs(4));
        assert_eq!(p.backoff_with(1, 1.0), Duration::from_secs(6));
    }
}
