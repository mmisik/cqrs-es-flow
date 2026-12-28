//! Durable worker observations shared by stores and runtimes.
/// One subscription's durable state.
#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionStatus {
    /// Stable subscription name.
    pub name: String,
    /// Parked after exhausting its retries: an alert, resumed by an operator.
    pub parked: bool,
    /// A failed event waits for its `retry_at` (a backoff is running).
    pub in_backoff: bool,
    /// The checkpoint cursor `(tx, position)` as text/number; only compared for equality.
    pub cursor: (String, i64),
    /// Log rows after the cursor, capped (a value equal to the cap means "at least").
    pub backlog: i64,
    /// Age in seconds of the oldest of those rows; `0` without backlog.
    pub oldest_pending_secs: f64,
}
