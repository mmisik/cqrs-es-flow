//! Snapshot policy trait and threshold arithmetic.

use std::num::{NonZeroU32, NonZeroU64};

/// Opt-in snapshot policy for an aggregate.
///
/// Derive with `#[derive(Snapshot)]` and configure via `#[snapshot(every = .., version = ..)]`:
///
/// * `EVERY` (`>= 1`, default `1`): minimum number of committed events since the last valid
///   snapshot sequence `S` before a successful nonempty append replaces the stored snapshot.
/// * `VERSION` (`>= 1`, default `1`): serialized state schema version, independent of domain
///   event versions.
///
/// There is no timer, age threshold, background worker, or in-memory cache.
pub trait Snapshot {
    /// How many events elapse between snapshot replacements (`>= 1`).
    const EVERY: NonZeroU64 = NonZeroU64::MIN;

    /// Serialized aggregate state schema version (`>= 1`).
    const VERSION: NonZeroU32 = NonZeroU32::MIN;
}

/// Returns `true` when a nonempty append ending at `new_head` crosses the snapshot interval
/// relative to the last valid snapshot sequence `snapshot_sequence` (`S`).
///
/// Specifically, replaces once when `new_head > snapshot_sequence` and
/// `new_head - snapshot_sequence >= every`.
#[inline]
pub fn should_replace_snapshot(snapshot_sequence: u64, new_head: u64, every: NonZeroU64) -> bool {
    new_head > snapshot_sequence && (new_head - snapshot_sequence) >= every.get()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn threshold_contract_table() {
        let one = NonZeroU64::new(1).expect("1 is nonzero");
        let hundred = NonZeroU64::new(100).expect("100 is nonzero");

        // Interval 1, S=10, head=10, emitted=3 -> H=13 -> replace (stored 13)
        assert!(should_replace_snapshot(10, 13, one));
        // Interval 100, S=0, head=98, emitted=1 -> H=99 -> keep absent
        assert!(!should_replace_snapshot(0, 99, hundred));
        // Interval 100, S=0, head=98, emitted=5 -> H=103 -> replace (stored 103)
        assert!(should_replace_snapshot(0, 103, hundred));
        // Interval 100, S=103, head=201, emitted=1 -> H=202 -> keep 103
        assert!(!should_replace_snapshot(103, 202, hundred));
        // Interval 100, S=103, head=202, emitted=1 -> H=203 -> replace (stored 203)
        assert!(should_replace_snapshot(103, 203, hundred));
        // Zero-event / non-advancing head never replaces
        assert!(!should_replace_snapshot(10, 10, one));
        assert!(!should_replace_snapshot(10, 5, one));
    }
}
