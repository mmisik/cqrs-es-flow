# cqrs-es-flow-snapshot

Opt-in aggregate snapshot policy and `EventStore` adapter for [`cqrs-es`](https://crates.io/crates/cqrs-es).

Aggregates opt in with `#[derive(Snapshot)]` (enabled by default via the `macros` feature):

```rust
use cqrs_es_flow_snapshot::Snapshot;

#[derive(Snapshot)]
#[snapshot(every = 100, version = 1)]
pub struct Discount {
    pub code: String,
    pub uses: u64,
}
```

Events remain authoritative. Snapshots accelerate loading by skipping events at or below the
last valid snapshot sequence `S`, replaying only `sequence > S` in ascending order, and
replacing the snapshot row atomically when a nonempty append ends at `H` with `H - S >= every`.

## Features

- `macros` (default): re-exports `#[derive(Snapshot)]` from `cqrs-es-flow-derive`.
- `mem`: enables `MemSnapshotRepository` and `MemSnapshotStore` for in-memory runs and tests.
