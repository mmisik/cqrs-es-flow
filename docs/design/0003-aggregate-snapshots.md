# Design 0003 — Phase 5 — Aggregate snapshots and differential replay

**Status** [ ] Local verification passed. Task 5.8 awaits the published revision and its green CI run.

## Contract

An aggregate opts in with a derive. Events remain authoritative. Snapshotting
changes how much history a command reads and how often the store rewrites state.
It must preserve the state, events, errors and receipts of full replay.

```rust,ignore
// Other aggregate derives and fields omitted.
#[derive(Snapshot)]
struct Order { /* ... */ }

#[derive(Snapshot)]
#[snapshot(every = 100, version = 1)]
struct Discount { /* ... */ }
```

- No derive keeps the existing event-only path. With the derive, both values
  default to 1. Version identifies the serialized state schema independently
  of domain event versions. No timer, age threshold, worker or in-memory cache.
- Keep one disposable row per aggregate type and ID. Let S be the last valid
  snapshot sequence, or zero when absent. Load its state and apply only events
  with sequence greater than S, in ascending order. Use the aggregate stream,
  never a UUID timestamp, global Flow position or read-model checkpoint.
- For a successful nonempty append ending at sequence H, replace the row once
  when H − S ≥ every. Store the final state at H, even if the command crossed
  multiple thresholds. A rejection, rollback or zero-event command writes
  nothing. With interval 1, every event-producing commit replaces the row.
- After each successful append through this store the remaining tail is shorter
  than the interval. Cold starts, invalidation and external event-only writes
  can temporarily require longer replay. Never truncate event history.

| Interval | S | Head before command | Events emitted | Stored sequence after commit | Next replay |
| --- | ---: | ---: | ---: | ---: | --- |
| 1 | 10 | 10 | 3 | 13 | empty |
| 100 | 0 | 98 | 1 | absent | 1–99 |
| 100 | 0 | 98 | 5 | 103 | empty |
| 100 | 103 | 201 | 1 | 103 | 104–202 |
| 100 | 103 | 202 | 1 | 203 | empty |

## A. Correctness and public API

- [x] **5.1 — Establish the reference behavior.** Build a deterministic counter aggregate whose events increment state,
  including a command that emits several increments. Compare the pinned
  cqrs-es/postgres-es 0.5 path with full ordered replay. Check whether
  EventSink has already applied the events before commit. Reproduce concurrent
  first inserts, stale updates and post-commit conflict reporting on PostgreSQL.
  Bound retries and capture the resulting stream and row counts.
  **Acceptance:** Document observed baseline behavior and versions. Keep
  reusable regression fixtures with full replay as their oracle. The new
  adapter must pass without depending on an upstream bug remaining present.

- [x] **5.2 — Add the opt-in crate and derive.** Add `cqrs-es-flow-snapshot`
  to the [workspace](../../Cargo.toml). Define the policy trait and expose
  `Snapshot` from [the derive crate](../../crates/cqrs-es-flow-derive/).
  Generate validated positive constants. Preserve generics and where clauses.
  Keep the policy usable without SQLx or a worker. Use an explicit typed
  store constructor for opted-in aggregates and preserve existing constructors.
  **Acceptance:** Compile fixtures for defaults, overrides, generics and a
  consumer without snapshot support. Compile-fail tests cover zero, overflow,
  duplicate, malformed and unknown attributes, including max_age. Verify
  minimal and all-feature builds and prevent circular dependencies.

- [x] **5.3 — Implement reconstruction and commit decisions.** Depends on
  5.1–5.2. Implement the public cqrs-es EventStore contract. Track the loaded
  head separately from S for optimistic concurrency. Preserve metadata,
  event order and sequence. Serialize the state corresponding to the full
  batch exactly once. Avoid reapplying events to an already mutated aggregate.
  Verify aggregate identity and stream continuity. Treat absent, incompatible,
  unreadable or ahead-of-head snapshot state as a cache miss. Surface database
  failures and corrupt event history explicitly, with integrity guarantees
  defined per operating mode:
  - **Default PostgreSQL differential mode:** normal `load_aggregate` and
    `commit` verify `O(1)` head/minimum bounds (`ORDER BY sequence DESC/ASC LIMIT 1`
    on `events_pkey`), snapshot boundary existence at `sequence = S` (`MAX == S`
    or `events_pkey` lookup when `S < head`), tail continuity (`sequence > S`),
    and `1..=head` continuity on cache-miss full replay (`sequence <= 0`, `min != 1`,
    `head < S`, missing boundary `S`, tail gaps, and un-snapshotted prefix gaps fail
    immediately), without paying `O(N)` `COUNT(*)` scans on strictly interior prefixes
    `2..=S-1`. Exhaustive prefix audits use `SnapshotEventStore::verify_stream_integrity`
    / `PgSnapshotRepository::verify_stream_integrity` / `load_events`.
  - **Guarded PostgreSQL differential mode (`install_snapshot_events_guard`):**
    requires `READ COMMITTED` for all event mutations. A `BEFORE INSERT` row trigger
    acquires the stream lock before the event key, matching snapshot writers. The
    `AFTER INSERT` statement trigger removes stale snapshots only for actual inserts.
    `AFTER DELETE / UPDATE` lock affected streams and invalidate cached rows by primary
    key. `AFTER TRUNCATE` clears the cache under the events table's exclusive lock.
    Ordinary loads still read only the bounds, snapshot boundary and tail.
  - **In-memory test mode (`MemSnapshotRepository`):** checks full `1..=head`
    continuity by scanning the stream on every load and commit.
  **Acceptance:** Exercise the table above, multiple thresholds in one batch,
  rejected and empty commands, stale snapshots and missing rows. For every
  split of a generated stream, compare reconstructed state and the next
  command's decision against full replay, including non-idempotent transitions.

## B. Transactional PostgreSQL adapter

- [x] **5.4 — Specify storage and schema ownership.** Depends on 5.2. Add
  optional support in [postgres-es-flow](../../crates/postgres-es-flow/).
  Provide consumer-owned DDL and a verifier for one row keyed by
  (aggregate_type, aggregate_id), with last_sequence, schema version and state.
  Use a distinct table from the upstream three-column snapshots key. Reuse
  the event primary key for ordered tail reads. Document grants, erasure,
  invalidation and upgrade steps. Preserve previously shipped migration hashes.
  **Acceptance:** Test clean provisioning, wrong key and missing-column
  detection. Existing event-only consumers require no schema change. A query
  plan on a long stream demonstrates an indexed range read of the tail.

- [x] **5.5 — Persist one authoritative append.** Depends on 5.3–5.4. Append
  the standard event rows with the expected stream head and let the existing
  capture trigger populate flow_log. On a threshold crossing, conditionally
  replace the snapshot in that same transaction. Protect against stale writers
  and check all affected-row counts before commit. Return committed envelopes
  only after success. Keep the public cqrs-es traits and avoid delegating
  correctness to the upstream snapshot transaction identified in 5.1.
  **Acceptance:** Inject failures after event insertion and after snapshot
  replacement. Events, captured rows and snapshot roll back together. Race
  two independent connections at first creation and later thresholds. One
  writer wins for a shared expected head. No reported conflict has committed
  its events. A fresh retry progresses and exactly one snapshot row remains.

- [x] **5.6 — Support safe invalidation and erasure.** Depends on 5.5.
  Provide transaction-aware operations to discard a snapshot for a stream
  and to force its replacement after a privacy-sensitive change regardless
  of interval. Serialize against concurrent writes. Ensure an obsolete
  higher-sequence row cannot block recovery. Prevent an old reader from
  restoring discarded state. Reads alone must never repopulate the cache.
  **Acceptance:** Delete or damage a row, change schema version, and inject
  an ahead-of-head row. Reload by full replay and verify the next eligible
  append repairs storage. Force replacement below threshold, race a stale
  writer and restart. Verify a concurrent repair survives fallback replay and
  a below-threshold commit. Race an event-only writer with a snapshot writer
  on the same sequence and verify one optimistic conflict without deadlock.
  Discarded state stays absent. No maintenance operation
  emits a domain event or advances a subscription.

## C. Qualification and consumer handoff

- [x] **5.7 — Verify integration and costs.** Depends on B. Exercise the
  store with and without a Flow worker. Check command IDs, consistency
  receipts, handler delivery and checkpoint restart. Expose bounded hooks
  for replay count, snapshot outcome, bytes and timings without identifiers
  or payloads. Benchmark event-only, interval 1 and interval 100 using the
  same fixed-size and growing aggregates. Record workload and database cost.
  **Acceptance:** Pausing projections has no effect on command state. Each
  committed event is captured once. Snapshot maintenance produces no extra
  delivery. With 1,000 successful single-event commands from empty state,
  intervals 1 and 100 write 1,000 and 10 snapshots respectively, with at
  most 0 and 99 events replayed per normal load. Report latency, bytes
  written and contention separately from write counts.

- [ ] **5.8 — Deliver the consumer contract.** Depends on 5.7. Document
  imports, feature flags, constructor, DDL, invalidation, privacy hooks and
  fallback to event-only mode in a runnable example. Update crate docs and
  changelog. Run the [CI matrix](../../.github/workflows/ci.yml) including
  real PostgreSQL, MSRV, formatting, Clippy, rustdoc and workspace tests.
  Build a throwaway consumer with only the root manifest and crates directory
  copied, to simulate a minimal Docker build context.
  **Acceptance:** Record commands, versions, executed database test counts,
  benchmark results and a tested immutable revision for consumers. Existing
  checkout examples and event-only consumers still build and pass unchanged.

## Baseline Behavior (Task 5.1)

Observed against `cqrs-es 0.5.0`, `postgres-es 0.5.0`, `sqlx 0.8.6`, PostgreSQL `16`
(`postgres:16-alpine`), and `rustc 1.96.0` using the fixtures in
[snapshot_fixture.rs](../../crates/postgres-es-flow/tests/common/snapshot_fixture.rs) and
[snapshot_baseline.rs](../../crates/postgres-es-flow/tests/snapshot_baseline.rs):

1. `cqrs_es::EventSink::write` calls `aggregate.apply(event)` inside `Aggregate::handle` before
   `EventStore::commit` runs.
2. `PersistedEventStore::new_snapshot_store` (`cqrs-es 0.5.0`) re-applies events in
   `update_snapshot_with_events`, doubling non-idempotent counter increments relative to
   `full_replay_oracle`.
3. `PostgresEventRepository::update` (`postgres-es 0.5.0`) calls `tx.commit().await?` before
   checking `rows_affected() == 1`, returning `AggregateError::AggregateConflict` after events have
   already committed.
4. `PersistedEventStore::load_aggregate` runs `get_snapshot` and `get_last_events` in separate
   pool queries outside a transaction; combined with upstream `snapshots` PK
   `(aggregate_type, aggregate_id, last_sequence)`, concurrent writers can insert multiple
   snapshot rows for one aggregate.
5. `PersistedEventStore::new_event_store` (`postgres_cqrs`) matches `full_replay_oracle` and
   `flow_log` captures every committed event once in order.

## Verification Record

### Consumer handoff (5.8)

The [snapshot implementation](https://github.com/mmisik/cqrs-es-flow/commit/e899d2c8602cc19ae29d1f07029369ee8bb62ba3)
is included in `93dfe5d9084dc8cc283e5f77ae9125e83d1a0d4e`. Its
[CI run](https://github.com/mmisik/cqrs-es-flow/actions/runs/50061272201) passed lint, Rust 1.88
and PostgreSQL 13–17. The dependency check failed. Record the full revision and link to
the green run here after publishing the dependency fix.

- `cargo deny --locked check` (cargo-deny 0.22.3) passed advisories, bans, licenses and sources
  with Serde 1.0.230 and serde_json 1.0.157. No policy exceptions were added.
- A standalone consumer using the [local dependency setup](../../crates/postgres-es-flow/README.md#opt-in-aggregate-snapshots-snapshot-feature)
  copied only `Cargo.toml` and `crates/` into `flow/`. `cargo check` passed with a derived
  `Snapshot` and the PostgreSQL `SNAPSHOTS_DDL` import.
- `cargo run --locked -p postgres-es-flow --all-features --example snapshots` passed on
  PostgreSQL 16.11, including replacement at sequence 6, discard and an event-only append.
- On Windows with Rust 1.98.0, `cargo fmt --all --check`,
  `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings` and
  `cargo doc --locked --workspace --no-deps --all-features` (`RUSTDOCFLAGS=-D warnings`) passed.
  `cargo +1.88.0 check --locked --workspace --all-features` passed at the MSRV.
- `cargo test --locked -p postgres-es-flow` on PostgreSQL 16.11 passed 277 tests with default
  features, including 5 doctests. Two doctests were ignored. Use LF line endings for both
  migration scripts to preserve the published checksums on Windows.
- The UPDATE guard test now inserts the event before its snapshot and checks the deletion
  using transaction-local scan counters. This excludes fixture scans and confirms the UPDATE
  itself invalidates one row. All five tests in `snapshot_schema_and_plans` passed on
  PostgreSQL 13.23 and 16.11 after this change.
- With `DATABASE_URL` set to each disposable PostgreSQL instance, the local matrix ran
  `cargo test --locked --workspace --all-features --no-fail-fast` on 13.23, 14.25, 15.20,
  16.11 and 17.11. Each passed 636 tests with zero failures and 11 ignored doctests.
  Each run included 311 `postgres-es-flow` unit and integration tests, 19 checkout tests
  and 17 snapshot crate tests. The 44 PostgreSQL snapshot tests comprised 5 baseline,
  1 benchmark, 5 schema and query-plan, and 33 adapter tests. The 16.11 full run preceded
  the UPDATE test correction, so its five schema and plan tests were rerun separately.

### Original implementation measurements

- **Working tree base revision:** `8d1dd213feafc5970add878cd9437a852cd2c29d` before the snapshot commit.
- **Versions:** `rustc 1.96.0 (ac68faa20 2026-05-25)`, `cqrs-es 0.5.0`, `postgres-es 0.5.0`, `sqlx 0.8.6`, PostgreSQL `16` (`postgres:16-alpine`).
- **Commands & test counts:**
  - `cargo fmt --all --check` — passed.
  - `cargo test -p postgres-es-flow --no-run` (default features) — passed.
  - `RUSTFLAGS="-D warnings" cargo clippy --workspace --all-targets --all-features` — passed.
  - `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features` — passed.
  - `cargo check -p cqrs-es-flow-snapshot --no-default-features` / `cqrs-es-flow --no-default-features` / `postgres-es-flow --no-default-features` — passed.
  - `DATABASE_URL=postgres://flow:flow@localhost:5432/flow cargo test --offline --locked --workspace --all-features --no-fail-fast --quiet` — `633` passed, `0` failed, `11` ignored doctests (`19` `checkout`, `251` `cqrs-es-flow`, `16` `cqrs-es-flow-derive`, `17` `cqrs-es-flow-snapshot`, `308` `postgres-es-flow`, and `22` doctests including `1` compile-fail doctest).
  - With the same `DATABASE_URL`, `cargo test --offline --locked --all-features -p postgres-es-flow --test snapshots -- guard_` passed five consecutive runs of the five guard regressions, including mixed writers, frozen inserts, incompatible ahead-of-head rows, concurrent repair and skipped inserts.
  - `DATABASE_URL=postgres://flow:flow@localhost:5432/flow cargo test -p postgres-es-flow` (default features, `--target-dir target/default-features-check`) — `269` unit/integration tests + `5` doctests (`274` total) passed, `0` failed, `2` ignored doctests.
  - `DATABASE_URL=postgres://flow:flow@localhost:5432/flow cargo run -p postgres-es-flow --all-features --example snapshots` — passed.
  - Offline throwaway consumer build (`Cargo.toml`, `Cargo.lock`, and `crates/` copied to `/tmp`): `cargo check --offline` — passed.
- **Benchmark results (`snapshot_bench` on local Docker PostgreSQL 16; logical JSON payload vs. envelope-encoded JSON bytes reported separately from physical `pg_total_relation_size` bytes):**
  - Fixed-size aggregate (1,000 single-event commands from empty state, plus 4-worker contention check):
    - `event_only`: `1000` events, `0` snapshots, `499500` replayed (`max 999`), `0` payload / `0` encoded bytes, physical `events` `212992` B / `aggregate_snapshots` `16384` B, `4268.0` ms (`p50 4202` µs, `p95 7458` µs), `83` contention conflicts.
    - `interval_1`: `1000` events, `1000` snapshots, `0` replayed (`max 0`), `27247` payload / `83247` encoded bytes written, physical `events` `229376` B / `aggregate_snapshots` `32768` B, `2035.4` ms (`p50 1982` µs, `p95 2377` µs), `60` contention conflicts.
    - `interval_100`: `1000` events, `10` snapshots, `49500` replayed (`max 99`), `276` payload / `836` encoded bytes written, physical `events` `229376` B / `aggregate_snapshots` `32768` B, `2781.8` ms (`p50 2692` µs, `p95 3535` µs), `67` contention conflicts.
  - Growing aggregate (300 single-event commands from empty state):
    - `event_only`: `300` events, `0` snapshots, `44850` replayed (`max 299`), `0` payload / `0` encoded bytes, physical `events` `114688` B / `aggregate_snapshots` `16384` B, `562.9` ms (`p50 1898` µs, `p95 2774` µs).
    - `interval_1`: `300` events, `300` snapshots, `0` replayed (`max 0`), `1539000` payload / `1555800` encoded bytes written, physical `events` `114688` B / `aggregate_snapshots` `106496` B, `973.8` ms (`p50 3258` µs, `p95 4152` µs).
    - `interval_100`: `300` events, `3` snapshots, `14850` replayed (`max 99`), `20439` payload / `20607` encoded bytes written, physical `events` `114688` B / `aggregate_snapshots` `32768` B, `884.4` ms (`p50 2974` µs, `p95 3683` µs).
