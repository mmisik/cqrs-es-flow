# PostgreSQL topology tests

Run these from the repository root with Python 3.10+, Docker, Rust 1.96.0
and a cached `postgres:16-alpine` image. Replace 16 with a major from 13
through 17 as needed. The drivers create disposable servers on loopback.
They restart servers, interrupt writes and promote a standby. Run one
driver at a time. Never point the ignored tests at an application database.

| Command after `python -B tests/topology/` | What it checks |
| --- | --- |
| `table_layouts.py 16 --output target/layouts` | Capture, rollback, restore and partition layouts |
| `generations.py 16` | Projection publication across worker versions and logical restore |
| `replica.py 16` | Paused replay, read deadlines, promotion and receipt rejection |
| `shards.py 16 --example` | Two-cluster application startup, retries and combined reads |
| `shards.py 16 --placement` | Offline placement into two empty databases |
| `shards.py 16 --local-checkout` | Colocated orders and payments |
| `shards.py 16 --isolation` | Lost commit response and retry on the same owner |
| `shards.py 16 --receipts` | Ownership, incomplete capture and stale histories |
| `shards.py 16 --combined` | Colliding positions, independent progress and outage |
| `shards.py 16 --combined-replica` | Paused replay on physical standbys |
| `shards.py 16 --import-crashes` | Atomic import after abrupt process exit |
| `shards.py 16 --recovery` | Erasure, replay and replacement of one source |
| `shards.py 16 --checkout` | Remote charge, compensation and restart |
| `shards.py 16 --authority` | Conflicting coordinators and loss of a witness |
| `shards.py 16 --stopped` or `--online` | Fencing, rollback, recovery and retirement |
| `shards.py 16 --workflow-moves` | Repeated moves with active workflows |
| `shards.py 16 --online-load steady` or `--online-load overload` | Continued writes and refusal to switch under overload |
| `transfer.py 16` | Dedicated stopped and logical copies |

For the combined failure test, use a fresh output path under `target/`.
The test verifies the timeline and reconciles the ledgers before returning.

```sh
python -B tests/topology/phase11.py --postgres 16 --seconds 60 --output target/failures.jsonl
python -B tests/topology/phase11.py --report target/failures.jsonl
python -B tests/topology/shards.py 16 --online-load largest --owner-orders 256 --output target/largest.json
```

## Phase 11 release evidence

Dispatch CI on the candidate revision. Set `accelerated` for the 8,640-tick,
24-move qualification. The default 60-second run is a rehearsal. Set
`owner_orders` to the largest intended order count (minimum 128). The default
256 is a synthetic fixture. Compare the measured logical base bytes, journal
growth, skew and rates with the deployment before drawing conclusions. The
largest profile targets four writes per second with 90% on one stream and
injects a destination commit failure. It retains the 64 MiB base ceiling.

Each PostgreSQL matrix job uploads `phase11-<sha>-pg<major>-<run>-<attempt>`.
Keep the artifact with the release before CI retention expires. Check the
revision and image digest in `inputs.txt`, regenerate `report.json` from
`timeline.jsonl` with `--report`, and inspect the per-owner counts and raw
samples in `steady.json`, `overload.json` and `largest.json`. Failed jobs may
upload partial evidence. Require successful jobs and complete files.

For `committed_write`, `pause_ms` includes activation, any forward recovery
and the first committed write. Overload resumes on the original owner.
Older timelines marked `writer_probe` stop at a rolled-back probe. The
preparation deadline in `limits.pause_ms` cannot bound the full outage.
Online movement remains experimental.

See the [manual CI job](../../.github/workflows/ci.yml) for the full list
and the [operator runbook](../../docs/design/0009-cross-shard-workflows.md#operator-runbook)
for recovery steps.
