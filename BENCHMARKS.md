# PostgreSQL benchmark results

These local Docker measurements predate the receipt and restore fixes.
They describe the tested workloads. Set production limits on deployment
hardware with representative traffic, storage and recovery budgets.

## Single primary

Four writers, one ordered worker and a pool of 32 connections ran on
PostgreSQL 16.11. Each trial had a 30-second warm-up and 10 minutes of
steady traffic. Counts are totals across three trials. Passing required
meeting every budget, including admission, in all three trials.

| Seed events | Offered commands/s | Committed / offered | Command p99 (ms) | Trials passed |
| ---: | ---: | ---: | ---: | ---: |
| 1M | 20 | 36,000 / 36,000 | 17.01–19.27 | 3/3 |
| 1M | 75 | 135,000 / 135,000 | 20.80–21.43 | 3/3 |
| 1M | 100 | 179,996 / 180,000 | 20.48–21.10 | 2/3 |
| 10M | 20 | 35,968 / 36,000 | 20.42–21.30 | 0/3 |
| 10M | 75 | 134,646 / 135,000 | 21.01–21.29 | 0/3 |
| 10M | 100 | 179,010 / 180,000 | 21.42–22.08 | 0/3 |

**75 commands/s** was the highest tested rate to pass all three trials at
1M events. No direct rate passed at 10M. In separate single runs at 10M,
32 waiting slots admitted 60,000/60,000 commands at 100/s (21.04 ms p99)
and 119,898/120,000 at 200/s (20.71 ms p99). Direct admission in that
comparison accepted 59,877/60,000 at 100/s.

## Snapshots and projections

Elapsed time on PostgreSQL 16 for single-event commands from empty state.
The fixed counter used 1,000 commands and the growing aggregate used 300.

| Snapshot interval | Fixed counter (ms) | Growing aggregate (ms) |
| --- | ---: | ---: |
| Event replay only | 4,268.0 | 562.9 |
| Every event | 2,035.4 | 973.8 |
| Every 100 events | 2,781.8 | 884.4 |

With 10,000 seed events, four workers and 20 commands/s, one projection
partition passed 3/3 short trials with a worst command p99 of 69.6 ms.
Four partitions passed 2/3 with a worst p99 of 124.7 ms. In a separate
60-read comparison, read p99 was 8.3 ms on the primary, 7.5 ms on a
relaxed standby and 59.3 ms on a strict standby including primary target
lookups. No read fell back. The relaxed run missed one scheduled write.

## Storage, shards and recovery

| Workload | Recorded outcome |
| --- | --- |
| 10,000 events, hash partitioning both event and snapshot tables | 21.7% extra storage with four partitions each, 98.7% with sixteen |
| Archive recovery on PostgreSQL 16.11 | 1,673 ms for 982 uniform events, 1,526 ms for the 884 retained after erasure |
| 100,000 seed events, 90% of writes on one stream, 100 commands/s for 10 minutes | One primary committed 59,983/60,000 and two committed 60,000/60,000 |
| 100,000 seed events, 400 commands/s for 60 seconds | Uniform traffic committed 364.29/s on one primary and 328.84/s on two. A hot stream reduced those rates to 113.42/s and 106.06/s |
| Six worker restarts with 40 incoming commands/s | Backlogs settled in 508–814 ms |
| Three primary outages | The affected input caught up in 823–975 ms after restart. The other input's p99 during the outage was 30.29–31.70 ms |
| Dedicated ownership transfer | Writes paused for 2,922–3,219 ms with stopped copies and 4,016–8,375 ms with logical replication |

The final accelerated PostgreSQL 16 run completed 24 ownership moves in
597.940 seconds. All 17,428 intents matched one effect each, with 24
duplicate retries suppressed and zero pending messages. Maximum observed
times were 42 ms for catch-up, 5,207 ms for the write pause, 11,409 ms
for pending age and 11,460 ms for recovery. The run compressed 8,640
producer ticks and provides no evidence of 24-hour stability.

Keep ordered delivery and one primary as defaults. Online transfer remains
experimental. See the [scaling roadmap](docs/design/0004-scaling-roadmap.md)
and [failure and recovery tests](tests/topology/README.md).
