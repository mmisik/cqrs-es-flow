//! Instance-query time filters mean the same thing on the mem store and on Postgres, even for
//! bounds that carry sub-microsecond precision.
//!
//! Regression test for the 2026-11-30 review's P3-N1. Instance timestamps are defined as
//! **microsecond instants**: sqlx encodes a timestamp as whole microseconds since the epoch
//! (`TimeDelta::num_microseconds`, truncating sub-microsecond nanoseconds before the server
//! sees it), so a `timestamptz` column stores the truncated instant and a filter bound is
//! compared truncated as well. The mem store stores the same instants, and
//! `InstanceFilter::matches` (the one definition) reads stored instants and bounds at the same
//! precision. The same spawn, the same filter: the same answer on both stores, down to the
//! nanosecond of the bound. (Before that, a spawn at `T = ..000000900` listed for
//! `created_until = T + 50 ns` on mem and not on Postgres: `mem=true postgres=false` — mem
//! kept the nanos it was handed while Postgres only ever had the truncated microsecond.)
//!
//! Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{TimeZone, Utc};
use cqrs_es_flow::store::{FlowStore, InstanceFilter};
use cqrs_es_flow::tx::SpawnWorkflow;
use cqrs_es_flow::{ManualClock, MemFlowStore, worker::WAITS_SUBSCRIPTION};
use sqlx::{PgPool, Row};
use uuid::Uuid;

/// `2026-01-01T00:00:00.000000900Z`: the bind truncates it to `.000000` on the way in.
fn nano(secs: i64, nanos: u32) -> chrono::DateTime<Utc> {
    Utc.timestamp_opt(secs, nanos).single().unwrap()
}

async fn spawn_at(store: &dyn FlowStore, id: Uuid, at: chrono::DateTime<Utc>) {
    let mut tx = store
        .begin_subscription(WAITS_SUBSCRIPTION, at)
        .await
        .unwrap()
        .expect("tx");
    tx.spawn_workflow(SpawnWorkflow::new(
        "parity",
        id,
        "Start",
        serde_json::json!({}),
        at,
    ))
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

/// Whether `id` is listed for `filter` on `store`.
async fn listed(store: &dyn FlowStore, filter: &InstanceFilter, id: Uuid) -> bool {
    store
        .list_instances(filter)
        .await
        .unwrap()
        .instances
        .iter()
        .any(|m| m.id == id)
}

/// The reviewer's case, both ways: every bound that truncates into the stored microsecond
/// excludes the instance on BOTH stores, every bound above it includes it on BOTH stores, and
/// the stored `created_at` is the same truncated instant on both.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn created_bounds_answer_the_same_below_one_microsecond(pool: PgPool) {
    let s = 1_767_225_600;
    let t = nano(s, 900);
    let id = Uuid::new_v4();

    // Mem: truncates what it stores (the definition).
    let mem = MemFlowStore::with_clock(ManualClock::new(t));
    spawn_at(&mem, id, t).await;

    // Postgres: the bind truncates what it stores (the `timestamptz` column).
    let pg = postgres_es_flow::PgFlowStore::new(pool.clone());
    spawn_at(&pg, id, t).await;

    let stored: Vec<String> = sqlx::query("SELECT created_at::text FROM flow_sagas WHERE id = $1")
        .bind(id)
        .fetch_all(&pool)
        .await
        .unwrap()
        .iter()
        .map(|r| r.get::<String, _>(0))
        .collect();
    let stored = stored.first().expect("the postgres spawn row");
    eprintln!("created_at stored on postgres: {stored} (asked: {t})");
    assert!(
        stored.ends_with("00:00:00+00"),
        "900 ns truncate to the whole second the bind carries, got {stored}"
    );

    let mem_meta = &mem
        .list_instances(&InstanceFilter::default())
        .await
        .unwrap()
        .instances[0];
    assert_eq!(
        mem_meta.created_at,
        nano(s, 0),
        "the mem store stores the same truncated microsecond instant"
    );

    for (nanos, expected) in [
        (900, false),
        (950, false),
        (1_000, true),
        (1_100, true),
        (1_500, true),
        (2_000, true),
    ] {
        let filter = InstanceFilter::default().with_created_until(nano(s, nanos));
        let (mem_listed, pg_listed) = (
            listed(&mem, &filter, id).await,
            listed(&pg, &filter, id).await,
        );
        eprintln!(
            "created_until = +{nanos} ns: mem={mem_listed} postgres={pg_listed} (expected {expected})"
        );
        assert_eq!(mem_listed, expected, "mem at +{nanos} ns");
        assert_eq!(pg_listed, expected, "postgres at +{nanos} ns");
        // And the definition agrees with both listings.
        assert_eq!(
            filter.matches(mem_meta),
            expected,
            "matches at created_until = +{nanos} ns"
        );
    }

    // Inclusive from-bounds, the same boundary the other way round.
    for (nanos, expected) in [(900, true), (950, true), (1_000, false), (1_100, false)] {
        let filter = InstanceFilter::default().with_created_from(nano(s, nanos));
        let (mem_listed, pg_listed) = (
            listed(&mem, &filter, id).await,
            listed(&pg, &filter, id).await,
        );
        assert_eq!(mem_listed, expected, "mem at +{nanos} ns");
        assert_eq!(pg_listed, expected, "postgres at +{nanos} ns");
    }
}

/// Two instances spawned within the same microsecond tie into the same `(created_at, id)`
/// order on both stores (they share the stored microsecond, so the ids decide), and one
/// spawned into the next microsecond sorts strictly newer on both.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn same_microsecond_spawns_order_the_same_on_both_stores(pool: PgPool) {
    let s = 1_767_225_600;
    let t = nano(s, 900);
    let later = nano(s, 1_900); // stores as ..000001, one microsecond above the tie

    let ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let (tie_a, tie_b, later_id) = (ids[0], ids[1], ids[2]);

    let mem = MemFlowStore::with_clock(ManualClock::new(t));
    spawn_at(&mem, tie_a, t).await;
    spawn_at(&mem, tie_b, t).await;
    spawn_at(&mem, later_id, later).await;

    let pg = postgres_es_flow::PgFlowStore::new(pool.clone());
    spawn_at(&pg, tie_a, t).await;
    spawn_at(&pg, tie_b, t).await;
    spawn_at(&pg, later_id, later).await;

    let order = |page: &cqrs_es_flow::store::InstancePage| {
        page.instances
            .iter()
            .map(|m| (m.id, m.created_at))
            .collect::<Vec<_>>()
    };
    let mem_order = order(
        &mem.list_instances(&InstanceFilter::default())
            .await
            .unwrap(),
    );
    let pg_order = order(&pg.list_instances(&InstanceFilter::default()).await.unwrap());
    eprintln!("mem order:      {mem_order:?}");
    eprintln!("postgres order: {pg_order:?}");
    assert_eq!(mem_order, pg_order, "one order, both stores");

    // The tie comes out id-descending on both, and the later spawn is newest of all.
    assert_eq!(mem_order.len(), 3);
    assert_eq!(mem_order[0].0, later_id, "newest first");
    let tie_ids = [mem_order[1].0, mem_order[2].0];
    assert!(
        (tie_ids == [tie_a, tie_b] || tie_ids == [tie_b, tie_a]) && mem_order[1].0 > mem_order[2].0,
        "the two same-microsecond spawns hold places 2 and 3, id-descending"
    );
    assert_eq!(
        mem_order[1].1, mem_order[2].1,
        "the tie shares the stored microsecond"
    );
}
