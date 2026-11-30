//! Query checks (`list_instances`, `instance_view`, `instance_summary`): the listing's order and
//! keyset paging, the filters, the view's privacy stance and the summary counts.

use chrono::{DateTime, Utc};
use serde_json::json;
use uuid::Uuid;

use super::Harness;
use super::support::{advanced, armed, begin_at, claim_workflow, now, op, secs, spawn, wait_on};
use crate::store::{
    FlowStore, InstanceFilter, InstanceViewOptions, NextRun, Operation, StepRecord, WorkflowStatus,
};
use crate::tx::SpawnWorkflow;

/// The ids a listing returns.
async fn ids<H: Harness>(h: &H, filter: &InstanceFilter) -> Vec<Uuid> {
    h.store()
        .list_instances(filter)
        .await
        .expect("list_instances")
        .instances
        .iter()
        .map(|m| m.id)
        .collect()
}

/// The sorted ids a listing returns (order does not matter for these assertions).
async fn sorted_ids<H: Harness>(h: &H, filter: &InstanceFilter) -> Vec<Uuid> {
    let mut v = ids(h, filter).await;
    v.sort();
    v
}

/// Spawns an instance of `workflow` in its own committed transaction begun at `at` (so
/// `created_at` is known); returns the id.
async fn spawn_at<H: Harness>(
    h: &H,
    at: DateTime<Utc>,
    workflow: &'static str,
    run_at: DateTime<Utc>,
) -> Uuid {
    let id = Uuid::new_v4();
    let mut tx = begin_at(h, "queries.writer", at).await;
    tx.spawn_workflow(SpawnWorkflow {
        workflow,
        id,
        step: "Start",
        state: json!({ "payload": "secret-state-Start" }),
        run_at,
        correlation_id: None,
        parent_id: None,
    })
    .await
    .expect("spawn_workflow");
    tx.commit().await.expect("commit");
    id
}

/// An empty store lists an empty page.
pub async fn list_pages_newest_first_by_keyset_and_is_stable<H: Harness>(h: &H) {
    let store = h.store();
    let empty = store
        .list_instances(&InstanceFilter::default())
        .await
        .expect("list_instances");
    assert!(empty.instances.is_empty());
    assert_eq!(empty.next_cursor, None);

    let t = now(h);
    // Five instances, one clock second apart: distinct created_at, so the order is total.
    let mut ids = Vec::new();
    for i in 0..5 {
        ids.push(spawn_at(h, t + secs(i), "conformance", t + secs(100 + i)).await);
    }

    let filter = || InstanceFilter::default().with_limit(2);
    let page1 = store
        .list_instances(&filter())
        .await
        .expect("list_instances");
    assert_eq!(
        page1.instances.iter().map(|m| m.id).collect::<Vec<_>>(),
        [ids[4], ids[3]],
        "newest first"
    );
    assert_eq!(
        page1.next_cursor.map(|c| c.id),
        Some(ids[3]),
        "the cursor sits on the page's last row"
    );
    assert!(
        page1.instances[0].created_at > page1.instances[1].created_at,
        "created_at descending"
    );

    // The same query twice is the same page (stable, deterministic order).
    let again = store
        .list_instances(&filter())
        .await
        .expect("list_instances");
    assert_eq!(page1, again);

    // Two further pages reach the oldest instance, then the end.
    let page2 = store
        .list_instances(&filter().with_after(page1.next_cursor))
        .await
        .expect("list_instances");
    assert_eq!(
        page2.instances.iter().map(|m| m.id).collect::<Vec<_>>(),
        [ids[2], ids[1]]
    );
    let page3 = store
        .list_instances(&filter().with_after(page2.next_cursor))
        .await
        .expect("list_instances");
    assert_eq!(
        page3.instances.iter().map(|m| m.id).collect::<Vec<_>>(),
        [ids[0]]
    );
    assert_eq!(page3.next_cursor, None, "the walk reached the end");
}

/// The filters: workflow name, status set, half-open created/updated windows — ANDed.
pub async fn list_filters_by_workflow_status_and_time<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);

    // `conformance`: a waiting instance, a completed one, a failed one and an open ready one.
    // `other`: one that will be claimed (running) and one that stays ready.
    let waiting = armed(h, wait_on("w1", &[]), None).await;
    let done = Uuid::new_v4();
    spawn(h, done, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(claim, StepRecord::Completed, t)
        .await
        .expect("finish_step");
    let failed = spawn_at(h, t + secs(1), "conformance", t + secs(1)).await;
    let (claim, _, _) = claim_workflow(h, t + secs(1)).await;
    store
        .finish_step(
            claim,
            StepRecord::Failed {
                error: "boom".into(),
            },
            t + secs(1),
        )
        .await
        .expect("finish_step");
    let open = spawn_at(h, t + secs(2), "conformance", t + secs(9_000)).await;
    let running = spawn_at(h, t + secs(3), "other", t + secs(5_000)).await;
    let ready = spawn_at(h, t + secs(4), "other", t + secs(6_000)).await;
    let (claim, _, _) = claim_workflow(h, t + secs(5_000)).await;
    assert_eq!(claim.id, running, "exactly one instance is due");
    let _ = claim; // left claimed: `running`

    let mut got = sorted_ids(h, &InstanceFilter::default().with_workflow("other")).await;
    got.sort();
    let mut expected = vec![running, ready];
    expected.sort();
    assert_eq!(got, expected);

    let got = sorted_ids(
        h,
        &InstanceFilter::default().with_status(WorkflowStatus::Running),
    )
    .await;
    assert_eq!(got, [running]);

    let mut got = sorted_ids(
        h,
        &InstanceFilter::default()
            .with_statuses([WorkflowStatus::Completed, WorkflowStatus::Failed]),
    )
    .await;
    got.sort();
    let mut expected = vec![done, failed];
    expected.sort();
    assert_eq!(got, expected);

    let got = sorted_ids(
        h,
        &InstanceFilter::default()
            .with_workflow("other")
            .with_status(WorkflowStatus::Ready),
    )
    .await;
    assert_eq!(got, [ready], "running is not ready");
    let got = sorted_ids(
        h,
        &InstanceFilter::default()
            .with_workflow("conformance")
            .with_status(WorkflowStatus::Running),
    )
    .await;
    assert!(got.is_empty(), "filters are ANDed");

    // Half-open windows on created_at (spawn) and updated_at (the last change).
    let mut got = sorted_ids(h, &InstanceFilter::default().with_created_from(t + secs(1))).await;
    got.sort();
    let mut expected = vec![failed, open, running, ready];
    expected.sort();
    assert_eq!(got, expected);
    let mut got = sorted_ids(
        h,
        &InstanceFilter::default().with_created_until(t + secs(1)),
    )
    .await;
    got.sort();
    let mut expected = vec![waiting, done];
    expected.sort();
    assert_eq!(got, expected);
    let mut got = sorted_ids(h, &InstanceFilter::default().with_updated_from(t + secs(3))).await;
    got.sort();
    let mut expected = vec![running, ready];
    expected.sort();
    assert_eq!(got, expected);
    let mut got = sorted_ids(
        h,
        &InstanceFilter::default().with_updated_until(t + secs(1)),
    )
    .await;
    got.sort();
    let mut expected = vec![waiting, done];
    expected.sort();
    assert_eq!(got, expected);

    // The filter semantics have one definition: what `matches` says about a meta equals what
    // the listing returned.
    for meta in store
        .list_instances(&InstanceFilter::default().with_limit(500))
        .await
        .expect("list_instances")
        .instances
    {
        assert!(
            InstanceFilter::default()
                .with_workflow("other")
                .matches(&meta)
                == (meta.workflow == "other")
        );
    }
}

/// Whether `id` is listed with `created_at < until` / `created_at >= from` /
/// `updated_at < until` / `updated_at >= from`.
async fn listed_created_until<H: Harness>(h: &H, until: DateTime<Utc>, id: Uuid) -> bool {
    h.store()
        .list_instances(&InstanceFilter::default().with_created_until(until))
        .await
        .expect("list_instances")
        .instances
        .iter()
        .any(|m| m.id == id)
}

async fn listed_created_from<H: Harness>(h: &H, from: DateTime<Utc>, id: Uuid) -> bool {
    h.store()
        .list_instances(&InstanceFilter::default().with_created_from(from))
        .await
        .expect("list_instances")
        .instances
        .iter()
        .any(|m| m.id == id)
}

async fn listed_updated_until<H: Harness>(h: &H, until: DateTime<Utc>, id: Uuid) -> bool {
    h.store()
        .list_instances(&InstanceFilter::default().with_updated_until(until))
        .await
        .expect("list_instances")
        .instances
        .iter()
        .any(|m| m.id == id)
}

async fn listed_updated_from<H: Harness>(h: &H, from: DateTime<Utc>, id: Uuid) -> bool {
    h.store()
        .list_instances(&InstanceFilter::default().with_updated_from(from))
        .await
        .expect("list_instances")
        .instances
        .iter()
        .any(|m| m.id == id)
}

/// Timestamps are microsecond instants: a spawn at a sub-microsecond time stores the truncated
/// microsecond the Postgres backend's own bind carries, a bound with sub-microsecond precision
/// answers exactly what the microsecond-stored values say (it is bound truncated, too), two
/// instances spawned within the same microsecond tie into id order, and `matches` agrees with
/// the listing everywhere. On the mem store this checks the truncation (`stored_instant`); on
/// Postgres it pins the SQL against the definition (the 2026-11-30 review's P3-N1).
pub async fn list_filters_compare_microsecond_instants<H: Harness>(h: &H) {
    use chrono::TimeZone;

    let store = h.store();
    let base = now(h).timestamp();
    // `T = 00:00:00.000000900`: the bind truncates it to `.000000`, on both backends.
    let t = Utc.timestamp_opt(base, 900).single().unwrap();
    let at = |secs: i64, nanos: u32| Utc.timestamp_opt(secs, nanos).single().unwrap();
    // `spawned` is due one second later (so it can be claimed below); `other` runs far out so
    // only `spawned` is ever due.
    let spawned = spawn_at(h, t, "conformance", t + secs(1)).await;

    // The stored instant is the truncated one on every backend.
    let meta = store
        .list_instances(&InstanceFilter::default())
        .await
        .expect("list_instances")
        .instances
        .into_iter()
        .find(|m| m.id == spawned)
        .expect("the spawned instance is listed");
    assert_eq!(
        meta.created_at,
        at(base, 0),
        "spawned at 900 ns, stored as the truncated microsecond the bind carries"
    );

    // Exclusive until-bounds at nanosecond precision: every bound that truncates into the
    // stored microsecond excludes it (`0 us < 0 us` is false), every bound that truncates
    // above it includes it. On Postgres this is the raw `stored < bound` with both truncated;
    // `matches` is the same answer.
    for nanos in [900, 950] {
        assert!(
            !listed_created_until(h, at(base, nanos), spawned).await,
            "created_until = +{nanos} ns must exclude an instance stored at +0 us"
        );
    }
    for nanos in [1_000, 1_100, 1_500, 2_000] {
        assert!(
            listed_created_until(h, at(base, nanos), spawned).await,
            "created_until = +{nanos} ns must include an instance stored at +0 us"
        );
    }
    for nanos in [950, 1_000, 1_100] {
        let filter = InstanceFilter::default().with_created_until(at(base, nanos));
        assert_eq!(
            filter.matches(&meta),
            listed_created_until(h, at(base, nanos), spawned).await,
            "matches agrees with the listing at created_until = +{nanos} ns"
        );
    }

    // Inclusive from-bounds, the same microsecond boundary the other way round.
    for nanos in [900, 950] {
        assert!(
            listed_created_from(h, at(base, nanos), spawned).await,
            "created_from = +{nanos} ns must include an instance stored at +0 us"
        );
    }
    for nanos in [1_000, 1_100] {
        assert!(
            !listed_created_from(h, at(base, nanos), spawned).await,
            "created_from = +{nanos} ns must exclude an instance stored at +0 us"
        );
    }

    // Two instances spawned within the same microsecond share their stored `created_at`, so
    // they tie into `(created_at, id)` order - newest first means the larger id first.
    let other = spawn_at(h, t, "conformance", t + secs(1_000)).await;
    let first = store
        .list_instances(&InstanceFilter::default())
        .await
        .expect("list_instances")
        .instances;
    assert_eq!(first.len(), 2, "both same-microsecond instances are listed");
    assert_eq!(
        first[0].created_at, first[1].created_at,
        "the two spawns share the stored microsecond"
    );
    let (a, b) = (first[0].id, first[1].id);
    assert_eq!(
        a,
        std::cmp::max(a, b),
        "within the tie the listing is id-descending"
    );
    assert!(
        (a == spawned && b == other) || (a == other && b == spawned),
        "the listed pair is the two spawns"
    );

    // The updated window behaves the same: claim at `u = ..000000700` and complete, so
    // `updated_at` stores `..000000` (700 ns truncate), and the same bounds decide.
    let u = at(base + 5, 700);
    let (claim, _, _) = claim_workflow(h, u).await;
    assert_eq!(
        claim.id, spawned,
        "the instance is due (run_at one second out)"
    );
    store
        .finish_step(claim, StepRecord::Completed, u)
        .await
        .expect("finish_step");
    let meta = store
        .list_instances(&InstanceFilter::default())
        .await
        .expect("list_instances")
        .instances
        .into_iter()
        .find(|m| m.id == spawned)
        .expect("still listed");
    assert_eq!(
        meta.updated_at,
        at(base + 5, 0),
        "updated at 700 ns, stored as the truncated microsecond the bind carries"
    );
    assert!(
        !listed_updated_until(h, at(base + 5, 700), spawned).await,
        "updated_until = +700 ns excludes an instance stored at +0 us"
    );
    assert!(
        listed_updated_until(h, at(base + 5, 1_000), spawned).await,
        "updated_until = +1 us includes an instance stored at +0 us"
    );
    assert!(
        listed_updated_until(h, at(base + 5, 1_100), spawned).await,
        "updated_until = +1_100 ns includes an instance stored at +0 us"
    );
    assert!(
        !listed_updated_from(h, at(base + 5, 1_000), spawned).await,
        "updated_from = +1 us excludes an instance stored at +0 us"
    );
    assert!(
        !listed_updated_from(h, at(base + 5, 1_100), spawned).await,
        "updated_from = +1_100 ns excludes an instance stored at +0 us"
    );
}

/// The operator view: envelope, step state, the wake as a payload-free kind, history bounded
/// and `detail`-free unless asked.
pub async fn instance_view_reports_state_wake_kind_and_redacts_history<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(claim, advanced("Two", NextRun::at(t + secs(60))), t)
        .await
        .expect("finish_step");
    let action = op(
        id,
        Operation::Terminate {
            reason: "stuck".into(),
        },
    );
    store.operate(action, t + secs(10)).await.expect("operate");

    let view = store
        .instance_view(id, &InstanceViewOptions::default())
        .await
        .expect("instance_view")
        .expect("the instance exists");
    assert_eq!(view.meta.id, id);
    assert_eq!(view.meta.status, WorkflowStatus::Cancelled);
    assert_eq!(view.state, json!({ "payload": "secret-state-Two" }));
    assert_eq!(view.wake, "timer", "the wake kind, never its payload");
    assert_eq!(
        view.history
            .iter()
            .map(|e| e.kind.as_str())
            .collect::<Vec<_>>(),
        ["operator.terminate", "step.advanced", "saga.spawned"],
        "newest first"
    );
    assert!(
        view.history.iter().all(|e| e.detail.is_null()),
        "detail is omitted by default: {view:?}"
    );

    // Opting in carries what the runtime stored, and nothing is redacted on the other fields.
    let detailed = store
        .instance_view(
            id,
            &InstanceViewOptions::default().with_history_detail(true),
        )
        .await
        .expect("instance_view")
        .expect("the instance exists");
    assert_eq!(detailed.history[0].detail["reason"], json!("stuck"));
    assert_eq!(detailed.history[0].detail["actor"], json!("ops"));
    assert_eq!(
        detailed.history[1].detail["to"],
        json!("Two"),
        "structural detail comes back too"
    );

    // The history is bounded by the options.
    let two = store
        .instance_view(id, &InstanceViewOptions::default().with_history_limit(2))
        .await
        .expect("instance_view")
        .expect("the instance exists");
    assert_eq!(two.history.len(), 2);
    assert_eq!(two.history[0].kind, "operator.terminate");

    assert!(
        store
            .instance_view(Uuid::new_v4(), &InstanceViewOptions::default())
            .await
            .expect("instance_view")
            .is_none(),
        "an unknown id has no view"
    );
}

/// Per-status counts per workflow, ordered by workflow name; `Some(workflow)` narrows.
pub async fn instance_summary_counts_by_status_per_workflow<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);

    let _waiting = armed(h, wait_on("w2", &[]), None).await;
    let done = Uuid::new_v4();
    spawn(h, done, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(claim, StepRecord::Completed, t)
        .await
        .expect("finish_step");
    let failed = Uuid::new_v4();
    spawn(h, failed, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(claim, StepRecord::Failed { error: "x".into() }, t)
        .await
        .expect("finish_step");
    let _open = spawn_at(h, t + secs(1), "conformance", t + secs(9_000)).await;
    let running = spawn_at(h, t + secs(2), "other", t + secs(5_000)).await;
    let _ready = spawn_at(h, t + secs(3), "other", t + secs(6_000)).await;
    let (claim, _, _) = claim_workflow(h, t + secs(5_000)).await;
    assert_eq!(claim.id, running);
    let _ = claim;

    let summary = store
        .instance_summary(None)
        .await
        .expect("instance_summary");
    assert_eq!(
        summary
            .iter()
            .map(|c| c.workflow.as_str())
            .collect::<Vec<_>>(),
        ["conformance", "other"],
        "one row per workflow, ordered by name"
    );
    let conformance = &summary[0];
    assert_eq!(
        (
            conformance.ready,
            conformance.running,
            conformance.waiting,
            conformance.completed,
            conformance.failed,
            conformance.cancelled,
        ),
        (1, 0, 1, 1, 1, 0)
    );
    assert_eq!(conformance.total, 4);
    let other = &summary[1];
    assert_eq!((other.running, other.ready, other.total), (1, 1, 2));

    let only = store
        .instance_summary(Some("other"))
        .await
        .expect("instance_summary");
    assert_eq!(only.len(), 1);
    assert_eq!(only[0], *other);
    assert!(
        store
            .instance_summary(Some("missing"))
            .await
            .expect("instance_summary")
            .is_empty()
    );
}
