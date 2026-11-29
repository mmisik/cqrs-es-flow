//! The instance query API (`list_instances`, `instance_view`, `instance_summary`) through the
//! real `Worker` on Postgres: instances in several states, the filters, keyset paging and the
//! history privacy stance.
//!
//! Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod flowfix;

use std::time::Duration;

use cqrs_es_flow::store::{
    DueRoutes, FlowStore, InstanceFilter, InstanceViewOptions, WorkflowStatus,
};
use flowfix::*;
use sqlx::PgPool;
use uuid::Uuid;

/// The id of the instance of `workflow` whose step state carries `field = value`.
fn id_of(records: &[cqrs_es_flow::store::WorkflowRecord], field: &str, value: &str) -> Uuid {
    let workflow = records
        .first()
        .map(|r| r.meta.workflow.as_str())
        .unwrap_or("?");
    records
        .iter()
        .find(|r| r.state[field].as_str() == Some(value))
        .map(|r| r.meta.id)
        .unwrap_or_else(|| panic!("no `{workflow}` instance with {field} = {value}"))
}

fn checkout(w: &World) -> CheckoutWorkflow {
    CheckoutWorkflow {
        orders: std::sync::Arc::clone(&w.orders),
        window: chrono::Duration::minutes(30),
    }
}

/// A worker that starts a checkout (which parks on the payment) and a probe that always fails
/// for every placed order.
fn worker(w: &World) -> Worker {
    w.builder()
        .workflow(checkout(w))
        .starter(CheckoutStarter)
        .workflow(ProbeWorkflow::new(script(|_, _| {
            Behavior::Fail("probe boom".into())
        })))
        .starter(ProbeStarter)
        .build()
        .unwrap()
}

/// Drives instances into `completed`, `cancelled`, `running`, `waiting` (parked on a wait) and
/// `failed`, then checks the filters, the summary, and that the reads left the worker alone.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn instances_reach_the_query_api_in_every_state(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = worker(&w);

    for order in ["o1", "o2", "o3", "o4"] {
        w.place(order).await;
    }
    w.tick(&rt).await.unwrap();
    let t1 = w.clock.now();

    // o1 pays: its checkout completes. o2 is terminated.
    w.payments.execute("pay-o1", Capture(1)).await.unwrap();
    w.tick(&rt).await.unwrap();
    let checkouts = w.instances("checkout").await;
    let done = id_of(&checkouts, "order_id", "o1");
    let stuck = id_of(&checkouts, "order_id", "o2");
    rt.control()
        .terminate(stuck, Uuid::new_v4(), Some("ops".into()), "stuck")
        .await
        .unwrap();

    // A second batch a clock minute later, for the created_at filters.
    w.clock.advance(Duration::from_secs(60));
    let t2 = w.clock.now();
    w.place("o5").await;
    w.tick(&rt).await.unwrap();

    // Past the payment window the parked checkouts expire; one is claimed (the worker's own
    // claim path) and stays running until its step runs.
    w.clock.advance(Duration::from_secs(31 * 60));
    let due = w
        .store
        .claim_due(w.clock.now(), 1, Duration::from_secs(60), &DueRoutes::any())
        .await
        .unwrap();
    assert_eq!(due.len(), 1, "the claim limit bounds the batch");
    let running = match &due[0] {
        cqrs_es_flow::store::DueItem::Workflow { record, .. } => record.meta.id,
        other => panic!("expected a workflow claim: {other:?}"),
    };

    // ---- the listing ---------------------------------------------------------------------------
    let all = w
        .store
        .list_instances(&InstanceFilter::default())
        .await
        .unwrap();
    assert_eq!(all.instances.len(), 10, "5 checkouts + 5 probes");
    assert_eq!(all.next_cursor, None, "one page holds everything");
    assert!(
        all.instances
            .windows(2)
            .all(|pair| { (pair[0].created_at, pair[0].id) >= (pair[1].created_at, pair[1].id) }),
        "newest first: {:?}",
        all.instances.iter().map(|m| m.id).collect::<Vec<_>>()
    );

    let ids = |filter: InstanceFilter| {
        let store = w.store.clone();
        async move {
            store
                .list_instances(&filter)
                .await
                .unwrap()
                .instances
                .iter()
                .map(|m| m.id)
                .collect::<Vec<_>>()
        }
    };

    let mut got = ids(InstanceFilter::default().with_workflow("checkout")).await;
    got.sort();
    let mut expected = vec![
        done,
        stuck,
        id_of(&w.instances("checkout").await, "order_id", "o3"),
        id_of(&w.instances("checkout").await, "order_id", "o4"),
        id_of(&w.instances("checkout").await, "order_id", "o5"),
    ];
    expected.sort();
    assert_eq!(got, expected);
    assert!(
        expected.contains(&running),
        "the claimed instance is one of the checkouts"
    );

    let failed = ids(InstanceFilter::default().with_status(WorkflowStatus::Failed)).await;
    assert_eq!(failed.len(), 5, "every probe failed");
    let probes = ids(InstanceFilter::default().with_workflow("probe")).await;
    assert_eq!(probes.len(), 5);
    for id in &probes {
        let view = w
            .store
            .instance_view(*id, &InstanceViewOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(view.meta.status, WorkflowStatus::Failed);
        assert_eq!(view.meta.last_error.as_deref(), Some("probe boom"));
    }

    let got = ids(InstanceFilter::default().with_status(WorkflowStatus::Running)).await;
    assert_eq!(got, [running], "the claimed instance is running");
    let got = ids(InstanceFilter::default().with_status(WorkflowStatus::Waiting)).await;
    assert_eq!(got.len(), 2, "the two unclaimed expired waits still wait");
    let mut got = ids(InstanceFilter::default()
        .with_workflow("checkout")
        .with_status(WorkflowStatus::Completed))
    .await;
    got.sort();
    assert_eq!(got, [done]);

    // Time windows: the first batch was created before `t1`, the second at `t2`.
    let got =
        ids(InstanceFilter::default().with_created_from(t1 + chrono::Duration::seconds(1))).await;
    assert_eq!(got.len(), 2, "only the second batch: {got:?}");
    let got = ids(InstanceFilter::default().with_created_until(t2)).await;
    assert_eq!(got.len(), 8, "the first batch: {got:?}");

    // ---- the summary ---------------------------------------------------------------------------
    let summary = w.store.instance_summary(None).await.unwrap();
    assert_eq!(
        summary
            .iter()
            .map(|c| c.workflow.as_str())
            .collect::<Vec<_>>(),
        ["checkout", "probe"],
        "ordered by workflow name"
    );
    let checkout = &summary[0];
    assert_eq!(
        (
            checkout.ready,
            checkout.running,
            checkout.waiting,
            checkout.completed,
            checkout.failed,
            checkout.cancelled,
        ),
        (0, 1, 2, 1, 0, 1)
    );
    assert_eq!(checkout.total, 5);
    let probe = &summary[1];
    assert_eq!((probe.failed, probe.total), (5, 5));
    let only = w.store.instance_summary(Some("probe")).await.unwrap();
    assert_eq!(only, vec![probe.clone()]);

    // ---- the reads left the worker alone -------------------------------------------------------
    // The claim's lease expires, the worker reclaims, and the claimed step still runs to
    // completion after every read above (the other expired waits of the batch run too, so
    // only a lower bound holds for the step count).
    w.clock.advance(Duration::from_secs(60));
    let report = w.tick(&rt).await.unwrap();
    assert!(report.steps_run >= 2, "the claimed step ran: {:?}", report);
    let claimed_state = w
        .instances("checkout")
        .await
        .into_iter()
        .find(|r| r.meta.id == running)
        .unwrap();
    assert_eq!(claimed_state.meta.status, WorkflowStatus::Completed);
    let order = claimed_state.state["order_id"].as_str().unwrap();
    assert_eq!(
        w.order_events(order).await,
        ["Placed", "Cancelled"],
        "the claimed (expired) wait compensated its order"
    );
}

/// Keyset paging walks 14 instances in bounded pages, without duplicates, in a stable order.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn list_instances_pages_by_keyset_across_many_instances(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = worker(&w);

    for n in 1..=7 {
        w.place(&format!("p{n}")).await;
    }
    w.tick(&rt).await.unwrap();
    let t1 = w.clock.now();
    w.clock.advance(Duration::from_secs(60));
    w.place("p8").await;
    w.tick(&rt).await.unwrap();

    let whole = w
        .store
        .list_instances(&InstanceFilter::default().with_limit(500))
        .await
        .unwrap();
    assert_eq!(whole.instances.len(), 16, "8 checkouts + 8 probes");
    let expected: Vec<_> = whole.instances.iter().map(|m| m.id).collect();

    // Walk pages of 4.
    let mut pages: Vec<Vec<Uuid>> = Vec::new();
    let mut after = None;
    loop {
        let filter = InstanceFilter::default().with_limit(4).with_after(after);
        let page = w.store.list_instances(&filter).await.unwrap();
        let len = page.instances.len();
        assert!(len <= 4, "a page is bounded");
        pages.push(page.instances.iter().map(|m| m.id).collect());
        match page.next_cursor {
            Some(cursor) => {
                assert_eq!(len, 4, "a cursor only follows a full page");
                after = Some(cursor);
            }
            None => break,
        }
        assert!(pages.len() < 10, "the walk terminated");
    }
    let walked: Vec<Uuid> = pages.concat();
    assert_eq!(walked, expected, "the walk covers everything in order");
    assert_eq!(pages.len(), 4, "16 instances in pages of 4: 4, 4, 4, 4");

    // The same page twice is the same page, and page 1 holds the newest batch.
    let filter = || InstanceFilter::default().with_limit(4);
    let a = w.store.list_instances(&filter()).await.unwrap();
    let b = w.store.list_instances(&filter()).await.unwrap();
    assert_eq!(a, b);
    assert!(
        a.instances.iter().any(|m| m.created_at > t1),
        "page 1 holds the second batch"
    );

    // `updated_at` moving does not shift a page: terminate an instance, re-read page 1.
    let victim = w
        .instances("checkout")
        .await
        .into_iter()
        .next()
        .unwrap()
        .meta
        .id;
    rt.control()
        .terminate(victim, Uuid::new_v4(), Some("ops".into()), "gone")
        .await
        .unwrap();
    let c = w.store.list_instances(&filter()).await.unwrap();
    assert_eq!(
        a.instances.iter().map(|m| m.id).collect::<Vec<_>>(),
        c.instances.iter().map(|m| m.id).collect::<Vec<_>>(),
        "the keyset does not shift when a listed instance changes"
    );
}

/// The view's privacy stance through the worker: history detail stays out unless asked; the
/// wake is a kind; the history is bounded.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn instance_view_redacts_history_detail_by_default(pool: PgPool) {
    let w = World::new(pool).await;
    let rt = worker(&w);

    w.place("o1").await;
    w.tick(&rt).await.unwrap();

    let failed = id_of(&w.instances("probe").await, "label", "o1");
    let waiting = id_of(&w.instances("checkout").await, "order_id", "o1");

    // The failed probe: envelope and state visible, history detail not.
    let view = w
        .store
        .instance_view(failed, &InstanceViewOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.meta.status, WorkflowStatus::Failed);
    assert_eq!(view.meta.last_error.as_deref(), Some("probe boom"));
    assert_eq!(
        view.state["label"], "o1",
        "the step state is part of the view"
    );
    assert_eq!(
        view.history
            .iter()
            .map(|e| e.kind.as_str())
            .collect::<Vec<_>>(),
        ["step.failed", "saga.spawned"]
    );
    assert!(
        view.history.iter().all(|e| e.detail.is_null()),
        "detail is omitted by default: {view:?}"
    );

    // Opting in carries what the runtime stored.
    let detailed = w
        .store
        .instance_view(
            failed,
            &InstanceViewOptions::default().with_history_detail(true),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(detailed.history[0].detail["error"], "probe boom");
    assert_eq!(detailed.history[0].detail["attempt"], 1);

    // The history is bounded by the options.
    let one = w
        .store
        .instance_view(
            failed,
            &InstanceViewOptions::default().with_history_limit(1),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(one.history.len(), 1);
    assert_eq!(one.history[0].kind, "step.failed");

    // The parked checkout: the wake is a kind, the sleep info is on the envelope.
    let view = w
        .store
        .instance_view(waiting, &InstanceViewOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.meta.status, WorkflowStatus::Waiting);
    assert_eq!(view.wake, "wait_expired", "the wake kind, never a payload");
    assert!(view.meta.run_at.is_some(), "the wait expiry");
    assert!(view.meta.polls == 0);

    assert!(
        w.store
            .instance_view(Uuid::new_v4(), &InstanceViewOptions::default())
            .await
            .unwrap()
            .is_none()
    );
}
