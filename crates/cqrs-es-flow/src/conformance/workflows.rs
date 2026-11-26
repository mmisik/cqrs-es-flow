//! Workflow checks: spawning, the due queue (`claim_due`), leases and claim fencing, and the
//! bookkeeping of `finish_step` for every kind of step result.

use serde_json::json;
use uuid::Uuid;

use super::Harness;
use super::support::{
    LEASE, advanced, begin, claim_all, claim_workflow, instance, kinds, now, schedule, secs, spawn,
    spawn_req,
};
use crate::FlowError;
use crate::store::{
    Claim, DeadlineStatus, DeliveredOutcome, DeliveryRecord, DueItem, DueRoutes, FlowStore,
    NextRun, StepRecord, WorkflowStatus,
};
use crate::workflow::Wake;

/// Spawning is idempotent by id (across and within transactions); the first spawn wins, and a
/// new instance is `ready` at `run_at` with its initial step and state and one history entry.
pub async fn spawn_is_idempotent_by_id<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    assert!(spawn(h, id, t).await, "first spawn creates the instance");
    assert!(
        !spawn(h, id, t + secs(9 * 3600)).await,
        "second spawn reports it existed"
    );
    let rec = instance(h, id).await;
    assert_eq!(rec.meta.status, WorkflowStatus::Ready);
    assert_eq!(rec.meta.run_at, Some(t), "the second spawn changed nothing");
    assert_eq!(rec.meta.workflow, "conformance");
    assert_eq!(rec.meta.step, "Start");
    assert_eq!(
        (
            rec.meta.attempts,
            rec.meta.transitions,
            rec.meta.compensating
        ),
        (0, 0, false)
    );
    assert_eq!(rec.meta.correlation_id.as_deref(), Some("corr"));
    assert_eq!((rec.meta.parent_id, rec.meta.root_id), (None, None));
    assert_eq!(rec.meta.last_error, None);
    assert_eq!(rec.state, json!({ "payload": "secret-state-Start" }));
    assert_eq!(kinds(h, id).await, ["saga.spawned"]);

    let other = Uuid::new_v4();
    let mut tx = begin(h, "conformance.writer").await;
    assert!(!tx.spawn_workflow(spawn_req(id, t)).await.expect("spawn"));
    assert!(tx.spawn_workflow(spawn_req(other, t)).await.expect("spawn"));
    assert!(
        !tx.spawn_workflow(spawn_req(other, t)).await.expect("spawn"),
        "a repeat within the transaction"
    );
    tx.commit().await.expect("commit");
    assert_eq!(kinds(h, other).await, ["saga.spawned"]);
    assert!(
        store
            .instance(Uuid::new_v4())
            .await
            .expect("instance")
            .is_none()
    );
}

/// Children point at their parent's root (or at the parent if it is a root or unknown); roots
/// have no `root_id`.
pub async fn spawn_records_lineage<H: Harness>(h: &H) {
    let t = now(h);
    let (root, child, grandchild, orphan, missing) = (
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
        Uuid::new_v4(),
    );
    assert!(spawn(h, root, t).await);
    let mut tx = begin(h, "conformance.writer").await;
    let mut req = spawn_req(child, t);
    req.parent_id = Some(root);
    tx.spawn_workflow(req).await.expect("spawn");
    let mut req = spawn_req(grandchild, t);
    req.parent_id = Some(child);
    tx.spawn_workflow(req).await.expect("spawn");
    let mut req = spawn_req(orphan, t);
    req.parent_id = Some(missing);
    tx.spawn_workflow(req).await.expect("spawn");
    tx.commit().await.expect("commit");

    let r = instance(h, root).await.meta;
    assert_eq!((r.parent_id, r.root_id), (None, None));
    let c = instance(h, child).await.meta;
    assert_eq!((c.parent_id, c.root_id), (Some(root), Some(root)));
    let g = instance(h, grandchild).await.meta;
    assert_eq!((g.parent_id, g.root_id), (Some(child), Some(root)));
    let o = instance(h, orphan).await.meta;
    assert_eq!((o.parent_id, o.root_id), (Some(missing), Some(missing)));
}

/// `claim_due` takes only the workflows and deadline kinds named in its [`DueRoutes`], in every
/// branch (due, expired wait, expired lease). An item outside the routes is not claimed, not
/// counted towards the limit and its `attempts` stay as they are, so a worker that cannot run
/// it never spends its retry budget.
pub async fn claim_due_takes_only_routed_items<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let (wf, other) = (Uuid::new_v4(), Uuid::new_v4());
    spawn(h, wf, t).await;
    let mut req = spawn_req(other, t);
    req.workflow = "conformance.other";
    super::support::spawn_req_in_tx(h, req).await;
    let dl = schedule(h, "o-routes", t, "d").await.id;
    let later = t + secs(5);
    let ids = |items: &[DueItem]| {
        let mut ids: Vec<Uuid> = items
            .iter()
            .map(|i| match i {
                DueItem::Workflow { claim, .. } | DueItem::Deadline { claim, .. } => claim.id,
            })
            .collect();
        ids.sort();
        ids
    };

    let none = DueRoutes::only(["not-registered"], ["not-registered"]);
    for _ in 0..3 {
        let got = store
            .claim_due(later, 10, LEASE, &none)
            .await
            .expect("claim_due");
        assert!(got.is_empty(), "nothing is routed: {got:?}");
    }
    assert_eq!(instance(h, wf).await.meta.attempts, 0, "not counted");
    assert_eq!(instance(h, other).await.meta.attempts, 0, "not counted");
    let rec = store.deadline(dl).await.expect("deadline").expect("exists");
    assert_eq!(
        (rec.status, rec.attempts),
        (DeadlineStatus::Scheduled, 0),
        "not counted"
    );

    // The limit counts routed items only: one slot, and the unrouted items due earlier or at the
    // same time do not take it.
    let only_other = DueRoutes::only(["conformance.other"], Vec::<String>::new());
    let got = store
        .claim_due(later, 1, LEASE, &only_other)
        .await
        .expect("claim_due");
    assert_eq!(ids(&got), [other]);

    let only_deadline = DueRoutes::only(Vec::<String>::new(), ["offer_expiry"]);
    let got = store
        .claim_due(later, 10, LEASE, &only_deadline)
        .await
        .expect("claim_due");
    assert_eq!(ids(&got), [dl]);

    // Lease recovery is routed too: after the lease expires, only a worker that runs the
    // workflow takes it over.
    let expired = later + secs(i64::try_from(LEASE.as_secs()).expect("lease") + 1);
    let routes = DueRoutes::only(["conformance"], Vec::<String>::new());
    let got = store
        .claim_due(later, 10, LEASE, &routes)
        .await
        .expect("claim_due");
    assert_eq!(ids(&got), [wf]);
    let got = store
        .claim_due(expired, 10, LEASE, &none)
        .await
        .expect("claim_due");
    assert!(
        got.is_empty(),
        "an expired lease is not taken over: {got:?}"
    );
    assert_eq!(instance(h, wf).await.meta.attempts, 1);
    let got = store
        .claim_due(expired, 10, LEASE, &routes)
        .await
        .expect("claim_due");
    assert_eq!(ids(&got), [wf]);
    assert_eq!(instance(h, wf).await.meta.attempts, 2);
}

/// `claim_due` hands out only due items, oldest due time first, workflows and deadlines in one
/// list, up to `limit`; claimed items are `running` / `delivering` with attempt 1, the stored
/// wake, a distinct token and the due time left in `run_at`.
pub async fn claim_due_takes_due_items_oldest_first_up_to_the_limit<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let ids: Vec<Uuid> = (0..4).map(|_| Uuid::new_v4()).collect();
    spawn(h, ids[0], t + secs(30)).await;
    spawn(h, ids[1], t + secs(10)).await;
    spawn(h, ids[2], t + secs(20)).await;
    spawn(h, ids[3], t + secs(400)).await;
    let dl = schedule(h, "o1", t + secs(15), "d").await.id;

    assert!(claim_all(h, t).await.is_empty(), "nothing is due yet");
    let later = t + secs(60);
    assert!(
        store
            .claim_due(later, 0, LEASE, &DueRoutes::any())
            .await
            .expect("claim_due")
            .is_empty(),
        "a zero limit claims nothing"
    );
    let first = store
        .claim_due(later, 3, LEASE, &DueRoutes::any())
        .await
        .expect("claim_due");
    let got: Vec<Uuid> = first
        .iter()
        .map(|i| match i {
            DueItem::Workflow { claim, .. } | DueItem::Deadline { claim, .. } => claim.id,
        })
        .collect();
    assert_eq!(
        got,
        [ids[1], dl, ids[2]],
        "oldest due first, workflows and deadlines mixed, limited to 3"
    );
    let mut tokens = std::collections::HashSet::new();
    for item in &first {
        match item {
            DueItem::Workflow {
                record,
                claim,
                wake,
            } => {
                assert_eq!(record.meta.status, WorkflowStatus::Running);
                assert_eq!((record.meta.attempts, claim.attempt), (1, 1));
                assert_eq!(*wake, Wake::Started);
                assert!(tokens.insert(claim.token));
            }
            DueItem::Deadline { record, claim } => {
                assert_eq!(record.status, DeadlineStatus::Delivering);
                assert_eq!((record.attempts, claim.attempt), (1, 1));
                assert!(tokens.insert(claim.token));
            }
        }
    }
    let DueItem::Workflow { record, .. } = &first[0] else {
        panic!("first item is a workflow");
    };
    assert_eq!(
        record.meta.run_at,
        Some(t + secs(10)),
        "run_at keeps the due time so lateness can be reported"
    );
    let rest = store
        .claim_due(later, 10, LEASE, &DueRoutes::any())
        .await
        .expect("claim_due");
    assert_eq!(
        rest.len(),
        1,
        "the 30 s item; the 400 s one is not due: {rest:?}"
    );
    assert!(
        store
            .claim_due(later, 10, LEASE, &DueRoutes::any())
            .await
            .expect("claim_due")
            .is_empty()
    );
}

/// A leased step is not handed out again until its lease expires; then it is reclaimed with a
/// new token, the next attempt number and the same stored wake, and the first worker's finish
/// is rejected with `ClaimLost` without changing anything.
pub async fn an_expired_lease_is_reclaimed_and_the_stale_finish_is_fenced<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (stale, wake, _) = claim_workflow(h, t).await;
    assert_eq!((stale.attempt, wake), (1, Wake::Started));

    assert!(claim_all(h, t + secs(59)).await.is_empty(), "still leased");
    let later = t + secs(61);
    let (fresh, wake, record) = claim_workflow(h, later).await;
    assert_eq!(record.meta.status, WorkflowStatus::Running);
    assert_ne!(fresh.token, stale.token);
    assert_eq!(fresh.attempt, 2);
    assert_eq!(wake, Wake::Started, "the stored wake survives a lost lease");

    for result in [advanced("Stale", NextRun::Now), StepRecord::Completed] {
        let err = store.finish_step(stale, result, later).await.unwrap_err();
        assert!(matches!(err, FlowError::ClaimLost), "{err:?}");
    }
    let rec = instance(h, id).await;
    assert_eq!(rec.meta.status, WorkflowStatus::Running);
    assert_eq!((rec.meta.step.as_str(), rec.meta.transitions), ("Start", 0));

    store
        .finish_step(fresh, StepRecord::Completed, later)
        .await
        .expect("the current claim finishes");
    assert_eq!(instance(h, id).await.meta.status, WorkflowStatus::Completed);
    assert!(
        matches!(
            store.finish_step(fresh, StepRecord::Completed, later).await,
            Err(FlowError::ClaimLost)
        ),
        "a claim cannot be replayed"
    );
}

/// The same lease rules hold for deadline deliveries.
pub async fn an_expired_delivery_lease_is_reclaimed<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = schedule(h, "o1", t, "x").await.id;
    let (stale, _) = super::support::claim_deadline(h, t).await;
    assert!(claim_all(h, t + secs(59)).await.is_empty(), "still leased");
    let (fresh, _) = super::support::claim_deadline(h, t + secs(61)).await;
    assert_eq!(fresh.attempt, 2);
    assert_ne!(fresh.token, stale.token);
    let delivered = DeliveryRecord::Delivered {
        generation: 1,
        outcome: DeliveredOutcome::Applied,
    };
    assert!(matches!(
        store
            .finish_delivery(stale, delivered.clone(), t + secs(62))
            .await,
        Err(FlowError::ClaimLost)
    ));
    assert_eq!(
        super::support::deadline(h, id).await.status,
        DeadlineStatus::Delivering
    );
    store
        .finish_delivery(fresh, delivered, t + secs(62))
        .await
        .expect("the current claim finishes");
    assert_eq!(
        super::support::deadline(h, id).await.status,
        DeadlineStatus::Delivered
    );
}

/// A claim for an item that does not exist is lost, for steps and deliveries alike.
pub async fn a_claim_for_an_unknown_item_is_lost<H: Harness>(h: &H) {
    let store = h.store();
    let ghost = Claim {
        id: Uuid::new_v4(),
        token: Uuid::new_v4(),
        attempt: 1,
    };
    assert!(matches!(
        store
            .finish_step(ghost, StepRecord::Completed, now(h))
            .await,
        Err(FlowError::ClaimLost)
    ));
    assert!(matches!(
        store
            .finish_delivery(
                ghost,
                DeliveryRecord::Failed {
                    generation: 1,
                    error: "x".into()
                },
                now(h)
            )
            .await,
        Err(FlowError::ClaimLost)
    ));
}

/// `Retry`: ready again at `run_at`, attempts and transitions untouched, error stored, the next
/// claim counts on and keeps the wake.
pub async fn finish_step_retry_keeps_the_transition<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    let retry_at = t + secs(10);
    store
        .finish_step(
            claim,
            StepRecord::Retry {
                error: "db down".into(),
                run_at: retry_at,
            },
            t,
        )
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at, m.attempts, m.transitions),
        (WorkflowStatus::Ready, Some(retry_at), 1, 0)
    );
    assert_eq!(m.last_error.as_deref(), Some("db down"));
    assert!(
        claim_all(h, t + secs(9)).await.is_empty(),
        "not before run_at"
    );

    let (claim, wake, _) = claim_workflow(h, retry_at).await;
    assert_eq!((claim.attempt, wake), (2, Wake::Started));
    assert_eq!(kinds(h, id).await, ["saga.spawned", "step.retry"]);
}

/// `Advanced` with `Now` / `At`: new step and state stored, attempts reset, transitions bumped,
/// error cleared, `compensating` stored; the wake is `Continued` / `Timer`; `Now` is due at the
/// `now` the worker passed. History holds kinds and step names, never state.
pub async fn finish_step_advanced_now_and_timer<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    store
        .finish_step(
            claim,
            StepRecord::Retry {
                error: "flaky".into(),
                run_at: t,
            },
            t,
        )
        .await
        .expect("finish_step");
    let (claim, _, _) = claim_workflow(h, t).await;
    assert_eq!(claim.attempt, 2);
    let at = t + secs(100);
    store
        .finish_step(
            claim,
            StepRecord::Advanced {
                step: "Two".into(),
                state: json!({ "payload": "secret-state-Two" }),
                compensating: true,
                next: NextRun::at(at),
            },
            t,
        )
        .await
        .expect("finish_step");
    let rec = instance(h, id).await;
    assert_eq!(
        (
            rec.meta.status,
            rec.meta.step.as_str(),
            rec.meta.attempts,
            rec.meta.transitions,
            rec.meta.compensating,
            rec.meta.last_error.as_deref(),
            rec.meta.run_at
        ),
        (WorkflowStatus::Ready, "Two", 0, 1, true, None, Some(at))
    );
    assert_eq!(rec.state, json!({ "payload": "secret-state-Two" }));
    assert!(
        claim_all(h, at - secs(1)).await.is_empty(),
        "a timer waits for its time"
    );

    let (claim, wake, _) = claim_workflow(h, at).await;
    assert_eq!(
        (claim.attempt, wake),
        (1, Wake::Timer),
        "attempts restart per step"
    );
    store
        .finish_step(claim, advanced("Three", NextRun::Now), at)
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at, m.transitions, m.compensating),
        (WorkflowStatus::Ready, Some(at), 2, false)
    );
    let (claim, wake, _) = claim_workflow(h, at).await;
    assert_eq!((claim.attempt, wake), (1, Wake::Continued));

    assert_eq!(
        kinds(h, id).await,
        [
            "saga.spawned",
            "step.retry",
            "step.advanced",
            "step.advanced"
        ]
    );
    for entry in store.history(id, 100).await.expect("history") {
        assert!(
            !entry.detail.to_string().contains("secret-state"),
            "history must not carry state: {entry:?}"
        );
    }
}

/// `Completed`: terminal, no due time, transitions bumped, never claimed again.
pub async fn finish_step_completed_is_terminal<H: Harness>(h: &H) {
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    h.store()
        .finish_step(claim, StepRecord::Completed, t)
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!(
        (m.status, m.run_at, m.transitions, m.attempts),
        (WorkflowStatus::Completed, None, 1, 0)
    );
    assert!(claim_all(h, t + secs(99_999)).await.is_empty());
    assert_eq!(kinds(h, id).await, ["saga.spawned", "step.completed"]);
}

/// `Failed`: terminal, error kept, neither attempts nor transitions change, never claimed again.
pub async fn finish_step_failed_is_terminal<H: Harness>(h: &H) {
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    h.store()
        .finish_step(
            claim,
            StepRecord::Failed {
                error: "nope".into(),
            },
            t,
        )
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!(
        (
            m.status,
            m.run_at,
            m.attempts,
            m.transitions,
            m.last_error.as_deref()
        ),
        (WorkflowStatus::Failed, None, 1, 0, Some("nope"))
    );
    assert!(claim_all(h, t + secs(99_999)).await.is_empty());
    assert_eq!(kinds(h, id).await, ["saga.spawned", "step.failed"]);
}

/// `Advanced` with `Wait`: the instance is `waiting` with the expiry as its due time (none: no
/// due time), its attempts reset and the wake `WaitExpired` once the expiry passes.
pub async fn finish_step_wait_parks_the_instance<H: Harness>(h: &H) {
    let t = now(h);
    let id = Uuid::new_v4();
    spawn(h, id, t).await;
    let (claim, _, _) = claim_workflow(h, t).await;
    let on = super::support::wait_on("w1", &["Reset"]);
    h.store()
        .finish_step(claim, super::support::wait_step(on, Some(t + secs(600))), t)
        .await
        .expect("finish_step");
    let m = instance(h, id).await.meta;
    assert_eq!(
        (
            m.status,
            m.run_at,
            m.attempts,
            m.transitions,
            m.step.as_str()
        ),
        (WorkflowStatus::Waiting, Some(t + secs(600)), 0, 1, "Wait")
    );
    assert!(claim_all(h, t + secs(599)).await.is_empty());

    let open = super::support::armed(h, super::support::wait_on("w2", &[]), None).await;
    let m = instance(h, open).await.meta;
    assert_eq!((m.status, m.run_at), (WorkflowStatus::Waiting, None));
    let (_, wake, record) = claim_workflow(h, t + secs(600)).await;
    assert_eq!(
        (wake, record.meta.id),
        (Wake::WaitExpired, id),
        "only the expiring one"
    );
}
