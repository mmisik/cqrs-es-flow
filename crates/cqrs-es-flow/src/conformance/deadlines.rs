//! Deadline checks: scheduling and generations, stale deliveries, cancellation, and the
//! delivery outcomes (`Delivered`, `Rescheduled`, `Retry`, `Failed`).

use serde_json::json;
use uuid::Uuid;

use super::Harness;
use super::support::{
    begin, claim_all, claim_deadline, deadline, key, kinds, now, schedule, schedule_req, secs,
};
use crate::FlowError;
use crate::deadline::{Elapsed, stable_deadline_id};
use crate::store::{DeadlineRecord, DeadlineStatus, DeliveredOutcome, DeliveryRecord, FlowStore};

/// A first schedule creates generation 1 under the key's stable id, `scheduled`, with the due
/// time and payload; an unknown id is absent.
pub async fn scheduling_creates_generation_one_under_the_stable_id<H: Harness>(h: &H) {
    let t = now(h);
    let scheduled = schedule(h, "o1", t + secs(100), "first").await;
    assert_eq!(scheduled.generation, 1);
    assert_eq!(
        scheduled.id,
        stable_deadline_id("offer_expiry", "Counter", "o1", "")
    );
    let rec = deadline(h, scheduled.id).await;
    assert_eq!(rec.key, key("o1"));
    assert_eq!(
        (
            rec.status,
            rec.generation,
            rec.attempts,
            rec.due_at,
            rec.last_error
        ),
        (DeadlineStatus::Scheduled, 1, 0, t + secs(100), None)
    );
    assert_eq!(rec.payload, json!({ "note": "first" }));
    assert_eq!(kinds(h, scheduled.id).await, ["deadline.scheduled"]);
    assert!(
        h.store()
            .deadline(Uuid::new_v4())
            .await
            .expect("deadline")
            .is_none()
    );
    assert!(claim_all(h, t + secs(99)).await.is_empty(), "not due yet");
}

/// Rescheduling bumps the generation, replaces due time and payload, resets attempts and makes
/// a worker still delivering the old generation land in a recorded no-op; the new generation is
/// then delivered normally and the old claim is fenced out.
pub async fn reschedule_bumps_the_generation_and_a_stale_delivery_is_a_no_op<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = schedule(h, "o1", t + secs(100), "first").await.id;
    let (old, rec) = claim_deadline(h, t + secs(100)).await;
    assert_eq!((old.attempt, rec.generation), (1, 1));

    let second = schedule(h, "o1", t + secs(500), "second").await;
    assert_eq!((second.id, second.generation), (id, 2));
    let rec = deadline(h, id).await;
    assert_eq!(
        (rec.status, rec.generation, rec.attempts, rec.due_at),
        (DeadlineStatus::Scheduled, 2, 0, t + secs(500))
    );
    assert_eq!(rec.payload, json!({ "note": "second" }));

    store
        .finish_delivery(
            old,
            DeliveryRecord::Delivered {
                generation: 1,
                outcome: DeliveredOutcome::Applied,
            },
            t + secs(101),
        )
        .await
        .expect("a stale delivery is a no-op, not an error");
    let rec = deadline(h, id).await;
    assert_eq!((rec.status, rec.generation), (DeadlineStatus::Scheduled, 2));
    assert_eq!(
        kinds(h, id).await,
        [
            "deadline.scheduled",
            "deadline.scheduled",
            "deadline.stale_delivery"
        ]
    );

    assert!(claim_all(h, t + secs(499)).await.is_empty());
    let (new, rec) = claim_deadline(h, t + secs(500)).await;
    assert_eq!((new.attempt, rec.generation), (1, 2));
    assert_ne!(new.token, old.token);
    assert!(
        matches!(
            store
                .finish_delivery(
                    old,
                    DeliveryRecord::Delivered {
                        generation: 1,
                        outcome: DeliveredOutcome::Stale
                    },
                    t + secs(501)
                )
                .await,
            Err(FlowError::ClaimLost)
        ),
        "the old claim's token is gone"
    );
    store
        .finish_delivery(
            new,
            DeliveryRecord::Delivered {
                generation: 2,
                outcome: DeliveredOutcome::Applied,
            },
            t + secs(501),
        )
        .await
        .expect("finish_delivery");
    assert_eq!(deadline(h, id).await.status, DeadlineStatus::Delivered);

    let third = schedule(h, "o1", t + secs(900), "third").await;
    assert_eq!(
        third.generation, 3,
        "scheduling over a delivered deadline re-arms it"
    );
    let rec = deadline(h, id).await;
    assert_eq!((rec.status, rec.attempts), (DeadlineStatus::Scheduled, 0));
}

/// Cancelling answers whether something was pending (`scheduled` or `delivering`); a cancelled
/// deadline is never claimed, a delivering worker is fenced with `ClaimLost`, and scheduling
/// again re-arms the key with the next generation.
pub async fn cancel_prevents_delivery_fences_the_worker_and_rearming_works<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = schedule(h, "o1", t + secs(10), "x").await.id;
    let mut tx = begin(h, "conformance.writer").await;
    assert!(tx.cancel_deadline(key("o1")).await.expect("cancel"));
    assert!(
        !tx.cancel_deadline(key("o1")).await.expect("cancel"),
        "nothing pending any more"
    );
    assert!(!tx.cancel_deadline(key("nobody")).await.expect("cancel"));
    tx.commit().await.expect("commit");
    assert_eq!(deadline(h, id).await.status, DeadlineStatus::Cancelled);
    assert!(claim_all(h, t + secs(99)).await.is_empty());

    let again = schedule(h, "o1", t + secs(20), "y").await;
    assert_eq!(again.generation, 2);
    let (claim, _) = claim_deadline(h, t + secs(20)).await;
    let mut tx = begin(h, "conformance.writer").await;
    assert!(
        tx.cancel_deadline(key("o1")).await.expect("cancel"),
        "delivering counts as pending"
    );
    tx.commit().await.expect("commit");
    assert!(matches!(
        store
            .finish_delivery(
                claim,
                DeliveryRecord::Delivered {
                    generation: 2,
                    outcome: DeliveredOutcome::Applied
                },
                t + secs(21)
            )
            .await,
        Err(FlowError::ClaimLost)
    ));
    assert_eq!(deadline(h, id).await.status, DeadlineStatus::Cancelled);
    assert_eq!(
        kinds(h, id).await,
        [
            "deadline.scheduled",
            "deadline.cancelled",
            "deadline.scheduled",
            "deadline.cancelled"
        ]
    );
}

/// Within one transaction each schedule continues from the transaction's own previous one, and
/// a cancel sees the transaction's own schedule.
pub async fn generations_continue_within_one_transaction<H: Harness>(h: &H) {
    let t = now(h);
    let mut tx = begin(h, "conformance.writer").await;
    let a = tx
        .schedule_deadline(schedule_req("o1", t + secs(10), "a"))
        .await
        .expect("schedule");
    let b = tx
        .schedule_deadline(schedule_req("o1", t + secs(20), "b"))
        .await
        .expect("schedule");
    assert_eq!((a.generation, b.generation), (1, 2));
    assert!(tx.cancel_deadline(key("o1")).await.expect("cancel"));
    let c = tx
        .schedule_deadline(schedule_req("o1", t + secs(30), "c"))
        .await
        .expect("schedule");
    assert_eq!(c.generation, 3);
    tx.commit().await.expect("commit");
    let rec = deadline(h, a.id).await;
    assert_eq!(
        (rec.status, rec.generation, rec.due_at, rec.payload),
        (
            DeadlineStatus::Scheduled,
            3,
            t + secs(30),
            json!({ "note": "c" })
        )
    );

    let mut tx = begin(h, "conformance.writer").await;
    let d = tx
        .schedule_deadline(schedule_req("o2", t + secs(10), "d"))
        .await
        .expect("schedule");
    assert!(tx.cancel_deadline(key("o2")).await.expect("cancel"));
    tx.commit().await.expect("commit");
    assert_eq!(deadline(h, d.id).await.status, DeadlineStatus::Cancelled);
}

/// `Retry` (same generation, private retry time, `due_at` untouched), `Rescheduled` (new due
/// time, attempts reset), `Failed` (terminal, error kept) and `Delivered` with a `Stale`
/// outcome.
pub async fn delivery_results_retry_reschedule_fail_and_deliver<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = schedule(h, "o1", t, "x").await.id;

    let (c, _) = claim_deadline(h, t).await;
    store
        .finish_delivery(
            c,
            DeliveryRecord::Retry {
                generation: 1,
                error: "later".into(),
                run_at: t + secs(10),
            },
            t,
        )
        .await
        .expect("finish_delivery");
    let rec = deadline(h, id).await;
    assert_eq!(rec.status, DeadlineStatus::Scheduled);
    assert_eq!(rec.due_at, t, "due_at keeps the owner's time");
    assert_eq!(rec.attempts, 1);
    assert_eq!(rec.last_error.as_deref(), Some("later"));
    assert!(claim_all(h, t + secs(9)).await.is_empty());

    let (c, _) = claim_deadline(h, t + secs(10)).await;
    assert_eq!(c.attempt, 2);
    store
        .finish_delivery(
            c,
            DeliveryRecord::Rescheduled {
                generation: 1,
                due_at: t + secs(300),
            },
            t + secs(10),
        )
        .await
        .expect("finish_delivery");
    let rec = deadline(h, id).await;
    assert_eq!(
        (rec.status, rec.attempts, rec.generation, rec.due_at),
        (DeadlineStatus::Scheduled, 0, 1, t + secs(300))
    );
    assert!(claim_all(h, t + secs(299)).await.is_empty());

    let (c, _) = claim_deadline(h, t + secs(300)).await;
    assert_eq!(c.attempt, 1);
    store
        .finish_delivery(
            c,
            DeliveryRecord::Failed {
                generation: 1,
                error: "never".into(),
            },
            t + secs(300),
        )
        .await
        .expect("finish_delivery");
    let rec = deadline(h, id).await;
    assert_eq!(rec.status, DeadlineStatus::Failed);
    assert_eq!(rec.last_error.as_deref(), Some("never"));
    assert!(claim_all(h, t + secs(9999)).await.is_empty());
    assert_eq!(
        kinds(h, id).await,
        [
            "deadline.scheduled",
            "deadline.retry",
            "deadline.rescheduled",
            "deadline.failed"
        ]
    );

    let other = schedule(h, "o2", t, "y").await.id;
    let (c, _) = claim_deadline(h, t + secs(9999)).await;
    store
        .finish_delivery(
            c,
            DeliveryRecord::Delivered {
                generation: 1,
                outcome: DeliveredOutcome::Stale,
            },
            t + secs(9999),
        )
        .await
        .expect("finish_delivery");
    let rec = deadline(h, other).await;
    assert_eq!(
        (rec.status, rec.last_error),
        (DeadlineStatus::Delivered, None)
    );
    assert!(claim_all(h, t + secs(99_999)).await.is_empty());
    let history = store.history(other, 10).await.expect("history");
    assert_eq!(history[0].kind, "deadline.delivered");
    assert_eq!(history[0].detail["outcome"], "stale");
}

/// The command id the worker would hand the owner for the delivery of `record`.
fn command_id(record: &DeadlineRecord, now: chrono::DateTime<chrono::Utc>) -> Uuid {
    Elapsed {
        id: record.id,
        key: record.key.clone(),
        generation: record.generation,
        round: record.round,
        due_at: record.due_at,
        now,
        attempt: 1,
        payload: (),
    }
    .command_id()
}

/// Every delivery that is a new logical command gets a new command id: the owner answering
/// `Reschedule` starts a new round of the same generation (the receiving event store would
/// otherwise swallow the command of every later delivery of a recurring deadline), and a
/// (re)schedule starts a new generation with round 0. A `Retry` re-runs the same delivery and
/// keeps its id, so a command that already committed is recognised as a duplicate.
pub async fn a_rescheduled_deadline_delivery_gets_a_new_command_id<H: Harness>(h: &H) {
    let store = h.store();
    let t = now(h);
    let id = schedule(h, "o1", t, "x").await.id;

    let (claim, rec) = claim_deadline(h, t).await;
    assert_eq!((rec.generation, rec.round), (1, 0));
    let first = command_id(&rec, t);
    store
        .finish_delivery(
            claim,
            DeliveryRecord::Retry {
                generation: 1,
                error: "later".into(),
                run_at: t + secs(1),
            },
            t,
        )
        .await
        .expect("finish_delivery");
    let (claim, rec) = claim_deadline(h, t + secs(1)).await;
    assert_eq!(
        (rec.generation, rec.round),
        (1, 0),
        "a retry keeps the round"
    );
    assert_eq!(command_id(&rec, t), first, "and so the command id");

    store
        .finish_delivery(
            claim,
            DeliveryRecord::Rescheduled {
                generation: 1,
                due_at: t + secs(100),
            },
            t + secs(1),
        )
        .await
        .expect("finish_delivery");
    let rec = deadline(h, id).await;
    assert_eq!((rec.generation, rec.round), (1, 1));
    let (claim, rec) = claim_deadline(h, t + secs(100)).await;
    assert_eq!((rec.generation, rec.round), (1, 1));
    let second = command_id(&rec, t);
    assert_ne!(second, first, "the rescheduled delivery is a new command");

    store
        .finish_delivery(
            claim,
            DeliveryRecord::Rescheduled {
                generation: 1,
                due_at: t + secs(200),
            },
            t + secs(100),
        )
        .await
        .expect("finish_delivery");
    let (claim, rec) = claim_deadline(h, t + secs(200)).await;
    assert_eq!((rec.generation, rec.round), (1, 2));
    let third = command_id(&rec, t);
    assert!(third != first && third != second);

    // The owner's reschedule while a delivery is in flight starts a new generation at round 0.
    let scheduled = schedule(h, "o1", t + secs(300), "y").await;
    assert_eq!(scheduled.generation, 2);
    let rec = deadline(h, id).await;
    assert_eq!((rec.generation, rec.round), (2, 0));
    let fresh = command_id(&rec, t);
    assert!(![first, second, third].contains(&fresh));
    // The fenced delivery of the old generation changes nothing.
    store
        .finish_delivery(
            claim,
            DeliveryRecord::Rescheduled {
                generation: 1,
                due_at: t + secs(400),
            },
            t + secs(200),
        )
        .await
        .expect("a stale delivery is a no-op");
    let rec = deadline(h, id).await;
    assert_eq!((rec.generation, rec.round), (2, 0));
}
