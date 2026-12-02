//! Erasure across every flow table, on the real schema: the "no copy left" assertion
//! enumerates every flow table that can hold per-aggregate rows, a mid-workflow erasure leaves
//! the waiting instance consistent, `erase_instance` removes one instance's rows, and the
//! capture-conflict remedy works through `erase_aggregate`.
//!
//! Needs a database (`DATABASE_URL`).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;
mod flowfix;

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError};
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::store::{DueItem, DueRoutes, FlowStore, WorkflowStatus};
use flowfix::*;
use postgres_es::postgres_cqrs;
use postgres_es_flow::{AggregateErasure, InstanceErasure, erase_aggregate, erase_instance};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

// ---- fixtures ----------------------------------------------------------------------------------

/// A checkout-driven world: orders with offer deadlines (the handler schedules one per Placed)
/// and a checkout instance per order (waiting on its payment).
async fn world(pool: &PgPool) -> (World, Worker) {
    let w = World::new(pool.clone()).await;
    let rt = w
        .builder()
        .workflow(checkout_workflow(&w))
        .starter(CheckoutStarter)
        .event_handler(OfferEventHandler)
        .build()
        .unwrap();
    (w, rt)
}

fn checkout_workflow(w: &World) -> CheckoutWorkflow {
    CheckoutWorkflow {
        orders: std::sync::Arc::clone(&w.orders),
        window: chrono::Duration::minutes(30),
    }
}

/// The deadline ids one `Order` owns.
async fn deadline_ids(pool: &PgPool, owner_id: &str) -> Vec<Uuid> {
    sqlx::query_scalar("SELECT id FROM flow_deadlines WHERE owner_type = 'Order' AND owner_id = $1")
        .bind(owner_id)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn scalar(pool: &PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

async fn instance_count(pool: &PgPool, sql: &str, id: Uuid) -> i64 {
    sqlx::query_scalar(sql)
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Every per-aggregate slice of every flow table: the "no copy left" check. Fails naming the
/// table that still holds a row of the erased aggregate.
async fn assert_no_copy_left(pool: &PgPool, aggregate_id: &str, deadlines: &[Uuid]) {
    let history: i64 = if deadlines.is_empty() {
        0
    } else {
        sqlx::query_scalar("SELECT count(*) FROM flow_history WHERE subject_id = ANY ($1)")
            .bind(deadlines)
            .fetch_one(pool)
            .await
            .unwrap()
    };
    let checks: [(&str, i64); 5] = [
        (
            "flow_log (the payload copies)",
            scalar(
                pool,
                &format!(
                    "SELECT count(*) FROM flow_log \
                     WHERE aggregate_type = 'Order' AND aggregate_id = '{aggregate_id}'"
                ),
            )
            .await,
        ),
        (
            "flow_waits (armed waits on the aggregate)",
            scalar(
                pool,
                &format!(
                    "SELECT count(*) FROM flow_waits \
                     WHERE aggregate_type = 'Order' AND aggregate_id = '{aggregate_id}'"
                ),
            )
            .await,
        ),
        (
            "flow_commands (the ledger's ids)",
            scalar(
                pool,
                &format!(
                    "SELECT count(*) FROM flow_commands \
                     WHERE aggregate_type = 'Order' AND aggregate_id = '{aggregate_id}'"
                ),
            )
            .await,
        ),
        (
            "flow_deadlines (the deadlines it owns)",
            scalar(
                pool,
                &format!(
                    "SELECT count(*) FROM flow_deadlines \
                     WHERE owner_type = 'Order' AND owner_id = '{aggregate_id}'"
                ),
            )
            .await,
        ),
        ("flow_history (those deadlines' history)", history),
    ];
    for (what, n) in checks {
        assert_eq!(n, 0, "the erasure left rows in {what}");
    }
}

/// One extra instance waiting ON an aggregate: a fresh `flow_sagas` row at transition 0 with the
/// `flow_waits` row its step would have armed (expiry `until`, no boundary, matching transition).
async fn spawn_waiting_on(
    pool: &PgPool,
    id: Uuid,
    aggregate_id: &str,
    until: DateTime<Utc>,
    updated_at: DateTime<Utc>,
) {
    sqlx::query(
        "INSERT INTO flow_sagas (id, saga, step, state, initial_step, initial_state, status,
                                 run_at, wake, updated_at, created_at)
         VALUES ($1, 'audit', 'WaitNote', '{}', 'WaitNote', '{}', 'waiting', $2,
                 '{\"kind\":\"wait_expired\"}', $3, $3)",
    )
    .bind(id)
    .bind(until)
    .bind(updated_at)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO flow_waits (instance_id, aggregate_type, aggregate_id, until, transition)
         VALUES ($1, 'Order', $2, $3, 0)",
    )
    .bind(id)
    .bind(aggregate_id)
    .bind(until)
    .execute(pool)
    .await
    .unwrap();
}

fn worker(pool: &PgPool) -> Worker {
    Worker::builder(store(pool))
        .event_handler(SinkEventHandler::<Sink>::new("c"))
        .build()
        .unwrap()
}

async fn pump_to(rt: &Worker, pool: &PgPool, expected: i64) {
    eventually("sink rows", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        sink_count(pool, "sink").await >= expected
    })
    .await;
}

/// Ticks the worker until `f` holds: a subscription drain can end under the cluster-wide xmin
/// horizon while parallel tests run, so effects that ride on later drains need a retry loop.
async fn tick_until(
    w: &World,
    rt: &Worker,
    what: &str,
    f: impl Fn(&PgPool) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + '_>>,
) {
    eventually(what, Duration::from_secs(30), || async {
        let _ = w.tick(rt).await.unwrap();
        f(&w.pool).await
    })
    .await;
}

// ---- a real postgres-es aggregate whose events carry free text ---------------------------------

#[derive(Debug, Default, Serialize, Deserialize)]
struct Note {
    count: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum NoteEvent {
    Written { text: String },
}

struct Write(String);

#[derive(Debug, thiserror::Error)]
#[error("note error")]
struct NoteError;

impl Aggregate for Note {
    const TYPE: &'static str = "Note";
    type Command = Write;
    type Event = NoteEvent;
    type Error = NoteError;
    type Services = ();

    async fn handle(
        &mut self,
        command: Write,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), NoteError> {
        sink.write(NoteEvent::Written { text: command.0 }, self)
            .await;
        Ok(())
    }

    fn apply(&mut self, _event: NoteEvent) {
        self.count += 1;
    }
}

// ---- tests -------------------------------------------------------------------------------------

/// The point of the feature: after `erase_aggregate`, EVERY flow table that can hold rows of
/// the aggregate holds none of them — payloads, ledger ids, armed waits, owned deadlines and
/// their history — while every other aggregate's rows survive untouched. The workflow instances
/// are deliberately left alone (they are a separate concern, `erase_instance`).
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn erasure_removes_every_row_the_aggregate_has_in_any_flow_table(pool: PgPool) {
    let (w, rt) = world(&pool).await;

    // gone-1: placed, confirmed through its checkout (so a stamped command landed in the
    // ledger), its offer deadline scheduled and then cancelled by the handler. kept-1: placed
    // and parked on its payment.
    w.place("gone-1").await;
    w.place("kept-1").await;
    w.tick(&rt).await.unwrap();
    w.payments.execute("pay-gone-1", Capture(1)).await.unwrap();
    // Waiting for the deadline cancel waits for the whole chain behind it (the matcher's wake,
    // the Confirm command, its ledger row and the Confirmed delivery): a subscription drain can
    // end under the cluster-wide xmin horizon while parallel tests run, so ticks retry.
    tick_until(&w, &rt, "the gone-1 offer deadline was cancelled", |pool| {
        Box::pin(async move {
            let status: String = sqlx::query_scalar(
                "SELECT status FROM flow_deadlines \
                 WHERE owner_type = 'Order' AND owner_id = 'gone-1'",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            status == "cancelled"
        })
    })
    .await;

    // A wait ON the erased aggregate itself (some other workflow's step armed it).
    let auditor = Uuid::new_v4();
    spawn_waiting_on(
        &pool,
        auditor,
        "gone-1",
        w.clock.now() + chrono::Duration::hours(1),
        w.clock.now(),
    )
    .await;

    let before_log: i64 = scalar(
        &pool,
        "SELECT count(*) FROM flow_log WHERE aggregate_id = 'gone-1'",
    )
    .await;
    let before_commands: i64 = scalar(
        &pool,
        "SELECT count(*) FROM flow_commands WHERE aggregate_id = 'gone-1'",
    )
    .await;
    let deadlines = deadline_ids(&pool, "gone-1").await;
    assert_eq!(before_log, 2, "Placed and Confirmed were captured");
    assert!(before_commands >= 1, "the Confirm command was recorded");
    assert_eq!(deadlines.len(), 1, "the offer deadline exists");

    let erasure = erase_aggregate(&pool, "Order", "gone-1").await.unwrap();
    assert_eq!(
        erasure,
        AggregateErasure {
            log: 2,
            waits: 1,
            commands: u64::try_from(before_commands).unwrap(),
            deadlines: 1,
            deadline_history: 2, // scheduled + cancelled
        },
        "{erasure:?}"
    );

    // The assertion under test: no copy in ANY flow table.
    assert_no_copy_left(&pool, "gone-1", &deadlines).await;

    // Everything that is not the erased aggregate survives.
    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM flow_log WHERE aggregate_id = 'kept-1'"
        )
        .await,
        1
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM flow_deadlines WHERE owner_id = 'kept-1'"
        )
        .await,
        1
    );
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_sagas").await, 3); // 2 checkouts + auditor
    let auditor_status: String = sqlx::query_scalar("SELECT status FROM flow_sagas WHERE id = $1")
        .bind(auditor)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(auditor_status, "waiting", "instances are not erased");

    // An aggregate the flow tables do not know erases nothing.
    assert_eq!(
        erase_aggregate(&pool, "Order", "nope").await.unwrap(),
        AggregateErasure::default()
    );
}

/// The erasure is atomic with the caller's transaction: rolled back together with the events it
/// was supposed to accompany.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn an_erasure_rolls_back_with_the_callers_transaction(pool: PgPool) {
    let (w, _rt) = world(&pool).await;
    w.place("rb-1").await;
    w.settle().await;

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM events WHERE aggregate_id = 'rb-1'")
        .execute(&mut *tx)
        .await
        .unwrap();
    erase_aggregate(&mut *tx, "Order", "rb-1").await.unwrap();
    tx.rollback().await.unwrap();

    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM events WHERE aggregate_id = 'rb-1'"
        )
        .await,
        1,
        "the events deletion was rolled back"
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM flow_log WHERE aggregate_id = 'rb-1'"
        )
        .await,
        1,
        "the flow_log copy is still there"
    );
}

/// A subject erased mid-workflow: the instance waiting ON the erased aggregate loses its wait
/// row (it can never be woken by the erased aggregate's events again) but stays consistent —
/// its own expiry still fires and wakes it with `WaitExpired` at the original time.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn erasing_the_wait_target_leaves_the_waiting_instance_consistent(pool: PgPool) {
    let w = World::new(pool.clone()).await; // the store follows the manual clock
    let auditor = Uuid::new_v4();
    spawn_waiting_on(
        &pool,
        auditor,
        "gone-w",
        w.clock.now() + chrono::Duration::hours(1),
        w.clock.now(),
    )
    .await;

    erase_aggregate(&pool, "Order", "gone-w").await.unwrap();

    let (status, run_at): (String, Option<DateTime<Utc>>) =
        sqlx::query_as("SELECT status, run_at FROM flow_sagas WHERE id = $1")
            .bind(auditor)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status, "waiting", "the instance keeps waiting");
    assert_eq!(
        run_at,
        Some(w.clock.now() + chrono::Duration::hours(1)),
        "its expiry is untouched"
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM flow_waits WHERE aggregate_id = 'gone-w'"
        )
        .await,
        0,
        "the wait on the erased aggregate is gone"
    );

    // The expiry still works: advance past `until` and claim.
    w.clock.advance(Duration::from_secs(2 * 3600));
    let mut items = w
        .store
        .claim_due(
            w.clock.now(),
            10,
            Duration::from_secs(60),
            &DueRoutes::any(),
        )
        .await
        .unwrap();
    assert_eq!(items.len(), 1, "{items:?}");
    let DueItem::Workflow {
        claim,
        wake,
        record,
        ..
    } = items.remove(0)
    else {
        panic!("expected the waiting instance: {items:?}");
    };
    assert_eq!(claim.id, auditor);
    assert_eq!(wake.kind(), "wait_expired");
    assert_eq!(record.meta.status, WorkflowStatus::Running);
}

/// `erase_instance` removes one instance's state, wake, history and wait; the rest of the
/// workflow population is untouched. Repeating it (and erasing an unknown id) is a no-op.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn erase_instance_removes_state_history_and_wait(pool: PgPool) {
    let (w, rt) = world(&pool).await;
    w.place("i-1").await;
    w.place("i-2").await;
    tick_until(&w, &rt, "both checkouts parked on their payments", |pool| {
        Box::pin(async move {
            let n: i64 =
                sqlx::query_scalar("SELECT count(*) FROM flow_sagas WHERE status = 'waiting'")
                    .fetch_one(pool)
                    .await
                    .unwrap();
            n == 2
        })
    })
    .await;

    let stuck = w
        .instances("checkout")
        .await
        .into_iter()
        .find(|r| r.state["order_id"].as_str() == Some("i-1"))
        .expect("the i-1 checkout is waiting on its payment");
    assert_eq!(stuck.meta.status, WorkflowStatus::Waiting);
    let history: i64 = instance_count(
        &pool,
        "SELECT count(*) FROM flow_history WHERE subject_id = $1",
        stuck.meta.id,
    )
    .await;
    let waits: i64 = instance_count(
        &pool,
        "SELECT count(*) FROM flow_waits WHERE instance_id = $1",
        stuck.meta.id,
    )
    .await;
    assert!(
        history >= 2 && waits == 1,
        "spawned, advanced, armed a wait"
    );

    let erased = erase_instance(&pool, stuck.meta.id).await.unwrap();
    assert_eq!(
        erased,
        InstanceErasure {
            sagas: 1,
            waits: 1,
            history: u64::try_from(history).unwrap(),
        },
        "{erased:?}"
    );
    assert_eq!(
        instance_count(
            &pool,
            "SELECT count(*) FROM flow_sagas WHERE id = $1",
            stuck.meta.id
        )
        .await,
        0
    );
    assert_eq!(
        instance_count(
            &pool,
            "SELECT count(*) FROM flow_history WHERE subject_id = $1",
            stuck.meta.id
        )
        .await,
        0
    );
    // The other checkout survives; repeating the erasure is a no-op.
    assert_eq!(scalar(&pool, "SELECT count(*) FROM flow_sagas").await, 1);
    assert_eq!(erase_instance(&pool, stuck.meta.id).await.unwrap().sagas, 0);
    assert_eq!(
        erase_instance(&pool, Uuid::new_v4()).await.unwrap(),
        InstanceErasure::default()
    );
}

/// The capture conflict's remedy (`cqrs_es_flow::is_capture_conflict` points at it) works
/// through the full-coverage erasure: delete events, hit the refusal, `erase_aggregate`, and
/// the id is writable, captured and delivered again.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_capture_conflict_remedy_works_through_erase_aggregate(pool: PgPool) {
    setup(&pool).await;
    let cqrs = Arc::new(postgres_cqrs::<Note>(pool.clone(), vec![], ()));
    cqrs.execute("gone-4", Write("born".into())).await.unwrap();
    let rt = worker(&pool);
    pump_to(&rt, &pool, 1).await;

    sqlx::query("DELETE FROM events WHERE aggregate_id = 'gone-4'")
        .execute(&pool)
        .await
        .unwrap();
    let err = cqrs
        .execute("gone-4", Write("reborn".into()))
        .await
        .unwrap_err();
    assert!(cqrs_es_flow::is_capture_conflict(&err), "{err:?}");
    assert!(!matches!(err, AggregateError::AggregateConflict));

    // The remedy: erase every flow row of the aggregate, then send again.
    let mut tx = pool.begin().await.unwrap();
    let erasure = erase_aggregate(&mut *tx, "Note", "gone-4").await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(erasure.log, 1);

    cqrs.execute("gone-4", Write("reborn".into()))
        .await
        .unwrap();
    pump_to(&rt, &pool, 2).await;
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(!info.parked);
}

/// The metadata half of an erasure: `erase_event_metadata` redacts the subject's attribution
/// out of the affected rows **in place** — the rows themselves stay, because `flow_log` is
/// the subscriptions' delivery feed and deleting one would gap the sequence and park the
/// reader. Rows carrying another subject's value, rows without the key, and everything else
/// survive; a repeat and an unknown key redact nothing.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn erase_event_metadata_removes_the_attributed_copies_only(pool: PgPool) {
    for (atype, aid, seq, metadata) in [
        ("Order", "o-1", 1i64, r#"{"actor_sub": "s-42"}"#),
        (
            "Cart",
            "c-1",
            1,
            r#"{"actor_sub": "s-42", "actor_role": "user"}"#,
        ),
        ("Order", "o-2", 1, r#"{"actor_sub": "s-other"}"#),
        ("Order", "o-3", 1, r#"{"actor_role": "user"}"#),
    ] {
        sqlx::query(
            "INSERT INTO flow_log \
             (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata) \
             VALUES ($1, $2, $3, 'Placed', '1', '{}', $4::jsonb)",
        )
        .bind(atype)
        .bind(aid)
        .bind(seq)
        .bind(metadata)
        .execute(&pool)
        .await
        .unwrap();
    }

    let redacted = postgres_es_flow::erase_event_metadata(&pool, "actor_sub", "s-42")
        .await
        .unwrap();
    assert_eq!(
        redacted, 2,
        "the subject's attributed copies, wherever they sit"
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM flow_log WHERE metadata ->> 'actor_sub' = 's-42'"
        )
        .await,
        0,
        "no attributed copy survives"
    );
    // The rows STAY — the delivery feed's sequence stays intact; only the key is gone, and
    // every other metadata key of a redacted row is preserved.
    assert_eq!(
        scalar(&pool, "SELECT count(*) FROM flow_log").await,
        4,
        "redaction removes the key, never the row"
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM flow_log \
             WHERE aggregate_id = 'c-1' AND metadata ->> 'actor_role' = 'user'"
        )
        .await,
        1,
        "a redacted row's other metadata keys survive"
    );
    assert_eq!(
        scalar(
            &pool,
            "SELECT count(*) FROM flow_log WHERE metadata ->> 'actor_sub' = 's-other'"
        )
        .await,
        1,
        "another subject's attribution survives"
    );
    assert_eq!(
        postgres_es_flow::erase_event_metadata(&pool, "actor_sub", "s-42")
            .await
            .unwrap(),
        0,
        "a repeat redacts nothing"
    );
    assert_eq!(
        postgres_es_flow::erase_event_metadata(&pool, "no_such_key", "s-42")
            .await
            .unwrap(),
        0,
        "an unknown key deletes nothing"
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn tombstone_aggregate_scrubs_in_place_without_parking_subsequent_events(pool: PgPool) {
    setup(&pool).await;
    let cqrs = postgres_cqrs::<Note>(pool.clone(), vec![], ());
    let rt = worker(&pool);

    cqrs.execute("note-tomb-1", Write("secret-1".into()))
        .await
        .unwrap();
    cqrs.execute("note-tomb-1", Write("secret-2".into()))
        .await
        .unwrap();

    // Scrub sequences 1..=2 in place (e.g. an active aggregate whose events table rows remain).
    let mut tx = pool.begin().await.unwrap();
    let scrubbed = postgres_es_flow::tombstone_aggregate(&mut *tx, "Note", "note-tomb-1", None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(scrubbed, 2);

    // Tombstoned rows hold empty payload/metadata and erased = true, keeping their sequence slots.
    let remaining: Vec<(i64, bool, serde_json::Value, serde_json::Value)> = sqlx::query_as(
        "SELECT sequence, erased, payload, metadata FROM flow_log \
         WHERE aggregate_type = 'Note' AND aggregate_id = 'note-tomb-1' \
         ORDER BY sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(remaining.len(), 2);
    for (idx, (seq, erased, payload, metadata)) in remaining.iter().enumerate() {
        assert_eq!(*seq, (idx + 1) as i64);
        assert!(*erased);
        assert_eq!(*payload, serde_json::json!({}));
        assert_eq!(*metadata, serde_json::json!({}));
    }

    // A later event (sequence 3) lands on the same stream and is delivered without parking.
    cqrs.execute("note-tomb-1", Write("after-tombstone".into()))
        .await
        .unwrap();
    pump_to(&rt, &pool, 1).await;
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(
        !info.parked,
        "tombstoned rows keep the sequence chain intact"
    );
    assert_eq!(sink_count(&pool, "sink").await, 1);
}
