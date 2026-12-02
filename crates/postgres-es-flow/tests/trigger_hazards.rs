//! The capture trigger's failure modes (review P2-3): NUL in a payload, deleting and re-creating
//! an aggregate, `TRUNCATE` of the events table.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, AggregateError};
use cqrs_es_flow::DomainEvent;
use cqrs_es_flow::Worker;
use postgres_es::postgres_cqrs;
use postgres_es_flow::CaptureOptions;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

// ---- a real postgres-es aggregate whose events carry free text -------------------------------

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

async fn sqlstate(e: &sqlx::Error) -> Option<String> {
    e.as_database_error()
        .and_then(|d| d.code())
        .map(|c| c.to_string())
}

/// Raw insert with the payload and metadata given as JSON *text* (so `\u0000` reaches Postgres
/// verbatim).
async fn insert_raw(
    pool: &PgPool,
    id: &str,
    sequence: i64,
    payload: &str,
    metadata: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('Raw', $1, $2, 'E', '1.0', $3::text::json, $4::text::json)",
    )
    .bind(id)
    .bind(sequence)
    .bind(payload)
    .bind(metadata)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn log_text(pool: &PgPool, id: &str, sequence: i64) -> (String, String) {
    sqlx::query_as(
        "SELECT payload::text, metadata::text FROM flow_log
          WHERE aggregate_id = $1 AND sequence = $2",
    )
    .bind(id)
    .bind(sequence)
    .fetch_one(pool)
    .await
    .unwrap()
}

// ---- 1. NUL in a payload ---------------------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_nul_escape_in_payload_and_metadata_commits_and_is_replaced_in_the_log(pool: PgPool) {
    setup(&pool).await;
    // Real NUL escapes (even number of preceding backslashes) in values and in a key; one literal
    // backslash-u-0-0-0-0 (JSON `\\u0000`); and `\\\u0000` (an escaped backslash, then a NUL).
    insert_raw(
        &pool,
        "n1",
        1,
        r#"{"a":"x\u0000y","b":"\u0000\u0000","\u0000k":1,"lit":"\\u0000","mix":"\\\u0000"}"#,
        r#"{"m":"\u0000","lit":"\\u0000"}"#,
    )
    .await
    .unwrap();

    let events: String =
        sqlx::query_scalar("SELECT payload::text FROM events WHERE aggregate_id = 'n1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        events.contains(r"x\u0000y"),
        "the original row is untouched: {events}"
    );

    let (payload, metadata) = log_text(&pool, "n1", 1).await;
    let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    let metadata: serde_json::Value = serde_json::from_str(&metadata).unwrap();
    assert_eq!(payload["a"], "x\u{fffd}y");
    assert_eq!(payload["b"], "\u{fffd}\u{fffd}");
    assert_eq!(payload["\u{fffd}k"], 1);
    assert_eq!(
        payload["lit"], "\\u0000",
        "an escaped backslash is not a NUL"
    );
    assert_eq!(payload["mix"], "\\\u{fffd}");
    assert_eq!(metadata["m"], "\u{fffd}");
    assert_eq!(metadata["lit"], "\\u0000");

    let rt = worker(&pool);
    pump_to(&rt, &pool, 1).await;
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_literal_backslash_sequence_is_stored_as_it_is(pool: PgPool) {
    setup(&pool).await;
    insert_raw(
        &pool,
        "l1",
        1,
        r#"{"lit":"\\u0000","two":"\\\\u0000"}"#,
        "{}",
    )
    .await
    .unwrap();
    let (payload, _) = log_text(&pool, "l1", 1).await;
    let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(payload["lit"], "\\u0000");
    assert_eq!(payload["two"], "\\\\u0000");
}

// Stock postgres-es 0.5 binds the payload as a `serde_json::Value`, which sqlx sends as binary
// jsonb: Postgres rejects a NUL there (22P05) before any trigger runs. The hazard is reached by
// writers that send json as text (raw SQL, COPY, pg_restore, other clients), as above.

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_backfill_sanitizes_nul_escapes_too(pool: PgPool) {
    create_events_table(&pool).await;
    insert_raw(
        &pool,
        "b1",
        1,
        r#"{"a":"x\u0000y","lit":"\\u0000"}"#,
        r#"{"m":"\u0000"}"#,
    )
    .await
    .unwrap();
    postgres_es_flow::install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    let (payload, metadata) = log_text(&pool, "b1", 1).await;
    let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    let metadata: serde_json::Value = serde_json::from_str(&metadata).unwrap();
    assert_eq!(payload["a"], "x\u{fffd}y");
    assert_eq!(payload["lit"], "\\u0000");
    assert_eq!(metadata["m"], "\u{fffd}");
}

/// Lone surrogate escapes are the second escape `json` stores verbatim and `jsonb` cannot
/// represent (SQLSTATE 22P02, not the 22P05 of a NUL). Before migration 2 the plain cast ran
/// outside the caught error, so the whole write rolled back - and every retry with the same
/// payload failed the same way: the aggregate was unwritable. Now the escape becomes U+FFFD in
/// the flow_log copy only, and the aggregate stays writable. // P2-3
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_lone_surrogate_escape_commits_and_is_replaced_in_the_log(pool: PgPool) {
    setup(&pool).await;
    // Lone highs and lows in values and a key; a high at the end of a string; a high followed by
    // another escape; one next to a NUL; and the escaped-backslash forms that are not escapes.
    insert_raw(
        &pool,
        "s1",
        1,
        r#"{"a":"x\ud800y","b":"\udc00","end":"z\udbff","high_esc":"\ud800\n","mix":"\ud83d\u0000","\ud800k":1,"lit":"\\ud800","two":"\\\ud800"}"#,
        r#"{"m":"\udfff"}"#,
    )
    .await
    .unwrap();

    let events: String =
        sqlx::query_scalar("SELECT payload::text FROM events WHERE aggregate_id = 's1'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(
        events.contains(r"x\ud800y"),
        "the original row is untouched: {events}"
    );

    let (payload, metadata) = log_text(&pool, "s1", 1).await;
    let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    let metadata: serde_json::Value = serde_json::from_str(&metadata).unwrap();
    assert_eq!(payload["a"], "x\u{fffd}y");
    assert_eq!(payload["b"], "\u{fffd}");
    assert_eq!(payload["end"], "z\u{fffd}");
    assert_eq!(payload["high_esc"], "\u{fffd}\n");
    assert_eq!(payload["mix"], "\u{fffd}\u{fffd}", "the NUL goes too");
    assert_eq!(payload["\u{fffd}k"], 1);
    assert_eq!(
        payload["lit"], "\\ud800",
        "an escaped backslash is not a surrogate escape"
    );
    assert_eq!(payload["two"], "\\\u{fffd}");
    assert_eq!(metadata["m"], "\u{fffd}");

    let rt = worker(&pool);
    pump_to(&rt, &pool, 1).await;
}

/// A valid surrogate pair is real text (an emoji): the rewrite must keep it exactly, in both hex
/// spellings, next to rewritten lone escapes. // P2-3
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_valid_surrogate_pair_is_kept_as_it_is(pool: PgPool) {
    setup(&pool).await;
    insert_raw(
        &pool,
        "p1",
        1,
        r#"{"lower":"\ud83d\ude00","upper":"\uD83D\uDE00","astral":"\udbff\udfff","next_to_lone":"\ud83d\ude00\ud800"}"#,
        "{}",
    )
    .await
    .unwrap();
    let (payload, _) = log_text(&pool, "p1", 1).await;
    let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(payload["lower"], "\u{1f600}");
    assert_eq!(payload["upper"], "\u{1f600}");
    assert_eq!(payload["astral"], "\u{10ffff}");
    assert_eq!(
        payload["next_to_lone"], "\u{1f600}\u{fffd}",
        "only the unpaired escape is replaced"
    );
}

/// The backfill copies existing events through the same rewrite, so a lone surrogate in
/// already-stored events does not block `install_capture`. // P2-3
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_backfill_sanitizes_surrogate_escapes_too(pool: PgPool) {
    create_events_table(&pool).await;
    insert_raw(
        &pool,
        "b2",
        1,
        r#"{"a":"x\ud800y","pair":"\ud83d\ude00","lit":"\\ud800"}"#,
        r#"{"m":"\udc00"}"#,
    )
    .await
    .unwrap();
    postgres_es_flow::install_capture(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    let (payload, metadata) = log_text(&pool, "b2", 1).await;
    let payload: serde_json::Value = serde_json::from_str(&payload).unwrap();
    let metadata: serde_json::Value = serde_json::from_str(&metadata).unwrap();
    assert_eq!(payload["a"], "x\u{fffd}y");
    assert_eq!(payload["pair"], "\u{1f600}");
    assert_eq!(payload["lit"], "\\ud800");
    assert_eq!(metadata["m"], "\u{fffd}");
}

// ---- 2. delete and re-create -----------------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn recreating_a_deleted_aggregate_without_forgetting_it_is_refused_with_flw02(pool: PgPool) {
    setup(&pool).await;
    let cqrs = postgres_cqrs::<Note>(pool.clone(), vec![], ());
    cqrs.execute("gone", Write("one".into())).await.unwrap();
    sqlx::query("DELETE FROM events WHERE aggregate_id = 'gone'")
        .execute(&pool)
        .await
        .unwrap();

    // Raw: the trigger raises the distinct SQLSTATE, not 23505.
    let err = insert_raw(&pool, "gone", 1, "{}", "{}").await;
    // (a different aggregate type, so this one must succeed: the stale row is Note/gone)
    assert!(err.is_ok());
    let err = sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('Note', 'gone', 1, 'Written', '1.0', '{}', '{}')",
    )
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(sqlstate(&err).await.as_deref(), Some("FLW02"), "{err}");
    let db = err.as_database_error().unwrap();
    // The message names the aggregate by type and sequence, never by id: the text lands
    // in logs and `flow_checkpoints.last_error`. `gone` is the
    // deleted aggregate's id and must not appear.
    assert!(!db.message().contains("gone"), "{}", db.message());
    assert!(db.message().contains("Note sequence 1"), "{}", db.message());
    assert!(
        db.message().starts_with("flow_capture_conflict:"),
        "the stable marker is at the start: {}",
        db.message()
    );

    // Through postgres-es: not the retryable optimistic-lock error, but the precise,
    // matchable capture conflict.
    let err = cqrs
        .execute("gone", Write("again".into()))
        .await
        .unwrap_err();
    assert!(
        !matches!(err, AggregateError::AggregateConflict),
        "postgres-es must not retry this: {err:?}"
    );
    assert!(err.to_string().contains("flow_log"), "{err}");
    assert!(
        cqrs_es_flow::is_capture_conflict(&err),
        "the erasure workflow can match it: {err}"
    );
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_type = 'Note'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0);
}

/// The full GDPR-erasure shape across two lifetimes of one aggregate id: write, delete the
/// events *without* forgetting the log copy (the erasure bug), re-create - refused with the
/// precise capture conflict - then apply the remedy (`flow_forget_aggregate`) and re-create
/// again: the id is writable, captured and delivered. // P2-3
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn an_erased_aggregate_id_is_writable_again_once_the_stale_copy_is_erased(pool: PgPool) {
    setup(&pool).await;
    let cqrs = Arc::new(postgres_cqrs::<Note>(pool.clone(), vec![], ()));

    // Lifetime 1.
    cqrs.execute("cust-1", Write("born".into())).await.unwrap();
    cqrs.execute("cust-1", Write("grew".into())).await.unwrap();
    let rt = worker(&pool);
    pump_to(&rt, &pool, 2).await;

    // The erasure deletes the events but misses the flow_log copy.
    sqlx::query("DELETE FROM events WHERE aggregate_id = 'cust-1'")
        .execute(&pool)
        .await
        .unwrap();

    // Lifetime 2, first attempt: the capture conflict, recognisable and not a conflict to retry.
    let err = cqrs
        .execute("cust-1", Write("reborn".into()))
        .await
        .unwrap_err();
    assert!(cqrs_es_flow::is_capture_conflict(&err), "{err:?}");
    assert!(!matches!(err, AggregateError::AggregateConflict));
    // Nothing was written.
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE aggregate_id = 'cust-1'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0);

    // The remedy the error points at: erase the stale copy.
    let forgotten: i64 = sqlx::query_scalar("SELECT flow_forget_aggregate('Note', 'cust-1')")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(forgotten, 2);

    // Lifetime 2, second attempt: writable again, captured and delivered.
    cqrs.execute("cust-1", Write("reborn".into()))
        .await
        .unwrap();
    pump_to(&rt, &pool, 3).await;
    let (payload, _) = log_text(&pool, "cust-1", 1).await;
    assert!(payload.contains("reborn"), "{payload}");
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(!info.parked);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn after_flow_forget_aggregate_the_recreated_aggregate_is_captured_and_delivered(
    pool: PgPool,
) {
    setup(&pool).await;
    let cqrs = Arc::new(postgres_cqrs::<Note>(pool.clone(), vec![], ()));
    cqrs.execute("gone", Write("one".into())).await.unwrap();
    cqrs.execute("gone", Write("two".into())).await.unwrap();
    cqrs.execute("kept", Write("k".into())).await.unwrap();
    let rt = worker(&pool);
    pump_to(&rt, &pool, 3).await;

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM events WHERE aggregate_id = 'gone'")
        .execute(&mut *tx)
        .await
        .unwrap();
    let forgotten: i64 = sqlx::query_scalar("SELECT flow_forget_aggregate('Note', 'gone')")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(forgotten, 2);
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 1, "other aggregates keep their copy");

    cqrs.execute("gone", Write("reborn".into())).await.unwrap();
    pump_to(&rt, &pool, 4).await;
    let (payload, _) = log_text(&pool, "gone", 1).await;
    assert!(payload.contains("reborn"), "{payload}");
    let info = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(!info.parked);
}

/// `latest_position` after erasure: a forgotten aggregate has no position (nothing to wait for);
/// events committed after the erasure are found again. // I10
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn latest_position_of_a_forgotten_aggregate_is_none_until_it_is_recreated(pool: PgPool) {
    use cqrs_es_flow::store::FlowStore;
    setup(&pool).await;
    let store = postgres_es_flow::PgFlowStore::new(pool.clone());
    let cqrs = Arc::new(postgres_cqrs::<Note>(pool.clone(), vec![], ()));
    cqrs.execute("gone", Write("one".into())).await.unwrap();
    cqrs.execute("kept", Write("k".into())).await.unwrap();
    assert!(
        store
            .latest_position("Note", "gone")
            .await
            .unwrap()
            .is_some()
    );

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM events WHERE aggregate_id = 'gone'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("SELECT flow_forget_aggregate('Note', 'gone')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(store.latest_position("Note", "gone").await.unwrap(), None);
    assert!(
        store
            .latest_position("Note", "kept")
            .await
            .unwrap()
            .is_some()
    );

    cqrs.execute("gone", Write("reborn".into())).await.unwrap();
    let again = store
        .latest_position("Note", "gone")
        .await
        .unwrap()
        .unwrap();
    let kept = store
        .latest_position("Note", "kept")
        .await
        .unwrap()
        .unwrap();
    assert!(again > kept, "{again:?} {kept:?}");
}

/// `latest_position` is the position of the event with the highest *sequence*, not the highest
/// log position: after an ordering violation (sequence 2 committed by a transaction whose xid is
/// older than sequence 1's), the two differ, and the token must be sequence 2's. // I10
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn latest_position_follows_the_sequence_not_the_log_order(pool: PgPool) {
    use cqrs_es_flow::LogPosition;
    use cqrs_es_flow::store::FlowStore;
    setup(&pool).await;
    let store = postgres_es_flow::PgFlowStore::new(pool.clone());
    let cqrs = postgres_cqrs::<Note>(pool.clone(), vec![], ());

    // t1 takes its xid first, sequence 1 commits in a younger transaction, then t1 writes
    // sequence 2 and commits: sequence 2 sorts before sequence 1 in the log.
    let mut t1 = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *t1)
        .await
        .unwrap();
    cqrs.execute("v", Write("first".into())).await.unwrap();
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('Note', 'v', 2, 'Written', '1.0', $1, '{}')",
    )
    .bind(serde_json::json!({ "Written": { "text": "second" } }))
    .execute(&mut *t1)
    .await
    .unwrap();
    t1.commit().await.unwrap();

    let at = |sequence: i64| {
        let pool = pool.clone();
        async move {
            let (tx, position): (String, i64) = sqlx::query_as(
                "SELECT tx::text, position FROM flow_log
                  WHERE aggregate_type = 'Note' AND aggregate_id = 'v' AND sequence = $1",
            )
            .bind(sequence)
            .fetch_one(&pool)
            .await
            .unwrap();
            LogPosition::new(tx.parse().unwrap(), position)
        }
    };
    let (first, second) = (at(1).await, at(2).await);
    assert!(
        second < first,
        "setup: no violation ({first:?}, {second:?})"
    );
    assert_eq!(
        store.latest_position("Note", "v").await.unwrap(),
        Some(second)
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn forgetting_an_unknown_aggregate_deletes_nothing(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "A", 2, None).await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT flow_forget_aggregate('Acct', 'nope')")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0);
    let n: i64 = sqlx::query_scalar("SELECT flow_forget_aggregate('Other', 'A')")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0);
}

/// The strict_order guard still raises 40001 (retryable), not FLW02.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn strict_order_still_raises_serialization_failure(pool: PgPool) {
    setup_with(&pool, CaptureOptions::default().with_strict_order(true)).await;
    // T1 takes an early xid, T2 (later xid) writes A#1 and commits, T1 then writes A#2.
    let mut t1 = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *t1)
        .await
        .unwrap();
    append(&pool, "Acct", "A", 1, None).await.unwrap();
    let err = insert_event(&mut t1, "Acct", "A", 2).await.unwrap_err();
    assert_eq!(sqlstate(&err).await.as_deref(), Some("40001"), "{err}");
}

// ---- 3. TRUNCATE -----------------------------------------------------------------------------

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn truncating_events_empties_the_log_and_a_live_subscription_keeps_working(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "A", 3, None).await.unwrap();
    append(&pool, "Acct", "B", 2, None).await.unwrap();
    let rt = worker(&pool);
    pump_to(&rt, &pool, 5).await;
    let before = rt.store().subscription("sink").await.unwrap().unwrap();

    sqlx::query("TRUNCATE events").execute(&pool).await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 0, "flow_log still holds the truncated events");

    // The same aggregate ids again, from sequence 1.
    append(&pool, "Acct", "A", 2, None).await.unwrap();
    append(&pool, "Acct", "C", 1, None).await.unwrap();
    pump_to(&rt, &pool, 8).await;
    let after = rt.store().subscription("sink").await.unwrap().unwrap();
    assert!(!after.parked);
    assert!(
        (after.position.tx, after.position.position)
            > (before.position.tx, before.position.position),
        "the checkpoint only moves forward"
    );
    let fresh: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sink WHERE id > 5 AND aggregate_id IN ('A', 'C')")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(fresh, 3);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn truncating_events_rolls_back_with_its_transaction(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "A", 2, None).await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("TRUNCATE events")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 2);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn reinstalling_keeps_one_truncate_trigger(pool: PgPool) {
    setup(&pool).await;
    for _ in 0..2 {
        postgres_es_flow::install_capture(&pool, "events", CaptureOptions::default())
            .await
            .unwrap();
    }
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_trigger
          WHERE tgrelid = 'events'::regclass AND NOT tgisinternal AND tgname = 'flow_log_truncate'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(n, 1);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn the_rust_wrapper_forgets_inside_the_callers_transaction(pool: PgPool) {
    setup(&pool).await;
    append(&pool, "Acct", "A", 2, None).await.unwrap();
    append(&pool, "Acct", "B", 1, None).await.unwrap();

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM events WHERE aggregate_id = 'A'")
        .execute(&mut *tx)
        .await
        .unwrap();
    let n = postgres_es_flow::forget_aggregate(&mut *tx, "Acct", "A")
        .await
        .unwrap();
    assert_eq!(n, 2);
    tx.rollback().await.unwrap();
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(left, 3);

    // The store method, then the id is usable again after its events are gone too.
    sqlx::query("DELETE FROM events WHERE aggregate_id = 'A'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(store(&pool).forget_aggregate("Acct", "A").await.unwrap(), 2);
    assert_eq!(store(&pool).forget_aggregate("Acct", "A").await.unwrap(), 0);
    append(&pool, "Acct", "A", 1, None).await.unwrap();
    let rt = worker(&pool);
    pump_to(&rt, &pool, 2).await;
    // The forgotten, never delivered events of A stay undelivered.
    assert_eq!(sink_count(&pool, "sink").await, 2);
}

// ---- read-your-writes needs the capture (review round 3, P2) ----------------------------------

/// A `Sent` resolves to its own write's position, not the aggregate's newest event; and with the
/// capture trigger disabled or missing, resolving fails instead of returning an older position
/// or "nothing to wait for" (before: `latest_position` answered `Some(older)` / `None`, and
/// `ask_after` ran the handler at once on stale data).
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_token_is_the_writes_own_and_needs_an_enabled_capture_trigger(pool: PgPool) {
    use cqrs_es_flow::store::FlowStore;
    use cqrs_es_flow::{Consistency, FlowError, Handle, WRITE_ID_KEY};
    setup(&pool).await;
    let store = Arc::new(postgres_es_flow::PgFlowStore::new(pool.clone()));
    let handle = Handle::new(Arc::new(postgres_cqrs::<Note>(pool.clone(), vec![], ())));
    let consistency = Consistency::new(store.clone());
    let own = |write: uuid::Uuid| {
        let pool = pool.clone();
        async move {
            let (tx, position): (String, i64) = sqlx::query_as(
                "SELECT tx::text, position FROM flow_log
                  WHERE metadata ->> $1 = $2 ORDER BY sequence DESC LIMIT 1",
            )
            .bind(WRITE_ID_KEY)
            .bind(write.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
            cqrs_es_flow::LogPosition::new(tx.parse().unwrap(), position)
        }
    };

    let first = handle.send_to("n", Write("one".into())).await.unwrap();
    let second = handle.send_to("n", Write("two".into())).await.unwrap();
    let t1 = consistency.token(&first).await.unwrap().unwrap();
    let t2 = consistency.token(&second).await.unwrap().unwrap();
    assert_eq!(
        t1.position(),
        own(first.write_id.unwrap()).await,
        "the first write's own"
    );
    assert_eq!(t2.position(), own(second.write_id.unwrap()).await);
    assert!(
        t1 < t2,
        "a later command does not move the first write's token"
    );

    for disable in [
        "ALTER TABLE events DISABLE TRIGGER flow_log_capture",
        "DROP TRIGGER flow_log_capture ON events",
    ] {
        sqlx::query(disable).execute(&pool).await.unwrap();
        let third = handle.send_to("n", Write("three".into())).await.unwrap();
        let err = consistency.token(&third).await.unwrap_err();
        assert!(
            matches!(&err, FlowError::Invalid(m) if m.contains("capture is disabled or missing on events")),
            "{disable}: {err:?}"
        );
        assert!(
            store.latest_position("Note", "n").await.is_err(),
            "{disable}: latest_position would be the second write's, older than the third"
        );
        // An aggregate with no events anywhere really has nothing to wait for.
        assert_eq!(consistency.token_for("Note", "never").await.unwrap(), None);
        // Put the trigger back for the next round (and forget the uncaptured events' copy: none).
        sqlx::query("DELETE FROM events WHERE payload::text LIKE '%three%'")
            .execute(&pool)
            .await
            .unwrap();
        postgres_es_flow::install_capture(&pool, "events", CaptureOptions::default())
            .await
            .unwrap();
    }
    let fourth = handle.send_to("n", Write("four".into())).await.unwrap();
    assert!(consistency.token(&fourth).await.unwrap().is_some());
}

/// Review round 4, P2: capture is checked on the table that holds the command's events, not
/// anywhere. Before, with capture disabled on that table and enabled on another one, the
/// committed write resolved to `None` and `ask_after` skipped the wait. A command that emitted
/// no events still resolves to `None`.
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn capture_is_checked_on_the_table_that_holds_the_write(pool: PgPool) {
    use cqrs_es_flow::{Consistency, Executed, FlowError, Sent, WRITE_ID_KEY};
    setup(&pool).await;
    sqlx::query(&EVENTS_DDL.replace("CREATE TABLE events", "CREATE TABLE events_b"))
        .execute(&pool)
        .await
        .unwrap();
    postgres_es_flow::install_capture(&pool, "events_b", CaptureOptions::default())
        .await
        .unwrap();
    sqlx::query("ALTER TABLE events DISABLE TRIGGER flow_log_capture")
        .execute(&pool)
        .await
        .unwrap();
    let consistency = Consistency::new(Arc::new(postgres_es_flow::PgFlowStore::new(pool.clone())));
    let write = uuid::Uuid::new_v4();
    sqlx::query(
        "INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata)
         VALUES ('Note', 'n', 1, 'Written', '1.0', '{}', json_build_object($1::text, $2::text))",
    )
    .bind(WRITE_ID_KEY)
    .bind(write.to_string())
    .execute(&pool)
    .await
    .unwrap();
    let sent = Sent::new("Note", "n", Executed::Applied).with_write_id(write);
    let err = consistency.token(&sent).await.unwrap_err();
    assert!(
        matches!(&err, FlowError::Invalid(m) if m.contains("they are in events;") && m.contains(&write.to_string())),
        "{err:?}"
    );
    let eventless = Sent::new("Note", "n", Executed::Applied).with_write_id(uuid::Uuid::new_v4());
    assert_eq!(
        consistency.token(&eventless).await.unwrap(),
        None,
        "no events: nothing to wait for"
    );
    // The aggregate lookup sees it too (`events` has sequence 1, flow_log none).
    assert!(consistency.token_for("Note", "n").await.is_err());
}
