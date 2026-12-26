use super::*;
use common::snapshot_fixture::{CounterCommand, DeterministicCounter};
use cqrs_es_flow::{Executed, Handle};
use postgres_es::postgres_cqrs;
use postgres_es_flow::reads::{LineageToken, Receipt, advance_generation, current_generation};
use std::sync::Arc;
use uuid::Uuid;

fn handle(pool: &PgPool) -> Handle<DeterministicCounter> {
    Handle::new(Arc::new(postgres_cqrs(pool.clone(), vec![], ())))
}

fn increment() -> CounterCommand {
    CounterCommand::IncrementMany { deltas: vec![1] }
}

async fn publish(control: &PgPool, generation: Option<Uuid>) {
    sqlx::query("UPDATE flow_read_authority SET generation=$1")
        .bind(generation)
        .execute(control)
        .await
        .unwrap();
}

async fn provision(control: &PgPool, data: &PgPool) -> Uuid {
    execute(control,"CREATE TABLE flow_read_authority(singleton boolean PRIMARY KEY CHECK(singleton), generation uuid);
    INSERT INTO flow_read_authority VALUES(true,NULL)").await;
    let generation = current_generation(data).await.unwrap();
    publish(control, Some(generation)).await;
    generation
}

struct MustNotRun;
impl PgRead for MustNotRun {
    type Output = ();
    fn sources(&self) -> Sources {
        Counts.sources()
    }
    async fn read(self, _: &mut PgConnection) -> Result<(), sqlx::Error> {
        unreachable!("an unproven receipt reached the handler")
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn composite_proves_every_write_and_checks_all_sources(pool: PgPool) {
    setup(&pool).await;
    provision(&pool, &pool).await;
    let router = PgReadRouter::fenced(pool.clone(), pool.clone())
        .await
        .unwrap();
    let h = handle(&pool);
    let first = router
        .send(&h, "first", increment(), Uuid::new_v4())
        .await
        .unwrap();
    let token = router.token(&first).await.unwrap().unwrap();
    project(&pool, false).await;
    project(&pool, true).await;
    let second = router
        .send(&h, "second", increment(), Uuid::new_v4())
        .await
        .unwrap();
    let zero = router
        .send(&h, "empty", CounterCommand::NoOp, Uuid::new_v4())
        .await
        .unwrap();
    let targets = [
        Receipt::Issued(&second),
        Receipt::Token(token),
        Receipt::Issued(&zero),
    ];
    assert!(matches!(
        router.ask_receipts(MustNotRun, &[], None, LIMIT).await,
        Err(ReadError::Unproven)
    ));
    assert!(matches!(
        router.ask_receipts(MustNotRun, &targets, None, SHORT).await,
        Err(ReadError::Timeout)
    ));
    execute(
        &pool,
        "UPDATE flow_checkpoints SET parked=true WHERE name='solo'",
    )
    .await;
    assert!(matches!(
        router.ask_receipts(MustNotRun, &targets, None, LIMIT).await,
        Err(ReadError::ParkedSource("solo"))
    ));
    assert_eq!(
        router
            .ask_receipt(Counts, Receipt::Token(token), None, LIMIT)
            .await
            .unwrap(),
        (false, 1, 1)
    );
    execute(
        &pool,
        "UPDATE flow_checkpoints SET parked=false WHERE name='solo'",
    )
    .await;
    project(&pool, false).await;
    project(&pool, true).await;
    assert_eq!(
        router
            .ask_receipts(Counts, &targets, None, LIMIT)
            .await
            .unwrap(),
        (false, 2, 2)
    );
    execute(&pool, "DELETE FROM flow_log WHERE aggregate_id='first'").await;
    assert!(matches!(
        router.ask_receipts(MustNotRun, &targets, None, LIMIT).await,
        Err(ReadError::Unproven)
    ));
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn receipts_reject_partial_capture_even_after_a_later_write(pool: PgPool) {
    use cqrs_es_flow::Consistency;
    setup(&pool).await;
    provision(&pool, &pool).await;
    let router = PgReadRouter::fenced(pool.clone(), pool.clone())
        .await
        .unwrap();
    let h = handle(&pool);
    let consistency = Consistency::new(Arc::new(PgFlowStore::new(pool.clone())));
    for missing in [1, 2] {
        let id = format!("partial-{missing}");
        let command = Uuid::new_v4();
        let pair = || CounterCommand::IncrementMany { deltas: vec![1, 2] };
        let sent = h.send_to_with_id(&id, pair(), command).await.unwrap();
        sqlx::query("DELETE FROM flow_log WHERE aggregate_id=$1 AND sequence=$2")
            .bind(&id)
            .bind(missing)
            .execute(&pool)
            .await
            .unwrap();
        assert!(consistency.token(&sent).await.is_err());
        router
            .send(&h, &id, increment(), Uuid::new_v4())
            .await
            .unwrap();
        assert!(router.send(&h, &id, pair(), command).await.is_err());
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn receipts_restore_and_revocation(pool: PgPool) {
    setup(&pool).await;
    // Local fixture only. A real authority must be independent of data recovery.
    let first = provision(&pool, &pool).await;
    let router = PgReadRouter::fenced(pool.clone(), pool.clone())
        .await
        .unwrap();
    let h = handle(&pool);
    let id = Uuid::new_v4();
    let issued = router
        .send(
            &h,
            "a",
            CounterCommand::IncrementMany { deltas: vec![1, 2] },
            id,
        )
        .await
        .unwrap();
    let token = router.token(&issued).await.unwrap().unwrap();
    assert_eq!(token.local().position().position, 2);
    let duplicate = router.send(&h, "a", increment(), id).await.unwrap();
    assert_eq!(duplicate.local().executed, Executed::Duplicate);
    assert_eq!(router.token(&duplicate).await.unwrap(), Some(token));
    let zero = router
        .send(&h, "a", CounterCommand::NoOp, Uuid::new_v4())
        .await
        .unwrap();
    assert!(router.token(&zero).await.unwrap().is_none());
    assert_eq!(
        router
            .ask_receipt(Counts, Receipt::Issued(&zero), None, LIMIT)
            .await
            .unwrap(),
        (false, 0, 0)
    );
    assert_eq!(
        serde_json::from_str::<LineageToken>(&serde_json::to_string(&token).unwrap()).unwrap(),
        token
    );
    for bad in [
        token.local().to_string(),
        token.to_string().replace("r1:", "r2:"),
        format!("{token}:more"),
    ] {
        assert!(bad.parse::<LineageToken>().is_err());
    }
    assert!(matches!(
        router
            .ask_replica_after(MustNotRun, token.local(), FALLBACK, LIMIT)
            .await,
        Err(ReadError::Unproven)
    ));
    execute(&pool, "ALTER TABLE events DISABLE TRIGGER flow_log_capture").await;
    assert!(
        router
            .send(&h, "uncaptured", increment(), Uuid::new_v4())
            .await
            .is_err()
    );
    execute(&pool, "ALTER TABLE events ENABLE TRIGGER flow_log_capture").await;
    // Keep the sources registered but behind while authority is revoked.
    execute(
        &pool,
        "INSERT INTO flow_checkpoints (name) VALUES ('gate'), ('solo')",
    )
    .await;
    let revoke = async {
        tokio::time::sleep(SHORT).await;
        publish(&pool, None).await;
    };
    let (result, ()) = tokio::join!(
        router.ask_receipt(MustNotRun, Receipt::Token(token), None, LIMIT),
        revoke
    );
    assert!(matches!(result, Err(ReadError::Retired)));
    assert!(
        router
            .send(&h, "a", increment(), Uuid::new_v4())
            .await
            .is_err()
    );
    postgres_es_flow::rebase_after_logical_restore(&pool)
        .await
        .unwrap();
    let restored = current_generation(&pool).await.unwrap();
    assert_ne!(first, restored);
    publish(&pool, Some(restored)).await;
    let fresh = PgReadRouter::fenced(pool.clone(), pool.clone())
        .await
        .unwrap();
    for target in [
        Receipt::Token(token),
        Receipt::Issued(&issued),
        Receipt::Issued(&zero),
    ] {
        assert!(matches!(
            fresh
                .ask_receipt(MustNotRun, target, Some(FALLBACK), LIMIT)
                .await,
            Err(ReadError::Unproven)
        ));
    }
}

pub(super) async fn promote(primary: &PgPool, admin: &PgPool, replica: &PgPool) {
    let control = PgPool::connect(&std::env::var("FLOW_TEST_CONTROL").unwrap())
        .await
        .unwrap();
    let first = provision(&control, primary).await;
    execute(primary, "GRANT SELECT ON flow_read_generations TO reader").await;
    let old = PgReadRouter::fenced(primary.clone(), control.clone())
        .await
        .unwrap()
        .with_replica(replica.clone())
        .await
        .unwrap();
    let h = handle(primary);
    let kept = old
        .send(&h, "counter", increment(), Uuid::new_v4())
        .await
        .unwrap();
    let good = old.token(&kept).await.unwrap().unwrap();
    project(primary, false).await;
    project(primary, true).await;
    catch_up(primary, admin).await;
    assert_eq!(
        old.ask_receipt(Counts, Receipt::Issued(&kept), Some(Fallback::Never), LIMIT)
            .await
            .unwrap(),
        (true, 4, 4)
    );

    // Pausing replay alone would still allow promotion to drain received WAL.
    execute(admin, "ALTER SYSTEM SET primary_conninfo = ''").await;
    execute(admin, "SELECT pg_reload_conf()").await;
    common::eventually("WAL disconnected", LIMIT, || async {
        sqlx::query_scalar("SELECT NOT EXISTS(SELECT FROM pg_stat_wal_receiver)")
            .fetch_one(admin)
            .await
            .unwrap()
    })
    .await;
    let lost = old
        .send(&h, "counter", increment(), Uuid::new_v4())
        .await
        .unwrap();
    let bad = old.token(&lost).await.unwrap().unwrap();
    project(primary, false).await;
    project(primary, true).await;
    assert_eq!(
        old.ask_receipt(Counts, Receipt::Token(bad), Some(FALLBACK), LIMIT)
            .await
            .unwrap(),
        (false, 5, 5)
    );
    let stale = PgReadRouter::fenced(primary.clone(), control.clone())
        .await
        .unwrap();
    let start = Instant::now();
    publish(&control, None).await;
    assert!(matches!(
        old.ask_relaxed(MustNotRun, FALLBACK, LIMIT).await,
        Err(ReadError::Retired)
    ));
    execute(admin, "SELECT pg_promote(true,10)").await;
    let next = advance_generation(admin, first).await.unwrap();
    assert!(advance_generation(admin, first).await.is_err());
    publish(&control, Some(next)).await;
    let live = PgReadRouter::fenced(admin.clone(), control.clone())
        .await
        .unwrap();
    let recovery = start.elapsed();
    assert!(matches!(
        stale.ask(MustNotRun, LIMIT).await,
        Err(ReadError::Retired)
    ));
    assert!(matches!(
        PgReadRouter::fenced(primary.clone(), control).await,
        Err(ReadError::Retired)
    ));
    assert_eq!(live.token(&kept).await.unwrap(), Some(good));
    assert!(matches!(live.token(&lost).await, Err(ReadError::Unproven)));
    assert_eq!(
        live.ask_receipt(Counts, Receipt::Issued(&kept), None, LIMIT)
            .await
            .unwrap(),
        (false, 4, 4)
    );
    let started = Instant::now();
    assert_eq!(
        live.ask_receipt(Counts, Receipt::Token(good), Some(FALLBACK), LIMIT)
            .await
            .unwrap(),
        (false, 4, 4)
    );
    println!(
        "promotion recovery_us={} lost_acknowledged_writes=1 surviving_query_us={}",
        recovery.as_micros(),
        started.elapsed().as_micros()
    );

    let replacement = live
        .send(&handle(admin), "counter", increment(), Uuid::new_v4())
        .await
        .unwrap();
    // Force exact numeric reuse independent of sequence cache and xid allocation.
    let pos = bad.local().position();
    sqlx::query(
        "UPDATE flow_log SET tx=$1::text::xid8, position=$2 WHERE metadata->>'flow.write_id'=$3",
    )
    .bind(pos.tx.to_string())
    .bind(pos.position)
    .bind(replacement.local().write_id.unwrap().to_string())
    .execute(admin)
    .await
    .unwrap();
    let other = live.token(&replacement).await.unwrap().unwrap();
    assert_eq!(bad.local(), other.local());
    project(admin, false).await;
    project(admin, true).await;
    assert_eq!(
        live.ask_receipt(Counts, Receipt::Token(other), None, LIMIT)
            .await
            .unwrap(),
        (false, 5, 5)
    );
    for target in [Receipt::Token(bad), Receipt::Issued(&lost)] {
        assert!(matches!(
            live.ask_receipt(MustNotRun, target, Some(FALLBACK), LIMIT)
                .await,
            Err(ReadError::Unproven)
        ));
    }
}
