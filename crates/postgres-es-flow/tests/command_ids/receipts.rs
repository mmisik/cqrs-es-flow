//! Resolve only against the issuing history, including when there is no event.
use super::*;
use common::snapshot_fixture::{CounterCommand, DeterministicCounter};
use cqrs_es_flow::Handle;
use postgres_es_flow::reads::{advance_generation, current_generation};

fn counter(app: &App) -> Handle<DeterministicCounter> {
    Handle::new(Arc::new(postgres_cqrs(app.pool.clone(), vec![], ())))
}

fn pair() -> CounterCommand {
    CounterCommand::IncrementMany { deltas: vec![2, 3] }
}

async fn missing_capture(route: &Routed<'_, App>) {
    let pool = &route.app.pool;
    // Lose only the final capture of a committed pair.
    sqlx::raw_sql(
        "CREATE FUNCTION lose_tail() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            DELETE FROM flow_log WHERE aggregate_type=NEW.aggregate_type
                AND aggregate_id=NEW.aggregate_id AND sequence=2;
            RETURN NULL;
         END $$;
         CREATE TRIGGER z_lose_tail AFTER INSERT ON events FOR EACH ROW
             WHEN (NEW.sequence=2) EXECUTE FUNCTION lose_tail()",
    )
    .execute(pool)
    .await
    .unwrap();
    let command = Uuid::new_v4();
    assert!(route.send(counter, pair(), command).await.is_err());
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM events WHERE aggregate_id=$1),
                (SELECT count(*) FROM flow_log WHERE aggregate_id=$1)",
    )
    .bind(&route.id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(counts, (2, 1));
    assert!(route.send(counter, pair(), command).await.is_err());
    // A later intact head must not hide the original command's missing event.
    route.send(counter, pair(), Uuid::new_v4()).await.unwrap();
    assert!(route.send(counter, pair(), command).await.is_err());

    sqlx::query("ALTER TABLE events DISABLE TRIGGER flow_log_capture")
        .execute(pool)
        .await
        .unwrap();
    assert!(route.send(counter, pair(), Uuid::new_v4()).await.is_err());
    sqlx::query("ALTER TABLE events ENABLE TRIGGER flow_log_capture")
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "tests/topology/shards.py --receipts uses disposable primaries"]
async fn scope() {
    let stores = stores("prepare").await;
    let router = manifest().connect(stores.clone(), build).await.unwrap();
    let north = router.group(4, "north", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    let (a, b) = (&north.app.pool, &south.app.pool);
    let command = Uuid::new_v4();
    let first = north.send(counter, pair(), command).await.unwrap();
    assert_eq!(first.shard(), "A");
    assert_eq!(first.owner(), &Owner::Group("north".into()));
    assert_eq!(first.generation(), 7);
    assert_eq!(first.history(), current_generation(a).await.unwrap());
    assert_eq!(first.local().executed, Executed::Applied);
    assert_eq!(first.local().aggregate_type, DeterministicCounter::TYPE);
    assert_eq!(first.local().aggregate_id, north.id);

    let empty = north
        .send(counter, CounterCommand::NoOp, Uuid::new_v4())
        .await
        .unwrap();
    let later = north.send(counter, pair(), Uuid::new_v4()).await.unwrap();
    let duplicate = north.send(counter, pair(), command).await.unwrap();
    assert_eq!(duplicate.local().executed, Executed::Duplicate);
    assert_ne!(duplicate.local().write_id, first.local().write_id);
    let token = router.token(&first).await.unwrap().unwrap();
    let (pos, write): (String, String) = sqlx::query_as(
        "SELECT tx::text||'.'||position::text,metadata->>'flow.write_id'
           FROM flow_log WHERE aggregate_id=$1 AND sequence=2",
    )
    .bind(&north.id)
    .fetch_one(a)
    .await
    .unwrap();
    assert_eq!(token.local().to_string(), pos);
    assert_eq!(first.local().write_id.unwrap().to_string(), write);
    let head = router.token(&later).await.unwrap().unwrap();
    assert!(token.local() < head.local());
    assert_eq!(router.token(&duplicate).await.unwrap(), Some(head));
    assert!(router.token(&empty).await.unwrap().is_none());

    let mut swapped = router.group(4, "north", 7, "42").unwrap();
    swapped.id = "gwest/7/42".to_owned();
    assert!(
        swapped
            .send(counter, CounterCommand::NoOp, command)
            .await
            .is_err()
    );
    swapped.id = north.id.clone();
    swapped.app = south.app;
    assert!(
        swapped
            .send(counter, CounterCommand::NoOp, command)
            .await
            .is_err()
    );

    let other = south
        .send(counter, CounterCommand::NoOp, command)
        .await
        .unwrap();
    let retired = router.group(4, "west", 7, "42").unwrap();
    let noop = retired
        .send(counter, CounterCommand::NoOp, command)
        .await
        .unwrap();
    sqlx::query("UPDATE flow_owners SET generation=8 WHERE owner='gwest'")
        .execute(a)
        .await
        .unwrap();
    assert!(router.token(&noop).await.is_err());
    assert!(
        retired
            .send(counter, CounterCommand::NoOp, command)
            .await
            .is_err()
    );
    assert!(router.token(&empty).await.unwrap().is_none());
    sqlx::query("UPDATE flow_owners SET generation=7 WHERE owner='gwest'")
        .execute(a)
        .await
        .unwrap();

    advance_generation(a, first.history()).await.unwrap();
    let next = manifest().connect(stores, build).await.unwrap();
    for r in [&router, &next] {
        assert!(r.token(&first).await.is_err());
        assert!(r.token(&empty).await.is_err());
        assert!(r.token(&other).await.unwrap().is_none());
    }
    assert!(next.validate(&token).is_err());
    assert!(
        north
            .send(counter, CounterCommand::NoOp, command)
            .await
            .is_err()
    );
    let fresh = next.group(4, "north", 7, "42").unwrap();
    let pending = fresh
        .send(counter, CounterCommand::NoOp, command)
        .await
        .unwrap();
    a.close().await;
    assert!(next.token(&pending).await.is_err());
    assert!(next.token(&other).await.unwrap().is_none());
    assert!(!b.is_closed());
    missing_capture(&router.group(4, "south", 7, "missing").unwrap()).await;
}
