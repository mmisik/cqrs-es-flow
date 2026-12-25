use super::*;
use cqrs_es_flow::store::{FailureOutcome, SubscriptionFailure};
use postgres_es_flow::ProjectionSnapshot;

// Physical subscriptions never change their definition. Generation one
// intentionally excluded Counted. Later generations must replay it.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
struct Generation<const N: i64>(Tally);

impl<const N: i64> View<Counter> for Generation<N> {
    fn update(&mut self, e: &EventEnvelope<Counter>) {
        self.0.update(e);
    }
}

const OLD_BINARY: bool = option_env!("FLOW_OLD_PROJECTION_FIXTURE").is_some();

impl<const N: i64> ProjectedView<Counter> for Generation<N> {
    const SUBSCRIPTION: &'static str = match N {
        1 => "totals_v1",
        2 => "totals_v2",
        _ => "totals_v3",
    };
    const REVISION: i64 = if N == 1 || (OLD_BINARY && N == 3) {
        1
    } else {
        2
    };

    fn event_types() -> Option<Vec<String>> {
        (N == 1 || (OLD_BINARY && N == 2)).then(|| vec!["Other".into()])
    }

    fn view_id(e: &EventEnvelope<Counter>) -> Option<String> {
        if OLD_BINARY && N == 3 {
            None
        } else {
            Some(e.aggregate_id.clone())
        }
    }
}

async fn register<const N: i64>(
    pool: &PgPool,
) -> Result<PgViewHandler<Counter, Generation<N>>, cqrs_es_flow::FlowError> {
    PgViewHandler::new(Generation::<N>::SUBSCRIPTION)?
        .register_partitions(
            pool,
            match N {
                1 => 1,
                2 => 4,
                _ => 3,
            },
            N,
        )
        .await
}

async fn drain<const N: i64>(pool: &PgPool) {
    let rt = Worker::builder(store(pool))
        .typed_event_handler::<Counter, _>(register::<N>(pool).await.unwrap())
        .build()
        .unwrap();
    rt.run_once().await.unwrap();
}

async fn snapshot(pool: &PgPool, through: LogPosition) -> ProjectionSnapshot {
    store(pool)
        .projection_snapshot("totals", through)
        .await
        .unwrap()
        .unwrap()
}

fn failure() -> SubscriptionFailure<'static> {
    SubscriptionFailure::new("late", Utc::now(), RetryPolicy::default()).with_park_now(true)
}

async fn stale_failure<const N: i64>(pool: &PgPool) {
    let view = register::<N>(pool).await.unwrap();
    let db = store(pool);
    let name = Generation::<N>::SUBSCRIPTION;
    let route = view.projection_routing().unwrap();
    let at = if N == 1 {
        db.subscription(name).await.unwrap().unwrap()
    } else {
        db.partition_status(name, N, 0).await.unwrap()
    }
    .position;
    for field in 0..4 {
        let mut stale = route.clone();
        match field {
            0 => stale.event_types.push("Changed".into()),
            1 => stale.revision += 1,
            2 => stale.destination = "tally_view".into(),
            _ => stale.generation += 1,
        }
        let claim = if N == 1 {
            db.begin_projection(name, Utc::now(), &stale).await
        } else {
            db.begin_partition(name, Utc::now(), &stale, 0).await
        };
        assert!(claim.is_err());
        assert_eq!(
            db.record_projection_failure(name, &stale, 0, at, failure())
                .await
                .unwrap(),
            FailureOutcome::Stale
        );
    }
    assert_eq!(
        db.record_subscription_failure(name, at, failure())
            .await
            .unwrap(),
        FailureOutcome::Stale
    );
    assert!(!db.subscription(name).await.unwrap().unwrap().parked);
}

async fn switch<const N: i64>(pool: &PgPool, head: LogPosition) {
    let view = register::<N>(pool).await.unwrap();
    // Abort after deactivating the previous generation but before commit.
    sqlx::raw_sql(
        "CREATE FUNCTION interrupt_switch() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected interruption'; END $$;
        CREATE TRIGGER interrupt_switch BEFORE INSERT ON flow_projection_generations
        FOR EACH ROW EXECUTE FUNCTION interrupt_switch()",
    )
    .execute(pool)
    .await
    .unwrap();
    let err = view
        .publish_generation(pool, "totals", N - 1, head)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("injected interruption"), "{err}");
    sqlx::raw_sql(
        "DROP TRIGGER interrupt_switch ON flow_projection_generations;
        DROP FUNCTION interrupt_switch()",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut before = snapshot(pool, head).await;
    assert_eq!(before.generation(), N - 1);
    assert_eq!(before.epoch(), N - 1);
    // Leave an event writer open during publication.
    let mut writer = pool.begin().await.unwrap();
    common::insert_event(&mut writer, "Other", "concurrent", N - 1)
        .await
        .unwrap();
    assert_eq!(
        view.publish_generation(pool, "totals", N - 1, head)
            .await
            .unwrap(),
        N
    );
    writer.commit().await.unwrap();
    assert!(
        view.publish_generation(pool, "totals", N - 1, head)
            .await
            .is_err()
    );
    let mut after = snapshot(pool, head).await;
    assert_eq!(
        (after.generation(), after.epoch(), after.revision()),
        (N, N, 2)
    );
    let expected = row(pool, "a").await;
    assert_eq!(after.load("a").await.unwrap(), expected);
    assert_eq!(
        before.load("a").await.unwrap(),
        if N == 2 { None } else { expected }
    );
}

async fn rebuild(pool: &PgPool) {
    for name in ["totals_v1", "totals_v2", "totals_v3"] {
        sqlx::query(&view_ddl(name, "jsonb"))
            .execute(pool)
            .await
            .unwrap();
    }
    let db = store(pool);
    let commands = cqrs(pool);
    let old = register::<1>(pool).await.unwrap();
    assert!(
        PgViewHandler::<Counter, Generation<2>>::new("public.totals_v1")
            .unwrap()
            .register_partitions(pool, 4, 2)
            .await
            .is_err()
    );
    let four = register::<2>(pool).await.unwrap();
    let three = register::<3>(pool).await.unwrap();
    add(&commands, "a", 1).await;
    horizon(pool).await;
    let first = db.committed_head().await.unwrap().unwrap();
    drain::<1>(pool).await;
    old.publish_generation(pool, "totals", 0, first)
        .await
        .unwrap();
    stale_failure::<1>(pool).await;
    assert!(
        four.publish_generation(pool, "totals", 1, first)
            .await
            .is_err()
    );
    drain::<2>(pool).await;
    let serial = worker(pool, handler());
    serial.run_once().await.unwrap();
    switch::<2>(pool, first).await;
    stale_failure::<2>(pool).await;
    add(&commands, "a", 2).await;
    horizon(pool).await;
    let second = db.committed_head().await.unwrap().unwrap();
    // A restarted old worker can only update its own physical state.
    drain::<1>(pool).await;
    assert!(
        db.projection_snapshot("totals", second)
            .await
            .unwrap()
            .is_none()
    );
    drain::<2>(pool).await;
    drain::<3>(pool).await;
    serial.run_once().await.unwrap();
    switch::<3>(pool, second).await;
    add(&commands, "a", 3).await;
    horizon(pool).await;
    let third = db.committed_head().await.unwrap().unwrap();
    let slow = (postgres_es_flow::partition_v1(Counter::TYPE, "a", 3).unwrap() + 1) % 3;
    let mut held = pool.begin().await.unwrap();
    sqlx::query("SELECT name FROM flow_checkpoints WHERE projection_name='totals_v3' AND partition_id=$1 FOR UPDATE")
        .bind(slow).fetch_one(&mut *held).await.unwrap();
    drain::<3>(pool).await;
    held.rollback().await.unwrap();
    assert_eq!(
        db.subscription("totals_v3")
            .await
            .unwrap()
            .unwrap()
            .position,
        second
    );
    assert_eq!(
        snapshot(pool, second)
            .await
            .load("a")
            .await
            .unwrap()
            .unwrap()
            .0,
        3
    );
    // Even an obsolete requested cut cannot roll back a faster partition.
    assert!(
        four.publish_generation(pool, "totals", 3, first)
            .await
            .is_err()
    );
    drain::<3>(pool).await;
    drain::<2>(pool).await;
    let (a, b) = tokio::join!(
        four.publish_generation(pool, "totals", 3, third),
        four.publish_generation(pool, "totals", 3, third)
    );
    assert!(matches!((a, b), (Ok(4), Err(_)) | (Err(_), Ok(4))));
    assert!(
        three
            .publish_generation(pool, "totals", 2, third)
            .await
            .is_err()
    );
    assert_eq!(
        three
            .publish_generation(pool, "totals", 4, third)
            .await
            .unwrap(),
        5
    );
    serial.run_once().await.unwrap();
    assert_eq!(
        snapshot(pool, third).await.load("a").await.unwrap(),
        row(pool, "a").await
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn switch_under_writes_and_rollback(pool: PgPool) {
    let _fixture = setup(&pool, "jsonb").await;
    rebuild(&pool).await;
}

async fn incompatible<const N: i64>(db: &PgFlowStore, pool: &PgPool, count: i32) {
    use cqrs_es_flow::store::ProjectionRouting;
    assert!(matches!(
        register::<N>(pool).await,
        Err(cqrs_es_flow::FlowError::Invalid(_))
    ));
    let name = Generation::<N>::SUBSCRIPTION;
    let route = ProjectionRouting {
        count,
        generation: N,
        version: 1,
        source: Counter::TYPE.into(),
        destination: name.into(),
        event_types: Generation::<N>::event_types().unwrap_or_default(),
        revision: Generation::<N>::REVISION,
    };
    let at = db.partition_status(name, N, 0).await.unwrap().position;
    assert!(
        db.begin_partition(name, Utc::now(), &route, 0)
            .await
            .is_err()
    );
    assert_eq!(
        db.record_projection_failure(name, &route, 0, at, failure())
            .await
            .unwrap(),
        FailureOutcome::Stale
    );
    let after = db.partition_status(name, N, 0).await.unwrap();
    assert!(!after.parked && after.attempts == 0 && after.position == at);
}

// The driver compiles the previous application definitions separately.
// The library and the schema must support definition checks in both builds.
#[tokio::test]
#[ignore = "tests/topology/generations.py runs two worker builds and a logical restore"]
#[allow(clippy::print_stdout)]
async fn rollout() {
    let pool = PgPool::connect(&std::env::var("FLOW_GENERATION_URL").unwrap())
        .await
        .unwrap();
    let db = store(&pool);
    let phase = std::env::var("FLOW_GENERATION_PHASE").unwrap();
    assert_eq!(OLD_BINARY, phase == "old");
    match phase.as_str() {
        "seed" => {
            postgres_es_flow::migrate(&pool).await.unwrap();
            let _fixture = setup(&pool, "jsonb").await;
            rebuild(&pool).await;
        }
        "old" => {
            let rt = Worker::builder(db.clone())
                .typed_event_handler::<Counter, _>(register::<1>(&pool).await.unwrap())
                .build()
                .unwrap();
            rt.run_once().await.unwrap();
            // The filter changes alone on v2, the mapping and revision on v3.
            for round in 0..2 {
                incompatible::<2>(&db, &pool, 4).await;
                incompatible::<3>(&db, &pool, 3).await;
                if round == 0 {
                    println!("OLD_WORKER_READY");
                    // Keep the runtime polling SQLx rollbacks while the peer writes.
                    let line = tokio::task::spawn_blocking(|| {
                        let mut line = String::new();
                        std::io::stdin().read_line(&mut line).unwrap();
                        line
                    })
                    .await
                    .unwrap();
                    assert_eq!(line.trim(), "resume");
                }
                rt.run_once().await.unwrap();
            }
        }
        phase @ ("new" | "restore") => {
            let n = if phase == "restore" {
                assert!(
                    db.projection_snapshot("totals", LogPosition::START)
                        .await
                        .is_err()
                );
                let original: uuid::Uuid = sqlx::query_scalar(
                    "SELECT generation FROM flow_read_generations WHERE ordinal=1",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                assert!(
                    postgres_es_flow::reads::current_generation(&pool)
                        .await
                        .is_err()
                );
                let report = postgres_es_flow::rebase_after_logical_restore(&pool)
                    .await
                    .unwrap();
                assert!(report.rows > 0 && report.checkpoints >= 10);
                assert_ne!(
                    original,
                    postgres_es_flow::reads::current_generation(&pool)
                        .await
                        .unwrap()
                );
                postgres_es_flow::verify(&pool, "events", CaptureOptions::default())
                    .await
                    .unwrap();
                5
            } else {
                4
            };
            let before = db.committed_head().await.unwrap().unwrap();
            let current = snapshot(&pool, before).await;
            assert_eq!((current.epoch(), current.generation()), (5, 3));
            drop(current);
            add(&cqrs(&pool), "a", n).await;
            horizon(&pool).await;
            drain::<2>(&pool).await;
            drain::<3>(&pool).await;
            worker(&pool, handler()).run_once().await.unwrap();
            let head = db.committed_head().await.unwrap().unwrap();
            let expected = row(&pool, "a").await.unwrap();
            assert_eq!(
                expected,
                (n, serde_json::json!({"ns":(1..=n).collect::<Vec<_>>()}))
            );
            assert_eq!(
                snapshot(&pool, head).await.load("a").await.unwrap(),
                Some(expected.clone())
            );
            let four = register::<2>(&pool).await.unwrap();
            let three = register::<3>(&pool).await.unwrap();
            if phase == "restore" {
                four.publish_generation(&pool, "totals", 5, head)
                    .await
                    .unwrap();
                assert_eq!(
                    snapshot(&pool, head).await.load("a").await.unwrap(),
                    Some(expected)
                );
                three
                    .publish_generation(&pool, "totals", 6, head)
                    .await
                    .unwrap();
            }
        }
        other => panic!("unknown phase {other}"),
    }
}
