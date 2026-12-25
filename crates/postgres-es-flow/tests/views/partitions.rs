use super::*;
use cqrs_es_flow::store::{FailureOutcome, ProjectionRouting, SubscriptionFailure};
use postgres_es_flow::partition_v1;
use tokio::sync::{Barrier, mpsc, oneshot};

fn ids() -> Vec<String> {
    (0..4)
        .map(|p| {
            (0..)
                .map(|i| i.to_string())
                .find(|s| partition_v1(Counter::TYPE, s, 4).unwrap() == p)
                .unwrap()
        })
        .collect()
}

async fn registered(pool: &PgPool) -> PgViewHandler<Counter, Tally> {
    handler().register_partitions(pool, 4, 7).await.unwrap()
}

struct Gated {
    inner: PgViewHandler<Counter, Tally>,
    worker: usize,
    entered: mpsc::UnboundedSender<(usize, i32, oneshot::Sender<()>)>,
}

impl TypedEventHandler<Counter> for Gated {
    const NAME: &'static str = "tally";
    fn projection_routing(&self) -> Option<&ProjectionRouting> {
        self.inner.projection_routing()
    }
    async fn handle(
        &self,
        tx: &mut FlowTx<'_>,
        event: &EventEnvelope<Counter>,
        log: &cqrs_es_flow::log::LogEvent,
    ) -> Result<(), cqrs_es_flow::EventHandlerError> {
        self.inner.handle(tx, event, log).await?;
        let (send, recv) = oneshot::channel();
        self.entered
            .send((
                self.worker,
                partition_v1(Counter::TYPE, &event.aggregate_id, 4).unwrap(),
                send,
            ))
            .unwrap();
        recv.await.unwrap();
        Ok(())
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn eight_workers_overlap_four_first_claims_and_recover_around_commit(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(12)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let commands = cqrs(&pool);
    let ids = ids();
    for id in &ids {
        add(&commands, id, 1).await;
    }
    horizon(&pool).await;
    let start = Arc::new(Barrier::new(8));
    let (entered, mut calls) = mpsc::unbounded_channel();
    let (done, mut completed) = mpsc::unbounded_channel();
    let mut tasks = Vec::new();
    for i in 0..8 {
        let gated = Gated {
            inner: registered(&pool).await,
            worker: i,
            entered: entered.clone(),
        };
        let rt = Worker::builder(store(&pool))
            .typed_event_handler::<Counter, _>(gated)
            .build()
            .unwrap();
        let start = start.clone();
        let done = done.clone();
        tasks.push(tokio::spawn(async move {
            start.wait().await;
            rt.run_once().await.unwrap();
            done.send(i).unwrap();
            std::future::pending::<()>().await;
        }));
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut winners = std::collections::BTreeMap::new();
        for _ in 0..4 {
            let (i, p, gate) = calls.recv().await.unwrap();
            assert!(winners.insert(p, (i, gate)).is_none());
        }
        // All four locks and uncommitted view writes coexist. Losers skip
        // every locked partition without entering the handler.
        for _ in 0..4 {
            completed.recv().await.unwrap();
        }
        assert!(calls.try_recv().is_err());
        let (before, _hold) = winners.remove(&0).unwrap();
        let after = winners[&1].0;
        for (_, gate) in winners.into_values() {
            gate.send(()).unwrap();
        }
        for _ in 0..3 {
            completed.recv().await.unwrap();
        }
        tasks[after].abort();
        tasks[before].abort();
        assert!(row(&pool, &ids[0]).await.is_none());
        assert_eq!(row(&pool, &ids[1]).await.unwrap().0, 1);
    })
    .await
    .unwrap();
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    let rt = worker(&pool, registered(&pool).await);
    eventually(
        "restart reclaims uncommitted work",
        Duration::from_secs(10),
        || async {
            rt.run_once().await.unwrap();
            row(&pool, &ids[0]).await.is_some()
        },
    )
    .await;
    for id in ids {
        assert_eq!(row(&pool, &id).await.unwrap().0, 1);
        assert_eq!(repo(&pool).load(&id).await.unwrap().unwrap().ns, [1]);
    }
    pool.close().await;
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn wrong_owner_parks_only_one_partition_then_replays_in_order(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let ids = ids();
    let commands = cqrs(&pool);
    let store = store(&pool);
    let rt = Worker::builder(store.clone())
        .typed_event_handler::<Counter, _>(registered(&pool).await)
        .config(config().with_subscription_retry(RetryPolicy::default().with_max_attempts(1)))
        .build()
        .unwrap();
    for id in &ids {
        add(&commands, id, 1).await;
    }
    horizon(&pool).await;
    rt.run_once().await.unwrap();
    let first = store
        .partition_status("tally", 7, 0)
        .await
        .unwrap()
        .position;
    sqlx::query("UPDATE flow_view_rows SET partition_id=1 WHERE partition_id=0")
        .execute(&pool)
        .await
        .unwrap();
    for n in 2..=4 {
        for id in &ids {
            add(&commands, id, n).await;
        }
    }
    horizon(&pool).await;
    assert_eq!(rt.run_once().await.unwrap().parked, ["tally"]);
    let info = store.partition_status("tally", 7, 0).await.unwrap();
    assert!(info.parked);
    assert_eq!(info.position, first);
    assert_eq!(info.attempts, 1);
    assert_eq!(row(&pool, &ids[0]).await.unwrap().0, 1);
    for id in &ids[1..] {
        assert_eq!(row(&pool, id).await.unwrap().0, 4);
    }
    assert!(store.resume_partition("tally", 6, 0).await.is_err());
    sqlx::query("UPDATE flow_view_rows SET partition_id=0 WHERE view_id=$1")
        .bind(&ids[0])
        .execute(&pool)
        .await
        .unwrap();
    store.resume_partition("tally", 7, 0).await.unwrap();
    worker(&pool, registered(&pool).await)
        .run_once()
        .await
        .unwrap();
    for id in &ids {
        assert_eq!(row(&pool, id).await.unwrap().0, 4);
        assert_eq!(
            repo(&pool).load(id).await.unwrap().unwrap().ns,
            [1, 2, 3, 4]
        );
    }
    for (generation, position) in [(7, first), (6, LogPosition::START)] {
        assert_eq!(
            store
                .record_partition_failure(
                    "tally",
                    generation,
                    0,
                    position,
                    SubscriptionFailure::new("late", Utc::now(), RetryPolicy::default())
                        .with_park_now(true)
                )
                .await
                .unwrap(),
            FailureOutcome::Stale
        );
    }
    let info = store.partition_status("tally", 7, 0).await.unwrap();
    assert!(!info.parked);
    assert_eq!(info.attempts, 0);
    let owned:i64=sqlx::query_scalar("SELECT count(*) FROM flow_view_rows WHERE subscription='tally' AND projection_generation=7 AND partition_id=flow_partition_v1('Counter',view_id,4) AND version=4").fetch_one(&pool).await.unwrap();
    assert_eq!(owned, 4);
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn delayed_commit_and_missing_predecessor_cannot_be_skipped(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let ids = ids();
    let rt = worker(&pool, registered(&pool).await);
    let mut older = pool.begin().await.unwrap();
    common::insert_event(&mut older, "Other", "slow", 1)
        .await
        .unwrap();
    add(&cqrs(&pool), &ids[0], 1).await;
    rt.run_once().await.unwrap();
    assert!(row(&pool, &ids[0]).await.is_none());
    older.commit().await.unwrap();
    horizon(&pool).await;
    rt.run_once().await.unwrap();
    assert_eq!(row(&pool, &ids[0]).await.unwrap().0, 1);
    let first = store(&pool)
        .partition_status("tally", 7, 0)
        .await
        .unwrap()
        .position;
    sqlx::query("INSERT INTO flow_log (aggregate_type,aggregate_id,sequence,event_type,event_version,payload,metadata)
        VALUES ('Counter',$1,3,'Counted','1','{}','{}')").bind(&ids[0]).execute(&pool).await.unwrap();
    horizon(&pool).await;
    rt.run_once().await.unwrap();
    let state = store(&pool).partition_status("tally", 7, 0).await.unwrap();
    assert!(state.parked);
    assert_eq!(state.position, first);
    assert!(state.last_error.unwrap().contains("predecessor"));
}

#[sqlx::test(migrations = false)]
async fn verifier_detects_missing_partition_storage(pool: PgPool) {
    use postgres_es_flow::{SchemaDrift, migrate, verify};
    migrate(&pool).await.unwrap();
    let _fixture = setup(&pool, "json").await;
    registered(&pool).await;
    verify(&pool, "events", CaptureOptions::default())
        .await
        .unwrap();
    for sql in [
        "DROP INDEX flow_log_v1_4",
        "DELETE FROM flow_checkpoints WHERE partition_id=2",
    ] {
        sqlx::query(sql).execute(&pool).await.unwrap();
        assert!(matches!(
            verify(&pool, "events", CaptureOptions::default()).await,
            Err(SchemaDrift::PartitionDelivery)
        ));
        assert!(handler().register_partitions(&pool, 4, 7).await.is_err());
        if sql.starts_with("DROP") {
            sqlx::query("CREATE INDEX flow_log_v1_4 ON flow_log(flow_partition_v1(aggregate_type,aggregate_id,4),tx,position)").execute(&pool).await.unwrap();
            verify(&pool, "events", CaptureOptions::default())
                .await
                .unwrap();
        }
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
#[allow(clippy::print_stdout)]
async fn partition_plans(pool: PgPool) {
    use postgres_es_flow::__sql::{partition_peek, partition_read};
    let _fixture = setup(&pool, "json").await;
    let ids = ids();
    // Build the index over a populated log. Partition zero owns almost
    // everything, one is sparse and three is empty.
    sqlx::query("INSERT INTO flow_log (aggregate_type,aggregate_id,sequence,event_type,event_version,payload,metadata)
        SELECT 'Counter', $1, n, 'Counted','1','{}','{}' FROM generate_series(1,20000) n")
        .bind(&ids[0]).execute(&pool).await.unwrap();
    registered(&pool).await;
    add(&cqrs(&pool), &ids[1], 1).await;
    horizon(&pool).await;
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("ANALYZE flow_log")
        .execute(&mut *conn)
        .await
        .unwrap();
    for (name, query) in [("peek", partition_peek(4)), ("batch", partition_read(4, 8))] {
        sqlx::raw_sql(&format!("PREPARE {name}(text,bigint,integer) AS {query}"))
            .execute(&mut *conn)
            .await
            .unwrap();
        for mode in ["force_generic_plan", "force_custom_plan"] {
            sqlx::raw_sql(&format!("SET plan_cache_mode={mode}"))
                .execute(&mut *conn)
                .await
                .unwrap();
            for id in [0, 1, 3] {
                let plan = sqlx::query_scalar::<_, String>(&format!(
                    "EXPLAIN (ANALYZE,BUFFERS,COSTS OFF,TIMING OFF) EXECUTE {name}('0',0,{id})"
                ))
                .fetch_all(&mut *conn)
                .await
                .unwrap()
                .join("\n");
                println!("PLAN {name} {mode} {id}\n{plan}");
                assert!(
                    plan.contains("flow_log_v1_4") && !plan.contains("Seq Scan"),
                    "{plan}"
                );
            }
        }
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn timed_out_write_rolls_back_and_retries_only_when_due(pool: PgPool) {
    use cqrs_es_flow::{Clock, ManualClock};
    let _fixture = setup(&pool, "json").await;
    let clock = ManualClock::default();
    let store = PgFlowStore::with_options(
        pool.clone(),
        PgFlowStoreOptions::default().with_use_worker_clock(true),
    );
    let (entered, _hold) = mpsc::unbounded_channel();
    let gated = Gated {
        inner: registered(&pool).await,
        worker: 0,
        entered,
    };
    let cfg = config()
        .with_handler_timeout(Duration::from_millis(150))
        .with_subscription_retry(
            RetryPolicy::default()
                .with_base(Duration::from_secs(10))
                .with_cap(Duration::from_secs(10))
                .with_jitter(0.0),
        );
    let rt = Worker::builder(store.clone())
        .clock(clock.clone())
        .typed_event_handler::<Counter, _>(gated)
        .config(cfg)
        .build()
        .unwrap();
    let ids = ids();
    let commands = cqrs(&pool);
    add(&commands, &ids[0], 1).await;
    horizon(&pool).await;
    rt.run_once().await.unwrap();
    let state = store.partition_status("tally", 7, 0).await.unwrap();
    assert_eq!(state.attempts, 1);
    assert!(!state.parked);
    assert_eq!(
        state.retry_at,
        Some(clock.now() + chrono::Duration::seconds(10))
    );
    assert!(row(&pool, &ids[0]).await.is_none());
    let replacement = Worker::builder(store.clone())
        .clock(clock.clone())
        .typed_event_handler::<Counter, _>(registered(&pool).await)
        .build()
        .unwrap();
    add(&commands, &ids[1], 1).await;
    horizon(&pool).await;
    clock.advance(Duration::from_secs(9));
    replacement.run_once().await.unwrap();
    assert!(row(&pool, &ids[0]).await.is_none());
    assert_eq!(row(&pool, &ids[1]).await.unwrap().0, 1);
    clock.advance(Duration::from_secs(1));
    replacement.run_once().await.unwrap();
    assert_eq!(row(&pool, &ids[0]).await.unwrap().0, 1);
    assert_eq!(
        store
            .partition_status("tally", 7, 0)
            .await
            .unwrap()
            .attempts,
        0
    );
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn provisioning_covers_in_flight_and_subsequent_captures(pool: PgPool) {
    let _fixture = setup(&pool, "json").await;
    let ids = ids();
    let commands = cqrs(&pool);
    add(&commands, &ids[0], 1).await;
    let mut writer = pool.begin().await.unwrap();
    // Clone a valid event envelope under a second stream and hold the
    // capture transaction across first registration.
    sqlx::query("INSERT INTO events SELECT aggregate_type,$1,sequence,event_type,event_version,payload,metadata
        FROM events WHERE aggregate_id=$2").bind(&ids[1]).bind(&ids[0]).execute(&mut *writer).await.unwrap();
    let registration = tokio::spawn({
        let pool = pool.clone();
        async move { registered(&pool).await }
    });
    eventually("index build waits for capture",Duration::from_secs(10),|| async {
        sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM pg_locks WHERE database=(SELECT oid FROM pg_database
            WHERE datname=current_database()) AND relation='flow_log'::regclass AND mode='ShareLock' AND NOT granted)")
            .fetch_one(&pool).await.unwrap()
    }).await;
    writer.commit().await.unwrap();
    let view = registration.await.unwrap();
    add(&commands, &ids[2], 1).await;
    horizon(&pool).await;
    let rt = worker(&pool, view);
    rt.run_once().await.unwrap();
    for id in &ids[..3] {
        assert_eq!(row(&pool, id).await.unwrap().0, 1);
    }
    // No implicit logical coverage until all partitions can prove a prefix.
    let logical = store(&pool).subscription("tally").await.unwrap().unwrap();
    assert!(logical.parked);
    assert_eq!(logical.position, LogPosition::START);
}
