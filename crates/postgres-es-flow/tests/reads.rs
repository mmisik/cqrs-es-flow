//! Physical tests are launched by tests/topology/replica.py on disposable servers.
#![allow(missing_docs, clippy::unwrap_used, clippy::print_stdout)]

mod common;
#[path = "reads/failover.rs"]
mod failover;

use common::{Gate, SinkEventHandler, Solo, append, setup};
use cqrs_es_flow::{ConsistencyToken, Sources, Worker};
use postgres_es_flow::reads::{Fallback, PgRead, PgReadRouter, ReadError};
use postgres_es_flow::{MIGRATOR, PgFlowStore};
use sqlx::{PgConnection, PgPool};
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(2);
const SHORT: Duration = Duration::from_millis(150);
const FALLBACK: Fallback = Fallback::PrimaryAfter(Duration::from_millis(60));

struct Counts;

impl PgRead for Counts {
    type Output = (bool, i64, i64);
    fn sources(&self) -> Sources {
        Sources::new().named("gate").named("solo")
    }
    async fn read(self, conn: &mut PgConnection) -> Result<Self::Output, sqlx::Error> {
        let (standby, gate): (bool, i64) = sqlx::query_as(
            "SELECT pg_is_in_recovery(), count(*) FROM sink WHERE subscription='gate'",
        )
        .fetch_one(&mut *conn)
        .await?;
        let solo = sqlx::query_scalar("SELECT count(*) FROM sink WHERE subscription='solo'")
            .fetch_one(conn)
            .await?;
        Ok((standby, gate, solo))
    }
}

async fn project(pool: &PgPool, solo: bool) {
    // A concurrent SQLx database setup can hold the cluster-wide xid
    // horizon behind our committed append. Start the single worker pass
    // only once the fixture's entire log is readable.
    tokio::time::timeout(LIMIT, async {
        while sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM flow_log WHERE tx >= pg_snapshot_xmin(pg_current_snapshot()))",
        )
        .fetch_one(pool)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let builder = Worker::builder(PgFlowStore::new(pool.clone()));
    let worker = if solo {
        builder.event_handler(SinkEventHandler::<Solo>::new("s"))
    } else {
        builder.event_handler(SinkEventHandler::<Gate>::new("g"))
    }
    .build()
    .unwrap();
    worker.run_once().await.unwrap();
}

async fn command(pool: &PgPool) -> ConsistencyToken {
    append(pool, "Gate", "one", 1, None).await.unwrap();
    PgFlowStore::new(pool.clone())
        .committed_head()
        .await
        .unwrap()
        .unwrap()
        .into()
}

struct Concurrent(PgPool);
impl PgRead for Concurrent {
    type Output = ();
    fn sources(&self) -> Sources {
        Counts.sources()
    }
    async fn read(self, conn: &mut PgConnection) -> Result<(), sqlx::Error> {
        let sql = "SELECT pg_backend_pid(),pg_current_snapshot()::text,
            current_setting('transaction_read_only'),count(*) FROM sink";
        let before: (i32, String, String, i64) = sqlx::query_as(sql).fetch_one(&mut *conn).await?;
        assert_eq!(before.2, "on");
        assert_eq!(before.3, 2);
        // Independent writer commits between projection statements.
        command(&self.0).await;
        project(&self.0, false).await;
        let after = sqlx::query_as(sql).fetch_one(conn).await?;
        assert_eq!(before, after);
        Ok(())
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn same_snapshot_and_all_sources(pool: PgPool) {
    setup(&pool).await;
    let router = PgReadRouter::new(pool.clone());
    let token = command(&pool).await;
    project(&pool, false).await;
    assert!(matches!(
        router.ask_after(Counts, token, SHORT).await,
        Err(ReadError::MissingSource("solo"))
    ));
    project(&pool, true).await;
    router
        .ask_after(Concurrent(pool.clone()), token, LIMIT)
        .await
        .unwrap();
    assert_eq!(router.ask(Counts, LIMIT).await.unwrap(), (false, 2, 1));
    let wrong = router.with_replica(pool).await.unwrap();
    assert!(matches!(
        wrong.ask_relaxed(Counts, FALLBACK, LIMIT).await,
        Err(ReadError::Endpoint)
    ));
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn local_reads_refuse_an_unfinished_restore(pool: PgPool) {
    setup(&pool).await;
    let router = PgReadRouter::new(pool.clone());
    let token = command(&pool).await;
    project(&pool, false).await;
    project(&pool, true).await;
    execute(&pool, "CREATE TABLE flow_rebase_rows (id int)").await;
    assert!(matches!(
        router.ask_after(Counts, token, LIMIT).await,
        Err(ReadError::Endpoint)
    ));
    assert!(matches!(
        router.ask(Counts, LIMIT).await,
        Err(ReadError::Endpoint)
    ));
}

struct Fail;
impl PgRead for Fail {
    type Output = ();
    fn sources(&self) -> Sources {
        Counts.sources()
    }
    async fn read(self, conn: &mut PgConnection) -> Result<(), sqlx::Error> {
        // The fallback must never run after a replica handler starts.
        if sqlx::query_scalar("SELECT pg_is_in_recovery()")
            .fetch_one(conn)
            .await?
        {
            return Err(sqlx::Error::RowNotFound);
        }
        Ok(())
    }
}

struct SlowSql;
impl PgRead for SlowSql {
    type Output = ();
    fn sources(&self) -> Sources {
        Sources::new()
    }
    async fn read(self, conn: &mut PgConnection) -> Result<(), sqlx::Error> {
        sqlx::query("SELECT pg_sleep(0.05)")
            .execute(&mut *conn)
            .await?;
        postgres_es_flow::reads::refresh_read_timeout(conn).await?;
        sqlx::query("SELECT pg_sleep(3)").execute(conn).await?;
        Ok(())
    }
}

struct Slow;
impl PgRead for Slow {
    type Output = ();
    fn sources(&self) -> Sources {
        Sources::new()
    }
    async fn read(self, _: &mut PgConnection) -> Result<(), sqlx::Error> {
        std::future::pending().await
    }
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn deadline_includes_handler_and_releases_checkout(pool: PgPool) {
    setup(&pool).await;
    let token = command(&pool).await;
    let one = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let router = PgReadRouter::new(one.clone());
    assert!(matches!(
        router.ask_after(Slow, token, LIMIT).await,
        Err(ReadError::NoSources)
    ));
    let hold = one.acquire().await.unwrap();
    assert!(matches!(
        router.ask(Counts, SHORT).await,
        Err(ReadError::Timeout)
    ));
    drop(hold);
    assert!(matches!(
        router.ask(Slow, SHORT).await,
        Err(ReadError::Timeout)
    ));
    assert_eq!(router.ask(Counts, LIMIT).await.unwrap(), (false, 0, 0));
    assert!(matches!(
        router.ask(SlowSql, Duration::from_millis(200)).await,
        Err(ReadError::Timeout)
    ));
    tokio::time::timeout(
        Duration::from_secs(1),
        sqlx::query("SELECT 1").execute(&one),
    )
    .await
    .expect("timed-out SQL still occupies the only connection")
    .unwrap();
    let other = router.clone();
    let pending = tokio::spawn(async move { other.ask(Slow, LIMIT).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    router.retire();
    assert!(matches!(pending.await.unwrap(), Err(ReadError::Retired)));
}

async fn execute(pool: &PgPool, sql: &str) {
    sqlx::raw_sql(sql).execute(pool).await.unwrap();
}

async fn catch_up(primary: &PgPool, admin: &PgPool) {
    let lsn: String = sqlx::query_scalar("SELECT pg_current_wal_flush_lsn()::text")
        .fetch_one(primary)
        .await
        .unwrap();
    common::eventually("WAL replay", Duration::from_secs(20), || async {
        sqlx::query_scalar::<_, bool>("SELECT pg_last_wal_replay_lsn()>=$1::text::pg_lsn")
            .bind(&lsn)
            .fetch_one(admin)
            .await
            .unwrap()
    })
    .await;
}

async fn pause(admin: &PgPool) {
    execute(admin, "SELECT pg_wal_replay_pause()").await;
    common::eventually("paused", LIMIT, || async {
        sqlx::query_scalar::<_, bool>("SELECT pg_is_wal_replay_paused()")
            .fetch_one(admin)
            .await
            .unwrap()
    })
    .await;
}

async fn blocked(router: &PgReadRouter, token: ConsistencyToken, fallback: Fallback) {
    let start = Instant::now();
    assert!(matches!(
        router
            .ask_replica_after(Counts, token, fallback, SHORT)
            .await,
        Err(ReadError::Timeout)
    ));
    assert!(start.elapsed() < Duration::from_millis(200));
    println!("blocked {fallback:?} {}ms", start.elapsed().as_millis());
}

#[tokio::test]
#[ignore = "physical PostgreSQL pair only, tests/topology/replica.py"]
async fn physical() {
    let primary = PgPool::connect(&std::env::var("FLOW_TEST_PRIMARY").unwrap())
        .await
        .unwrap();
    let admin = PgPool::connect(&std::env::var("FLOW_TEST_STANDBY").unwrap())
        .await
        .unwrap();
    MIGRATOR.run(&primary).await.unwrap();
    setup(&primary).await;
    // Register the second source on the primary after replay pauses below.
    execute(
        &primary,
        "CREATE ROLE reader LOGIN PASSWORD 'reader';
        GRANT SELECT ON sink, flow_checkpoints, flow_log TO reader;
        GRANT EXECUTE ON FUNCTION pg_control_system() TO reader",
    )
    .await;
    catch_up(&primary, &admin).await;
    let replica = PgPool::connect_with(
        (*admin.connect_options())
            .clone()
            .username("reader")
            .password("reader"),
    )
    .await
    .unwrap();
    let router = PgReadRouter::new(primary.clone())
        .with_replica(replica.clone())
        .await
        .unwrap();
    for n in 1..=2 {
        if n == 1 {
            pause(&admin).await;
        }
        if n == 1 {
            project(&primary, true).await;
        }
        let token = command(&primary).await;
        if n == 2 {
            catch_up(&primary, &admin).await;
            pause(&admin).await;
        }
        let seen: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_log")
            .fetch_one(&replica)
            .await
            .unwrap();
        assert_eq!(seen, if n == 1 { 0 } else { 2 });
        project(&primary, false).await;
        blocked(&router, token, FALLBACK).await;
        project(&primary, true).await;
        assert_eq!(
            router
                .ask_relaxed(Counts, Fallback::Never, LIMIT)
                .await
                .unwrap(),
            (true, n - 1, n - 1)
        );
        blocked(&router, token, Fallback::Never).await;
        assert_eq!(
            router.ask_after(Counts, token, LIMIT).await.unwrap(),
            (false, n, n)
        );
        assert_eq!(
            router
                .ask_replica_after(Counts, token, FALLBACK, LIMIT)
                .await
                .unwrap(),
            (false, n, n)
        );
        let lag: i64 = sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)::bigint FROM pg_stat_replication")
            .fetch_one(&primary).await.unwrap();
        execute(&admin, "SELECT pg_wal_replay_resume()").await;
        let start = Instant::now();
        assert_eq!(
            router
                .ask_replica_after(Counts, token, Fallback::Never, LIMIT)
                .await
                .unwrap(),
            (true, n, n)
        );
        println!(
            "pause {n} reported_lag_bytes={lag} resume_to_read_us={}",
            start.elapsed().as_micros()
        );
    }
    execute(&primary, "ALTER ROLE reader NOLOGIN").await;
    catch_up(&primary, &admin).await;
    execute(
        &admin,
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='reader'",
    )
    .await;
    let token = command(&primary).await;
    project(&primary, false).await;
    blocked(&router, token, FALLBACK).await;
    project(&primary, true).await;
    assert_eq!(
        router
            .ask_replica_after(Counts, token, FALLBACK, LIMIT)
            .await
            .unwrap(),
        (false, 3, 3)
    );
    execute(&primary, "ALTER ROLE reader LOGIN").await;
    catch_up(&primary, &admin).await;
    assert_eq!(
        router
            .ask_replica_after(Counts, token, Fallback::Never, LIMIT)
            .await
            .unwrap(),
        (true, 3, 3)
    );

    assert!(matches!(
        router
            .ask_replica_after(
                Fail,
                token,
                Fallback::PrimaryAfter(Duration::from_secs(1)),
                LIMIT
            )
            .await,
        Err(ReadError::Handler(sqlx::Error::RowNotFound))
    ));
    router.retire();
    failover::promote(&primary, &admin, &replica).await;
    assert!(matches!(
        router
            .ask_replica_after(Counts, token, FALLBACK, LIMIT)
            .await,
        Err(ReadError::Retired)
    ));
    let wrong = PgReadRouter::new(primary)
        .with_replica(replica)
        .await
        .unwrap();
    assert!(matches!(
        wrong
            .ask_replica_after(Counts, token, Fallback::Never, LIMIT)
            .await,
        Err(ReadError::Endpoint)
    ));
    let promoted = PgReadRouter::new(admin.clone());
    let next = command(&admin).await;
    project(&admin, false).await;
    assert!(matches!(
        promoted.ask_after(Counts, next, SHORT).await,
        Err(ReadError::Timeout)
    ));
    project(&admin, true).await;
    assert_eq!(
        promoted.ask_after(Counts, next, LIMIT).await.unwrap(),
        (false, 6, 6)
    );
}
