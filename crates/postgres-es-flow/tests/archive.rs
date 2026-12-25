//! Design 0004 §6.9. Offline drill for disposable, single-type counter databases only.
#![allow(missing_docs, clippy::unwrap_used, clippy::print_stdout)]

mod common;
#[path = "common/workload.rs"]
mod workload;

use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use common::snapshot_fixture::DeterministicCounter;
use cqrs_es::{Aggregate, EventStore, persist::PersistedEventStore};
use postgres_es::PostgresEventRepository;
use postgres_es_flow::{MIGRATOR, PruneOptions, erase_aggregate, prune};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;
use workload::{Streams, Traffic};

fn store(pool: &PgPool) -> impl EventStore<DeterministicCounter> {
    PersistedEventStore::new_event_store(PostgresEventRepository::new(pool.clone()))
}

// One statement snapshot. The serial trace has one stream per transaction.
// Restore through capture so no source xid, position or receipt is reused.
async fn transactions(pool: &PgPool) -> Vec<Value> {
    sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(e) ORDER BY l.position)
         FROM flow_log l JOIN events e USING (aggregate_type, aggregate_id, sequence)
         GROUP BY l.tx ORDER BY l.tx",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

struct Archive {
    dir: PathBuf,
    // Trusted independently of the files, held by the drill coordinator.
    manifest_hash: [u8; 32],
    bytes: usize,
}

impl Drop for Archive {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl Archive {
    fn write(transactions: &[Value]) -> Self {
        let dir = std::env::temp_dir().join(format!("flow-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let mut archive = Self {
            dir,
            manifest_hash: [0; 32],
            bytes: 0,
        };
        let mut segments = Vec::new();
        for (index, group) in transactions.chunks(64).enumerate() {
            let bytes = serde_json::to_vec(group).unwrap();
            archive.bytes += bytes.len();
            segments.push((group.len(), format!("{:x}", Sha256::digest(&bytes))));
            fs::write(archive.dir.join(index.to_string()), bytes).unwrap();
        }
        let manifest = serde_json::to_vec(&("counter-v1", segments)).unwrap();
        archive.manifest_hash = Sha256::digest(&manifest).into();
        archive.bytes += manifest.len();
        fs::write(archive.dir.join("manifest"), manifest).unwrap();
        assert_eq!(archive.read().unwrap(), transactions);
        archive
    }

    fn read(&self) -> Result<Vec<Value>, &'static str> {
        let manifest = fs::read(self.dir.join("manifest")).map_err(|_| "missing manifest")?;
        if <[u8; 32]>::from(Sha256::digest(&manifest)) != self.manifest_hash {
            return Err("invalid manifest");
        }
        let (version, segments): (String, Vec<(usize, String)>) =
            serde_json::from_slice(&manifest).map_err(|_| "bad format")?;
        if version != "counter-v1" || segments.is_empty() {
            return Err("unsupported archive");
        }
        let mut result = Vec::new();
        for (index, (count, checksum)) in segments.into_iter().enumerate() {
            let bytes =
                fs::read(self.dir.join(index.to_string())).map_err(|_| "missing segment")?;
            if format!("{:x}", Sha256::digest(&bytes)) != checksum {
                return Err("corrupt segment");
            }
            let group: Vec<Value> =
                serde_json::from_slice(&bytes).map_err(|_| "invalid segment")?;
            if group.len() != count {
                return Err("wrong transaction count");
            }
            result.extend(group);
        }
        Ok(result)
    }

    fn faults(&self) {
        let file = self.dir.join("2");
        let bytes = fs::read(&file).unwrap();
        fs::remove_file(&file).unwrap();
        assert_eq!(self.read(), Err("missing segment"));
        fs::write(&file, fs::read(self.dir.join("1")).unwrap()).unwrap();
        assert_eq!(self.read(), Err("corrupt segment"));
        fs::write(file, bytes).unwrap();
        let manifest = self.dir.join("manifest");
        let bytes = fs::read(&manifest).unwrap();
        fs::write(&manifest, b"{}").unwrap();
        assert_eq!(self.read(), Err("invalid manifest"));
        fs::write(manifest, bytes).unwrap();
    }
}

// Require the frozen source as an independent witness before any target write.
// An absent stream alone is never permission to discard archived data.
async fn reconcile(source: &PgPool, archive: &Archive) -> Result<Vec<Value>, &'static str> {
    let mut groups = archive.read()?;
    let erased: Vec<String> = sqlx::query_scalar("SELECT id FROM erased_streams")
        .fetch_all(source)
        .await
        .map_err(|_| "missing erasure authority")?;
    for group in &mut groups {
        group
            .as_array_mut()
            .ok_or("invalid group")?
            .retain(|row| !erased.iter().any(|id| row["aggregate_id"] == *id));
    }
    groups.retain(|group| !group.as_array().unwrap().is_empty());
    if groups != transactions(source).await {
        return Err("source mismatch");
    }
    Ok(groups)
}

async fn recover(source: &PgPool, archive: &Archive, traffic: Traffic, expected: &Streams) {
    let started = Instant::now();
    let groups = reconcile(source, archive).await.unwrap();
    let db = format!("replay_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE {db}"))
        .execute(source)
        .await
        .unwrap();
    let target = PgPool::connect_with((*source.connect_options()).clone().database(&db))
        .await
        .unwrap();
    MIGRATOR.run(&target).await.unwrap();
    common::setup(&target).await;
    for group in &groups {
        sqlx::query(
            "INSERT INTO events SELECT * FROM json_populate_recordset(NULL::events, $1::json)",
        )
        .bind(group)
        .execute(&target)
        .await
        .unwrap();
    }
    assert_eq!(transactions(&target).await, groups);
    let count = expected.values().map(Vec::len).sum::<usize>() as i64;
    workload::project(&target, count).await;
    workload::verify(&target, traffic, store(&target), expected).await;
    assert_eq!(counts(&target).await, (count, count, groups.len() as i64));
    assert_eq!(totals(source).await, totals(&target).await);
    if !expected.contains_key("0") {
        let copies: i64 = sqlx::query_scalar(
            "SELECT (SELECT count(*) FROM events WHERE aggregate_id='0')
                  + (SELECT count(*) FROM flow_log WHERE aggregate_id='0')
                  + (SELECT count(*) FROM flow_commands WHERE aggregate_id='0')
                  + (SELECT count(*) FROM totals WHERE id='0')",
        )
        .fetch_one(&target)
        .await
        .unwrap();
        assert_eq!(copies, 0);
    }
    println!(
        "recovery {traffic:?} bytes={} events={count} ms={}",
        archive.bytes,
        started.elapsed().as_millis()
    );
    target.close().await;
    sqlx::query(&format!("DROP DATABASE {db}"))
        .execute(source)
        .await
        .unwrap();
}

async fn totals(pool: &PgPool) -> Vec<(String, i64, i64)> {
    sqlx::query_as("SELECT id, seq, total FROM totals ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn counts(pool: &PgPool) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT count(*) FROM events), (SELECT count(*) FROM flow_log),
                          (SELECT count(*) FROM flow_commands)",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn drill(pool: PgPool, traffic: Traffic) {
    common::setup(&pool).await;
    let mut expected = workload::run(&pool, traffic, || store(&pool)).await;
    let groups = transactions(&pool).await;
    assert_eq!(groups.len(), 400);
    let archive = Archive::write(&groups);
    archive.faults();
    assert_eq!(
        reconcile(&pool, &archive).await,
        Err("missing erasure authority")
    );
    sqlx::query("CREATE TABLE erased_streams(id text PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    recover(&pool, &archive, traffic, &expected).await;

    // Erase the entire stream, including application-owned data and projection.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO erased_streams VALUES ('0')")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM events WHERE aggregate_id='0'")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM totals WHERE id='0'")
        .execute(&mut *tx)
        .await
        .unwrap();
    let removed = erase_aggregate(&mut *tx, DeterministicCounter::TYPE, "0")
        .await
        .unwrap();
    assert_eq!(removed.log, expected.remove("0").unwrap().len() as u64);
    tx.commit().await.unwrap();
    sqlx::query("ALTER TABLE erased_streams RENAME TO current_erasures")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE VIEW erased_streams AS SELECT id FROM current_erasures WHERE false")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(reconcile(&pool, &archive).await, Err("source mismatch"));
    sqlx::query("DROP VIEW erased_streams")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE current_erasures RENAME TO erased_streams")
        .execute(&pool)
        .await
        .unwrap();
    recover(&pool, &archive, traffic, &expected).await;
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn uniform(pool: PgPool) {
    drill(pool, Traffic::Uniform).await;
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn skewed(pool: PgPool) {
    drill(pool, Traffic::Skewed).await;
}

// Only the checkpoint part of the removal inventory. Never authorizes deletion.
async fn behind(pool: &PgPool) -> Vec<(String, bool)> {
    sqlx::query_as(
        "WITH cutoff AS (SELECT tx, position FROM flow_log ORDER BY tx, position OFFSET 490 LIMIT 1)
         SELECT name, parked FROM flow_checkpoints c CROSS JOIN cutoff b
         WHERE (c.tx,c.position) < (b.tx,b.position) ORDER BY name"
    ).fetch_all(pool).await.unwrap()
}

#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn routine_retention(pool: PgPool) {
    common::setup(&pool).await;
    workload::run(&pool, Traffic::Uniform, || store(&pool)).await;
    sqlx::query("INSERT INTO flow_checkpoints(name) VALUES ('late')")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(behind(&pool).await, vec![("late".into(), false)]);
    sqlx::query("UPDATE flow_checkpoints SET parked=true WHERE name='late'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(behind(&pool).await, vec![("late".into(), true)]);
    sqlx::query("UPDATE flow_commands SET recorded_at=now()-interval '100 days'")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "WITH done AS (
          INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,updated_at)
          SELECT gen_random_uuid(),'demo','end','{}','start','{}','completed',now()-interval '100 days'
          FROM generate_series(1,200) RETURNING id)
         INSERT INTO flow_history(subject_id,kind) SELECT id,'completed' FROM done"
    ).execute(&pool).await.unwrap();
    let options = PruneOptions::default().with_batch_size(64);
    assert_eq!(counts(&pool).await, (982, 982, 400));
    let before = transactions(&pool).await;
    let start = Instant::now();
    let report = prune(&pool, &options).await.unwrap();
    println!(
        "routine prune us={} {report:?}",
        start.elapsed().as_micros()
    );
    assert!(report.complete);
    assert_eq!(
        (report.commands, report.instances, report.history),
        (400, 200, 200)
    );
    let again = prune(&pool, &options).await.unwrap();
    assert_eq!((again.commands, again.instances, again.history), (0, 0, 0));
    assert_eq!(counts(&pool).await, (982, 982, 0));
    assert_eq!(transactions(&pool).await, before);
    assert_eq!(behind(&pool).await, vec![("late".into(), true)]);
}
