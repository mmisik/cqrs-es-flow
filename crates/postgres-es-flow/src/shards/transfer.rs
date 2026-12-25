//! Shared-pair fencing and isolated staging for stopped transfers.
use super::{Decision, Phase, Tx, invalid, storage};
use cqrs_es_flow::FlowError;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Count and SHA-256 seal of source-encoded rows. Stopped copies hash
/// length-delimited rows in key order. Online copies hash sorted row hashes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Inventory {
    /// Source relation in public.
    pub relation: String,
    /// Number of staged rows, including zero.
    pub rows: i64,
    /// Digest of the staged text, before translation.
    pub digest: [u8; 32],
}

pub(super) async fn messaging(tx: &mut Tx) -> Result<bool, FlowError> {
    sqlx::query_scalar("SELECT to_regclass('public.flow_outbox') IS NOT NULL")
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)
}

pub(super) async fn install(tx: &mut Tx, d: &Decision) -> Result<(), FlowError> {
    sqlx::raw_sql(include_str!("transfer.sql"))
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    sqlx::query("INSERT INTO public.flow_transfer_gate(singleton,prefix) VALUES(true,$1)")
        .bind(d.prefix())
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    // Validate retained ownership under the exact runtime triggers. Reject
    // unscoped tombstones instead of guessing which transfer owns them.
    sqlx::raw_sql(
        "UPDATE public.flow_sagas SET correlation_id=correlation_id;
        UPDATE public.flow_history SET subject_id=subject_id;
        UPDATE public.flow_waits SET instance_id=instance_id;
        UPDATE public.flow_view_rows SET view_id=view_id;",
    )
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    if messaging(tx).await? {
        sqlx::raw_sql(
            "UPDATE public.flow_inbox SET message=message;
                       UPDATE public.flow_outbox SET message=message;",
        )
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    }
    Ok(())
}

pub(super) async fn verify(tx: &mut Tx, d: &Decision) -> Result<(), FlowError> {
    super::super::messages::verify_schema(tx).await?;
    let partitions: Vec<(i32, bool)> =
        sqlx::query_as("SELECT partition_count,complete FROM public.flow_partition_health")
            .fetch_all(&mut **tx)
            .await
            .map_err(storage)?;
    for (count, complete) in partitions {
        if !complete
            || !crate::partition::indexed(tx, count)
                .await
                .map_err(storage)?
        {
            return Err(FlowError::Invalid("incomplete partition delivery".into()));
        }
    }
    sqlx::query(
        "SELECT FROM public.flow_transfer_gate WHERE singleton AND prefix=$1 AND closed=$2
        AND translating IS NULL
        AND to_regclass('public.flow_transfer_archive') IS NOT NULL
        AND EXISTS(SELECT FROM pg_trigger WHERE tgrelid='public.events'::regclass
            AND tgfoid='public.flow_require_new_xid()'::regprocedure
            AND tgenabled IN ('O','A') AND tgtype=7 AND tgqual IS NULL)
        AND NOT public.flow_restore_pending()",
    )
    .bind(d.prefix())
    .bind(!matches!(d.phase, Phase::Active | Phase::Cancelled))
    .fetch_one(&mut **tx)
    .await
    .map_err(storage)?;
    if messaging(tx).await? {
        let outside: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM public.flow_message_routes
            WHERE system_id NOT IN ($1,$2)) OR NOT EXISTS(
            SELECT FROM public.flow_message_routes WHERE prefix=$3 AND system_id=$4)",
        )
        .bind(d.systems[1])
        .bind(d.systems[2])
        .bind(d.prefix())
        .bind(d.source)
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
        if outside {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) async fn stop_messages(tx: &mut Tx) -> Result<(), FlowError> {
    sqlx::query("SELECT FROM public.flow_transfer_gate WHERE singleton AND NOT closed FOR UPDATE")
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
    if messaging(tx).await? {
        sqlx::query(
            "UPDATE public.flow_outbox SET flow_saved_ready_at=ready_at,ready_at='infinity'
            WHERE flow_moving AND reply IS NULL AND NOT erased",
        )
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    }
    sqlx::query("UPDATE public.flow_transfer_gate SET closed=true WHERE singleton")
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    Ok(())
}

pub(super) async fn stop_queue(tx: &mut Tx, d: &Decision) -> Result<(), FlowError> {
    // A handler owns its checkpoint until its effects commit. Serialize
    // with registration too, but never move a stationary cursor.
    sqlx::query("LOCK TABLE public.flow_checkpoints IN EXCLUSIVE MODE")
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    // Wait for earlier writers before enumerating leases. READ COMMITTED
    // gives the following statements a fresh snapshot after the lock waits.
    sqlx::query("SELECT FROM public.flow_owners WHERE owner=$1 AND generation=$2 FOR UPDATE")
        .bind(&d.owner)
        .bind(d.generation)
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
    sqlx::query("INSERT INTO public.flow_transfer_progress
        SELECT l.aggregate_type,l.aggregate_id,l.sequence,ARRAY(
            SELECT coalesce(p.projection_name,p.name)
            FROM public.flow_checkpoints p LEFT JOIN public.flow_checkpoints c
              ON c.name=p.projection_name AND c.generation=p.projection_generation
            WHERE (p.tx,p.position)>=(l.tx,l.position) AND
              (p.projection_name IS NULL AND coalesce(p.partition_count,1)=1 OR
               c.partitions_ready AND p.partition_id=public.flow_partition_v1(l.aggregate_type,l.aggregate_id,c.partition_count))
            ORDER BY 1),true
        FROM public.flow_log l WHERE public.flow_stream_prefix(l.aggregate_id)=$1
        ON CONFLICT(aggregate_type,aggregate_id,sequence) DO UPDATE SET departing=true,
          covered=ARRAY(SELECT DISTINCT name FROM unnest(flow_transfer_progress.covered || excluded.covered) name ORDER BY name)")
        .bind(d.prefix()).execute(&mut **tx).await.map_err(storage)?;
    for (table, key, parked) in [
        ("flow_sagas", "correlation_id", "NULL"),
        ("flow_deadlines", "owner_id", "'infinity'"),
    ] {
        sqlx::query(&format!("UPDATE public.{table} SET flow_saved_run_at=run_at,
            run_at={parked},claimed_until=NULL,claim_token=NULL WHERE public.flow_stream_prefix({key})=$1"))
            .bind(d.prefix()).execute(&mut **tx).await.map_err(storage)?;
    }
    Ok(())
}

#[derive(Default)]
struct DigestRows {
    hash: Sha256,
    count: i64,
}

impl DigestRows {
    fn push(&mut self, row: &str) {
        self.count += 1;
        self.hash.update((row.len() as u64).to_be_bytes());
        self.hash.update(row.as_bytes());
    }
    fn finish(self, relation: &str) -> Inventory {
        Inventory {
            relation: relation.to_owned(),
            rows: self.count,
            digest: self.hash.finalize().into(),
        }
    }
}

pub(super) async fn copy(
    source: &mut Tx,
    target: &mut Tx,
    d: &Decision,
) -> Result<Vec<Inventory>, FlowError> {
    // All moving rows are immutable after the fence. No shard-wide snapshot
    // or table locks are needed. Keep JSON text (including JSON number syntax).
    let mut manifest = Vec::new();
    for (table, query) in queries(source, d).await? {
        let table = table.as_str();
        let mut rows = sqlx::query_scalar::<_, String>(&query)
            .bind(d.prefix())
            .fetch(&mut **source);
        let mut digest = DigestRows::default();
        loop {
            let mut batch = Vec::new();
            let mut bytes = 0;
            while batch.len() < 256 && bytes < 1_048_576 {
                let Some(row) = rows.try_next().await.map_err(storage)? else {
                    break;
                };
                bytes += row.len();
                batch.push(row);
            }
            if batch.is_empty() {
                break;
            }
            sqlx::query("INSERT INTO public.flow_transfer_stage(transfer,relation,ordinal,body)
                SELECT $1,$2,$3::bigint+n,body FROM unnest($4::text[]) WITH ORDINALITY AS r(body,n)")
                .bind(d.transfer).bind(table).bind(digest.count).bind(&batch)
                .execute(&mut **target).await.map_err(storage)?;
            for row in batch {
                digest.push(&row);
            }
        }
        manifest.push(digest.finish(table));
    }
    Ok(manifest)
}

pub(super) async fn verify_stage(tx: &mut Tx, d: &Decision) -> Result<(), FlowError> {
    sqlx::query("LOCK TABLE public.flow_transfer_stage IN SHARE MODE")
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    let total: i64 =
        sqlx::query_scalar("SELECT count(*) FROM public.flow_transfer_stage WHERE transfer=$1")
            .bind(d.transfer)
            .fetch_one(&mut **tx)
            .await
            .map_err(storage)?;
    if total != d.manifest.iter().map(|m| m.rows).sum::<i64>() {
        return Err(invalid());
    }
    if d.online {
        return super::online::verify_stage(tx, d).await;
    }
    for entry in &d.manifest {
        let mut digest = DigestRows::default();
        let mut rows = sqlx::query_as::<_, (i64, String)>(
            "SELECT ordinal,body FROM public.flow_transfer_stage
            WHERE transfer=$1 AND relation=$2 ORDER BY ordinal",
        )
        .bind(d.transfer)
        .bind(&entry.relation)
        .fetch(&mut **tx);
        while let Some((n, row)) = rows.try_next().await.map_err(storage)? {
            digest.push(&row);
            if n != digest.count {
                return Err(invalid());
            }
        }
        if digest.finish(&entry.relation) != *entry {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(super) fn view_name(name: &str) -> Result<&str, FlowError> {
    let name = name.strip_prefix("public.").unwrap_or(name);
    if name.is_empty()
        || name.len() > 63
        || !name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        || name.starts_with("flow_")
    {
        return Err(invalid());
    }
    Ok(name)
}

pub(super) async fn queries(
    source: &mut Tx,
    d: &Decision,
) -> Result<Vec<(String, String)>, FlowError> {
    sqlx::raw_sql(
        "SET LOCAL TIME ZONE 'UTC'; SET LOCAL DateStyle='ISO, YMD';
        SET LOCAL bytea_output='hex'; SET LOCAL extra_float_digits=3;",
    )
    .execute(&mut **source)
    .await
    .map_err(storage)?;
    let mut relations = vec![
        (
            "events",
            "aggregate_id",
            "aggregate_type,aggregate_id,sequence",
        ),
        ("flow_log", "aggregate_id", "tx,position"),
        (
            "flow_transfer_progress",
            "aggregate_id",
            "aggregate_type,aggregate_id,sequence",
        ),
        ("flow_checkpoints", "", "name"),
        (
            "flow_commands",
            "aggregate_id",
            "aggregate_type,aggregate_id,command_id",
        ),
        ("flow_sagas", "correlation_id", "id"),
        (
            "flow_history",
            "public.flow_subject_stream(subject_id)",
            "id",
        ),
        ("flow_waits", "aggregate_id", "instance_id"),
        ("flow_deadlines", "owner_id", "id"),
        ("flow_view_rows", "view_id", "view_table,view_id"),
    ];
    if sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.aggregate_snapshots') IS NOT NULL")
        .fetch_one(&mut **source)
        .await
        .map_err(storage)?
    {
        relations.push((
            "aggregate_snapshots",
            "aggregate_id",
            "aggregate_type,aggregate_id",
        ));
    }
    if messaging(source).await? {
        relations.push(("flow_outbox", "", "id"));
        relations.push(("flow_inbox", "", "origin,id"));
    }
    let mut queries = Vec::new();
    let views: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT view_table FROM public.flow_view_rows
        WHERE public.flow_stream_prefix(view_id)=$1 ORDER BY view_table",
    )
    .bind(d.prefix())
    .fetch_all(&mut **source)
    .await
    .map_err(storage)?;
    let names = views
        .iter()
        .map(|name| format!("view:{name}"))
        .collect::<Vec<_>>();
    for name in &names {
        relations.push((name, "view_id", "view_id"));
    }
    for (table, key, order) in relations {
        let filter = if table == "flow_checkpoints" {
            "partition_count IS NOT NULL AND $1::text IS NOT NULL".to_owned()
        } else if key.is_empty() {
            "flow_moving AND $1::text IS NOT NULL".to_owned()
        } else {
            format!("public.flow_stream_prefix({key})=$1")
        };
        let relation = if let Some(view) = table.strip_prefix("view:") {
            view_name(view)?
        } else {
            table
        };
        // Checkpoint positions and failures continue changing after the
        // fence. Only immutable registration metadata belongs in the seal.
        let query = if table == "flow_checkpoints" {
            format!(
                "SELECT row_to_json(t)::text AS body FROM (SELECT name,partition_count,routing_version,
                generation,source_type,view_table,projection_revision,event_types,partitions_ready
                FROM public.flow_checkpoints WHERE {filter}) t ORDER BY name"
            )
        } else {
            format!(
                "SELECT row_to_json(t)::text AS body FROM public.{relation} t WHERE {filter} ORDER BY {order}"
            )
        };
        queries.push((table.to_owned(), query));
    }
    Ok(queries)
}
