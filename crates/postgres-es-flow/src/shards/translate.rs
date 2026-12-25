//! Translate in a private savepoint before granting and repeat atomically
//! with the B owner insert. A failed trial cannot publish any runtime rows.
use super::super::messages::{Message, Reply};
use super::{Decision, Endpoint, Tx, invalid, storage, transfer};
use cqrs_es_flow::FlowError;
use sqlx::{Row, types::Json};

async fn route(tx: &mut Tx, d: &Decision, target: &Endpoint, local: bool) -> Result<(), FlowError> {
    if transfer::messaging(tx).await? {
        sqlx::query(
            "UPDATE public.flow_message_routes SET prefix=$2,shard=$3,system_id=$4,
            db_name=$5,local_owner=$6 WHERE prefix=$1 RETURNING prefix",
        )
        .bind(d.prefix())
        .bind(format!("{}/{}", d.owner, d.generation + 1))
        .bind(&target.0.name)
        .bind(target.0.system)
        .bind(&target.0.database)
        .bind(local)
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
    }
    sqlx::query("UPDATE public.flow_transfer_gate SET prefix=$1,closed=false,retired=NOT $2,translating=NULL WHERE singleton")
        .bind(format!("{}/{}", d.owner, d.generation + 1))
        .bind(local)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    Ok(())
}

pub(super) async fn resume(tx: &mut Tx, source: bool, d: &Decision) -> Result<(), FlowError> {
    sqlx::query("UPDATE public.flow_transfer_gate SET closed=false")
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    if transfer::messaging(tx).await? {
        sqlx::query(
            "UPDATE public.flow_outbox SET ready_at=flow_saved_ready_at,flow_saved_ready_at=NULL
                     WHERE flow_saved_ready_at IS NOT NULL AND NOT erased",
        )
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    }
    if source && d.phase != super::Phase::Planned {
        for (table, key, status) in [
            ("flow_sagas", "correlation_id", "running"),
            ("flow_deadlines", "owner_id", "delivering"),
        ] {
            sqlx::query(&format!(
                "UPDATE public.{table} SET run_at=flow_saved_run_at,flow_saved_run_at=NULL,
                claimed_until=CASE WHEN status='{status}' THEN '-infinity'::timestamptz END
                WHERE public.flow_stream_prefix({key})=$1"
            ))
            .bind(d.prefix())
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
        }
        sqlx::query("UPDATE public.flow_transfer_progress SET departing=false WHERE departing AND public.flow_stream_prefix(aggregate_id)=$1")
            .bind(d.prefix())
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
    }
    Ok(())
}

async fn mapping(tx: &mut Tx, d: &Decision) -> Result<(), FlowError> {
    sqlx::raw_sql("SET LOCAL search_path=pg_catalog,pg_temp,public;
        CREATE TEMP TABLE m_route(src text,dest text) ON COMMIT DROP;
        CREATE TEMP TABLE m_xid(src xid8 PRIMARY KEY,dst xid8 UNIQUE) ON COMMIT DROP;
        CREATE OR REPLACE FUNCTION pg_temp.m_key(k text) RETURNS text LANGUAGE sql STABLE AS $$
            SELECT CASE WHEN public.flow_stream_prefix(k)=src THEN dest||'/'||split_part(k,'/',3) ELSE k END FROM m_route
        $$;").execute(&mut **tx).await.map_err(storage)?;
    sqlx::query("INSERT INTO m_route VALUES($1,$2)")
        .bind(d.prefix())
        .bind(format!("{}/{}", d.owner, d.generation + 1))
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    Ok(())
}

// Free stable UUIDs for a future return. Only the private transaction
// holding the closed gate may relocate retained evidence. The sealed
// stage (or online spool) remains sufficient for forward recovery.
pub(super) async fn depart(tx: &mut Tx, d: &Decision, target: &Endpoint) -> Result<(), FlowError> {
    sqlx::query(
        "UPDATE public.flow_transfer_gate SET translating=pg_current_xact_id()
        WHERE closed AND prefix=$1 RETURNING singleton",
    )
    .bind(d.prefix())
    .fetch_one(&mut **tx)
    .await
    .map_err(storage)?;
    let messages = transfer::messaging(tx).await?;
    for (table, key) in [
        ("flow_outbox", ""),
        ("flow_inbox", ""),
        ("flow_history", "public.flow_subject_stream(subject_id)"),
        ("flow_waits", "aggregate_id"),
        ("flow_deadlines", "owner_id"),
        ("flow_sagas", "correlation_id"),
    ] {
        let filter = if key.is_empty() {
            if !messages {
                continue;
            }
            "flow_owned AND flow_moving AND $1::text IS NOT NULL".to_owned()
        } else {
            format!("public.flow_stream_prefix({key})=$1")
        };
        let archived = sqlx::query(&format!(
            "WITH archived AS (DELETE FROM public.{table} WHERE {filter} RETURNING *)
             INSERT INTO public.flow_transfer_archive SELECT $2,'{table}',to_jsonb(t) FROM archived t"
        ))
        .bind(d.prefix())
        .bind(d.transfer)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
        let sealed = d
            .manifest
            .iter()
            .find(|item| item.relation == table)
            .ok_or_else(invalid)?
            .rows;
        // A colocated exchange contributes both halves to the seal.
        // Only the moving half belongs in the archive.
        let stationary = if key.is_empty() {
            sqlx::query_scalar::<_, i64>(&format!(
                "SELECT count(*) FROM public.{table} WHERE flow_moving"
            ))
            .fetch_one(&mut **tx)
            .await
            .map_err(storage)?
        } else {
            0
        };
        if archived.rows_affected() as i64 + stationary != sealed {
            return Err(invalid());
        }
    }
    route(tx, d, target, false).await?;
    if messages {
        mapping(tx, d).await?;
        rebind_local(tx).await?;
    }
    Ok(())
}

async fn prepare(tx: &mut Tx, d: &Decision, target: &Endpoint) -> Result<(), FlowError> {
    mapping(tx, d).await?;
    for item in &d.manifest {
        let table = item.relation.as_str();
        let key = match table {
            "events"
            | "flow_log"
            | "flow_commands"
            | "flow_waits"
            | "flow_transfer_progress"
            | "aggregate_snapshots" => "aggregate_id",
            "flow_view_rows" => "view_id",
            "flow_sagas" => "correlation_id",
            "flow_deadlines" => "owner_id",
            "flow_checkpoints" | "flow_history" | "flow_outbox" | "flow_inbox" => "",
            name if name.starts_with("view:") => continue,
            _ => return Err(invalid()),
        };
        sqlx::query(&format!("CREATE TEMP TABLE m_{table} ON COMMIT DROP AS SELECT
            (json_populate_record(NULL::public.{table},body::json)).* FROM public.flow_transfer_stage
            WHERE transfer=$1 AND relation=$2 ORDER BY ordinal"))
            .bind(d.transfer).bind(table).execute(&mut **tx).await.map_err(storage)?;
        if !key.is_empty() {
            sqlx::query(&format!("UPDATE m_{table} SET {key}=pg_temp.m_key({key})"))
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
        }
    }
    // The outer transaction already holds an xid (witness FOR UPDATE).
    // It pins xmin below every allocation until all imports commit together.
    let ids: Vec<String> =
        sqlx::query_scalar("SELECT tx::text FROM m_flow_log l GROUP BY l.tx ORDER BY l.tx")
            .fetch_all(&mut **tx)
            .await
            .map_err(storage)?;
    if !ids.is_empty() {
        let mut allocator = target.1.acquire().await.map_err(storage)?;
        for src in ids {
            let dst: String = sqlx::query_scalar(
                "SELECT pg_current_xact_id()::text FROM pg_control_system()
                WHERE system_identifier=$1 AND current_database()=$2",
            )
            .bind(target.0.system)
            .bind(&target.0.database)
            .fetch_one(&mut *allocator)
            .await
            .map_err(storage)?;
            sqlx::query("INSERT INTO m_xid VALUES($1::text::xid8,$2::text::xid8)")
                .bind(src)
                .bind(dst)
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
        }
    }
    Ok(())
}

pub(super) async fn import(tx: &mut Tx, d: &Decision, target: &Endpoint) -> Result<(), FlowError> {
    transfer::verify_stage(tx, d).await?;
    // A first matcher normally initializes at the readable head. Create
    // it before inserting history so it cannot jump over a late wake.
    crate::subscription::ensure_checkpoint(tx, cqrs_es_flow::worker::WAITS_SUBSCRIPTION).await?;
    prepare(tx, d, target).await?;
    if transfer::messaging(tx).await? {
        sqlx::query(
            "CREATE TEMP TABLE m_peers ON COMMIT DROP AS SELECT * FROM public.flow_message_routes",
        )
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    }
    route(tx, d, target, true).await?;
    sqlx::raw_sql(include_str!("translate.sql"))
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    for item in &d.manifest {
        let table = item.relation.as_str();
        if let Some(view) = table.strip_prefix("view:") {
            let name = transfer::view_name(view)?;
            let inserted = sqlx::query(&format!(
                "INSERT INTO public.{name}(view_id,version,payload)
                SELECT v.view_id,v.version,p.payload FROM public.flow_transfer_stage s
                CROSS JOIN LATERAL json_populate_record(NULL::public.{name},s.body::json) p
                JOIN m_flow_view_rows v ON v.view_id=pg_temp.m_key(p.view_id)
                AND v.view_table=$3 AND v.version=p.version WHERE s.transfer=$1 AND s.relation=$2"
            ))
            .bind(d.transfer)
            .bind(table)
            .bind(view)
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
            let count: i64 =
                sqlx::query_scalar("SELECT count(*) FROM m_flow_view_rows WHERE view_table=$1")
                    .bind(view)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(storage)?;
            if inserted.rows_affected() != item.rows as u64 || count != item.rows {
                return Err(invalid());
            }
        } else if table == "aggregate_snapshots" {
            sqlx::query(
                "INSERT INTO public.aggregate_snapshots SELECT * FROM m_aggregate_snapshots",
            )
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
        }
    }
    // Compare typed rows, ignoring only regenerated keys.
    for (table, key, omit) in [
        ("events", "aggregate_id", ""),
        ("flow_commands", "aggregate_id", "tx"),
        ("flow_sagas", "correlation_id", ""),
        (
            "flow_history",
            "public.flow_subject_stream(subject_id)",
            "id",
        ),
        ("flow_waits", "aggregate_id", ""),
        ("flow_deadlines", "owner_id", ""),
        ("flow_view_rows", "view_id", ""),
        ("flow_transfer_progress", "aggregate_id", ""),
        ("aggregate_snapshots", "aggregate_id", ""),
    ] {
        if !d.manifest.iter().any(|i| i.relation == table) {
            continue;
        }
        let mismatch: bool = sqlx::query_scalar(&format!(
            "WITH expected AS (SELECT to_jsonb(t)-'{omit}' AS row FROM m_{table} t),
             actual AS (SELECT to_jsonb(t)-'{omit}' AS row FROM public.{table} t
                WHERE public.flow_stream_prefix({key})=(SELECT dest FROM m_route))
             SELECT EXISTS(TABLE expected EXCEPT ALL TABLE actual)
                 OR EXISTS(TABLE actual EXCEPT ALL TABLE expected)"
        ))
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
        if mismatch {
            return Err(FlowError::Invalid(format!(
                "transfer reconciliation failed for {table}"
            )));
        }
    }
    if transfer::messaging(tx).await? {
        sqlx::raw_sql(include_str!("rebind.sql"))
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
        rebind_local(tx).await?;
    } else if d.manifest.iter().any(|i| i.relation == "flow_outbox") {
        return Err(invalid());
    }
    Ok(())
}

async fn rebind_local(tx: &mut Tx) -> Result<(), FlowError> {
    sqlx::raw_sql(include_str!("local_routes.sql"))
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    let orders = sqlx::query(
        "SELECT o.id,o.instance_id,o.transition,o.message,o.reply,o.destination,a.shard AS home
         FROM public.flow_outbox o LEFT JOIN public.flow_message_routes a
           ON a.local_owner AND a.prefix=public.flow_stream_prefix(public.flow_subject_stream(o.instance_id))
           AND a.prefix=public.flow_stream_prefix(o.message#>>'{command,source}')
         WHERE o.flow_moving AND NOT o.erased",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(storage)?;
    for row in orders {
        let Json(message): Json<Message> = row.try_get("message").map_err(storage)?;
        let _: Option<Json<Reply>> = row.try_get("reply").map_err(storage)?;
        message.validate(
            row.try_get("home").map_err(storage)?,
            row.try_get("destination").map_err(storage)?,
            row.try_get("id").map_err(storage)?,
            row.try_get("instance_id").map_err(storage)?,
            row.try_get("transition").map_err(storage)?,
        )?;
    }
    Ok(())
}
