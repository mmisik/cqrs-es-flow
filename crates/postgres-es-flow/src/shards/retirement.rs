//! Private operator maintenance for a fixed pair. Control commits last.
use super::{
    Authority, Decision, Phase, Tx, begin, invalid, online, read, storage, transfer, verify,
};
use chrono::{DateTime, Utc};
use cqrs_es_flow::FlowError;
use futures::TryStreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::types::Json;
use std::{collections::BTreeMap, time::Duration};
use uuid::Uuid;

/// A source spool. Use discard_online separately after reconciliation.
#[derive(Debug, Serialize)]
pub struct Spool {
    /// Capture ID, including an ungranted capture.
    pub transfer: Uuid,
    /// True after irrevocable source commit.
    pub sealed: bool,
    /// Base and journal records.
    pub rows: i64,
    /// Logical bytes including record overhead.
    pub bytes: i64,
}

/// Operator dry run. Counts exclude permanent coverage and command keys.
#[derive(Debug, Serialize)]
pub struct Retirement {
    /// Completed or cancelled move.
    pub transfer: Uuid,
    /// Departed generation. Cancellation retires only staging.
    pub generation: Option<i64>,
    /// Control clock when publication was recorded.
    pub recorded_at: DateTime<Utc>,
    /// Durable control receipt, present only after both data commits.
    pub cleared_at: Option<DateTime<Utc>>,
    /// Rows still eligible for removal or scrubbing by relation.
    pub remaining: BTreeMap<String, i64>,
    /// Rows removed or scrubbed by this invocation, excluding prior attempts.
    pub affected: BTreeMap<String, i64>,
}

/// Inventory for the supplied installation and ownership decision.
#[derive(Debug, Serialize)]
pub struct RetirementInventory {
    /// Terminal transfers in publication order.
    pub transfers: Vec<Retirement>,
    /// An outstanding capture blocks all retirement.
    pub spool: Option<Spool>,
    /// Staged rows by transfer, including unfinished online copies.
    pub stages: BTreeMap<Uuid, i64>,
}

pub(super) async fn record(c: &mut Tx, d: &Decision) -> Result<(), FlowError> {
    if d.stopped && !d.transfer.is_nil() && matches!(d.phase, Phase::Active | Phase::Cancelled) {
        // An idempotent recovery must never reset a retention clock or receipt.
        sqlx::query(
            "INSERT INTO public.flow_retirements AS r(transfer,decision) VALUES($1,$2)
            ON CONFLICT(transfer) DO UPDATE SET decision=r.decision
            WHERE r.decision=excluded.decision RETURNING transfer",
        )
        .bind(d.transfer)
        .bind(Json(d))
        .fetch_one(&mut **c)
        .await
        .map_err(storage)?;
    }
    Ok(())
}

type Entry = (Json<Decision>, DateTime<Utc>, Option<DateTime<Utc>>);

async fn entries(c: &mut Tx, id: Option<Uuid>) -> Result<Vec<Entry>, FlowError> {
    sqlx::query_as(
        "SELECT decision,recorded_at,cleared_at FROM public.flow_retirements
        WHERE ($1::uuid IS NULL OR transfer=$1) AND transfer=(decision->>'transfer')::uuid
        ORDER BY recorded_at,transfer",
    )
    .bind(id)
    .fetch_all(&mut **c)
    .await
    .map_err(storage)
}

// Choose the original source from the historical decision, even on a return.
fn sides<'a>(
    a: &'a mut Tx,
    b: &'a mut Tx,
    current: &Decision,
    d: &Decision,
) -> Result<(&'a mut Tx, &'a mut Tx), FlowError> {
    if d.generation <= 0
        || d.installation != current.installation
        || d.systems != current.systems
        || d.owner != current.owner
        || !d.stopped
        || !d.systems[1..].contains(&d.source)
        || d.transfer.is_nil()
        || d.progress() > current.progress()
        || (d.progress() == current.progress() && d != current)
        || (d.generation == current.generation && d.source != current.source)
        || ((current.generation - d.generation) % 2 == 0) != (current.source == d.source)
        || !matches!(d.phase, Phase::Active | Phase::Cancelled)
        || (d.phase == Phase::Active && (d.generation <= 1 || d.manifest.is_empty()))
    {
        return Err(invalid());
    }
    let source_a = (d.source == d.systems[1]) == (d.phase == Phase::Cancelled);
    Ok(if source_a { (a, b) } else { (b, a) })
}

async fn inspect(
    src: &mut Tx,
    dst: &mut Tx,
    entry: &Entry,
    execute: bool,
) -> Result<Retirement, FlowError> {
    let (Json(d), recorded_at, cleared_at) = entry;
    let mut remaining = BTreeMap::new();
    let generation = (d.phase == Phase::Active).then_some(d.generation - 1);
    let mut relations = vec![("flow_transfer_stage", "transfer", false)];
    if generation.is_some() {
        relations.push(("flow_transfer_archive", "transfer", false));
        for item in &d.manifest {
            if let Some(view) = item.relation.strip_prefix("view:") {
                relations.push((transfer::view_name(view)?, "view_id", true));
            }
        }
        relations.push(("flow_view_rows", "view_id", true));
        if d.manifest
            .iter()
            .any(|m| m.relation == "aggregate_snapshots")
        {
            relations.push(("aggregate_snapshots", "aggregate_id", true));
        }
        relations.push(("events", "aggregate_id", true));
        relations.push(("flow_log", "aggregate_id", true));
    }
    let prefix = format!("{}/{}", d.owner, d.generation - 1);
    if generation.is_some() {
        let covered: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM public.flow_transfer_progress
            WHERE departing AND public.flow_stream_prefix(aggregate_id)=$1",
        )
        .bind(&prefix)
        .fetch_one(&mut **src)
        .await
        .map_err(storage)?;
        if !d
            .manifest
            .iter()
            .any(|m| m.relation == "flow_log" && m.rows == covered)
        {
            return Err(invalid());
        }
        if execute {
            sqlx::query("INSERT INTO public.flow_retirement_gate VALUES(pg_current_xact_id(),$1)")
                .bind(&prefix)
                .execute(&mut **src)
                .await
                .map_err(storage)?;
        }
    }
    for (table, key, routed) in relations {
        let tx = if table == "flow_transfer_stage" {
            &mut *dst
        } else {
            &mut *src
        };
        let mut filter = if routed {
            format!("public.flow_stream_prefix({key})=$1")
        } else {
            "transfer=$1".to_owned()
        };
        let mut action = format!("DELETE FROM public.{table}");
        if table == "flow_log" {
            filter.push_str(" AND (NOT erased OR payload<>'{}' OR metadata<>'{}')");
            action = "UPDATE public.flow_log SET erased=true,payload='{}',metadata='{}'".into();
        }
        let sql = if execute {
            format!(
                "WITH removed AS ({action} WHERE {filter} RETURNING 1) SELECT count(*) FROM removed"
            )
        } else {
            format!("SELECT count(*) FROM public.{table} WHERE {filter}")
        };
        let query = sqlx::query_scalar::<_, i64>(&sql);
        let query = if routed {
            query.bind(&prefix)
        } else {
            query.bind(d.transfer)
        };
        let rows = query.fetch_one(&mut **tx).await.map_err(storage)?;
        remaining.insert(table.to_owned(), rows);
    }
    if execute && generation.is_some() {
        sqlx::query("DELETE FROM public.flow_retirement_gate WHERE worker=pg_current_xact_id()")
            .execute(&mut **src)
            .await
            .map_err(storage)?;
    }
    Ok(Retirement {
        affected: BTreeMap::new(),
        transfer: d.transfer,
        generation,
        recorded_at: *recorded_at,
        cleared_at: *cleared_at,
        remaining,
    })
}

impl Authority {
    async fn maintenance(&self, d: &Decision) -> Result<(Tx, Tx, Tx), FlowError> {
        if d.generation <= 0
            || !d.stopped
            || d.systems != self.systems()
            || !matches!(d.phase, Phase::Active | Phase::Cancelled)
        {
            return Err(invalid());
        }
        let mut c = begin(&self.control).await?;
        if read(&mut c).await? != *d {
            return Err(invalid());
        }
        let mut a = begin(&self.a).await?;
        let mut b = begin(&self.b).await?;
        for (tx, system) in [(&mut a, d.systems[1]), (&mut b, d.systems[2])] {
            if read(tx).await? != *d {
                return Err(invalid());
            }
            verify(tx, system, d).await?;
        }
        Ok((c, a, b))
    }

    /// Dry run with no writes. Retry after recovering any uncertain decision.
    pub async fn retirement_inventory(
        &self,
        d: &Decision,
    ) -> Result<RetirementInventory, FlowError> {
        let (mut c, mut a, mut b) = self.maintenance(d).await?;
        let mut stages = BTreeMap::<Uuid, i64>::new();
        let mut spool = None;
        for tx in [&mut a, &mut b] {
            let counts: Vec<(Uuid, i64)> = sqlx::query_as(
                "SELECT transfer,count(*) FROM public.flow_transfer_stage GROUP BY transfer",
            )
            .fetch_all(&mut **tx)
            .await
            .map_err(storage)?;
            for (id, count) in counts {
                *stages.entry(id).or_default() += count;
            }
            if online::has_head(tx).await? {
                if spool.is_some() {
                    return Err(invalid());
                }
                let (transfer,sealed,rows,bytes)=sqlx::query_as("SELECT transfer,sealed,count(n),coalesce(sum(cost),0)::bigint
                    FROM public.flow_online_head LEFT JOIN public.flow_online_rows ON true GROUP BY transfer,sealed")
                    .fetch_one(&mut **tx).await.map_err(storage)?;
                spool = Some(Spool {
                    transfer,
                    sealed,
                    rows,
                    bytes,
                });
            }
        }
        let mut transfers = Vec::new();
        for entry in entries(&mut c, None).await? {
            let (src, dst) = sides(&mut a, &mut b, d, &entry.0.0)?;
            transfers.push(inspect(src, dst, &entry, false).await?);
        }
        Ok(RetirementInventory {
            transfers,
            spool,
            stages,
        })
    }

    /// Retire one terminal transfer after the operator's minimum retention period.
    /// Retry the same ID with a fresh agreed decision after interruption. Never
    /// releases a live owner, command key, message key or coverage record.
    pub async fn retire_transfer(
        &self,
        d: &Decision,
        id: Uuid,
        minimum_age: Duration,
    ) -> Result<Retirement, FlowError> {
        let (mut c, mut a, mut b) = self.maintenance(d).await?;
        online::require_idle(&mut a).await?;
        online::require_idle(&mut b).await?;
        let entry = entries(&mut c, Some(id)).await?.pop().ok_or_else(invalid)?;
        let (src, dst) = sides(&mut a, &mut b, d, &entry.0.0)?;
        if entry.2.is_some() {
            let report = inspect(src, dst, &entry, false).await?;
            if report.remaining.values().any(|n| *n != 0) {
                return Err(invalid());
            }
            return Ok(report);
        }
        let age: i64 = sqlx::query_scalar(
            "SELECT floor(extract(epoch FROM clock_timestamp()-recorded_at))::bigint
            FROM public.flow_retirements WHERE transfer=$1",
        )
        .bind(id)
        .fetch_one(&mut *c)
        .await
        .map_err(storage)?;
        if u64::try_from(age).map_err(|_| invalid())?
            < minimum_age
                .as_secs()
                .saturating_add(u64::from(minimum_age.subsec_nanos() != 0))
        {
            return Err(FlowError::Invalid(
                "transfer retention window is open".into(),
            ));
        }
        let actions = inspect(src, dst, &entry, true).await?;
        let mut report = inspect(src, dst, &entry, false).await?;
        report.affected = actions.remaining;
        if report.remaining.values().any(|n| *n != 0) {
            return Err(invalid());
        }
        a.commit().await.map_err(storage)?;
        b.commit().await.map_err(storage)?;
        report.cleared_at = Some(
            sqlx::query_scalar(
                "UPDATE public.flow_retirements SET cleared_at=clock_timestamp(),evidence=$2
            WHERE transfer=$1 RETURNING cleared_at",
            )
            .bind(id)
            .bind(Json(&report.affected))
            .fetch_one(&mut *c)
            .await
            .map_err(storage)?,
        );
        c.commit().await.map_err(storage)?;
        Ok(report)
    }
}

// Exact, quiescent physical backup boundary. Keep the result off all three
// databases. Only hashes leave the database, never row images.
async fn seal_table(tx: &mut Tx, table: &str, hash: &mut Sha256) -> Result<(), FlowError> {
    hash.update((table.len() as u64).to_be_bytes());
    hash.update(table.as_bytes());
    let sql = format!(
        "SELECT sha256(convert_to(to_jsonb(t)::text,'UTF8')) AS h FROM public.{table} t ORDER BY h"
    );
    let mut rows = sqlx::query_scalar::<_, Vec<u8>>(&sql).fetch(&mut **tx);
    let mut count = 0u64;
    while let Some(row) = rows.try_next().await.map_err(storage)? {
        count += 1;
        hash.update(row);
    }
    hash.update(count.to_be_bytes());
    Ok(())
}

impl Authority {
    /// Seal an exact, offline restore point after all retirements. Keep this
    /// value and the decision independently. Renew after every move or erasure.
    pub async fn retirement_seal(&self, d: &Decision) -> Result<[u8; 32], FlowError> {
        let (mut c, mut a, mut b) = self.maintenance(d).await?;
        let mut hash = Sha256::new();
        let history = entries(&mut c, None).await?;
        if !d.transfer.is_nil() && !history.iter().any(|entry| &entry.0.0 == d) {
            return Err(invalid());
        }
        for entry in history {
            let (src, dst) = sides(&mut a, &mut b, d, &entry.0.0)?;
            if entry.2.is_none()
                || inspect(src, dst, &entry, false)
                    .await?
                    .remaining
                    .values()
                    .any(|n| *n != 0)
            {
                return Err(invalid());
            }
        }
        for tx in [&mut c, &mut a, &mut b] {
            sqlx::raw_sql(
                "SET LOCAL TIME ZONE 'UTC'; SET LOCAL DateStyle='ISO, YMD';
                SET LOCAL bytea_output='hex'; SET LOCAL extra_float_digits=3;",
            )
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
            seal_table(tx, "flow_authority", &mut hash).await?;
        }
        seal_table(&mut c, "flow_retirements", &mut hash).await?;
        for tx in [&mut a, &mut b] {
            online::require_idle(tx).await?;
            sqlx::query(
                "SELECT 1 WHERE NOT EXISTS(TABLE public.flow_transfer_stage)
                AND NOT EXISTS(TABLE public.flow_transfer_archive)
                AND NOT EXISTS(TABLE public.flow_online_cursor)
                AND NOT EXISTS(TABLE public.flow_retirement_gate)",
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(storage)?;
            for table in [
                "flow_owners",
                "flow_transfer_gate",
                "flow_transfer_progress",
                "flow_erasure_revision",
                "events",
                "flow_log",
                "flow_commands",
                "flow_checkpoints",
                "flow_sagas",
                "flow_history",
                "flow_waits",
                "flow_deadlines",
                "flow_view_rows",
            ] {
                seal_table(tx, table, &mut hash).await?;
            }
            if sqlx::query_scalar("SELECT to_regclass('public.aggregate_snapshots') IS NOT NULL")
                .fetch_one(&mut **tx)
                .await
                .map_err(storage)?
            {
                seal_table(tx, "aggregate_snapshots", &mut hash).await?;
            }
            if transfer::messaging(tx).await? {
                for table in ["flow_inbox", "flow_outbox", "flow_message_routes"] {
                    seal_table(tx, table, &mut hash).await?;
                }
            }
            let views: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT view_table COLLATE \"C\" FROM public.flow_view_rows ORDER BY 1",
            )
            .fetch_all(&mut **tx)
            .await
            .map_err(storage)?;
            for view in views {
                seal_table(tx, transfer::view_name(&view)?, &mut hash).await?;
            }
        }
        Ok(hash.finalize().into())
    }

    /// Reject a quarantined restore that differs from the independently
    /// retained boundary. Does not publish routes or authorize traffic.
    pub async fn verify_retirement_restore(
        &self,
        d: &Decision,
        expected: [u8; 32],
    ) -> Result<(), FlowError> {
        if self.retirement_seal(d).await? != expected {
            return Err(FlowError::Invalid("retirement restore mismatch".into()));
        }
        Ok(())
    }
}
