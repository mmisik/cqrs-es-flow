//! Resumable base and transactional change feed for a shared pair.
//! A is the sole writer until its durable generation change. All expensive
//! activation work happens before that point, inside the pause deadline.
use super::{
    Authority, Decision, Inventory, Phase, Tx, apply, begin, invalid, pinned, read, storage,
    transfer, translate, verify, write,
};
use cqrs_es_flow::FlowError;
use serde::{Deserialize, Serialize};
use sqlx::types::Json;
use std::time::Duration;
use uuid::Uuid;

/// Logical byte limits include 256 bytes of overhead per record.
/// Reserve additional physical space for indexes, WAL and temporary tables.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct CopyLimits {
    /// Maximum durable base on A.
    pub base_bytes: i64,
    /// Cumulative change journal, including before images and fencing.
    pub journal_bytes: i64,
    /// Maximum bytes per batch sent to B. Must accommodate one image pair.
    pub batch_bytes: i64,
    /// Sustained image bytes per second, with a burst of one batch.
    pub bytes_per_second: i64,
    /// Maximum time to prepare cutover before issuing the irreversible commit.
    pub pause_ms: u32,
}

/// Committed offsets on B. A zero lag is a sample, never a fence.
#[derive(Debug)]
pub struct CopyProgress {
    /// Number of base records left.
    pub remaining: i64,
    /// Journal records outstanding at the sampled frontier.
    pub lag: i64,
    /// Total records applied, including the base.
    pub copied: i64,
}

impl Decision {
    pub(super) fn online_activation(&self, id: Uuid) -> Result<Self, FlowError> {
        if !self.stopped
            || !matches!(self.phase, Phase::Active | Phase::Cancelled)
            || self.generation == i64::MAX
            || id == self.transfer
            || id.is_nil()
        {
            return Err(invalid());
        }
        let mut next = self.clone();
        next.transfer = id;
        next.phase = Phase::Granted;
        next.online = true;
        next.next(id)
    }
}

pub(super) async fn has_head(a: &mut Tx) -> Result<bool, FlowError> {
    sqlx::query_scalar("SELECT to_regclass('public.flow_online_head') IS NOT NULL")
        .fetch_one(&mut **a)
        .await
        .map_err(storage)
}

pub(super) async fn require_idle(a: &mut Tx) -> Result<(), FlowError> {
    if has_head(a).await? {
        return Err(invalid());
    }
    Ok(())
}

impl Authority {
    // The control row serializes all moves, including reverse direction.
    pub(super) fn direction(&self, d: &Decision) -> (&super::Endpoint, &super::Endpoint) {
        if d.source == self.a.0.system {
            (&self.a, &self.b)
        } else {
            (&self.b, &self.a)
        }
    }

    async fn locked(&self, d: &Decision, snapshot: bool) -> Result<(Tx, Tx, Tx), FlowError> {
        if d.systems != self.systems()
            || !d.stopped
            || !matches!(d.phase, Phase::Active | Phase::Cancelled)
        {
            return Err(invalid());
        }
        let mut c = begin(&self.control).await?;
        if read(&mut c).await? != *d {
            return Err(invalid());
        }
        let (src, dst) = self.direction(d);
        let mut a = if snapshot {
            pinned(src, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").await?
        } else {
            begin(src).await?
        };
        let mut b = begin(dst).await?;
        for (tx, system) in [(&mut a, src.0.system), (&mut b, dst.0.system)] {
            if read(tx).await? != *d {
                return Err(invalid());
            }
            verify(tx, system, d).await?;
        }
        Ok((c, a, b))
    }

    /// Start capture before opening the base snapshot. Keep the returned UUID
    /// with the original Active or Cancelled decision across coordinator restarts.
    pub async fn start_online(&self, d: &Decision, limits: CopyLimits) -> Result<Uuid, FlowError> {
        let id = Uuid::new_v4();
        d.online_activation(id)?;
        if limits.base_bytes <= 0
            || limits.journal_bytes <= 0
            || limits
                .base_bytes
                .checked_add(limits.journal_bytes)
                .is_none()
            || !(257..=16_777_216).contains(&limits.batch_bytes)
            || limits.bytes_per_second <= 0
            || limits.pause_ms == 0
            || limits.pause_ms > i32::MAX as u32
        {
            return Err(invalid());
        }
        let (_c, mut a, mut b) = self.locked(d, false).await?;
        require_idle(&mut b).await?;
        require_idle(&mut a).await?;
        sqlx::raw_sql(include_str!("online.sql"))
            .execute(&mut *a)
            .await
            .map_err(storage)?;
        sqlx::query("INSERT INTO public.flow_online_head(singleton,transfer,limits,ceiling,prefix) VALUES(true,$1,$2,$3,$4)")
            .bind(id).bind(Json(limits)).bind(limits.journal_bytes).bind(d.prefix()).execute(&mut *a).await.map_err(storage)?;
        for (relation, _) in transfer::queries(&mut a, d).await? {
            // Registration is immutable. Cursor changes become per-event
            // coverage under the checkpoint lock at the final fence.
            let key = match relation.as_str() {
                "flow_checkpoints" => continue,
                "flow_history" => "history",
                "flow_outbox" | "flow_inbox" => "message",
                "flow_deadlines" => "owner_id",
                "flow_sagas" => "correlation_id",
                "flow_view_rows" => "view_id",
                name if name.starts_with("view:") => "view_id",
                _ => "aggregate_id",
            };
            let table = match relation.strip_prefix("view:") {
                Some(name) => transfer::view_name(name)?,
                None => &relation,
            };
            sqlx::query(&format!("CREATE TRIGGER flow_online_record AFTER INSERT OR UPDATE OR DELETE ON public.{table}
                FOR EACH ROW EXECUTE FUNCTION public.flow_online_record('{relation}','{key}')"))
                .execute(&mut *a).await.map_err(storage)?;
        }
        a.commit().await.map_err(storage)?;
        Ok(id)
    }

    /// Recover the capture identifier after an uncertain start.
    pub async fn online_id(&self, d: &Decision) -> Result<Uuid, FlowError> {
        let (_c, mut a, _b) = self.locked(d, false).await?;
        let mut a = if d.online && !has_head(&mut a).await? {
            _b
        } else {
            a
        };
        sqlx::query_scalar("SELECT transfer FROM public.flow_online_head")
            .fetch_one(&mut *a)
            .await
            .map_err(storage)
    }

    /// Materialize a consistent base once and advance one bounded batch.
    /// Retry this method with the same ID after an uncertain response.
    pub async fn copy_online(&self, d: &Decision, id: Uuid) -> Result<CopyProgress, FlowError> {
        d.online_activation(id)?;
        let (_c, mut a, mut b) = self.locked(d, true).await?;
        let (limits, _) = head(&mut a, id, false).await?;
        if !sqlx::query_scalar("SELECT EXISTS(TABLE public.flow_online_base)")
            .fetch_one(&mut *a)
            .await
            .map_err(storage)?
        {
            let queries = transfer::queries(&mut a, d).await?;
            let mut n = 0i64;
            let mut remaining = limits.base_bytes;
            let mut names = Vec::new();
            for (name, q) in queries {
                (n, remaining) =
                    sqlx::query_as("SELECT * FROM public.flow_online_snapshot($1,$2,$3,$4,$5)")
                        .bind(q)
                        .bind(d.prefix())
                        .bind(&name)
                        .bind(n)
                        .bind(remaining)
                        .fetch_one(&mut *a)
                        .await
                        .map_err(storage)?;
                names.push(name);
            }
            sqlx::query("INSERT INTO public.flow_online_base SELECT true,tail,$1,$2 FROM public.flow_online_head")
                .bind(n).bind(names).execute(&mut *a).await.map_err(storage)?;
            a.commit().await.map_err(storage)?;
            a = begin(self.direction(d).0).await?;
        }
        let progress = batch(&mut a, &mut b, id, false).await?;
        b.commit().await.map_err(storage)?;
        Ok(progress)
    }

    /// Drain, reconcile and translate under one deadline. On uncertain commit
    /// call recover() before retrying. Never infer ownership from a timeout.
    pub async fn finish_online(&self, d: &Decision, id: Uuid) -> Result<Decision, FlowError> {
        let mut next = d.online_activation(id)?;
        let (mut c, mut a, mut b) = self.locked(d, false).await?;
        let (limits, _) = head(&mut a, id, false).await?;
        let budget = Duration::from_millis(limits.pause_ms.into());
        let deadline = tokio::time::Instant::now() + budget;
        tokio::time::timeout_at(deadline, async {
            for tx in [&mut a, &mut b, &mut c] {
                sqlx::query(&format!("SET LOCAL statement_timeout={}", limits.pause_ms))
                    .execute(&mut **tx)
                    .await
                    .map_err(storage)?;
            }
            for tx in [&mut a, &mut b] {
                sqlx::query(&format!(
                    "SET LOCAL idle_in_transaction_session_timeout={}",
                    limits.pause_ms
                ))
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
            }
            transfer::stop_messages(&mut a).await?;
            transfer::stop_messages(&mut b).await?;

            let mut fenced = d.clone();
            fenced.phase = Phase::Fenced;
            fenced.transfer = id;
            fenced.online = true;
            apply(&mut a, d.source, d, &fenced).await?;
            sqlx::query(
                "UPDATE public.flow_online_head SET sealed=true WHERE NOT overflow RETURNING tail",
            )
            .fetch_one(&mut *a)
            .await
            .map_err(storage)?;
            replay(&mut a, &mut b, &next).await?;
            next.manifest = inventory(&mut a, d).await?;
            if d.event_moves {
                if next.manifest.iter().any(|m| {
                    m.rows > 0
                        && !matches!(
                            m.relation.as_str(),
                            "events"
                                | "flow_log"
                                | "flow_commands"
                                | "flow_transfer_progress"
                                | "flow_checkpoints"
                        )
                }) {
                    return Err(invalid());
                }
                if transfer::messaging(&mut b).await?
                    && sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS(SELECT FROM public.flow_inbox WHERE flow_moving)
                        OR EXISTS(SELECT FROM public.flow_outbox WHERE flow_moving)",
                    )
                    .fetch_one(&mut *b)
                    .await
                    .map_err(storage)?
                {
                    return Err(invalid());
                }
            }
            fenced.manifest.clone_from(&next.manifest);
            apply(&mut b, next.source, d, &next).await?;
            translate::import(&mut b, &fenced, self.direction(d).1).await?;
            translate::depart(&mut a, &fenced, self.direction(d).1).await?;
            write(&mut a, &next).await?;
            write(&mut c, &next).await?;
            Ok::<_, FlowError>(())
        })
        .await
        .map_err(|_| FlowError::Invalid("online pause budget exhausted".into()))??;
        if tokio::time::Instant::now() >= deadline {
            return Err(invalid());
        }
        // No timeout can safely undo a COMMIT already dispatched. If B
        // aborts, A's sealed journal and decision drive forward recovery.
        a.commit().await.map_err(storage)?;
        b.commit().await.map_err(storage)?;
        super::retirement::record(&mut c, &next).await?;
        c.commit().await.map_err(storage)?;
        Ok(next)
    }
}

async fn head(a: &mut Tx, id: Uuid, sealed: bool) -> Result<(CopyLimits, i64), FlowError> {
    let (Json(limits), tail, overflow): (Json<CopyLimits>, i64, bool) = sqlx::query_as(
        "SELECT limits,tail,overflow FROM public.flow_online_head WHERE transfer=$1 AND sealed=$2",
    )
    .bind(id)
    .bind(sealed)
    .fetch_one(&mut **a)
    .await
    .map_err(storage)?;
    if overflow {
        return Err(FlowError::Invalid("online journal exhausted".into()));
    }
    Ok((limits, tail))
}

async fn batch(a: &mut Tx, b: &mut Tx, id: Uuid, sealed: bool) -> Result<CopyProgress, FlowError> {
    let (limits, tail) = head(a, id, sealed).await?;
    let (boundary, total): (i64, i64) =
        sqlx::query_as("SELECT boundary,total FROM public.flow_online_base")
            .fetch_one(&mut **a)
            .await
            .map_err(storage)?;
    let (mut copied, mut applied): (i64, i64) = sqlx::query_as(
        "INSERT INTO public.flow_online_cursor AS c VALUES($1,0,$2)
         ON CONFLICT(transfer) DO UPDATE SET copied=c.copied RETURNING copied,applied",
    )
    .bind(id)
    .bind(boundary)
    .fetch_one(&mut **b)
    .await
    .map_err(storage)?;
    let base = copied < total;
    if !(0..=total).contains(&copied)
        || !(boundary..=tail).contains(&applied)
        || (base && (sealed || applied != boundary))
    {
        return Err(invalid());
    }
    let (mut offset, end) = if base {
        (copied, total)
    } else {
        (applied, tail)
    };
    let mut bytes = 0;
    // Read metadata first so a single oversized row never crosses the wire.
    let sizes: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT n,cost FROM public.flow_online_rows
        WHERE base=$1 AND n>$2 AND n<=$3 ORDER BY n LIMIT 256",
    )
    .bind(base)
    .bind(offset)
    .bind(end)
    .fetch_all(&mut **a)
    .await
    .map_err(storage)?;
    for (n, cost) in sizes {
        if n != offset + 1 || cost < 256 {
            return Err(invalid());
        }
        if cost > limits.batch_bytes - bytes {
            break;
        }
        let (relation, prior, body): (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT relation,prior,body FROM public.flow_online_rows WHERE base=$1 AND n=$2",
        )
        .bind(base)
        .bind(n)
        .fetch_one(&mut **a)
        .await
        .map_err(storage)?;
        if 256 + prior.as_ref().map_or(0, String::len) + body.as_ref().map_or(0, String::len)
            != cost as usize
        {
            return Err(invalid());
        }
        if let Some(old) = prior {
            sqlx::query(
                "DELETE FROM public.flow_transfer_stage WHERE transfer=$1 AND relation=$2
                AND md5(body)=md5($3) AND body COLLATE \"C\"=$3 RETURNING ordinal",
            )
            .bind(id)
            .bind(&relation)
            .bind(old)
            .fetch_one(&mut **b)
            .await
            .map_err(storage)?;
        }
        if let Some(row) = body {
            sqlx::query("INSERT INTO public.flow_transfer_stage VALUES($1,$2,$3,$4)")
                .bind(id)
                .bind(&relation)
                .bind(if base { n } else { total + n })
                .bind(row)
                .execute(&mut **b)
                .await
                .map_err(storage)?;
        }
        bytes += cost;
        offset = n;
    }
    if bytes == 0 && offset != end {
        return Err(FlowError::Invalid(
            "missing or oversized online record".into(),
        ));
    }
    if base {
        copied = offset;
    } else {
        applied = offset;
    }
    sqlx::query("UPDATE public.flow_online_cursor SET copied=$2,applied=$3 WHERE transfer=$1")
        .bind(id)
        .bind(copied)
        .bind(applied)
        .execute(&mut **b)
        .await
        .map_err(storage)?;
    if bytes > 0 {
        tokio::time::sleep(Duration::from_secs_f64(
            bytes as f64 / limits.bytes_per_second as f64,
        ))
        .await;
    }
    Ok(CopyProgress {
        remaining: total - copied,
        lag: tail - applied,
        copied: copied + applied - boundary,
    })
}

pub(super) async fn replay(a: &mut Tx, b: &mut Tx, next: &Decision) -> Result<(), FlowError> {
    while batch(a, b, next.transfer, true).await?.lag != 0 {}
    Ok(())
}

// The replica has holes from deletes. Compare multisets of fixed-width row
// hashes, independent of physical order, with only counts and seals on the wire.
const DIGEST: &str =
    "SELECT count(*),sha256(coalesce(string_agg(h,''::bytea ORDER BY h),''::bytea))
    FROM (SELECT sha256(convert_to(body,'UTF8')) h FROM";

async fn inventory(a: &mut Tx, d: &Decision) -> Result<Vec<Inventory>, FlowError> {
    let names: Vec<String> = sqlx::query_scalar("SELECT relations FROM public.flow_online_base")
        .fetch_one(&mut **a)
        .await
        .map_err(storage)?;
    let queries = transfer::queries(a, d).await?;
    if queries.iter().map(|(name, _)| name).ne(&names) {
        return Err(invalid());
    }
    let mut manifest = Vec::new();
    for (relation, q) in queries {
        let (rows, digest): (i64, Vec<u8>) =
            sqlx::query_as(&format!("{DIGEST} ({q}) images) hashes"))
                .bind(d.prefix())
                .fetch_one(&mut **a)
                .await
                .map_err(storage)?;
        manifest.push(Inventory {
            relation,
            rows,
            digest: digest.try_into().map_err(|_| invalid())?,
        });
    }
    Ok(manifest)
}

pub(super) async fn verify_stage(b: &mut Tx, d: &Decision) -> Result<(), FlowError> {
    for item in &d.manifest {
        let (rows, digest): (i64, Vec<u8>) = sqlx::query_as(&format!(
            "{DIGEST} public.flow_transfer_stage WHERE transfer=$1 AND relation=$2) hashes"
        ))
        .bind(d.transfer)
        .bind(&item.relation)
        .fetch_one(&mut **b)
        .await
        .map_err(storage)?;
        if rows != item.rows || digest != item.digest {
            return Err(FlowError::Invalid(format!(
                "online mismatch for {}",
                item.relation
            )));
        }
    }
    Ok(())
}

impl Authority {
    /// Discard an ungranted private copy, or purge retained images once all
    /// three witnesses agree on activation. Never removes runtime rows.
    pub async fn discard_online(&self, d: &Decision, id: Uuid) -> Result<(), FlowError> {
        let (_c, mut a, mut b) = self.locked(d, false).await?;
        let sealed = d.online && d.transfer == id;
        if sealed {
            std::mem::swap(&mut a, &mut b);
        }
        sqlx::query("SELECT FROM public.flow_online_head WHERE transfer=$1 AND sealed=$2")
            .bind(id)
            .bind(sealed)
            .fetch_one(&mut *a)
            .await
            .map_err(storage)?;
        for table in ["flow_online_cursor", "flow_transfer_stage"] {
            sqlx::query(&format!("DELETE FROM public.{table} WHERE transfer=$1"))
                .bind(id)
                .execute(&mut *b)
                .await
                .map_err(storage)?;
        }
        // If interrupted here, B can still restart from the full base on A.
        b.commit().await.map_err(storage)?;
        sqlx::raw_sql(
            "DO $$ DECLARE t regclass; BEGIN
            FOR t IN SELECT tgrelid FROM pg_trigger
            WHERE tgfoid='public.flow_online_record()'::regprocedure AND tgparentid=0 LOOP
                EXECUTE format('DROP TRIGGER flow_online_record ON %s', t);
            END LOOP;
            END $$;
            DROP FUNCTION public.flow_online_record();
            DROP FUNCTION public.flow_online_snapshot(text,text,text,bigint,bigint);
            DROP TABLE public.flow_online_rows, public.flow_online_base, public.flow_online_head;",
        )
        .execute(&mut *a)
        .await
        .map_err(storage)?;
        a.commit().await.map_err(storage)
    }
}
