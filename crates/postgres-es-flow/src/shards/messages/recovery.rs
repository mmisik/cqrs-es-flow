//! Operator-only recovery. The latest seal belongs outside both databases.
use super::{Message, Router, invalid};
use crate::shards::storage;
use cqrs_es_flow::FlowError;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Row, types::Json};
use uuid::Uuid;

/// Check the exact trigger functions and event masks as well as the
/// non-deferrable key used by ON CONFLICT. Also called at restore cutover.
pub(in crate::shards) async fn verify_schema(conn: &mut PgConnection) -> Result<(), FlowError> {
    let valid: bool = sqlx::query_scalar(include_str!("verify.sql"))
        .fetch_one(conn)
        .await
        .map_err(storage)?;
    if !valid {
        return Err(FlowError::Invalid(
            "missing message recovery guards, inbox key or outbox attempt limit".into(),
        ));
    }
    Ok(())
}

/// Checkpoint for a stopped destination. Keep the latest seal independently
/// of the backup. A restored database cannot attest to its own completeness.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InboxSeal {
    fence: Uuid,
    system: i64,
    database: String,
    digest: [u8; 32],
}

async fn inspect(conn: &mut PgConnection, fence: Uuid) -> Result<InboxSeal, FlowError> {
    verify_schema(conn).await?;
    let (system, database) = sqlx::query_as::<_, (i64, String)>(
        "SELECT system_identifier, current_database()::text FROM pg_control_system()
         WHERE NOT pg_is_in_recovery() AND NOT flow_restore_pending()",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(storage)?;
    let mut digest = Sha256::new();
    let mut rows = sqlx::query_as::<_, (String, bool)>(
        "SELECT jsonb_build_array(origin,id,message,reply,erased)::text,
           reply IS NOT NULL AND (erased OR reply IN ('\"Applied\"','\"Rejected\"','\"Expired\"'))
         FROM public.flow_inbox ORDER BY origin COLLATE \"C\",id",
    )
    .fetch(conn);
    while let Some((row, complete)) = rows.try_next().await.map_err(storage)? {
        if !complete {
            return Err(FlowError::Invalid("incomplete destination reply".into()));
        }
        digest.update((row.len() as u64).to_be_bytes());
        digest.update(row.as_bytes());
    }
    Ok(InboxSeal {
        fence,
        system,
        database,
        digest: digest.finalize().into(),
    })
}

/// Drain ledger writers and close admission before taking a backup. Repeating
/// while closed returns the same fence. Never use a seal produced from the
/// restored copy as proof. Stop workers and operators before maintenance.
pub async fn fence_messages(pool: &PgPool) -> Result<InboxSeal, FlowError> {
    let mut tx = pool.begin().await.map_err(storage)?;
    let fence = sqlx::query_scalar(
        "UPDATE public.flow_message_gate SET fence=coalesce(fence,gen_random_uuid())
         WHERE singleton RETURNING fence",
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(storage)?;
    tx.commit().await.map_err(storage)?;
    // Commit the fence even when a damaged ledger cannot be inspected.
    let mut tx = pool.begin().await.map_err(storage)?;
    sqlx::query("SELECT FROM public.flow_message_gate WHERE singleton AND fence=$1 FOR SHARE")
        .bind(fence)
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?;
    let seal = inspect(&mut tx, fence).await?;
    tx.commit().await.map_err(storage)?;
    Ok(seal)
}

/// Reopen only an intact, fenced checkpoint matching the externally retained
/// seal. Requires an isolated recovery and the same physical primary history.
pub async fn resume_messages(pool: &PgPool, expected: &InboxSeal) -> Result<(), FlowError> {
    let mut tx = pool.begin().await.map_err(storage)?;
    sqlx::query("SELECT FROM public.flow_message_gate WHERE singleton AND fence=$1 FOR UPDATE")
        .bind(expected.fence)
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?;
    if inspect(&mut tx, expected.fence).await? != *expected {
        return Err(FlowError::Invalid(
            "destination evidence differs from the trusted checkpoint".into(),
        ));
    }
    sqlx::query("UPDATE public.flow_message_gate SET fence=NULL WHERE singleton")
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
    tx.commit().await.map_err(storage)
}

impl<T> Router<T> {
    /// Recover one old outbox row using the exact stored reply on a newer
    /// destination. Never admit a new command. Keep dispatchers stopped until
    /// all restored rows have been reconciled, including exhausted commands.
    pub async fn recover_reply(
        &self,
        home: &str,
        instance: Uuid,
        id: Uuid,
    ) -> Result<super::Reply, FlowError> {
        let source = self.stores.get(home).ok_or_else(invalid)?.pool();
        let mut tx = source.begin().await.map_err(storage)?;
        let row = sqlx::query(
            "SELECT id,instance_id,transition,message,destination FROM flow_outbox
            WHERE id=$1 AND instance_id=$2 AND NOT erased",
        )
        .bind(id)
        .bind(instance)
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?;
        let destination: String = row.try_get("destination").map_err(storage)?;
        let target = self.stores.get(&destination).ok_or_else(invalid)?.pool();
        let message = self.check_claim(&mut tx, home, &destination, &row).await?;
        tx.commit().await.map_err(storage)?;
        let mut tx = target.begin().await.map_err(storage)?;
        self.verify_receiver(&mut tx, &message).await?;
        let Json(reply): Json<super::Reply> = sqlx::query_scalar(
            "SELECT reply FROM flow_inbox WHERE origin=$1 AND id=$2 AND NOT erased AND message=$3",
        )
        .bind(home)
        .bind(id)
        .bind(Json(&message))
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?;
        tx.commit().await.map_err(storage)?;
        super::acknowledge(source, &message, reply.clone()).await?;
        Ok(reply)
    }

    /// Remove message content after successful workflow completion. Retain
    /// both keys forever. Repeat after any uncertain commit. Once every
    /// message is retired, erase the workflow and its diagnostics separately.
    pub async fn retire_message(
        &self,
        home: &str,
        instance: Uuid,
        id: Uuid,
    ) -> Result<(), FlowError> {
        let source = self.stores.get(home).ok_or_else(invalid)?.pool();
        // An acknowledged, completed execution cannot be restarted by an
        // operator. Its saga row cannot be pruned while this intent is live.
        let row = sqlx::query(
            "SELECT o.id,o.instance_id,o.transition,o.message,o.destination,o.reply,o.erased,
             s.status='completed' AND NOT EXISTS (SELECT FROM flow_outbox p
               WHERE p.instance_id=o.instance_id AND p.reply IS NULL) AS settled
             FROM flow_outbox o LEFT JOIN flow_sagas s ON s.id=o.instance_id
             WHERE o.id=$1 AND o.instance_id=$2 AND o.reply IS NOT NULL",
        )
        .bind(id)
        .bind(instance)
        .fetch_one(source)
        .await
        .map_err(storage)?;

        if row.try_get::<bool, _>("erased").map_err(storage)? {
            return Ok(());
        }
        if row.try_get::<Option<bool>, _>("settled").map_err(storage)? != Some(true) {
            return Err(FlowError::Invalid(
                "workflow reconciliation is incomplete".into(),
            ));
        }
        let destination: String = row.try_get("destination").map_err(storage)?;
        let reply: Json<super::Reply> = row.try_get("reply").map_err(storage)?;
        let message: Message = {
            let mut tx = source.begin().await.map_err(storage)?;
            let m = self.check_claim(&mut tx, home, &destination, &row).await?;
            tx.commit().await.map_err(storage)?;
            m
        };
        let target = self.stores.get(&destination).ok_or_else(invalid)?.pool();
        let mut tx = target.begin().await.map_err(storage)?;
        self.verify_receiver(&mut tx, &message).await?;
        // Destination first. A delayed attempt can never create a fresh key,
        // even if we lose this commit response before scrubbing the home row.
        let erased: bool = sqlx::query_scalar(
            "SELECT erased FROM flow_inbox WHERE origin=$1 AND id=$2
             AND (erased OR (message=$3 AND reply=$4)) FOR UPDATE",
        )
        .bind(home)
        .bind(id)
        .bind(Json(&message))
        .bind(&reply)
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?;
        if !erased {
            sqlx::query(
                "UPDATE flow_inbox SET erased=true,message='null',reply='null'
                WHERE origin=$1 AND id=$2 RETURNING id",
            )
            .bind(home)
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?;
        }
        tx.commit().await.map_err(storage)?;
        sqlx::query(
            "UPDATE flow_outbox SET erased=true,message='null',reply='null',
            attempts=0,ready_at='-infinity',attempt_limit=12
            WHERE id=$1 AND instance_id=$2 AND message=$3 AND reply=$4 AND NOT erased RETURNING id",
        )
        .bind(id)
        .bind(instance)
        .bind(Json(&message))
        .bind(reply)
        .fetch_one(source)
        .await
        .map_err(storage)?;
        Ok(())
    }
}
