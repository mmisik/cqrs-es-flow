//! One-message delivery between trusted, fixed primaries. Keep both ledgers
//! indefinitely. No external effects, pruning, restore or route changes.
use super::{Router, invalid, valid};
use chrono::Utc;
use cqrs_es_flow::{
    FlowError,
    workflow::{RemoteCommand, StepCtx},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool, types::Json};
use uuid::Uuid;

/// Immutable envelope. The message ID doubles as the destination command ID.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Message {
    /// Wire version, currently 1.
    pub version: u8,
    /// Stable across attempts.
    pub id: Uuid,
    /// Workflow instance on the origin.
    pub instance: Uuid,
    /// Registered home workflow.
    pub workflow: String,
    /// Sending step name.
    pub step: String,
    /// Sending step's transition number.
    pub transition: u64,
    /// Home shard.
    pub origin: String,
    /// Receiving shard.
    pub destination: String,
    // Pin both physical histories in the durable envelope.
    origin_history: (i64, String),
    destination_history: (i64, String),
    /// Application command and scoped owners.
    pub command: RemoteCommand,
}

/// Final stored outcome. Transient errors roll back the inbox transaction.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Reply {
    /// The effect committed, including a successful no-op.
    Applied,
    /// A permanent business refusal.
    Rejected,
    /// First admission was too late. Replays always return the original decision.
    Expired,
}

/// Trusted application adapter. Authorize the exact tenant pair, step,
/// command version and payload before applying any effect.
pub trait Receiver: Sync {
    /// Only accepted commands may enter this handler's inbox.
    fn accepts(&self, message: &Message) -> bool;
    /// Use only this transaction, with no transaction control or external I/O.
    /// Return an error to roll back all writes and retry after the lease.
    fn apply(
        &self,
        conn: &mut PgConnection,
        message: &Message,
    ) -> impl Future<Output = Result<Reply, FlowError>> + Send;
}

fn prefix(id: &str) -> Result<&str, FlowError> {
    let (prefix, local) = id.rsplit_once('/').ok_or_else(invalid)?;
    if !valid(local) {
        return Err(invalid());
    }
    Ok(prefix)
}

async fn route(
    conn: &mut PgConnection,
    id: &str,
    local: bool,
) -> Result<(String, i64, String), FlowError> {
    // Require a preconfigured group on the correct side. Independent streams
    // have no tenant association and cannot participate in these workflows.
    let key = prefix(id)?;
    if !key.starts_with('g') {
        return Err(invalid());
    }
    sqlx::query_as(
        "SELECT shard,system_id,db_name FROM flow_message_routes
         WHERE prefix=$1 AND local_owner=$2 AND
           CASE WHEN $2 THEN public.flow_lock_message_owner($1) ELSE true END",
    )
    .bind(key)
    .bind(local)
    .fetch_optional(conn)
    .await
    .map_err(FlowError::storage)?
    .ok_or_else(invalid)
}

pub(crate) async fn enqueue(
    conn: &mut PgConnection,
    instance: Uuid,
    transition: i64,
    workflow: String,
    step: &str,
    command: RemoteCommand,
) -> Result<(), FlowError> {
    let (origin, os, odb) = route(conn, &command.source, true).await?;
    let (destination, ds, ddb) = route(conn, &command.target, false).await?;
    let number = u64::try_from(transition).map_err(|_| invalid())?;
    let id = StepCtx::transition_command_id(instance, number, 0);
    let message = Message {
        version: 1,
        id,
        instance,
        workflow,
        origin_history: (os, odb),
        destination_history: (ds, ddb),
        step: step.into(),
        transition: number,
        origin,
        destination,
        command,
    };
    if serde_json::to_vec(&message)?.len() > 65536 || message.command.kind.is_empty() {
        return Err(invalid());
    }
    sqlx::query("INSERT INTO flow_outbox(id,instance_id,transition,destination,message) VALUES($1,$2,$3,$4,$5)")
        .bind(id).bind(instance).bind(transition).bind(&message.destination).bind(Json(&message))
        .execute(conn).await.map_err(FlowError::storage)?;
    Ok(())
}

/// Resolve only the expected instance and message. A pending outcome is
/// unknown even after expiry. Missing evidence is an error.
pub async fn reply(pool: &PgPool, instance: Uuid, id: Uuid) -> Result<Option<Reply>, FlowError> {
    let result: Option<Json<Reply>> =
        sqlx::query_scalar("SELECT reply FROM flow_outbox WHERE instance_id=$1 AND id=$2")
            .bind(instance)
            .bind(id)
            .fetch_one(pool)
            .await
            .map_err(FlowError::storage)?;
    Ok(result.map(|v| v.0))
}

impl<T> Router<T> {
    /// One-time bootstrap. Install with a trusted schema owner on a fresh
    /// fixed deployment, then keep the routing table immutable.
    pub async fn install_messages(&self, name: &str) -> Result<(), FlowError> {
        let pool = self.stores.get(name).ok_or_else(invalid)?.pool();
        let mut tx = pool.begin().await.map_err(FlowError::storage)?;
        sqlx::raw_sql(include_str!("messages.sql"))
            .execute(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
        for p in self.map.routes.values() {
            let shard = self.map.shards.get(&p.shard).ok_or_else(invalid)?;
            sqlx::query("INSERT INTO flow_message_routes VALUES($1,$2,$3,$4,$5)")
                .bind(format!("{}/{}", p.owner.key(), p.generation))
                .bind(&p.shard)
                .bind(p.shard == name)
                .bind(shard.system)
                .bind(&shard.database)
                .execute(&mut *tx)
                .await
                .map_err(FlowError::storage)?;
        }
        tx.commit().await.map_err(FlowError::storage)
    }

    /// Try one due command. No source connection is held during delivery.
    /// Run separately per destination. Failure or cancellation leaves a
    /// jittered 5–10 second lease. Retries reuse the exact persisted envelope.
    pub async fn dispatch(
        &self,
        home: &str,
        destination: &str,
        receiver: &impl Receiver,
    ) -> Result<bool, FlowError> {
        if home == destination {
            return Err(invalid());
        }
        let source = self.stores.get(home).ok_or_else(invalid)?.pool();
        let target = self.stores.get(destination).ok_or_else(invalid)?.pool();
        let claimed: Option<(Uuid, Json<Message>)> = sqlx::query_as(
            "WITH due AS (SELECT id FROM flow_outbox WHERE destination=$1 AND reply IS NULL
             AND ready_at<=statement_timestamp() ORDER BY ready_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
             UPDATE flow_outbox o SET ready_at=clock_timestamp()+(5+random()*5)*interval '1 second',
             attempts=attempts+1 FROM due WHERE o.id=due.id RETURNING o.id,o.message")
            .bind(destination).fetch_optional(source).await.map_err(FlowError::storage)?;
        let Some((id, Json(message))) = claimed else {
            return Ok(false);
        };
        if message.version != 1
            || message.origin != home
            || message.destination != destination
            || message.id != id
            || StepCtx::transition_command_id(message.instance, message.transition, 0) != id
            || !receiver.accepts(&message)
        {
            return Err(invalid());
        }
        let mut tx = target.begin().await.map_err(FlowError::storage)?;
        let (dest, ds, ddb) = route(&mut tx, &message.command.target, true).await?;
        let (origin, os, odb) = route(&mut tx, &message.command.source, false).await?;
        if dest != destination
            || origin != home
            || message.origin_history != (os, odb)
            || message.destination_history != (ds, ddb)
            || self.map.shards[home].system != os
            || self.map.shards[destination].system != ds
            || self.map.shards[home].database != message.origin_history.1
            || self.map.shards[destination].database != message.destination_history.1
        {
            return Err(invalid());
        }
        let fresh = sqlx::query(
            "INSERT INTO flow_inbox(origin,id,message) VALUES($1,$2,$3)
                               ON CONFLICT DO NOTHING",
        )
        .bind(home)
        .bind(id)
        .bind(Json(&message))
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        let outcome = if fresh.rows_affected() == 1 {
            let now: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await
                .map_err(FlowError::storage)?;
            let result = if message.command.expires_at.is_some_and(|end| now >= end) {
                Reply::Expired
            } else {
                receiver.apply(&mut tx, &message).await?
            };
            sqlx::query("UPDATE flow_inbox SET reply=$3 WHERE origin=$1 AND id=$2")
                .bind(home)
                .bind(id)
                .bind(Json(&result))
                .execute(&mut *tx)
                .await
                .map_err(FlowError::storage)?;
            result
        } else {
            let Json(saved): Json<Reply> = sqlx::query_scalar(
                "SELECT reply FROM flow_inbox
                WHERE origin=$1 AND id=$2 AND message=$3",
            )
            .bind(home)
            .bind(id)
            .bind(Json(&message))
            .fetch_one(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
            saved
        };
        tx.commit().await.map_err(FlowError::storage)?;
        sqlx::query(
            "UPDATE flow_outbox SET reply=$3 WHERE id=$1 AND message=$2
                     AND (reply IS NULL OR reply=$3) RETURNING id",
        )
        .bind(id)
        .bind(Json(&message))
        .bind(Json(outcome))
        .fetch_one(source)
        .await
        .map_err(FlowError::storage)?;
        Ok(true)
    }
}
