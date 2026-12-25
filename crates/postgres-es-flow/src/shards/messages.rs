//! One-message delivery between trusted, fixed primaries. Keep both ledgers
//! indefinitely as keys. Retire completed messages before workflow erasure.
mod recovery;
use super::{Router, Shard, invalid, valid};
use chrono::Utc;
use cqrs_es_flow::{
    FlowError,
    workflow::{RemoteCommand, StepCtx},
};
pub(super) use recovery::verify_schema;
pub use recovery::{InboxSeal, fence_messages, resume_messages};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgConnection, PgPool, Row, types::Json};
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

impl Message {
    pub(super) fn validate(
        &self,
        home: &str,
        destination: &str,
        id: Uuid,
        instance: Uuid,
        transition: i64,
    ) -> Result<(), FlowError> {
        if self.version != 1
            || self.origin != home
            || self.destination != destination
            || self.id != id
            || self.instance != instance
            || u64::try_from(transition) != Ok(self.transition)
            || StepCtx::transition_command_id(instance, self.transition, 0) != id
            || self.workflow.trim().is_empty()
            || self.step.trim().is_empty()
            || self.command.kind.trim().is_empty()
            || self.command.cause == Some(id)
        {
            return Err(FlowError::InvalidRemoteCommand("invalid envelope".into()));
        }
        if serde_json::to_vec(self)?.len() > 65_536 {
            return Err(FlowError::InvalidRemoteCommand(
                "serialized envelope exceeds 65536 bytes".into(),
            ));
        }
        Ok(())
    }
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

async fn route(conn: &mut PgConnection, id: &str, local: bool) -> Result<Shard, FlowError> {
    // Require a preconfigured group on the correct side. Independent streams
    // have no tenant association and cannot participate in these workflows.
    let key = prefix(id)?;
    if !key.starts_with('g') {
        return Err(invalid());
    }
    if local && crate::restore::restore_pending(conn).await? {
        return Err(FlowError::Invalid(crate::restore::RESTORE_PENDING.into()));
    }
    let row = sqlx::query(
        "SELECT shard,system_id,db_name FROM flow_message_routes
         WHERE prefix=$1 AND local_owner=$2 AND
           CASE WHEN $2 THEN public.flow_lock_message_owner($1) ELSE true END",
    )
    .bind(key)
    .bind(local)
    .fetch_optional(conn)
    .await
    .map_err(FlowError::storage)?
    .ok_or_else(invalid)?;
    Ok(Shard {
        name: row.try_get("shard").map_err(FlowError::storage)?,
        system: row.try_get("system_id").map_err(FlowError::storage)?,
        database: row.try_get("db_name").map_err(FlowError::storage)?,
    })
}

pub(crate) async fn enqueue(
    conn: &mut PgConnection,
    instance: Uuid,
    transition: i64,
    workflow: String,
    step: &str,
    command: RemoteCommand,
) -> Result<(), FlowError> {
    if command.kind.trim().is_empty() {
        return Err(FlowError::InvalidRemoteCommand(
            "command kind is empty".into(),
        ));
    }
    for (field, id) in [("source", &command.source), ("target", &command.target)] {
        if !prefix(id).is_ok_and(|key| key.starts_with('g')) {
            return Err(FlowError::InvalidRemoteCommand(format!(
                "invalid {field} group ID"
            )));
        }
    }
    if !sqlx::query_scalar::<_, bool>(
        "SELECT to_regclass('public.flow_message_routes') IS NOT NULL",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(super::storage)?
    {
        return Err(FlowError::InvalidRemoteCommand(
            "cross-shard messaging is not installed".into(),
        ));
    }
    let origin = route(conn, &command.source, true).await?;
    let local_target: bool =
        sqlx::query_scalar("SELECT local_owner FROM flow_message_routes WHERE prefix=$1")
            .bind(prefix(&command.target)?)
            .fetch_one(&mut *conn)
            .await
            .map_err(super::storage)?;
    if local_target {
        let installed: bool = sqlx::query_scalar(
            "SELECT to_regprocedure('public.flow_relocated_pair(text,text)') IS NOT NULL",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(super::storage)?;
        if !installed
            || !sqlx::query_scalar::<_, bool>("SELECT public.flow_relocated_pair($1,$2)")
                .bind(prefix(&command.source)?)
                .bind(prefix(&command.target)?)
                .fetch_one(&mut *conn)
                .await
                .map_err(super::storage)?
        {
            return Err(invalid());
        }
    }
    let destination = route(conn, &command.target, local_target).await?;
    let number = u64::try_from(transition).map_err(|_| invalid())?;
    let id = StepCtx::transition_command_id(instance, number, 0);
    let message = Message {
        version: 1,
        id,
        instance,
        workflow,
        origin_history: (origin.system, origin.database),
        destination_history: (destination.system, destination.database),
        step: step.into(),
        transition: number,
        origin: origin.name,
        destination: destination.name,
        command,
    };
    message.validate(
        &message.origin,
        &message.destination,
        id,
        instance,
        transition,
    )?;
    sqlx::query("INSERT INTO flow_outbox(id,instance_id,transition,destination,message) VALUES($1,$2,$3,$4,$5)")
        .bind(id).bind(instance).bind(transition).bind(&message.destination).bind(Json(&message))
        .execute(conn).await.map_err(FlowError::storage)?;
    Ok(())
}

/// Resolve only the expected instance and message. A pending outcome is
/// unknown even after expiry. Missing evidence is an error.
pub async fn reply(pool: &PgPool, instance: Uuid, id: Uuid) -> Result<Option<Reply>, FlowError> {
    let (transition, result): (i64, Option<Json<Reply>>) = sqlx::query_as(
        "SELECT transition,reply FROM flow_outbox WHERE instance_id=$1 AND id=$2 AND NOT erased",
    )
    .bind(instance)
    .bind(id)
    .fetch_one(pool)
    .await
    .map_err(FlowError::storage)?;
    if StepCtx::transition_command_id(
        instance,
        u64::try_from(transition).map_err(|_| invalid())?,
        0,
    ) != id
    {
        return Err(invalid());
    }
    Ok(result.map(|v| v.0))
}

impl<T> Router<T> {
    /// One-time bootstrap. Install with a trusted schema owner on a fresh
    /// fixed deployment, then keep the routing table immutable.
    pub async fn install_messages(&self, name: &str) -> Result<(), FlowError> {
        let pool = self.stores.get(name).ok_or_else(invalid)?.pool();
        let mut tx = pool.begin().await.map_err(FlowError::storage)?;
        sqlx::raw_sql(concat!(
            include_str!("messages.sql"),
            "\n",
            include_str!("message_limits.sql"),
            "\n",
            include_str!("message_recovery.sql")
        ))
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
    /// Each router admits four calls per destination. False means busy or idle.
    /// After twelve attempts use [pending] and [redrive] to investigate and
    /// resume the original intent.
    pub async fn dispatch(
        &self,
        home: &str,
        destination: &str,
        receiver: &impl Receiver,
    ) -> Result<bool, FlowError> {
        let source = self.stores.get(home).ok_or_else(invalid)?.pool();
        let target = self.stores.get(destination).ok_or_else(invalid)?.pool();
        let Ok(_permit) = self
            .delivery_slots
            .get(destination)
            .ok_or_else(invalid)?
            .try_acquire()
        else {
            return Ok(false);
        };
        let Some(message) = self.claim(source, home, destination).await? else {
            return Ok(false);
        };
        if !receiver.accepts(&message) {
            return Err(invalid());
        }
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(4),
            self.deliver(target, &message, receiver),
        )
        .await
        .map_err(FlowError::storage)??;
        acknowledge(source, &message, outcome).await?;
        Ok(true)
    }

    async fn verify_receiver(
        &self,
        conn: &mut PgConnection,
        message: &Message,
    ) -> Result<(), FlowError> {
        let destination = route(conn, &message.command.target, true).await?;
        let origin = route(
            conn,
            &message.command.source,
            message.origin == message.destination,
        )
        .await?;
        verify_identity(
            &origin,
            &self.map.shards[&message.origin],
            &message.origin_history,
        )?;
        verify_identity(
            &destination,
            &self.map.shards[&message.destination],
            &message.destination_history,
        )?;
        Ok(())
    }

    async fn deliver(
        &self,
        target: &PgPool,
        message: &Message,
        receiver: &impl Receiver,
    ) -> Result<Reply, FlowError> {
        let home = &message.origin;
        let id = message.id;
        let mut tx = target.begin().await.map_err(FlowError::storage)?;
        self.verify_receiver(&mut tx, message).await?;
        let fresh = sqlx::query(
            "INSERT INTO flow_inbox(origin,id,message) VALUES($1,$2,$3)
                               ON CONFLICT (origin,id) DO NOTHING",
        )
        .bind(home)
        .bind(id)
        .bind(Json(message))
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
                // A refusal is durable, but partial business writes must not be.
                let mut effect = tx.begin().await.map_err(FlowError::storage)?;
                let result = receiver.apply(&mut effect, message).await?;
                if result == Reply::Applied {
                    effect.commit().await.map_err(FlowError::storage)?;
                } else {
                    effect.rollback().await.map_err(FlowError::storage)?;
                }
                result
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
                WHERE origin=$1 AND id=$2 AND message=$3 AND NOT erased",
            )
            .bind(home)
            .bind(id)
            .bind(Json(message))
            .fetch_one(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
            saved
        };
        tx.commit().await.map_err(FlowError::storage)?;
        Ok(outcome)
    }
}

// The persisted history pair keeps the version 1 wire format.
fn verify_identity(
    actual: &Shard,
    pinned: &Shard,
    (system, database): &(i64, String),
) -> Result<(), FlowError> {
    if actual != pinned || actual.system != *system || &actual.database != database {
        return Err(invalid());
    }
    Ok(())
}

impl<T> Router<T> {
    async fn claim(
        &self,
        source: &PgPool,
        home: &str,
        destination: &str,
    ) -> Result<Option<Message>, FlowError> {
        let mut tx = source.begin().await.map_err(FlowError::storage)?;
        let claimed = sqlx::query(
            "WITH due AS (SELECT id FROM flow_outbox WHERE destination=$1 AND reply IS NULL AND NOT erased
             AND attempts < attempt_limit AND ready_at<=statement_timestamp()
             ORDER BY ready_at,id LIMIT 1 FOR UPDATE SKIP LOCKED)
             UPDATE flow_outbox o SET ready_at=clock_timestamp()+(5+random()*5)*interval '1 second',
             attempts=attempts+1 FROM due WHERE o.id=due.id
             RETURNING o.id,o.instance_id,o.transition,o.message",
        )
        .bind(destination)
        .fetch_optional(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        let Some(row) = claimed else {
            tx.commit().await.map_err(FlowError::storage)?;
            return Ok(None);
        };
        // Charge malformed rows against their lease too, so a poison row
        // cannot continually win the due queue ahead of healthy work.
        let checked = self.check_claim(&mut tx, home, destination, &row).await;
        tx.commit().await.map_err(FlowError::storage)?;
        checked.map(Some)
    }

    async fn check_claim(
        &self,
        conn: &mut PgConnection,
        home: &str,
        destination: &str,
        row: &sqlx::postgres::PgRow,
    ) -> Result<Message, FlowError> {
        let Json(message): Json<Message> = row.try_get("message").map_err(|_| invalid())?;
        if !self.map.shards.contains_key(destination) {
            return Err(invalid());
        }
        message.validate(
            home,
            destination,
            row.try_get("id").map_err(super::storage)?,
            row.try_get("instance_id").map_err(super::storage)?,
            row.try_get("transition").map_err(super::storage)?,
        )?;
        let local = route(conn, &message.command.source, true).await?;
        let remote = route(conn, &message.command.target, home == destination).await?;
        verify_identity(&local, &self.map.shards[home], &message.origin_history)?;
        verify_identity(
            &remote,
            &self.map.shards[destination],
            &message.destination_history,
        )?;
        Ok(message)
    }
}

/// Payload-free inspection of an unresolved command.
#[derive(Debug)]
pub struct Pending {
    /// Original command ID, including on manual retries.
    pub id: Uuid,
    /// Correlation key on the home primary.
    pub instance: Uuid,
    /// Number of claims, including interrupted deliveries.
    pub attempts: i64,
    /// True only after the final lease has elapsed without a reply.
    pub exhausted: bool,
}

/// Inspect up to 100 unresolved commands on a trusted operator connection.
/// Continue with [pending_page] using the last ID in this page.
pub async fn pending(pool: &PgPool, destination: &str) -> Result<Vec<Pending>, FlowError> {
    pending_page(pool, destination, None).await
}

/// Continue an operator scan after the last returned message ID. Use a
/// stopped dispatcher for a complete restore inventory.
pub async fn pending_page(
    pool: &PgPool,
    destination: &str,
    after: Option<Uuid>,
) -> Result<Vec<Pending>, FlowError> {
    let rows = sqlx::query_as::<_, (Uuid, Uuid, i64, bool)>(
        "SELECT id,instance_id,attempts,
          attempts>=attempt_limit AND ready_at<=statement_timestamp() AS exhausted
         FROM flow_outbox WHERE destination=$1 AND reply IS NULL AND NOT erased
         AND ($2::uuid IS NULL OR id>$2) ORDER BY id LIMIT 100",
    )
    .bind(destination)
    .bind(after)
    .fetch_all(pool)
    .await
    .map_err(super::storage)?;
    Ok(rows
        .into_iter()
        .map(|(id, instance, attempts, exhausted)| Pending {
            id,
            instance,
            attempts,
            exhausted,
        })
        .collect())
}

/// Grant one additional attempt after investigating an exhausted command.
/// A concurrent acknowledgement or another operator wins at most once.
/// Expiry still applies at first admission. This cannot override a reply.
pub async fn redrive(pool: &PgPool, observed: &Pending) -> Result<bool, FlowError> {
    if !observed.exhausted {
        return Ok(false);
    }
    let mut tx = pool.begin().await.map_err(super::storage)?;
    lock_execution(&mut tx, observed.instance).await?;
    let result = sqlx::query(
        "UPDATE flow_outbox SET attempt_limit=attempt_limit+1
         WHERE id=$1 AND instance_id=$2 AND attempts=$3 AND attempts=attempt_limit
         AND NOT erased AND reply IS NULL AND ready_at<=statement_timestamp() AND NOT flow_restore_pending()",
    )
    .bind(observed.id)
    .bind(observed.instance)
    .bind(observed.attempts)
    .execute(&mut *tx)
    .await
    .map_err(super::storage)?;
    tx.commit().await.map_err(super::storage)?;
    Ok(result.rows_affected() == 1)
}

// Use the same lock order as finish_step and the operator path. Replies
// record facts only. They never advance or resurrect a timed-out execution.
async fn lock_execution(conn: &mut PgConnection, instance: Uuid) -> Result<(), FlowError> {
    sqlx::query("SELECT id FROM flow_sagas WHERE id=$1 FOR UPDATE")
        .bind(instance)
        .fetch_one(conn)
        .await
        .map_err(super::storage)?;
    Ok(())
}

async fn acknowledge(source: &PgPool, message: &Message, outcome: Reply) -> Result<(), FlowError> {
    let mut tx = source.begin().await.map_err(super::storage)?;
    lock_execution(&mut tx, message.instance).await?;
    sqlx::query(
        "UPDATE flow_outbox SET reply=$3 WHERE id=$1 AND message=$2
         AND instance_id=$4 AND transition=$5 AND NOT erased
         AND (reply IS NULL OR reply=$3) RETURNING id",
    )
    .bind(message.id)
    .bind(Json(message))
    .bind(Json(outcome))
    .bind(message.instance)
    .bind(i64::try_from(message.transition).map_err(|_| invalid())?)
    .fetch_one(&mut *tx)
    .await
    .map_err(super::storage)?;
    tx.commit().await.map_err(super::storage)
}
