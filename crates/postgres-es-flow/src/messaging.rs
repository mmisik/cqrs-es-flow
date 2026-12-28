//! Opt-in transactional integration messaging. Call [`migrate`] separately from
//! [`crate::migrate`], or [`migrate_outbox`] for a publisher that only stages messages.
//! The application owns retention and erasure of these tables.
//! Stage on [`crate::PgTx`] inside a subscription, or use [`PgOutbox`] on another caller-owned
//! transaction. Never hold that transaction open while publishing to the broker.

use cqrs_es_flow::{
    FlowError,
    messaging::{
        Envelope, Inbox, InboxTransaction, Outbox, Publication, Registry, Relay, Reservation,
        Violation, encode_checked,
    },
};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use std::time::Duration;
use uuid::Uuid;

mod commands;
pub use commands::Commands;
pub use migrations::migrate_commands;
mod migrations;
pub use migrations::{
    OUTBOX_SCHEMA, SCHEMA, migrate, migrate_inbox, migrate_outbox, migrate_violations,
    verify_outbox,
};

/// Relay and inbox for an application's messaging database.
#[derive(Clone, Debug)]
pub struct PgMessaging(pub PgPool);

/// Borrow the connection inside a caller-owned transaction, including an inbox handler.
pub struct PgOutbox<'a>(pub &'a mut PgConnection);

impl Outbox for crate::PgTx {
    async fn stage(
        &mut self,
        registry: &impl Registry,
        message: &Envelope,
    ) -> Result<(), FlowError> {
        PgOutbox(self.sqlx()).stage(registry, message).await
    }
}

pub(crate) async fn record_violation(
    conn: &mut PgConnection,
    violation: &Violation<'_>,
) -> Result<bool, FlowError> {
    let event = violation.event;
    let sequence = i64::try_from(event.sequence)
        .map_err(|_| FlowError::Invalid("event sequence too large".into()))?;
    let result = sqlx::query(
        "INSERT INTO flow_integration_violations
             (subscription,aggregate_type,aggregate_id,sequence,event_type,reason,event_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",
    )
    .bind(violation.subscription)
    .bind(&event.aggregate_type)
    .bind(&event.aggregate_id)
    .bind(sequence)
    .bind(&event.event_type)
    .bind(violation.reason)
    .bind(event.event_id)
    .execute(conn)
    .await
    .map_err(FlowError::storage)?;
    Ok(result.rows_affected() == 1)
}

impl Outbox for PgOutbox<'_> {
    async fn stage(
        &mut self,
        registry: &impl Registry,
        message: &Envelope,
    ) -> Result<(), FlowError> {
        let bytes = encode_checked(registry, message)?;
        let inserted = sqlx::query(
            "INSERT INTO flow_integration_outbox (logical_id,message_id,body)
             VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
        )
        .bind(message.logical_id)
        .bind(message.id)
        .bind(&bytes)
        .execute(&mut *self.0)
        .await
        .map_err(FlowError::storage)?
        .rows_affected();
        if inserted == 0 {
            let same = sqlx::query_scalar::<_, bool>(
                "SELECT body=$2 FROM flow_integration_outbox WHERE logical_id=$1",
            )
            .bind(message.logical_id)
            .bind(&bytes)
            .fetch_optional(&mut *self.0)
            .await
            .map_err(FlowError::storage)?;
            if same != Some(true) {
                return Err(FlowError::Invalid("outbox identity conflict".into()));
            }
        }
        Ok(())
    }
}

fn millis(duration: Duration) -> Result<i64, FlowError> {
    i64::try_from(duration.as_nanos().div_ceil(1_000_000))
        .map_err(|_| FlowError::Invalid("messaging duration too large".into()))
}

impl Relay for PgMessaging {
    async fn claim(&self, lease: Duration) -> Result<Option<Publication>, FlowError> {
        if lease.is_zero() {
            return Err(FlowError::Invalid("empty publication lease".into()));
        }
        let token = Uuid::new_v4();
        let row = sqlx::query_as::<_, (Uuid, Uuid, i64, Vec<u8>)>(
            "WITH next AS (
                SELECT logical_id FROM flow_integration_outbox
                WHERE published_at IS NULL AND ready_at <= statement_timestamp()
                ORDER BY ready_at, logical_id LIMIT 1 FOR UPDATE SKIP LOCKED
             )
             UPDATE flow_integration_outbox o SET token=$1, attempts=attempts+1,
                 ready_at=clock_timestamp()+$2::bigint * interval '1 millisecond'
             FROM next WHERE o.logical_id=next.logical_id
             RETURNING o.logical_id, message_id, attempts, body",
        )
        .bind(token)
        .bind(millis(lease)?)
        .fetch_optional(&self.0)
        .await
        .map_err(FlowError::storage)?;
        Ok(
            row.map(|(logical_id, message_id, attempts, bytes)| Publication {
                message_id,
                logical_id,
                token,
                attempt: u32::try_from(attempts).unwrap_or(u32::MAX),
                bytes,
            }),
        )
    }

    async fn finish(
        &self,
        claim: &Publication,
        retry_after: Option<Duration>,
    ) -> Result<(), FlowError> {
        let result = sqlx::query(
            "UPDATE flow_integration_outbox SET token=NULL,
                published_at=CASE WHEN $3::bigint IS NULL THEN clock_timestamp() END,
                ready_at=clock_timestamp()+coalesce($3::bigint,0) * interval '1 millisecond'
             WHERE logical_id=$1 AND token=$2 AND published_at IS NULL AND ready_at>clock_timestamp()"
        ).bind(claim.logical_id).bind(claim.token).bind(retry_after.map(millis).transpose()?)
            .execute(&self.0).await.map_err(FlowError::storage)?;
        if result.rows_affected() != 1 {
            return Err(FlowError::ClaimLost);
        }
        Ok(())
    }
}

/// Transaction holding both deduplication keys until effects have committed.
pub struct PgInboxTx(Transaction<'static, Postgres>);

impl InboxTransaction for PgInboxTx {
    type Connection = PgConnection;

    fn connection(&mut self) -> &mut PgConnection {
        &mut self.0
    }
    async fn commit(mut self) -> Result<(), FlowError> {
        // PostgreSQL accepts COMMIT in an aborted transaction as ROLLBACK.
        // Surface a swallowed statement error before the broker can be acked.
        sqlx::query("SELECT 1")
            .execute(&mut *self.0)
            .await
            .map_err(FlowError::storage)?;
        self.0.commit().await.map_err(FlowError::storage)
    }
    async fn rollback(self) -> Result<(), FlowError> {
        self.0.rollback().await.map_err(FlowError::storage)
    }
}

impl Inbox for PgMessaging {
    type Tx = PgInboxTx;

    async fn reserve(
        &self,
        consumer: &str,
        message: &Envelope,
        bytes: &[u8],
    ) -> Result<Reservation<PgInboxTx>, FlowError> {
        let mut tx = self.0.begin().await.map_err(FlowError::storage)?;
        let wire = Sha256::digest(bytes);
        let receipt = sqlx::query(
            "INSERT INTO flow_integration_receipts (consumer,message_id,wire_hash)
             VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
        )
        .bind(consumer)
        .bind(message.id)
        .bind(&wire[..])
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        if receipt.rows_affected() == 0 {
            let same = sqlx::query_scalar::<_, bool>(
                "SELECT wire_hash=$3 FROM flow_integration_receipts WHERE consumer=$1 AND message_id=$2"
            ).bind(consumer).bind(message.id).bind(&wire[..])
                .fetch_one(&mut *tx).await.map_err(FlowError::storage)?;
            tx.rollback().await.map_err(FlowError::storage)?;
            return Ok(if same {
                Reservation::Duplicate
            } else {
                Reservation::Conflict
            });
        }

        // A business resend may legitimately change delivery and tracing metadata.
        let key = Sha256::digest(message.key.as_bytes());
        let mut payload = message.payload.clone();
        payload.sort_all_objects();
        let command = Sha256::digest(serde_json::to_vec(&(
            &message.source,
            &message.route,
            &message.kind,
            message.version,
            payload,
        ))?);
        let operation = sqlx::query(
            "INSERT INTO flow_integration_inbox (consumer,key_hash,command_hash)
             VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
        )
        .bind(consumer)
        .bind(&key[..])
        .bind(&command[..])
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        if operation.rows_affected() == 1 {
            return Ok(Reservation::New(PgInboxTx(tx)));
        }
        let same = sqlx::query_scalar::<_, bool>(
            "SELECT command_hash=$3 FROM flow_integration_inbox WHERE consumer=$1 AND key_hash=$2",
        )
        .bind(consumer)
        .bind(&key[..])
        .bind(&command[..])
        .fetch_one(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        if same {
            tx.commit().await.map_err(FlowError::storage)?;
            Ok(Reservation::Duplicate)
        } else {
            tx.rollback().await.map_err(FlowError::storage)?;
            Ok(Reservation::Conflict)
        }
    }
}
mod health;
pub use health::{SubscriptionStatus, subscription_health};
pub mod publication;
