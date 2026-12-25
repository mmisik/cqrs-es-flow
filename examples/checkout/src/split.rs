//! Opt-in two-primary checkout. Register this workflow instead of the local
//! checkout. Orders live on A and the simulated payment ledger lives on B.
use crate::domain::{Order, OrderCommand};
use chrono::{DateTime, Utc};
use cqrs_es_flow::{
    FlowError,
    prelude::*,
    workflow::{RemoteCommand, decode_adjacent, encode_adjacent},
};
use postgres_es_flow::shards::messages::{Message, Receiver, Reply, reply};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

/// The home workflow. All order commands use the local handle.
pub struct SplitCheckout {
    /// Pool on A.
    pub home: PgPool,
    /// Order command side on A.
    pub orders: Handle<Order>,
    /// Home timeout, also used as the remote charge admission deadline.
    pub window: chrono::Duration,
}

/// Immutable order details carried through recovery.
#[derive(Serialize, Deserialize)]
pub struct Purchase {
    order: String,
    payment: String,
    cents: u64,
}

impl Purchase {
    fn command(&self, cause: Option<Uuid>, expires_at: Option<DateTime<Utc>>) -> RemoteCommand {
        RemoteCommand {
            source: self.order.clone(),
            target: self.payment.clone(),
            kind: if cause.is_some() {
                "refund.v1"
            } else {
                "charge.v1"
            }
            .into(),
            payload: json!(self.cents),
            expires_at,
            cause,
        }
    }
}

/// A reply is always read by instance and the ID saved in the transition.
#[derive(Serialize, Deserialize)]
#[serde(tag = "step", content = "state")]
pub enum Phase {
    /// Reserve stock locally.
    Reserve(Purchase),
    /// Persist the charge intent.
    Charge(Purchase),
    /// Wait for the result or decide to cancel.
    Waiting(Purchase, Uuid, DateTime<Utc>),
    /// A timely success won. Do not reconsider the deadline on retry.
    Confirm(Purchase),
    /// Release stock, including when the remote result is still unknown.
    Cancel(Purchase, Uuid),
    /// Reconcile late success after cancellation.
    Reconcile(Purchase, Uuid),
    /// Wait for a separately identified refund.
    Refunding(Uuid),
}
impl Sleeps for Phase {}
impl WorkflowState for Phase {
    fn step(&self) -> &'static str {
        match self {
            Self::Reserve(_) => "Reserve",
            Self::Charge(_) => "Charge",
            Self::Waiting(..) => "Waiting",
            Self::Confirm(_) => "Confirm",
            Self::Cancel(..) => "Cancel",
            Self::Reconcile(..) => "Reconcile",
            Self::Refunding(_) => "Refunding",
        }
    }
    fn encode(&self) -> Result<Value, serde_json::Error> {
        encode_adjacent(self)
    }
    fn decode(step: &str, state: Value) -> Result<Self, cqrs_es_flow::error::StateDecodeError> {
        decode_adjacent(step, state)
    }
    fn is_compensating(&self) -> bool {
        matches!(
            self,
            Self::Cancel(..) | Self::Reconcile(..) | Self::Refunding(_)
        )
    }
}

impl Workflow for SplitCheckout {
    const NAME: &'static str = "split_checkout";
    type State = Phase;
    async fn step(
        &self,
        ctx: &StepCtx,
        state: Phase,
        _wake: Wake,
    ) -> Result<Next<Phase>, StepError> {
        use Phase::*;
        let poll = Duration::from_secs(1);
        let check = ctx.now() + chrono::Duration::seconds(1);
        let outcome = |id| reply(&self.home, ctx.instance_id(), id);
        Ok(match state {
            Reserve(p) => {
                ctx.send(
                    &self.orders,
                    OrderCommand::Reserve {
                        order_id: p.order.clone(),
                    },
                )
                .await?;
                Next::go(Charge(p))
            }
            Charge(p) => {
                let end = ctx.now() + self.window;
                let command = p.command(None, Some(end));
                Next::remote(Waiting(p, ctx.command_id(), end), command, check.min(end))
            }
            Waiting(p, id, end) if ctx.now() >= end => Next::go(Cancel(p, id)),
            Waiting(p, id, end) => match outcome(id).await.map_err(StepError::transient)? {
                None => Next::until(Waiting(p, id, end), check.min(end)),
                Some(Reply::Applied) => Next::go(Confirm(p)),
                Some(_) => Next::go(Cancel(p, id)),
            },
            Confirm(p) => {
                ctx.send(&self.orders, OrderCommand::Confirm { order_id: p.order })
                    .await?;
                Next::done()
            }
            Cancel(p, id) => {
                ctx.send(
                    &self.orders,
                    OrderCommand::Cancel {
                        order_id: p.order.clone(),
                        reason: "payment not confirmed in time".into(),
                    },
                )
                .await?;
                Next::go(Reconcile(p, id))
            }
            Reconcile(p, id) => match outcome(id).await.map_err(StepError::transient)? {
                None => Next::poll(Reconcile(p, id), poll),
                Some(Reply::Applied) => Next::remote(
                    Refunding(ctx.command_id()),
                    p.command(Some(id), None),
                    check,
                ),
                Some(_) => Next::done(),
            },
            Refunding(id) => match outcome(id).await.map_err(StepError::transient)? {
                None => Next::poll(Refunding(id), poll),
                Some(Reply::Applied) => Next::done(),
                Some(_) => Next::fail("refund refused, manual reconciliation required"),
            },
        })
    }
}

/// Only orders owned by the shop group participate in this example.
pub struct SplitStarter;
impl WorkflowStarter for SplitStarter {
    type Workflow = SplitCheckout;
    const NAME: &'static str = "split_starter";
    fn filter(&self) -> Filter {
        Filter::aggregate::<Order>().events(["Placed"])
    }
    fn start(&self, event: &LogEvent) -> Option<Start<Phase>> {
        let local = event.aggregate_id.strip_prefix("gshop/1/")?;
        let cents = event.payload.get("Placed")?.get("total_cents")?.as_u64()?;
        Some(Start::from_event::<SplitCheckout>(
            event,
            Phase::Reserve(Purchase {
                order: event.aggregate_id.clone(),
                payment: format!("gbilling/1/{local}"),
                cents,
            }),
        ))
    }
}

/// Simulated payment ledger. No external card processor participates.
pub struct Billing;
impl Receiver for Billing {
    fn accepts(&self, m: &Message) -> bool {
        let c = &m.command;
        let Some(local) = c.source.strip_prefix("gshop/1/") else {
            return false;
        };
        m.workflow == "split_checkout"
            && m.origin == "A"
            && m.destination == "B"
            && c.target == format!("gbilling/1/{local}")
            && c.payload.as_u64().is_some()
            && matches!(
                (m.step.as_str(), c.kind.as_str(), c.cause, c.expires_at),
                ("Charge", "charge.v1", None, Some(_)) | ("Reconcile", "refund.v1", Some(_), None)
            )
    }
    async fn apply(&self, conn: &mut PgConnection, m: &Message) -> Result<Reply, FlowError> {
        let c = &m.command;
        if c.payload.as_u64() == Some(0) {
            return Ok(Reply::Rejected);
        }
        let (sequence, event) = if let Some(charge) = c.cause {
            let matches: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM events WHERE aggregate_type='Billing'
              AND aggregate_id=$1 AND sequence=1 AND metadata->>'flow.command_id'=$2
              AND payload::jsonb=$3 AND metadata->>'instance'=$4)",
            )
            .bind(&c.target)
            .bind(charge.to_string())
            .bind(&c.payload)
            .bind(m.instance.to_string())
            .fetch_one(&mut *conn)
            .await
            .map_err(FlowError::storage)?;
            if !matches {
                return Ok(Reply::Rejected);
            }
            (2_i64, "Refunded")
        } else {
            (1_i64, "Charged")
        };
        let result = sqlx::query(
            "INSERT INTO events
            (aggregate_type,aggregate_id,sequence,event_type,event_version,payload,metadata)
            VALUES('Billing',$1,$2,$3,'1',$4,$5) ON CONFLICT DO NOTHING",
        )
        .bind(&c.target)
        .bind(sequence)
        .bind(event)
        .bind(&c.payload)
        .bind(json!({"flow.command_id":m.id.to_string(),"instance":m.instance.to_string()}))
        .execute(conn)
        .await
        .map_err(FlowError::storage)?;
        Ok(if result.rows_affected() == 1 {
            Reply::Applied
        } else {
            Reply::Rejected
        })
    }
}
