//! Error type.

use crate::guard::OrderingViolation;

/// Errors from the flow log and subscriptions.
#[derive(Debug, thiserror::Error)]
pub enum FlowError {
    /// Database error.
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    /// An events table name was not a plain SQL identifier.
    #[error("invalid table name {0:?}: expected [schema.]name of unquoted identifiers")]
    InvalidIdentifier(String),
    /// A `tx` value returned by Postgres could not be parsed as a u64.
    #[error("invalid xid8 text {0:?}")]
    InvalidXid(String),
    /// The subscription refused to deliver a batch because an aggregate's
    /// events would be delivered out of sequence order. The checkpoint was not
    /// advanced; the subscription stays parked until an operator intervenes.
    #[error("subscription {subscription:?} parked: {violation}")]
    Parked {
        /// Subscription name.
        subscription: String,
        /// What was detected.
        violation: OrderingViolation,
    },
    /// The handler failed; the batch was rolled back.
    #[error("handler failed: {0}")]
    Handler(Box<dyn std::error::Error + Send + Sync>),
}
