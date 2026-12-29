use super::*;
use crate::messaging::{
    Envelope, Message, Publisher,
    observation::{Event, Observe},
};
use sha2::{Digest, Sha256};

/// Delivery metadata without settlement authority.
#[derive(Clone, Copy)]
pub struct Input<'a> {
    /// Exact delivery bytes.
    pub raw: &'a [u8],
    /// Broker count, one-based.
    pub deliveries: u64,
    /// Unique per delivery. Also used for fenced keep-alive.
    pub owner: Uuid,
    /// Explicit replay from transport metadata.
    pub replay: Option<Uuid>,
}

/// Only a driver may apply a decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Acknowledge now.
    Ack,
    /// Delay redelivery.
    Retry(Duration),
    /// Reject a malformed delivery.
    Invalid,
    /// Reject before claim.
    SourceViolation,
    /// Conflicting identity.
    Conflict,
    /// Require exact archive evidence.
    Poisoned,
}

/// Outcome of handling one delivery, including the validated transport id when decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handled {
    /// Validated transport id from [`Protocol::identity`], when decoded and valid.
    pub message_id: Option<Uuid>,
    /// Settlement action for the delivery driver.
    pub action: Action,
}

/// Per-registration retry policy.
#[derive(Clone, Copy)]
pub struct Policy {
    /// Claim duration.
    pub lease: Duration,
    /// Busy delay.
    pub defer: Duration,
    /// Consecutive transient budget.
    pub limit: u32,
    /// First failure delay.
    pub initial: Duration,
    /// Backoff ceiling.
    pub cap: Duration,
    /// Malformed delivery budget.
    pub malformed: u64,
    /// Malformed delivery delay.
    pub invalid_delay: Duration,
    /// Closed write gate.
    pub standby: Duration,
}

impl Policy {
    /// Exponential backoff delay for a one-based attempt, capped at `self.cap`.
    pub fn backoff(&self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(31);
        let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
        self.initial.saturating_mul(factor).min(self.cap)
    }
}

impl Default for Policy {
    fn default() -> Self {
        let secs = Duration::from_secs;
        Self {
            lease: secs(60),
            defer: secs(5),
            limit: 5,
            initial: secs(2),
            cap: secs(60),
            malformed: 5,
            invalid_delay: secs(5),
            standby: secs(30),
        }
    }
}

/// SHA-256 of exactly the supplied bytes.
pub fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// The route follows the 16 raw UUID bytes with no separator.
pub fn result_id(namespace: Uuid, message: Uuid, route: &str) -> Uuid {
    Uuid::new_v5(
        &namespace,
        &[message.as_bytes().as_slice(), route.as_bytes()].concat(),
    )
}

/// Replay changes only broker deduplication.
pub fn dispatch_id(id: Uuid, replay: Option<Uuid>) -> Uuid {
    replay.map_or(id, |replay_id| Uuid::new_v5(&id, replay_id.as_bytes()))
}

fn failure_label<C: Copy + Eq>(
    codes: &[(C, &'static str)],
    code: C,
) -> Result<&'static str, BoxError> {
    codes
        .iter()
        .find(|(registered, _)| *registered == code)
        .map(|(_, label)| *label)
        .ok_or_else(|| "unregistered failure".into())
}

/// Sweep a bounded batch. Failed publication leaves the row eligible.
pub async fn sweep(
    store: &impl CommandStore,
    sink: &impl Publisher,
    limit: u32,
) -> Result<usize, BoxError> {
    let mut count = 0;
    for stored in store.sweep(limit).await? {
        if sink
            .publish(&stored.route, stored.result_id, &stored.answer.bytes)
            .await
            .is_ok()
        {
            store.published(stored.message_id).await?;
            count += 1;
        }
    }
    Ok(count)
}

/// Decode and validate wire identity using the command protocol.
pub fn decode_identity<P: Protocol>(
    protocol: &P,
    raw: &[u8],
) -> Result<(P::Message, Identity), Invalid> {
    let message = protocol.decode(raw)?;
    let identity = protocol.identity(&message);
    if identity.message_id.is_nil()
        || identity.logical_id.is_nil()
        || identity.route != P::ROUTE
        || identity.kind.is_empty()
        || identity.version == 0
        || identity.source.is_empty()
        || identity.correlation_id.is_nil()
        || [&identity.kind, &identity.source, &identity.route]
            .iter()
            .any(|field| field.trim().is_empty() || field.contains('\0'))
    {
        return Err(Invalid);
    }
    Ok((message, identity))
}

/// One command registration. No broker or connection is held across an effect.
pub struct Executor<P, H, A> {
    /// Codec and address policy.
    pub protocol: P,
    /// Application effect and evidence.
    pub handler: H,
    /// Source and operation authorization.
    pub admission: A,
    /// Failure and lease settings.
    pub policy: Policy,
}

impl<
    P: Protocol,
    H: CommandHandler<Message = P::Message, Response = P::Response>,
    A: Admission<P::Message>,
> Executor<P, H, A>
{
    /// Validate before starting a worker.
    pub fn valid(&self) -> bool {
        let policy = self.policy;
        !P::ROUTE.is_empty()
            && !P::RESULT_ROUTE.is_empty()
            && !P::NAMESPACE.is_nil()
            && policy.limit > 0
            && i32::try_from(policy.limit).is_ok()
            && policy.malformed > 0
            && !policy.lease.is_zero()
            && !policy.initial.is_zero()
            && policy.cap >= policy.initial
            && H::CODES.iter().enumerate().all(|(index, (key, label))| {
                !label.is_empty()
                    && label.len() <= 128
                    && label
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
                    && !H::CODES[..index]
                        .iter()
                        .any(|(prior_key, prior_label)| prior_key == key || prior_label == label)
            })
    }

    /// Authorize, arbitrate identity, recover, execute if needed, commit and publish.
    pub async fn handle(
        &self,
        store: &impl CommandStore,
        sink: &impl Publisher,
        input: Input<'_>,
        observer: &(impl Observe + ?Sized),
    ) -> Result<Handled, BoxError> {
        if !self.valid() || input.owner.is_nil() {
            return Err("invalid registration or owner".into());
        }
        let policy = self.policy;
        // A standby must not judge a delivery: archiving it would take the message away from
        // the active service, which may understand a newer schema.
        if !self.admission.writable().await {
            return Ok(Handled {
                message_id: None,
                action: Action::Retry(policy.standby),
            });
        }
        let invalid = if input.deliveries >= policy.malformed {
            Action::Invalid
        } else {
            Action::Retry(policy.invalid_delay)
        };
        let Ok((message, identity)) = decode_identity(&self.protocol, input.raw) else {
            return Ok(Handled {
                message_id: None,
                action: invalid,
            });
        };
        let lease = Lease {
            message_id: identity.message_id,
            owner: input.owner,
        };
        let handled = |action| Handled {
            message_id: Some(lease.message_id),
            action,
        };
        if !self.admission.authorized(&message) {
            return Ok(handled(Action::SourceViolation));
        }
        let Ok(bytes) = self.protocol.command_bytes(&message) else {
            return Ok(handled(invalid));
        };
        let retry = Action::Retry(policy.defer);
        let run = async {
            let business_key = match self.handler.business_key(&message).await {
                Ok(key) => key,
                Err(code) => {
                    let label = failure_label(H::CODES, code)?;
                    observer.event(Event::TransientFailure(P::ROUTE, label));
                    let attempt = u32::try_from(input.deliveries).unwrap_or(u32::MAX);
                    return Ok(Action::Retry(policy.backoff(attempt)));
                }
            };
            if business_key.trim().is_empty() || business_key.contains('\0') {
                return Ok(invalid);
            }
            // The business-key lookup can outlive a role change.
            if !self.admission.writable().await {
                return Ok(Action::Retry(policy.standby));
            }
            let replay = input
                .replay
                .or(identity.replay_id)
                .filter(|replay_id| !replay_id.is_nil());
            let claim = Claim {
                owner: lease.owner,
                identity,
                payload_hash: digest(input.raw),
                command_hash: digest(&bytes),
                business_key,
                ordering_key: self.handler.ordering_key(&message),
                result_route: P::RESULT_ROUTE,
                ttl: policy.lease,
                limit: policy.limit,
            };
            let id = result_id(P::NAMESPACE, lease.message_id, P::RESULT_ROUTE);
            let (logical, answer, required) = match store.claim(&claim).await? {
                Decision::Conflict => return Ok(Action::Conflict),
                Decision::Defer => return Ok(retry),
                Decision::Poisoned => return Ok(Action::Poisoned),
                Decision::Replay(stored, published) => {
                    if stored.route != P::RESULT_ROUTE {
                        return Err("result route mismatch".into());
                    }
                    if stored.message_id != lease.message_id {
                        (
                            id,
                            self.protocol
                                .readdress(&message, id, &stored)
                                .map_err(|_| "invalid resend")?,
                            true,
                        )
                    } else if published && replay.is_none() {
                        return Ok(Action::Ack);
                    } else {
                        (stored.result_id, stored.answer, replay.is_some())
                    }
                }
                Decision::Run(attempt) => {
                    if attempt.lease.owner != lease.owner
                        || attempt.lease.message_id != lease.message_id
                    {
                        return Err("invalid lease".into());
                    }
                    let outcome = match self.handler.recover(&message, attempt).await {
                        Ok(Some(response)) => Outcome::Done(response),
                        Ok(None) => self.handler.execute(&message, attempt).await,
                        Err(code) => Outcome::Transient(code),
                    };
                    match outcome {
                        Outcome::Done(response) => {
                            let answer = self
                                .protocol
                                .build(&message, id, response)
                                .map_err(|_| "invalid result")?;
                            if !matches!(store.commit(lease, id, &answer).await?, Write::Applied) {
                                return Ok(retry);
                            }
                            (id, answer, replay.is_some())
                        }
                        Outcome::Pending { delay } => {
                            return Ok(
                                if matches!(store.release(lease, delay).await?, Write::Applied) {
                                    Action::Retry(delay)
                                } else {
                                    retry
                                },
                            );
                        }
                        Outcome::Transient(code) => {
                            let label = failure_label(H::CODES, code)?;
                            observer.event(Event::TransientFailure(P::ROUTE, label));
                            let delay = policy.backoff(attempt.attempt);
                            return Ok(
                                match store.fail(lease, label, delay, policy.limit).await? {
                                    Write::Lost => retry,
                                    Write::Poisoned => Action::Poisoned,
                                    Write::Applied => Action::Retry(delay),
                                },
                            );
                        }
                    }
                }
            };
            if sink
                .publish(P::RESULT_ROUTE, dispatch_id(logical, replay), &answer.bytes)
                .await
                .is_ok()
            {
                store.published(lease.message_id).await?;
            } else if required {
                return Ok(retry);
            }
            Ok(Action::Ack)
        };
        struct Completed(Result<Action, BoxError>);
        match self
            .admission
            .around(&message, lease, async { Completed(run.await) })
            .await
        {
            Ok(Completed(result)) => result.map(handled),
            Err(AdmissionError::SourceViolation) => Ok(handled(Action::SourceViolation)),
            Err(AdmissionError::Unavailable) => Ok(handled(retry)),
        }
    }
}

/// Default JSON protocol. Use a custom protocol for a pinned serialization.
pub struct JsonProtocol<C, R, const NS: u128> {
    source: String,
    types: std::marker::PhantomData<fn(C) -> R>,
}

impl<C, R, const NS: u128> JsonProtocol<C, R, NS> {
    /// Configure the responding service.
    pub fn new(source: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            types: std::marker::PhantomData,
        }
    }
}

impl<C: Message, R: Message, const NS: u128> Protocol for JsonProtocol<C, R, NS> {
    type Message = Envelope;
    type Response = (Terminal, R);
    const ROUTE: &'static str = C::ROUTE;
    const RESULT_ROUTE: &'static str = R::ROUTE;
    const NAMESPACE: Uuid = Uuid::from_u128(NS);

    fn decode(&self, raw: &[u8]) -> Result<Envelope, Invalid> {
        let message: Envelope = serde_json::from_slice(raw).map_err(|_| Invalid)?;
        message.decode::<C>().ok_or(Invalid)?;
        Ok(message)
    }

    fn identity(&self, message: &Envelope) -> Identity {
        Identity {
            message_id: message.id,
            logical_id: message.logical_id,
            kind: message.kind.clone(),
            route: message.route.clone(),
            source: message.source.clone(),
            version: message.version,
            correlation_id: message.correlation_id,
            causation_id: None,
            replay_id: None,
        }
    }

    fn command_bytes(&self, message: &Envelope) -> Result<Vec<u8>, Invalid> {
        let mut payload = message.payload.clone();
        payload.sort_all_objects();
        serde_json::to_vec(&payload).map_err(|_| Invalid)
    }

    fn build(
        &self,
        message: &Envelope,
        id: Uuid,
        (state, body): Self::Response,
    ) -> Result<Answer, Invalid> {
        let mut result =
            Envelope::new(&self.source, id, &message.key, &body).map_err(|_| Invalid)?;
        result.correlation_id = message.correlation_id;
        Ok(Answer {
            state,
            bytes: serde_json::to_vec(&result).map_err(|_| Invalid)?,
        })
    }

    fn readdress(
        &self,
        message: &Envelope,
        id: Uuid,
        stored: &StoredResult,
    ) -> Result<Answer, Invalid> {
        let previous: Envelope =
            serde_json::from_slice(&stored.answer.bytes).map_err(|_| Invalid)?;
        self.build(
            message,
            id,
            (stored.answer.state, previous.decode::<R>().ok_or(Invalid)?),
        )
    }
}
