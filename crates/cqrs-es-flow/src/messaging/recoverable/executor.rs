use super::*;
use crate::messaging::{Envelope, Message, Publisher};
use sha2::{Digest, Sha256};

/// Store that also supplies the executor's short finalization transaction.
pub trait Commit: CommandStore {
    /// Open a transaction, finalize and commit before publishing.
    fn commit(
        &self,
        lease: Lease,
        id: Uuid,
        answer: &Answer,
    ) -> impl Future<Output = Result<Write, BoxError>> + Send;
}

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
impl Default for Policy {
    fn default() -> Self {
        let s = Duration::from_secs;
        Self {
            lease: s(60),
            defer: s(5),
            limit: 5,
            initial: s(2),
            cap: s(60),
            malformed: 5,
            invalid_delay: s(5),
            standby: s(30),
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
    replay.map_or(id, |r| Uuid::new_v5(&id, r.as_bytes()))
}

/// Sweep a bounded batch. Failed publication leaves the row eligible.
pub async fn sweep(
    store: &impl CommandStore,
    sink: &impl Publisher,
    limit: u32,
) -> Result<usize, BoxError> {
    let mut count = 0;
    for r in store.sweep(limit).await? {
        if sink
            .publish(&r.route, r.result_id, &r.answer.bytes)
            .await
            .is_ok()
        {
            store.published(r.message_id).await?;
            count += 1;
        }
    }
    Ok(count)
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
        let p = self.policy;
        !P::ROUTE.is_empty()
            && !P::RESULT_ROUTE.is_empty()
            && !P::NAMESPACE.is_nil()
            && p.limit > 0
            && i32::try_from(p.limit).is_ok()
            && p.malformed > 0
            && !p.lease.is_zero()
            && !p.initial.is_zero()
            && p.cap >= p.initial
            && H::CODES.iter().enumerate().all(|(i, (key, label))| {
                !label.is_empty()
                    && label.len() <= 128
                    && label
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
                    && !H::CODES[..i].iter().any(|(k, l)| k == key || l == label)
            })
    }
    /// Authorize, arbitrate identity, recover, execute if needed, commit and publish.
    pub async fn handle(
        &self,
        store: &impl Commit,
        sink: &impl Publisher,
        input: Input<'_>,
    ) -> Result<Action, BoxError> {
        if !self.valid() || input.owner.is_nil() {
            return Err("invalid registration or owner".into());
        }
        let p = self.policy;
        let invalid = if input.deliveries >= p.malformed {
            Action::Invalid
        } else {
            Action::Retry(p.invalid_delay)
        };
        let Ok(m) = self.protocol.decode(input.raw) else {
            return Ok(invalid);
        };
        let i = self.protocol.identity(&m);
        if i.message_id.is_nil()
            || i.logical_id.is_nil()
            || i.route != P::ROUTE
            || i.kind.is_empty()
            || i.version == 0
            || i.source.is_empty()
            || i.correlation_id.is_nil()
            || [&i.kind, &i.source, &i.route]
                .iter()
                .any(|s| s.trim().is_empty() || s.contains('\0'))
        {
            return Ok(invalid);
        }
        if !self.admission.authorized(&m) {
            return Ok(Action::SourceViolation);
        }
        let Ok(bytes) = self.protocol.command_bytes(&m) else {
            return Ok(invalid);
        };
        if !self.admission.writable().await {
            return Ok(Action::Retry(p.standby));
        }
        let lease = Lease {
            message_id: i.message_id,
            owner: input.owner,
        };
        let retry = Action::Retry(p.defer);
        let run = async {
            let Ok(key) = self.handler.business_key(&m).await else {
                return Ok(retry);
            };
            if key.trim().is_empty() || key.contains('\0') {
                return Ok(invalid);
            }
            // Admission and business-key lookups can outlive a role change.
            if !self.admission.writable().await {
                return Ok(Action::Retry(p.standby));
            }
            let replay = input.replay.or(i.replay_id).filter(|r| !r.is_nil());
            let req = Claim {
                owner: lease.owner,
                identity: i,
                payload_hash: digest(input.raw),
                command_hash: digest(&bytes),
                business_key: key,
                ordering_key: self.handler.ordering_key(&m),
                result_route: P::RESULT_ROUTE,
                ttl: p.lease,
                limit: p.limit,
            };
            let id = result_id(P::NAMESPACE, lease.message_id, P::RESULT_ROUTE);
            let (logical, answer, required) = match store.claim(&req).await? {
                Decision::Conflict => return Ok(Action::Conflict),
                Decision::Defer => return Ok(retry),
                Decision::Poisoned => return Ok(Action::Poisoned),
                Decision::Replay(r, published) => {
                    if r.route != P::RESULT_ROUTE {
                        return Err("result route mismatch".into());
                    }
                    if r.message_id != lease.message_id {
                        (
                            id,
                            self.protocol
                                .readdress(&m, id, &r)
                                .map_err(|_| "invalid resend")?,
                            true,
                        )
                    } else if published && replay.is_none() {
                        return Ok(Action::Ack);
                    } else {
                        (r.result_id, r.answer, replay.is_some())
                    }
                }
                Decision::Run(a) => {
                    if a.lease.owner != lease.owner || a.lease.message_id != lease.message_id {
                        return Err("invalid lease".into());
                    }
                    let outcome = match self.handler.recover(&m, a).await {
                        Ok(Some(r)) => Outcome::Done(r),
                        Ok(None) => self.handler.execute(&m, a).await,
                        Err(e) => Outcome::Transient(e),
                    };
                    match outcome {
                        Outcome::Done(r) => {
                            let answer = self
                                .protocol
                                .build(&m, id, r)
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
                            let label = H::CODES
                                .iter()
                                .find(|(k, _)| *k == code)
                                .ok_or("unregistered failure")?
                                .1;
                            let delay = p
                                .initial
                                .saturating_mul(1 << a.attempt.saturating_sub(1).min(31))
                                .min(p.cap);
                            return Ok(match store.fail(lease, label, delay, p.limit).await? {
                                Write::Lost => retry,
                                Write::Poisoned => Action::Poisoned,
                                Write::Applied => Action::Retry(delay),
                            });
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
            .around(&m, lease, async { Completed(run.await) })
            .await
        {
            Ok(Completed(result)) => result,
            Err(AdmissionError::SourceViolation) => Ok(Action::SourceViolation),
            Err(AdmissionError::Unavailable) => Ok(retry),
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
        let m: Envelope = serde_json::from_slice(raw).map_err(|_| Invalid)?;
        m.decode::<C>().ok_or(Invalid)?;
        Ok(m)
    }
    fn identity(&self, m: &Envelope) -> Identity {
        Identity {
            message_id: m.id,
            logical_id: m.logical_id,
            kind: m.kind.clone(),
            route: m.route.clone(),
            source: m.source.clone(),
            version: m.version,
            correlation_id: m.correlation_id,
            causation_id: None,
            replay_id: None,
        }
    }
    fn command_bytes(&self, m: &Envelope) -> Result<Vec<u8>, Invalid> {
        let mut v = m.payload.clone();
        v.sort_all_objects();
        serde_json::to_vec(&v).map_err(|_| Invalid)
    }
    fn build(
        &self,
        m: &Envelope,
        id: Uuid,
        (state, body): Self::Response,
    ) -> Result<Answer, Invalid> {
        let mut result = Envelope::new(&self.source, id, &m.key, &body).map_err(|_| Invalid)?;
        result.correlation_id = m.correlation_id;
        Ok(Answer {
            state,
            bytes: serde_json::to_vec(&result).map_err(|_| Invalid)?,
        })
    }
    fn readdress(&self, m: &Envelope, id: Uuid, r: &StoredResult) -> Result<Answer, Invalid> {
        let old: Envelope = serde_json::from_slice(&r.answer.bytes).map_err(|_| Invalid)?;
        self.build(m, id, (r.answer.state, old.decode::<R>().ok_or(Invalid)?))
    }
}
