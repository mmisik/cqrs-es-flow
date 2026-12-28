use super::*;
use std::{collections::BTreeMap, sync::Mutex};

struct Row {
    view: Inspection,
    key: String,
    hash: [u8; 32],
    route: &'static str,
    until: DateTime<Utc>,
    due: DateTime<Utc>,
    runs: u64,
}

#[derive(Clone, Copy)]
struct SweepPass {
    after: (DateTime<Utc>, Uuid),
    upper: (DateTime<Utc>, Uuid),
}

#[derive(Default)]
struct State {
    rows: BTreeMap<Uuid, Row>,
    violations: Vec<([u8; 32], [u8; 32])>,
    offset: Duration,
    sweep_pass: Option<SweepPass>,
}

impl State {
    fn now(&self) -> DateTime<Utc> {
        DateTime::<Utc>::UNIX_EPOCH + self.offset
    }

    fn current(&mut self, lease: Lease) -> Option<&mut Row> {
        let now = self.now();
        self.rows
            .get_mut(&lease.message_id)
            .filter(|row| row.view.owner == Some(lease.owner) && row.until > now)
    }
}

/// Deterministic reference store. Its clock only moves on advance.
#[derive(Default)]
pub struct MemoryCommands(Mutex<State>);

impl MemoryCommands {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Simulate time passing without sleeping.
    pub fn advance(&self, delay: Duration) {
        self.lock().offset += delay
    }

    /// Number of recorded identity conflicts.
    pub fn conflicts(&self) -> usize {
        self.lock().violations.len()
    }
}

impl CommandStore for MemoryCommands {
    type Connection = ();

    async fn claim(&self, claim: &Claim) -> Result<Decision, BoxError> {
        let mut state = self.lock();
        let now = state.now();
        let identity = &claim.identity;
        let existing = state.rows.get(&identity.message_id).or_else(|| {
            state.rows.values().find(|row| {
                row.key == claim.business_key && row.view.identity.kind == identity.kind
            })
        });
        if let Some(row) = existing {
            let original = &row.view.identity;
            let same = original.message_id == identity.message_id;
            let mismatch = if same {
                row.view.payload_hash != claim.payload_hash
            } else {
                row.hash != claim.command_hash
                    || original.source != identity.source
                    || original.route != identity.route
                    || original.version != identity.version
            };
            if mismatch {
                let stored = row.view.payload_hash;
                state.violations.push((stored, claim.payload_hash));
                return Ok(Decision::Conflict);
            }
            if row.view.poisoned {
                return Ok(Decision::Poisoned);
            }
            if let Some(result) = &row.view.result {
                return Ok(Decision::Replay(
                    result.clone(),
                    row.view.published_at.is_some(),
                ));
            }
            if !same || row.due > now || (row.view.owner.is_some() && row.until > now) {
                return Ok(Decision::Defer);
            }
        }
        let row = state
            .rows
            .entry(identity.message_id)
            .or_insert_with(|| Row {
                key: claim.business_key.clone(),
                hash: claim.command_hash,
                route: claim.result_route,
                until: now,
                due: now,
                runs: 0,
                view: Inspection {
                    identity: identity.clone(),
                    payload_hash: claim.payload_hash,
                    ordering_key: claim.ordering_key.clone(),
                    state: "running".into(),
                    attempts: 0,
                    poisoned: false,
                    owner: None,
                    last_code: None,
                    received_at: now,
                    redrives: 0,
                    result: None,
                    published_at: None,
                },
            });
        if row.view.attempts >= claim.limit {
            row.view.poisoned = true;
            row.view.owner = None;
            row.view.last_code = Some("lease_exhausted".into());
            return Ok(Decision::Poisoned);
        }
        row.until = now + claim.ttl;
        row.runs += 1;
        row.view.attempts += 1;
        row.view.owner = Some(claim.owner);
        row.view.state = "running".into();
        Ok(Decision::Run(Attempt {
            lease: Lease {
                message_id: identity.message_id,
                owner: claim.owner,
            },
            attempt: row.view.attempts,
            limit: claim.limit,
            delivery_count: row.runs,
        }))
    }

    async fn renew(&self, lease: Lease, delay: Duration) -> Result<Write, BoxError> {
        let mut state = self.lock();
        let now = state.now();
        let Some(row) = state.current(lease) else {
            return Ok(Write::Lost);
        };
        row.until = now + delay;
        Ok(Write::Applied)
    }

    async fn finalize(
        &self,
        _: &mut (),
        lease: Lease,
        id: Uuid,
        answer: &Answer,
    ) -> Result<Write, BoxError> {
        let mut state = self.lock();
        let now = state.now();
        let Some(row) = state.current(lease) else {
            return Ok(Write::Lost);
        };
        row.view.owner = None;
        row.view.state = answer.state.as_str().into();
        row.view.result = Some(StoredResult {
            message_id: lease.message_id,
            result_id: id,
            answer: answer.clone(),
            route: row.route.into(),
            completed_at: now,
        });
        Ok(Write::Applied)
    }

    async fn commit(&self, lease: Lease, id: Uuid, answer: &Answer) -> Result<Write, BoxError> {
        self.finalize(&mut (), lease, id, answer).await
    }

    async fn release(&self, lease: Lease, delay: Duration) -> Result<Write, BoxError> {
        let mut state = self.lock();
        let now = state.now();
        let Some(row) = state.current(lease) else {
            return Ok(Write::Lost);
        };
        row.view.owner = None;
        row.view.attempts = 0;
        row.view.last_code = None;
        row.due = now + delay;
        Ok(Write::Applied)
    }

    async fn fail(
        &self,
        lease: Lease,
        code: &'static str,
        delay: Duration,
        limit: u32,
    ) -> Result<Write, BoxError> {
        let mut state = self.lock();
        let now = state.now();
        let Some(row) = state.current(lease) else {
            return Ok(Write::Lost);
        };
        row.view.owner = None;
        row.view.last_code = Some(code.into());
        row.due = now + delay;
        row.view.poisoned = row.view.attempts >= limit;
        Ok(if row.view.poisoned {
            Write::Poisoned
        } else {
            Write::Applied
        })
    }

    async fn sweep(&self, limit: u32) -> Result<Vec<StoredResult>, BoxError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut state = self.lock();
        let mut ready: Vec<StoredResult> = state
            .rows
            .values()
            .filter(|row| row.view.published_at.is_none())
            .filter_map(|row| row.view.result.clone())
            .collect();
        if ready.is_empty() {
            state.sweep_pass = None;
            return Ok(Vec::new());
        }
        ready.sort_by_key(|item| (item.completed_at, item.message_id));
        let limit = limit as usize;
        let (batch, upper) = if let Some(pass) = state.sweep_pass {
            let page: Vec<StoredResult> = ready
                .iter()
                .filter(|item| {
                    let key = (item.completed_at, item.message_id);
                    key > pass.after && key <= pass.upper
                })
                .take(limit)
                .cloned()
                .collect();
            if !page.is_empty() {
                (page, pass.upper)
            } else {
                let Some(last_ready) = ready.last() else {
                    state.sweep_pass = None;
                    return Ok(Vec::new());
                };
                let upper = (last_ready.completed_at, last_ready.message_id);
                let page = ready.into_iter().take(limit).collect();
                (page, upper)
            }
        } else {
            let Some(last_ready) = ready.last() else {
                return Ok(Vec::new());
            };
            let upper = (last_ready.completed_at, last_ready.message_id);
            let page = ready.into_iter().take(limit).collect();
            (page, upper)
        };
        state.sweep_pass = batch
            .last()
            .map(|item| (item.completed_at, item.message_id))
            .filter(|last| batch.len() == limit && *last < upper)
            .map(|after| SweepPass { after, upper });
        Ok(batch)
    }

    async fn published(&self, id: Uuid) -> Result<(), BoxError> {
        let mut state = self.lock();
        let now = state.now();
        if let Some(row) = state
            .rows
            .get_mut(&id)
            .filter(|row| row.view.result.is_some())
        {
            row.view.published_at.get_or_insert(now);
        }
        Ok(())
    }

    async fn poisoned(&self, id: Uuid, payload_hash: [u8; 32]) -> Result<Option<String>, BoxError> {
        Ok(self
            .lock()
            .rows
            .get(&id)
            .filter(|row| row.view.poisoned && row.view.payload_hash == payload_hash)
            .and_then(|row| row.view.last_code.clone()))
    }

    async fn redrive(
        &self,
        id: Uuid,
        payload_hash: [u8; 32],
        expected_code: &str,
        expected_generation: u32,
    ) -> Result<bool, BoxError> {
        let mut state = self.lock();
        let now = state.now();
        let Some(row) = state.rows.get_mut(&id).filter(|row| {
            row.view.poisoned
                && row.view.payload_hash == payload_hash
                && row.view.last_code.as_deref() == Some(expected_code)
                && row.view.redrives == expected_generation
                && matches!(row.view.state.as_str(), "running" | "received")
        }) else {
            return Ok(false);
        };
        let next = row
            .view
            .redrives
            .checked_add(1)
            .ok_or("generation exhausted")?;
        row.view.redrives = next;
        row.view.owner = None;
        row.view.poisoned = false;
        row.view.attempts = 0;
        row.view.last_code = None;
        row.due = now;
        Ok(true)
    }

    async fn recovery(&self, id: Uuid, payload_hash: [u8; 32]) -> Result<Recovery, BoxError> {
        let state = self.lock();
        let Some(row) = state.rows.get(&id) else {
            return Ok(Recovery::Missing);
        };
        if row.view.payload_hash != payload_hash {
            return Err("archive identity mismatch".into());
        }
        if row.view.owner.is_some() && row.until > state.now() {
            return Ok(Recovery::Busy);
        }
        Ok(Recovery::Ready(
            row.view.identity.route.clone(),
            row.view.redrives,
            row.view
                .poisoned
                .then(|| row.view.last_code.clone().unwrap_or_default()),
        ))
    }

    async fn inspect(&self, limit: u32) -> Result<Vec<Inspection>, BoxError> {
        Ok(self
            .lock()
            .rows
            .values()
            .take(limit as usize)
            .map(|row| row.view.clone())
            .collect())
    }

    async fn counts(&self) -> Result<Gauges, BoxError> {
        let state = self.lock();
        let now = state.now();
        let mut states = BTreeMap::new();
        let mut poisoned = BTreeMap::new();
        let mut pending = BTreeMap::new();
        let mut expired = 0;
        for row in state.rows.values() {
            let view = &row.view;
            let kind = view.identity.kind.clone();
            *states
                .entry((kind.clone(), view.state.clone()))
                .or_insert(0) += 1;
            if view.poisoned {
                *poisoned.entry(kind).or_insert(0) += 1;
            } else if view.result.is_none() {
                if (view.owner.is_none() || row.until <= now) && row.due <= now {
                    expired += 1;
                }
                if row.runs > u64::from(view.attempts) {
                    let age = (now - view.received_at).to_std()?;
                    let oldest = pending.entry(kind).or_insert(Duration::ZERO);
                    *oldest = (*oldest).max(age);
                }
            }
        }
        Ok(Gauges {
            states: states
                .into_iter()
                .map(|((kind, state), count)| StateCount { kind, state, count })
                .collect(),
            poisoned: poisoned.into_iter().collect(),
            oldest_pending: pending.into_iter().collect(),
            expired_leases: expired,
        })
    }
}
