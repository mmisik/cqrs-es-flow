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
#[derive(Default)]
struct State {
    rows: BTreeMap<Uuid, Row>,
    violations: Vec<([u8; 32], [u8; 32])>,
    offset: Duration,
}
impl State {
    fn now(&self) -> DateTime<Utc> {
        DateTime::<Utc>::UNIX_EPOCH + self.offset
    }
    fn current(&mut self, l: Lease) -> Option<&mut Row> {
        let now = self.now();
        self.rows
            .get_mut(&l.message_id)
            .filter(|r| r.view.owner == Some(l.owner) && r.until > now)
    }
}
/// Deterministic reference store. Its clock only moves on advance.
#[derive(Default)]
pub struct MemoryCommands(Mutex<State>);
impl MemoryCommands {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Simulate time passing without sleeping.
    pub fn advance(&self, d: Duration) {
        self.lock().offset += d
    }
    /// Number of recorded identity conflicts.
    pub fn conflicts(&self) -> usize {
        self.lock().violations.len()
    }
}
impl Commit for MemoryCommands {
    async fn commit(&self, l: Lease, id: Uuid, a: &Answer) -> Result<Write, BoxError> {
        self.finalize(&mut (), l, id, a).await
    }
}
impl CommandStore for MemoryCommands {
    type Connection = ();
    async fn claim(&self, q: &Claim) -> Result<Decision, BoxError> {
        let mut s = self.lock();
        let now = s.now();
        let i = &q.identity;
        let existing = s.rows.get(&i.message_id).or_else(|| {
            s.rows
                .values()
                .find(|r| r.key == q.business_key && r.view.identity.kind == i.kind)
        });
        if let Some(r) = existing {
            let original = &r.view.identity;
            let same = original.message_id == i.message_id;
            if if same {
                r.view.payload_hash != q.payload_hash
            } else {
                r.hash != q.command_hash
                    || original.source != i.source
                    || original.route != i.route
                    || original.version != i.version
            } {
                let stored = r.view.payload_hash;
                s.violations.push((stored, q.payload_hash));
                return Ok(Decision::Conflict);
            }
            if r.view.poisoned {
                return Ok(Decision::Poisoned);
            }
            if let Some(result) = &r.view.result {
                return Ok(Decision::Replay(
                    result.clone(),
                    r.view.published_at.is_some(),
                ));
            }
            if !same || r.due > now || (r.view.owner.is_some() && r.until > now) {
                return Ok(Decision::Defer);
            }
        }
        let r = s.rows.entry(i.message_id).or_insert_with(|| Row {
            key: q.business_key.clone(),
            hash: q.command_hash,
            route: q.result_route,
            until: now,
            due: now,
            runs: 0,
            view: Inspection {
                identity: i.clone(),
                payload_hash: q.payload_hash,
                ordering_key: q.ordering_key.clone(),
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
        if r.view.attempts >= q.limit {
            r.view.poisoned = true;
            r.view.last_code = Some("lease_exhausted".into());
            return Ok(Decision::Poisoned);
        }
        r.until = now + q.ttl;
        r.runs += 1;
        r.view.attempts += 1;
        r.view.owner = Some(q.owner);
        r.view.state = "running".into();
        Ok(Decision::Run(Attempt {
            lease: Lease {
                message_id: i.message_id,
                owner: q.owner,
            },
            attempt: r.view.attempts,
            limit: q.limit,
            delivery_count: r.runs,
        }))
    }
    async fn renew(&self, l: Lease, d: Duration) -> Result<Write, BoxError> {
        let mut s = self.lock();
        let now = s.now();
        let Some(r) = s.current(l) else {
            return Ok(Write::Lost);
        };
        r.until = now + d;
        Ok(Write::Applied)
    }
    async fn finalize(
        &self,
        _: &mut (),
        l: Lease,
        id: Uuid,
        a: &Answer,
    ) -> Result<Write, BoxError> {
        let mut s = self.lock();
        let now = s.now();
        let Some(r) = s.current(l) else {
            return Ok(Write::Lost);
        };
        r.view.owner = None;
        r.view.state = a.state.as_str().into();
        r.view.result = Some(StoredResult {
            message_id: l.message_id,
            result_id: id,
            answer: a.clone(),
            route: r.route.into(),
            completed_at: now,
        });
        Ok(Write::Applied)
    }
    async fn release(&self, l: Lease, d: Duration) -> Result<Write, BoxError> {
        let mut s = self.lock();
        let now = s.now();
        let Some(r) = s.current(l) else {
            return Ok(Write::Lost);
        };
        r.view.owner = None;
        r.view.attempts = 0;
        r.view.last_code = None;
        r.due = now + d;
        Ok(Write::Applied)
    }
    async fn fail(
        &self,
        l: Lease,
        c: &'static str,
        d: Duration,
        limit: u32,
    ) -> Result<Write, BoxError> {
        let mut s = self.lock();
        let now = s.now();
        let Some(r) = s.current(l) else {
            return Ok(Write::Lost);
        };
        r.view.owner = None;
        r.view.last_code = Some(c.into());
        r.due = now + d;
        r.view.poisoned = r.view.attempts >= limit;
        Ok(if r.view.poisoned {
            Write::Poisoned
        } else {
            Write::Applied
        })
    }
    async fn sweep(&self, n: u32) -> Result<Vec<StoredResult>, BoxError> {
        Ok(self
            .lock()
            .rows
            .values()
            .filter(|r| r.view.published_at.is_none())
            .filter_map(|r| r.view.result.clone())
            .take(n as usize)
            .collect())
    }
    async fn published(&self, id: Uuid) -> Result<(), BoxError> {
        let mut s = self.lock();
        let now = s.now();
        if let Some(r) = s.rows.get_mut(&id).filter(|r| r.view.result.is_some()) {
            r.view.published_at.get_or_insert(now);
        }
        Ok(())
    }
    async fn poisoned(&self, id: Uuid, h: [u8; 32]) -> Result<Option<String>, BoxError> {
        Ok(self
            .lock()
            .rows
            .get(&id)
            .filter(|r| r.view.poisoned && r.view.payload_hash == h)
            .and_then(|r| r.view.last_code.clone()))
    }
    async fn redrive(&self, id: Uuid, h: [u8; 32], c: &str) -> Result<bool, BoxError> {
        let mut s = self.lock();
        let now = s.now();
        let Some(r) = s.rows.get_mut(&id).filter(|r| {
            r.view.poisoned && r.view.payload_hash == h && r.view.last_code.as_deref() == Some(c)
        }) else {
            return Ok(false);
        };
        r.view.redrives += 1;
        r.view.owner = None;
        r.view.poisoned = false;
        r.view.attempts = 0;
        r.view.last_code = None;
        r.due = now;
        Ok(true)
    }
    async fn recovery(&self, id: Uuid, h: [u8; 32]) -> Result<Recovery, BoxError> {
        let s = self.lock();
        let Some(r) = s.rows.get(&id) else {
            return Ok(Recovery::Missing);
        };
        if r.view.payload_hash != h {
            return Err("archive identity mismatch".into());
        }
        if r.view.owner.is_some() && r.until > s.now() {
            return Ok(Recovery::Busy);
        }
        Ok(Recovery::Ready(
            r.view.identity.route.clone(),
            r.view.redrives,
            r.view
                .poisoned
                .then(|| r.view.last_code.clone().unwrap_or_default()),
        ))
    }
    async fn inspect(&self, n: u32) -> Result<Vec<Inspection>, BoxError> {
        Ok(self
            .lock()
            .rows
            .values()
            .take(n as usize)
            .map(|r| r.view.clone())
            .collect())
    }
    async fn counts(&self) -> Result<Gauges, BoxError> {
        let s = self.lock();
        let now = s.now();
        let mut states = BTreeMap::new();
        let mut poisoned = BTreeMap::new();
        let mut pending = BTreeMap::new();
        let mut expired = 0;
        for r in s.rows.values() {
            let v = &r.view;
            let k = v.identity.kind.clone();
            *states.entry((k.clone(), v.state.clone())).or_insert(0) += 1;
            if v.poisoned {
                *poisoned.entry(k).or_insert(0) += 1;
            } else if v.result.is_none() {
                if v.owner.is_none() || r.until <= now {
                    expired += 1;
                }
                if r.runs > u64::from(v.attempts) {
                    let age = (now - v.received_at).to_std()?;
                    let a = pending.entry(k).or_insert(Duration::ZERO);
                    *a = (*a).max(age);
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
