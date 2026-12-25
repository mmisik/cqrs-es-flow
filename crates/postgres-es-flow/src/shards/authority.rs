//! Operator-only ownership decisions for two primaries.
#[path = "retirement.rs"]
mod retirement;
#[path = "transfer.rs"]
mod transfer;
#[path = "translate.rs"]
mod translate;
pub use retirement::{Retirement, RetirementInventory, Spool};
pub use transfer::Inventory;
#[path = "online.rs"]
mod online;
pub use online::{CopyLimits, CopyProgress};

use super::{Owner, Shard, invalid, storage, valid};
use cqrs_es_flow::FlowError;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction, types::Json};
use uuid::Uuid;

type Tx = Transaction<'static, Postgres>;

/// Durable progress. Only Active, Cancelled and Planned permit a writer.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, PartialOrd, Ord)]
pub enum Phase {
    /// The named primary is serving this generation.
    Active,
    /// The source can still serve until its row is revoked.
    Planned,
    /// Both primaries must be inactive before a grant.
    Fenced,
    /// Shared transfer copied into isolated staging.
    Staged,
    /// Irrevocable authorization for the opposite primary at generation + 1.
    Granted,
    /// Rolled back before grant. The source can serve and start a fresh move.
    Cancelled,
}

/// Opaque compare-and-set token. Always compare the entire decision.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Decision {
    installation: Uuid,
    systems: [i64; 3],
    owner: String,
    source: i64,
    generation: i64,
    // Cancelled -> Planned revisits earlier phases at the same generation.
    // Omit zero to preserve equality with existing JSONB retirement records.
    #[serde(default, skip_serializing_if = "is_zero")]
    replans: u64,
    phase: Phase,
    transfer: Uuid,
    #[serde(default)]
    stopped: bool,
    #[serde(default)]
    online: bool,
    #[serde(default)]
    event_moves: bool,
    #[serde(default)]
    manifest: Vec<Inventory>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl Decision {
    fn progress(&self) -> (i64, u64, Phase) {
        (self.generation, self.replans, self.phase)
    }

    /// Current phase.
    pub fn phase(&self) -> Phase {
        self.phase
    }
    /// Routed ownership key, including the group prefix (for example `gnorth`).
    pub fn owner_key(&self) -> &str {
        &self.owner
    }

    /// Whether this installation supports shared stopped and online translation.
    pub fn is_stopped_transfer(&self) -> bool {
        self.stopped
    }

    /// Current source generation until activation, then the new generation.
    pub fn generation(&self) -> i64 {
        self.generation
    }
    /// System identifier of the active or departing primary.
    pub fn source(&self) -> i64 {
        self.source
    }
    /// Unique move ID, retained through activation.
    pub fn transfer(&self) -> Uuid {
        self.transfer
    }

    /// Whether this generation was activated through online copy.
    pub fn activated_online(&self) -> bool {
        self.online
    }

    /// Reconciliation evidence, in relation order, after copying.
    pub fn manifest(&self) -> &[Inventory] {
        &self.manifest
    }

    fn prefix(&self) -> String {
        format!("{}/{}", self.owner, self.generation)
    }

    fn writer(&self, system: i64) -> bool {
        self.source == system
            && matches!(
                self.phase,
                Phase::Active | Phase::Planned | Phase::Cancelled
            )
    }

    fn cancelled(&self) -> Result<Self, FlowError> {
        if !self.stopped || !matches!(self.phase, Phase::Planned | Phase::Fenced | Phase::Staged) {
            return Err(invalid());
        }
        Ok(Self {
            phase: Phase::Cancelled,
            ..self.clone()
        })
    }

    fn follows(&self, older: &Self) -> Result<bool, FlowError> {
        if self.online {
            let mut active = older.online_activation(self.transfer)?;
            active.manifest.clone_from(&self.manifest);
            return Ok(active == *self);
        }
        let mut step = if self.phase == Phase::Cancelled {
            older.cancelled()?
        } else {
            older.next(self.transfer)?
        };
        if self.phase == Phase::Staged {
            step.manifest.clone_from(&self.manifest);
        }
        Ok(step == *self)
    }

    fn next(&self, transfer: Uuid) -> Result<Self, FlowError> {
        let mut next = self.clone();
        next.phase = match self.phase {
            Phase::Active | Phase::Cancelled => {
                if self.generation == i64::MAX || transfer == self.transfer {
                    return Err(invalid());
                }
                if self.phase == Phase::Cancelled {
                    next.replans = self.replans.checked_add(1).ok_or_else(invalid)?;
                }
                next.transfer = transfer;
                next.online = false;
                next.manifest.clear();
                Phase::Planned
            }
            Phase::Planned => Phase::Fenced,
            Phase::Fenced if self.stopped => Phase::Staged,
            Phase::Staged | Phase::Fenced => Phase::Granted,
            Phase::Granted => {
                next.generation = self.generation.checked_add(1).ok_or_else(invalid)?;
                next.replans = 0;
                next.source = if self.source == self.systems[1] {
                    self.systems[2]
                } else {
                    self.systems[1]
                };
                Phase::Active
            }
        };
        Ok(next)
    }
}

/// Authenticated, pinned operator endpoint.
pub type Endpoint = (Shard, PgPool);

/// One control database and two independent durable witnesses. No fallback
/// to a different authority on disconnect.
pub struct Authority {
    control: Endpoint,
    a: Endpoint,
    b: Endpoint,
}

async fn begin(endpoint: &Endpoint) -> Result<Tx, FlowError> {
    pinned(endpoint, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED").await
}

async fn pinned((shard, pool): &Endpoint, isolation: &str) -> Result<Tx, FlowError> {
    let mut tx = pool.begin().await.map_err(storage)?;
    sqlx::query(isolation)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
    sqlx::query("SET LOCAL synchronous_commit = on")
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
    let pinned: bool = sqlx::query_scalar(
        "SELECT NOT pg_is_in_recovery() AND system_identifier=$1 AND current_database()=$2
         FROM pg_catalog.pg_control_system()",
    )
    .bind(shard.system)
    .bind(&shard.database)
    .fetch_one(&mut *tx)
    .await
    .map_err(storage)?;
    if !pinned {
        return Err(invalid());
    }
    Ok(tx)
}

async fn read(tx: &mut Tx) -> Result<Decision, FlowError> {
    let Json(state) =
        sqlx::query_scalar("SELECT decision FROM public.flow_authority WHERE singleton FOR UPDATE")
            .fetch_one(&mut **tx)
            .await
            .map_err(storage)?;
    Ok(state)
}

async fn write(tx: &mut Tx, decision: &Decision) -> Result<(), FlowError> {
    sqlx::query("UPDATE public.flow_authority SET decision=$1 WHERE singleton RETURNING singleton")
        .bind(Json(decision))
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
    Ok(())
}

async fn verify(tx: &mut Tx, system: i64, state: &Decision) -> Result<(), FlowError> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT owner,generation FROM public.flow_owners WHERE NOT $1 OR owner=$2 FOR SHARE",
    )
    .bind(state.stopped)
    .bind(&state.owner)
    .fetch_all(&mut **tx)
    .await
    .map_err(storage)?;
    let guarded: bool = sqlx::query_scalar(include_str!("authority_verify.sql"))
        .bind(state.stopped)
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
    if state.stopped {
        transfer::verify(tx, state).await?;
    }
    let expected = state
        .writer(system)
        .then(|| (state.owner.clone(), state.generation));
    if !guarded || rows.into_iter().ne(expected) {
        return Err(invalid());
    }
    Ok(())
}

async fn apply(tx: &mut Tx, system: i64, old: &Decision, new: &Decision) -> Result<(), FlowError> {
    if old == new {
        return Ok(());
    }
    if new.stopped {
        match new.phase {
            Phase::Planned => transfer::stop_messages(tx).await?,
            Phase::Fenced if old.writer(system) => transfer::stop_queue(tx, old).await?,
            _ => {}
        }
    }
    if old.writer(system) && !new.writer(system) {
        // DELETE waits for all shared locks held by in-flight writes and claims.
        sqlx::query(
            "DELETE FROM public.flow_owners WHERE owner=$1 AND generation=$2 RETURNING owner",
        )
        .bind(&old.owner)
        .bind(old.generation)
        .fetch_one(&mut **tx)
        .await
        .map_err(storage)?;
    } else if new.writer(system) && !old.writer(system) {
        sqlx::query("INSERT INTO public.flow_owners(owner,generation) VALUES ($1,$2)")
            .bind(&new.owner)
            .bind(new.generation)
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
    }
    write(tx, new).await
}

impl Authority {
    /// Keep the endpoint order fixed, including after a move.
    pub fn new(control: Endpoint, a: Endpoint, b: Endpoint) -> Result<Self, FlowError> {
        if control.0.system == a.0.system
            || a.0.system == b.0.system
            || control.0.system == b.0.system
        {
            return Err(invalid());
        }
        Ok(Self { control, a, b })
    }

    fn systems(&self) -> [i64; 3] {
        [self.control.0.system, self.a.0.system, self.b.0.system]
    }

    /// Once, offline, after provisioning the group on A and no owners on B.
    /// Install optional messaging before this step. Never bootstrap to recover.
    pub async fn install(&self, group: &str, generation: i64) -> Result<Decision, FlowError> {
        self.bootstrap(group, generation, false, false).await
    }

    /// Install opt-in shared fencing offline on a pair with the group on A.
    /// Requires immutable routed workflow correlations and two-peer messaging.
    /// Advance through Planned, Fenced, Staged, Granted and Active.
    /// Each Active decision permits a new stopped or online move in the
    /// opposite direction once the previous online spool is discarded.
    pub async fn install_stopped(
        &self,
        group: &str,
        generation: i64,
    ) -> Result<Decision, FlowError> {
        self.bootstrap(group, generation, true, false).await
    }

    /// Experimental online round trips for one event-only group. Both
    /// messaging peers must remain stationary. No stopped transitions.
    pub async fn install_event_moves(
        &self,
        group: &str,
        generation: i64,
    ) -> Result<Decision, FlowError> {
        self.bootstrap(group, generation, true, true).await
    }

    async fn bootstrap(
        &self,
        group: &str,
        generation: i64,
        stopped: bool,
        event_moves: bool,
    ) -> Result<Decision, FlowError> {
        if !valid(group) || generation <= 0 {
            return Err(invalid());
        }
        let initial = Decision {
            systems: self.systems(),
            installation: Uuid::new_v4(),
            owner: Owner::Group(group.into()).key(),
            source: self.a.0.system,
            generation,
            replans: 0,
            phase: Phase::Active,
            transfer: Uuid::nil(),
            stopped,
            online: false,
            event_moves,
            manifest: Vec::new(),
        };
        let mut control = begin(&self.control).await?;
        let mut a = begin(&self.a).await?;
        let mut b = begin(&self.b).await?;
        if stopped {
            sqlx::raw_sql(
                "CREATE TABLE public.flow_retirements (
                transfer uuid PRIMARY KEY, decision jsonb NOT NULL,
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                cleared_at timestamptz, evidence jsonb);
                REVOKE ALL ON public.flow_retirements FROM PUBLIC;",
            )
            .execute(&mut *control)
            .await
            .map_err(storage)?;
        }
        for tx in [&mut control, &mut a, &mut b] {
            sqlx::query(
                "CREATE TABLE public.flow_authority(
                singleton boolean PRIMARY KEY CHECK(singleton), decision jsonb NOT NULL)",
            )
            .execute(&mut **tx)
            .await
            .map_err(storage)?;
            sqlx::query("INSERT INTO public.flow_authority VALUES(true,$1)")
                .bind(Json(&initial))
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
        }
        for (tx, system) in [(&mut a, self.a.0.system), (&mut b, self.b.0.system)] {
            if stopped {
                transfer::install(tx, &initial).await?;
            } else {
                sqlx::raw_sql(include_str!("authority.sql"))
                    .execute(&mut **tx)
                    .await
                    .map_err(storage)?;
            }
            verify(tx, system, &initial).await?;
        }
        a.commit().await.map_err(storage)?;
        b.commit().await.map_err(storage)?;
        control.commit().await.map_err(storage)?;
        Ok(initial)
    }

    /// Read only a fully reconciled decision. A cached result grants no access.
    pub async fn current(&self) -> Result<Decision, FlowError> {
        self.change(None, false, false).await
    }

    /// Compare all three records with the supplied token and take exactly one
    /// step. In dedicated mode advancing Fenced authorizes activation and requires externally
    /// completed data reconciliation. After an uncertain commit use recover.
    pub async fn advance(&self, expected: &Decision) -> Result<Decision, FlowError> {
        self.change(Some(expected), false, false).await
    }

    /// Repair a stale control record or interrupted publication from both live
    /// witnesses. Never infer permission from a missing peer or a timeout.
    /// After restoring control, compare retirement history with independent
    /// records before cleanup. Recovery can republish only the current decision.
    pub async fn recover(&self) -> Result<Decision, FlowError> {
        self.change(None, true, false).await
    }

    /// Reopen the original owner before granting a stopped move.
    /// Use the returned decision with advance or start_online for a new move.
    pub async fn rollback(&self, expected: &Decision) -> Result<Decision, FlowError> {
        self.change(Some(expected), false, true).await
    }

    async fn change(
        &self,
        expected: Option<&Decision>,
        repair: bool,
        rollback: bool,
    ) -> Result<Decision, FlowError> {
        // Lock order is independent of the direction of travel.
        let mut control = begin(&self.control).await?;
        let c = read(&mut control).await?;
        let mut a = begin(&self.a).await?;
        let x = read(&mut a).await?;
        let mut b = begin(&self.b).await?;
        let y = read(&mut b).await?;
        for d in [&c, &x, &y] {
            if d.systems != self.systems()
                || d.installation != c.installation
                || d.owner != c.owner
                || d.stopped != c.stopped
                || d.event_moves != c.event_moves
                || d.stopped
                    && (matches!(d.phase, Phase::Staged | Phase::Granted)
                        || d.phase == Phase::Active && !d.transfer.is_nil())
                    && d.manifest.is_empty()
                || !d.systems[1..].contains(&d.source)
                || d.generation <= 0
            {
                return Err(invalid());
            }
        }
        verify(&mut a, self.a.0.system, &x).await?;
        verify(&mut b, self.b.0.system, &y).await?;
        let (older, newer) = if x.progress() <= y.progress() {
            (&x, &y)
        } else {
            (&y, &x)
        };
        let mut next = if repair {
            // Only the source can be ahead, and only by one legal transition.
            if c.progress() > older.progress()
                || (c.progress() == older.progress() && &c != older)
                || (older != newer
                    && (!newer.follows(older)?
                        || (newer == &x) != (older.source == self.a.0.system)))
            {
                return Err(invalid());
            }
            newer.clone()
        } else {
            if c != x || c != y || expected.is_some_and(|e| e != &c) {
                return Err(invalid());
            }
            if expected.is_none() {
                if c.stopped && matches!(c.phase, Phase::Staged | Phase::Granted) {
                    transfer::verify_stage(
                        if c.source == self.a.0.system {
                            &mut b
                        } else {
                            &mut a
                        },
                        &c,
                    )
                    .await?;
                }
                return Ok(c);
            }
            if c.event_moves {
                return Err(invalid());
            }
            if rollback {
                c.cancelled()?
            } else {
                c.next(Uuid::new_v4())?
            }
        };
        if next.online && x != y {
            let (mut source, mut target, endpoint) = if older.source == self.a.0.system {
                (a, b, &self.b)
            } else {
                (b, a, &self.a)
            };
            online::replay(&mut source, &mut target, &next).await?;
            transfer::stop_messages(&mut target).await?;
            apply(&mut target, next.source, older, &next).await?;
            let mut import = older.clone();
            import.online = true;
            import.transfer = next.transfer;
            import.manifest.clone_from(&next.manifest);
            translate::import(&mut target, &import, endpoint).await?;
            write(&mut control, &next).await?;
            source.commit().await.map_err(storage)?;
            target.commit().await.map_err(storage)?;
            retirement::record(&mut control, &next).await?;
            control.commit().await.map_err(storage)?;
            return Ok(next);
        }
        // A partial activation still uses the departing witness as source.
        let (src, dst) = self.direction(older);
        let (mut a, mut b, x, y) = if older.source == self.a.0.system {
            (a, b, &x, &y)
        } else {
            (b, a, &y, &x)
        };
        if next.phase == Phase::Planned && next.stopped && x != &next {
            online::require_idle(&mut a).await?;
            online::require_idle(&mut b).await?;
        }
        if next.phase == Phase::Staged {
            if y.phase != Phase::Staged {
                let inventory = transfer::copy(&mut a, &mut b, &next).await?;
                if !next.manifest.is_empty() && next.manifest != inventory {
                    return Err(invalid());
                }
                next.manifest = inventory;
            }
            transfer::verify_stage(&mut b, &next).await?;
        }
        if next.stopped && next.phase == Phase::Granted {
            // Trial both halves, including rebinding the stationary sender.
            sqlx::query("SAVEPOINT departure")
                .execute(&mut *a)
                .await
                .map_err(storage)?;
            translate::depart(&mut a, &next, dst).await?;
            sqlx::query("ROLLBACK TO departure")
                .execute(&mut *a)
                .await
                .map_err(storage)?;
            sqlx::query("SAVEPOINT translation")
                .execute(&mut *b)
                .await
                .map_err(storage)?;
            sqlx::query("INSERT INTO public.flow_owners VALUES($1,$2)")
                .bind(&next.owner)
                .bind(next.generation + 1)
                .execute(&mut *b)
                .await
                .map_err(storage)?;
            translate::import(&mut b, &next, dst).await?;
            sqlx::query("ROLLBACK TO translation")
                .execute(&mut *b)
                .await
                .map_err(storage)?;
            sqlx::query("UPDATE public.flow_transfer_gate SET retired=true")
                .execute(&mut *a)
                .await
                .map_err(storage)?;
        }
        apply(&mut a, src.0.system, x, &next).await?;
        apply(&mut b, dst.0.system, y, &next).await?;
        if next.stopped {
            if next.phase == Phase::Cancelled {
                if x != &next {
                    translate::resume(&mut a, true, x).await?;
                }
                if y != &next {
                    translate::resume(&mut b, false, y).await?;
                }
            } else if next.phase == Phase::Active && next.source == dst.0.system {
                if x != &next {
                    translate::depart(&mut a, x, dst).await?;
                }
                if y != &next {
                    translate::import(&mut b, y, dst).await?;
                }
            }
        }
        write(&mut control, &next).await?;
        // Never publish before the source has durably recorded its decision.
        a.commit().await.map_err(storage)?;
        b.commit().await.map_err(storage)?;
        retirement::record(&mut control, &next).await?;
        control.commit().await.map_err(storage)?;
        Ok(next)
    }
}
