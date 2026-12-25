//! Fixed placement on independent primaries. Use only with a trusted, complete
//! deployment manifest, pinned pools and fresh databases. See [authority] for
//! dedicated writer fencing. Routing never initiates a move or failover.

pub mod authority;
mod combined;
mod operations;
pub use operations::{HistoryCursor, ScopedInstance};
pub mod messages;
mod receipt;
pub use combined::{COMBINED_DDL, Combined, CombinedError, CombinedRow, CombinedView, Target};
pub use receipt::{ShardSent, ShardToken};

use std::collections::{BTreeMap, BTreeSet};

use crate::{CaptureOptions, PgFlowStore, partition_v1};
use cqrs_es_flow::FlowError;
use sqlx::PgPool;

/// A physical primary pinned by an operator, independent of its connection URL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Shard {
    /// Stable deployment name.
    pub name: String,
    /// From pg_control_system() on the intended primary.
    pub system: i64,
    /// Expected database name.
    pub database: String,
}

/// A fixed placement unit. All related streams must use the same named group.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, serde::Serialize, serde::Deserialize)]
pub enum Owner {
    /// Tenant or domain key.
    Group(String),
    /// One of 256 permanent buckets for independent streams only.
    Bucket(u8),
}

impl Owner {
    fn key(&self) -> String {
        match self {
            Self::Group(name) => format!("g{name}"),
            Self::Bucket(id) => format!("b{id}"),
        }
    }
}

/// A manifest entry.
#[derive(Clone, Debug)]
pub struct Placement {
    /// Unique placement unit.
    pub owner: Owner,
    /// Name of the primary.
    pub shard: String,
    /// Positive, fixed for the lifetime of this placement.
    pub generation: i64,
}

/// Immutable ownership manifest. Deploy the same manifest to all processes.
pub struct Ownership {
    revision: i64,
    require_snapshots: bool,
    shards: BTreeMap<String, Shard>,
    routes: BTreeMap<Owner, Placement>,
}

fn valid(key: &str) -> bool {
    (1..=128).contains(&key.len())
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn valid_database(name: &str) -> bool {
    (1..=63).contains(&name.len()) && !name.contains('\0')
}

fn invalid() -> FlowError {
    FlowError::Invalid("invalid or stale shard routing configuration".into())
}

impl Ownership {
    /// Reject duplicate owners, cluster aliases, unknown destinations and malformed keys.
    pub fn new(
        revision: i64,
        shards: Vec<Shard>,
        routes: Vec<Placement>,
    ) -> Result<Self, FlowError> {
        if revision <= 0 || shards.is_empty() || routes.is_empty() {
            return Err(invalid());
        }
        let mut map = Self {
            revision,
            require_snapshots: false,
            shards: BTreeMap::new(),
            routes: BTreeMap::new(),
        };
        let mut systems = BTreeSet::new();
        for shard in shards {
            if !valid(&shard.name)
                || !valid_database(&shard.database)
                || shard.system == 0
                || !systems.insert(shard.system)
                || map.shards.insert(shard.name.clone(), shard).is_some()
            {
                return Err(invalid());
            }
        }
        for route in routes {
            if !map.shards.contains_key(&route.shard)
                || route.generation <= 0
                || matches!(&route.owner, Owner::Group(name) if !valid(name))
                || map.routes.insert(route.owner.clone(), route).is_some()
            {
                return Err(invalid());
            }
        }
        Ok(map)
    }

    /// Require the standard snapshot table on every primary. Existing snapshot
    /// tables are always checked, including in mixed event-only deployments.
    #[cfg(feature = "snapshot")]
    pub fn require_snapshots(mut self) -> Self {
        self.require_snapshots = true;
        self
    }

    async fn check(&self, name: &str, pool: &PgPool) -> Result<(), FlowError> {
        let shard = self.shards.get(name).ok_or_else(invalid)?;
        let ok: bool = sqlx::query_scalar(
            "SELECT NOT pg_is_in_recovery() AND system_identifier = $1 AND current_database() = $2
             AND current_schema() = 'public' AND 'events'::regclass = 'public.events'::regclass
             FROM pg_control_system()",
        )
        .bind(shard.system)
        .bind(&shard.database)
        .fetch_one(pool)
        .await
        .map_err(storage)?;
        if !ok {
            return Err(invalid());
        }
        crate::verify(pool, "events", CaptureOptions::default())
            .await
            .map_err(storage)?;
        let snapshots: bool =
            sqlx::query_scalar("SELECT to_regclass('public.aggregate_snapshots') IS NOT NULL")
                .fetch_one(pool)
                .await
                .map_err(storage)?;
        if self.require_snapshots || snapshots {
            #[cfg(feature = "snapshot")]
            crate::snapshot::verify_snapshot_table(pool, "aggregate_snapshots")
                .await
                .map_err(storage)?;
            #[cfg(not(feature = "snapshot"))]
            return Err(FlowError::Invalid("shard requires snapshot support".into()));
        }
        Ok(())
    }

    fn entries(&self, name: &str) -> BTreeMap<String, i64> {
        self.routes
            .values()
            .filter(|p| p.shard == name)
            .map(|p| (p.owner.key(), p.generation))
            .collect()
    }

    /// One-time operator action after migrations and default capture, before
    /// any writes. Never replace ownership rows on application startup.
    pub async fn provision(&self, name: &str, pool: &PgPool) -> Result<(), FlowError> {
        self.check(name, pool).await?;
        let mut tx = pool.begin().await.map_err(storage)?;
        sqlx::raw_sql(include_str!("shards.sql"))
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        for (key, generation) in self.entries(name) {
            sqlx::query("INSERT INTO public.flow_owners VALUES ($1,$2)")
                .bind(key)
                .bind(generation)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
        }
        tx.commit().await.map_err(storage)
    }

    /// Verify every primary before exposing any application. Build the command
    /// handlers and worker group exclusively from the supplied local store.
    pub async fn connect<T>(
        self,
        stores: BTreeMap<String, PgFlowStore>,
        build: impl Fn(PgFlowStore) -> T,
    ) -> Result<Router<T>, FlowError> {
        self.connect_bounded(stores, u32::MAX, build).await
    }

    /// Also enforce a process-wide ceiling across the supplied pool maxima.
    /// Divide the deployment budget among processes before calling this.
    pub async fn connect_bounded<T>(
        self,
        stores: BTreeMap<String, PgFlowStore>,
        max_connections: u32,
        build: impl Fn(PgFlowStore) -> T,
    ) -> Result<Router<T>, FlowError> {
        if stores.keys().ne(self.shards.keys()) {
            return Err(invalid());
        }
        stores.values().try_fold(max_connections, |left, store| {
            left.checked_sub(store.pool().options().get_max_connections())
                .ok_or_else(|| FlowError::Invalid("shard connection budget exceeded".into()))
        })?;
        let mut histories = BTreeMap::new();
        for (name, store) in &stores {
            histories.insert(
                name.clone(),
                crate::reads::current_generation(store.pool())
                    .await
                    .map_err(storage)?,
            );
            self.check(name, store.pool()).await?;
            // Messaging is optional. When installed, require durable deduplication
            // before starting a dispatcher, even if no messages are due yet.
            messages::verify_schema(&mut *store.pool().acquire().await.map_err(storage)?).await?;
            let active: bool = sqlx::query_scalar(
                "SELECT NOT EXISTS (
                 SELECT FROM unnest(ARRAY['public.events'::regclass,'public.flow_log'::regclass,
                   'public.flow_commands'::regclass,'public.flow_waits'::regclass,
                   'public.flow_deadlines'::regclass,to_regclass('public.aggregate_snapshots')]) t(rel)
                 WHERE rel IS NOT NULL AND NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid=rel
                 AND tgname='flow_require_owner' AND tgenabled IN ('O','A')
                 AND tgfoid='public.flow_require_owner()'::regprocedure
                 AND tgtype=31 AND tgqual IS NULL AND tgattr=''))
                 AND (SELECT count(*)=3 FROM pg_trigger
                    WHERE tgrelid='public.flow_log'::regclass AND tgenabled IN ('O','A')
                    AND tgfoid='public.flow_invalidate_imports()'::regprocedure
                    AND ((tgname='flow_import_delete' AND tgtype=8 AND tgoldtable='changed_rows')
                      OR (tgname='flow_import_update' AND tgtype=16 AND tgoldtable='changed_rows')
                      OR (tgname='flow_import_truncate' AND tgtype=32)))",
            )
            .fetch_one(store.pool())
            .await
            .map_err(storage)?;
            let rows: Vec<(String, i64)> =
                sqlx::query_as("SELECT owner,generation FROM public.flow_owners")
                    .fetch_all(store.pool())
                    .await
                    .map_err(storage)?;
            if !active || rows.into_iter().collect::<BTreeMap<_, _>>() != self.entries(name) {
                return Err(invalid());
            }
        }
        let apps = stores
            .clone()
            .into_iter()
            .map(|(name, store)| (name, build(store)))
            .collect();
        Ok(Router {
            delivery_slots: stores
                .keys()
                .map(|name| (name.clone(), tokio::sync::Semaphore::new(4)))
                .collect(),
            map: self,
            apps,
            stores,
            histories,
        })
    }
}

fn storage(err: impl std::error::Error + Send + Sync + 'static) -> FlowError {
    FlowError::Storage(Box::new(err))
}

/// One local application per primary. No automatic retries or alternate destinations.
pub struct Router<T> {
    delivery_slots: BTreeMap<String, tokio::sync::Semaphore>,
    map: Ownership,
    apps: BTreeMap<String, T>,
    histories: BTreeMap<String, uuid::Uuid>,
    stores: BTreeMap<String, PgFlowStore>,
}

/// Use this application and this exact ID together for one command attempt.
pub struct Routed<'a, T> {
    /// The local command side.
    pub app: &'a T,
    /// Persisted aggregate ID, also used in derived workflow and deadline keys.
    pub id: String,
    /// Source placement for this attempt.
    pub placement: &'a Placement,
    source: &'a Shard,
    router: &'a Router<T>,
}

impl<T> Router<T> {
    /// Iterate once per shard to drive each worker group independently.
    pub fn applications(&self) -> impl Iterator<Item = (&str, &T)> {
        self.apps.iter().map(|(name, app)| (name.as_str(), app))
    }

    /// Route a tenant or domain command, checking the caller's expected map
    /// revision and ownership generation before exposing the local application.
    pub fn group(
        &self,
        revision: i64,
        group: &str,
        generation: i64,
        id: &str,
    ) -> Result<Routed<'_, T>, FlowError> {
        self.resolve(revision, Owner::Group(group.into()), generation, id)
    }

    /// For independent streams only. Use the actual aggregate type. Adding a
    /// primary never changes the hash or reassigns a bucket.
    pub fn independent(
        &self,
        revision: i64,
        kind: &str,
        generation: i64,
        id: &str,
    ) -> Result<Routed<'_, T>, FlowError> {
        if kind.is_empty() {
            return Err(invalid());
        }
        let bucket = partition_v1(kind, id, 256)? as u8;
        self.resolve(revision, Owner::Bucket(bucket), generation, id)
    }

    fn resolve(
        &self,
        revision: i64,
        owner: Owner,
        generation: i64,
        id: &str,
    ) -> Result<Routed<'_, T>, FlowError> {
        let placement = self.map.routes.get(&owner).ok_or_else(invalid)?;
        if self.map.revision != revision || placement.generation != generation || !valid(id) {
            return Err(invalid());
        }
        Ok(Routed {
            router: self,
            app: self.apps.get(&placement.shard).ok_or_else(invalid)?,
            id: format!("{}/{generation}/{id}", owner.key()),
            source: self.map.shards.get(&placement.shard).ok_or_else(invalid)?,
            placement,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_scope() -> Result<(), FlowError> {
        let map = Ownership::new(
            1,
            vec![Shard {
                name: "A".into(),
                system: 11,
                database: "flow".into(),
            }],
            vec![Placement {
                owner: Owner::Group("one".into()),
                shard: "A".into(),
                generation: 3,
            }],
        )?;
        let router: Router<()> = Router {
            map,
            delivery_slots: BTreeMap::new(),
            stores: BTreeMap::new(),
            apps: BTreeMap::new(),
            histories: BTreeMap::from([("A".into(), uuid::Uuid::from_u128(1))]),
        };
        let wire = r#"s2:[{"shard":"A","system":11,"database":"flow","owner":{"Group":"one"},"generation":3},"r1:00000000-0000-0000-0000-000000000001:00000000-0000-0000-0000-000000000002:9.1"]"#;
        let token: ShardToken = wire.parse()?;
        use cqrs_es_flow::ConsistencyToken;
        let legacy: ConsistencyToken = "9.1".parse().unwrap();
        assert_eq!(legacy.to_string(), "9.1");
        assert_eq!(serde_json::to_string(&legacy).unwrap(), r#""9.1""#);
        assert_eq!(
            serde_json::from_str::<ConsistencyToken>(r#""9.1""#).unwrap(),
            legacy
        );
        assert!(wire.parse::<ConsistencyToken>().is_err());
        let json = serde_json::to_string(wire).unwrap();
        assert_eq!(serde_json::to_string(&token).unwrap(), json);
        assert_eq!(serde_json::from_str::<ShardToken>(&json).unwrap(), token);
        router.validate(&token)?;
        assert_eq!(token.to_string(), wire);
        assert_eq!(token.local().to_string(), "9.1");
        for bad in [
            "9.1".into(),
            wire.replace("s2:", "s1:"),
            wire.replace("9.1", "0.1"),
            wire.replace("9.1", "09.1"),
            wire.replace("r1:", "r2:"),
            wire.replace("000002:", "000000:"),
            wire.replace("11", "11,\"system\":12"),
            wire.replace("11", "11,\"unknown\":1"),
            wire.replace("11", "11 "),
            wire.replace("11", "0"),
            wire.replace("flow", "f\\u0000low"),
            wire.replace("\"Group\":", "\"Bucket\":1,\"Group\":"),
            wire.replace("flow", &"x".repeat(64)),
            wire.replace("flow", &"x".repeat(2048)),
            format!("{wire}{wire}"),
            wire.replace("one", "a/b"),
            "x".repeat(2049),
        ] {
            assert!(bad.parse::<ShardToken>().is_err());
            assert!(serde_json::from_value::<ShardToken>(serde_json::Value::String(bad)).is_err());
        }
        for stale in [
            wire.replace("11", "12"),
            wire.replace("000001:", "000009:"),
            wire.replace("flow", "other"),
            wire.replace("one", "two"),
            wire.replace('A', "B"),
            wire.replace('3', "4"),
        ] {
            assert!(router.validate(&stale.parse()?).is_err());
        }
        Ok(())
    }

    #[test]
    fn fixed_manifest() -> Result<(), FlowError> {
        let a = Shard {
            name: "A".into(),
            system: 11,
            database: "flow".into(),
        };
        let mut b = Shard {
            name: "B".into(),
            ..a.clone()
        };
        let route = Placement {
            owner: Owner::Group("one".into()),
            shard: "A".into(),
            generation: 3,
        };
        assert!(Ownership::new(1, vec![a.clone(), b.clone()], vec![route.clone()]).is_err());
        assert!(Ownership::new(1, vec![b.clone()], vec![route.clone()]).is_err());
        assert!(Ownership::new(1, vec![a.clone()], vec![route.clone(), route.clone()]).is_err());
        b.system = 22;
        for (revision, shards) in [(1, vec![a.clone()]), (2, vec![b, a])] {
            let map = Ownership::new(revision, shards, vec![route.clone()])?;
            let router = Router {
                map,
                delivery_slots: BTreeMap::new(),
                stores: BTreeMap::new(),
                histories: BTreeMap::new(),
                apps: BTreeMap::from([("A".into(), ())]),
            };
            let target = router.group(revision, "one", 3, "42")?;
            assert_eq!(target.id, "gone/3/42");
            assert_eq!(target.placement.shard, "A");
            assert!(router.independent(revision, "Order", 3, "42").is_err());
        }
        Ok(())
    }
}
