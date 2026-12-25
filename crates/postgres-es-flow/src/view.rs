//! [`PgViewHandler`]: a cqrs-es `View` written inside the subscription transaction.

use std::marker::PhantomData;

use cqrs_es::{Aggregate, EventEnvelope};
use cqrs_es_flow::log::LogEvent;
use cqrs_es_flow::query::ProjectedView;
use cqrs_es_flow::store::ProjectionRouting;
use cqrs_es_flow::{EventHandlerError, FlowError, FlowTx, TypedEventHandler};
use sqlx::Row;
use sqlx::types::Json;

use crate::install::parse_table_name;
use crate::subscription::PgTx;

/// Runs the view `V` of aggregate `A` inside the subscription transaction, on a table in
/// postgres-es's view layout: `view_id text PRIMARY KEY, version bigint, payload json` (or
/// `jsonb`). The application creates the table, as it does for `PostgresViewRepository`.
///
/// The view row is written in the transaction that also advances the checkpoint, so every event
/// is applied exactly once: if the transaction commits, the row and the checkpoint are there; if
/// it does not, neither is, and the batch is read again. After the checkpoint has passed an event,
/// `PostgresViewRepository::load` (and `GenericQuery::load`) on the same table returns a view
/// with that event applied. The `version` arithmetic is postgres-es's: `1` for a new row, `+1` per
/// update.
///
/// Per event, in `tx.backend::<PgTx>()`: `SELECT .. FOR UPDATE` of the row of
/// [`ProjectedView::view_id`], then [`View::update`](cqrs_es::View::update), then an `INSERT`
/// (no row) or an `UPDATE .. WHERE version = ..`. A [`ProjectedView::view_id`] of `None` skips the
/// event. Register it with the worker builder's `typed_event_handler`; the subscription is named
/// [`ProjectedView::SUBSCRIPTION`], and a reader names it in `Sources::view`.
///
/// **One writer per row, checked.** The table cannot tell who wrote a row, so the handler
/// keeps a ledger (`flow_view_rows`, written in the same transaction): which subscription wrote
/// each row, at which version. Before it writes, it checks it. A row that exists without a
/// record (a `GenericQuery` still registered on the table, or a table that already had rows), a
/// row recorded for another subscription, a version the record does not match (someone updated
/// the row), or a record whose row is gone (someone deleted it) means another writer: the
/// handler fails with an error naming the row, the event is retried, and the subscription
/// eventually parks; nothing is written. That covers every writer that inserts or deletes rows or
/// moves their version, as every postgres-es writer does; an edit of the payload alone that keeps
/// the version is not detected. To delete a row yourself (an erasure), delete its
/// `flow_view_rows` record (`view_table`, `view_id`) in the same transaction.
///
/// Use [`adopt_existing_rows`](Self::adopt_existing_rows) to adopt a projection whose rows you
/// have verified against this subscription's checkpoint.
///
/// **Moving a view onto flow, or onto a new projection.** Build the new one in a fresh table
/// and switch the readers only once it has caught up: see the crate README, "Switching a view
/// to a new writer". Pointing the handler at the old, filled table fails at the first event
/// whose row already exists.
///
/// Not batched: per event one `SELECT .. FOR UPDATE`, one ledger write and one row write.
pub struct PgViewHandler<A, V> {
    /// Definition checked on registration, delivery and publication.
    pub(crate) routing: Option<ProjectionRouting>,
    /// The table name as stored in `flow_view_rows.view_table`.
    table: String,
    select: String,
    insert: String,
    update: String,
    _view: PhantomData<fn() -> (A, V)>,
}

/// Records the first write of a row (`$1` table, `$2` view id, `$3` subscription). Nothing is
/// inserted when a record exists already: a record without its row.
const CLAIM_ROW: &str = "INSERT INTO flow_view_rows (view_table, view_id, subscription, version, projection_generation, partition_id)
     VALUES ($1, $2, $3, 1,$4,$5)
     ON CONFLICT (view_table, view_id) DO NOTHING";

/// Moves this subscription's record from version `$4` to `$4 + 1`; nothing is updated when the
/// row has no record, another subscription's, or another version.
const ADVANCE_ROW: &str = "UPDATE flow_view_rows SET version = $4 + 1
      WHERE view_table = $1 AND view_id = $2 AND subscription = $3 AND version = $4
        AND projection_generation IS NOT DISTINCT FROM $5
        AND partition_id IS NOT DISTINCT FROM $6";

impl<A, V> PgViewHandler<A, V> {
    /// A handler writing `table`: a plain ASCII identifier, optionally schema-qualified
    /// (`schema.table`); unquoted names fold to lower case, as in Postgres.
    ///
    /// # Errors
    ///
    /// [`FlowError::Invalid`] for anything else. The name is interpolated into SQL, so a quoted
    /// name, a third part, a semicolon or a space is refused.
    pub fn new(table: &str) -> Result<Self, FlowError> {
        let (schema, name) = parse_table_name(table)?;
        let table = match schema {
            Some(schema) => format!("{schema}.{name}"),
            None => name,
        };
        Ok(Self {
            routing: None,
            table: table.clone(),
            select: format!("SELECT version, payload FROM {table} WHERE view_id = $1 FOR UPDATE"),
            insert: format!("INSERT INTO {table} (payload, version, view_id) VALUES ($1, 1, $2)"),
            update: format!(
                "UPDATE {table} SET payload = $1, version = $2 WHERE view_id = $3 AND version = $4"
            ),
            _view: PhantomData,
        })
    }
}

impl<A, V> PgViewHandler<A, V>
where
    A: Aggregate,
    V: ProjectedView<A>,
{
    /// Reserve a fresh logical name for a stream-owned projection. Repeat on
    /// startup with identical settings. Only aggregate IDs may own view rows.
    /// Count one runs through ordered delivery. Larger counts provision one
    /// checkpoint per partition and a shared log index for that count.
    pub async fn register_partitions(
        mut self,
        pool: &sqlx::PgPool,
        count: i32,
        generation: i64,
    ) -> Result<Self, FlowError> {
        let name = V::SUBSCRIPTION;
        if name.trim().is_empty()
            || name.starts_with("flow.")
            || A::TYPE.is_empty()
            || !(1..=1024).contains(&count)
            || generation <= 0
            || V::REVISION <= 0
        {
            return Err(FlowError::Invalid("invalid projection registration".into()));
        }
        let mut event_types = V::event_types().unwrap_or_default();
        event_types.sort();
        event_types.dedup();
        let routing = ProjectionRouting {
            count,
            version: 1,
            generation,
            source: A::TYPE.into(),
            destination: self.table.clone(),
            revision: V::REVISION,
            event_types,
        };
        let mut tx = pool.begin().await.map_err(FlowError::storage)?;
        let inserted = sqlx::query(
            "INSERT INTO flow_checkpoints
            (name,partition_count,routing_version,generation,source_type,view_table,
             parked,projection_revision,event_types)
            VALUES ($1,$2,$3,$4,$5,$6,$2 > 1,$7,$8) ON CONFLICT (name) DO NOTHING",
        )
        .bind(name)
        .bind(count)
        .bind(routing.version)
        .bind(generation)
        .bind(&routing.source)
        .bind(&routing.destination)
        .bind(routing.revision)
        .bind(&routing.event_types)
        .execute(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        if inserted.rows_affected() == 1 {
            // Serialize first registrations even if one spelling is schema-qualified.
            sqlx::query(&format!(
                "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE",
                self.table
            ))
            .execute(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
            let occupied: bool = sqlx::query_scalar(&format!(
                "SELECT EXISTS (SELECT FROM {})
                    OR EXISTS (SELECT FROM flow_checkpoints WHERE name<>$1
                        AND to_regclass(view_table)=to_regclass($2))
                    OR EXISTS (SELECT FROM flow_view_rows WHERE view_table=$2)",
                self.table
            ))
            .bind(name)
            .bind(&self.table)
            .fetch_one(&mut *tx)
            .await
            .map_err(FlowError::storage)?;
            if occupied {
                return Err(FlowError::Invalid(
                    "registered projections require a fresh view".into(),
                ));
            }
        }
        let row = sqlx::query(
            "SELECT partition_count,routing_version,generation,source_type,view_table,
                    projection_revision,event_types FROM flow_checkpoints WHERE name=$1 FOR UPDATE",
        )
        .bind(name)
        .fetch_one(&mut *tx)
        .await
        .map_err(FlowError::storage)?;
        crate::subscription::validate_routing(&row, &routing)?;
        if count > 1 {
            crate::partition::provision(&mut tx, name, generation, count).await?;
        }
        tx.commit().await.map_err(FlowError::storage)?;
        self.routing = Some(routing);
        Ok(self)
    }

    /// Records every row of the table that has no ownership record yet as written by this
    /// handler's subscription, at its current version, and returns how many it recorded. SQL:
    /// `flow_adopt_view_rows(table, subscription)`.
    ///
    /// Stop the workers and verify that the rows match this subscription's checkpoint before
    /// adopting them. This method records ownership and leaves existing records in place. A
    /// second call adopts nothing. To rebuild from the event log, see the crate README,
    /// "Switching a view to a new writer".
    pub async fn adopt_existing_rows<'e, E>(&self, executor: E) -> Result<u64, FlowError>
    where
        E: sqlx::PgExecutor<'e>,
    {
        if self.routing.is_some() {
            return Err(FlowError::Invalid(
                "registered projections require a fresh view".into(),
            ));
        }
        let adopted: i64 = sqlx::query_scalar("SELECT flow_adopt_view_rows($1, $2)")
            .bind(&self.table)
            .bind(V::SUBSCRIPTION)
            .fetch_one(executor)
            .await
            .map_err(FlowError::storage)?;
        Ok(u64::try_from(adopted).unwrap_or(0))
    }
}

/// Why a view write failed.
#[derive(Debug, thiserror::Error)]
enum ViewWriteError {
    /// The handler was registered on a store that is not Postgres.
    #[error("PgViewHandler needs the Postgres store")]
    NotPostgres,
    /// Another writer changed the row.
    #[error(
        "view `{view_id}` in `{table}` was written by another writer ({why}); is a GenericQuery \
         still registered on this table, or does the table hold another projection's rows? \
         Build the view in a fresh table (crate README, \"Switching a view to a new writer\")"
    )]
    Conflict {
        table: String,
        view_id: String,
        why: &'static str,
    },
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
}

impl<A, V> TypedEventHandler<A> for PgViewHandler<A, V>
where
    A: Aggregate + 'static,
    V: ProjectedView<A> + 'static,
{
    const NAME: &'static str = V::SUBSCRIPTION;

    fn projection_routing(&self) -> Option<&ProjectionRouting> {
        self.routing.as_ref()
    }

    fn event_types(&self) -> Option<Vec<String>> {
        match &self.routing {
            Some(r) => Some(r.event_types.clone()),
            None => V::event_types(),
        }
    }

    async fn handle(
        &self,
        tx: &mut FlowTx<'_>,
        event: &EventEnvelope<A>,
        _log: &LogEvent,
    ) -> Result<(), EventHandlerError> {
        let Some(view_id) = V::view_id(event) else {
            return Ok(());
        };
        if self.routing.is_some() && view_id != event.aggregate_id {
            return Err(EventHandlerError::other(FlowError::Invalid(
                "registered views must use the aggregate ID".into(),
            )));
        }
        let pg = tx
            .backend::<PgTx>()
            .ok_or_else(|| EventHandlerError::other(ViewWriteError::NotPostgres))?;
        self.apply(pg, &view_id, event)
            .await
            .map_err(EventHandlerError::other)
    }
}

impl<A, V> PgViewHandler<A, V>
where
    A: Aggregate,
    V: ProjectedView<A>,
{
    async fn apply(
        &self,
        pg: &mut PgTx,
        view_id: &str,
        event: &EventEnvelope<A>,
    ) -> Result<(), ViewWriteError> {
        let owner = pg.partition;
        if let Some(p) = owner
            && (pg.subscription() != V::SUBSCRIPTION
                || !self
                    .routing
                    .as_ref()
                    .is_some_and(|r| r.count == p.count && r.generation == p.generation)
                || crate::partition_v1(A::TYPE, view_id, p.count).ok() != Some(p.id))
        {
            return Err(ViewWriteError::Conflict {
                table: self.table.clone(),
                view_id: view_id.into(),
                why: "wrong projection partition",
            });
        }
        let conn = pg.sqlx();
        let row = sqlx::query(&self.select)
            .bind(view_id)
            .fetch_optional(&mut *conn)
            .await?;
        let (mut view, version) = match row {
            Some(row) => {
                let Json(view): Json<V> = row.try_get("payload")?;
                (view, row.try_get::<i64, _>("version")?)
            }
            None => (V::default(), 0),
        };
        view.update(event);
        let conflict = |why| ViewWriteError::Conflict {
            table: self.table.clone(),
            view_id: view_id.to_owned(),
            why,
        };
        if version == 0 {
            let claimed = sqlx::query(CLAIM_ROW)
                .bind(&self.table)
                .bind(view_id)
                .bind(V::SUBSCRIPTION)
                .bind(owner.map(|p| p.generation))
                .bind(owner.map(|p| p.id))
                .execute(&mut *conn)
                .await?
                .rows_affected();
            if claimed != 1 {
                return Err(conflict(
                    "its row was deleted, but its record is still there",
                ));
            }
            // A unique violation means the row appeared after our `SELECT`: another writer.
            sqlx::query(&self.insert)
                .bind(Json(&view))
                .bind(view_id)
                .execute(&mut *conn)
                .await
                .map_err(|e| match e {
                    sqlx::Error::Database(db) if db.is_unique_violation() => {
                        conflict("a row was inserted under this handler")
                    }
                    other => ViewWriteError::Sql(other),
                })?;
        } else {
            let owned = sqlx::query(ADVANCE_ROW)
                .bind(&self.table)
                .bind(view_id)
                .bind(V::SUBSCRIPTION)
                .bind(version)
                .bind(owner.map(|p| p.generation))
                .bind(owner.map(|p| p.id))
                .execute(&mut *conn)
                .await?
                .rows_affected();
            if owned != 1 {
                return Err(conflict(
                    "the row has no record of this subscription at its version",
                ));
            }
            // Defensive: the `FOR UPDATE` lock taken above keeps the row's version fixed until
            // this transaction ends (read committed), so this check cannot fail today. It
            // stays in case the locking changes.
            let changed = sqlx::query(&self.update)
                .bind(Json(&view))
                .bind(version + 1)
                .bind(view_id)
                .bind(version)
                .execute(&mut *conn)
                .await?
                .rows_affected();
            if changed != 1 {
                return Err(conflict("the row changed under this handler"));
            }
        }
        Ok(())
    }
}
