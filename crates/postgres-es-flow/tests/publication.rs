//! Transaction and retention boundaries for multi-fact mapping.
#![allow(clippy::unwrap_used)]
use cqrs_es_flow::{
    Filter, LogEvent, LogPosition,
    messaging::{publication::*, *},
};
use postgres_es_flow::messaging::{
    self, PgMessaging,
    publication::{Publication, purge_published},
};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use uuid::Uuid;

#[derive(serde::Serialize, serde::Deserialize)]
struct Change(u64);
impl Message for Change {
    const KIND: &'static str = "Change";
    const VERSION: u16 = 1;
    const ROUTE: &'static str = "changes";
}
struct Pair;
impl Mapping for Pair {
    type Connection = PgConnection;
    type Public = ();
    const SUBSCRIPTION: &'static str = "pair";
    fn filter(&self) -> Filter {
        Filter::all()
    }
    fn public(&self, _: &str, name: &str) -> Option<()> {
        (name == "Changed").then_some(())
    }
    async fn map(&self, _: (), event: &LogEvent, c: &mut PgConnection) -> Result<Mapped, MapError> {
        sqlx::query("SELECT 1")
            .execute(c)
            .await
            .map_err(|e| MapError::Failed(e.into()))?;
        Ok(Mapped::Facts(
            (0..2)
                .map(|i| Draft {
                    kind: "Change",
                    version: 1,
                    body: serde_json::json!(event.sequence + i),
                    occurred_at: Some(event.occurred_at),
                })
                .collect(),
        ))
    }
}
async fn setup(pool: &PgPool) -> Publication<Pair, Facts> {
    postgres_es_flow::migrate(pool).await.unwrap();
    messaging::migrate(pool).await.unwrap();
    Publication {
        store: PgMessaging(pool.clone()),
        translator: Translator {
            mapping: Pair,
            facts: Facts::new(
                "source",
                vec![Entry::new::<Change>(true)],
                4096,
                Codec::JSON,
            )
            .unwrap(),
        },
    }
}
async fn event(pool: &PgPool, seq: i64) -> LogEvent {
    let id = Uuid::new_v4();
    let at = sqlx::query_scalar(
        "INSERT INTO flow_log(aggregate_type, aggregate_id, sequence, event_type,
                event_version, payload, metadata, event_id)
            VALUES('Channel', 'one', $1, 'Changed', '1', '{}', '{}', $2)
            RETURNING occurred_at",
    )
    .bind(seq)
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap();
    LogEvent::new(
        LogPosition::new(1, seq),
        "Channel",
        "one",
        seq as u64,
        "Changed",
        serde_json::json!({}),
        at,
    )
    .with_event_id(id)
}
#[sqlx::test(migrations = false)]
async fn all_or_none_and_stable_bytes(pool: PgPool) -> Result<(), BoxError> {
    let p = setup(&pool).await;
    let e = event(&pool, 1).await;
    let mut c = pool.acquire().await?;
    let Translation::Facts(v) = p.translator.translate(&mut c, &e).await? else {
        panic!()
    };
    sqlx::query(
        "INSERT INTO flow_integration_outbox(logical_id, message_id, body)
            VALUES($1, $2, 'conflict')",
    )
    .bind(v[1].logical_id)
    .bind(v[1].id)
    .execute(&mut *c)
    .await?;
    assert!(p.apply(&mut c, &e).await.is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM flow_integration_outbox")
            .fetch_one(&mut *c)
            .await?,
        1
    );
    sqlx::query("DELETE FROM flow_integration_outbox")
        .execute(&mut *c)
        .await?;
    p.store
        .record(&mut c, Violation::mapped("pair", &e, "test"))
        .await?;
    let row = p.store.list(true, 1).await?.remove(0);
    p.resolve(&mut c, row.id, Resolution::Repaired, "fixed")
        .await?
        .unwrap();
    p.apply(&mut c, &e).await?;
    for m in v {
        let body: Vec<u8> =
            sqlx::query_scalar("SELECT body FROM flow_integration_outbox WHERE logical_id=$1")
                .bind(m.logical_id)
                .fetch_one(&mut *c)
                .await?;
        assert_eq!(body, encode_checked(&p.translator.facts, &m)?);
    }
    assert_eq!(
        purge_published(&pool, Duration::from_secs(1), 1000).await?,
        0
    );
    Ok(())
}
#[sqlx::test(migrations = false)]
async fn retained_history_and_subscription_scope(pool: PgPool) -> Result<(), BoxError> {
    let p = setup(&pool).await;
    let e = event(&pool, 1).await;
    let later = event(&pool, 2).await;
    let mut c = pool.acquire().await?;
    p.store
        .record(&mut c, Violation::mapped("pair", &e, "test"))
        .await?;
    let row = p.store.list(true, 1).await?.remove(0);
    p.apply(&mut c, &later).await?;
    sqlx::query(
        "UPDATE flow_integration_outbox
            SET published_at=clock_timestamp()-interval '31 days'",
    )
    .execute(&mut *c)
    .await?;
    assert_eq!(
        purge_published(&pool, Duration::from_secs(30 * 86400), 1000).await?,
        2
    );
    p.store
        .record(&mut c, Violation::mapped("other", &later, "test"))
        .await?;
    assert_eq!(
        p.resolve(&mut c, row.id, Resolution::Repaired, "fixed")
            .await?,
        Err(Refusal::Superseded)
    );
    p.resolve(&mut c, row.id, Resolution::Dismissed, "obsolete")
        .await?
        .unwrap();
    assert_eq!(
        p.resolve(&mut c, row.id, Resolution::Repaired, "fixed")
            .await?,
        Err(Refusal::Closed)
    );
    Ok(())
}

/// A whole page of private events must not hide a later ordered fact.
/// Open and dismissed rows are skipped only for the matching subscription.
#[sqlx::test(migrations = false)]
async fn fallback_pages_and_resolutions(pool: PgPool) -> Result<(), BoxError> {
    let p = setup(&pool).await;
    let first = event(&pool, 1).await;
    sqlx::query("INSERT INTO flow_log(aggregate_type,aggregate_id,sequence,event_type,event_version,payload,metadata,event_id)
        SELECT 'Channel','one',n,'Private','1','{}','{}',gen_random_uuid()
        FROM generate_series(2,129) n").execute(&pool).await?;
    let later = event(&pool, 130).await;
    let mut c = pool.acquire().await?;
    p.store
        .record(&mut c, Violation::mapped("pair", &first, "invalid"))
        .await?;
    let row = p.store.list(true, 1).await?.remove(0);
    assert!(matches!(
        p.translator.plan(&mut c, &p.store, &row).await?,
        Err(Refusal::Superseded)
    ));
    p.store
        .record(&mut c, Violation::mapped("pair", &later, "invalid"))
        .await?;
    let other = p.store.list(true, 2).await?.remove(1);
    assert!(p.translator.plan(&mut c, &p.store, &row).await?.is_ok());
    // Explore each possible resolution from the same unresolved state.
    let mut tx = pool.begin().await?;
    p.resolve(&mut tx, other.id, Resolution::Dismissed, "ignored")
        .await?
        .unwrap();
    assert!(p.translator.plan(&mut tx, &p.store, &row).await?.is_ok());
    tx.rollback().await?;
    p.resolve(&mut c, other.id, Resolution::Repaired, "fixed")
        .await?
        .unwrap();
    assert!(matches!(
        p.translator.plan(&mut c, &p.store, &row).await?,
        Err(Refusal::Superseded)
    ));
    Ok(())
}
#[sqlx::test(migrations = false)]
async fn erased_successor_is_unsafe(pool: PgPool) -> Result<(), BoxError> {
    let p = setup(&pool).await;
    let first = event(&pool, 1).await;
    sqlx::query("INSERT INTO flow_log(aggregate_type,aggregate_id,sequence,event_type,event_version,payload,metadata,event_id,erased)
         VALUES('Channel','one',2,'Changed','1','null','{}',gen_random_uuid(),true)").execute(&pool).await?;
    let mut c = pool.acquire().await?;
    p.store
        .record(&mut c, Violation::mapped("pair", &first, "invalid"))
        .await?;
    let row = p.store.list(true, 1).await?.remove(0);
    assert_eq!(
        p.resolve(&mut c, row.id, Resolution::Repaired, "fixed")
            .await?,
        Err(Refusal::Superseded)
    );
    Ok(())
}
