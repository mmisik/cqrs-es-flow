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

use cqrs_es_flow::conformance::messaging::{
    PublicationFixture, ordered_repair, transactional_publication,
};
struct Fixture(Publication<Pair, Facts>);
impl PublicationFixture for Fixture {
    type Store = PgMessaging;
    fn store(&self) -> &PgMessaging {
        &self.0.store
    }
    async fn expected(&self, event: &LogEvent) -> Result<[Envelope; 2], BoxError> {
        let mut c = self.store().0.acquire().await?;
        let Translation::Facts(v) = self.0.translator.translate(&mut c, event).await? else {
            return Err("expected facts".into());
        };
        v.try_into().map_err(|_| "expected two facts".into())
    }
    fn encode(&self, fact: &Envelope) -> Result<Vec<u8>, BoxError> {
        Ok(encode_checked(&self.0.translator.facts, fact)?)
    }
    async fn apply(&self, event: &LogEvent) -> Result<(), BoxError> {
        let mut c = self.store().0.acquire().await?;
        self.0.apply(&mut c, event).await
    }
    async fn conflict(&self, fact: &Envelope) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO flow_integration_outbox(logical_id,message_id,body) VALUES($1,$2,'conflict')")
            .bind(fact.logical_id).bind(fact.id).execute(&self.store().0).await?;
        Ok(())
    }
    async fn clear_conflict(&self, id: Uuid) -> Result<(), BoxError> {
        sqlx::query("DELETE FROM flow_integration_outbox WHERE logical_id=$1")
            .bind(id)
            .execute(&self.store().0)
            .await?;
        Ok(())
    }
    async fn rows(&self) -> Result<std::collections::BTreeMap<Uuid, Vec<u8>>, BoxError> {
        Ok(
            sqlx::query_as("SELECT logical_id,body FROM flow_integration_outbox")
                .fetch_all(&self.store().0)
                .await?
                .into_iter()
                .collect(),
        )
    }
    async fn record(&self, event: &LogEvent, other_subscription: bool) -> Result<(), BoxError> {
        let mut conn = self.store().0.acquire().await?;
        self.store()
            .record(
                &mut conn,
                Violation::mapped(
                    if other_subscription {
                        "other"
                    } else {
                        Pair::SUBSCRIPTION
                    },
                    event,
                    "test",
                ),
            )
            .await?;
        Ok(())
    }
    async fn resolve(&self, id: i64, action: Resolution) -> Result<Result<(), Refusal>, BoxError> {
        let mut conn = self.store().0.acquire().await?;
        Ok(self
            .0
            .resolve(&mut conn, id, action, "reviewed")
            .await?
            .map(|_| ()))
    }
    async fn publish_and_purge(&self) -> Result<(), BoxError> {
        let pool = &self.store().0;
        sqlx::query(
            "UPDATE flow_integration_outbox SET published_at=clock_timestamp()-interval '31 days'",
        )
        .execute(pool)
        .await?;
        assert_eq!(
            purge_published(pool, Duration::from_secs(30 * 86400), 1000).await?,
            2
        );
        Ok(())
    }
}

#[sqlx::test(migrations = false)]
async fn all_or_none_and_stable_bytes(pool: PgPool) -> Result<(), BoxError> {
    let f = Fixture(setup(&pool).await);
    transactional_publication(&f, &event(&pool, 1).await).await?;
    assert_eq!(
        purge_published(&pool, Duration::from_secs(1), 1000).await?,
        0
    );
    Ok(())
}
#[sqlx::test(migrations = false)]
async fn retained_history_and_subscription_scope(pool: PgPool) -> Result<(), BoxError> {
    let f = Fixture(setup(&pool).await);
    ordered_repair(&f, &event(&pool, 1).await, &event(&pool, 2).await).await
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

#[sqlx::test(migrations = false)]
async fn outbox_health_and_broker_failures(pool: PgPool) -> Result<(), BoxError> {
    use observation::*;
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    #[derive(Default)]
    struct Capture {
        failures: AtomicUsize,
        samples: Mutex<Vec<(String, u64)>>,
    }
    impl Observe for Capture {
        fn event(&self, event: Event<'_>) {
            match event {
                Event::PublishFailed => {
                    self.failures.fetch_add(1, Ordering::Relaxed);
                }
                Event::Gauge(Gauge::OpenViolations, value) => {
                    self.samples
                        .lock()
                        .unwrap()
                        .push(("open".into(), value as u64));
                }
                Event::Gauge(Gauge::ViolationsOpen(reason), value) => {
                    self.samples
                        .lock()
                        .unwrap()
                        .push((reason.clone(), value as u64));
                }
                Event::Gauge(Gauge::Unpublished, value) => {
                    self.samples
                        .lock()
                        .unwrap()
                        .push(("pending".into(), value as u64));
                }
                _ => {}
            }
        }
    }
    struct Offline;
    impl Publisher for Offline {
        async fn publish(&self, _: &str, _: Uuid, _: &[u8]) -> Result<(), BoxError> {
            Err("unavailable".into())
        }
    }
    let p = setup(&pool).await;
    let store = &p.store;
    assert_eq!(store.snapshot().await?, OutboxSnapshot::default());
    let mut c = pool.acquire().await?;
    p.apply(&mut c, &event(&pool, 1).await).await?;
    for (n, reason) in [(2, "format"), (3, "format"), (4, "size")] {
        store
            .record(
                &mut c,
                Violation::mapped("pair", &event(&pool, n).await, reason),
            )
            .await?;
    }
    let row = store.list(true, 1).await?.remove(0);
    p.resolve(&mut c, row.id, Resolution::Dismissed, "ignored")
        .await?
        .unwrap();
    let obs = Capture::default();
    let mut samples = OutboxSamples::default();
    sqlx::query(
        "UPDATE flow_integration_outbox SET created_at=clock_timestamp()-interval '10 seconds'",
    )
    .execute(&pool)
    .await?;
    assert!(matches!(
        publish_one_observed(
            store,
            &Offline,
            &p.translator.facts,
            Duration::from_secs(60),
            &cqrs_es_flow::RetryPolicy::default(),
            &obs
        )
        .await?,
        PublishOutcome::Retry(_)
    ));
    assert_eq!(obs.failures.load(Ordering::Relaxed), 1);
    let s = store.snapshot().await?;
    assert_eq!(s.unpublished, 2);
    assert!(s.oldest >= Duration::from_secs(10));
    assert_eq!(
        s.reasons["format"],
        ViolationCounts {
            recorded: 2,
            open: 1
        }
    );
    assert_eq!(s.reasons["size"].open, 1);
    let (age, open) = store.health().await?;
    assert!(age >= Duration::from_secs(10));
    assert_eq!(open, 2);
    refresh_publications(store, &obs).await?;
    assert!(obs.samples.lock().unwrap().contains(&("open".into(), 2)));
    obs.samples.lock().unwrap().clear();
    samples.refresh(store, &obs).await?;
    assert!(obs.samples.lock().unwrap().contains(&("open".into(), 2)));
    obs.samples.lock().unwrap().clear();
    sqlx::query("ALTER TABLE flow_integration_violations RENAME TO unavailable")
        .execute(&pool)
        .await?;
    assert!(samples.refresh(store, &obs).await.is_err());
    assert!(obs.samples.lock().unwrap().is_empty());
    sqlx::query("ALTER TABLE unavailable RENAME TO flow_integration_violations")
        .execute(&pool)
        .await?;
    for row in store.list(true, 10).await? {
        p.resolve(&mut c, row.id, Resolution::Dismissed, "ignored")
            .await?
            .unwrap();
    }
    sqlx::query("DELETE FROM flow_integration_violations WHERE reason='size'")
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE flow_integration_outbox SET published_at=clock_timestamp()")
        .execute(&pool)
        .await?;
    assert_eq!(store.health().await?, (Duration::ZERO, 0));
    refresh_publications(store, &obs).await?;
    samples.refresh(store, &obs).await?;
    let final_snapshot = store.snapshot().await?;
    assert_eq!(final_snapshot.unpublished, 0);
    assert_eq!(final_snapshot.oldest, Duration::ZERO);
    assert!(
        final_snapshot
            .reasons
            .values()
            .all(|counts| counts.open == 0)
    );
    let values = obs.samples.lock().unwrap();
    for key in ["open", "format", "size", "pending"] {
        assert!(values.contains(&(key.into(), 0)));
    }
    Ok(())
}

/// Two concurrent repairs on the same subscription and aggregate serialize on a
/// transaction-scoped lock so an older event cannot commit after a newer repair.
#[sqlx::test(migrations = false)]
async fn concurrent_ordered_repairs_serialize_per_aggregate(pool: PgPool) -> Result<(), BoxError> {
    let p = setup(&pool).await;
    let first = event(&pool, 1).await;
    let second = event(&pool, 2).await;
    let mut setup_conn = pool.acquire().await?;
    p.store
        .record(
            &mut setup_conn,
            Violation::mapped("pair", &first, "invalid"),
        )
        .await?;
    p.store
        .record(
            &mut setup_conn,
            Violation::mapped("pair", &second, "invalid"),
        )
        .await?;
    let rows = p.store.list(true, 10).await?;
    assert_eq!(rows.len(), 2);
    let first_id = rows[0].id;
    let second_id = rows[1].id;

    // Begin repairing event 2 and hold its transaction open before commit.
    let mut tx_second = pool.begin().await?;
    let locked_second = p.store.lock(&mut tx_second, second_id).await?.unwrap();
    let facts_second = p
        .translator
        .plan(&mut tx_second, &p.store, &locked_second)
        .await?
        .unwrap();
    for fact in &facts_second {
        postgres_es_flow::messaging::PgOutbox(&mut tx_second)
            .stage(&p.translator.facts, fact)
            .await?;
    }
    p.store
        .resolve(&mut tx_second, second_id, Resolution::Repaired, "fixed")
        .await?;

    // Start repairing event 1 on a second connection while event 2 is still uncommitted.
    let pool_for_first = pool.clone();
    let mut repair_first = tokio::spawn(async move {
        let publication = Publication {
            store: PgMessaging(pool_for_first.clone()),
            translator: Translator {
                mapping: Pair,
                facts: Facts::new(
                    "source",
                    vec![Entry::new::<Change>(true)],
                    4096,
                    Codec::JSON,
                )?,
            },
        };
        let mut conn = pool_for_first.acquire().await?;
        publication
            .resolve(&mut conn, first_id, Resolution::Repaired, "fixed")
            .await
    });

    // Event 1 must block on the shared aggregate repair lock while event 2 is in flight.
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut repair_first)
            .await
            .is_err(),
        "concurrent repair did not wait for in-flight aggregate lock"
    );

    // Commit event 2, mark its facts published and purge them before inspecting event 1.
    tx_second.commit().await?;
    sqlx::query(
        "UPDATE flow_integration_outbox SET published_at=clock_timestamp()-interval '31 days'",
    )
    .execute(&pool)
    .await?;
    assert_eq!(
        purge_published(&pool, Duration::from_secs(30 * 86400), 1000).await?,
        2
    );

    let first_outcome = repair_first
        .await
        .map_err(|e| BoxError::from(e.to_string()))??;
    assert_eq!(first_outcome, Err(Refusal::Superseded));
    let outbox_count: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_integration_outbox")
        .fetch_one(&pool)
        .await?;
    assert_eq!(outbox_count, 0);
    let open = p.store.list(true, 10).await?;
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].id, first_id);
    Ok(())
}

/// A successor published under an earlier configuration still blocks ordered repair
/// if a stricter configuration (such as a lower byte limit) makes it invalid.
#[sqlx::test(migrations = false)]
async fn ordered_repair_refuses_newly_invalid_successor_after_purge(
    pool: PgPool,
) -> Result<(), BoxError> {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Note(String);
    impl Message for Note {
        const KIND: &'static str = "Note";
        const VERSION: u16 = 1;
        const ROUTE: &'static str = "notes";
    }
    struct NoteMapping;
    impl Mapping for NoteMapping {
        type Connection = PgConnection;
        type Public = ();
        const SUBSCRIPTION: &'static str = "notes";
        fn filter(&self) -> Filter {
            Filter::all()
        }
        fn public(&self, _: &str, name: &str) -> Option<()> {
            (name == "Noted").then_some(())
        }
        async fn map(
            &self,
            _: (),
            event: &LogEvent,
            _: &mut PgConnection,
        ) -> Result<Mapped, MapError> {
            let text = event.payload["text"]
                .as_str()
                .ok_or(MapError::Malformed("missing_text"))?;
            Ok(Mapped::Facts(vec![Draft {
                kind: Note::KIND,
                version: Note::VERSION,
                body: serde_json::json!(text),
                occurred_at: Some(event.occurred_at),
            }]))
        }
    }

    postgres_es_flow::migrate(&pool).await?;
    messaging::migrate(&pool).await?;
    let make_publication = |limit| -> Result<Publication<NoteMapping, Facts>, BoxError> {
        Ok(Publication {
            store: PgMessaging(pool.clone()),
            translator: Translator {
                mapping: NoteMapping,
                facts: Facts::new("source", vec![Entry::new::<Note>(true)], limit, Codec::JSON)?,
            },
        })
    };

    let insert = |seq: i64, text: String| {
        let pool = pool.clone();
        async move {
            let id = Uuid::new_v4();
            let payload = serde_json::json!({ "text": text });
            let at = sqlx::query_scalar(
                "INSERT INTO flow_log(aggregate_type, aggregate_id, sequence, event_type,
                        event_version, payload, metadata, event_id)
                    VALUES('Channel', 'size-test', $1, 'Noted', '1', $2, '{}', $3)
                    RETURNING occurred_at",
            )
            .bind(seq)
            .bind(&payload)
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
            LogEvent::new(
                LogPosition::new(1, seq),
                "Channel",
                "size-test",
                seq as u64,
                "Noted",
                payload,
                at,
            )
            .with_event_id(id)
        }
    };

    let first = insert(1, "ok".into()).await;
    let second = insert(2, "x".repeat(300)).await;
    let wide = make_publication(4096)?;
    let mut conn = pool.acquire().await?;
    wide.store
        .record(&mut conn, Violation::mapped("notes", &first, "old_error"))
        .await?;
    wide.apply(&mut conn, &second).await?;
    sqlx::query(
        "UPDATE flow_integration_outbox SET published_at=clock_timestamp()-interval '31 days'",
    )
    .execute(&pool)
    .await?;
    assert_eq!(
        purge_published(&pool, Duration::from_secs(30 * 86400), 1000).await?,
        1
    );

    // Lower the configured byte limit so event 2 now translates as Invalid("oversized")
    // while event 1 still fits.
    let narrow = make_publication(320)?;
    assert!(matches!(
        narrow.translator.translate(&mut conn, &first).await?,
        Translation::Facts(_)
    ));
    assert!(matches!(
        narrow.translator.translate(&mut conn, &second).await?,
        Translation::Invalid("oversized")
    ));

    let row = narrow.store.list(true, 1).await?.remove(0);
    assert_eq!(
        narrow
            .resolve(&mut conn, row.id, Resolution::Repaired, "retry")
            .await?,
        Err(Refusal::Superseded)
    );
    Ok(())
}

/// Ordered repair rejects caller-owned REPEATABLE READ transactions whose snapshot
/// could hide committed successors, and pins top-level repair transactions to READ COMMITTED.
#[sqlx::test(migrations = false)]
async fn ordered_repair_rejects_repeatable_read_and_pins_default_isolation(
    pool: PgPool,
) -> Result<(), BoxError> {
    let p = setup(&pool).await;
    let first = event(&pool, 1).await;
    let second = event(&pool, 2).await;
    let mut setup_conn = pool.acquire().await?;
    p.store
        .record(
            &mut setup_conn,
            Violation::mapped("pair", &first, "invalid"),
        )
        .await?;
    p.store
        .record(
            &mut setup_conn,
            Violation::mapped("pair", &second, "invalid"),
        )
        .await?;
    let rows = p.store.list(true, 10).await?;
    let first_row = &rows[0];
    let second_id = rows[1].id;

    // Open a REPEATABLE READ transaction and pin its snapshot while event 2 is still open.
    let mut rr_tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *rr_tx)
        .await?;
    let _snapshot_pin: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_integration_violations")
        .fetch_one(&mut *rr_tx)
        .await?;

    // Repair, publish, and purge event 2 on a separate connection.
    let mut other_conn = pool.acquire().await?;
    assert_eq!(
        p.resolve(&mut other_conn, second_id, Resolution::Repaired, "fixed")
            .await?,
        Ok(2)
    );
    sqlx::query(
        "UPDATE flow_integration_outbox SET published_at=clock_timestamp()-interval '31 days'",
    )
    .execute(&pool)
    .await?;
    assert_eq!(
        purge_published(&pool, Duration::from_secs(30 * 86400), 1000).await?,
        2
    );

    // Both Publication::resolve and direct Translator::plan must refuse REPEATABLE READ.
    assert!(
        p.resolve(&mut rr_tx, first_row.id, Resolution::Repaired, "stale")
            .await
            .is_err()
    );
    assert!(
        p.translator
            .plan(&mut rr_tx, &p.store, first_row)
            .await
            .is_err()
    );
    rr_tx.rollback().await?;

    let outbox_count: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_integration_outbox")
        .fetch_one(&pool)
        .await?;
    assert_eq!(outbox_count, 0);

    // A non-transactional connection with session default REPEATABLE READ is pinned to
    // READ COMMITTED by Publication::resolve and sees the committed successor.
    let mut default_rr_conn = pool.acquire().await?;
    sqlx::query("SET default_transaction_isolation = 'repeatable read'")
        .execute(&mut *default_rr_conn)
        .await?;
    assert_eq!(
        p.resolve(
            &mut default_rr_conn,
            first_row.id,
            Resolution::Repaired,
            "fixed",
        )
        .await?,
        Err(Refusal::Superseded)
    );
    sqlx::query("RESET default_transaction_isolation")
        .execute(&mut *default_rr_conn)
        .await?;
    Ok(())
}

/// The live path stores its error in `flow_checkpoints.last_error`, so it names the cause.
/// Repair answers an operator and returns the safe reason only.
#[sqlx::test(migrations = false)]
async fn live_failures_name_their_cause_and_repair_hides_it(pool: PgPool) -> Result<(), BoxError> {
    struct Broken;
    impl Mapping for Broken {
        type Connection = PgConnection;
        type Public = ();
        const SUBSCRIPTION: &'static str = "pair";
        fn filter(&self) -> Filter {
            Filter::all()
        }
        fn public(&self, _: &str, _: &str) -> Option<()> {
            Some(())
        }
        async fn map(&self, _: (), _: &LogEvent, _: &mut PgConnection) -> Result<Mapped, MapError> {
            Err(MapError::Failed("permission denied for table stock".into()))
        }
    }
    let p = setup(&pool).await;
    let first = event(&pool, 1).await;
    let mut conn = pool.acquire().await?;
    p.store
        .record(&mut conn, Violation::mapped("pair", &first, "invalid"))
        .await?;
    let id = p.store.list(true, 1).await?[0].id;
    let broken = Publication {
        store: PgMessaging(pool.clone()),
        translator: Translator {
            mapping: Broken,
            facts: p.translator.facts,
        },
    };
    let live = broken.apply(&mut conn, &first).await.unwrap_err();
    assert_eq!(
        live.to_string(),
        "translation unavailable: permission denied for table stock"
    );
    let repair = broken
        .resolve(&mut conn, id, Resolution::Repaired, "retry")
        .await
        .unwrap_err();
    assert_eq!(repair.to_string(), "translation unavailable");

    // A missing outbox table fails while staging.
    let working = setup(&pool).await;
    sqlx::query("ALTER TABLE flow_integration_outbox RENAME TO hidden")
        .execute(&pool)
        .await?;
    let staged = working.apply(&mut conn, &first).await.unwrap_err();
    let text = staged.to_string();
    assert!(
        text.starts_with("fact stage storage failed: ") && text.contains("flow_integration_outbox"),
        "{text}"
    );
    Ok(())
}
