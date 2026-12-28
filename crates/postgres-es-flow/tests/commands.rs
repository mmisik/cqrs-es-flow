//! Recoverable command compatibility and concurrency.
#![allow(clippy::unwrap_used)]
use cqrs_es_flow::messaging::recoverable::*;
use postgres_es_flow::messaging::*;
use sqlx::PgPool;
use std::time::Duration;
use uuid::Uuid;
fn request() -> Claim {
    let id = Uuid::new_v4();
    Claim {
        owner: Uuid::new_v4(),
        identity: Identity {
            message_id: id,
            logical_id: id,
            kind: "Provision".into(),
            source: "client".into(),
            route: "request".into(),
            version: 1,
            correlation_id: id,
            causation_id: None,
            replay_id: None,
        },
        payload_hash: [1; 32],
        command_hash: [2; 32],
        business_key: "key".into(),
        ordering_key: "lock".into(),
        result_route: "reply",
        ttl: Duration::from_secs(60),
        limit: 5,
    }
}
#[sqlx::test(migrations = false)]
async fn concurrent_claims_and_fences(pool: PgPool) {
    migrate(&pool).await.unwrap();
    assert!(Commands::new(pool.clone()).await.is_err());
    migrate_commands(&pool).await.unwrap();
    verify_outbox(&mut pool.acquire().await.unwrap())
        .await
        .unwrap();
    let store = Commands::new(pool.clone()).await.unwrap();
    let q = request();
    let mut other = q.clone();
    other.owner = Uuid::new_v4();
    let (a, b) = tokio::try_join!(store.claim(&q), store.claim(&other)).unwrap();
    let old = match (a, b) {
        (Decision::Run(a), Decision::Defer) | (Decision::Defer, Decision::Run(a)) => a.lease,
        _ => panic!(),
    };
    let mut conflict = q.clone();
    conflict.payload_hash = [3; 32];
    assert!(matches!(
        store.claim(&conflict).await.unwrap(),
        Decision::Conflict
    ));
    conflict.identity.message_id = Uuid::new_v4();
    assert!(matches!(
        store.claim(&conflict).await.unwrap(),
        Decision::Defer
    ));
    for (route, version, source) in [
        ("wrong", 1, "client"),
        ("request", 2, "client"),
        ("request", 1, "other"),
    ] {
        let mut changed = conflict.clone();
        changed.identity.route = route.into();
        changed.identity.version = version;
        changed.identity.source = source.into();
        assert!(matches!(
            store.claim(&changed).await.unwrap(),
            Decision::Conflict
        ));
    }
    conflict.command_hash = [3; 32];
    assert!(matches!(
        store.claim(&conflict).await.unwrap(),
        Decision::Conflict
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*)
            FROM flow_command_violations
            WHERE violation_kind='payload_hash_mismatch' AND stored_payload_hash=$1 AND
                observed_payload_hash=$2"
        )
        .bind(q.payload_hash.as_slice())
        .bind(conflict.payload_hash.as_slice())
        .fetch_one(&pool)
        .await
        .unwrap(),
        5
    );
    sqlx::query("UPDATE flow_command_inbox SET lease_expires_at=clock_timestamp()")
        .execute(&pool)
        .await
        .unwrap();
    let answer = Answer {
        state: Terminal::Failed,
        bytes: vec![0, 255],
    };
    let id = Uuid::new_v4();
    assert!(matches!(
        store.commit(old, id, &answer).await.unwrap(),
        Write::Lost
    ));
    assert!(matches!(
        store.fail(old, "down", Duration::ZERO, 1).await.unwrap(),
        Write::Lost
    ));
    other.owner = Uuid::new_v4();
    let Decision::Run(a) = store.claim(&other).await.unwrap() else {
        panic!()
    };
    assert_eq!(a.delivery_count, 2);
    let mut tx = pool.begin().await.unwrap();
    store.finalize(&mut tx, a.lease, id, &answer).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(store.sweep(1).await.unwrap().is_empty());
    store.commit(a.lease, id, &answer).await.unwrap();
    let (x, y) = tokio::try_join!(store.sweep(1), store.sweep(1)).unwrap();
    assert_eq!(x[0].result_id, y[0].result_id);
    assert_eq!(x[0].answer.bytes, answer.bytes);
    store.published(Uuid::new_v4()).await.unwrap();
    assert!(matches!(
        store.claim(&q).await.unwrap(),
        Decision::Replay(_, false)
    ));
    store.published(q.identity.message_id).await.unwrap();
    assert!(store.sweep(1).await.unwrap().is_empty());
    assert!(matches!(
        store.claim(&q).await.unwrap(),
        Decision::Replay(_, true)
    ));
}
#[sqlx::test(migrations = false)]
async fn application_schema(pool: PgPool) {
    let ddl = include_str!("../src/messaging/0001_commands.sql")
        .replace("flow_command_inbox", "my_inbox")
        .replace("flow_command_violations", "my_violations")
        .replace("result_envelope bytea", "result_envelope jsonb");
    sqlx::raw_sql(&ddl).execute(&pool).await.unwrap();
    assert!(
        Commands::open(pool.clone(), "x; DROP TABLE my_inbox", "my_violations")
            .await
            .is_err()
    );
    let store = Commands::open(pool.clone(), "my_inbox", "my_violations")
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("fixtures/commands.sql"))
        .execute(&pool)
        .await
        .unwrap();
    let rows = store.inspect(32).await.unwrap();
    assert_eq!(rows.len(), 10);
    let gauges = store.counts().await.unwrap();
    assert_eq!(gauges.poisoned[0].1, 1);
    assert_eq!(gauges.expired_leases, 3);
    for row in rows {
        let id = row.identity.message_id;
        assert_eq!(row.payload_hash, [1; 32]);
        let mut claim = request();
        claim.identity = row.identity;
        claim.business_key = id.to_string();
        if row.poisoned {
            assert!(!store.redrive(id, [2; 32], "down", 0).await.unwrap());
            assert!(!store.redrive(id, [1; 32], "wrong", 0).await.unwrap());
            assert!(!store.redrive(id, [1; 32], "down", 1).await.unwrap());
            assert!(store.redrive(id, [1; 32], "down", 0).await.unwrap());
            assert!(!store.redrive(id, [1; 32], "down", 0).await.unwrap());
            assert!(!store.redrive(id, [1; 32], "down", 1).await.unwrap());
        }
        match store.claim(&claim).await.unwrap() {
            Decision::Replay(stored, _) => {
                assert_eq!(stored.answer.bytes, br#"{"ok":true}"#);
                assert_eq!(stored.result_id, id);
            }
            Decision::Run(attempt) => {
                assert_eq!(attempt.delivery_count, 8);
                store
                    .commit(
                        attempt.lease,
                        id,
                        &Answer {
                            state: Terminal::Completed,
                            bytes: b"{}".to_vec(),
                        },
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    store.claim(&claim).await.unwrap(),
                    Decision::Replay(_, false)
                ));
            }
            Decision::Defer => assert!(row.owner.is_some() || row.state == "running"),
            _ => panic!(),
        }
    }
}

#[sqlx::test(migrations = false)]
async fn sweep_skips_corrupt_terminal_row_and_expired_excludes_backoff(pool: PgPool) {
    migrate_commands(&pool).await.unwrap();
    let store = Commands::new(pool.clone()).await.unwrap();

    let waiting = request();
    let Decision::Run(attempt) = store.claim(&waiting).await.unwrap() else {
        panic!("expected initial claim")
    };
    assert!(matches!(
        store
            .release(attempt.lease, Duration::from_secs(60))
            .await
            .unwrap(),
        Write::Applied
    ));
    assert_eq!(store.counts().await.unwrap().expired_leases, 0);

    let mut crashing = request();
    crashing.business_key = "crashing".into();
    crashing.limit = 1;
    let Decision::Run(first) = store.claim(&crashing).await.unwrap() else {
        panic!("expected first claim")
    };
    assert_eq!((first.attempt, first.delivery_count), (1, 1));
    sqlx::query(
        "UPDATE flow_command_inbox SET lease_expires_at=clock_timestamp() WHERE message_id=$1",
    )
    .bind(crashing.identity.message_id)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(store.counts().await.unwrap().expired_leases, 1);
    crashing.owner = Uuid::new_v4();
    assert!(matches!(
        store.claim(&crashing).await.unwrap(),
        Decision::Poisoned
    ));
    assert_eq!(store.counts().await.unwrap().expired_leases, 0);
    let inspected = store
        .inspect(10)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.identity.message_id == crashing.identity.message_id)
        .unwrap();
    assert_eq!(inspected.attempts, 1);
    assert!(inspected.poisoned);
    assert_eq!(inspected.owner, None);
    assert_eq!(inspected.last_code.as_deref(), Some("lease_exhausted"));

    let mut corrupt = request();
    corrupt.business_key = "corrupt".into();
    let Decision::Run(corrupt_attempt) = store.claim(&corrupt).await.unwrap() else {
        panic!("expected claim for corrupt row")
    };
    sqlx::query(
        "UPDATE flow_command_inbox
         SET state='completed', lease_owner=NULL, lease_expires_at=NULL, result_envelope=NULL
         WHERE message_id=$1",
    )
    .bind(corrupt_attempt.lease.message_id)
    .execute(&pool)
    .await
    .unwrap();
    assert!(store.sweep(10).await.unwrap().is_empty());
}

#[sqlx::test(migrations = false)]
async fn sweep_advances_past_failing_rows_and_fences_redrive_generation(pool: PgPool) {
    use cqrs_es_flow::messaging::{BoxError, Publisher};
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::SeqCst},
    };

    struct BlockingSink {
        blocked: Uuid,
        allow_blocked: AtomicBool,
        published: Mutex<Vec<Uuid>>,
    }
    impl Publisher for BlockingSink {
        async fn publish(&self, _: &str, id: Uuid, _: &[u8]) -> Result<(), BoxError> {
            if id == self.blocked && !self.allow_blocked.load(SeqCst) {
                return Err("destination down".into());
            }
            self.published.lock().unwrap().push(id);
            Ok(())
        }
    }

    migrate_commands(&pool).await.unwrap();
    let store = Commands::new(pool.clone()).await.unwrap();

    let mut first = request();
    first.business_key = "first".into();
    let mut second = request();
    second.business_key = "second".into();
    let first_result = Uuid::new_v4();
    let second_result = Uuid::new_v4();
    let answer = Answer {
        state: Terminal::Completed,
        bytes: br#"{"ok":true}"#.to_vec(),
    };
    let Decision::Run(first_attempt) = store.claim(&first).await.unwrap() else {
        panic!("expected first claim");
    };
    assert!(matches!(
        store
            .commit(first_attempt.lease, first_result, &answer)
            .await
            .unwrap(),
        Write::Applied
    ));
    let Decision::Run(second_attempt) = store.claim(&second).await.unwrap() else {
        panic!("expected second claim");
    };
    assert!(matches!(
        store
            .commit(second_attempt.lease, second_result, &answer)
            .await
            .unwrap(),
        Write::Applied
    ));

    let sink = BlockingSink {
        blocked: first_result,
        allow_blocked: AtomicBool::new(false),
        published: Mutex::new(Vec::new()),
    };
    let mut published = 0;
    for _ in 0..5 {
        published += sweep(&store, &sink, 1).await.unwrap();
    }
    assert_eq!(published, 1);
    assert_eq!(*sink.published.lock().unwrap(), vec![second_result]);

    // Restore destination while introducing one new unpublished result per sweep:
    // the bounded sweep pass must still wrap around and publish `first_result`.
    sink.allow_blocked.store(true, SeqCst);
    for seq in 0..20 {
        let mut arrival = request();
        arrival.business_key = format!("arrival-{seq}");
        let Decision::Run(arrival_attempt) = store.claim(&arrival).await.unwrap() else {
            panic!("expected arrival claim");
        };
        assert!(matches!(
            store
                .commit(arrival_attempt.lease, Uuid::new_v4(), &answer)
                .await
                .unwrap(),
            Write::Applied
        ));
        let _ = sweep(&store, &sink, 1).await.unwrap();
    }
    assert!(
        sink.published.lock().unwrap().contains(&first_result),
        "previously failed result starved under continuous arrivals"
    );

    let mut poisoned = request();
    poisoned.business_key = "poisoned-race".into();
    poisoned.limit = 1;
    let Decision::Run(attempt) = store.claim(&poisoned).await.unwrap() else {
        panic!("expected claim");
    };
    assert!(matches!(
        store
            .fail(attempt.lease, "offline", Duration::ZERO, 1)
            .await
            .unwrap(),
        Write::Poisoned
    ));
    assert!(
        store
            .redrive(
                poisoned.identity.message_id,
                poisoned.payload_hash,
                "offline",
                0
            )
            .await
            .unwrap()
    );
    poisoned.owner = Uuid::new_v4();
    let Decision::Run(second_run) = store.claim(&poisoned).await.unwrap() else {
        panic!("expected reclaim after redrive");
    };
    assert!(matches!(
        store
            .fail(second_run.lease, "offline", Duration::ZERO, 1)
            .await
            .unwrap(),
        Write::Poisoned
    ));
    // Stale generation 0 must be rejected atomically once generation 1 is poisoned again.
    assert!(
        !store
            .redrive(
                poisoned.identity.message_id,
                poisoned.payload_hash,
                "offline",
                0
            )
            .await
            .unwrap()
    );
    assert!(
        store
            .redrive(
                poisoned.identity.message_id,
                poisoned.payload_hash,
                "offline",
                1
            )
            .await
            .unwrap()
    );
}
