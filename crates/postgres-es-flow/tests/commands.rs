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
    let g = store.counts().await.unwrap();
    assert_eq!(g.poisoned[0].1, 1);
    for r in rows {
        let id = r.identity.message_id;
        assert_eq!(r.payload_hash, [1; 32]);
        let mut q = request();
        q.identity = r.identity;
        q.business_key = id.to_string();
        if r.poisoned {
            assert!(!store.redrive(id, [2; 32], "down").await.unwrap());
            assert!(!store.redrive(id, [1; 32], "wrong").await.unwrap());
            assert!(store.redrive(id, [1; 32], "down").await.unwrap());
            assert!(!store.redrive(id, [1; 32], "down").await.unwrap());
        }
        match store.claim(&q).await.unwrap() {
            Decision::Replay(a, _) => {
                assert_eq!(a.answer.bytes, br#"{"ok":true}"#);
                assert_eq!(a.result_id, id);
            }
            Decision::Run(a) => {
                assert_eq!(a.delivery_count, 8);
                store
                    .commit(
                        a.lease,
                        id,
                        &Answer {
                            state: Terminal::Completed,
                            bytes: b"{}".to_vec(),
                        },
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    store.claim(&q).await.unwrap(),
                    Decision::Replay(_, false)
                ));
            }
            Decision::Defer => assert!(r.owner.is_some() || r.state == "running"),
            _ => panic!(),
        }
    }
}
