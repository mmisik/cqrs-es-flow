//! Destination B also serves its own independent source.
use super::*;
use cqrs_es_flow::{FlowError, Handle, LogEvent};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};

struct Count;
static FAIL_SECOND: AtomicBool = AtomicBool::new(false);

impl CombinedView for Count {
    const NAME: &'static str = "counts";
    fn apply(previous: Option<Value>, event: &LogEvent) -> Result<Option<Value>, FlowError> {
        if event.sequence == 2 && FAIL_SECOND.swap(false, Ordering::SeqCst) {
            return Err(FlowError::Invalid("injected fold failure".into()));
        }
        let count = previous.map(|v| v.as_i64().unwrap()).unwrap_or_default();
        Ok(Some(Value::from(count + 1)))
    }
}

fn handle(app: &App) -> Handle<Order> {
    Handle::new(orders(&app.pool))
}

async fn xid(pool: &PgPool) -> u64 {
    sqlx::query_scalar::<_, String>("SELECT pg_current_xact_id()::text")
        .fetch_one(pool)
        .await
        .unwrap()
        .parse()
        .unwrap()
}

async fn reference(pool: &PgPool) -> Vec<(String, i64)> {
    sqlx::query_as("SELECT aggregate_id,count(*) FROM events GROUP BY aggregate_id ORDER BY 1")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn rows(pool: &PgPool) -> Vec<(String, i64)> {
    sqlx::query_as(
        "SELECT aggregate_id,state::bigint FROM flow_import_rows
                    WHERE projection='counts' ORDER BY 1",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

const SHORT: Duration = Duration::from_millis(150);
const BUDGET: Duration = Duration::from_secs(3);

#[tokio::test]
#[ignore = "benchmarks/shards.py --combined drives a restart and outage"]
async fn projection() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    let router = manifest()
        .connect(stores(&phase).await, build)
        .await
        .unwrap();
    let north = router.group(4, "north", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    let (a, b) = (&north.app.pool, &south.app.pool);
    if phase == "prepare" {
        sqlx::raw_sql(COMBINED_DDL).execute(b).await.unwrap();
    }
    let view = Combined::<_, Count>::open(&router, b.clone())
        .await
        .unwrap();
    if phase == "prepare" {
        // Align real XIDs on fresh databases before their first log inserts.
        let (mut x, mut y) = (xid(a).await, xid(b).await);
        for _ in 0..100 {
            if x == y {
                break;
            }
            if x < y {
                x = xid(a).await;
            } else {
                y = xid(b).await;
            }
        }
        assert_eq!(x, y);
    }
    let one = north
        .send(handle, OrderCmd::Place, Uuid::nil())
        .await
        .unwrap();
    let two = south
        .send(handle, OrderCmd::Place, Uuid::nil())
        .await
        .unwrap();
    let ta = router.token(&one).await.unwrap().unwrap();
    let tb = router.token(&two).await.unwrap().unwrap();
    if phase == "prepare" {
        assert_eq!(one.local().executed, Executed::Applied);
        assert!(one.local().write_id.is_some());
        assert_eq!(ta.local(), tb.local());
        assert_ne!(ta, tb);
        println!("equal positions {}", ta.local());
        assert!(ta.local().to_string().parse::<ShardToken>().is_err());
        assert_eq!(
            serde_json::from_str::<ShardToken>(&serde_json::to_string(&ta).unwrap()).unwrap(),
            ta
        );
        let stale: ShardToken = ta
            .to_string()
            .replace(r#""generation":7"#, r#""generation":8"#)
            .parse()
            .unwrap();
        assert!(view.wait(&[Target::Token(&stale)], BUDGET).await.is_err());
        assert_eq!(view.import("A", 10).await.unwrap(), 1);
        view.wait(&[Target::Sent(&one)], BUDGET).await.unwrap();
        let both = [Target::Token(&ta), Target::Token(&tb)];
        assert!(matches!(
            view.wait(&both, SHORT).await,
            Err(CombinedError::Timeout)
        ));
        view.set_parked("B", true).await.unwrap();
        assert!(matches!(
            view.import("B", 10).await,
            Err(CombinedError::Parked(_))
        ));
        assert!(matches!(
            view.wait(&both, BUDGET).await,
            Err(CombinedError::Parked(_))
        ));
        south
            .send(handle, OrderCmd::Cancel, Uuid::new_v4())
            .await
            .unwrap();
        assert_eq!(router.token(&two).await.unwrap(), Some(tb));
        return;
    }
    assert_eq!(one.local().executed, Executed::Duplicate);
    assert_eq!(two.local().executed, Executed::Duplicate);
    assert_eq!(view.import("A", 10).await.unwrap(), 0);
    assert!(matches!(
        view.import("B", 10).await,
        Err(CombinedError::Parked(_))
    ));
    view.set_parked("B", false).await.unwrap();
    FAIL_SECOND.store(true, Ordering::SeqCst);
    assert!(matches!(
        view.import("B", 10).await,
        Err(CombinedError::Flow(_))
    ));
    assert_eq!(rows(b).await, reference(a).await);
    let (first, second) = tokio::join!(view.import("B", 10), view.import("B", 10));
    assert_eq!(first.unwrap() + second.unwrap(), 2);
    assert_eq!(view.import("B", 10).await.unwrap(), 0);
    let both = [Target::Token(&tb), Target::Sent(&one), Target::Token(&ta)];
    view.wait(&both, BUDGET).await.unwrap();
    let mut expected = reference(a).await;
    expected.extend(reference(b).await);
    assert_eq!(rows(b).await, expected);
    use common::snapshot_fixture::{CounterCommand, DeterministicCounter};
    let counter = router.group(4, "south", 7, "many").unwrap();
    let counters = |app: &App| {
        Handle::<DeterministicCounter>::new(Arc::new(postgres_cqrs(app.pool.clone(), vec![], ())))
    };
    let empty = counter
        .send(counters, CounterCommand::NoOp, Uuid::new_v4())
        .await
        .unwrap();
    let many = counter
        .send(
            counters,
            CounterCommand::IncrementMany { deltas: vec![2, 3] },
            Uuid::new_v4(),
        )
        .await
        .unwrap();
    assert!(router.token(&empty).await.unwrap().is_none());
    view.wait(&[Target::Sent(&empty)], BUDGET).await.unwrap();
    assert_eq!(view.import("B", 1).await.unwrap(), 1);
    assert!(matches!(
        view.wait(&[Target::Sent(&many)], SHORT).await,
        Err(CombinedError::Timeout)
    ));
    assert_eq!(view.import("B", 1).await.unwrap(), 1);
    view.wait(&[Target::Sent(&many)], BUDGET).await.unwrap();
    let mut expected = reference(a).await;
    expected.extend(reference(b).await);
    assert_eq!(rows(b).await, expected);
    let pending = north
        .send(handle, OrderCmd::Cancel, Uuid::new_v4())
        .await
        .unwrap();
    let missing = router.token(&pending).await.unwrap().unwrap();
    stop_a();
    let next = south
        .send(handle, OrderCmd::Expire, Uuid::new_v4())
        .await
        .unwrap();
    assert_eq!(view.import("B", 10).await.unwrap(), 1);
    view.wait(&[Target::Sent(&next), Target::Token(&ta)], BUDGET)
        .await
        .unwrap();
    let targets = [
        Target::Token(&missing),
        Target::Token(&ta),
        Target::Sent(&next),
    ];
    assert!(matches!(
        view.wait(&targets, SHORT).await,
        Err(CombinedError::Timeout)
    ));
    assert!(view.wait(&[Target::Sent(&pending)], SHORT).await.is_err());
    assert!(view.import("A", 10).await.is_err());
}
