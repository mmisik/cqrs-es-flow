//! Stop the importer at observable SQL boundaries without modifying the library.
use super::*;
use sqlx::postgres::PgConnectOptions;

// The statement trigger runs before the cursor comparison or row lock.
// The row trigger runs after the first increment, inside the batch transaction.
const GATES: &str = "
CREATE FUNCTION delay_import() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('application_name') = TG_ARGV[0] THEN
        PERFORM pg_advisory_xact_lock(106);
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER fetched BEFORE UPDATE OF tx ON flow_imports
    FOR EACH STATEMENT EXECUTE FUNCTION delay_import('fetched');
CREATE TRIGGER folding AFTER INSERT ON flow_import_rows
    FOR EACH ROW EXECUTE FUNCTION delay_import('folding');";

async fn check_input(source: &PgPool, dest: &PgPool, shard: &str, count: i64) {
    let expected = if count == 0 {
        ("0".to_owned(), 0)
    } else {
        sqlx::query_as(
            "SELECT l.tx::text,l.position FROM flow_log l
             ORDER BY l.tx,l.position OFFSET $1 LIMIT 1",
        )
        .bind(count - 1)
        .fetch_one(source)
        .await
        .unwrap()
    };
    assert_eq!(count_cursor(dest, shard).await, expected, "{shard} cursor");
    let actual: Vec<_> = rows(dest)
        .await
        .into_iter()
        .filter(|r| r.0 == shard)
        .collect();
    if count == 0 {
        assert!(actual.is_empty());
    } else {
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].3, count);
    }
}

async fn delayed_import(
    router: &Router<App>,
    b: &PgPool,
    winner: &Combined<'_, App, Count>,
    phase: &str,
    advance: usize,
) {
    let options = std::env::var("FLOW_URL_B")
        .unwrap()
        .parse::<PgConnectOptions>()
        .unwrap()
        .application_name(phase);
    let pool = PgPoolOptions::new().connect_with(options).await.unwrap();
    let delayed = Combined::<_, Count>::open(router, pool).await.unwrap();
    let mut gate = b.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(106)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let release = async {
        eventually("import reached gate", BUDGET, || async {
            sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
                    AND classid=0 AND objid=106 AND objsubid=1 AND NOT granted)",
            )
            .fetch_one(b)
            .await
            .unwrap()
        })
        .await;
        if advance == 0 {
            // No unwinding, rollback or connection cleanup in the importer.
            std::process::exit(if phase == "fetched" { 71 } else { 72 });
        }
        assert_eq!(winner.import("A", advance).await.unwrap(), advance);
        gate.commit().await.unwrap();
    };
    let limit = if advance == 0 { 3 } else { 1 };
    let (result, ()) = tokio::join!(delayed.import("A", limit), release);
    assert_eq!(result.unwrap(), 0);
}

#[tokio::test]
#[ignore = "tests/topology/shards.py --import-crashes expects abrupt process exits"]
async fn replay() {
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
        sqlx::raw_sql(GATES).execute(b).await.unwrap();
        for route in [&north, &south] {
            for cmd in [OrderCmd::Place, OrderCmd::Cancel, OrderCmd::Expire] {
                route.send(handle, cmd, Uuid::new_v4()).await.unwrap();
            }
        }
        return;
    }
    let view = Combined::<_, Count>::open(&router, b.clone())
        .await
        .unwrap();
    check_input(a, b, "A", 0).await;
    if phase != "retry" {
        check_input(b, b, "B", 0).await;
    }
    match phase.as_str() {
        "fetched" | "folding" => delayed_import(&router, b, &view, &phase, 0).await,
        "committed" => {
            // B was written last. Lose the caller's result before any retry bookkeeping.
            assert_eq!(view.import("B", 3).await.unwrap(), 3);
            std::process::exit(73);
        }
        "retry" => {
            check_input(b, b, "B", 3).await;
            assert_eq!(view.import("B", 3).await.unwrap(), 0);
            // Deliver the exact same first event twice, then deliver event 2
            // after a competing batch has already committed events 2 and 3.
            delayed_import(&router, b, &view, "fetched", 1).await;
            check_input(a, b, "A", 1).await;
            delayed_import(&router, b, &view, "fetched", 2).await;
            assert_eq!(view.import("A", 3).await.unwrap(), 0);
            check_input(a, b, "A", 3).await;
            check_input(b, b, "B", 3).await;
            let mut expected = reference(a, "A").await;
            expected.extend(reference(b, "B").await);
            assert_eq!(rows(b).await, expected);
        }
        _ => panic!("unexpected phase"),
    }
}
