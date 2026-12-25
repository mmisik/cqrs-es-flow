//! Small, closed-world fixture for stopped placement. Only the aggregate key
//! contains an ID. There are no embedded references or running workflows.
use super::*;
use postgres_es_flow::reads::current_generation;
use serde_json::Value;

const GROUPS: [(&str, &str); 3] = [("101", "north"), ("205", "south"), ("309", "west")];

async fn seed(source: &PgPool) {
    postgres_es_flow::migrate(source).await.unwrap();
    setup(source).await;
    sqlx::query(SNAPSHOTS_DDL).execute(source).await.unwrap();
    let orders = pg_snapshot_cqrs::<Order>(source.clone(), vec![], ());
    for key in ["same", "cancel"] {
        for (id, _) in GROUPS {
            let command = if key == "same" {
                OrderCmd::Place
            } else {
                OrderCmd::Cancel
            };
            assert_eq!(
                execute_command(
                    &orders,
                    id,
                    command,
                    [("flow.command_id".into(), key.into())].into()
                )
                .await
                .unwrap(),
                Executed::Applied
            );
        }
    }
    // A retained deduplication key cannot be reconstructed from event metadata.
    sqlx::query(
        "INSERT INTO flow_commands(aggregate_type,aggregate_id,command_id)
                VALUES ('Order','205','retained')",
    )
    .execute(source)
    .await
    .unwrap();
}

// Compare every field except cluster-local transaction IDs and positions.
// Log order is part of the comparison. The other tables are unordered.
#[derive(Default, PartialEq)]
struct Inventory {
    events: Vec<Value>,
    log: Vec<Value>,
    commands: Vec<Value>,
    snapshots: Vec<Value>,
}

impl Inventory {
    async fn read(pool: &PgPool) -> Self {
        let empty: bool = sqlx::query_scalar(
            "SELECT NOT flow_restore_pending() AND NOT EXISTS (
                SELECT FROM flow_checkpoints UNION ALL SELECT FROM flow_sagas
                UNION ALL SELECT FROM flow_history UNION ALL SELECT FROM flow_deadlines
                UNION ALL SELECT FROM flow_waits UNION ALL SELECT FROM flow_view_rows
                UNION ALL SELECT FROM flow_projection_generations)
             AND to_regclass('flow_outbox') IS NULL AND to_regclass('flow_inbox') IS NULL
             AND to_regclass('flow_imports') IS NULL",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        assert!(empty, "unmapped workflow or projection state");
        Self {
            events: sqlx::query_scalar(
                "SELECT to_jsonb(e) FROM events e ORDER BY aggregate_id,sequence",
            )
            .fetch_all(pool)
            .await
            .unwrap(),
            log: sqlx::query_scalar(
                "SELECT to_jsonb(l)-'tx'-'position' FROM flow_log l ORDER BY tx,position",
            )
            .fetch_all(pool)
            .await
            .unwrap(),
            commands: sqlx::query_scalar(
                "SELECT to_jsonb(c)-'tx' FROM flow_commands c ORDER BY aggregate_id,command_id",
            )
            .fetch_all(pool)
            .await
            .unwrap(),
            snapshots: sqlx::query_scalar(
                "SELECT to_jsonb(s) FROM aggregate_snapshots s ORDER BY aggregate_id",
            )
            .fetch_all(pool)
            .await
            .unwrap(),
        }
    }

    fn split(self, router: &Router<App>) -> Option<BTreeMap<String, Self>> {
        let mut result = BTreeMap::<String, Self>::new();
        let mut distribute = |rows: Vec<Value>, field: fn(&mut Self) -> &mut Vec<Value>| {
            for mut row in rows {
                if row["aggregate_type"] != "Order" {
                    return None;
                }
                let (_, group) = GROUPS.iter().find(|(old, _)| row["aggregate_id"] == *old)?;
                let route = router.group(4, group, 7, "42").ok()?;
                row["aggregate_id"] = Value::String(route.id);
                let target = result.entry(route.placement.shard.clone()).or_default();
                field(target).push(row);
            }
            Some(())
        };
        distribute(self.events, |t| &mut t.events)?;
        distribute(self.log, |t| &mut t.log)?;
        distribute(self.commands, |t| &mut t.commands)?;
        distribute(self.snapshots, |t| &mut t.snapshots)?;
        Some(result)
    }

    async fn stage(&self, pool: &PgPool) {
        assert!(Self::read(pool).await == Self::default());
        let mut tx = pool.begin().await.unwrap();
        // Keep ownership, capture and deduplication triggers enabled. Recreate
        // destination-local cursors in the source's delivery order.
        sqlx::query(
            "INSERT INTO events
            SELECT e.* FROM jsonb_populate_recordset(NULL::events,$1) e
            JOIN jsonb_array_elements($2) WITH ORDINALITY l(row_data,ord)
              ON e.aggregate_type=l.row_data->>'aggregate_type'
             AND e.aggregate_id=l.row_data->>'aggregate_id'
             AND e.sequence=(l.row_data->>'sequence')::bigint
            ORDER BY l.ord",
        )
        .bind(sqlx::types::Json(&self.events))
        .bind(sqlx::types::Json(&self.log))
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("UPDATE flow_log l SET occurred_at=s.occurred_at
            FROM jsonb_populate_recordset(NULL::flow_log,$1) s
            WHERE (l.aggregate_type,l.aggregate_id,l.sequence)=(s.aggregate_type,s.aggregate_id,s.sequence)")
            .bind(sqlx::types::Json(&self.log)).execute(&mut *tx).await.unwrap();
        sqlx::query(
            "INSERT INTO flow_commands(aggregate_type,aggregate_id,command_id,recorded_at)
            SELECT aggregate_type,aggregate_id,command_id,recorded_at
            FROM jsonb_populate_recordset(NULL::flow_commands,$1)
            ON CONFLICT (aggregate_type,aggregate_id,command_id)
            DO UPDATE SET recorded_at=excluded.recorded_at",
        )
        .bind(sqlx::types::Json(&self.commands))
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO aggregate_snapshots
            SELECT * FROM jsonb_populate_recordset(NULL::aggregate_snapshots,$1)",
        )
        .bind(sqlx::types::Json(&self.snapshots))
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
}

async fn exercise(router: &Router<App>, retry: bool) {
    for (_, group) in GROUPS {
        let route = router.group(4, group, 7, "42").unwrap();
        assert_eq!(place(&route).await, Executed::Duplicate);
        let pool = &route.app.pool;
        let orders = pg_snapshot_cqrs::<Order>(pool.clone(), vec![], ());
        if group == "south" {
            assert_eq!(
                execute_command(
                    &orders,
                    &route.id,
                    OrderCmd::Expire,
                    [("flow.command_id".into(), "retained".into())].into()
                )
                .await
                .unwrap(),
                Executed::Duplicate
            );
        }
        let outcome = execute_command(
            &orders,
            &route.id,
            OrderCmd::Expire,
            [("flow.command_id".into(), "fresh".into())].into(),
        )
        .await
        .unwrap();
        assert_eq!(
            outcome,
            if retry {
                Executed::Duplicate
            } else {
                Executed::Applied
            }
        );
        assert_eq!(
            order_events(pool, &route.id).await,
            ["Placed", "Cancelled", "Expired"]
        );
        let head: (i64, i64) = sqlx::query_as(
            "SELECT last_sequence,
            (SELECT count(*) FROM flow_log WHERE aggregate_id=$1)
            FROM aggregate_snapshots WHERE aggregate_id=$1",
        )
        .bind(&route.id)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(head, (3, 3));
    }
}

#[tokio::test]
#[ignore = "tests/topology/shards.py --placement orchestrates three disposable primaries"]
async fn offline() {
    let phase = std::env::var("FLOW_PHASE").unwrap();
    if phase == "seed" {
        let source = PgPool::connect(&std::env::var("FLOW_URL_S").unwrap())
            .await
            .unwrap();
        seed(&source).await;
        return;
    }
    let stores = stores(if phase == "stage" {
        "prepare"
    } else {
        "reopen"
    })
    .await;
    let router = manifest().connect(stores, build).await.unwrap();
    if matches!(phase.as_str(), "activate" | "retry") {
        exercise(&router, phase == "retry").await;
        return;
    }
    let source = PgPool::connect(&std::env::var("FLOW_URL_S").unwrap())
        .await
        .unwrap();
    let system: String =
        sqlx::query_scalar("SELECT system_identifier::text FROM pg_control_system()")
            .fetch_one(&source)
            .await
            .unwrap();
    assert_eq!(system, std::env::var("FLOW_SYSTEM_S").unwrap());
    postgres_es_flow::verify(&source, "events", Default::default())
        .await
        .unwrap();
    let history = current_generation(&source).await.unwrap();
    let complete: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (
            SELECT FROM events e FULL JOIN flow_log l USING(aggregate_type,aggregate_id,sequence)
            WHERE l.erased IS DISTINCT FROM false OR e.sequence IS NULL
               OR (to_jsonb(l)-'tx'-'position'-'erased'-'occurred_at') <> to_jsonb(e)
         ) AND NOT EXISTS (
            SELECT FROM events GROUP BY aggregate_type,aggregate_id
            HAVING min(sequence) <> 1 OR max(sequence) <> count(*)
         )",
    )
    .fetch_one(&source)
    .await
    .unwrap();
    assert!(
        complete,
        "incomplete, redacted or inconsistent source history"
    );
    let mut inventory = Inventory::read(&source).await;
    assert_eq!(
        (
            inventory.events.len(),
            inventory.log.len(),
            inventory.commands.len(),
            inventory.snapshots.len()
        ),
        (6, 6, 7, 3)
    );
    if phase == "stage" {
        inventory
            .commands
            .push(serde_json::json!({"aggregate_type":"Order","aggregate_id":"unknown"}));
        assert!(inventory.split(&router).is_none());
        inventory = Inventory::read(&source).await;
    }
    let expected = inventory.split(&router).unwrap();
    let mut mismatches = Vec::new();
    for (name, app) in router.applications() {
        assert_ne!(current_generation(&app.pool).await.unwrap(), history);
        if phase == "stage" {
            expected[name].stage(&app.pool).await;
        }
        if Inventory::read(&app.pool).await != expected[name] {
            mismatches.push(name);
        }
    }
    match phase.as_str() {
        "reject" => assert_eq!(mismatches, ["B"]),
        "validate" | "stage" => assert!(mismatches.is_empty()),
        _ => panic!("unexpected phase"),
    }
}
