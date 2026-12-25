//! Run the ordinary checkout independently on both primaries.
use super::*;
use cqrs_es_flow::{
    Clock, FlowError,
    store::{
        Claim, DueItem, DueRoutes, FlowStore, NextRun, Operation, OperationOutcome, StepRecord,
    },
};
use postgres_es_flow::{DiagnosticScan, shards::*};
use std::collections::BTreeMap;
use uuid::Uuid;

struct Shop {
    app: PgApp,
    clock: ManualClock,
    worker: Worker,
}

async fn shops() -> Router<Shop> {
    let shards = ["A", "B"].map(|name| Shard {
        name: name.into(),
        database: "flow".into(),
        system: std::env::var(format!("FLOW_SYSTEM_{name}"))
            .unwrap()
            .parse()
            .unwrap(),
    });
    let groups = [("north", "A"), ("west", "A"), ("south", "B")].map(|(group, shard)| Placement {
        owner: Owner::Group(group.into()),
        shard: shard.into(),
        generation: 7,
    });
    let map = Ownership::new(4, shards.into(), groups.into()).unwrap();
    let mut stores = BTreeMap::new();
    for name in ["A", "B"] {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(8)
            .connect(&std::env::var(format!("FLOW_URL_{name}")).unwrap())
            .await
            .unwrap();
        let app = PgApp::install_with(
            pool.clone(),
            PgFlowStoreOptions::default().with_use_worker_clock(true),
        )
        .await
        .unwrap();
        map.provision(name, &pool).await.unwrap();
        stores.insert(name.into(), app.store);
    }
    map.connect_bounded(stores, 16, |store| {
        let app = PgApp::from_store(store);
        let clock = ManualClock::default();
        let worker = app
            .shard_worker(Settings::default())
            .clock(clock.clone())
            .build()
            .unwrap();
        Shop { app, worker, clock }
    })
    .await
    .unwrap()
}

async fn claim(shop: &Shop) -> Claim {
    let mut due = shop
        .app
        .store
        .claim_due(
            shop.clock.now(),
            1,
            Duration::from_secs(5),
            &DueRoutes::any(),
        )
        .await
        .unwrap();
    let DueItem::Workflow { claim, .. } = due.pop().unwrap() else {
        panic!("expected checkout")
    };
    claim
}

async fn lease_race(north: &Routed<'_, Shop>, south: &Routed<'_, Shop>) {
    let a = north.app;
    let store = &a.app.store;
    a.clock.advance(Duration::from_secs(31));
    let lost = claim(a).await;
    a.clock.advance(Duration::from_secs(5));
    let replacement = claim(a).await;
    assert_eq!(lost.id, replacement.id);
    assert_ne!(lost.token, replacement.token);
    let now = a.clock.now();
    for (db, stale) in [(store, lost), (&south.app.app.store, replacement)] {
        assert!(matches!(
            db.finish_step(stale, StepRecord::Completed, now).await,
            Err(FlowError::ClaimLost)
        ));
    }
    let before = store.history_page(lost.id, None, 100).await.unwrap();
    let remote: NextRun = serde_json::from_value(serde_json::json!({
        "Remote": {"command":{"source":north.id,"target":south.id,"kind":"payment.v1",
                               "payload":null,"expires_at":null,"cause":null},"check_at":now}
    }))
    .unwrap();
    let decision = StepRecord::advanced("Confirm", serde_json::json!({}), false, remote);
    assert!(matches!(
        store.finish_step(replacement, decision, now).await,
        Err(FlowError::InvalidRemoteCommand(_))
    ));
    assert_eq!(
        store.history_page(lost.id, None, 100).await.unwrap(),
        before
    );
    assert_eq!(
        store.instance(lost.id).await.unwrap().unwrap().meta.step,
        "AwaitPayment"
    );
    a.clock.advance(Duration::from_secs(5));
    settle(&a.app, &a.worker).await;
}

async fn operations(router: &Router<Shop>, b: &Shop) {
    let scan = DiagnosticScan {
        workflow: Some("checkout".into()),
        limit: 10,
        count_total: true,
        ..Default::default()
    };
    let (a, na) = router.diagnostics("A", &scan).await.unwrap();
    let (b_rows, nb) = router.diagnostics("B", &scan).await.unwrap();
    assert_eq!((na, nb), (1, 1));
    let (north, south) = (&a[0], &b_rows[0]);
    assert_eq!((north.shard(), south.shard()), ("A", "B"));
    assert_ne!(north.meta().id, south.meta().id);
    let first = router.history_page(north, None, 1).await.unwrap();
    let cursor = &first[0].0;
    assert!(router.history_page(south, Some(cursor), 1).await.is_err());
    let rest = router.history_page(north, Some(cursor), 100).await.unwrap();
    assert!(!rest.is_empty());
    assert!(rest.iter().all(|(_, e)| e.subject_id == north.meta().id));
    let request = Uuid::from_u128(42);
    let stop = || Operation::terminate("manual stop");
    let action = south.action(request, stop());
    assert_ne!(
        north.action(request, stop()).operation_id,
        action.operation_id
    );
    let now = b.clock.now();
    assert!(router.operate(north, action.clone(), now).await.is_err());
    assert_eq!(
        router.operate(south, action, now).await.unwrap(),
        OperationOutcome::Applied
    );
    assert_eq!(
        router
            .operate(south, south.action(request, stop()), now)
            .await
            .unwrap(),
        OperationOutcome::AlreadyApplied
    );
    let ops = router.history_page(south, None, 100).await.unwrap();
    assert_eq!(
        ops.iter()
            .filter(|(_, e)| e.kind == "operator.terminate")
            .count(),
        1
    );
}

#[tokio::test]
#[ignore = "tests/topology/shards.py --local-checkout uses disposable primaries"]
async fn checkout() {
    let router = shops().await;
    let north = router.group(4, "north", 7, "42").unwrap();
    let west = router.group(4, "west", 7, "42").unwrap();
    let south = router.group(4, "south", 7, "42").unwrap();
    for route in [&north, &south] {
        let shop = route.app;
        place(&shop.app, &route.id).await;
        settle(&shop.app, &shop.worker).await;
        let hint: String = sqlx::query_scalar(
            "SELECT aggregate_id FROM flow_waits WHERE kind='hint' AND aggregate_type='Payment'",
        )
        .fetch_one(&shop.app.pool)
        .await
        .unwrap();
        assert_eq!(hint, route.id);
    }
    lease_race(&north, &south).await;
    operations(&router, south.app).await;
    let (a, b) = (north.app, south.app);
    place(&a.app, &west.id).await;
    settle(&a.app, &a.worker).await;
    a.app
        .payments
        .execute(&north.id, PaymentCommand::Capture { amount_cents: 4200 })
        .await
        .unwrap();
    settle(&a.app, &a.worker).await;
    assert_eq!(summary(&a.app, &north.id).await.unwrap().0, "confirmed");
    assert_eq!(summary(&a.app, &west.id).await.unwrap().0, "reserved");
    assert!(summary(&b.app, &north.id).await.is_none());
    assert!(summary(&a.app, &south.id).await.is_none());
    a.clock.advance(Duration::from_secs(960));
    b.clock.advance(Duration::from_secs(25 * 3600));
    settle(&a.app, &a.worker).await;
    settle(&b.app, &b.worker).await;
    for (route, status, event) in [
        (&north, "confirmed", "Confirmed"),
        (&west, "cancelled", "Cancelled"),
        (&south, "expired", "Expired"),
    ] {
        let app = &route.app.app;
        assert_eq!(summary(app, &route.id).await.unwrap().0, status);
        assert_eq!(
            order_events(app, &route.id).await,
            ["Placed", "StockReserved", event]
        );
        let armed: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_waits")
            .fetch_one(&app.pool)
            .await
            .unwrap();
        assert_eq!(armed, 0);
    }
}
