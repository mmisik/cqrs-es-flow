//! Dedicated writer fencing and shared stopped and online transfer drills.
use super::*;
#[path = "soak.rs"]
mod soak;
#[path = "workflow_moves.rs"]
mod workflow_moves;
use authority::{Authority, Decision, Endpoint, Phase};
use cqrs_es_flow::FlowError;

async fn endpoint(name: &str) -> Endpoint {
    let shard = Shard {
        name: name.into(),
        database: "flow".into(),
        system: std::env::var(format!("FLOW_SYSTEM_{name}"))
            .unwrap()
            .parse()
            .unwrap(),
    };
    (
        shard,
        PgPool::connect(&std::env::var(format!("FLOW_URL_{name}")).unwrap())
            .await
            .unwrap(),
    )
}

async fn probe(pool: &PgPool, generation: i64, active: bool) {
    // Roll back successful probes so the next generation starts clean.
    for stmt in [
        format!(
            "INSERT INTO events VALUES ('Order','gnorth/{generation}/42',1,'Placed','1','{{}}','{{}}')"
        ),
        "UPDATE flow_sagas SET status='running', claim_token=gen_random_uuid(),
         claimed_until=clock_timestamp()+interval '1 minute' WHERE status='ready'"
            .to_owned(),
    ] {
        let mut tx = pool.begin().await.unwrap();
        let result = sqlx::query(&stmt).execute(&mut *tx).await;
        if active {
            assert_eq!(result.unwrap().rows_affected(), 1);
        } else {
            assert_eq!(
                result
                    .unwrap_err()
                    .as_database_error()
                    .unwrap()
                    .code()
                    .as_deref(),
                Some("FLW11")
            );
        }
        tx.rollback().await.unwrap();
    }
}

async fn check(a: &Endpoint, b: &Endpoint, state: &Decision) {
    let active = matches!(state.phase(), Phase::Active | Phase::Planned);
    tokio::join!(
        probe(
            &a.1,
            state.generation(),
            active && state.source() == a.0.system
        ),
        probe(
            &b.1,
            state.generation(),
            active && state.source() == b.0.system
        )
    );
}

async fn cut(c: &Endpoint, a: &Endpoint, b: &Endpoint, state: &Decision) {
    // A black-holed control connection: TCP accepts but never replies.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let options = (*c.1.connect_options())
        .clone()
        .host("127.0.0.1")
        .port(listener.local_addr().unwrap().port());
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(150))
        .connect_lazy_with(options);
    let isolated = Authority::new((c.0.clone(), pool), a.clone(), b.clone()).unwrap();
    let (advance, repair, ()) = tokio::join!(
        isolated.advance(state),
        isolated.recover(),
        check(a, b, state)
    );
    assert!(matches!(advance, Err(FlowError::Storage(_))));
    assert!(matches!(repair, Err(FlowError::Storage(_))));
}

async fn disconnect_on_write(pool: &PgPool) {
    sqlx::raw_sql(
        "CREATE FUNCTION fail_publication() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$;
         CREATE TRIGGER fail_publication BEFORE UPDATE ON flow_authority
         FOR EACH ROW EXECUTE FUNCTION fail_publication()",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn fail_commit(pool: &PgPool) {
    sqlx::raw_sql(
        "CREATE FUNCTION fail_publication() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected commit loss'; END $$;
        CREATE CONSTRAINT TRIGGER fail_publication AFTER UPDATE ON flow_authority
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_publication()",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn heal(pool: &PgPool) {
    sqlx::raw_sql(
        "DROP TRIGGER fail_publication ON flow_authority; DROP FUNCTION fail_publication()",
    )
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires three fresh primaries via tests/topology/shards.py --authority"]
async fn partitions() {
    let (a, b, c) = tokio::join!(endpoint("A"), endpoint("B"), endpoint("C"));
    let map = Ownership::new(
        1,
        vec![a.0.clone(), b.0.clone()],
        vec![Placement {
            owner: Owner::Group("north".into()),
            shard: "A".into(),
            generation: 7,
        }],
    )
    .unwrap();
    for (shard, pool) in [&a, &b] {
        postgres_es_flow::migrate(pool).await.unwrap();
        setup(pool).await;
        map.provision(&shard.name, pool).await.unwrap();
        sqlx::query(
            "INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status)
             VALUES(gen_random_uuid(),'order','start','{}','start','{}','ready')",
        )
        .execute(pool)
        .await
        .unwrap();
    }
    let one = Authority::new(c.clone(), a.clone(), b.clone()).unwrap();
    let other = endpoint("C").await;
    let two = Authority::new(other.clone(), a.clone(), b.clone()).unwrap();
    let initial = one.install("north", 7).await.unwrap();
    sqlx::query("CREATE TABLE backup AS SELECT * FROM flow_authority")
        .execute(&c.1)
        .await
        .unwrap();
    let mut state = initial.clone();
    for phase in [Phase::Active, Phase::Planned, Phase::Fenced, Phase::Granted] {
        assert_eq!(state.phase(), phase);
        tokio::join!(cut(&c, &a, &b, &state), cut(&other, &a, &b, &state));
        // Disconnect each coordinator after both participant transactions
        // have staged their changes, before the first durable commit.
        disconnect_on_write(&c.1).await;
        for coordinator in [&one, &two] {
            assert!(matches!(
                coordinator.advance(&state).await,
                Err(FlowError::Storage(_))
            ));
            check(&a, &b, &state).await;
        }
        heal(&c.1).await;
        assert_eq!(two.current().await.unwrap(), state);
        state = match phase {
            Phase::Active => {
                let (left, right) = tokio::join!(one.advance(&state), two.advance(&state));
                assert_ne!(left.is_ok(), right.is_ok());
                left.or(right).unwrap()
            }
            Phase::Planned => {
                // Hold an old claim across revocation. Then lose the target
                // commit, leaving only the source's durable fence.
                let mut claim = a.1.begin().await.unwrap();
                sqlx::query("UPDATE flow_sagas SET claim_token=gen_random_uuid()")
                    .execute(&mut *claim)
                    .await
                    .unwrap();
                fail_commit(&b.1).await;
                let pending = one.advance(&state);
                tokio::pin!(pending);
                assert!(
                    tokio::time::timeout(Duration::from_millis(150), &mut pending)
                        .await
                        .is_err()
                );
                probe(&b.1, 8, false).await;
                claim.rollback().await.unwrap();
                assert!(pending.await.is_err());
                heal(&b.1).await;
                assert!(two.current().await.is_err());
                probe(&a.1, 7, false).await;
                probe(&b.1, 8, false).await;
                two.recover().await.unwrap()
            }
            Phase::Fenced => {
                assert!(two.advance(&initial).await.is_err());
                sqlx::query("ALTER TABLE flow_sagas DISABLE TRIGGER flow_require_writer")
                    .execute(&b.1)
                    .await
                    .unwrap();
                assert!(one.advance(&state).await.is_err());
                assert!(two.recover().await.is_err());
                sqlx::query("ALTER TABLE flow_sagas ENABLE TRIGGER flow_require_writer")
                    .execute(&b.1)
                    .await
                    .unwrap();
                one.advance(&state).await.unwrap()
            }
            Phase::Staged | Phase::Cancelled => unreachable!(),
            Phase::Granted => {
                // Both local commits survive a failed control commit.
                fail_commit(&c.1).await;
                assert!(one.advance(&state).await.is_err());
                heal(&c.1).await;
                probe(&a.1, 7, false).await;
                probe(&b.1, 8, true).await;
                assert!(two.advance(&state).await.is_err());
                let active = two.recover().await.unwrap();
                assert!(one.advance(&state).await.is_err());
                active
            }
        };
        check(&a, &b, &state).await;
    }
    assert_eq!(state.generation(), 8);
    assert_eq!(state.source(), b.0.system);
    sqlx::query("UPDATE flow_authority SET decision=(SELECT decision FROM backup)")
        .execute(&c.1)
        .await
        .unwrap();
    assert!(one.current().await.is_err());
    assert!(two.advance(&initial).await.is_err());
    check(&a, &b, &state).await;
    assert_eq!(one.recover().await.unwrap(), state);
    // Reverse direction, including interruption after the B-side commit.
    for _ in 0..3 {
        state = two.advance(&state).await.unwrap();
        check(&a, &b, &state).await;
    }
    fail_commit(&a.1).await;
    assert!(two.advance(&state).await.is_err());
    heal(&a.1).await;
    check(&a, &b, &state).await;
    let last = one.recover().await.unwrap();
    assert_eq!(last.generation(), 9);
    assert_eq!(last.source(), a.0.system);
    check(&a, &b, &last).await;
    assert!(two.advance(&initial).await.is_err());
    assert!(
        sqlx::query("INSERT INTO events VALUES ('Order','gnorth/7/42',1,'Placed','1','{}','{}')")
            .execute(&a.1)
            .await
            .is_err()
    );
}

async fn traffic(pool: &PgPool, id: &str) {
    use cqrs_es_flow::store::{DueRoutes, FlowStore};
    let saga = Uuid::new_v4();
    sqlx::query("INSERT INTO events VALUES('Order',$1,1,'Placed','1','{}','{}')")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,run_at,correlation_id)
        VALUES($1,'order','start','{}','start','{}','ready',now(),$2)")
        .bind(saga).bind(id).execute(pool).await.unwrap();
    let items = PgFlowStore::new(pool.clone())
        .claim_due(
            chrono::Utc::now(),
            10,
            Duration::from_secs(60),
            &DueRoutes::any(),
        )
        .await
        .unwrap();
    assert_eq!(items.len(), 1);
    sqlx::query("UPDATE flow_sagas SET status='completed' WHERE id=$1 RETURNING id")
        .bind(saga)
        .fetch_one(pool)
        .await
        .unwrap();
}

async fn denied(pool: &PgPool, query: &str) {
    let err = sqlx::query(query).execute(pool).await.unwrap_err();
    assert_eq!(
        err.as_database_error().unwrap().code().as_deref(),
        Some("FLW11"),
        "{err}"
    );
}

#[tokio::test]
#[ignore = "requires three fresh primaries via tests/topology/shards.py --stopped"]
async fn stopped() {
    transfer_drill(false).await
}

#[tokio::test]
#[ignore = "requires three fresh primaries via tests/topology/shards.py --online"]
async fn online() {
    transfer_drill(true).await
}

async fn retire_old(op: &Authority, d: &Decision, a: &Endpoint, b: &Endpoint) {
    let inventory = op.retirement_inventory(d).await.unwrap();
    let first = inventory
        .transfers
        .iter()
        .find(|r| r.generation == Some(7))
        .unwrap();
    if d.generation() == 9 {
        assert!(first.remaining["events"] > 0 && first.remaining["flow_transfer_archive"] > 0);
        assert!(
            op.retire_transfer(d, first.transfer, Duration::from_secs(86400))
                .await
                .is_err()
        );
        assert!(
            op.retire_transfer(d, Uuid::new_v4(), Duration::ZERO)
                .await
                .is_err()
        );
    }
    let saved: Option<(Uuid, String, serde_json::Value)> = if d.generation() == 11 {
        sqlx::query_as("SELECT transfer,relation,body FROM flow_transfer_archive WHERE transfer=$1 AND relation='flow_sagas' LIMIT 1")
            .bind(d.transfer()).fetch_optional(&b.1).await.unwrap()
    } else {
        None
    };
    for item in inventory.transfers {
        if item.generation == Some(8) && d.generation() == 9 {
            // B commit fails after A committed its stage removal. Resume
            // against a newer decision on the next trip.
            sqlx::raw_sql(
                "CREATE FUNCTION fail_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'retirement interrupted'; END $$;
                CREATE CONSTRAINT TRIGGER fail_retirement AFTER DELETE ON flow_transfer_archive
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_retirement()",
            )
            .execute(&b.1)
            .await
            .unwrap();
            let err = op
                .retire_transfer(d, item.transfer, Duration::ZERO)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("retirement interrupted"), "{err}");
            sqlx::raw_sql("DROP TRIGGER fail_retirement ON flow_transfer_archive; DROP FUNCTION fail_retirement()")
                .execute(&b.1).await.unwrap();
            let partial = op.retirement_inventory(d).await.unwrap();
            let pending = partial
                .transfers
                .iter()
                .find(|r| r.transfer == item.transfer)
                .unwrap();
            assert!(
                pending.cleared_at.is_none()
                    && pending.remaining["flow_transfer_stage"] == 0
                    && pending.remaining["flow_transfer_archive"] > 0
            );
            assert!(op.retirement_seal(d).await.is_err());
            continue;
        }
        let receipt = op
            .retire_transfer(d, item.transfer, Duration::ZERO)
            .await
            .unwrap();
        assert!(receipt.cleared_at.is_some());
        let again = op
            .retire_transfer(d, item.transfer, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(again.cleared_at, receipt.cleared_at);
        assert!(again.remaining.values().all(|n| *n == 0));
    }
    assert!(sqlx::query_scalar::<_,bool>("SELECT NOT EXISTS(SELECT FROM events WHERE aggregate_id='gnorth/7/42')
        AND NOT EXISTS(SELECT FROM aggregate_snapshots WHERE aggregate_id='gnorth/7/42')
        AND NOT EXISTS(SELECT FROM totals WHERE view_id='gnorth/7/42')
        AND EXISTS(SELECT FROM flow_commands WHERE aggregate_id='gnorth/7/42')
        AND EXISTS(SELECT FROM flow_log WHERE aggregate_id='gnorth/7/42' AND erased AND payload='{}' AND metadata='{}')")
        .fetch_one(&a.1).await.unwrap());
    denied(
        &a.1,
        "INSERT INTO events VALUES ('Order','gnorth/7/42',1,'Placed','1','{}','{}')",
    )
    .await;
    if d.generation() == 11 {
        let seal = op.retirement_seal(d).await.unwrap();
        op.verify_retirement_restore(d, seal).await.unwrap();
        let saved = saved.unwrap();
        sqlx::query("INSERT INTO flow_transfer_archive VALUES ($1,$2,$3)")
            .bind(saved.0)
            .bind(saved.1)
            .bind(saved.2)
            .execute(&b.1)
            .await
            .unwrap();
        assert!(op.verify_retirement_restore(d, seal).await.is_err());
        sqlx::query("DELETE FROM flow_transfer_archive WHERE transfer=$1")
            .bind(saved.0)
            .execute(&b.1)
            .await
            .unwrap();
        sqlx::query("UPDATE totals SET payload='0' WHERE view_id='gnorth/11/42'")
            .execute(&a.1)
            .await
            .unwrap();
        assert!(op.verify_retirement_restore(d, seal).await.is_err());
        sqlx::query("UPDATE totals SET payload='3' WHERE view_id='gnorth/11/42'")
            .execute(&a.1)
            .await
            .unwrap();
        sqlx::query("INSERT INTO flow_owners VALUES ('gnorth',7)")
            .execute(&b.1)
            .await
            .unwrap();
        assert!(op.verify_retirement_restore(d, seal).await.is_err());
        sqlx::query("DELETE FROM flow_owners WHERE owner='gnorth'")
            .execute(&b.1)
            .await
            .unwrap();
        op.verify_retirement_restore(d, seal).await.unwrap();
    }
}

// Model two consistent restore points outside C while the drill is quiescent.
async fn control_image(c: &PgPool) -> serde_json::Value {
    sqlx::query_scalar(
        "SELECT jsonb_build_object('decision',decision,'history',
            (SELECT jsonb_agg(r ORDER BY transfer) FROM flow_retirements r))
         FROM flow_authority",
    )
    .fetch_one(c)
    .await
    .unwrap()
}

async fn restore_control(c: &PgPool, image: &serde_json::Value) {
    let mut tx = c.begin().await.unwrap();
    sqlx::query("UPDATE flow_authority SET decision=$1::jsonb->'decision'")
        .bind(image)
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("DELETE FROM flow_retirements")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO flow_retirements SELECT * FROM jsonb_populate_recordset(NULL::flow_retirements,$1::jsonb->'history')")
        .bind(image).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
}

async fn transfer_drill(online: bool) {
    use cqrs_es_flow::store::{Claim, FlowStore, StepRecord};
    let (a, b, c) = tokio::join!(endpoint("A"), endpoint("B"), endpoint("C"));
    rehearsal(&a, &b, &c, online).await;
    let map = Ownership::new(
        1,
        vec![a.0.clone(), b.0.clone()],
        [("north", "A"), ("west", "A"), ("south", "B")]
            .into_iter()
            .map(|(group, shard)| Placement {
                owner: Owner::Group(group.into()),
                generation: 7,
                shard: shard.into(),
            })
            .collect(),
    )
    .unwrap();
    let mut stores = BTreeMap::new();
    for (shard, pool) in [&a, &b] {
        postgres_es_flow::migrate(pool).await.unwrap();
        setup(pool).await;
        sqlx::query(SNAPSHOTS_DDL).execute(pool).await.unwrap();
        map.provision(&shard.name, pool).await.unwrap();
        stores.insert(shard.name.clone(), PgFlowStore::new(pool.clone()));
    }
    let router = map.connect(stores.clone(), |s| s).await.unwrap();
    for shard in ["A", "B"] {
        router.install_messages(shard).await.unwrap();
    }
    let new_coordinator = || Authority::new(c.clone(), a.clone(), b.clone()).unwrap();
    let state = new_coordinator().install_stopped("north", 7).await.unwrap();
    sqlx::raw_sql(r#"
        INSERT INTO events VALUES ('Order','gnorth/7/42',1,'Placed','1','{}','{"flow.command_id":"first"}');
        INSERT INTO aggregate_snapshots VALUES ('Order','gnorth/7/42',1,1,'{}');
        INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id,claim_token,claimed_until,run_at)
            VALUES(gen_random_uuid(),'order','start','{}','start','{}','running','gnorth/7/42',gen_random_uuid(),now()+interval '10 minutes',now());
        INSERT INTO flow_history(subject_id,kind) SELECT id,'saga.spawned' FROM flow_sagas;
        INSERT INTO flow_waits(instance_id,aggregate_type,aggregate_id,transition)
            SELECT id,'Order','gnorth/7/42',1 FROM flow_sagas;
        INSERT INTO flow_deadlines(id,kind,owner_type,owner_id,due_at,run_at,payload,status,claim_token,claimed_until)
            VALUES(gen_random_uuid(),'pay','Order','gnorth/7/42',now(),now(),'{}','delivering',gen_random_uuid(),now()+interval '10 minutes');
        "#).execute(&a.1).await.unwrap();
    // Place an unrelated destination event at the same local xid and
    // position. Neither coordinate can identify a row across databases.
    sqlx::query("INSERT INTO events VALUES ('Order','gsouth/7/peer',1,'Placed','1','{}','{}')")
        .execute(&b.1)
        .await
        .unwrap();
    let overlap: String = sqlx::query_scalar("SELECT tx::text FROM flow_log WHERE position=1")
        .fetch_one(&b.1)
        .await
        .unwrap();
    sqlx::query("UPDATE flow_log SET tx=$1::text::xid8 WHERE position=1")
        .bind(overlap)
        .execute(&a.1)
        .await
        .unwrap();
    let pair = || common::snapshot_fixture::CounterCommand::IncrementMany { deltas: vec![2, 3] };
    let counter = |app: &PgFlowStore| {
        cqrs_es_flow::Handle::<common::snapshot_fixture::DeterministicCounter>::new(Arc::new(
            postgres_cqrs(app.pool().clone(), vec![], ()),
        ))
    };
    let command = Uuid::new_v4();
    let receipt = router
        .group(1, "north", 7, "multi")
        .unwrap()
        .send(counter, pair(), command)
        .await
        .unwrap();
    let token_before = router.token(&receipt).await.unwrap().unwrap();
    for pool in [&a.1, &b.1] {
        sqlx::query("CREATE TABLE totals(view_id text PRIMARY KEY,version bigint,payload jsonb)")
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::raw_sql("INSERT INTO totals VALUES('gnorth/7/42',1,'1');
        INSERT INTO flow_view_rows(view_table,view_id,subscription,version) VALUES('totals','gnorth/7/42','totals',1);
        INSERT INTO flow_checkpoints(name,tx,position,parked)
        SELECT 'totals',tx,position,true FROM flow_log WHERE aggregate_id='gnorth/7/42';
        INSERT INTO flow_checkpoints(name) VALUES('flow.waits');").execute(&a.1).await.unwrap();
    for pool in [&a.1, &b.1] {
        sqlx::raw_sql("CREATE INDEX flow_log_v1_2 ON flow_log(flow_partition_v1(aggregate_type,aggregate_id,2),tx,position);
            INSERT INTO flow_checkpoints(name,partition_count,routing_version,generation,source_type,view_table,
            projection_revision,event_types,partitions_ready,parked)
            VALUES('parts',2,1,1,'Order','parts_view',1,'{}',true,true);
            INSERT INTO flow_checkpoints(name,projection_name,projection_generation,partition_id)
            SELECT 'part'||i,'parts',1,i FROM generate_series(0,1) i;").execute(pool).await.unwrap();
    }
    sqlx::raw_sql("UPDATE flow_checkpoints c SET tx=l.tx,position=l.position,parked=true FROM flow_log l
        WHERE l.aggregate_id='gnorth/7/42' AND c.projection_name='parts' AND c.partition_id=flow_partition_v1('Order',l.aggregate_id,2);
        INSERT INTO events VALUES('Order','gnorth/7/scrub',1,'Placed','1','{}','{}');
        ").execute(&a.1).await.unwrap();
    let instance: Uuid = sqlx::query_scalar("SELECT id FROM flow_sagas")
        .fetch_one(&a.1)
        .await
        .unwrap();
    let (one, two) = (new_coordinator(), new_coordinator());
    let limits = authority::CopyLimits {
        base_bytes: 1_000_000,
        journal_bytes: 1_000_000,
        batch_bytes: 2048,
        bytes_per_second: 1_000_000,
        pause_ms: 5000,
    };
    let mut capture = Uuid::nil();
    if online {
        online_failures(&one, &state, &a, &b, limits).await;
        capture = one.start_online(&state, limits).await.unwrap();
        let mut spanning = a.1.begin().await.unwrap();
        sqlx::query("UPDATE totals SET payload='2'")
            .execute(&mut *spanning)
            .await
            .unwrap();
        let page = one.copy_online(&state, capture).await.unwrap();
        assert!(page.copied > 0 && page.remaining > 0);
        spanning.commit().await.unwrap();
        sqlx::raw_sql(
            "CREATE FUNCTION fail_copy() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$;
            CREATE TRIGGER fail_copy AFTER INSERT ON flow_transfer_stage
            FOR EACH ROW EXECUTE FUNCTION fail_copy()",
        )
        .execute(&b.1)
        .await
        .unwrap();
        assert!(one.copy_online(&state, capture).await.is_err());
        sqlx::raw_sql("DROP TRIGGER fail_copy ON flow_transfer_stage; DROP FUNCTION fail_copy()")
            .execute(&b.1)
            .await
            .unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT copied FROM flow_online_cursor")
                .fetch_one(&b.1)
                .await
                .unwrap(),
            page.copied
        );
        assert_eq!(new_coordinator().online_id(&state).await.unwrap(), capture);
        sqlx::raw_sql("UPDATE totals SET payload='1';
            WITH w AS (INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id,transitions)
            VALUES(gen_random_uuid(),'order','start','{}','start','{}','waiting','gnorth/7/42',1) RETURNING id)
            INSERT INTO flow_waits(instance_id,aggregate_type,aggregate_id,transition)
            SELECT id,'Order','gnorth/7/42',1 FROM w;").execute(&a.1).await.unwrap();
        let source = PgFlowStore::new(a.1.clone());
        let mut matcher = source
            .begin_subscription("flow.waits", chrono::Utc::now())
            .await
            .unwrap()
            .unwrap();
        let events = matcher.read_batch(100).await.unwrap();
        assert_eq!(matcher.wake_waits(&events[0]).await.unwrap(), 1);
        matcher.commit().await.unwrap();
        sqlx::query("CREATE TABLE applied(id serial)")
            .execute(&b.1)
            .await
            .unwrap();
    }
    sqlx::query("SELECT flow_tombstone_aggregate('Order','gnorth/7/scrub')")
        .execute(&a.1)
        .await
        .unwrap();
    for transition in if online { vec![3i64, 1, 2] } else { vec![1, 2] } {
        let msg = StepCtx::transition_command_id(instance, transition as u64, 0);
        let envelope = serde_json::json!({"version":1,"id":msg,"instance":instance,"workflow":"order","step":"start",
            "transition":transition,"origin":"A","destination":"B","origin_history":[a.0.system,"flow"],
            "destination_history":[b.0.system,"flow"],"command":{"source":"gnorth/7/42","target":"gsouth/7/42",
            "kind":"order","payload":{},"cause":null,"expires_at":null}});
        sqlx::query("INSERT INTO flow_outbox(id,instance_id,transition,destination,message,attempts) VALUES($1,$2,$3,'B',$4,1)")
            .bind(msg).bind(instance).bind(transition).bind(&envelope).execute(&a.1).await.unwrap();
        if transition == 3 {
            assert!(router.dispatch("A", "B", &Accept).await.unwrap());
        }
        if transition == 1 {
            sqlx::query(
                r#"INSERT INTO flow_inbox(origin,id,message,reply) VALUES('A',$1,$2,'"Applied"')"#,
            )
            .bind(msg)
            .bind(&envelope)
            .execute(&b.1)
            .await
            .unwrap();
        }
    }
    if online {
        let mut old = a.1.begin().await.unwrap();
        sqlx::query("SELECT pg_current_xact_id()::text")
            .execute(&mut *old)
            .await
            .unwrap();
        // The second event has an assigned xid but has not committed at claim.
        sqlx::raw_sql("UPDATE flow_sagas SET claim_snapshot=pg_current_snapshot() WHERE correlation_id='gnorth/7/42';
        DELETE FROM flow_waits;
        WITH w AS (INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id,transitions)
            VALUES(gen_random_uuid(),'order','start','{}','start','{}','waiting','gnorth/7/42',1) RETURNING id)
        INSERT INTO flow_waits(instance_id,aggregate_type,aggregate_id,transition,after_snapshot)
            SELECT id,'Order','gnorth/7/42',1,pg_current_snapshot() FROM w;").execute(&a.1).await.unwrap();

        sqlx::query(r#"INSERT INTO events VALUES ('Order','gnorth/7/42',2,'Paid','1','{}','{"correlation_id":"gnorth/7/42"}')"#)
            .execute(&mut *old).await.unwrap();
        old.commit().await.unwrap();
        loop {
            let page = new_coordinator()
                .copy_online(&state, capture)
                .await
                .unwrap();
            if page.remaining == 0 && page.lag == 0 {
                break;
            }
        }
        fail_commit(&b.1).await;
        let err = two.finish_online(&state, capture).await.unwrap_err();
        assert!(err.to_string().contains("injected commit loss"), "{err:?}");
        heal(&b.1).await;
        assert!(one.current().await.is_err());
        let restored = new_coordinator().recover().await.unwrap();
        assert_eq!(restored.transfer(), capture);
        assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM flow_sagas WHERE wake#>>'{event,aggregate_id}'='gnorth/8/42' AND status='ready')").fetch_one(&b.1).await.unwrap());
        one.discard_online(&restored, capture).await.unwrap();
        sqlx::query("INSERT INTO events VALUES ('Order','gnorth/8/42',3,'Paid','1','{}','{}')")
            .execute(&b.1)
            .await
            .unwrap();
    } else {
        let inbox = r#"INSERT INTO flow_inbox(origin,id,message) VALUES ('A',gen_random_uuid(),
        '{"command":{"source":"gnorth/7/42","target":"gsouth/7/42"}}')"#;

        // Competing coordinators, interrupted after the winning source commit.
        fail_commit(&b.1).await;

        let (x, y) = tokio::join!(one.advance(&state), two.advance(&state));
        assert!(x.is_err() && y.is_err());
        heal(&b.1).await;
        let plan = new_coordinator().recover().await.unwrap();
        assert_eq!(plan.phase(), Phase::Planned);
        assert!(one.advance(&state).await.is_err());
        denied(&a.1, "UPDATE flow_outbox SET attempts=attempts+1").await;
        denied(&b.1, inbox).await;
        denied(&b.1, "UPDATE flow_inbox SET reply='null'").await;

        let (id, token): (Uuid, Uuid) = sqlx::query_as("SELECT id,claim_token FROM flow_sagas")
            .fetch_one(&a.1)
            .await
            .unwrap();
        sqlx::query("INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id)
        VALUES(gen_random_uuid(),'order','start','{}','start','{}','failed','gwest/7/operator')")
        .execute(&a.1).await.unwrap();
        let (selected, _) = router
            .diagnostics(
                "A",
                &postgres_es_flow::DiagnosticScan {
                    limit: 10,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // Pause the source after lease invalidation and revocation but before
        // either commit. Race the worker and a stale direct writer against it.
        sqlx::raw_sql(
            "CREATE FUNCTION pause_fence() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(11600); RETURN OLD; END $$;
        CREATE TRIGGER pause_fence AFTER DELETE ON flow_owners
        FOR EACH ROW EXECUTE FUNCTION pause_fence()",
        )
        .execute(&a.1)
        .await
        .unwrap();
        let mut pause = a.1.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(11600)")
            .execute(&mut *pause)
            .await
            .unwrap();
        let mut old = a.1.begin().await.unwrap();
        sqlx::query(r#"INSERT INTO events VALUES ('Order','gnorth/7/42',2,'Paid','1','{}','{"correlation_id":"gnorth/7/42"}')"#)
        .execute(&mut *old)
        .await
        .unwrap();
        fail_commit(&b.1).await;
        // The second event has an assigned xid but has not committed at claim.
        sqlx::raw_sql("UPDATE flow_sagas SET claim_snapshot=pg_current_snapshot() WHERE correlation_id='gnorth/7/42';
        DELETE FROM flow_waits;
        WITH w AS (INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id,transitions)
            VALUES(gen_random_uuid(),'order','start','{}','start','{}','waiting','gnorth/7/42',1) RETURNING id)
        INSERT INTO flow_waits(instance_id,aggregate_type,aggregate_id,transition,after_snapshot)
            SELECT id,'Order','gnorth/7/42',1,pg_current_snapshot() FROM w;").execute(&a.1).await.unwrap();
        let fencing = one.advance(&plan);
        tokio::pin!(fencing);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut fencing)
                .await
                .is_err()
        );
        tokio::join!(
            traffic(&a.1, "gwest/7/first"),
            traffic(&b.1, "gsouth/7/first")
        );
        old.commit().await.unwrap();
        let store = PgFlowStore::new(a.1.clone());
        let race = async {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
                AND objid=11600 AND NOT granted)",
                )
                .fetch_one(&a.1)
                .await
                .unwrap()
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let stale = async {
                let (done, ()) = tokio::join!(
                    store.finish_step(
                        Claim::new(id, token, 1),
                        StepRecord::Completed,
                        chrono::Utc::now()
                    ),
                    denied(
                        &a.1,
                        "INSERT INTO events VALUES ('Order','gnorth/7/42',3,'Paid','1','{}','{}')"
                    )
                );
                assert!(matches!(done, Err(FlowError::ClaimLost)));
            };
            tokio::pin!(stale);
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut stale)
                    .await
                    .is_err()
            );
            pause.commit().await.unwrap();
            stale.await;
        };
        let (result, ()) = tokio::join!(fencing, race);
        let err = result.unwrap_err();
        assert!(err.to_string().contains("injected commit loss"), "{err:?}");
        heal(&b.1).await;
        let fenced = new_coordinator().recover().await.unwrap();
        assert_eq!(fenced.phase(), Phase::Fenced);
        assert!(router.token(&receipt).await.is_err());
        assert_eq!(fenced.transfer(), plan.transfer());
        for subject in &selected {
            let action = subject.action(
                Uuid::new_v4(),
                cqrs_es_flow::store::Operation::terminate("test"),
            );
            let outcome = router.operate(subject, action, chrono::Utc::now()).await;
            assert_eq!(outcome.is_err(), subject.meta().id == id, "{outcome:?}");
        }
        assert_eq!(selected.len(), 2);
        for pool in [&a.1, &b.1] {
            denied(
                pool,
                "INSERT INTO events VALUES ('Order','gnorth/7/42',3,'Paid','1','{}','{}')",
            )
            .await;
            denied(
                pool,
                "INSERT INTO events VALUES ('Order','gnorth/8/42',1,'Paid','1','{}','{}')",
            )
            .await;
        }
        for query in [
            "UPDATE flow_sagas SET status='completed' WHERE correlation_id='gnorth/7/42'",
            "UPDATE flow_sagas SET claim_token=gen_random_uuid() WHERE correlation_id='gnorth/7/42'",
            "DELETE FROM flow_history WHERE kind='saga.spawned'",
            "DELETE FROM flow_waits",
            "UPDATE flow_deadlines SET status='delivered'",
            "DELETE FROM aggregate_snapshots",
            "DELETE FROM events WHERE aggregate_id='gnorth/7/42'",
            "DELETE FROM flow_log WHERE aggregate_id='gnorth/7/42'",
        ] {
            denied(&a.1, query).await;
        }
        assert!(sqlx::query_scalar::<_,bool>("SELECT NOT EXISTS(SELECT FROM flow_sagas WHERE correlation_id='gnorth/7/42'
        AND (claim_token IS NOT NULL OR claimed_until IS NOT NULL OR run_at IS NOT NULL)) AND
        NOT EXISTS(SELECT FROM flow_deadlines WHERE claim_token IS NOT NULL OR claimed_until IS NOT NULL OR isfinite(run_at) OR flow_saved_run_at IS NULL)")
        .fetch_one(&a.1).await.unwrap());
        tokio::join!(
            traffic(&a.1, "gwest/7/second"),
            traffic(&b.1, "gsouth/7/second")
        );

        fail_commit(&b.1).await;
        let mut stage_lock = b.1.begin().await.unwrap();
        sqlx::query("LOCK TABLE flow_transfer_stage IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *stage_lock)
            .await
            .unwrap();
        let copying = two.advance(&fenced);
        tokio::pin!(copying);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut copying)
                .await
                .is_err()
        );
        tokio::join!(
            traffic(&a.1, "gwest/7/copy"),
            traffic(&b.1, "gsouth/7/copy")
        );
        stage_lock.commit().await.unwrap();
        let err = copying.await.unwrap_err();
        assert!(err.to_string().contains("injected commit loss"), "{err:?}");
        heal(&b.1).await;
        let staged = new_coordinator().recover().await.unwrap();
        assert_eq!(staged.phase(), Phase::Staged);
        assert_eq!(staged.transfer(), plan.transfer());
        assert_eq!(new_coordinator().current().await.unwrap(), staged);

        for (relation, rows) in [
            ("events", 5),
            ("flow_log", 5),
            ("flow_commands", 2),
            ("flow_sagas", 2),
            ("flow_deadlines", 1),
            ("flow_history", 1),
            ("flow_outbox", 2),
            ("flow_waits", 1),
            ("aggregate_snapshots", 1),
        ] {
            assert_eq!(
                staged
                    .manifest()
                    .iter()
                    .find(|i| i.relation == relation)
                    .unwrap()
                    .rows,
                rows
            );
        }
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT NOT EXISTS(SELECT FROM events WHERE aggregate_id='gnorth/7/42')
        AND NOT EXISTS(SELECT FROM flow_sagas WHERE correlation_id='gnorth/7/42')"
            )
            .fetch_one(&b.1)
            .await
            .unwrap()
        );
        tokio::join!(
            traffic(&a.1, "gwest/7/third"),
            traffic(&b.1, "gsouth/7/third")
        );
        let original: String = sqlx::query_scalar(
            "SELECT body FROM flow_transfer_stage WHERE relation='events' AND ordinal=1",
        )
        .fetch_one(&b.1)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE flow_transfer_stage SET body='{}' WHERE relation='events' AND ordinal=1",
        )
        .execute(&b.1)
        .await
        .unwrap();
        assert!(two.recover().await.is_err());
        assert!(one.current().await.is_err());

        assert!(one.advance(&staged).await.is_err());
        sqlx::query("UPDATE flow_transfer_stage SET body=$1 WHERE relation='events' AND ordinal=1")
            .bind(original)
            .execute(&b.1)
            .await
            .unwrap();
        fail_commit(&b.1).await;
        let err = one.advance(&staged).await.unwrap_err();
        assert!(err.to_string().contains("injected commit loss"), "{err:?}");
        heal(&b.1).await;
        let grant = new_coordinator().recover().await.unwrap();
        assert_eq!(grant.phase(), Phase::Granted);
        assert!(one.rollback(&grant).await.is_err());
        fail_commit(&b.1).await;
        let err = one.advance(&grant).await.unwrap_err();
        assert!(err.to_string().contains("injected commit loss"), "{err:?}");
        heal(&b.1).await;
        denied(
            &b.1,
            "INSERT INTO events VALUES ('Order','gnorth/8/42',3,'Paid','1','{}','{}')",
        )
        .await;
        fail_commit(&c.1).await;
        let err = two.recover().await.unwrap_err();
        assert!(err.to_string().contains("injected commit loss"), "{err:?}");
        heal(&c.1).await;
        sqlx::query("INSERT INTO events VALUES ('Order','gnorth/8/42',3,'Paid','1','{}','{}')")
            .execute(&b.1)
            .await
            .unwrap();
    }
    let active = new_coordinator().recover().await.unwrap();
    assert_eq!(active.phase(), Phase::Active);
    assert_eq!(active.generation(), 8);
    assert_eq!(active.source(), b.0.system);
    assert_eq!(one.current().await.unwrap(), active);
    denied(
        &a.1,
        "INSERT INTO events VALUES ('Order','gnorth/7/42',3,'Paid','1','{}','{}')",
    )
    .await;
    let duplicate=sqlx::query(r#"INSERT INTO events VALUES ('Order','gnorth/8/42',4,'Paid','1','{}','{"flow.command_id":"first"}')"#)
        .execute(&b.1).await.unwrap_err();
    assert_eq!(
        duplicate.as_database_error().unwrap().code().as_deref(),
        Some("FLW01")
    );

    let moved = Ownership::new(
        2,
        vec![a.0.clone(), b.0.clone()],
        [("north", "B", 8), ("west", "A", 7), ("south", "B", 7)]
            .into_iter()
            .map(|(group, shard, generation)| Placement {
                owner: Owner::Group(group.into()),
                generation,
                shard: shard.into(),
            })
            .collect(),
    )
    .unwrap()
    .connect(stores.clone(), |s| s)
    .await
    .unwrap();
    assert!(
        moved
            .validate(&token_before)
            .unwrap_err()
            .to_string()
            .contains("stale ownership generation")
    );
    assert!(moved.token(&receipt).await.is_err());
    let resend = moved
        .group(2, "north", 8, "multi")
        .unwrap()
        .send(counter, pair(), command)
        .await
        .unwrap();
    assert_eq!(resend.local().executed, Executed::Duplicate);
    if !online {
        sqlx::query("CREATE TABLE applied(id serial)")
            .execute(&b.1)
            .await
            .unwrap();
    }
    for expected in [true, true, false] {
        assert_eq!(moved.dispatch("B", "B", &Accept).await.unwrap(), expected);
    }
    let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM applied")
        .fetch_one(&b.1)
        .await
        .unwrap();
    assert_eq!(effects, if online { 2 } else { 1 });
    let deadlines = cqrs_es_flow::store::DueRoutes::only(Vec::<String>::new(), ["pay"]);
    for (pool, count) in [(&a.1, 0), (&b.1, 1), (&b.1, 0)] {
        let due = PgFlowStore::new(pool.clone())
            .claim_due(chrono::Utc::now(), 10, Duration::from_secs(60), &deadlines)
            .await
            .unwrap();
        assert_eq!(due.len(), count);
    }
    let dest = PgFlowStore::new(b.1.clone());
    let mut matcher = dest
        .begin_subscription(cqrs_es_flow::worker::WAITS_SUBSCRIPTION, chrono::Utc::now())
        .await
        .unwrap()
        .unwrap();
    let events = matcher.read_batch(100).await.unwrap();
    let mut wakes = Vec::new();
    for event in events.iter().filter(|e| e.aggregate_id == "gnorth/8/42") {
        wakes.push(matcher.wake_waits(event).await.unwrap());
    }
    assert_eq!(wakes, vec![0, 1, 0]);
    matcher
        .advance(events.last().unwrap().position)
        .await
        .unwrap();
    matcher.commit().await.unwrap();
    let routing = cqrs_es_flow::store::ProjectionRouting {
        count: 2,
        version: 1,
        generation: 1,
        source: "Order".into(),
        destination: "parts_view".into(),
        revision: 1,
        event_types: vec![],
    };
    let part = postgres_es_flow::partition_v1("Order", "gnorth/8/42", 2).unwrap();
    let mut child = dest
        .begin_partition("parts", chrono::Utc::now(), &routing, part)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        child
            .read_batch(100)
            .await
            .unwrap()
            .iter()
            .filter(|e| e.aggregate_id == "gnorth/8/42")
            .map(|e| e.erased)
            .collect::<Vec<_>>(),
        vec![true, false, false]
    );
    child.rollback().await.unwrap();
    sqlx::raw_sql(COMBINED_DDL).execute(&c.1).await.unwrap();
    let combined = Combined::<_, Count>::open(&moved, c.1.clone())
        .await
        .unwrap();
    for shard in ["A", "B"] {
        combined.import(shard, 100).await.unwrap();
        assert_eq!(combined.import(shard, 100).await.unwrap(), 0);
    }
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT NOT EXISTS(SELECT FROM flow_import_rows
        WHERE aggregate_id LIKE 'gnorth/7/%' OR aggregate_id='gnorth/8/scrub')
        AND EXISTS(SELECT FROM flow_import_rows WHERE aggregate_id='gnorth/8/42' AND state='3')"
        )
        .fetch_one(&c.1)
        .await
        .unwrap()
    );
    // Unmoved reference on the same subscription and destination.
    sqlx::query(
        "INSERT INTO events SELECT 'Order','gsouth/7/reference',n,
        CASE WHEN n=1 THEN 'Placed' ELSE 'Paid' END,'1','{}'::json,
        json_build_object('correlation_id','gsouth/7/reference') FROM generate_series(1,3) n",
    )
    .execute(&b.1)
    .await
    .unwrap();
    let mut projection = dest
        .begin_subscription("totals", chrono::Utc::now())
        .await
        .unwrap()
        .unwrap();
    let batch = projection.read_batch(100).await.unwrap();
    let skipped = batch
        .iter()
        .filter(|e| e.aggregate_id == "gnorth/8/42")
        .map(|e| e.erased)
        .collect::<Vec<_>>();
    assert_eq!(skipped, vec![true, false, false]);
    assert!(
        batch
            .iter()
            .any(|e| e.aggregate_id == "gsouth/7/peer" && !e.erased)
    );
    for event in batch.iter().filter(|e| {
        !e.erased
            && matches!(
                e.aggregate_id.as_str(),
                "gnorth/8/42" | "gsouth/7/reference"
            )
    }) {
        let conn = projection
            .as_any_mut()
            .downcast_mut::<postgres_es_flow::PgTx>()
            .unwrap()
            .sqlx();
        sqlx::query("WITH updated AS (INSERT INTO totals VALUES($1,1,'1')
            ON CONFLICT(view_id) DO UPDATE SET version=totals.version+1,payload=to_jsonb(totals.payload::int+1)
            RETURNING view_id,version)
            INSERT INTO flow_view_rows(view_id,view_table,subscription,version)
            SELECT view_id,'totals','totals',version FROM updated
            ON CONFLICT(view_table,view_id) DO UPDATE SET version=excluded.version")
            .bind(&event.aggregate_id).execute(conn).await.unwrap();
        if event.sequence <= 2 {
            let req = cqrs_es_flow::tx::SpawnWorkflow::new(
                "order",
                Uuid::new_v4(),
                "start",
                serde_json::json!({}),
                chrono::Utc::now(),
            )
            .with_correlation_id(event.metadata_str("correlation_id").map(str::to_owned));
            assert!(projection.spawn_workflow(req).await.unwrap());
        }
    }
    projection
        .advance(batch.last().unwrap().position)
        .await
        .unwrap();
    projection.commit().await.unwrap();
    for key in ["gnorth/8/42", "gsouth/7/reference"] {
        let stats:(i64,i32,i64)=sqlx::query_as("SELECT version,payload::int,
            (SELECT count(*) FROM flow_sagas WHERE correlation_id=$1 AND status IN ('running','ready') AND transitions=0)
            FROM totals WHERE view_id=$1").bind(key).fetch_one(&b.1).await.unwrap();
        assert_eq!(stats, (3, 3, 2));
    }
    assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM totals WHERE view_id='gnorth/8/42' AND version=3)
        AND EXISTS(SELECT FROM flow_deadlines WHERE owner_id='gnorth/8/42' AND generation=1 AND due_at=run_at)
        AND EXISTS(SELECT FROM flow_sagas s,flow_log l WHERE s.id=$1 AND l.aggregate_id=s.correlation_id
            AND l.sequence=2 AND NOT pg_visible_in_snapshot(l.tx,s.claim_snapshot))")
        .bind(instance).fetch_one(&b.1).await.unwrap());
    // A local exchange in each direction splits on the return trip. The
    // reverse command has already committed, with its acknowledgement lost.
    let child = Uuid::new_v4();
    sqlx::query("INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id,parent_id,root_id)
        VALUES($1,'child','start','null','start','null','waiting','gnorth/8/42',$2,$2)")
        .bind(child).bind(instance).execute(&b.1).await.unwrap();
    sqlx::query(
        "INSERT INTO flow_waits(instance_id,aggregate_type,aggregate_id,transition,after_snapshot)
        VALUES($1,'Order','gnorth/8/42',1,pg_current_snapshot())",
    )
    .bind(child)
    .execute(&b.1)
    .await
    .unwrap();
    let peer = Uuid::new_v4();
    sqlx::query("INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id)
        VALUES($1,'order','start','{}','start','{}','ready','gsouth/7/peer')")
        .bind(peer).execute(&b.1).await.unwrap();
    for (sender, source, target) in [
        (instance, "gnorth/8/42", "gsouth/7/peer"),
        (peer, "gsouth/7/peer", "gnorth/8/42"),
    ] {
        let id = StepCtx::transition_command_id(sender, 4, 0);
        let envelope = serde_json::json!({"version":1,"id":id,"instance":sender,"workflow":"order","step":"start",
            "transition":4,"origin":"B","destination":"B","origin_history":[b.0.system,"flow"],
            "destination_history":[b.0.system,"flow"],"command":{"source":source,"target":target,
            "kind":"order","payload":{},"cause":null,"expires_at":null}});
        sqlx::query("INSERT INTO flow_outbox(id,instance_id,transition,destination,message,attempts,attempt_limit)
            VALUES($1,$2,4,'B',$3,1,6)")
            .bind(id).bind(sender).bind(&envelope).execute(&b.1).await.unwrap();
        if sender == peer {
            sqlx::query(
                r#"INSERT INTO flow_inbox(origin,id,message,reply) VALUES('B',$1,$2,'"Applied"')"#,
            )
            .bind(id)
            .bind(&envelope)
            .execute(&b.1)
            .await
            .unwrap();
        }
    }
    let retired = StepCtx::transition_command_id(instance, 1, 0);
    let mut current = active;
    let mut interrupted = None;
    for generation in 9..=11 {
        let (src, dst) = if generation == 10 { (&a, &b) } else { (&b, &a) };
        let before = current.clone();
        let moving_online = online != (generation == 10);
        if moving_online {
            let id = one.start_online(&current, limits).await.unwrap();
            let dry = one.retirement_inventory(&current).await.unwrap();
            assert_eq!(dry.spool.unwrap().transfer, id);
            assert!(
                one.retire_transfer(&current, current.transfer(), Duration::ZERO)
                    .await
                    .is_err()
            );
            while one.copy_online(&current, id).await.unwrap().remaining > 0 {}
            if generation == 9 {
                fail_commit(&dst.1).await;
                assert!(
                    one.finish_online(&current, id)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("injected commit loss")
                );
                assert!(
                    one.retire_transfer(&before, before.transfer(), Duration::ZERO)
                        .await
                        .is_err()
                );
                heal(&dst.1).await;
                current = two.recover().await.unwrap();
            } else {
                current = one.finish_online(&current, id).await.unwrap();
            }
            assert!(one.advance(&current).await.is_err());
            one.discard_online(&current, id).await.unwrap();
        } else {
            for phase in [Phase::Planned, Phase::Fenced, Phase::Staged, Phase::Granted] {
                current = one.advance(&current).await.unwrap();
                assert_eq!(current.phase(), phase);
                assert_eq!(two.current().await.unwrap(), current);
            }
            if generation == 9 {
                fail_commit(&dst.1).await;
                assert!(
                    one.advance(&current)
                        .await
                        .unwrap_err()
                        .to_string()
                        .contains("injected commit loss")
                );
                assert!(
                    one.retire_transfer(&before, before.transfer(), Duration::ZERO)
                        .await
                        .is_err()
                );
                heal(&dst.1).await;
                current = two.recover().await.unwrap();
            } else {
                current = one.advance(&current).await.unwrap();
            }
        }
        assert_eq!(one.current().await.unwrap(), current);
        assert!(one.advance(&before).await.is_err());
        assert_eq!(current.generation(), generation);
        assert_eq!(current.source(), dst.0.system);
        assert_eq!(current.activated_online(), moving_online);
        assert!(sqlx::query_scalar::<_,bool>("SELECT NOT EXISTS(SELECT FROM flow_sagas WHERE id=$1)
            AND NOT EXISTS(SELECT FROM flow_outbox WHERE flow_owned)
            AND NOT EXISTS(SELECT FROM flow_inbox WHERE flow_owned)
            AND EXISTS(SELECT FROM flow_transfer_archive WHERE relation='flow_sagas' AND transfer=$2)")
            .bind(instance).bind(current.transfer()).fetch_one(&src.1).await.unwrap());
        assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM flow_sagas WHERE id=$1 AND correlation_id=$2)
            AND EXISTS(SELECT FROM flow_sagas s JOIN flow_waits w ON w.instance_id=s.id
                WHERE s.id=$4 AND s.parent_id=$1 AND s.root_id=$1 AND s.state='null' AND s.initial_state='null'
                AND s.correlation_id=$2 AND w.aggregate_id=$2 AND w.after_snapshot IS NOT NULL)
            AND EXISTS(SELECT FROM flow_history WHERE subject_id=$1)
            AND EXISTS(SELECT FROM flow_deadlines WHERE owner_id=$2 AND due_at=run_at AND claim_token IS NULL)
            AND EXISTS(SELECT FROM totals WHERE view_id=$2 AND version=3)
            AND EXISTS(SELECT FROM flow_outbox WHERE instance_id=$1 AND transition=4 AND attempt_limit=6
                AND destination='B' AND message#>>'{command,source}'=$2)
            AND EXISTS(SELECT FROM flow_inbox WHERE id=$3 AND origin='B' AND message#>>'{command,target}'=$2)")
            .bind(instance).bind(format!("gnorth/{generation}/42")).bind(StepCtx::transition_command_id(peer,4,0)).bind(child)
            .fetch_one(&dst.1).await.unwrap());
        retire_old(&two, &current, &a, &b).await;
        if generation == 9 {
            interrupted = Some(control_image(&c.1).await);
            let back = Ownership::new(
                3,
                vec![a.0.clone(), b.0.clone()],
                [("north", "A", 9), ("west", "A", 7), ("south", "B", 7)]
                    .into_iter()
                    .map(|(group, shard, generation)| Placement {
                        owner: Owner::Group(group.into()),
                        generation,
                        shard: shard.into(),
                    })
                    .collect(),
            )
            .unwrap()
            .connect(stores.clone(), |s| s)
            .await
            .unwrap();
            // A has no applied table. Re-executing the reverse effect fails.
            assert!(back.dispatch("B", "A", &Accept).await.unwrap());
            assert!(back.dispatch("A", "B", &Accept).await.unwrap());
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM applied")
                    .fetch_one(&b.1)
                    .await
                    .unwrap(),
                effects + 1
            );
            sqlx::query("UPDATE flow_sagas SET status='completed' WHERE id=$1")
                .bind(instance)
                .execute(&a.1)
                .await
                .unwrap();
            back.retire_message("A", instance, retired).await.unwrap();
        }
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT erased AND message='null' AND reply='null'
            FROM flow_outbox WHERE id=$1"
            )
            .bind(retired)
            .fetch_one(&dst.1)
            .await
            .unwrap()
        );
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT erased AND message='null' AND reply='null'
            FROM flow_inbox WHERE id=$1"
            )
            .bind(retired)
            .fetch_one(&b.1)
            .await
            .unwrap()
        );
        assert!(
            sqlx::query("DELETE FROM flow_inbox WHERE id=$1")
                .bind(retired)
                .execute(&b.1)
                .await
                .is_err()
        );
    }
    let planned = one.advance(&current).await.unwrap();
    let fenced = one.advance(&planned).await.unwrap();
    let staged = one.advance(&fenced).await.unwrap();
    assert!(
        two.retire_transfer(&staged, staged.transfer(), Duration::ZERO)
            .await
            .is_err()
    );
    let cancelled = two.rollback(&staged).await.unwrap();
    assert_eq!(cancelled.generation(), 11);
    assert_eq!(cancelled.phase(), Phase::Cancelled);
    assert!(sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM flow_transfer_progress
        WHERE aggregate_id='gnorth/11/42' AND NOT departing AND 'totals'=ANY(covered))
        AND EXISTS(SELECT FROM flow_transfer_progress WHERE aggregate_id='gnorth/7/42' AND departing)")
        .fetch_one(&a.1).await.unwrap());

    // Leave the cancelled stage in place while the same owner moves again.
    let active = if online {
        let id = one.start_online(&cancelled, limits).await.unwrap();
        assert_ne!(id, cancelled.transfer());
        assert!(two.advance(&cancelled).await.is_err());
        assert!(
            two.copy_online(&cancelled, staged.transfer())
                .await
                .is_err()
        );
        while one.copy_online(&cancelled, id).await.unwrap().remaining > 0 {}
        fail_commit(&b.1).await;
        assert!(one.finish_online(&cancelled, id).await.is_err());
        heal(&b.1).await;
        let active = two.recover().await.unwrap();
        assert_eq!(active.transfer(), id);
        two.discard_online(&active, id).await.unwrap();
        active
    } else {
        fail_commit(&b.1).await;
        assert!(one.advance(&cancelled).await.is_err());
        heal(&b.1).await;
        let plan = two.recover().await.unwrap();
        assert_eq!(plan.phase(), Phase::Planned);
        assert_eq!(plan.generation(), cancelled.generation());
        assert_eq!(plan.source(), cancelled.source());
        assert_ne!(plan.transfer(), cancelled.transfer());
        assert!(one.rollback(&planned).await.is_err());
        assert!(one.advance(&cancelled).await.is_err());
        let fenced = one.advance(&plan).await.unwrap();
        let fresh = one.advance(&fenced).await.unwrap();
        assert!(two.advance(&staged).await.is_err());
        let grant = one.advance(&fresh).await.unwrap();
        one.advance(&grant).await.unwrap()
    };
    assert_eq!(active.generation(), 12);
    assert_eq!(active.source(), b.0.system);
    assert!(one.start_online(&cancelled, limits).await.is_err());
    // C rolls back three moves to a half-finished retirement. A and B stay
    // current. Recovery repairs ownership but cannot recreate the ledger.
    let latest = control_image(&c.1).await;
    let expected = two.retirement_inventory(&active).await.unwrap();
    restore_control(&c.1, &interrupted.unwrap()).await;
    assert!(one.current().await.is_err());
    assert_eq!(new_coordinator().recover().await.unwrap(), active);
    assert_eq!(one.current().await.unwrap(), active);
    let recovered = one.retirement_inventory(&active).await.unwrap();
    let mut missing = Vec::new();
    let mut lost_receipts = Vec::new();
    for saved in expected.transfers {
        match recovered
            .transfers
            .iter()
            .find(|r| r.transfer == saved.transfer)
        {
            None => missing.push(saved.generation),
            Some(r) if saved.cleared_at != r.cleared_at => lost_receipts.push(saved.generation),
            _ => {}
        }
    }
    missing.sort();
    assert_eq!(missing, [None, Some(9), Some(10)]);
    assert_eq!(lost_receipts, [Some(8)]);
    assert!(recovered.stages[&cancelled.transfer()] > 0);
    assert!(
        one.retire_transfer(&active, cancelled.transfer(), Duration::ZERO)
            .await
            .is_err()
    );
    assert!(one.retirement_seal(&active).await.is_err());

    // Restore the complete matching image before resuming cleanup.
    restore_control(&c.1, &latest).await;
    assert_eq!(control_image(&c.1).await, latest);
    let receipt = two
        .retire_transfer(&active, cancelled.transfer(), Duration::ZERO)
        .await
        .unwrap();
    assert!(receipt.generation.is_none() && receipt.affected["flow_transfer_stage"] > 0);
    assert_eq!(one.current().await.unwrap(), active);
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM events WHERE aggregate_id='gnorth/12/42')"
        )
        .fetch_one(&b.1)
        .await
        .unwrap()
    );
    two.retire_transfer(&active, active.transfer(), Duration::ZERO)
        .await
        .unwrap();
    // With no leftover stages or pending cleanup, only the external seal
    // distinguishes a missing cancellation from a complete history.
    let seal = two.retirement_seal(&active).await.unwrap();
    let clean = control_image(&c.1).await;
    sqlx::query("DELETE FROM flow_retirements WHERE transfer=$1")
        .bind(cancelled.transfer())
        .execute(&c.1)
        .await
        .unwrap();
    assert_eq!(one.current().await.unwrap(), active);
    let err = one
        .verify_retirement_restore(&active, seal)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("retirement restore mismatch"),
        "{err}"
    );
    restore_control(&c.1, &clean).await;
    one.verify_retirement_restore(&active, seal).await.unwrap();
}

struct Accept;
impl messages::Receiver for Accept {
    fn accepts(&self, m: &messages::Message) -> bool {
        matches!(
            m.command.source.as_str(),
            "gnorth/8/42" | "gnorth/7/42" | "gnorth/9/42" | "gsouth/7/peer"
        )
    }
    async fn apply(
        &self,
        conn: &mut sqlx::PgConnection,
        _: &messages::Message,
    ) -> Result<messages::Reply, FlowError> {
        sqlx::query("INSERT INTO applied DEFAULT VALUES")
            .execute(conn)
            .await
            .unwrap();
        Ok(messages::Reply::Applied)
    }
}

struct Count;
impl CombinedView for Count {
    const NAME: &'static str = "count";
    fn apply(
        previous: Option<serde_json::Value>,
        _: &cqrs_es_flow::LogEvent,
    ) -> Result<Option<serde_json::Value>, FlowError> {
        Ok(Some(serde_json::json!(
            previous.and_then(|v| v.as_i64()).unwrap_or_default() + 1
        )))
    }
}

async fn rehearsal(a: &Endpoint, b: &Endpoint, c: &Endpoint, online: bool) {
    async fn fresh((shard, pool): &Endpoint) -> Endpoint {
        sqlx::query("CREATE DATABASE rehearsal")
            .execute(pool)
            .await
            .unwrap();
        let mut shard = shard.clone();
        shard.database = "rehearsal".into();
        let options = (*pool.connect_options()).clone().database("rehearsal");
        (
            shard,
            PgPoolOptions::new().connect_with(options).await.unwrap(),
        )
    }
    let (a, b, c) = tokio::join!(fresh(a), fresh(b), fresh(c));
    let map = Ownership::new(
        1,
        vec![a.0.clone(), b.0.clone()],
        [("north", "A"), ("south", "B")]
            .into_iter()
            .map(|(group, shard)| Placement {
                owner: Owner::Group(group.into()),
                generation: 7,
                shard: shard.into(),
            })
            .collect(),
    )
    .unwrap();
    for (shard, pool) in [&a, &b] {
        postgres_es_flow::migrate(pool).await.unwrap();
        setup(pool).await;
        map.provision(&shard.name, pool).await.unwrap();
    }
    let coordinator = Authority::new(c, a.clone(), b.clone()).unwrap();
    let initial = coordinator.install_stopped("north", 7).await.unwrap();
    sqlx::raw_sql(
        "INSERT INTO events VALUES ('Order','gnorth/7/42',1,'Placed','1','{}','{}');
        INSERT INTO flow_deadlines(id,kind,owner_type,owner_id,due_at,run_at,payload,status)
        VALUES(gen_random_uuid(),'pay','Order','gnorth/7/42',now(),now(),'{}','scheduled');",
    )
    .execute(&a.1)
    .await
    .unwrap();
    if online {
        let limits = authority::CopyLimits {
            base_bytes: 65536,
            journal_bytes: 65536,
            batch_bytes: 65536,
            bytes_per_second: 1_000_000,
            pause_ms: 5000,
        };
        let id = coordinator.start_online(&initial, limits).await.unwrap();
        assert!(coordinator.advance(&initial).await.is_err());
        assert_eq!(
            coordinator
                .copy_online(&initial, id)
                .await
                .unwrap()
                .remaining,
            0
        );
        sqlx::query("INSERT INTO events VALUES ('Order','gnorth/7/42',2,'Paid','1','{}','{}')")
            .execute(&a.1)
            .await
            .unwrap();
        let active = coordinator.finish_online(&initial, id).await.unwrap();
        assert_eq!(active, coordinator.current().await.unwrap());
        assert_eq!(active.generation(), 8);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM events WHERE aggregate_id='gnorth/8/42'"
            )
            .fetch_one(&b.1)
            .await
            .unwrap(),
            2
        );
        return;
    }
    let planned = coordinator.advance(&initial).await.unwrap();
    let fenced = coordinator.advance(&planned).await.unwrap();
    let staged = coordinator.advance(&fenced).await.unwrap();
    fail_commit(&b.1).await;
    assert!(coordinator.rollback(&staged).await.is_err());
    heal(&b.1).await;
    let cancelled = coordinator.recover().await.unwrap();
    assert_eq!(cancelled.phase(), Phase::Cancelled);
    assert_eq!(cancelled.source(), a.0.system);
    assert!(coordinator.advance(&staged).await.is_err());
    coordinator
        .retire_transfer(&cancelled, cancelled.transfer(), Duration::ZERO)
        .await
        .unwrap();
    coordinator.retirement_seal(&cancelled).await.unwrap();
    sqlx::query("INSERT INTO events VALUES ('Order','gnorth/7/42',2,'Paid','1','{}','{}')")
        .execute(&a.1)
        .await
        .unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT run_at=due_at FROM flow_deadlines")
            .fetch_one(&a.1)
            .await
            .unwrap()
    );
    denied(
        &b.1,
        "INSERT INTO events VALUES ('Order','gnorth/8/42',1,'Placed','1','{}','{}')",
    )
    .await;
}

async fn online_failures(
    one: &Authority,
    d: &Decision,
    a: &Endpoint,
    b: &Endpoint,
    limits: authority::CopyLimits,
) {
    // A logical disk quota prevents retaining even the first base image.
    let id = one
        .start_online(
            d,
            authority::CopyLimits {
                base_bytes: 1,
                ..limits
            },
        )
        .await
        .unwrap();
    assert!(
        one.copy_online(d, id)
            .await
            .unwrap_err()
            .to_string()
            .contains("base limit")
    );
    one.discard_online(d, id).await.unwrap();

    // The writer outpaces an idle copier. Crossing the journal cap fails
    // the move without failing the application transaction.
    let id = one
        .start_online(
            d,
            authority::CopyLimits {
                journal_bytes: 1024,
                ..limits
            },
        )
        .await
        .unwrap();
    for _ in 0..6 {
        sqlx::query("UPDATE totals SET payload=payload")
            .execute(&a.1)
            .await
            .unwrap();
    }
    assert!(
        one.copy_online(d, id)
            .await
            .unwrap_err()
            .to_string()
            .contains("journal exhausted")
    );
    assert_eq!(one.current().await.unwrap(), *d);
    one.discard_online(d, id).await.unwrap();

    let id = one
        .start_online(
            d,
            authority::CopyLimits {
                pause_ms: 300,
                batch_bytes: 65536,
                ..limits
            },
        )
        .await
        .unwrap();
    assert_eq!(one.copy_online(d, id).await.unwrap().remaining, 0);
    // A blocked destination must abort before grant.
    let mut lock = b.1.begin().await.unwrap();
    sqlx::query("LOCK TABLE flow_transfer_stage IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    let err = one.finish_online(d, id).await.unwrap_err();
    assert!(
        err.to_string().contains("pause budget") || err.to_string().contains("statement timeout"),
        "{err:?}"
    );
    lock.rollback().await.unwrap();
    assert_eq!(one.recover().await.unwrap(), *d);
    sqlx::raw_sql(
        "UPDATE totals SET payload=payload; DELETE FROM flow_online_rows WHERE NOT base;",
    )
    .execute(&a.1)
    .await
    .unwrap();
    assert!(
        one.copy_online(d, id)
            .await
            .unwrap_err()
            .to_string()
            .contains("missing")
    );
    assert!(one.finish_online(d, id).await.is_err());
    assert_eq!(one.current().await.unwrap(), *d);
    one.discard_online(d, id).await.unwrap();
}
