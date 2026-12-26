//! Destructive only on the fresh databases provided by tests/topology/phase11.py.
use super::*;
use serde_json::json;
use std::io::Write;

fn record(start: Instant, mut data: serde_json::Value) {
    data["elapsed_ms"] = json!(start.elapsed().as_millis());
    println!("PHASE11 {data}");
    std::io::stdout().flush().unwrap();
}

pub(super) fn map(a: &Endpoint, b: &Endpoint, g: i64) -> Ownership {
    Ownership::new(
        g,
        vec![a.0.clone(), b.0.clone()],
        [
            ("north", if g % 2 == 1 { "A" } else { "B" }, g),
            ("west", "A", 1),
            ("south", "B", 1),
        ]
        .into_iter()
        .map(|(owner, shard, generation)| Placement {
            owner: Owner::Group(owner.into()),
            shard: shard.into(),
            generation,
        })
        .collect(),
    )
    .unwrap()
}

pub(super) async fn router(a: &Endpoint, b: &Endpoint, g: i64) -> Router<()> {
    map(a, b, g)
        .connect(
            [a, b]
                .into_iter()
                .map(|(s, p)| (s.name.clone(), PgFlowStore::new(p.clone())))
                .collect(),
            |_| (),
        )
        .await
        .unwrap()
}

struct Receive;
impl messages::Receiver for Receive {
    fn accepts(&self, m: &messages::Message) -> bool {
        ((m.command.source.starts_with("gwest/1/")
            && (m.command.target == "gsouth/1/sink" || m.command.target.starts_with("gnorth/")))
            || (m.command.source.starts_with("gnorth/") && m.command.target == "gsouth/1/sink"))
            && m.command.kind == "post"
    }
    async fn apply(
        &self,
        c: &mut sqlx::PgConnection,
        m: &messages::Message,
    ) -> Result<messages::Reply, FlowError> {
        // No uniqueness constraint masking a duplicate execution.
        sqlx::query("INSERT INTO effects VALUES($1)")
            .bind(m.id)
            .execute(c)
            .await
            .unwrap();
        Ok(messages::Reply::Applied)
    }
}

async fn enqueue(a: &Endpoint, b: &Endpoint, n: i64, stream: String, target: &str) -> Uuid {
    let instance = Uuid::new_v4();
    let id = StepCtx::transition_command_id(instance, 1, 0);
    let msg = json!({"version":1,"id":id,"instance":instance,"workflow":"post","step":"send",
        "transition":1,"origin":a.0.name,"destination":b.0.name,"origin_history":[a.0.system,"flow"],
        "destination_history":[b.0.system,"flow"],"command":{"source":stream,"target":target,
        "kind":"post","payload":{"n":n},"cause":null,"expires_at":null}});
    sqlx::query("WITH s AS (INSERT INTO flow_sagas(id,saga,step,state,initial_step,initial_state,status,correlation_id)
        VALUES($1,'post','send','{}','send','{}','waiting',$2) RETURNING id),
        o AS (INSERT INTO flow_outbox(id,instance_id,transition,destination,message)
        SELECT $3,id,1,$5,$4 FROM s RETURNING id)
        INSERT INTO intents SELECT id,clock_timestamp() FROM o")
        .bind(instance).bind(stream).bind(id).bind(msg).bind(&b.0.name).execute(&a.1).await.unwrap();
    id
}

async fn send_burst(a: &Endpoint, b: &Endpoint, expected: &mut Vec<Uuid>, burst: usize) {
    for _ in 0..burst {
        let n = expected.len() as i64 + 1;
        let stream = format!("gwest/1/{}", if n % 10 == 0 { n } else { 0 });
        expected.push(enqueue(a, b, n, stream, "gsouth/1/sink").await);
    }
}

async fn append(pool: &PgPool, g: i64, n: i64) {
    sqlx::query("INSERT INTO events VALUES('Order',$1,$2,'Placed','1',json_build_object('n',$2::bigint),'{}')")
        .bind(format!("gnorth/{g}/hot")).bind(n).execute(pool).await.unwrap();
}

async fn reconcile(pool: &PgPool, g: i64, n: i64) {
    let key = format!("gnorth/{g}/hot");
    let (events,logs,erased,private):(i64,i64,i64,i64)=sqlx::query_as(
        "SELECT (SELECT count(*) FROM events WHERE aggregate_id=$1 AND sequence BETWEEN 1 AND $2 AND (payload->>'n')::bigint=sequence),
        (SELECT count(*) FROM flow_log WHERE aggregate_id=$1 AND sequence BETWEEN 1 AND $2 AND (payload->>'n')::bigint=sequence AND NOT erased),
        (SELECT count(*) FROM flow_log WHERE aggregate_id=$3 AND erased AND payload='{}' AND metadata='{}'),
        (SELECT count(*) FROM events WHERE aggregate_id=$3)")
        .bind(key).bind(n).bind(format!("gnorth/{g}/erase")).fetch_one(pool).await.unwrap();
    assert_eq!((events, logs, erased, private), (n, n, 1, 0));
}

pub(super) async fn writers(a: &Endpoint, b: &Endpoint, g: i64) {
    for (p, live) in [(&a.1, g % 2 == 1), (&b.1, g % 2 == 0)] {
        for epoch in [g - 1, g, g + 1] {
            let mut tx = p.begin().await.unwrap();
            let result =
                sqlx::query("INSERT INTO events VALUES('Order',$1,1,'Placed','1','{}','{}')")
                    .bind(format!("gnorth/{epoch}/probe"))
                    .execute(&mut *tx)
                    .await;
            if live && epoch == g {
                result.unwrap();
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
}

// The independent intent ledger stays where the transaction committed,
// even after its corresponding outbox moves to the peer.
async fn pending(a: &PgPool, b: &PgPool) -> (usize, i64, usize) {
    let query = "SELECT id FROM flow_outbox WHERE reply IS NULL";
    let mut ids: Vec<Uuid> = sqlx::query_scalar(query).fetch_all(a).await.unwrap();
    let split = ids.len();
    ids.extend(
        sqlx::query_scalar::<_, Uuid>(query)
            .fetch_all(b)
            .await
            .unwrap(),
    );
    let mut oldest = 0;
    let mut remote = 0;
    let mut matched = Vec::new();
    if !ids.is_empty() {
        for (pool, local) in [(a, &ids[..split]), (b, &ids[split..])] {
            let rows: Vec<(Uuid, i64)> = sqlx::query_as(
                "SELECT id, (extract(epoch FROM clock_timestamp()-created)*1000)::bigint
                 FROM intents WHERE id=ANY($1)",
            )
            .bind(&ids)
            .fetch_all(pool)
            .await
            .unwrap();
            for (id, age) in rows {
                matched.push(id);
                remote += usize::from(!local.contains(&id));
                oldest = oldest.max(age);
            }
        }
        ids.sort();
        matched.sort();
        assert_eq!(matched, ids);
    }
    (ids.len(), oldest, remote)
}

async fn move_group(start: Instant, ends: [&Endpoint; 3], g: i64, n: &mut i64) {
    let [a, b, c] = ends;
    let (src, dst) = if g % 2 == 1 { (a, b) } else { (b, a) };
    let op = Authority::new(c.clone(), a.clone(), b.clone()).unwrap();
    let state = op.current().await.unwrap();
    assert_eq!((state.source(), state.generation()), (src.0.system, g));
    writers(a, b, g).await;
    let id = op
        .start_online(
            &state,
            authority::CopyLimits {
                base_bytes: 64 << 20,
                journal_bytes: 32 << 20,
                batch_bytes: 1 << 20,
                bytes_per_second: 4 << 20,
                pause_ms: 120000,
            },
        )
        .await
        .unwrap();
    let copy = Instant::now();
    while op.copy_online(&state, id).await.unwrap().remaining > 0 {}
    let base_ms = copy.elapsed().as_millis();
    *n += 1;
    append(&src.1, g, *n).await;
    let catch = Instant::now();
    while op.copy_online(&state, id).await.unwrap().lag > 0 {}
    let catch_ms = catch.elapsed().as_millis();
    if g == 2 {
        fail_commit(&dst.1).await;
    }
    let pause = Instant::now();
    let result = op.finish_online(&state, id).await;
    let active = if g == 2 {
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("injected commit loss")
        );
        record(start, json!({"event":"lost_target_commit","generation":g}));
        for db in [&src.1, &dst.1] {
            for generation in [g, g + 1] {
                denied(db,&format!("INSERT INTO events VALUES('Order','gnorth/{generation}/gap',1,'Placed','1','{{}}','{{}}')")).await;
            }
        }
        heal(&dst.1).await;
        op.recover().await.unwrap()
    } else {
        result.unwrap()
    };
    assert_eq!(active.transfer(), id);
    assert_eq!(active.generation(), g + 1);
    writers(a, b, g + 1).await;
    let activation_ms = pause.elapsed().as_millis();
    *n += 1;
    append(&dst.1, g + 1, *n).await;
    let pause_ms = pause.elapsed().as_millis();
    reconcile(&dst.1, g + 1, *n).await;
    let bytes: i64 = sqlx::query_scalar(
        "SELECT sum(cost-256)::bigint FROM flow_online_rows,flow_online_base
        WHERE base OR n>boundary",
    )
    .fetch_one(&src.1)
    .await
    .unwrap();
    op.discard_online(&active, id).await.unwrap();
    record(
        start,
        json!({"event":"move","from":src.0.name,"to":dst.0.name,"generation":g+1,
        "image_bytes":bytes,"base_ms":base_ms,"catch_up_ms":catch_ms,"pause_ms":pause_ms,
        "activation_ms":activation_ms,"resumed_sequence":*n,"north_events":*n,"tombstones":1,"writer":dst.0.name}),
    );
}

#[tokio::test]
#[ignore = "run only through tests/topology/phase11.py"]
async fn combined() {
    let seconds: u64 = std::env::var("FLOW_SECONDS").unwrap().parse().unwrap();
    let (a, mut b, c) = tokio::join!(endpoint("A"), endpoint("B"), endpoint("C"));
    for (shard, pool) in [&a, &b] {
        postgres_es_flow::migrate(pool).await.unwrap();
        setup(pool).await;
        map(&a, &b, 1).provision(&shard.name, pool).await.unwrap();
    }
    let mut r = router(&a, &b, 1).await;
    for name in ["A", "B"] {
        r.install_messages(name).await.unwrap();
    }
    let op = Authority::new(c.clone(), a.clone(), b.clone()).unwrap();
    op.install_stopped("north", 1).await.unwrap();
    drop(op);
    for pool in [&a.1, &b.1] {
        sqlx::raw_sql(
            "CREATE TABLE intents(id uuid PRIMARY KEY, created timestamptz NOT NULL);
        CREATE TABLE effects(id uuid NOT NULL);",
        )
        .execute(pool)
        .await
        .unwrap();
    }
    sqlx::raw_sql("
        INSERT INTO events VALUES('Order','gnorth/1/erase',1,'Placed','1','{\"private\":true}','{}');
        SELECT flow_tombstone_aggregate('Order','gnorth/1/erase');
        DELETE FROM events WHERE aggregate_id='gnorth/1/erase';").execute(&a.1).await.unwrap();
    let start = Instant::now();
    let mut expected = Vec::new();
    let mut generation = 1;
    let mut events = 0;
    let mut peak = 0;
    let mut tick = 0;
    let mut last_sample = 0;
    let mut last_event = 0;
    let mut lost = Vec::new();
    let accelerated = seconds == 0;
    let moves = if accelerated || seconds >= 86400 {
        24
    } else {
        4
    };
    record(
        start,
        json!({"event":"start","requested_seconds":seconds,"moves":moves,"accelerated":accelerated,"pause_endpoint":"committed_write","moving_messages":true,"pending_age":"both_primaries"}),
    );
    loop {
        // Drive the same nominal 10-second ticks without pacing the producer.
        // Clocks, database commits, lease expiry and all timeouts remain real.
        let (elapsed, limit) = if accelerated {
            (tick * 10, 86400)
        } else {
            (start.elapsed().as_secs(), seconds)
        };
        let moving =
            generation <= moves && elapsed >= limit * generation as u64 / (moves as u64 + 1);
        if elapsed >= limit && generation > moves {
            break;
        }
        let active = if generation % 2 == 1 { &a } else { &b };
        if events == 0 || elapsed - last_event >= 60 {
            events += 1;
            append(&active.1, generation, events).await;
            last_event = elapsed;
        }
        let burst = if tick % 5 == 0 || moving { 6 } else { 1 };
        let north = format!("gnorth/{generation}/hot");
        if moving {
            expected.push(enqueue(&a, active, generation, "gwest/1/hot".into(), &north).await);
        } else {
            send_burst(&a, &b, &mut expected, burst).await;
        }
        if moving {
            // Kill the acknowledging backend after the receiver has committed.
            sqlx::raw_sql("CREATE FUNCTION lose_ack() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$;
                CREATE TRIGGER lose_ack BEFORE UPDATE OF reply ON flow_outbox FOR EACH ROW EXECUTE FUNCTION lose_ack()")
                .execute(&a.1).await.unwrap();
            let recovery = Instant::now();
            assert!(r.dispatch("A", &active.0.name, &Receive).await.is_err());
            sqlx::raw_sql("DROP TRIGGER lose_ack ON flow_outbox; DROP FUNCTION lose_ack()")
                .execute(&a.1)
                .await
                .unwrap();
            let id: Uuid =
                sqlx::query_scalar("SELECT id FROM flow_outbox WHERE reply IS NULL AND attempts=1")
                    .fetch_one(&a.1)
                    .await
                    .unwrap();
            assert_eq!(
                sqlx::query_scalar::<_, i64>("SELECT count(*) FROM effects WHERE id=$1")
                    .bind(id)
                    .fetch_one(&active.1)
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(Some(&id), expected.last());
            lost.push(id);
            send_burst(&a, &b, &mut expected, burst).await;
            expected.push(enqueue(active, &b, generation, north, "gsouth/1/sink").await);
            let backlog = pending(&a.1, &b.1).await.0;
            assert_eq!(backlog, burst + 2);
            record(
                start,
                json!({"event":"worker_loss","id":id,"pending":backlog}),
            );

            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let opts = (*c.1.connect_options())
                .clone()
                .host("127.0.0.1")
                .port(listener.local_addr().unwrap().port());
            let blackhole = PgPoolOptions::new()
                .acquire_timeout(Duration::from_millis(250))
                .connect_lazy_with(opts);
            let isolated = Authority::new((c.0.clone(), blackhole), a.clone(), b.clone()).unwrap();
            assert!(matches!(
                isolated.recover().await,
                Err(FlowError::Storage(_))
            ));
            writers(&a, &b, generation).await;
            record(
                start,
                json!({"event":"control_unreachable","generation":generation}),
            );
            if generation == 2 {
                drop(r);
                b.1.close().await;
                record(start, json!({"event":"promote"}));
                let mut url = String::new();
                std::io::stdin().read_line(&mut url).unwrap();
                b.1 = PgPool::connect(url.trim()).await.unwrap();
                record(start, json!({"event":"promoted","shard":"B"}));
            }
            move_group(start, [&a, &b, &c], generation, &mut events).await;
            generation += 1;
            r = router(&a, &b, generation).await;
            let owner = if generation % 2 == 1 { &a } else { &b };
            let carried: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_sagas s JOIN flow_outbox o ON o.instance_id=s.id
                WHERE s.correlation_id=$1 AND s.status='waiting' AND o.flow_owned AND o.message#>>'{command,source}'=s.correlation_id")
                .bind(format!("gnorth/{generation}/hot")).fetch_one(&owner.1).await.unwrap();
            assert_eq!(carried, generation - 1);
            let received: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_inbox WHERE flow_owned AND message#>>'{command,target}'=$1 AND reply IS NOT NULL")
                .bind(format!("gnorth/{generation}/hot")).fetch_one(&owner.1).await.unwrap();
            assert_eq!(received, carried);
            assert!(
                sqlx::query_scalar::<_, bool>(
                    "SELECT reply IS NULL AND attempts=0 FROM flow_outbox WHERE id=$1"
                )
                .bind(expected.last().unwrap())
                .fetch_one(&owner.1)
                .await
                .unwrap()
            );
            let mut incident_peak = 0;
            let mut remote_peak = 0;
            loop {
                let (count, age, remote) = pending(&a.1, &b.1).await;
                remote_peak = remote_peak.max(remote);
                incident_peak = incident_peak.max(age);
                peak = peak.max(age);
                if count == 0 {
                    break;
                }
                assert!(recovery.elapsed() < Duration::from_secs(240));
                if !r.dispatch("A", "B", &Receive).await.unwrap()
                    && !r
                        .dispatch(&owner.0.name, &owner.0.name, &Receive)
                        .await
                        .unwrap()
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
            // The unattempted north send moved away from its creation record.
            assert_eq!(remote_peak, 1);
            record(
                start,
                json!({"event":"recovered","north_workflows":carried,"north_inbox":received,"recovery_ms":recovery.elapsed().as_millis(),"oldest_ms":incident_peak,"remote_pending_peak":remote_peak,"pending":0}),
            );
        } else {
            for _ in 0..burst {
                assert!(r.dispatch("A", "B", &Receive).await.unwrap());
            }
        }
        if tick == 0 || elapsed - last_sample >= 300 {
            writers(&a, &b, generation).await;
            reconcile(
                if generation % 2 == 1 { &a.1 } else { &b.1 },
                generation,
                events,
            )
            .await;
            let (count, age, _) = pending(&a.1, &b.1).await;
            record(
                start,
                json!({"event":"sample","committed":expected.len(),"pending":count,"oldest_ms":age,"generation":generation}),
            );
            last_sample = elapsed;
        }
        tick += 1;
        if accelerated {
            continue;
        }
        tokio::time::sleep(Duration::from_millis(if seconds < 300 {
            200
        } else {
            10000
        }))
        .await;
    }
    if accelerated {
        assert_eq!(tick, 8640);
        assert_eq!(events, 1488);
    }
    if seconds >= 86400 {
        assert!(tick >= 8000, "insufficient live traffic");
    }
    expected.sort();
    let mut retries = 0;
    // Both schedules finish on A. The independent intent and effect tables
    // stay on the original primaries while north's runtime rows return to A.
    let mut ledgers = json!({});
    let north = lost.len();
    let west = expected.len() - north;
    for (name, query, on_a) in [
        ("intents", "SELECT id FROM intents", west + north / 2),
        (
            "outbox",
            "SELECT id FROM flow_outbox WHERE reply='\"Applied\"'",
            expected.len(),
        ),
        (
            "inbox",
            "SELECT id FROM flow_inbox WHERE reply='\"Applied\"'",
            north,
        ),
        ("effects", "SELECT id FROM effects", north / 2),
    ] {
        let mut ids: Vec<Uuid> = sqlx::query_scalar(query).fetch_all(&a.1).await.unwrap();
        assert_eq!(ids.len(), on_a, "{name} on A");
        let a_count = ids.len();
        ids.extend(
            sqlx::query_scalar::<_, Uuid>(query)
                .fetch_all(&b.1)
                .await
                .unwrap(),
        );
        ids.sort();
        assert_eq!(ids, expected);
        ledgers[name] = json!({"A":a_count,"B":ids.len()-a_count});
    }
    for id in &lost {
        let attempts: i64 = sqlx::query_scalar("SELECT attempts FROM flow_outbox WHERE id=$1")
            .bind(id)
            .fetch_one(&a.1)
            .await
            .unwrap();
        assert_eq!(attempts, 2);
        retries += attempts - 1;
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT sum(attempts-1)::bigint FROM flow_outbox")
            .fetch_one(&a.1)
            .await
            .unwrap(),
        retries
    );
    writers(&a, &b, generation).await;
    reconcile(
        if generation % 2 == 1 { &a.1 } else { &b.1 },
        generation,
        events,
    )
    .await;
    record(
        start,
        json!({"event":"reconciled","generation":generation,"ledgers":ledgers,"west_intents":west,"north_intents":north,"north_effects":north,
        "south_effects":expected.len()-lost.len(),"north_events":events,"pending":pending(&a.1,&b.1).await.0,
        "oldest_ms":peak,"retries":retries,"duplicates_suppressed":lost.len(),"ticks":tick}),
    );
}
