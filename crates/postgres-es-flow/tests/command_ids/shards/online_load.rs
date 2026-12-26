//! Phase 11.14. Separate producers, worker, delivery and bounded copy loops.
use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use tokio::time::{MissedTickBehavior, interval, sleep};

fn worker(pool: &PgPool) -> Worker {
    Worker::builder(PgFlowStore::new(pool.clone()))
        .workflow(Payments(pool.clone()))
        .starter(Placed)
        .build()
        .unwrap()
}

fn ticker(rate: u64) -> tokio::time::Interval {
    let mut timer = interval(Duration::from_secs_f64(1.0 / rate as f64));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    timer
}

async fn drain(a: &Endpoint, b: &Endpoint, g: i64, total: i64) {
    let (name, pool) = if g == 1 { ("A", &a.1) } else { ("B", &b.1) };
    let w = worker(pool);
    let r = soak::router(a, b, g).await;
    eventually(
        "all payments completed",
        Duration::from_secs(45),
        || async {
            w.run_once().await.unwrap();
            while r.dispatch(name, "B", &Ledger).await.unwrap() {}
            sqlx::query_scalar(
                "SELECT count(*)=$1 AND bool_and(status='completed') FROM flow_sagas",
            )
            .bind(total)
            .fetch_one(pool)
            .await
            .unwrap()
        },
    )
    .await;
}

async fn verify_events(pool: &PgPool, prefix: &str, keys: &[String]) {
    let mut expected = Vec::new();
    let mut counts = BTreeMap::new();
    for key in keys {
        let n = counts.entry(key).or_insert(0i64);
        *n += 1;
        expected.push((format!("{prefix}{key}"), *n));
    }
    expected.sort();
    for table in ["events", "flow_log"] {
        let mut rows: Vec<(String, i64)> = sqlx::query_as(&format!(
            "SELECT aggregate_id,sequence FROM {table} WHERE aggregate_id LIKE $1"
        ))
        .bind(format!("{prefix}%"))
        .fetch_all(pool)
        .await
        .unwrap();
        rows.sort();
        assert_eq!(rows, expected);
    }
}

async fn reconcile(a: &Endpoint, b: &Endpoint, g: i64, keys: &[String], west: u64) {
    let pool = if g == 1 { &a.1 } else { &b.1 };
    let prefix = format!("gnorth/{g}/");
    verify_events(pool, &prefix, keys).await;
    verify_events(
        &a.1,
        "gwest/1/",
        &(0..west).map(|i| i.to_string()).collect::<Vec<_>>(),
    )
    .await;
    let mut expected: Vec<_> = keys.iter().map(|k| format!("{prefix}{k}")).collect();
    expected.sort();
    let mut actual: Vec<String> =
        sqlx::query_scalar("SELECT correlation_id FROM flow_sagas WHERE status='completed'")
            .fetch_all(pool)
            .await
            .unwrap();
    actual.sort();
    assert_eq!(actual, expected);
    let charges: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT o.id,s.id FROM flow_sagas s JOIN flow_outbox o ON s.id=o.instance_id
        WHERE reply IS NOT NULL AND o.transition=0 ORDER BY o.id",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(charges.len(), keys.len());
    for (id, instance) in &charges {
        assert_eq!(*id, StepCtx::transition_command_id(*instance, 0, 0));
    }
    let effects: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT id,instance FROM effects WHERE kind='charge' AND cause IS NULL ORDER BY id",
    )
    .fetch_all(&b.1)
    .await
    .unwrap();
    assert_eq!(charges, effects);
    let effect_count: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
        .fetch_one(&b.1)
        .await
        .unwrap();
    assert_eq!(effect_count, keys.len() as i64);
    let ids: Vec<_> = charges.iter().map(|row| row.0).collect();
    let original: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM intents")
        .fetch_all(&a.1)
        .await
        .unwrap();
    assert!(original.iter().all(|id| ids.binary_search(id).is_ok()));
    for table in ["flow_inbox", "flow_outbox"] {
        let mut rows = Vec::new();
        for p in [&a.1, &b.1] {
            rows.extend(
                sqlx::query_scalar::<_, Uuid>(&format!("SELECT id FROM {table}"))
                    .fetch_all(p)
                    .await
                    .unwrap(),
            );
            assert!(
                sqlx::query_scalar::<_, bool>(&format!(
                    "SELECT NOT EXISTS(SELECT FROM {table} WHERE reply IS NULL)"
                ))
                .fetch_one(p)
                .await
                .unwrap()
            );
        }
        rows.sort();
        assert_eq!(ids, rows);
    }
}

async fn disk(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT pg_database_size(current_database())")
        .fetch_one(pool)
        .await
        .unwrap()
}

// Elapsed ms, outstanding records, journal bytes, peak intent age ms, west commits.
#[derive(Serialize)]
struct Sample(u128, i64, i64, i64, u64);

async fn measure(
    op: &Authority,
    state: &Decision,
    id: Uuid,
    [a, b]: [&PgPool; 2],
    west: &AtomicU64,
    start: Instant,
    profile: &str,
) -> Vec<Sample> {
    let mut samples = Vec::new();
    loop {
        assert!(
            start.elapsed() < Duration::from_secs(if profile == "largest" { 300 } else { 45 }),
            "copy failed to settle"
        );
        let result = op.copy_online(state, id).await;
        let (tail,used,overflow,age):(i64,i64,bool,i64)=sqlx::query_as(
                "SELECT tail,used,overflow,(SELECT coalesce(max(extract(epoch FROM coalesce(acknowledged,clock_timestamp())-created)*1000),0)::bigint
                FROM intents) FROM flow_online_head")
                .fetch_one(a).await.unwrap();
        let applied: i64 =
            sqlx::query_scalar("SELECT applied FROM flow_online_cursor WHERE transfer=$1")
                .bind(id)
                .fetch_one(b)
                .await
                .unwrap();

        samples.push(Sample(
            start.elapsed().as_millis(),
            tail - applied,
            used,
            age,
            west.load(SeqCst),
        ));
        match result {
            Ok(p)
                if p.remaining == 0
                    && p.lag == 0
                    && tail == applied
                    && !overflow
                    && profile != "overload" =>
            {
                break;
            }
            Ok(_) => {}
            Err(e) => {
                assert!(
                    overflow
                        && profile == "overload"
                        && e.to_string().contains("online journal exhausted"),
                    "{e}"
                );
                break;
            }
        }
    }

    samples
}

async fn cutover(
    op: &Authority,
    state: &Decision,
    id: Uuid,
    a: &PgPool,
    b: &PgPool,
    profile: &str,
) -> (Decision, Option<i64>) {
    let mut prep = None;
    let active = if profile != "overload" {
        fail_commit(b).await;
        sqlx::query("INSERT INTO timing VALUES(clock_timestamp(),NULL)")
            .execute(a)
            .await
            .unwrap();
        let err = op.finish_online(state, id).await.unwrap_err();
        assert!(err.to_string().contains("injected commit loss"), "{err}");
        heal(b).await;
        let active = op.recover().await.unwrap();
        assert_eq!(active.transfer(), id);
        assert_eq!(active.generation(), 2);
        prep = Some(
            sqlx::query_scalar::<_, i64>(
                "SELECT (extract(epoch FROM prepared-started)*1000)::bigint FROM timing",
            )
            .fetch_one(a)
            .await
            .unwrap(),
        );
        active
    } else {
        let err = op.finish_online(state, id).await.unwrap_err();
        assert!(
            err.to_string().contains("online journal exhausted"),
            "{err}"
        );
        assert_eq!(op.current().await.unwrap(), *state);
        op.discard_online(state, id).await.unwrap();
        state.clone()
    };

    (active, prep)
}

#[tokio::test]
#[ignore = "fresh primaries via tests/topology/shards.py --online-load"]
async fn continuous() {
    let profile = std::env::var("FLOW_PROFILE").unwrap();
    let (seed, rate, hot, bandwidth, quota) = match profile.as_str() {
        "steady" => (64, 4, 0, 128 << 10, 8 << 20),
        "largest" => {
            let count = std::env::var("FLOW_OWNER_ORDERS")
                .unwrap()
                .parse::<i64>()
                .unwrap();
            assert!(count >= 128);
            (count, 4, 90, 512 << 10, 32 << 20)
        }
        "overload" => (128, 40, 90, 64 << 10, 768 << 10),
        _ => panic!("unknown load profile"),
    };
    let (a, b, op) = installation().await;
    // Keep creation times outside the transferred dataset. ready_at changes on claim.
    sqlx::raw_sql("CREATE TABLE intents(id uuid PRIMARY KEY, created timestamptz, acknowledged timestamptz);
        CREATE FUNCTION track_intent() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP='INSERT' THEN INSERT INTO intents VALUES(NEW.id,clock_timestamp(),NULL);
            ELSE UPDATE intents SET acknowledged=clock_timestamp() WHERE id=NEW.id;
            END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER track AFTER INSERT ON flow_outbox FOR EACH ROW EXECUTE FUNCTION track_intent();
        CREATE TRIGGER ack AFTER UPDATE OF reply ON flow_outbox FOR EACH ROW
            WHEN (NEW.reply IS NOT NULL) EXECUTE FUNCTION track_intent();
        CREATE TABLE timing(started timestamptz, prepared timestamptz);
        CREATE FUNCTION mark_commit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN UPDATE timing SET prepared=clock_timestamp(); RETURN NEW; END $$;
        CREATE CONSTRAINT TRIGGER mark_commit AFTER UPDATE ON flow_authority
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION mark_commit()")
        .execute(&a.1).await.unwrap();
    let north = orders(&a.1);
    let mut keys = Vec::new();
    for i in 0..seed {
        let key = format!("base{i}");
        north
            .execute(&format!("gnorth/1/{key}"), OrderCmd::Place)
            .await
            .unwrap();
        keys.push(key);
    }
    drain(&a, &b, 1, seed).await;
    sqlx::query("TRUNCATE intents").execute(&a.1).await.unwrap();
    let state = op.current().await.unwrap();
    let limits = authority::CopyLimits {
        base_bytes: 64 << 20,
        journal_bytes: quota,
        batch_bytes: 32 << 10,
        bytes_per_second: bandwidth,
        pause_ms: 30000,
    };
    let before = [disk(&a.1).await, disk(&b.1).await];
    let id = op.start_online(&state, limits).await.unwrap();
    let w = worker(&a.1);
    let r = soak::router(&a, &b, 1).await;
    let stop = AtomicBool::new(false);
    let done = AtomicBool::new(false);
    let west = AtomicU64::new(0);
    let unrelated = async {
        let client = orders(&a.1);
        let mut ticks = ticker(20);
        while !done.load(SeqCst) {
            ticks.tick().await;
            let n = west.load(SeqCst);
            client
                .execute(&format!("gwest/1/{n}"), OrderCmd::Cancel)
                .await
                .unwrap();
            west.fetch_add(1, SeqCst);
        }
    };
    let moving = async {
        let mut ticks = ticker(rate);
        let mut n = 0;
        loop {
            ticks.tick().await;
            if stop.load(SeqCst) {
                break;
            }
            let key = if n % 10 * 10 < hot {
                "hot".into()
            } else {
                format!("live{n}")
            };
            north
                .execute(&format!("gnorth/1/{key}"), OrderCmd::Place)
                .await
                .unwrap();
            keys.push(key);
            n += 1;
        }
    };
    let work = async {
        while !stop.load(SeqCst) {
            w.run_once().await.unwrap();
            sleep(Duration::from_millis(10)).await;
        }
    };
    let delivery = async {
        let mut sent = 0;
        while !stop.load(SeqCst) {
            if r.dispatch("A", "B", &Ledger).await.unwrap() {
                sent += 1;
            }
            sleep(Duration::from_millis(30)).await;
        }
        sent
    };
    let start = Instant::now();
    let run = async {
        let copy = async {
            let samples = measure(&op, &state, id, [&a.1, &b.1], &west, start, &profile).await;
            let base_bytes: i64 =
                sqlx::query_scalar("SELECT sum(cost)::bigint FROM flow_online_rows WHERE base")
                    .fetch_one(&a.1)
                    .await
                    .unwrap();
            let sizes = [disk(&a.1).await, disk(&b.1).await];
            stop.store(true, SeqCst);
            (
                Instant::now(),
                west.load(SeqCst),
                base_bytes,
                sizes,
                samples,
            )
        };
        let ((), (), sent, (pause, other, base_bytes, sizes, samples)) =
            tokio::join!(moving, work, delivery, copy);
        let (active, prep) = cutover(&op, &state, id, &a.1, &b.1, &profile).await;
        let activation_ms = pause.elapsed().as_millis();
        let g = active.generation();
        let owner = if g == 1 { &a.1 } else { &b.1 };
        orders(owner)
            .execute(&format!("gnorth/{g}/resumed"), OrderCmd::Place)
            .await
            .unwrap();
        let pause_ms = pause.elapsed().as_millis();
        let west_pause = west.load(SeqCst) - other;
        done.store(true, SeqCst);
        soak::writers(&a, &b, g).await;
        if g == 2 {
            op.discard_online(&active, id).await.unwrap();
        }
        let elapsed = pause.duration_since(start);
        assert!(sent > 0 && other > 0);
        let result = json!({"profile":profile,"seed":seed,"hot_percent":hot,"target_per_s":rate,
            "limits":limits,"copy_ms":elapsed.as_millis(),"west":other,"delivered":sent,
            "west_per_s":other as f64/elapsed.as_secs_f64(),
            "max_lag":samples.iter().map(|s|s.1).max().unwrap(),
            "oldest_ms":samples.iter().map(|s|s.3).max().unwrap(),
            "disk_before":before,"disk_at_stop":sizes,"west_during_pause":west_pause,
            "base_bytes":base_bytes,"activation_ms":activation_ms,"pause_endpoint":"committed_write",
            "prep_ms":prep,"pause_ms":pause_ms,"generation":g,"samples":samples});
        (g, elapsed, result)
    };
    let ((), (g, elapsed, mut result)) = tokio::join!(unrelated, run);
    let live = keys.len() as i64 - seed;
    assert!(live > 0 && result["max_lag"].as_i64().unwrap() > 0);
    keys.push("resumed".into());
    drain(&a, &b, g, keys.len() as i64).await;
    reconcile(&a, &b, g, &keys, west.load(SeqCst)).await;
    result["north"] = json!(live);
    result["north_per_s"] = json!(live as f64 / elapsed.as_secs_f64());
    result["effects"] = json!(keys.len());
    result["owners"] = json!({
        "north":{"generation":g,"events":keys.len(),"completed":keys.len()},
        "west":{"events":west.load(SeqCst)},
        "south":{"charges":keys.len()}
    });
    println!("ONLINE_LOAD {result}");
}
