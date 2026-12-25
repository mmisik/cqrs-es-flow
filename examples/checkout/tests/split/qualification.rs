use super::*;
use cqrs_es_flow::{
    FlowError,
    store::{FlowStore, Operation, OperatorAction},
};
use postgres_es_flow::shards::messages::{fence_messages, reply, resume_messages};
use uuid::Uuid;

impl Fixture {
    pub(super) async fn race_timeout(&self) {
        place(&self.app, "race", 450).await;
        self.worker.run_once().await.unwrap();
        let work = pending(&self.source, "B").await.unwrap();
        let item = &work[0];
        let store = PgFlowStore::new(self.source.clone());
        let action = |operation| OperatorAction::new(item.instance, Uuid::new_v4(), operation);
        assert!(
            store
                .operate(action(Operation::Restart), Utc::now())
                .await
                .is_err()
        );
        assert!(
            self.router
                .retire_message("A", item.instance, item.id)
                .await
                .is_err()
        );
        self.clock.advance(Duration::from_secs(3600));
        // The home clock crossed the deadline while B can still admit the
        // charge. A retry may steal a claim but cannot change the step ID.
        let (delivered, tick, retry, terminate) = tokio::join!(
            self.deliver(),
            self.worker.run_once(),
            store.operate(action(Operation::Retry), Utc::now()),
            store.operate(action(Operation::terminate("race")), Utc::now())
        );
        assert!(delivered.unwrap());
        tick.unwrap();
        retry.unwrap();
        assert!(terminate.is_err());
        assert_eq!(
            reply(&self.source, item.instance, item.id).await.unwrap(),
            Some(Reply::Applied)
        );
        assert!(reply(&self.source, Uuid::nil(), item.id).await.is_err());
        self.clock.advance(Duration::from_secs(5));
        self.worker.run_once().await.unwrap();
        assert!(self.deliver().await.unwrap());
        self.clock.advance(Duration::from_secs(5));
        self.worker.run_once().await.unwrap();
        assert_scalar(&self.source,1,"SELECT count(*) FROM events WHERE aggregate_id='gshop/1/race' AND event_type='Cancelled'").await;
        assert_scalar(&self.source,0,"SELECT count(*) FROM events WHERE aggregate_id='gshop/1/race' AND event_type='Confirmed'").await;
        assert_scalar(&self.billing,2,"SELECT count(DISTINCT event_type) FROM events WHERE aggregate_id='gbilling/1/race' AND event_type IN ('Charged','Refunded')").await;
        assert_scalar(
            &self.billing,
            2,
            "SELECT count(*) FROM events WHERE aggregate_id='gbilling/1/race'",
        )
        .await;
    }

    pub(super) async fn maintenance(&self) {
        place(&self.app, "restore", 321).await;
        self.worker.run_once().await.unwrap();
        let work = pending(&self.source, "B").await.unwrap();
        let item = &work[0];
        sql(
            &self.source,
            "CREATE TABLE older_outbox AS SELECT * FROM flow_outbox WHERE reply IS NULL",
        )
        .await;
        assert!(
            self.router
                .recover_reply("A", item.instance, item.id)
                .await
                .is_err()
        );
        assert!(self.deliver().await.unwrap());
        // Restore the exact pre-delivery record against a newer inbox.
        sql(&self.source,"UPDATE flow_outbox o SET (message,reply,ready_at,attempts,attempt_limit)=
            (b.message,b.reply,b.ready_at,b.attempts,b.attempt_limit) FROM older_outbox b WHERE b.id=o.id").await;
        let (erase, prune, retire) = tokio::join!(
            sqlx::query("SELECT * FROM flow_erase_instance($1)")
                .bind(item.instance)
                .execute(&self.source),
            sqlx::query("SELECT flow_prune_commands_step('infinity',10000)").execute(&self.billing),
            self.router.retire_message("A", item.instance, item.id)
        );
        assert!(
            erase
                .unwrap_err()
                .to_string()
                .contains("retire workflow messages")
        );
        assert!(
            prune
                .unwrap_err()
                .to_string()
                .contains("retire workflow messages")
        );
        assert!(retire.is_err());
        let seal = fence_messages(&self.billing).await.unwrap();
        // Even a matching reply must not cross an unverified fence.
        assert!(
            self.router
                .recover_reply("A", item.instance, item.id)
                .await
                .is_err()
        );
        let wire = serde_json::to_string(&seal).unwrap();
        assert!(!wire.contains("restore"));
        // Simulate incomplete restore by a schema owner in isolation.
        sql(&self.billing,"CREATE TABLE lost AS SELECT * FROM flow_inbox WHERE message#>>'{command,target}'='gbilling/1/restore';
            BEGIN; ALTER TABLE flow_inbox DISABLE TRIGGER flow_keep_inbox;
            DELETE FROM flow_inbox WHERE id IN (SELECT id FROM lost);
            ALTER TABLE flow_inbox ENABLE TRIGGER flow_keep_inbox; COMMIT").await;
        assert!(resume_messages(&self.billing, &seal).await.is_err());
        assert!(
            self.router
                .recover_reply("A", item.instance, item.id)
                .await
                .is_err()
        );
        assert!(self.deliver().await.is_err());
        sql(
            &self.billing,
            "BEGIN; ALTER TABLE flow_inbox DISABLE TRIGGER flow_message_write;
            INSERT INTO flow_inbox SELECT * FROM lost;
            ALTER TABLE flow_inbox ENABLE TRIGGER flow_message_write; DROP TABLE lost; COMMIT",
        )
        .await;
        sql(
            &self.billing,
            "ALTER TABLE flow_inbox DISABLE TRIGGER flow_keep_inbox",
        )
        .await;
        assert!(resume_messages(&self.billing, &seal).await.is_err());
        sql(
            &self.billing,
            "ALTER TABLE flow_inbox ENABLE TRIGGER flow_keep_inbox",
        )
        .await;
        resume_messages(&self.billing, &serde_json::from_str(&wire).unwrap())
            .await
            .unwrap();
        assert!(resume_messages(&self.billing, &seal).await.is_err());
        assert_eq!(
            self.router
                .recover_reply("A", item.instance, item.id)
                .await
                .unwrap(),
            Reply::Applied
        );
        assert_eq!(
            self.router
                .recover_reply("A", item.instance, item.id)
                .await
                .unwrap(),
            Reply::Applied
        );
        assert_scalar(
            &self.billing,
            1,
            "SELECT count(*) FROM events WHERE aggregate_id='gbilling/1/restore'",
        )
        .await;
        self.clock.advance(Duration::from_secs(5));
        self.worker.run_once().await.unwrap();
        sql(&self.source, "DROP TABLE older_outbox").await;
        // Crash after the destination tombstone commits. Retry erasure.
        sql(&self.source,"CREATE TRIGGER stop_erase AFTER UPDATE ON flow_outbox FOR EACH ROW WHEN (NEW.erased) EXECUTE FUNCTION crash()").await;
        assert!(
            self.router
                .retire_message("A", item.instance, item.id)
                .await
                .is_err()
        );
        assert!(
            self.router
                .recover_reply("A", item.instance, item.id)
                .await
                .is_err()
        );
        sql(&self.source, "DROP TRIGGER stop_erase ON flow_outbox").await;
        for _ in 0..2 {
            self.router
                .retire_message("A", item.instance, item.id)
                .await
                .unwrap();
        }
        assert_scalar(
            &self.billing,
            1,
            "SELECT count(*) FROM flow_inbox WHERE erased AND message='null' AND reply='null'",
        )
        .await;
        assert_scalar(
            &self.source,
            1,
            "SELECT count(*) FROM flow_outbox WHERE erased AND message='null' AND reply='null'",
        )
        .await;
        assert!(reply(&self.source, item.instance, item.id).await.is_err());
        sqlx::query("SELECT * FROM flow_erase_instance($1)")
            .bind(item.instance)
            .execute(&self.source)
            .await
            .unwrap();
        assert_scalar(&self.source,0,"SELECT count(*) FROM flow_history WHERE subject_id IN (SELECT instance_id FROM flow_outbox WHERE erased)").await;
        let (id, instance, attempts) = sqlx::query_as::<_, (Uuid, Uuid, i64)>(
            "SELECT id,instance_id,attempts FROM flow_outbox WHERE reply=to_jsonb('Expired'::text)",
        )
        .fetch_one(&self.source)
        .await
        .unwrap();
        self.router.retire_message("A", instance, id).await.unwrap();
        assert!(
            !redrive(
                &self.source,
                &messages::Pending {
                    id,
                    instance,
                    attempts,
                    exhausted: true
                }
            )
            .await
            .unwrap()
        );
        assert!(!self.deliver().await.unwrap());
    }
}

struct Offline;
impl Receiver for Offline {
    fn accepts(&self, m: &Message) -> bool {
        m.destination == "C" && m.command.target.starts_with("goffline/1/")
    }
    async fn apply(&self, _: &mut sqlx::PgConnection, _: &Message) -> Result<Reply, FlowError> {
        panic!("disconnected destination admitted a command")
    }
}

impl Fixture {
    pub(super) async fn isolate_outage(&self) {
        for id in [
            "offline1", "offline2", "offline3", "offline4", "offline5", "healthy",
        ] {
            place(&self.app, id, 100).await;
        }
        self.worker.run_once().await.unwrap();
        // Direct five fixture commands to a third, independently provisioned
        // group. Preserve workflow identities and transitions.
        sql(&self.source,"UPDATE flow_outbox SET destination='C',
          message=jsonb_set(jsonb_set(jsonb_set(message,'{destination}',to_jsonb('C'::text)),
          '{destination_history}',(SELECT jsonb_build_array(system_id,db_name) FROM flow_message_routes WHERE shard='C')),
          '{command,target}',to_jsonb(replace(message#>>'{command,target}','gbilling/','goffline/')))
          WHERE message#>>'{command,source}' LIKE 'gshop/1/offline%'").await;
        let offline = self
            .router
            .group(1, "offline", 1, "offline1")
            .unwrap()
            .app
            .pool();
        let mut held = Vec::new();
        for _ in 0..offline.options().get_max_connections() {
            held.push(offline.acquire().await.unwrap());
        }
        let send = || self.router.dispatch("A", "C", &Offline);
        let healthy = async {
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let attempts = pending(&self.source, "C").await.unwrap();
                    if attempts.iter().filter(|m| m.attempts == 1).count() == 4 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert!(!send().await.unwrap());
                assert!(self.deliver().await.unwrap());
                assert_scalar(
                    &self.billing,
                    1,
                    "SELECT count(*) FROM events WHERE aggregate_id='gbilling/1/healthy'",
                )
                .await;
                let close = offline.close();
                drop(held);
                close.await;
            })
            .await
            .unwrap();
        };
        let (a, b, c, d, ()) = tokio::join!(send(), send(), send(), send(), healthy);
        for result in [a, b, c, d] {
            assert!(result.is_err());
        }
        assert!(send().await.is_err());
        assert!(pending(&self.source, "B").await.unwrap().is_empty());
    }
}
