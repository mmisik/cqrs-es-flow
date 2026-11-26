//! Command routing on Postgres: a workflow step that sends with `ctx.send` through a `Handle`,
//! crashes after the command committed, and is run again by the worker. The replay is reported as
//! `Duplicate` and the aggregate has one event (I6, I7). Real postgres-es aggregate, capture
//! trigger with the command ledger, and the real worker over `PgFlowStore`.
#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::prelude::*;
use cqrs_es_flow::store::WorkflowStatus;
use cqrs_es_flow::workflow::{WorkflowState, decode_adjacent, encode_adjacent};
use cqrs_es_flow::{DomainEvent, Executed, RetryPolicy, StepError};
use postgres_es::postgres_cqrs;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Debug, Default, Serialize, Deserialize)]
struct Job;

/// Both commands carry their aggregate id: `ctx.send` needs no id argument.
#[derive(Debug, Clone, PartialEq, Command)]
#[command(aggregate = Job, id = job)]
enum JobCommand {
    Kick { job: String },
    Run { job: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum JobEvent {
    Kicked,
    Ran,
}

#[derive(Debug, thiserror::Error)]
#[error("job error")]
struct JobError;

impl Aggregate for Job {
    const TYPE: &'static str = "Job";
    type Command = JobCommand;
    type Event = JobEvent;
    type Error = JobError;
    type Services = ();

    async fn handle(
        &mut self,
        command: JobCommand,
        _services: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), JobError> {
        let event = match command {
            JobCommand::Kick { .. } => JobEvent::Kicked,
            JobCommand::Run { .. } => JobEvent::Ran,
        };
        sink.write(event, self).await;
        Ok(())
    }

    fn apply(&mut self, _event: JobEvent) {}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", content = "state")]
enum Only {
    Run { job: String },
}
impl Awaits for Only {}
impl Sleeps for Only {}
impl WorkflowState for Only {
    fn step(&self) -> &'static str {
        "Run"
    }
    fn encode(&self) -> Result<serde_json::Value, serde_json::Error> {
        encode_adjacent(self)
    }
    fn decode(
        step: &str,
        s: serde_json::Value,
    ) -> Result<Self, cqrs_es_flow::error::StateDecodeError> {
        decode_adjacent(step, s)
    }
}

/// Sends `Run` with `ctx.send`; the first attempt then fails, as if the process died before it
/// recorded the step. Records what each attempt's send reported.
struct SendThenCrash {
    jobs: Handle<Job>,
    reported: Arc<Mutex<Vec<Executed>>>,
}

impl Workflow for SendThenCrash {
    const NAME: &'static str = "send_then_crash";
    type State = Only;

    fn retry(&self) -> RetryPolicy {
        RetryPolicy::default()
            .with_max_attempts(5)
            .with_base(Duration::from_millis(1))
            .with_cap(Duration::from_millis(5))
            .with_jitter(0.0)
    }

    async fn step(&self, ctx: &StepCtx, state: Only, _wake: Wake) -> Result<Next<Only>, StepError> {
        let Only::Run { job } = state;
        let executed = ctx.send(&self.jobs, JobCommand::Run { job }).await?;
        self.reported.lock().unwrap().push(executed);
        if ctx.attempt() == 1 {
            return Err(StepError::transient("crashed before recording the step"));
        }
        Ok(Next::done())
    }
}

struct StartOnKick;
impl WorkflowStarter for StartOnKick {
    type Workflow = SendThenCrash;
    const NAME: &'static str = "send_then_crash_starter";
    fn filter(&self) -> Filter {
        Filter::aggregate::<Job>().events(["Kicked"])
    }
    fn start(&self, event: &LogEvent) -> Option<Start<Only>> {
        Some(Start::from_event::<SendThenCrash>(
            event,
            Only::Run {
                job: "j-1".to_owned(),
            },
        ))
    }
}

// I6, I7
#[sqlx::test(migrator = "postgres_es_flow::MIGRATOR")]
async fn a_replayed_ctx_send_commits_once_and_reports_duplicate(pool: PgPool) {
    setup(&pool).await;
    let jobs = Handle::new(Arc::new(postgres_cqrs::<Job>(pool.clone(), vec![], ())));
    let reported = Arc::new(Mutex::new(Vec::new()));
    let rt = Worker::builder(store(&pool))
        .workflow(SendThenCrash {
            jobs: jobs.clone(),
            reported: Arc::clone(&reported),
        })
        .starter(StartOnKick)
        .build()
        .unwrap();

    jobs.send(JobCommand::Kick {
        job: "kick-1".to_owned(),
    })
    .await
    .unwrap();

    eventually("the step ran twice", Duration::from_secs(30), || async {
        rt.run_once().await.unwrap();
        reported.lock().unwrap().len() == 2
    })
    .await;
    eventually(
        "the workflow completes",
        Duration::from_secs(30),
        || async {
            rt.run_once().await.unwrap();
            let id: Option<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM flow_sagas")
                .fetch_optional(&pool)
                .await
                .unwrap();
            match id {
                Some(id) => rt
                    .store()
                    .instance(id)
                    .await
                    .unwrap()
                    .is_some_and(|i| i.meta.status == WorkflowStatus::Completed),
                None => false,
            }
        },
    )
    .await;

    assert_eq!(
        *reported.lock().unwrap(),
        [Executed::Applied, Executed::Duplicate]
    );
    let events: Vec<String> = sqlx::query_scalar(
        "SELECT event_type FROM events WHERE aggregate_id = 'j-1' ORDER BY sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(events, ["Ran"], "one commit for two runs of the step");
    let ledger: i64 = sqlx::query_scalar("SELECT count(*) FROM flow_commands")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(ledger, 1, "one command id, recorded once");
}
