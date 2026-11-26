//! `StepCtx::send*` stamps commands exactly like `StepCtx::execute*` (I6), and a repeat is a
//! duplicate whichever of the two sent first (I7).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use cqrs_es::event_sink::EventSink;
use cqrs_es::{Aggregate, CqrsFramework};
use cqrs_es_flow::command::Handle;
use cqrs_es_flow::deadline::COMMAND_ID_KEY;
use cqrs_es_flow::testing::RecordingDispatch;
use cqrs_es_flow::{Command, DomainEvent, Executed, MemFlowStore, StepCtx};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Default, Serialize, Deserialize)]
struct Job;

#[derive(Debug, Clone, PartialEq, Command)]
#[command(aggregate = Job, id = job)]
enum JobCommand {
    Run { job: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, DomainEvent)]
enum JobEvent {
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
        _: JobCommand,
        _: &(),
        sink: &EventSink<Self>,
    ) -> Result<(), JobError> {
        sink.write(JobEvent::Ran, self).await;
        Ok(())
    }
    fn apply(&mut self, _: JobEvent) {}
}

fn run(job: &str) -> JobCommand {
    JobCommand::Run { job: job.into() }
}

fn ctx(correlation: Option<&str>) -> StepCtx {
    StepCtx::new("wf", Uuid::from_u128(42), "Step", Utc::now())
        .with_transition(3)
        .with_correlation_id(correlation.map(str::to_owned))
}

/// The hook adds keys that collide with flow's own (`flow.*`, and `correlation_id` when the ctx
/// has one) and one that does not.
fn hooked(handle: Handle<Job>) -> Handle<Job> {
    handle.with_metadata(Arc::new(|m: &mut HashMap<String, String>| {
        m.insert("user_id".into(), "u-7".into());
        m.insert("correlation_id".into(), "from-hook".into());
        m.insert("flow.step".into(), "forged".into());
        m.insert(COMMAND_ID_KEY.into(), "forged".into());
    }))
}

// I6
#[tokio::test]
async fn send_passes_the_metadata_execute_would() {
    for correlation in [Some("corr-1"), None] {
        for n in [0u32, 1] {
            let ctx = ctx(correlation);
            let dispatch = RecordingDispatch::<Job>::new();
            let handle = hooked(dispatch.handle());

            ctx.nth(n).send(&handle, run("j-1")).await.unwrap();
            ctx.nth(n)
                .send_to(&handle, "j-2", run("ignored"))
                .await
                .unwrap();
            if n == 0 {
                ctx.send(&handle, run("j-3")).await.unwrap();
                ctx.send_to(&handle, "j-4", run("ignored")).await.unwrap();
            }

            // What execute would pass, plus the hook's key that collides with nothing; and
            // `correlation_id` from the hook only where flow supplies none.
            let mut expected = ctx.command_metadata_for(n);
            expected.insert("user_id".into(), "u-7".into());
            if correlation.is_none() {
                expected.insert("correlation_id".into(), "from-hook".into());
            }

            let recorded = dispatch.take();
            let ids: Vec<_> = recorded.iter().map(|r| r.aggregate_id.as_str()).collect();
            assert_eq!(
                ids,
                if n == 0 {
                    ["j-1", "j-2", "j-3", "j-4"][..].to_vec()
                } else {
                    vec!["j-1", "j-2"]
                }
            );
            for r in &recorded {
                assert_eq!(r.metadata, expected, "n={n} correlation={correlation:?}");
            }
        }
    }
}

// I6, I7: the ids are equal, so a send after an execute (and the other way) is a duplicate.
#[tokio::test]
async fn send_and_execute_share_command_ids() {
    for n in [0u32, 1] {
        let ctx = ctx(Some("corr-1"));
        let store = MemFlowStore::new();
        let cqrs = Arc::new(CqrsFramework::new(store.event_store::<Job>(), vec![], ()));
        let handle = Handle::new(Arc::clone(&cqrs));

        let first = ctx.execute_for(n, &cqrs, "j-1", run("j-1")).await.unwrap();
        assert_eq!(first, Executed::Applied);
        let again = ctx.nth(n).send(&handle, run("j-1")).await.unwrap();
        assert_eq!(again, Executed::Duplicate, "n={n}");
        let again = ctx
            .nth(n)
            .send_to(&handle, "j-1", run("j-1"))
            .await
            .unwrap();
        assert_eq!(again, Executed::Duplicate, "n={n}");

        // And the other way round, on another aggregate instance.
        let first = ctx.nth(n).send(&handle, run("j-2")).await.unwrap();
        assert_eq!(first, Executed::Applied);
        let again = ctx.execute_for(n, &cqrs, "j-2", run("j-2")).await.unwrap();
        assert_eq!(again, Executed::Duplicate, "n={n}");

        let other = ctx.nth(n + 1).send(&handle, run("j-1")).await.unwrap();
        assert_eq!(other, Executed::Applied);
    }
}

// I7: the duplicate mapping goes through `is_duplicate_command`, and nothing else maps to it.
#[tokio::test]
async fn only_a_duplicate_commit_is_reported_as_duplicate() {
    use cqrs_es::AggregateError;
    let ctx = ctx(None);
    let dispatch = RecordingDispatch::<Job>::new();
    let handle = dispatch.handle();
    dispatch.script([
        Err(AggregateError::UnexpectedError(
            "error returned from database: flow_duplicate_command: x".into(),
        )),
        Err(AggregateError::AggregateConflict),
        Err(AggregateError::UserError(JobError)),
        Err(AggregateError::UnexpectedError("boom".into())),
    ]);

    assert_eq!(
        ctx.send(&handle, run("j")).await.unwrap(),
        Executed::Duplicate
    );
    assert!(matches!(
        ctx.send(&handle, run("j")).await,
        Err(AggregateError::AggregateConflict)
    ));
    assert!(matches!(
        ctx.send(&handle, run("j")).await,
        Err(AggregateError::UserError(_))
    ));
    assert!(matches!(
        ctx.send(&handle, run("j")).await,
        Err(AggregateError::UnexpectedError(_))
    ));

    // `Handle::send_to` carries no command id, so the same marker error is returned, not mapped.
    dispatch.script([Err(AggregateError::UnexpectedError(
        "flow_duplicate_command".into(),
    ))]);
    assert!(handle.send_to("j", run("j")).await.is_err());
}

/// `?` maps a domain rejection to a fatal step error (documented on `StepCtx::send`).
#[tokio::test]
async fn question_mark_maps_a_rejection_to_fatal() {
    use cqrs_es::AggregateError;
    use cqrs_es_flow::StepError;
    async fn step(ctx: &StepCtx, handle: &Handle<Job>) -> Result<(), StepError> {
        ctx.send(handle, run("j")).await?;
        Ok(())
    }
    let ctx = ctx(None);
    let dispatch = RecordingDispatch::<Job>::new();
    let handle = dispatch.handle();
    dispatch.script([
        Err(AggregateError::UserError(JobError)),
        Err(AggregateError::AggregateConflict),
    ]);
    assert!(matches!(
        step(&ctx, &handle).await,
        Err(StepError::Fatal { .. })
    ));
    assert!(matches!(
        step(&ctx, &handle).await,
        Err(StepError::Transient { .. })
    ));
    assert!(step(&ctx, &handle).await.is_ok());
}
