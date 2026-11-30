//! `StepCtx::send*` stamps commands exactly like `StepCtx::execute*` (I6), and a repeat is a
//! duplicate whichever of the two sent first (I7).
#![allow(missing_docs)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::sync::Arc;

use cqrs_es::Aggregate;
use cqrs_es::event_sink::EventSink;
use cqrs_es_flow::deadline::COMMAND_ID_KEY;
use cqrs_es_flow::testing::RecordingDispatch;
use cqrs_es_flow::{Command, DomainEvent};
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

#[tokio::test]
async fn reserved_extra_warns_once_and_cannot_forge_command_id() {
    use std::sync::Mutex;
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};
    struct Collector(Arc<Mutex<Vec<String>>>);
    struct Fields<'a>(&'a mut Vec<String>);
    impl Visit for Fields<'_> {
        fn record_debug(&mut self, f: &Field, v: &dyn std::fmt::Debug) {
            if f.name() == "key" {
                self.0.push(format!("{v:?}"));
            }
        }
    }
    impl Subscriber for Collector {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, e: &Event<'_>) {
            if *e.metadata().level() == tracing::Level::WARN {
                e.record(&mut Fields(&mut self.0.lock().unwrap()));
            }
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let _guard = tracing::subscriber::set_default(Collector(Arc::clone(&warnings)));
    let dispatch = RecordingDispatch::<Job>::new();
    let handle = dispatch.handle().with_metadata(Arc::new(|m| {
        m.insert(COMMAND_ID_KEY.into(), "hook".into());
    }));
    let id = Uuid::new_v4();
    handle
        .send_with_id_and_metadata(
            run("j"),
            id,
            HashMap::from([(COMMAND_ID_KEY.into(), "forged".into())]),
        )
        .await
        .unwrap();
    assert_eq!(dispatch.take()[0].metadata[COMMAND_ID_KEY], id.to_string());
    assert_eq!(&*warnings.lock().unwrap(), &[COMMAND_ID_KEY.to_owned()]);
}
