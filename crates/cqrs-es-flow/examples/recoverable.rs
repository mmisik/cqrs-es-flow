//! Run with cargo run -p cqrs-es-flow --example recoverable.
//! API rehearsal: a directory survives loss of the handler's response.
//! The caller supplies an exclusive, private root for these workspaces.

use chrono::Utc;
use cqrs_es_flow::messaging::{
    publication::{Draft, MapError, Mapped, Mapping},
    recoverable::{Attempt, CommandHandler, Lease, Outcome},
};
use cqrs_es_flow::{Filter, LogEvent, LogPosition};
use std::{fs, path::PathBuf};
use uuid::Uuid;

struct Provision(PathBuf);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Failure {
    Storage,
}

impl CommandHandler for Provision {
    type Message = Uuid;
    type Response = Uuid;
    type Code = Failure;
    const CODES: &'static [(Failure, &'static str)] = &[(Failure::Storage, "storage")];

    async fn business_key(&self, id: &Uuid) -> Result<String, Failure> {
        Ok(id.to_string())
    }
    fn ordering_key(&self, id: &Uuid) -> String {
        id.to_string()
    }

    async fn recover(&self, id: &Uuid, _: Attempt) -> Result<Option<Uuid>, Failure> {
        match fs::symlink_metadata(self.0.join(id.to_string())) {
            Ok(meta) if meta.is_dir() => Ok(Some(*id)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            _ => Err(Failure::Storage),
        }
    }

    async fn execute(&self, id: &Uuid, _: Attempt) -> Outcome<Uuid, Failure> {
        match fs::create_dir(self.0.join(id.to_string())) {
            Ok(()) => Outcome::Done(*id),
            Err(_) => Outcome::Transient(Failure::Storage),
        }
    }
}

struct WorkspaceFacts;
impl Mapping for WorkspaceFacts {
    const SUBSCRIPTION: &'static str = "workspace.facts";
    type Public = ();
    type Connection = ();
    fn filter(&self) -> Filter {
        Filter::all()
    }
    fn public(&self, aggregate: &str, event: &str) -> Option<()> {
        (aggregate == "Workspace" && event == "Provisioned").then_some(())
    }
    async fn map(&self, (): (), event: &LogEvent, _: &mut ()) -> Result<Mapped, MapError> {
        let id =
            Uuid::parse_str(&event.aggregate_id).map_err(|_| MapError::Malformed("invalid_id"))?;
        Ok(Mapped::Facts(vec![Draft {
            kind: "WorkspaceReady",
            version: 1,
            body: serde_json::json!({"id":id}),
            occurred_at: None,
        }]))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    fs::create_dir(&root)?;
    let id = Uuid::new_v4();
    let message_id = Uuid::new_v4();
    let attempt = |delivery_count| Attempt {
        attempt: 1,
        limit: 5,
        delivery_count,
        lease: Lease {
            message_id,
            owner: Uuid::new_v4(),
        },
    };
    let first = Provision(root.clone());
    let initial = attempt(1);
    assert!(matches!(first.recover(&id, initial).await, Ok(None)));
    // Discard the response as if the process died before finalization.
    let _ = first.execute(&id, initial).await;
    drop(first);
    let restarted = Provision(root.clone());
    assert!(matches!(restarted.recover(&id,attempt(2)).await,Ok(Some(answer)) if answer==id));
    let event = LogEvent::new(
        LogPosition::new(1, 1),
        "Workspace",
        id.to_string(),
        1,
        "Provisioned",
        serde_json::json!({}),
        Utc::now(),
    )
    .with_event_id(Uuid::new_v4());
    let Some(public) = WorkspaceFacts.public(&event.aggregate_type, &event.event_type) else {
        panic!("expected a public event")
    };
    assert!(
        matches!(WorkspaceFacts.map(public,&event,&mut ()).await,Ok(Mapped::Facts(facts)) if facts.len()==1 && facts[0].body["id"]==id.to_string())
    );
    fs::remove_dir(root.join(id.to_string()))?;
    fs::remove_dir(root)
}
