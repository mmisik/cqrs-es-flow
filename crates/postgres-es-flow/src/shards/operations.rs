//! Trusted operator access. One scan, page or action always uses one primary.
use super::{Router, invalid, storage};
use crate::{DiagnosticScan, PgFlowStore, reads};
use chrono::{DateTime, Utc};
use cqrs_es_flow::{
    FlowError,
    store::{HistoryEntry, InstanceMeta, Operation, OperationOutcome, OperatorAction},
};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Subject {
    shard: String,
    history: Uuid,
    revision: i64,
    id: Uuid,
}

/// A workflow selected by a shard-local diagnostic scan.
#[derive(Clone, Debug)]
pub struct ScopedInstance {
    subject: Subject,
    meta: InstanceMeta,
}

impl ScopedInstance {
    /// Issuing primary's name.
    pub fn shard(&self) -> &str {
        &self.subject.shard
    }
    /// Metadata observed during the scan.
    pub fn meta(&self) -> &InstanceMeta {
        &self.meta
    }

    /// Scope a caller's request UUID to this workflow instance. Reuse it for
    /// retries of the same decision. The history ledger is unique per database.
    pub fn action(&self, request: Uuid, operation: Operation) -> OperatorAction {
        let id = self.subject.id;
        OperatorAction::new(id, Uuid::new_v5(&id, request.as_bytes()), operation)
    }
}

/// Continue strictly before one history entry on the same instance and history.
#[derive(Clone, Debug)]
pub struct HistoryCursor {
    subject: Subject,
    before: i64,
}

impl<T> Router<T> {
    /// Scan exactly one verified primary. Keep each returned scope for follow-up calls.
    pub async fn diagnostics(
        &self,
        shard: &str,
        filter: &DiagnosticScan,
    ) -> Result<(Vec<ScopedInstance>, i64), FlowError> {
        let store = self.stores.get(shard).ok_or_else(invalid)?;
        let history = self.histories[shard];
        let mut tx = reads::primary_snapshot(store.pool(), history)
            .await
            .map_err(storage)?;
        let (rows, total) = store
            .diagnostic_scan_in_transaction(&mut tx, filter)
            .await?;
        tx.commit().await.map_err(storage)?;
        let scoped = rows
            .into_iter()
            .map(|meta| ScopedInstance {
                subject: Subject {
                    shard: shard.into(),
                    history,
                    revision: self.map.revision,
                    id: meta.id,
                },
                meta,
            })
            .collect();
        Ok((scoped, total))
    }

    fn home(&self, subject: &Subject) -> Result<&PgFlowStore, FlowError> {
        if self.histories.get(&subject.shard) != Some(&subject.history)
            || self.map.revision != subject.revision
        {
            return Err(invalid());
        }
        self.stores.get(&subject.shard).ok_or_else(invalid)
    }

    /// Newest first. Pass the last returned cursor to continue the page.
    pub async fn history_page(
        &self,
        instance: &ScopedInstance,
        after: Option<&HistoryCursor>,
        limit: usize,
    ) -> Result<Vec<(HistoryCursor, HistoryEntry)>, FlowError> {
        let subject = &instance.subject;
        if after.is_some_and(|c| c.subject != *subject) || limit == 0 {
            return Err(invalid());
        }
        let store = self.home(subject)?;
        let mut tx = reads::primary_snapshot(store.pool(), subject.history)
            .await
            .map_err(storage)?;
        let rows =
            crate::control::history_page(&mut *tx, subject.id, after.map(|c| c.before), limit)
                .await?;
        tx.commit().await.map_err(storage)?;
        Ok(rows
            .into_iter()
            .map(|(before, entry)| {
                (
                    HistoryCursor {
                        subject: subject.clone(),
                        before,
                    },
                    entry,
                )
            })
            .collect())
    }

    /// Apply an idempotent operator decision only to its selected instance.
    /// Requires operator access to all owners on this shard.
    pub async fn operate(
        &self,
        instance: &ScopedInstance,
        action: OperatorAction,
        now: DateTime<Utc>,
    ) -> Result<OperationOutcome, FlowError> {
        let subject = &instance.subject;
        if action.instance_id != subject.id {
            return Err(invalid());
        }
        let store = self.home(subject)?;
        let mut tx = store.pool().begin().await.map_err(storage)?;
        reads::check_endpoint(&mut tx, subject.history, false)
            .await
            .map_err(storage)?;
        let shared: bool =
            sqlx::query_scalar("SELECT to_regclass('public.flow_transfer_gate') IS NOT NULL")
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
        let expected = self.map.entries(&subject.shard);
        if shared {
            // Shared transfers require an immutable routed correlation.
            let row: Option<(String, i64)> =
                sqlx::query_as("SELECT owner,generation FROM public.flow_lock_workflow_owner($1)")
                    .bind(subject.id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(storage)?;
            if !row.is_some_and(|(key, generation)| expected.get(&key) == Some(&generation)) {
                return Err(invalid());
            }
        } else {
            // Fixed placement has no general instance-to-owner mapping.
            let owners: Vec<(String, i64)> = sqlx::query_as(
                "SELECT owner,generation FROM public.flow_lock_owners() ORDER BY owner COLLATE \"C\"",
            )
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
            if owners.into_iter().ne(expected) {
                return Err(invalid());
            }
        }
        let outcome = store.operate_in_transaction(&mut tx, action, now).await?;
        tx.commit().await.map_err(storage)?;
        Ok(outcome)
    }
}
