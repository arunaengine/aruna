//! Finishes one synced outbox sub-batch: refreshes what the synced documents feed, settles their
//! metadata follow-ups and deletes the records once nothing waits on them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentNetEvent, DocumentTarget};
use aruna_core::document_apply::ApplyError;
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::row_plan::PlanOperation;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::task::TaskKey;
use irokle::TopicId;
use tracing::warn;
use ulid::Ulid;

use crate::node::applied_drain::SettleAppliedOperation;
use crate::notifications::email::RefreshMailOperation;
use crate::notifications::watch::interest::RefreshInterestOperation;
use aruna_ops_data::s3::summary_refresh::{RefreshUsageError, RefreshUsageOperation};
use aruna_ops_identity::sync::outbox::batches::{DrainSyncOutcome, RowStamp};
use aruna_ops_identity::sync::outbox::cleanup::{DeleteUnchanged, lineage_call, lineages};

/// What finishing a sub-batch left, and the records it deleted, which the drain forgets as
/// published.
#[derive(Debug, Default, PartialEq)]
pub struct FinishedBatch {
    pub outcome: DrainSyncOutcome,
    pub deleted: Vec<Vec<u8>>,
    /// Positions of the records whose topic left, or may have left, the lineage they were
    /// published on: their publication is lost and later records wait for its replacement.
    pub lost: Vec<usize>,
}

/// Finishes one sub-batch from the answer its sync got. A failed sync, unsettled follow-ups or a
/// failed delete leave the records for a retry; a failed refresh is only logged.
#[derive(Debug, PartialEq)]
pub struct FinishBatchOperation {
    serving: Option<(NodeId, RealmId)>,
    generation: Ulid,
    record_keys: Vec<Vec<u8>>,
    guards: Vec<(TopicId, RowStamp)>,
    topics: Vec<TopicId>,
    attempted: usize,
    /// Whether the records stay for a retry, so the lineage check only finds the lost ones.
    retrying: bool,
    requested: Vec<DocumentTarget>,
    synced: Option<Event>,
    applied: Vec<DocumentTarget>,
    refresh: Vec<DocumentTarget>,
    finished: FinishedBatch,
    step: FinishStep,
    started_ms: u64,
    now_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum FinishStep {
    Usage,
    Interest,
    Mail,
    Settle,
    Lineage,
    Delete,
}

type FinishTurn = Result<Next<FinishedBatch>, IoError>;

/// A record key with the digest of the row as read, or none when its lineage moved.
type HeldRow = (Vec<u8>, Option<[u8; 32]>);

impl Operation for FinishBatchOperation {
    type Output = FinishedBatch;
    type Error = IoError;

    /// Each refresh reads its own rows, and an outbox row goes only as it was published.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> FinishTurn {
        let task_id = TaskKey::DrainSyncOutbox;
        let targets = match self.synced.take() {
            Some(Event::Net(NetEvent::DocumentSync(DocumentNetEvent::DocumentsReconciled {
                targets,
                failed,
                ..
            }))) => {
                // The other topics applied, so their follow-ups run before the records retry.
                if let Some(error) = failed {
                    warn!(task_id = ?task_id, %error, "A topic of a document sync batch failed");
                    self.finished.outcome.retry_needed = true;
                    self.retrying = true;
                }
                targets
            }
            Some(Event::Net(NetEvent::DocumentSync(DocumentNetEvent::Error { error, .. }))) => {
                warn!(task_id = ?task_id, error = %error, "Failed to sync document batch");
                return self.retry_lineages();
            }
            Some(Event::Net(NetEvent::Error(error))) => {
                warn!(task_id = ?task_id, error = ?error, "Failed to sync document batch");
                return self.retry_lineages();
            }
            other => {
                warn!(task_id = ?task_id, event = ?other, "Unexpected document sync batch result");
                return self.retry_lineages();
            }
        };
        self.refresh = targets.clone();
        self.refresh.append(&mut self.requested);
        self.applied = targets;
        match self.serving {
            Some((node_id, realm_id)) => {
                let (refresh, generation) = (&self.refresh, self.generation);
                let usage =
                    RefreshUsageOperation::new(node_id, Some(realm_id), refresh, generation);
                self.ask(FinishStep::Usage, usage)
            }
            None => self.mail(),
        }
    }

    fn next(&mut self, result: IoResult) -> FinishTurn {
        match self.step {
            FinishStep::Usage => {
                if let Err(error) = result.child::<(), RefreshUsageError>()? {
                    warn!(%error, "Realm usage refresh stopped after an outbox drain");
                }
                self.interest()
            }
            FinishStep::Interest => {
                if let Err(error) = result.child::<(), IoError>()? {
                    warn!(%error, "Watch interest refresh stopped after an outbox drain");
                }
                self.mail()
            }
            FinishStep::Mail => {
                if let Err(error) = result.child::<(), IoError>()? {
                    warn!(%error, "Mail settings refresh stopped after an outbox drain");
                }
                // Without a row to keep and an own follow-up nothing here waits for that drain,
                // which whoever receives documents arms for them.
                if self.record_keys.is_empty() && self.applied.is_empty() && !self.retrying {
                    return self.check_lineages();
                }
                // Each apply stored its metadata follow-up with it, and the applied drain owns it;
                // the records stay for a rerun while its leftover work has no armed timer.
                self.ask(FinishStep::Settle, SettleAppliedOperation::new())
            }
            FinishStep::Settle => {
                self.finished.outcome.project_elapsed = self.elapsed();
                let settled = result.child::<bool, IoError>()?.unwrap_or_else(|error| {
                    warn!(%error, "Queued follow-ups of a document sync were not settled");
                    false
                });
                if !settled {
                    let task_id = TaskKey::DrainSyncOutbox;
                    warn!(task_id = ?task_id, "Metadata follow-ups of an outbox drain wait");
                    return self.retry_lineages();
                }
                self.check_lineages()
            }
            FinishStep::Lineage => {
                let rows = self.held_rows(result)?;
                match self.retrying {
                    true => self.done(),
                    false => self.delete(rows),
                }
            }
            FinishStep::Delete => {
                let deleted = result.child::<Vec<Vec<u8>>, ApplyError>()?;
                self.deleted(deleted)
            }
        }
    }
}

impl FinishBatchOperation {
    /// Finishes the sub-batch of `record_keys` that asked for `requested` targets, from the event
    /// its sync answered. The usage refresh records under `generation`.
    pub fn new(
        serving: Option<(NodeId, RealmId)>,
        generation: Ulid,
        (record_keys, requested): (Vec<Vec<u8>>, Vec<DocumentTarget>),
        synced: Event,
        outcome: DrainSyncOutcome,
    ) -> Self {
        Self {
            serving,
            generation,
            record_keys,
            guards: Vec::new(),
            topics: Vec::new(),
            attempted: 0,
            retrying: false,
            requested,
            synced: Some(synced),
            applied: Vec::new(),
            refresh: Vec::new(),
            finished: FinishedBatch {
                outcome,
                deleted: Vec::new(),
                lost: Vec::new(),
            },
            step: FinishStep::Usage,
            started_ms: 0,
            now_ms: 0,
        }
    }

    /// Deletes each record only while its topic keeps the lineage and its row the content the
    /// stamp bound the publication to; `guards` follow the order of the record keys.
    pub fn guarded(mut self, guards: Vec<(TopicId, RowStamp)>) -> Self {
        self.guards = guards;
        self
    }

    fn ask<O>(&mut self, step: FinishStep, operation: O) -> FinishTurn
    where
        O: Operation + 'static,
        O::Output: PartialEq + 'static,
        O::Error: PartialEq + 'static,
    {
        self.step = step;
        self.started_ms = self.now_ms;
        Ok(Next::Call(IoCall::child(operation)))
    }

    /// The time since the current step started.
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.now_ms.saturating_sub(self.started_ms))
    }

    fn done(&mut self) -> FinishTurn {
        Ok(Next::Done(std::mem::take(&mut self.finished)))
    }

    fn retry(&mut self) -> FinishTurn {
        self.finished.outcome.retry_needed = true;
        self.done()
    }

    /// Keeps the records for a retry, after learning which of them left their lineage.
    fn retry_lineages(&mut self) -> FinishTurn {
        self.finished.outcome.retry_needed = true;
        self.retrying = true;
        self.check_lineages()
    }

    fn interest(&mut self) -> FinishTurn {
        match self.serving {
            Some((_, realm_id)) => {
                let refresh = RefreshInterestOperation::new(&self.refresh, realm_id);
                self.ask(FinishStep::Interest, refresh)
            }
            None => self.mail(),
        }
    }

    fn mail(&mut self) -> FinishTurn {
        let refresh = RefreshMailOperation::applied(&self.applied);
        self.ask(FinishStep::Mail, refresh)
    }

    /// Asks for the lineages of the guarded records' topics before any of them is deleted.
    fn check_lineages(&mut self) -> FinishTurn {
        let mut topics: Vec<TopicId> = self.guards.iter().map(|(topic, _)| *topic).collect();
        topics.sort();
        topics.dedup();
        let Some(call) = lineage_call(&topics) else {
            if self.retrying {
                return self.done();
            }
            let rows = self
                .record_keys
                .iter()
                .map(|key| (key.clone(), None))
                .collect();
            return self.delete(rows);
        };
        self.topics = topics;
        self.step = FinishStep::Lineage;
        self.started_ms = self.now_ms;
        Ok(Next::Call(call))
    }

    /// The rows whose publication still holds: a record whose topic moved to another lineage
    /// since is kept, as is a row replaced since the drain read it.
    fn held_rows(&mut self, result: IoResult) -> Result<Vec<HeldRow>, IoError> {
        let current = lineages(&self.topics, result)?;
        let mut rows = Vec::with_capacity(self.record_keys.len());
        for (index, key) in self.record_keys.iter().enumerate() {
            let Some((topic, stamp)) = self.guards.get(index) else {
                rows.push((key.clone(), None));
                continue;
            };
            // Only a known lineage that still matches lets the record go; an unknown one waits.
            let now = current.get(topic).copied().flatten();
            if now.is_some() && now == stamp.lineage {
                rows.push((key.clone(), stamp.digest));
                continue;
            }
            self.finished.outcome.retry_needed = true;
            self.finished.lost.push(index);
        }
        Ok(rows)
    }

    fn delete(&mut self, rows: Vec<(Vec<u8>, Option<[u8; 32]>)>) -> FinishTurn {
        self.attempted = rows.len();
        if self.record_keys.is_empty() {
            return self.deleted(Ok(Vec::new()));
        }
        let delete = PlanOperation::new(DeleteUnchanged { rows });
        self.ask(FinishStep::Delete, delete)
    }

    /// Takes in the deleted records, and tells the dashboards when a deleted record changes them.
    /// A record the delete left because its row changed waits for the next drain.
    fn deleted(&mut self, result: Result<Vec<Vec<u8>>, ApplyError>) -> FinishTurn {
        self.finished.outcome.delete_elapsed = self.elapsed();
        let deleted = match result {
            Ok(deleted) => deleted,
            Err(error) => {
                let task_id = TaskKey::DrainSyncOutbox;
                warn!(
                    task_id = ?task_id,
                    error = %error,
                    "Failed to delete document sync outbox records"
                );
                return self.retry();
            }
        };
        if deleted.len() < self.attempted {
            self.finished.outcome.retry_needed = true;
        }
        self.finished.outcome.deleted += deleted.len();
        self.finished.deleted = deleted;
        if !self.refresh.iter().any(DocumentTarget::changes_dashboard) {
            return self.done();
        }
        let changed = IoCall::Effect(Box::new(Effect::Net(NetEffect::DashboardChanged)));
        Ok(Next::Then {
            output: std::mem::take(&mut self.finished),
            calls: vec![changed],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::events::{GroupEvent, GroupResult, ShardNetEvent};

    fn reconciled(targets: Vec<DocumentTarget>) -> Event {
        let reconciled = DocumentNetEvent::DocumentsReconciled {
            applied: targets.len(),
            targets,
            metadata_create_events: Vec::new(),
            metadata_graph_tombstones: Vec::new(),
            failed: None,
        };
        Event::Net(NetEvent::DocumentSync(reconciled))
    }

    fn finish(synced: Event) -> FinishBatchOperation {
        let keys = vec![b"record".to_vec()];
        let generation = Ulid::from_parts(1, 1);
        let outcome = DrainSyncOutcome::default();
        FinishBatchOperation::new(None, generation, (keys, Vec::new()), synced, outcome)
    }

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    // A failed sync keeps the records for a retry without refreshing anything.
    #[test]
    fn failed_sync_retries() {
        let error = DocumentNetEvent::Error {
            target: None,
            error: "broken".to_string(),
        };
        let mut run = finish(Event::Net(NetEvent::DocumentSync(error)));
        let Ok(Next::Done(finished)) = run.first() else {
            panic!("a failed sync finishes at once");
        };
        assert!(finished.outcome.retry_needed && finished.deleted.is_empty());
    }

    // One failed topic keeps the records, but only after the follow-ups of the applied ones.
    #[test]
    fn partial_sync_retries() {
        let mut synced = reconciled(Vec::new());
        if let Event::Net(NetEvent::DocumentSync(DocumentNetEvent::DocumentsReconciled {
            failed,
            ..
        })) = &mut synced
        {
            *failed = Some("broken".to_string());
        }
        let mut run = finish(synced);
        assert!(matches!(run.first(), Ok(Next::Call(IoCall::Child(_)))));
        run.next(child::<(), IoError>(Ok(()))).unwrap();
        let Ok(Next::Done(finished)) = run.next(child::<bool, IoError>(Ok(true))) else {
            panic!("a failed topic ends the batch without a delete");
        };
        assert!(finished.outcome.retry_needed && finished.deleted.is_empty());
    }

    // Unsettled follow-ups keep the records; settled ones let the records go.
    #[test]
    fn settled_records_deleted() {
        let mut run = finish(reconciled(Vec::new()));
        assert!(matches!(run.first(), Ok(Next::Call(IoCall::Child(_)))));
        let mailed = run.next(child::<(), IoError>(Ok(())));
        assert!(matches!(mailed, Ok(Next::Call(IoCall::Child(_)))));
        let Ok(Next::Done(waiting)) = run.next(child::<bool, IoError>(Ok(false))) else {
            panic!("unsettled follow-ups finish the batch");
        };
        assert!(waiting.outcome.retry_needed && waiting.deleted.is_empty());

        let mut run = finish(reconciled(Vec::new()));
        run.first().unwrap();
        run.next(child::<(), IoError>(Ok(()))).unwrap();
        run.next(child::<bool, IoError>(Ok(true))).unwrap();
        let deleted = child::<Vec<Vec<u8>>, ApplyError>(Ok(vec![b"record".to_vec()]));
        let Ok(Next::Done(finished)) = run.next(deleted) else {
            panic!("a deleted batch finishes");
        };
        assert_eq!(finished.deleted, vec![b"record".to_vec()]);
        assert!(!finished.outcome.retry_needed);
        assert_eq!(finished.outcome.deleted, 1);
    }

    // The drain of applied documents is asked for as soon as a row is left, something was applied or
    // a topic failed. Otherwise the batch ends after its refreshes and still tells the dashboards.
    #[test]
    fn settles_only_own() {
        let requested = || DocumentTarget::MetadataGraphLifecycle {
            graph_iri: "urn:aruna:graph".to_string(),
        };
        let mailed = |keys: Vec<Vec<u8>>, synced: Event| {
            let (generation, outcome) = (Ulid::from_parts(1, 1), DrainSyncOutcome::default());
            let batch = (keys, vec![requested()]);
            let mut run = FinishBatchOperation::new(None, generation, batch, synced, outcome);
            let mail = run.first();
            assert!(matches!(mail, Ok(Next::Call(IoCall::Child(_)))));
            let turn = run.next(child::<(), IoError>(Ok(())));
            (run.step, turn)
        };
        let (_, turn) = mailed(Vec::new(), reconciled(Vec::new()));
        let Ok(Next::Then { output, calls }) = turn else {
            panic!("a batch without rows ends after its refreshes: {turn:?}");
        };
        assert!(output == FinishedBatch::default() && calls.len() == 1);

        let mut failed = reconciled(Vec::new());
        if let Event::Net(NetEvent::DocumentSync(DocumentNetEvent::DocumentsReconciled {
            failed,
            ..
        })) = &mut failed
        {
            *failed = Some("broken".to_string());
        }
        for (keys, synced) in [
            (vec![b"record".to_vec()], reconciled(Vec::new())),
            (Vec::new(), reconciled(vec![requested()])),
            (Vec::new(), failed),
        ] {
            let (step, turn) = mailed(keys, synced);
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
            assert_eq!(step, FinishStep::Settle);
        }
    }

    // A failed sync of a record whose topic moved to another lineage reports it lost, so its
    // successors do not take the same-topic exception.
    #[test]
    fn failed_moved_lost() {
        let error = DocumentNetEvent::Error {
            target: None,
            error: "broken".to_string(),
        };
        let stamp = RowStamp {
            lineage: Some([1; 32]),
            digest: None,
            settled: false,
        };
        let synced = Event::Net(NetEvent::DocumentSync(error));
        let mut run = finish(synced).guarded(vec![(TopicId::hash(b"topic"), stamp)]);
        assert!(matches!(run.first(), Ok(Next::Call(IoCall::Group(_)))));
        let root = Event::Net(NetEvent::Shard(Box::new(ShardNetEvent::Root(Ok([2; 32])))));
        let results = vec![GroupResult::Done(Box::new(root))];
        let Ok(Next::Done(finished)) = run.next(IoResult::Group(GroupEvent::Finished { results }))
        else {
            panic!("a failed sync finishes after its lineage check");
        };
        assert!(finished.outcome.retry_needed && finished.deleted.is_empty());
        assert_eq!(finished.lost, vec![0]);
    }

    // A record whose topic moved to another lineage since its publication is not deleted: the
    // synced chain may lack it, so it waits for the next drain to publish it again.
    #[test]
    fn moved_lineage_kept() {
        let topic = TopicId::hash(b"topic");
        let stamp = RowStamp {
            lineage: Some([1; 32]),
            digest: None,
            settled: false,
        };
        let mut run = finish(reconciled(Vec::new())).guarded(vec![(topic, stamp)]);
        run.first().unwrap();
        run.next(child::<(), IoError>(Ok(()))).unwrap();
        let lineage = run.next(child::<bool, IoError>(Ok(true)));
        assert!(matches!(lineage, Ok(Next::Call(IoCall::Group(_)))));
        let root = Event::Net(NetEvent::Shard(Box::new(ShardNetEvent::Root(Ok([2; 32])))));
        let results = vec![GroupResult::Done(Box::new(root))];
        let delete = run.next(IoResult::Group(GroupEvent::Finished { results }));
        assert!(matches!(delete, Ok(Next::Call(IoCall::Child(_)))));
        let none = child::<Vec<Vec<u8>>, ApplyError>(Ok(Vec::new()));
        let Ok(Next::Done(finished)) = run.next(none) else {
            panic!("the batch finishes");
        };
        assert!(finished.deleted.is_empty() && finished.outcome.retry_needed);
        assert_eq!(finished.lost, vec![0]);
    }

    // A record whose topic lineage cannot be learned now is not deleted either, also when its
    // publication had none: only a known matching lineage lets it go.
    #[test]
    fn unknown_lineage_kept() {
        let topic = TopicId::hash(b"topic");
        let mut run = finish(reconciled(Vec::new())).guarded(vec![(topic, RowStamp::default())]);
        run.first().unwrap();
        run.next(child::<(), IoError>(Ok(()))).unwrap();
        run.next(child::<bool, IoError>(Ok(true))).unwrap();
        let failed = Event::Net(NetEvent::Shard(Box::new(ShardNetEvent::Root(Err(
            "no genesis".to_string(),
        )))));
        let results = vec![GroupResult::Done(Box::new(failed))];
        let delete = run.next(IoResult::Group(GroupEvent::Finished { results }));
        assert!(matches!(delete, Ok(Next::Call(IoCall::Child(_)))));
        let none = child::<Vec<Vec<u8>>, ApplyError>(Ok(Vec::new()));
        let Ok(Next::Done(finished)) = run.next(none) else {
            panic!("the batch finishes");
        };
        assert!(finished.deleted.is_empty() && finished.outcome.retry_needed);
    }
}
