//! Materializes a set of documents: prepares them side by side, then commits their graphs and
//! the rows of their jobs together. A document that cannot go along goes alone or waits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::git::GitNode;
use aruna_core::metadata::{MetadataEffect, MetadataError};
use aruna_core::operation::{Operation, boxed_suboperation};
use tracing::warn;
use ulid::Ulid;

use super::due_scan::ScannedJobs;
use super::job_apply::StagedJob;
use super::{
    CommitFinishOperation, CommitOutcome, FinishedMaterializationJob, JobGroupOperation, JobMode,
    MaterializationGroupOutcome, MaterializationTurn, MetadataMaterializationError, elapsed,
    finished_document_id,
};
use crate::metadata::checkpoint::{CheckpointError, CheckpointOperation};
use crate::metadata::deletion_guard::metadata_call;

/// What a set did.
#[derive(Debug, Default, PartialEq)]
pub(super) struct SetOutcome {
    pub(super) processed: usize,
    pub(super) craqle_elapsed: Duration,
    pub(super) finish_elapsed: Duration,
    /// The further due jobs of documents that went on.
    pub(super) rest: Vec<ScannedJobs>,
    /// Documents with a due job that this set could not go on with.
    pub(super) stuck: Vec<Ulid>,
    /// Whether a commit wrote changes for the link drain, or may have done so.
    pub(super) marked: bool,
    pub(super) error: Option<MetadataMaterializationError>,
}

/// Jobs that one commit finishes, some of them with the graphs it stages.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct SetPart {
    pub(super) finished: Vec<FinishedMaterializationJob>,
    pub(super) staged: Vec<StagedJob>,
}

impl SetPart {
    fn documents(&self) -> impl Iterator<Item = Ulid> {
        let staged = self.staged.iter().map(|job| job.job.document_id);
        self.finished.iter().map(finished_document_id).chain(staged)
    }

    /// Takes out the staged jobs of `documents`.
    fn split_off(&mut self, documents: &[Ulid]) -> Vec<StagedJob> {
        let taken = |job: &mut StagedJob| documents.contains(&job.job.document_id);
        self.staged.extract_if(.., taken).collect()
    }
}

/// Runs the due jobs of a few documents, each at most up to the first one whose graph the set
/// stages. No other set may hold one of the documents meanwhile.
#[derive(Debug, PartialEq)]
pub(super) struct JobSetOperation {
    node: GitNode,
    pub(super) mode: JobMode,
    /// The graph calls that run at once while the documents are prepared.
    limit: usize,
    documents: Vec<ScannedJobs>,
    /// The due jobs of each document behind the one that runs.
    rest: BTreeMap<Ulid, ScannedJobs>,
    parts: Vec<SetPart>,
    pub(super) committing: Arc<SetPart>,
    /// Jobs whose graph is not staged; they change it on their own.
    alone: Vec<ScannedJobs>,
    checkpoints: VecDeque<CheckpointOperation>,
    creates: BuiltCreates,
    now_ms: u64,
    commit_ms: u64,
    outcome: SetOutcome,
    stage: SetStage,
}

/// The creates of this node whose graphs the set stored. Each set tells them, as a run of many
/// sets would leave new creates waiting for its end.
#[derive(Debug, Default, PartialEq)]
struct BuiltCreates {
    count: u64,
    newest_ms: u64,
    /// How long the newest one had waited for its graph.
    lag_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum SetStage {
    Prepare,
    Commit,
    /// Caches the rows a commit opened to more readers.
    Cache,
    Checkpoint,
}

type SetTurn = MaterializationTurn<SetOutcome>;

impl Operation for JobSetOperation {
    type Output = SetOutcome;
    type Error = MetadataMaterializationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> SetTurn {
        self.prepare()
    }

    fn next(&mut self, result: IoResult) -> SetTurn {
        match self.stage {
            SetStage::Prepare => {
                let part = self.prepared(result);
                self.parts.push(part);
                self.commit()
            }
            SetStage::Commit => self.committed(result),
            // A cache that missed the rows refills from storage.
            SetStage::Cache => self.commit(),
            SetStage::Checkpoint => {
                // The next materialization of this document checks the window again.
                match result.child::<(), CheckpointError>() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => warn!(%error, "Metadata checkpoint failed"),
                    Err(error) => warn!(%error, "Metadata checkpoint failed"),
                }
                self.checkpoint()
            }
        }
    }
}

impl JobSetOperation {
    pub(super) fn new(
        documents: Vec<ScannedJobs>,
        node: GitNode,
        (mode, limit): (JobMode, usize),
    ) -> Self {
        Self {
            node,
            mode,
            limit,
            documents,
            rest: BTreeMap::new(),
            parts: Vec::new(),
            committing: Arc::default(),
            alone: Vec::new(),
            checkpoints: VecDeque::new(),
            creates: BuiltCreates::default(),
            now_ms: 0,
            commit_ms: 0,
            outcome: SetOutcome::default(),
            stage: SetStage::Prepare,
        }
    }

    fn prepare(&mut self) -> SetTurn {
        let members = (self.documents.iter())
            .map(|jobs| {
                let group = JobGroupOperation::new(jobs.clone(), self.node.clone());
                let group = group.with_mode(self.mode);
                Effect::SubOperation(boxed_suboperation(group, |result| {
                    Event::Child(ChildOutcome::new(result))
                }))
            })
            .collect();
        self.stage = SetStage::Prepare;
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members,
            limit: self.limit,
            form: GroupForm::Set,
        })))
    }

    /// Gathers what each document's jobs came to, in the order of the documents.
    fn prepared(&mut self, result: IoResult) -> SetPart {
        let mut part = SetPart::default();
        let mut results = match result {
            IoResult::Group(GroupEvent::Finished { results }) => results.into_iter(),
            _ => Vec::new().into_iter(),
        };
        for jobs in std::mem::take(&mut self.documents) {
            let outcome = match results.next() {
                Some(GroupResult::Done(event)) => match *event {
                    Event::Child(outcome) => outcome
                        .take::<MaterializationGroupOutcome, MetadataMaterializationError>()
                        .and_then(Result::ok),
                    _ => None,
                },
                _ => None,
            };
            let outcome = outcome.unwrap_or_else(|| MaterializationGroupOutcome {
                error: Some(MetadataMaterializationError::UnexpectedEvent(
                    "materialization group did not finish".to_string(),
                )),
                ..MaterializationGroupOutcome::default()
            });
            if outcome.finished.is_empty() && outcome.staged.is_none() {
                let document = jobs.first().map(|(_, job)| job.document_id);
                self.outcome.stuck.extend(document);
            }
            self.outcome.processed = self.outcome.processed.saturating_add(outcome.processed);
            self.outcome.craqle_elapsed =
                (self.outcome.craqle_elapsed).saturating_add(outcome.craqle_elapsed);
            if let Some(error) = outcome.error {
                self.outcome.error.get_or_insert(error);
            }
            if let Some((_, job)) = outcome.rest.first() {
                self.rest.insert(job.document_id, outcome.rest);
            }
            part.finished.extend(outcome.finished);
            part.staged.extend(outcome.staged);
        }
        part
    }

    /// Commits the next part, or goes on with what no commit waits for.
    fn commit(&mut self) -> SetTurn {
        while let Some(part) = self.parts.pop() {
            let Some(document) = part.documents().next() else {
                continue;
            };
            self.committing = Arc::new(part);
            self.commit_ms = self.now_ms;
            self.stage = SetStage::Commit;
            let part = self.committing.clone();
            let node = self.node.clone();
            let build = move || CommitFinishOperation::of_part(&part, node.clone());
            let commit = IoCall::retry_with(build, &document.to_bytes());
            return Ok(Next::Call(commit));
        }
        if !self.alone.is_empty() {
            self.documents = std::mem::take(&mut self.alone);
            self.mode.stages = false;
            return self.prepare();
        }
        self.checkpoint()
    }

    fn committed(&mut self, result: IoResult) -> SetTurn {
        self.outcome.finish_elapsed =
            (self.outcome.finish_elapsed).saturating_add(elapsed(self.commit_ms, self.now_ms));
        let mut part = Arc::unwrap_or_clone(std::mem::take(&mut self.committing));
        let committed = result.child::<CommitOutcome, MetadataMaterializationError>();
        let committed = committed.map_err(MetadataMaterializationError::from);
        match committed.and_then(|committed| committed) {
            Ok(CommitOutcome { opened, marked }) => {
                self.outcome.marked |= marked;
                self.count_creates(&part);
                let rest = part
                    .documents()
                    .filter_map(|document| self.rest.remove(&document));
                self.outcome.rest.extend(rest);
                let checkpoints = part
                    .staged
                    .iter()
                    .filter_map(|job| job.checkpoint(&self.node));
                self.checkpoints.extend(checkpoints);
                if opened.is_empty() {
                    return self.commit();
                }
                self.stage = SetStage::Cache;
                let generation = None;
                return Ok(Next::Call(metadata_call(MetadataEffect::CacheRecords {
                    records: opened,
                    generation,
                })));
            }
            // They changed meanwhile, so the next scan finds them again.
            Err(MetadataMaterializationError::DocumentsMoved(documents)) => {
                part.split_off(&documents);
                self.parts.push(part);
            }
            Err(MetadataMaterializationError::DocumentsAlone(documents)) => {
                let jobs = part.split_off(&documents).into_iter();
                self.alone
                    .extend(jobs.map(|job| vec![(job.job_key, job.job)]));
                self.parts.push(part);
            }
            Err(MetadataMaterializationError::SetRefused { graph_iri, error }) => {
                self.refused(part, graph_iri, error);
            }
            // Its jobs are still due, so the next scan finds them.
            Err(MetadataMaterializationError::Storage(StorageError::TransactionConflict)) => {}
            Err(error) => {
                self.outcome.marked = true;
                self.outcome.stuck.extend(part.documents());
                self.outcome.error.get_or_insert(error);
            }
        }
        self.commit()
    }

    fn count_creates(&mut self, part: &SetPart) {
        let finished = part.finished.iter().filter_map(|job| match job {
            FinishedMaterializationJob::Completed(job) => job.create_ms,
            _ => None,
        });
        let staged = part.staged.iter().filter_map(|job| job.create_ms);
        for create_ms in finished.chain(staged) {
            self.creates.count += 1;
            if create_ms >= self.creates.newest_ms {
                self.creates.newest_ms = create_ms;
                self.creates.lag_ms = self.now_ms.saturating_sub(create_ms);
            }
        }
    }

    /// Splits a part whose graphs were all dropped, until the one to blame fails alone. A store
    /// that is not there fails every job at once.
    fn refused(&mut self, mut part: SetPart, graph_iri: Option<String>, error: MetadataError) {
        let everybody = matches!(
            error,
            MetadataError::ChannelClosed | MetadataError::HandleMissing | MetadataError::Storage(_)
        );
        if everybody || part.staged.len() == 1 {
            let failed = part.staged.drain(..);
            let failed = failed.map(|job| job.failed(&error.clone().into(), self.now_ms));
            part.finished.extend(failed);
            self.parts.push(part);
            return;
        }
        let blamed = (part.staged.iter())
            .position(|job| graph_iri.as_deref() == Some(&job.event.record.graph_iri));
        let other = match blamed {
            Some(blamed) => vec![part.staged.remove(blamed)],
            None => part.staged.split_off(part.staged.len() / 2),
        };
        self.parts.push(SetPart {
            finished: Vec::new(),
            staged: other,
        });
        self.parts.push(part);
    }

    fn checkpoint(&mut self) -> SetTurn {
        let Some(checkpoint) = self.checkpoints.pop_front() else {
            let output = std::mem::take(&mut self.outcome);
            let BuiltCreates { count, lag_ms, .. } = self.creates;
            let built = MetadataEffect::CreatesBuilt { count, lag_ms };
            return Ok(match count {
                0 => Next::Done(output),
                _ => Next::Then {
                    output,
                    calls: vec![metadata_call(built)],
                },
            });
        };
        self.stage = SetStage::Checkpoint;
        Ok(Next::Call(IoCall::child(checkpoint)))
    }
}
