//! Queues and drains prune jobs that remove deleted metadata graphs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::Event;
use aruna_core::keyspaces::{
    DATA_LINK_KEYSPACE, DOCUMENT_IRI_KEYSPACE, DOCUMENT_LINK_KEYSPACE, IRI_INDEX_KEYSPACE,
};
use aruna_core::metadata::{
    GraphLifecycleRecord, GraphLifecycleStatus, GraphPruneRecord, MetadataEffect, MetadataError,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::repository::link::{link_change_entry, schedule_drain};
use aruna_core::repository::remote::NodeScope;
use aruna_core::rows::{
    PrefixPages, SettleRowsOperation, SettledRow, outside_answer, outside_call,
};
use aruna_core::storage_entries::graph_prune_entry;
use aruna_core::structs::storage::data::link::document_key;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::task::TaskEvent;
use aruna_core::types::{Key, KeySpace};
use thiserror::Error;
use tracing::{info, warn};
use ulid::Ulid;

use super::iri_index::{LIST_PAGE, listed_postings};
use super::prune_jobs::{DuePrune, DuePruneOperation, settled_prune};
use crate::metadata::deletion_guard::{PruneGraphOperation, metadata_call};
use crate::metadata::graph_deleted::{GraphDeletedError, GraphDeletedOperation};
use crate::metadata::repository::schedule_prune_drain;
use aruna_ops_identity::queue_backoff::due_after;

const PRUNE_BATCH_SIZE: usize = 128;
/// Index rows deleted per call.
const INDEX_BATCH_SIZE: usize = 128;
/// Data link rows deleted per call.
const LINK_BATCH_SIZE: usize = 256;
/// Document rows read per page.
const ROW_PAGE: usize = 256;

pub const GRAPH_POLL_AFTER: Duration = Duration::from_secs(5);
pub const GRAPH_RETRY_AFTER: Duration = Duration::from_secs(1);

/// One graph's prune records, by key.
type PruneGroup = (String, Vec<(Vec<u8>, GraphPruneRecord)>);

type BatchTurn = Result<Next<GraphDrainResult>, MetadataGraphError>;

#[derive(Debug, PartialEq)]
pub struct GraphDrainResult {
    pub processed: usize,
    pub has_more_due: bool,
    pub next_due_after: Option<Duration>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct TombstoneProcessingResult {
    pub enqueued: usize,
    pub pruned: usize,
}

#[derive(Debug, Error, PartialEq)]
pub enum MetadataGraphError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("{0}")]
    Conversion(String),
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    #[error("unexpected event while processing metadata graph prune queue: {0}")]
    UnexpectedEvent(String),
}

impl From<ConversionError> for MetadataGraphError {
    fn from(error: ConversionError) -> Self {
        Self::Conversion(error.to_string())
    }
}

// The runner's conflict keeps its storage error, as before the runner owned the transaction.
impl From<IoError> for MetadataGraphError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::Storage(error),
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            other => Self::UnexpectedEvent(other.to_string()),
        }
    }
}

/// Prunes the IRI index and data link rows of deleted documents, read through each document's
/// own rows, so a deletion prunes its postings without touching any other document.
#[derive(Debug, PartialEq)]
pub struct DeletedIndexOperation {
    documents: Vec<Ulid>,
    stage: IndexStage,
    position: usize,
    pages: Option<PrefixPages>,
    deletes: VecDeque<Vec<(KeySpace, Key)>>,
    iri: Vec<(KeySpace, Key)>,
    links: Vec<(KeySpace, Key)>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum IndexStage {
    Iri,
    Links,
    Delete,
}

impl Operation for DeletedIndexOperation {
    type Output = ();
    type Error = MetadataError;

    /// A deleted document never comes back, so nothing writes its rows again.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<()>, MetadataError> {
        self.scan()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, MetadataError> {
        match self.stage {
            IndexStage::Delete => {
                result.done()?;
                self.delete_next()
            }
            _ => self.page_read(result),
        }
    }
}

impl DeletedIndexOperation {
    pub fn new(documents: impl IntoIterator<Item = Ulid>) -> Self {
        Self {
            documents: documents.into_iter().collect(),
            stage: IndexStage::Iri,
            position: 0,
            pages: None,
            deletes: VecDeque::new(),
            iri: Vec::new(),
            links: Vec::new(),
        }
    }

    /// The rows a document's pages read, and how many at once.
    fn space(&self) -> (&'static str, usize) {
        match self.stage {
            IndexStage::Iri => (DOCUMENT_IRI_KEYSPACE, LIST_PAGE),
            _ => (DOCUMENT_LINK_KEYSPACE, ROW_PAGE),
        }
    }

    /// The next page of the current document's rows, the next document, or the deletes.
    fn scan(&mut self) -> Result<Next<()>, MetadataError> {
        loop {
            if let Some(pages) = self.pages.as_ref()
                && !pages.done()
            {
                return Ok(Next::Call(pages.call()));
            }
            if self.pages.take().is_some() {
                self.position += 1;
            }
            if let Some(document_id) = self.documents.get(self.position) {
                let prefix = Key::from(document_id.to_bytes().to_vec());
                let (space, limit) = self.space();
                self.pages = Some(PrefixPages::new(space, prefix, limit));
                continue;
            }
            match self.stage {
                IndexStage::Iri => {
                    self.stage = IndexStage::Links;
                    self.position = 0;
                }
                _ => return self.delete_next(),
            }
        }
    }

    fn page_read(&mut self, result: IoResult) -> Result<Next<()>, MetadataError> {
        let document_id = self.documents[self.position];
        let pages = self.pages.as_mut().ok_or(MetadataError::InvalidEffect)?;
        for (key, value) in pages.take(result)? {
            if self.stage == IndexStage::Iri {
                // The list goes after its postings, so a stop in between forgets none.
                let postings = listed_postings(document_id, &value);
                (self.iri).extend(postings.map(|key| (IRI_INDEX_KEYSPACE, Key::from(key))));
                self.iri.push((DOCUMENT_IRI_KEYSPACE, key));
                continue;
            }
            let Some(posting) = key.get(16..).map(<[u8]>::to_vec) else {
                continue;
            };
            let row = Key::from(document_key(document_id, &posting));
            self.links.push((DOCUMENT_LINK_KEYSPACE, row));
            self.links.push((DATA_LINK_KEYSPACE, Key::from(posting)));
        }
        self.scan()
    }

    fn delete_next(&mut self) -> Result<Next<()>, MetadataError> {
        if self.stage != IndexStage::Delete {
            self.stage = IndexStage::Delete;
            for chunk in std::mem::take(&mut self.iri).chunks(INDEX_BATCH_SIZE) {
                self.deletes.push_back(chunk.to_vec());
            }
            for chunk in std::mem::take(&mut self.links).chunks(LINK_BATCH_SIZE) {
                self.deletes.push_back(chunk.to_vec());
            }
        }
        match self.deletes.pop_front() {
            Some(chunk) => Ok(Next::Call(IoCall::Delete(chunk))),
            None => Ok(Next::Done(())),
        }
    }
}

/// Queues the prune job of one graph and wakes the prune drain; the stored job covers a failed
/// wake.
#[derive(Debug, PartialEq)]
pub struct EnqueuePruneOperation {
    graph_iri: String,
    now_ms: u64,
    written: bool,
}

impl Operation for EnqueuePruneOperation {
    type Output = ();
    type Error = MetadataGraphError;

    /// Every prune job of a graph asks for the same.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        if !self.written {
            self.now_ms = now_ms;
        }
    }

    fn first(&mut self) -> Result<Next<()>, MetadataGraphError> {
        let job = GraphPruneRecord::new(self.graph_iri.clone(), self.now_ms);
        Ok(Next::Call(IoCall::Write(vec![graph_prune_entry(&job)?])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, MetadataGraphError> {
        if !self.written {
            result.done()?;
            self.written = true;
            return Ok(Next::Call(IoCall::Effect(Box::new(schedule_prune_drain()))));
        }
        if let Ok(Event::Task(aruna_core::task::TaskEvent::Error { message, .. })) = result.event()
        {
            warn!(%message, graph_iri = %self.graph_iri, "Failed to wake the metadata graph prune drain");
        }
        Ok(Next::Done(()))
    }
}

impl EnqueuePruneOperation {
    pub fn new(graph_iri: &str) -> Self {
        Self {
            graph_iri: graph_iri.to_string(),
            now_ms: 0,
            written: false,
        }
    }
}

/// Queues and runs the prunes for graphs a sync deleted: each row leaves the cache, its prune job
/// is queued and a local copy removed; index rows go last. A failed prune is logged, as its job
/// retries it; an unqueued job or kept index rows fail the run after the other graphs.
#[derive(Debug, PartialEq)]
pub struct TombstonesOperation {
    tombstones: VecDeque<GraphLifecycleRecord>,
    current: Option<GraphLifecycleRecord>,
    deleted_documents: BTreeSet<Ulid>,
    stage: TombstoneStage,
    result: TombstoneProcessingResult,
    /// The first failure without a durable retry, reported when the run ends.
    failure: Option<MetadataGraphError>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum TombstoneStage {
    Uncache,
    Enqueue,
    Prune,
    Index,
}

impl Operation for TombstonesOperation {
    type Output = TombstoneProcessingResult;
    type Error = MetadataGraphError;

    /// A deleted graph never comes back, so its leftovers go whatever they hold by now.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<TombstoneProcessingResult>, MetadataGraphError> {
        self.next_tombstone()
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<TombstoneProcessingResult>, MetadataGraphError> {
        let graph_iri = self.graph_iri();
        match self.stage {
            TombstoneStage::Uncache => {
                // A node without the cache has nothing to drop.
                let _ = result.event();
                // A hidden graph keeps its copy and its postings.
                if !(self.current.as_ref()).is_some_and(GraphLifecycleRecord::is_final) {
                    return self.next_tombstone();
                }
                self.stage = TombstoneStage::Enqueue;
                Ok(Next::Call(IoCall::child(EnqueuePruneOperation::new(
                    &graph_iri,
                ))))
            }
            TombstoneStage::Enqueue => {
                if let Err(error) = result.child::<(), MetadataGraphError>()? {
                    warn!(%graph_iri, error = ?error, "Failed to enqueue metadata graph prune job");
                    self.failure.get_or_insert(error);
                    return self.next_tombstone();
                }
                self.result.enqueued = self.result.enqueued.saturating_add(1);
                self.stage = TombstoneStage::Prune;
                Ok(Next::Call(IoCall::child(PruneGraphOperation::new(
                    graph_iri,
                ))))
            }
            TombstoneStage::Prune => {
                match result.child::<bool, MetadataError>()? {
                    Ok(true) => self.result.pruned = self.result.pruned.saturating_add(1),
                    Ok(false) | Err(MetadataError::HandleMissing) => {}
                    Err(error) => {
                        warn!(%graph_iri, error = ?error, "Failed to prune deleted metadata graph");
                    }
                }
                self.next_tombstone()
            }
            TombstoneStage::Index => {
                if let Err(error) = result.child::<(), MetadataError>()? {
                    warn!(error = ?error, "Failed to prune IRI index rows for deleted documents");
                    self.failure.get_or_insert(error.into());
                }
                match self.failure.take() {
                    Some(error) => Err(error),
                    None => Ok(Next::Done(std::mem::take(&mut self.result))),
                }
            }
        }
    }
}

impl TombstonesOperation {
    pub fn new(tombstones: impl IntoIterator<Item = GraphLifecycleRecord>) -> Self {
        let mut seen = BTreeSet::new();
        let tombstones = tombstones
            .into_iter()
            .filter(|tombstone| tombstone.is_deleted() && seen.insert(tombstone.graph_iri.clone()))
            .collect();
        Self {
            tombstones,
            current: None,
            deleted_documents: BTreeSet::new(),
            stage: TombstoneStage::Uncache,
            result: TombstoneProcessingResult::default(),
            failure: None,
        }
    }

    fn next_tombstone(&mut self) -> Result<Next<TombstoneProcessingResult>, MetadataGraphError> {
        let Some(tombstone) = self.tombstones.pop_front() else {
            self.current = None;
            self.stage = TombstoneStage::Index;
            let documents = std::mem::take(&mut self.deleted_documents);
            return Ok(Next::Call(IoCall::child(DeletedIndexOperation::new(
                documents,
            ))));
        };
        if tombstone.is_final() {
            self.deleted_documents.insert(tombstone.document_id);
        }
        let uncache = MetadataEffect::UncacheRecord {
            document_id: tombstone.document_id,
        };
        self.current = Some(tombstone);
        self.stage = TombstoneStage::Uncache;
        Ok(Next::Call(metadata_call(uncache)))
    }

    fn graph_iri(&self) -> String {
        self.current
            .as_ref()
            .map(|tombstone| tombstone.graph_iri.clone())
            .unwrap_or_default()
    }
}

/// One drain pass of the prune queue: every due graph whose lifecycle is deleted loses its local
/// copy and queues its repository link checks; a failure reschedules the graph's job.
#[derive(Debug, PartialEq)]
pub struct PruneBatchOperation {
    scope: NodeScope,
    now_ms: u64,
    stage: BatchStage,
    groups: VecDeque<PruneGroup>,
    current: Option<PruneGroup>,
    completed: Vec<SettledRow>,
    processed: usize,
    jobs: usize,
    has_more_due: bool,
    next_due_ms: Option<u64>,
}

#[derive(Debug, PartialEq)]
enum BatchStage {
    Due,
    /// Whether the current group's graph is deleted.
    Lifecycle,
    Prune,
    Links,
    Armed,
    Reschedule,
    Finish,
}

impl Operation for PruneBatchOperation {
    type Output = GraphDrainResult;
    type Error = MetadataGraphError;

    /// Only a new queue entry is written here; the job rows settle as they were read.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        if self.stage == BatchStage::Due {
            self.now_ms = now_ms;
        }
    }

    fn first(&mut self) -> BatchTurn {
        Ok(Next::Call(IoCall::child(DuePruneOperation::new(
            self.now_ms,
            PRUNE_BATCH_SIZE,
        ))))
    }

    fn next(&mut self, result: IoResult) -> BatchTurn {
        match self.stage {
            BatchStage::Due => self.due_read(result),
            BatchStage::Lifecycle => {
                let status = result
                    .child::<Option<GraphLifecycleStatus>, GraphDeletedError>()?
                    .map_err(GraphDeletedError::into_error::<MetadataGraphError>)?;
                if status != Some(GraphLifecycleStatus::Deleted) {
                    return self.complete();
                }
                self.processed = self.processed.saturating_add(1);
                self.stage = BatchStage::Prune;
                Ok(Next::Call(IoCall::child(PruneGraphOperation::new(
                    self.graph_iri(),
                ))))
            }
            BatchStage::Prune => match result.child::<bool, MetadataError>()? {
                // A retry after a failed link queueing finds the graph already pruned, so it
                // queues again.
                Ok(_) => self.links(),
                Err(MetadataError::HandleMissing) => {
                    self.reschedule("metadata handle missing".to_string())
                }
                Err(error) => self.reschedule(error.to_string()),
            },
            BatchStage::Links => match outside_answer(result).and_then(IoResult::done) {
                Ok(()) if self.scope.has_tasks => {
                    self.stage = BatchStage::Armed;
                    Ok(Next::Call(IoCall::from(schedule_drain(Duration::ZERO))))
                }
                Ok(()) => self.complete(),
                Err(error) => {
                    self.reschedule(format!("queueing the repository links failed: {error}"))
                }
            },
            BatchStage::Armed => {
                match result.event() {
                    Ok(Event::Task(TaskEvent::Error { message, .. })) => {
                        warn!(%message, "Failed to arm the repository link queue")
                    }
                    Ok(_) => {}
                    Err(error) => warn!(%error, "Failed to arm the repository link queue"),
                }
                self.complete()
            }
            BatchStage::Reschedule => {
                result.child::<(), IoError>()??;
                self.next_group()
            }
            BatchStage::Finish => {
                result.child::<(), IoError>()??;
                Ok(self.result())
            }
        }
    }
}

impl PruneBatchOperation {
    pub fn new(scope: NodeScope) -> Self {
        Self {
            scope,
            now_ms: 0,
            stage: BatchStage::Due,
            groups: VecDeque::new(),
            current: None,
            completed: Vec::new(),
            processed: 0,
            jobs: 0,
            has_more_due: false,
            next_due_ms: None,
        }
    }

    fn due_read(&mut self, result: IoResult) -> BatchTurn {
        let DuePrune {
            jobs,
            has_more_due,
            next_due_ms,
        } = result.child::<DuePrune, IoError>()??;
        self.jobs = jobs.len();
        self.has_more_due = has_more_due;
        self.next_due_ms = next_due_ms;
        let mut groups: BTreeMap<String, Vec<(Vec<u8>, GraphPruneRecord)>> = BTreeMap::new();
        for (key, job) in jobs {
            groups
                .entry(job.graph_iri.clone())
                .or_default()
                .push((key, job));
        }
        self.groups = groups.into_iter().collect();
        self.next_group()
    }

    fn next_group(&mut self) -> BatchTurn {
        let Some((graph_iri, jobs)) = self.groups.pop_front() else {
            return self.finish();
        };
        self.current = Some((graph_iri.clone(), jobs));
        self.stage = BatchStage::Lifecycle;
        Ok(Next::Call(IoCall::child(GraphDeletedOperation::new(
            &graph_iri,
        ))))
    }

    /// How the current graph's jobs settle: gone, or at their next attempt after `error`.
    fn settled(&self, error: Option<&str>) -> Result<Vec<SettledRow>, ConversionError> {
        (self.current.iter())
            .flat_map(|(_, jobs)| jobs)
            .map(|(key, job)| settled_prune(key, job, error, self.now_ms))
            .collect()
    }

    fn graph_iri(&self) -> String {
        self.current
            .as_ref()
            .map(|(graph, _)| graph.clone())
            .unwrap_or_default()
    }

    fn complete(&mut self) -> BatchTurn {
        self.completed.extend(self.settled(None)?);
        self.next_group()
    }

    /// Queues a change for the deleted document behind the graph, so the link drain queues the
    /// checks that remove its links and tokens.
    fn links(&mut self) -> BatchTurn {
        let graph_iri = self.graph_iri();
        let document_id = (graph_iri.rsplit('/').next())
            .and_then(|id| Ulid::from_string(id).ok())
            .filter(|id| MetadataRegistryRecord::graph_iri_for(*id) == graph_iri);
        let Some(document_id) = document_id else {
            return self.complete();
        };
        self.stage = BatchStage::Links;
        let change = link_change_entry(document_id, self.now_ms);
        Ok(Next::Call(outside_call(IoCall::Write(vec![change]))))
    }

    fn reschedule(&mut self, error: String) -> BatchTurn {
        let settle = SettleRowsOperation::new(self.settled(Some(&error))?);
        self.stage = BatchStage::Reschedule;
        Ok(Next::Call(settle.into_call()))
    }

    fn finish(&mut self) -> BatchTurn {
        self.stage = BatchStage::Finish;
        let completed = std::mem::take(&mut self.completed);
        if completed.is_empty() {
            return Ok(self.result());
        }
        Ok(Next::Call(SettleRowsOperation::new(completed).into_call()))
    }

    fn result(&self) -> Next<GraphDrainResult> {
        if self.jobs > 0 {
            info!(
                event = "pipeline.metadata_prune.summary",
                jobs = self.jobs,
                processed = self.processed,
                has_more_due = self.has_more_due,
                "Metadata graph prune batch summary"
            );
        }
        Next::Done(GraphDrainResult {
            processed: self.processed,
            has_more_due: self.has_more_due,
            next_due_after: match self.has_more_due {
                true => Some(Duration::ZERO),
                false => self.next_due_ms.map(|due| due_after(self.now_ms, due)),
            },
        })
    }
}

/// The delay after which the prune drain has work: at once while jobs are due, otherwise at the
/// next due job; `None` without any job.
#[derive(Debug, PartialEq)]
pub struct PruneTimerOperation {
    now_ms: u64,
    started: bool,
}

impl Operation for PruneTimerOperation {
    type Output = Option<Duration>;
    type Error = MetadataGraphError;

    fn stamp(&mut self, now_ms: u64) {
        if !self.started {
            self.now_ms = now_ms;
        }
    }

    fn first(&mut self) -> Result<Next<Option<Duration>>, MetadataGraphError> {
        self.started = true;
        Ok(Next::Call(IoCall::child(DuePruneOperation::new(
            self.now_ms,
            1,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<Duration>>, MetadataGraphError> {
        let due = result.child::<DuePrune, IoError>()??;
        if !due.jobs.is_empty() || due.has_more_due {
            return Ok(Next::Done(Some(Duration::ZERO)));
        }
        Ok(Next::Done(
            due.next_due_ms.map(|due| due_after(self.now_ms, due)),
        ))
    }
}

impl PruneTimerOperation {
    pub fn new() -> Self {
        Self {
            now_ms: 0,
            started: false,
        }
    }
}

impl Default for PruneTimerOperation {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether any prune job is queued, due or not; repairs the queue on the way.
pub fn jobs_queued() -> DuePruneOperation {
    DuePruneOperation::new(u64::MAX, 1)
}

#[cfg(test)]
#[path = "graph_prune_tests.rs"]
mod tests;
