//! Drains the materialization queue: applies pending events, retries and dead-letters.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::rows::{SettleRowsOperation, SettledRow};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::time::Duration;

use aruna_core::backoff::capped_backoff;
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::keyspaces::{
    CAPTURE_SEQUENCE_KEYSPACE, DEAD_LETTER_KEYSPACE, DOCUMENT_INDEX_KEYSPACE,
    DOCUMENT_IRI_KEYSPACE, DOCUMENT_JOB_KEYSPACE, DOCUMENT_LINK_KEYSPACE, EVENT_LOG_KEYSPACE,
    GRAPH_LIFECYCLE_KEYSPACE, LEFT_RECORD_KEYSPACE, MATERIALIZATION_CAPTURE_KEYSPACE,
    MATERIALIZATION_JOB_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE, REPOSITORY_LINK_KEYSPACE,
};
use aruna_core::metadata::{
    DeadLetterRecord, GraphLifecycleRecord, MaterializationState, MaterializationStatusRecord,
    MetadataEffect, MetadataError, MetadataEvent, MetadataEventPayload, MetadataEventRecord,
    MetadataGraphPolicy, MetadataMaterializationRecord, OpeningRule,
};
use aruna_core::operation::{Operation, TransactionMode, boxed_suboperation};
use aruna_core::repository::link::{link_change_entry, schedule_drain};
use aruna_core::shard_records::left_record_key;
use aruna_core::storage_entries::{
    capture_key, dead_letter_entry, dead_letter_key, document_job_entry, document_job_key,
    document_job_prefix, event_log_prefix, graph_lifecycle_key, hidden_record_row,
    materialization_job_entry, materialization_job_key, materialization_status_entry,
    materialization_status_key, metadata_document_key, registry_write_entries,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::task::TaskEvent;
use aruna_core::telemetry::duration_ms;
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use thiserror::Error;
use tracing::{info, warn};
use ulid::Ulid;

use crate::metadata::deletion_guard::metadata_call;
use aruna_core::git::{CaptureMark, GitAnswer, GitCall, GitNode, schedule_capture_drain};
use aruna_ops_identity::queue_backoff::{RETRY_BASE_MS, due_after, retry_delay_ms};

use super::data_links::{AssociateVersionsOperation, DataLinkError, Links, names_versions};
use super::iri_index::{LIST_PAGE, MetadataIriError, listed_rows};
use super::raw_events::RawReadError;
use super::raw_revision::RawStateCache;

#[path = "due_scan.rs"]
mod due_scan;
#[path = "job_apply.rs"]
mod job_apply;
#[path = "job_set.rs"]
mod job_set;
#[path = "parked_requeue.rs"]
mod parked_requeue;

pub use due_scan::JobsExistOperation;
use due_scan::*;
use job_apply::*;
use job_set::{JobSetOperation, SetOutcome, SetPart};
#[cfg(test)]
use parked_requeue::RequeueJobOperation;
pub use parked_requeue::RequeueParkedOperation;
use parked_requeue::requeue_after_ms;

const MATERIALIZATION_PAGE_SIZE: usize = 512;
const MATERIALIZATION_BATCH_SIZE: usize = 512;
// The sets of a scan run at once, so the bytes of their events bound what it holds in memory.
const MATERIALIZATION_BATCH_BYTES: usize = 16 * 1024 * 1024;
/// Scans whose sets may be open at once. One slow set leaves room for those after it.
const OPEN_SCANS: usize = 3;
/// Sets that run side by side at most, each with a transaction of the node database. More of them
/// only wait for the one thread that commits.
const SETS_LIMIT: usize = 8;
/// Documents of one set at most.
const SET_DOCUMENTS: usize = 64;
/// How long one run starts sets, since it wakes the drains behind it only at its end.
const RUN_FOR_MS: u64 = 2_000;
/// A set that runs longer than this does not keep a run from starting others.
const SLOW_SET_MS: u64 = 1_000;
// Only application failures count here: infrastructure errors retry forever with
// backoff, so an overloaded node never parks work it could still finish.
const MATERIALIZATION_MAX_FAILURES: u32 = 10;
// Parked jobs return to the queue on this backoff, doubling per park up to the
// cap, so a node recovers on its own once the cause clears.
const REQUEUE_BASE_MS: u64 = 60_000;
const REQUEUE_MAX_MS: u64 = 3_600_000;
const REQUEUE_PAGE_SIZE: usize = 256;
// A save that later changes passed and that may never be built is given up after about a day.
const PASSED_PARKS: u32 = 30;
// How many events of a log are read at once to find what closed the document.
const OPENING_PAGE_SIZE: usize = 128;

pub const MATERIALIZATION_POLL_AFTER: Duration = Duration::from_secs(5);
pub const MATERIALIZATION_RETRY_AFTER: Duration = Duration::from_secs(1);
// The bulk storage lane enforces fairness when immediate timer refires bypass this gap.
pub const NEXT_BATCH_AFTER: Duration = Duration::from_millis(25);

#[derive(Debug, PartialEq)]
pub struct MetadataDrainResult {
    pub processed: usize,
    pub has_more_due: bool,
    pub next_due_after: Option<Duration>,
}

#[derive(Debug, Error, PartialEq)]
pub enum MetadataMaterializationError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    #[error("metadata create event log record not found for {document_id}/{event_id}")]
    CreateEventMissing { document_id: Ulid, event_id: Ulid },
    #[error("unexpected event while processing metadata materialization queue: {0}")]
    UnexpectedEvent(String),
    #[error("inconsistent metadata raw event log: {0}")]
    InconsistentLog(String),
    #[error("the staged graphs of a set were dropped: {error}")]
    SetRefused {
        /// The graph to blame, where there is one.
        graph_iri: Option<String>,
        error: MetadataError,
    },
    #[error("documents were deleted while their graphs were staged: {0:?}")]
    DocumentsMoved(Vec<Ulid>),
    #[error("documents need calls that their commit must not wait for: {0:?}")]
    DocumentsAlone(Vec<Ulid>),
}

impl From<IoError> for MetadataMaterializationError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::Storage(error),
            error => Self::UnexpectedEvent(error.to_string()),
        }
    }
}

impl From<RawReadError> for MetadataMaterializationError {
    fn from(error: RawReadError) -> Self {
        match error {
            RawReadError::Storage(error) => Self::Storage(error),
            RawReadError::Conversion(error) => Self::Conversion(error),
            RawReadError::Metadata(error) => Self::Metadata(error),
            RawReadError::UnexpectedEvent(event) => Self::UnexpectedEvent(event),
            RawReadError::LimitExceeded(message) => Self::UnexpectedEvent(message),
            RawReadError::InconsistentLog(message) => Self::InconsistentLog(message),
        }
    }
}

impl From<MetadataIriError> for MetadataMaterializationError {
    fn from(error: MetadataIriError) -> Self {
        match error {
            MetadataIriError::Storage(error) => Self::Storage(error),
            MetadataIriError::Conversion(error) => Self::Conversion(error),
            MetadataIriError::DataLink(DataLinkError::Storage(error)) => Self::Storage(error),
            MetadataIriError::DataLink(DataLinkError::Conversion(error)) => Self::Conversion(error),
            MetadataIriError::UnexpectedEvent(event) => Self::UnexpectedEvent(event),
            error @ MetadataIriError::DataLink(DataLinkError::UnexpectedEvent(_)) => {
                Self::UnexpectedEvent(error.to_string())
            }
        }
    }
}

type MaterializationTurn<T> = Result<Next<T>, MetadataMaterializationError>;

/// When the materialization drain should run next: now while a job is due, at the earliest
/// due time otherwise, and never with an empty queue.
#[derive(Debug, Default, PartialEq)]
pub struct NextTimerOperation {
    now_ms: u64,
}

impl Operation for NextTimerOperation {
    type Output = Option<Duration>;
    type Error = MetadataMaterializationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> MaterializationTurn<Option<Duration>> {
        Ok(Next::Call(IoCall::child(DueJobsOperation::new(
            self.now_ms,
            1,
        ))))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<Option<Duration>> {
        let (jobs, has_more_due, next_due_ms) =
            result.child::<DueJobs, MetadataMaterializationError>()??;
        if !jobs.is_empty() || has_more_due {
            return Ok(Next::Done(Some(Duration::ZERO)));
        }
        let after = next_due_ms.map(|due_at_ms| due_after(self.now_ms, due_at_ms));
        Ok(Next::Done(after))
    }
}

impl NextTimerOperation {
    pub fn new() -> Self {
        Self::default()
    }
}

/// The graph calls one drain runs at once on a host with `cores` logical cores: half of them, so
/// capacity stays for foreground create and validation traffic.
pub fn group_concurrency(cores: usize) -> usize {
    cores.div_ceil(2).max(1)
}

/// The cores a caller assumes when the host cannot tell how many logical cores it offers.
pub const UNKNOWN_CORES: usize = 4;

/// One drain run: materializes the due documents in sets that run side by side, each document in
/// at most one of them. A set starts as soon as documents wait and takes more of them the more
/// wait, and one that takes long keeps no other from starting.
#[derive(Debug, PartialEq)]
pub struct MaterializationBatchOperation {
    node: GitNode,
    concurrency: usize,
    link_timer: bool,
    limits: SetLimits,
    mode: JobMode,
    now_ms: u64,
    started_ms: u64,
    oldest_lag_ms: u64,
    /// The due jobs of each document that no set took yet.
    waiting: VecDeque<ScannedJobs>,
    /// The documents of open sets, and those a set of this run could not go on with.
    held: BTreeSet<Ulid>,
    stuck: BTreeSet<Ulid>,
    /// The open and ended members of the window by their index.
    members: Vec<Option<Member>>,
    scans: usize,
    /// Whether another scan may find documents.
    unread: bool,
    next_due_ms: Option<u64>,
    /// Whether a set may have left changes for the link drain.
    marked: bool,
    timings: MaterializationBatchTimings,
    first_error: Option<MetadataMaterializationError>,
    stage: BatchStage,
}

#[derive(Debug, PartialEq)]
enum BatchStage {
    Scan,
    /// Whether this node has a Git store.
    Store,
    Sets,
    Timer,
    Captures,
}

/// How many sets run at once, how many documents one of them takes at most, and after what time
/// the run looks for others beside them.
#[derive(Clone, Copy, Debug, PartialEq)]
struct SetLimits {
    sets: usize,
    documents: usize,
    pause: Option<Duration>,
}

#[derive(Debug, PartialEq)]
enum Member {
    Scan,
    /// Looks again after a while, as jobs arrive while a set takes its time.
    Pause,
    Set {
        documents: Vec<Ulid>,
        scan: usize,
        started_ms: u64,
    },
}

impl Operation for MaterializationBatchOperation {
    type Output = MetadataDrainResult;
    type Error = MetadataMaterializationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> MaterializationTurn<MetadataDrainResult> {
        self.started_ms = self.now_ms;
        Ok(Next::Call(IoCall::child(self.scan())))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<MetadataDrainResult> {
        match std::mem::replace(&mut self.stage, BatchStage::Sets) {
            BatchStage::Scan => {
                let due = result.child::<DueJobs, MetadataMaterializationError>()??;
                self.scanned(due);
                let Some((_, job)) = self.waiting.front().and_then(|jobs| jobs.first()) else {
                    return self.summary();
                };
                let store = ask_store(job.document_id);
                self.stage = BatchStage::Store;
                Ok(Next::Call(store))
            }
            BatchStage::Store => {
                self.mode.captures = takes_captures(result);
                self.go_on()
            }
            BatchStage::Sets => match result {
                IoResult::Group(GroupEvent::Member { index, result }) => {
                    self.ended(index, result);
                    self.go_on()
                }
                IoResult::Group(GroupEvent::Closed) => self.timer(),
                other => Err(MetadataMaterializationError::UnexpectedEvent(
                    other.label().into(),
                )),
            },
            BatchStage::Timer => {
                match result.event() {
                    Ok(Event::Task(TaskEvent::Error { message, .. })) => {
                        warn!(%message, "Failed to arm the repository link queue")
                    }
                    Ok(_) => {}
                    Err(error) => warn!(%error, "Failed to arm the repository link queue"),
                }
                self.arm_captures()
            }
            // The capture marks stay until the drain took the snapshots, so a missed arming
            // only waits for the next one or the restart.
            BatchStage::Captures => {
                match result.event() {
                    Ok(Event::Task(TaskEvent::Error { message, .. })) => {
                        warn!(%message, "Failed to arm the Git capture drain")
                    }
                    Ok(_) => {}
                    Err(error) => warn!(%error, "Failed to arm the Git capture drain"),
                }
                self.summary()
            }
        }
    }
}

impl MaterializationBatchOperation {
    /// `concurrency` bounds the graph calls at once. `link_timer` arms the repository link and
    /// Git capture drains after finished jobs, on a node with tasks.
    pub fn new(node: GitNode, concurrency: usize, link_timer: bool) -> Self {
        Self {
            node,
            concurrency,
            link_timer,
            limits: SetLimits {
                sets: concurrency.clamp(1, SETS_LIMIT),
                documents: SET_DOCUMENTS,
                pause: Some(NEXT_BATCH_AFTER),
            },
            mode: JobMode {
                captures: true,
                stages: true,
            },
            now_ms: 0,
            started_ms: 0,
            oldest_lag_ms: 0,
            waiting: VecDeque::new(),
            held: BTreeSet::new(),
            stuck: BTreeSet::new(),
            members: Vec::new(),
            scans: 0,
            unread: true,
            next_due_ms: None,
            marked: false,
            timings: MaterializationBatchTimings::default(),
            first_error: None,
            stage: BatchStage::Scan,
        }
    }

    /// Works off one set after another, so that every run makes the same storage calls.
    #[cfg(test)]
    pub(crate) fn steady(mut self) -> Self {
        (self.limits.sets, self.limits.pause) = (1, None);
        self
    }

    fn scan(&mut self) -> DueJobsOperation {
        (self.unread, self.scans) = (false, self.scans + 1);
        let skipped = self.held.union(&self.stuck).copied().collect();
        DueJobsOperation::new(self.now_ms, MATERIALIZATION_BATCH_SIZE).skipping(skipped)
    }

    fn scanned(&mut self, (jobs, has_more_due, next_due_ms): DueJobs) {
        self.unread |= has_more_due;
        self.next_due_ms = next_due_ms;
        self.timings.jobs += jobs.len();
        let lag = |(_, job): &(_, MetadataMaterializationRecord)| {
            self.now_ms.saturating_sub(job.due_at_ms)
        };
        let oldest_lag_ms = jobs.iter().map(lag).max().unwrap_or(0);
        self.oldest_lag_ms = self.oldest_lag_ms.max(oldest_lag_ms);
        let mut places: HashMap<Ulid, usize> = HashMap::new();
        let mut documents: Vec<ScannedJobs> = Vec::new();
        for (job_key, job) in jobs {
            let place = *places.entry(job.document_id).or_insert_with(|| {
                documents.push(Vec::new());
                documents.len() - 1
            });
            documents[place].push((job_key, job));
        }
        for jobs in &mut documents {
            jobs.sort_by_key(|(_, job)| job.event_id);
        }
        self.timings.groups += documents.len();
        self.waiting.extend(documents);
    }

    fn ended(&mut self, index: usize, result: GroupResult) {
        let outcome = match result {
            GroupResult::Done(event) => match *event {
                Event::Child(outcome) => Some(outcome),
                _ => None,
            },
            _ => None,
        };
        let lost = || {
            let message = "a member of the materialization did not finish".to_string();
            MetadataMaterializationError::UnexpectedEvent(message)
        };
        match self.members.get_mut(index).and_then(Option::take) {
            Some(Member::Scan) => match outcome.and_then(ChildOutcome::take) {
                Some(Ok(due)) => self.scanned(due),
                Some(Err(error)) => self.failed(error),
                None => self.failed(lost()),
            },
            Some(Member::Pause) => self.unread = true,
            Some(Member::Set { documents, .. }) => {
                for document_id in &documents {
                    self.held.remove(document_id);
                }
                // A document may have a further event, and others came meanwhile.
                self.unread = true;
                match outcome.and_then(ChildOutcome::take) {
                    Some(Ok(outcome)) => self.finished(outcome),
                    Some(Err(error)) => {
                        self.stuck.extend(documents);
                        self.failed(error);
                    }
                    None => {
                        self.stuck.extend(documents);
                        self.failed(lost());
                    }
                }
            }
            None => self.failed(lost()),
        }
    }

    fn finished(&mut self, outcome: SetOutcome) {
        self.marked |= outcome.marked;
        let timings = &mut self.timings;
        timings.processed = timings.processed.saturating_add(outcome.processed);
        timings.craqle_elapsed = timings
            .craqle_elapsed
            .saturating_add(outcome.craqle_elapsed);
        timings.finish_elapsed = timings
            .finish_elapsed
            .saturating_add(outcome.finish_elapsed);
        self.stuck.extend(outcome.stuck);
        self.waiting.extend(outcome.rest);
        if let Some(error) = outcome.error {
            self.failed(error);
        }
    }

    fn failed(&mut self, error: MetadataMaterializationError) {
        self.first_error.get_or_insert(error);
    }

    /// Starts what can start now, or waits for the next member to end.
    fn go_on(&mut self) -> MaterializationTurn<MetadataDrainResult> {
        let mut effects = Vec::new();
        let ending = self.is_ending();
        while !ending && let Some(set) = self.next_set() {
            effects.push(member_effect(set));
        }
        let (mut asking, mut open_scans) = (false, BTreeSet::new());
        for member in self.members.iter().flatten() {
            match member {
                Member::Set { scan, .. } => {
                    open_scans.insert(*scan);
                }
                Member::Scan | Member::Pause => asking = true,
            }
        }
        let idle = !asking && !ending && self.waiting.is_empty();
        if idle && self.unread && open_scans.len() < OPEN_SCANS {
            self.members.push(Some(Member::Scan));
            effects.push(member_effect(self.scan()));
            asking = true;
        }
        if let Some(pause) = self.limits.pause
            && !asking
            && !open_scans.is_empty()
        {
            self.members.push(Some(Member::Pause));
            effects.push(Effect::Delay(pause));
        }
        self.stage = BatchStage::Sets;
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members: effects,
            limit: self.limits.sets + 1,
            form: GroupForm::Tasks,
        })))
    }

    /// Whether the run starts nothing more. It goes on beside a set that takes long, so nobody
    /// waits for that one.
    fn is_ending(&self) -> bool {
        let slow = self.members.iter().flatten().any(|member| {
            matches!(member, Member::Set { started_ms, .. }
                if self.now_ms.saturating_sub(*started_ms) >= SLOW_SET_MS)
        });
        // A first scan that took all the time must not keep every run from its first set.
        let started = self.timings.sets > 0;
        started && !slow && self.now_ms.saturating_sub(self.started_ms) >= RUN_FOR_MS
    }

    /// A set of the documents that wait longest, sized so that the free places share them.
    fn next_set(&mut self) -> Option<JobSetOperation> {
        let is_set = |member: &&Member| matches!(member, Member::Set { .. });
        let open = self.members.iter().flatten().filter(is_set).count();
        let free = self.limits.sets.saturating_sub(open);
        if free == 0 || self.waiting.is_empty() {
            return None;
        }
        let share = self.waiting.len().div_ceil(free);
        let taken = self.waiting.drain(..share.min(self.limits.documents));
        let jobs: Vec<ScannedJobs> = taken.collect();
        let documents: Vec<Ulid> = (jobs.iter())
            .filter_map(|jobs| jobs.first().map(|(_, job)| job.document_id))
            .collect();
        self.held.extend(&documents);
        self.timings.sets += 1;
        self.members.push(Some(Member::Set {
            documents,
            scan: self.scans,
            started_ms: self.now_ms,
        }));
        let limit = self.concurrency.div_ceil(self.limits.sets);
        let set = JobSetOperation::new(jobs, self.node.clone(), (self.mode, limit));
        Some(set)
    }

    // Finished jobs may queue link pushes and Git snapshots, and both drains stop once their
    // rows are gone.
    fn timer(&mut self) -> MaterializationTurn<MetadataDrainResult> {
        if self.timings.processed == 0 || !self.link_timer {
            return self.summary();
        }
        if !self.marked {
            return self.arm_captures();
        }
        self.stage = BatchStage::Timer;
        Ok(Next::Call(IoCall::from(schedule_drain(Duration::ZERO))))
    }

    fn arm_captures(&mut self) -> MaterializationTurn<MetadataDrainResult> {
        self.stage = BatchStage::Captures;
        Ok(Next::Call(IoCall::from(schedule_capture_drain())))
    }

    fn summary(&mut self) -> MaterializationTurn<MetadataDrainResult> {
        let timings = &self.timings;
        let has_more_due = self.unread || !self.waiting.is_empty() || !self.stuck.is_empty();
        if timings.jobs > 0 {
            info!(
                event = "pipeline.materialization.summary",
                jobs = timings.jobs,
                processed = timings.processed,
                groups = timings.groups,
                sets = timings.sets,
                scans = self.scans,
                craqle_apply_ms = duration_ms(timings.craqle_elapsed),
                finish_ms = duration_ms(timings.finish_elapsed),
                total_ms = self.now_ms.saturating_sub(self.started_ms),
                oldest_lag_ms = self.oldest_lag_ms,
                has_more_due,
                "Metadata materialization batch summary"
            );
        }
        if let Some(error) = self.first_error.take() {
            return Err(error);
        }
        let next_due_after = match has_more_due {
            true => Some(Duration::ZERO),
            false => (self.next_due_ms).map(|due_at_ms| due_after(self.now_ms, due_at_ms)),
        };
        Ok(Next::Done(MetadataDrainResult {
            processed: timings.processed,
            has_more_due,
            next_due_after,
        }))
    }
}

/// Asks whether this node has a Git store that takes snapshots.
fn ask_store(document_id: Ulid) -> IoCall {
    IoCall::from(Effect::Git(Box::new(GitCall::Configured(document_id))))
}

/// The answer to [`ask_store`]. Without one the graphs are marked, and the drain finds out.
fn takes_captures(result: IoResult) -> bool {
    match result.event() {
        Ok(Event::Git(answer)) => !matches!(*answer, GitAnswer::Failed(_)),
        _ => true,
    }
}

/// A member of the window that runs `operation` as a child.
fn member_effect<O>(operation: O) -> Effect
where
    O: Operation<Error = MetadataMaterializationError> + 'static,
    O::Output: PartialEq + 'static,
{
    Effect::SubOperation(boxed_suboperation(operation, |result| {
        Event::Child(ChildOutcome::new(result))
    }))
}

#[derive(Clone, Debug, PartialEq)]
struct CompletedMaterializationJob {
    job_key: Vec<u8>,
    document_job_key: Option<Vec<u8>>,
    status: Option<MaterializationStatusRecord>,
    iri_index_writes: Vec<(&'static str, ByteView, ByteView)>,
    /// Older IRI index and data link rows of the document that this materialization replaces.
    link_deletes: Vec<(&'static str, ByteView)>,
    raw_state_write: Option<(&'static str, ByteView, ByteView)>,
    validation_write: Option<(&'static str, ByteView, ByteView)>,
    /// A merge renders the whole merged graph, so its raw state stays valid under a newer status.
    merge: bool,
    /// Whether the event may open its document, which the finish decides.
    opens: bool,
    /// Whether the job wrote a hold that keeps refreshes to the graph.
    held: bool,
    /// The capture mark the job wrote; the finish that stores the graph marks it ready.
    capture: Option<CaptureMark>,
    /// When this node stored the create, if the job built one of its own at the first try.
    create_ms: Option<u64>,
}

impl CompletedMaterializationJob {
    /// A job that ends without graph rows, with the status it leaves, if any.
    fn without_rows(job_key: Vec<u8>, document_job_key: Vec<u8>, status: Option<Status>) -> Self {
        Self {
            job_key,
            document_job_key: Some(document_job_key),
            status,
            iri_index_writes: Vec::new(),
            link_deletes: Vec::new(),
            raw_state_write: None,
            validation_write: None,
            merge: false,
            opens: false,
            held: true,
            capture: None,
            create_ms: None,
        }
    }
}

type Status = MaterializationStatusRecord;

/// The registry rows a finish opened to more readers.
type Opened = Vec<MetadataRegistryRecord>;

/// What a finish commit leaves its caller to do.
#[derive(Debug, Default, PartialEq)]
struct CommitOutcome {
    opened: Opened,
    /// Whether it wrote changes that the link drain looks at.
    marked: bool,
}

/// The outcome of one job attempt, resolved together in the per-batch finish
/// transaction so a batch of failures costs one transaction, not one each.
#[derive(Clone, Debug, PartialEq)]
enum FinishedMaterializationJob {
    Completed(CompletedMaterializationJob),
    Rescheduled {
        job_key: Vec<u8>,
        job: MetadataMaterializationRecord,
        status: MaterializationStatusRecord,
        /// Waits for causal dependencies still in transit, so it retries soon.
        waiting: bool,
        /// A merge that later events never make obsolete.
        merge: bool,
    },
    Parked {
        job_key: Vec<u8>,
        job: MetadataMaterializationRecord,
        status: MaterializationStatusRecord,
        /// A merge that later events never make obsolete.
        merge: bool,
    },
}

#[derive(Debug, Default, PartialEq)]
struct MaterializationGroupOutcome {
    finished: Vec<FinishedMaterializationJob>,
    /// The last job, whose graph the finish stages.
    staged: Option<StagedJob>,
    /// The due jobs that can run once the finished ones are stored.
    rest: ScannedJobs,
    processed: usize,
    craqle_elapsed: Duration,
    error: Option<MetadataMaterializationError>,
}

#[derive(Debug, Default, PartialEq)]
struct MaterializationBatchTimings {
    jobs: usize,
    processed: usize,
    groups: usize,
    sets: usize,
    craqle_elapsed: Duration,
    finish_elapsed: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaterializationJobObsolescence {
    Live,
    Final,
    RetryAdvanced,
}

fn elapsed(started_ms: u64, now_ms: u64) -> Duration {
    Duration::from_millis(now_ms.saturating_sub(started_ms))
}

/// Row changes for one finish chunk, resolved in the transaction that writes them.
#[derive(Debug, Default, PartialEq)]
struct FinishPlan {
    writes: Vec<(&'static str, ByteView, ByteView)>,
    deletes: Vec<(&'static str, ByteView)>,
    outcome: CommitOutcome,
}

/// The rows a finish chunk writes and deletes, judged against the statuses read before it,
/// and the documents whose new final status supersedes the stored one.
fn plan_rows(
    finished: Vec<FinishedMaterializationJob>,
    snapshot: &HashMap<Ulid, Status>,
    opened: Vec<MetadataRegistryRecord>,
    parked: &HashMap<(Ulid, Ulid), DeadLetterRecord>,
    (now_ms, mut sequences): (u64, HashMap<Ulid, Option<u64>>),
) -> Result<(FinishPlan, Vec<Ulid>), MetadataMaterializationError> {
    let mut plan = FinishPlan {
        deletes: Vec::with_capacity(finished.len().saturating_mul(2)),
        ..FinishPlan::default()
    };
    let mut planned: HashMap<Ulid, MaterializationStatusRecord> = HashMap::new();
    let mut superseding: HashMap<Ulid, Ulid> = HashMap::new();
    let mut counted: BTreeMap<Ulid, u64> = BTreeMap::new();
    for record in opened {
        plan.writes.extend(registry_write_entries(&record)?);
        plan.outcome.opened.push(record);
    }
    for finished in finished {
        match finished {
            FinishedMaterializationJob::Completed(job) => {
                // The document, once the finish keeps the job's graph and so queues its capture.
                let mut ready = None;
                if let Some(status) = job.status {
                    let current = guard_status(snapshot, &planned, status.document_id);
                    // A newer event not materialized yet leaves this graph the newest one made.
                    let newer = current.is_some_and(|current| {
                        current.event_id > status.event_id
                            && current.state != MaterializationState::Materialized
                    });
                    ready = newer.then_some(status.document_id);
                    if should_write_final(current, &status) {
                        ready = Some(status.document_id);
                        superseding.insert(status.document_id, status.event_id);
                        plan.writes.extend(job.iri_index_writes);
                        plan.deletes.extend(job.link_deletes);
                        if let Some(raw_state_write) = job.raw_state_write {
                            plan.writes.push(raw_state_write);
                        }
                        if let Some(validation_write) = job.validation_write {
                            plan.writes.push(validation_write);
                        }
                        plan.writes.push(materialization_status_entry(&status)?);
                        planned.insert(status.document_id, status);
                    } else if newer {
                        // The rows that describe the graph go with it; the next event of the
                        // document starts from them. Only the status stays with that one.
                        plan.writes.extend(job.iri_index_writes);
                        plan.deletes.extend(job.link_deletes);
                        plan.writes.extend(job.raw_state_write);
                        plan.writes.extend(job.validation_write);
                    } else if job.merge
                        && let Some(current) = current
                        && current.event_id > status.event_id
                    {
                        // A late merge keeps the newer event but stores the graph it published.
                        let status = Status {
                            context_digest: status.context_digest,
                            dataset_digest: status.dataset_digest,
                            ..current.clone()
                        };
                        ready = (job.raw_state_write.is_some()).then_some(status.document_id);
                        plan.writes.extend(job.iri_index_writes);
                        plan.deletes.extend(job.link_deletes);
                        plan.writes.extend(job.raw_state_write);
                        plan.writes.extend(job.validation_write);
                        plan.writes.push(materialization_status_entry(&status)?);
                        planned.insert(status.document_id, status);
                    }
                }
                plan.deletes
                    .push((MATERIALIZATION_JOB_KEYSPACE, ByteView::from(job.job_key)));
                if let Some(document_job_key) = job.document_job_key {
                    let space = MATERIALIZATION_CAPTURE_KEYSPACE;
                    if job.held {
                        let hold = ByteView::from(document_job_key.clone());
                        plan.deletes.push((space, hold));
                    }
                    // The finish that stores the graph, or keeps it the newest made, queues its
                    // capture under the document's next sequence, so the drain takes finish order.
                    if let (Some(capture), Some(document_id)) = (job.capture, ready) {
                        // Without a counter a create takes 0 and stores none, so that the next
                        // capture, which finds none either, is a merge and takes 1.
                        let next = sequences.entry(document_id).or_default();
                        let sequence = next.unwrap_or(u64::from(job.merge));
                        if job.merge || next.is_some() {
                            let following = sequence.saturating_add(1);
                            *next = Some(following);
                            counted.insert(document_id, following);
                        }
                        let key = capture_key(document_id, sequence);
                        plan.writes
                            .push((space, key, ByteView::from(capture.to_bytes()?)));
                    }
                    plan.deletes
                        .push((DOCUMENT_JOB_KEYSPACE, ByteView::from(document_job_key)));
                }
            }
            FinishedMaterializationJob::Rescheduled {
                job_key,
                job,
                status,
                waiting,
                merge,
            } => {
                let old_index_delete = (MATERIALIZATION_JOB_KEYSPACE, ByteView::from(job_key));
                let current = guard_status(snapshot, &planned, job.document_id);
                if current.is_some_and(|current| job_superseded(current, &job, merge)) {
                    let key = document_job_key(job.document_id, job.event_id);
                    plan.deletes.push(old_index_delete);
                    plan.deletes
                        .push((MATERIALIZATION_CAPTURE_KEYSPACE, key.clone()));
                    plan.deletes.push((DOCUMENT_JOB_KEYSPACE, key));
                    continue;
                }
                let attempts = job.attempts.saturating_add(1);
                // A dependency that stays missing is checked rarely, not every two seconds.
                let delay = if waiting {
                    waiting_delay_ms(attempts)
                } else {
                    retry_delay_ms(attempts)
                };
                let next_job = MetadataMaterializationRecord {
                    document_id: job.document_id,
                    event_id: job.event_id,
                    due_at_ms: now_ms.saturating_add(delay),
                    attempts,
                    failures: status.failures,
                    parks: job.parks,
                };
                if should_write_retry(current, &status) {
                    plan.writes.push(materialization_status_entry(&status)?);
                    planned.insert(status.document_id, status);
                }
                plan.writes.push(materialization_job_entry(&next_job)?);
                plan.writes.push(document_job_entry(&next_job)?);
                plan.deletes.push(old_index_delete);
            }
            FinishedMaterializationJob::Parked {
                job_key,
                job,
                status,
                merge,
            } => {
                let current = guard_status(snapshot, &planned, job.document_id);
                let job_deletes = [
                    (MATERIALIZATION_JOB_KEYSPACE, ByteView::from(job_key)),
                    (
                        DOCUMENT_JOB_KEYSPACE,
                        document_job_key(job.document_id, job.event_id),
                    ),
                    // A parked job no longer holds refreshes to its graph.
                    (
                        MATERIALIZATION_CAPTURE_KEYSPACE,
                        document_job_key(job.document_id, job.event_id),
                    ),
                ];
                // An already-superseded job must not leave a dead letter behind:
                // requeueing it later would resurrect an obsolete event.
                if current.is_some_and(|current| job_superseded(current, &job, merge)) {
                    plan.deletes.extend(job_deletes);
                    continue;
                }
                let newest = should_write_final(current, &status);
                if newest {
                    plan.writes.push(materialization_status_entry(&status)?);
                }
                let previous = parked.get(&(job.document_id, job.event_id));
                let dead_letter = parked_dead_letter(&job, &status, previous, now_ms);
                plan.writes.push(dead_letter_entry(&dead_letter)?);
                plan.deletes.extend(job_deletes);
                warn!(
                    event = "materialization.job.parked",
                    document_id = %job.document_id,
                    event_id = %job.event_id,
                    attempts = status.attempts,
                    failures = status.failures,
                    requeue_at_ms = dead_letter.requeue_at_ms,
                    error = status.last_error.as_deref().unwrap_or_default(),
                    "Parked metadata materialization job as dead letter"
                );
                if newest {
                    planned.insert(status.document_id, status);
                }
            }
        }
    }
    for (document_id, next) in counted {
        let key = ByteView::from(document_id.to_bytes().to_vec());
        let value = ByteView::from(next.to_be_bytes().to_vec());
        plan.writes.push((CAPTURE_SEQUENCE_KEYSPACE, key, value));
    }
    Ok((plan, superseding.keys().copied().collect()))
}

#[derive(Debug, PartialEq)]
enum CommitStage {
    Staged,
    /// Finding the sets that hold the versions a graph links to.
    Versions(Box<StagedGraph>),
    /// The posting keys of the links and of the references in the graph before.
    OldLinks(Box<StagedGraph>),
    OldReferences(Box<StagedGraph>),
    Read,
    /// Whether a finished event knew every one that closed its document.
    Opening(Opening),
    /// The entry of an opened document whose shard is away or which is hidden.
    Aside([(&'static str, Key); 2]),
    /// The first repository link of the node, for the documents whose status changed.
    Links(Vec<Ulid>),
    Written,
    Deleted,
}

/// A closed document whose public saves are finished: what they knew, and what closed it.
#[derive(Debug, PartialEq)]
struct Opening {
    document_id: Ulid,
    /// The entry; none while the shard of the document is away.
    record: Option<MetadataRegistryRecord>,
    placement: Option<PlacementRef>,
    events: BTreeSet<Ulid>,
    rule: OpeningRule,
}

/// Settles one part of a set in one write transaction, which starts with the graphs it stages:
/// reads the statuses and dead letters it guards against and the capture sequences it counts on,
/// then writes and deletes its rows. A row written meanwhile makes the commit lose its conflict.
#[derive(Debug, PartialEq)]
struct CommitFinishOperation {
    finished: Vec<FinishedMaterializationJob>,
    staged: Vec<StagedJob>,
    node: GitNode,
    /// The graphs in the transaction whose rows are not made yet.
    graphs: VecDeque<StagedGraph>,
    /// The documents of the staged graphs, which must not be deleted.
    created: BTreeSet<Ulid>,
    documents: BTreeSet<Ulid>,
    /// The finished saves of each document that may open it.
    public: BTreeMap<Ulid, BTreeSet<Ulid>>,
    parked: BTreeSet<(Ulid, Ulid)>,
    /// The documents of jobs that hold a capture.
    captures: BTreeSet<Ulid>,
    now_ms: u64,
    values: Vec<Option<Value>>,
    openings: Vec<Opening>,
    opened: Vec<MetadataRegistryRecord>,
    /// The entries that lie aside, with the readers they come back with.
    aside: Vec<(&'static str, Key, Value)>,
    plan: FinishPlan,
    stage: CommitStage,
}

impl Operation for CommitFinishOperation {
    type Output = CommitOutcome;
    type Error = MetadataMaterializationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> MaterializationTurn<CommitOutcome> {
        if self.staged.is_empty() {
            return self.read();
        }
        self.stage = CommitStage::Staged;
        let changes = self.staged.iter().flat_map(StagedJob::changes).collect();
        let records = (self.staged.iter())
            .filter_map(|job| job.row.clone())
            .collect();
        let stage = MetadataEffect::StageGraphs { changes, records };
        Ok(Next::Call(IoCall::from(Effect::Metadata(stage))))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<CommitOutcome> {
        match std::mem::replace(&mut self.stage, CommitStage::Read) {
            CommitStage::Staged => self.graphs_staged(result),
            CommitStage::Versions(mut graph) => {
                let links = result.child::<Links, DataLinkError>()?;
                graph.links = links.map_err(MetadataIriError::from)?;
                match graph.job.first {
                    true => self.store_graph(*graph),
                    false => self.read_links(graph, None),
                }
            }
            CommitStage::OldLinks(mut graph) => {
                let next = posting_keys(result, &mut graph.old_links)?;
                match next {
                    Some(after) => self.read_links(graph, Some(after)),
                    None => self.read_references(graph, None),
                }
            }
            CommitStage::OldReferences(mut graph) => {
                let (rows, next) = result.page()?;
                let document_id = graph.job.job.document_id;
                let rows = rows.into_iter();
                (graph.old_references).extend(rows.flat_map(|row| listed_rows(document_id, row)));
                match next {
                    Some(after) => self.read_references(graph, Some(after)),
                    None => self.store_graph(*graph),
                }
            }
            CommitStage::Read => self.rows_read(result.values()?),
            CommitStage::Opening(opening) => self.closings_read(opening, result),
            CommitStage::Aside(rows) => self.aside_read(rows, result.values()?),
            CommitStage::Links(changed) => {
                let (links, _) = result.page()?;
                if !links.is_empty() {
                    let changes = changed.into_iter();
                    let changes = changes.map(|id| link_change_entry(id, self.now_ms));
                    self.plan.writes.extend(changes);
                    self.plan.outcome.marked = true;
                }
                self.write()
            }
            CommitStage::Written => {
                result.done()?;
                self.delete()
            }
            CommitStage::Deleted => {
                result.done()?;
                self.done()
            }
        }
    }
}

impl CommitFinishOperation {
    #[cfg(test)]
    fn new(finished: Vec<FinishedMaterializationJob>) -> Self {
        let staged = Vec::new();
        Self::of_part(&SetPart { finished, staged }, GitNode::default())
    }

    fn of_part(part: &SetPart, node: GitNode) -> Self {
        Self {
            finished: part.finished.clone(),
            staged: part.staged.clone(),
            node,
            graphs: VecDeque::new(),
            created: BTreeSet::new(),
            documents: BTreeSet::new(),
            public: BTreeMap::new(),
            parked: BTreeSet::new(),
            captures: BTreeSet::new(),
            now_ms: 0,
            values: Vec::new(),
            openings: Vec::new(),
            opened: Vec::new(),
            aside: Vec::new(),
            plan: FinishPlan::default(),
            stage: CommitStage::Read,
        }
    }

    /// Takes the answers to the graphs and to the questions for their references. A refused graph
    /// left nothing behind, so its job fails in this commit.
    fn graphs_staged(&mut self, result: IoResult) -> MaterializationTurn<CommitOutcome> {
        let answers = match result.event()? {
            Event::Metadata(MetadataEvent::GraphsStaged { answers, .. }) => answers,
            Event::Metadata(MetadataEvent::Error { graph_iri, error }) => {
                return Err(MetadataMaterializationError::SetRefused { graph_iri, error });
            }
            other => {
                let event = other.label().to_string();
                return Err(MetadataMaterializationError::UnexpectedEvent(event));
            }
        };
        let mut answers = answers.into_iter();
        let mut alone = Vec::new();
        for job in std::mem::take(&mut self.staged) {
            let own = answers.by_ref().take(job.asked().0).collect();
            match job.answered(own, (&self.node, self.now_ms)) {
                StagedAnswer::Graph(graph) => {
                    self.created.insert(graph.job.job.document_id);
                    self.graphs.push_back(*graph);
                }
                StagedAnswer::Refused(finished) => self.finished.push(*finished),
                StagedAnswer::Alone(document_id) => alone.push(document_id),
            }
        }
        match alone.is_empty() {
            true => self.link(),
            false => Err(MetadataMaterializationError::DocumentsAlone(alone)),
        }
    }

    /// Makes the rows of the staged graphs, one document after another.
    fn link(&mut self) -> MaterializationTurn<CommitOutcome> {
        while let Some(mut graph) = self.graphs.pop_front() {
            if names_versions(&graph.links) {
                let links = std::mem::take(&mut graph.links);
                self.stage = CommitStage::Versions(Box::new(graph));
                let associate = AssociateVersionsOperation::new(links);
                return Ok(Next::Call(IoCall::child(associate)));
            }
            if !graph.job.first {
                return self.read_links(Box::new(graph), None);
            }
            self.finished.push(graph.stored(self.now_ms)?);
        }
        self.read()
    }

    /// Reads the postings the new ones replace, in the transaction, since an index rebuild may
    /// write them too.
    fn read_links(
        &mut self,
        graph: Box<StagedGraph>,
        after: Option<Key>,
    ) -> MaterializationTurn<CommitOutcome> {
        let space = (DOCUMENT_LINK_KEYSPACE, MATERIALIZATION_PAGE_SIZE);
        let page = posting_page(space, &graph, after);
        self.stage = CommitStage::OldLinks(graph);
        Ok(Next::Call(page))
    }

    fn read_references(
        &mut self,
        graph: Box<StagedGraph>,
        after: Option<Key>,
    ) -> MaterializationTurn<CommitOutcome> {
        let page = posting_page((DOCUMENT_IRI_KEYSPACE, LIST_PAGE), &graph, after);
        self.stage = CommitStage::OldReferences(graph);
        Ok(Next::Call(page))
    }

    fn store_graph(&mut self, graph: StagedGraph) -> MaterializationTurn<CommitOutcome> {
        self.finished.push(graph.stored(self.now_ms)?);
        self.link()
    }

    fn read(&mut self) -> MaterializationTurn<CommitOutcome> {
        self.stage = CommitStage::Read;
        for finished in &self.finished {
            let document_id = finished_document_id(finished);
            self.documents.insert(document_id);
            match finished {
                FinishedMaterializationJob::Completed(job) => {
                    if let Some(status) = job.status.as_ref().filter(|_| job.opens) {
                        let events = self.public.entry(document_id).or_default();
                        events.insert(status.event_id);
                    }
                    let captures = job.capture.is_some();
                    self.captures.extend(captures.then_some(document_id));
                }
                FinishedMaterializationJob::Parked { job, .. } => {
                    self.parked.insert((job.document_id, job.event_id));
                }
                FinishedMaterializationJob::Rescheduled { .. } => {}
            }
        }
        let created = (self.created.iter()).map(|document_id| lifecycle_read(*document_id));
        let statuses = self
            .documents
            .iter()
            .map(|document_id| status_read(*document_id));
        let records = (self.public.keys()).map(|document_id| record_read(*document_id));
        let dead_letters = (self.parked.iter()).map(|(document_id, event_id)| {
            let key = dead_letter_key(*document_id, *event_id);
            (DEAD_LETTER_KEYSPACE, key)
        });
        let sequences = (self.captures.iter()).map(|document_id| {
            let key = ByteView::from(document_id.to_bytes().to_vec());
            (CAPTURE_SEQUENCE_KEYSPACE, key)
        });
        let guards = created.chain(statuses).chain(records);
        let reads: Vec<_> = guards.chain(dead_letters).chain(sequences).collect();
        if reads.is_empty() {
            return self.plan(Vec::new());
        }
        Ok(Next::Call(IoCall::Read(reads)))
    }

    /// Takes out the closed documents that a finished save may open.
    fn rows_read(&mut self, mut values: Vec<Option<Value>>) -> MaterializationTurn<CommitOutcome> {
        let first = self.created.len() + self.documents.len();
        let rows = values.drain(first..first + self.public.len());
        for ((document_id, events), row) in std::mem::take(&mut self.public).into_iter().zip(rows) {
            let row = row.map(|row| postcard::from_bytes(&row)).transpose();
            let record: Option<MetadataRegistryRecord> = row.map_err(ConversionError::from)?;
            if record.as_ref().is_some_and(|record| record.public) {
                continue;
            }
            self.openings.push(Opening {
                document_id,
                record,
                placement: None,
                events,
                rule: OpeningRule::default(),
            });
        }
        self.values = values;
        self.next_opening()
    }

    fn next_opening(&mut self) -> MaterializationTurn<CommitOutcome> {
        match self.openings.pop() {
            Some(opening) => Ok(self.log_page(opening, None)),
            None => {
                let values = std::mem::take(&mut self.values);
                self.plan(values)
            }
        }
    }

    fn log_page(&mut self, opening: Opening, after: Option<Key>) -> Next<CommitOutcome> {
        let prefix = event_log_prefix(opening.document_id);
        self.stage = CommitStage::Opening(opening);
        Next::Call(IoCall::Page {
            space: EVENT_LOG_KEYSPACE,
            prefix,
            after,
            limit: OPENING_PAGE_SIZE,
        })
    }

    fn closings_read(
        &mut self,
        mut opening: Opening,
        result: IoResult,
    ) -> MaterializationTurn<CommitOutcome> {
        let (rows, next) = result.page()?;
        for (_, value) in rows {
            let event: MetadataEventRecord =
                postcard::from_bytes(&value).map_err(ConversionError::from)?;
            opening.placement = Some(event.record.placement);
            opening.rule.take(event, |id| opening.events.contains(&id));
        }
        if next.is_some() {
            return Ok(self.log_page(opening, next));
        }
        if !opening.rule.opens() {
            return self.next_opening();
        }
        match (opening.record, opening.placement) {
            (Some(mut record), _) => {
                record.public = true;
                self.opened.push(record);
                self.next_opening()
            }
            // No later commit of the graph lets readers in, so the entry has to come back open.
            (None, Some(placement)) => {
                let key = left_record_key(&placement, opening.document_id);
                let hidden = hidden_record_row(opening.document_id);
                let rows = [(LEFT_RECORD_KEYSPACE, key), hidden];
                self.stage = CommitStage::Aside(rows.clone());
                Ok(Next::Call(IoCall::Read(rows.to_vec())))
            }
            (None, None) => self.next_opening(),
        }
    }

    fn aside_read(
        &mut self,
        rows: [(&'static str, Key); 2],
        values: Vec<Option<Value>>,
    ) -> MaterializationTurn<CommitOutcome> {
        for ((space, key), value) in rows.into_iter().zip(values) {
            let left = value.map(|value| postcard::from_bytes(&value)).transpose();
            let left: Option<MetadataRegistryRecord> = left.map_err(ConversionError::from)?;
            if let Some(mut record) = left.filter(|record| !record.public) {
                record.public = true;
                let bytes = postcard::to_allocvec(&record).map_err(ConversionError::from)?;
                self.aside.push((space, key, bytes.into()));
            }
        }
        self.next_opening()
    }

    fn plan(&mut self, values: Vec<Option<Value>>) -> MaterializationTurn<CommitOutcome> {
        let mut values = values.into_iter();
        let mut deleted = Vec::new();
        for (document_id, value) in self.created.iter().zip(values.by_ref()) {
            deleted.extend(is_final(value)?.then_some(*document_id));
        }
        if !deleted.is_empty() {
            return Err(MetadataMaterializationError::DocumentsMoved(deleted));
        }
        let mut snapshot = HashMap::new();
        for (document_id, value) in self.documents.iter().zip(values.by_ref()) {
            if let Some(status) = decode_status(value)? {
                snapshot.insert(*document_id, status);
            }
        }
        let mut parked = HashMap::new();
        for (target, value) in self.parked.iter().zip(values.by_ref()) {
            if let Some(record) = value.and_then(|value| postcard::from_bytes(&value).ok()) {
                parked.insert(*target, record);
            }
        }
        let mut sequences = HashMap::new();
        for (document_id, value) in self.captures.iter().zip(values) {
            let next = value.map(|value| <[u8; 8]>::try_from(&value[..]));
            let next = next.transpose().map_err(ConversionError::from)?;
            sequences.insert(*document_id, next.map(u64::from_be_bytes));
        }
        let finished = std::mem::take(&mut self.finished);
        let counted = (self.now_ms, sequences);
        let opened = std::mem::take(&mut self.opened);
        let (plan, changed) = plan_rows(finished, &snapshot, opened, &parked, counted)?;
        self.plan = plan;
        self.plan.writes.append(&mut self.aside);
        if changed.is_empty() {
            return self.write();
        }
        // Linked repositories learn of the change in the same commit as the new status. The read is
        // a part of it, so a first link stored meanwhile makes the commit run again.
        self.stage = CommitStage::Links(changed);
        Ok(Next::Call(IoCall::Page {
            space: REPOSITORY_LINK_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: 1,
        }))
    }

    fn write(&mut self) -> MaterializationTurn<CommitOutcome> {
        let writes = std::mem::take(&mut self.plan.writes);
        if writes.is_empty() {
            return self.delete();
        }
        self.stage = CommitStage::Written;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn delete(&mut self) -> MaterializationTurn<CommitOutcome> {
        let deletes = std::mem::take(&mut self.plan.deletes);
        if deletes.is_empty() {
            return self.done();
        }
        self.stage = CommitStage::Deleted;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }

    fn done(&mut self) -> MaterializationTurn<CommitOutcome> {
        Ok(Next::Done(std::mem::take(&mut self.plan.outcome)))
    }
}

/// The next page of the rows that name the postings of a document, at most `limit` of them.
fn posting_page(
    (space, limit): (&'static str, usize),
    graph: &StagedGraph,
    after: Option<Key>,
) -> IoCall {
    IoCall::Page {
        space,
        prefix: Key::from(graph.job.job.document_id.to_bytes().to_vec()),
        after,
        limit,
    }
}

/// Adds the posting keys of a page, which follow the document in the row keys, to `keys`.
fn posting_keys(result: IoResult, keys: &mut Vec<Vec<u8>>) -> Result<Option<Key>, IoError> {
    let (rows, next) = result.page()?;
    let postings = rows.iter().filter_map(|(key, _)| key.get(16..));
    keys.extend(postings.map(<[u8]>::to_vec));
    Ok(next)
}

// A status planned earlier in this chunk is newer than the snapshot, so it is
// what later jobs of the same document must be judged against.
fn guard_status<'a>(
    snapshot: &'a HashMap<Ulid, MaterializationStatusRecord>,
    planned: &'a HashMap<Ulid, MaterializationStatusRecord>,
    document_id: Ulid,
) -> Option<&'a MaterializationStatusRecord> {
    planned
        .get(&document_id)
        .or_else(|| snapshot.get(&document_id))
}

fn finished_document_id(finished: &FinishedMaterializationJob) -> Ulid {
    match finished {
        FinishedMaterializationJob::Completed(job) => job
            .status
            .as_ref()
            .map(|status| status.document_id)
            .unwrap_or_else(|| {
                job_key_target(&job.job_key)
                    .map(|(document_id, _)| document_id)
                    .unwrap_or_else(Ulid::nil)
            }),
        FinishedMaterializationJob::Rescheduled { job, .. }
        | FinishedMaterializationJob::Parked { job, .. } => job.document_id,
    }
}

// A re-parked job keeps its park count so its requeue backoff keeps growing instead of
// restarting at the base delay.
fn parked_dead_letter(
    job: &MetadataMaterializationRecord,
    status: &MaterializationStatusRecord,
    previous: Option<&DeadLetterRecord>,
    now_ms: u64,
) -> DeadLetterRecord {
    let parks = previous
        .map_or(job.parks, |previous| previous.parks.max(job.parks))
        .saturating_add(1);
    DeadLetterRecord {
        job: job.clone(),
        last_error: status.last_error.clone().unwrap_or_default(),
        parked_at_ms: now_ms,
        parks,
        requeue_at_ms: now_ms.saturating_add(requeue_after_ms(parks)),
    }
}

/// Delay before a job that waits on a missing dependency is checked again; after 30 attempts the
/// wait grows to five minutes.
fn waiting_delay_ms(attempts: u32) -> u64 {
    let cap = if attempts > 30 { 300_000 } else { 2_000 };
    let base = Duration::from_millis(RETRY_BASE_MS);
    let delay = capped_backoff(base, Duration::from_millis(cap), attempts, 0);
    u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)
}

/// What the jobs of a run do beside their graph and rows.
#[derive(Clone, Copy, Debug, PartialEq)]
struct JobMode {
    /// Whether this node has a Git store that takes a snapshot of each graph.
    captures: bool,
    /// Whether the finish stages the graphs of the jobs.
    stages: bool,
}

impl Default for JobMode {
    fn default() -> Self {
        Self {
            captures: true,
            stages: false,
        }
    }
}

#[derive(Debug, Default, PartialEq)]
struct ProcessedMaterializationJob {
    finished: Option<FinishedMaterializationJob>,
    staged: Option<StagedJob>,
    craqle_elapsed: Duration,
    attempted: bool,
    stop_group: bool,
    /// The document's raw state cache, advanced by a materialized event.
    cache: RawStateCache,
}

impl ProcessedMaterializationJob {
    fn completed(job: CompletedMaterializationJob, craqle_elapsed: Duration) -> Self {
        Self {
            finished: Some(FinishedMaterializationJob::Completed(job)),
            craqle_elapsed,
            attempted: true,
            ..Self::default()
        }
    }

    // The next event of the document finds this graph only after the commit.
    fn staged(job: StagedJob) -> Self {
        Self {
            staged: Some(job),
            attempted: true,
            stop_group: true,
            ..Self::default()
        }
    }

    // Rescheduled and parked jobs both stop the group so later events for the
    // same document do not apply out of order this batch.
    fn deferred(finished: FinishedMaterializationJob, craqle_elapsed: Duration) -> Self {
        Self {
            finished: Some(finished),
            craqle_elapsed,
            attempted: true,
            stop_group: true,
            ..Self::default()
        }
    }
}

// Jobs that exhaust the failure budget park as a dead letter; others reschedule with backoff.
// The resulting row writes and deletes are folded into the per-batch finish txn.
fn defer_materialization_job(
    job_key: &[u8],
    job: &MetadataMaterializationRecord,
    event: &MetadataEventRecord,
    error: &MetadataMaterializationError,
    now_ms: u64,
) -> FinishedMaterializationJob {
    let application_failure = matches!(
        materialization_failure_kind(error),
        MaterializationFailureKind::Application
    );
    let failures = job.failures.saturating_add(u32::from(application_failure));
    let message = error.to_string();
    if failures >= MATERIALIZATION_MAX_FAILURES {
        FinishedMaterializationJob::Parked {
            job_key: job_key.to_vec(),
            job: job.clone(),
            status: materialization_failure_status(job, event, (message, failures), true, now_ms),
            merge: merges(event),
        }
    } else {
        FinishedMaterializationJob::Rescheduled {
            job_key: job_key.to_vec(),
            job: job.clone(),
            status: materialization_failure_status(job, event, (message, failures), false, now_ms),
            waiting: matches!(
                error,
                MetadataMaterializationError::Metadata(MetadataError::MissingDependencies(_))
            ),
            merge: merges(event),
        }
    }
}

#[derive(Debug, PartialEq)]
enum GroupStage {
    Load,
    Older(Vec<u8>, MetadataMaterializationRecord),
    Job(Ulid),
}

/// Materializes one document's due jobs in event order. It stops at the first job that must
/// wait, and keeps a failure as the group's error beside the jobs it already finished.
#[derive(Debug, PartialEq)]
struct JobGroupOperation {
    jobs: VecDeque<(Vec<u8>, MetadataMaterializationRecord)>,
    node: GitNode,
    mode: JobMode,
    group: GroupJobs,
    advanced: BTreeSet<Ulid>,
    cache: RawStateCache,
    outcome: MaterializationGroupOutcome,
    stage: GroupStage,
    now_ms: u64,
}

impl Operation for JobGroupOperation {
    type Output = MaterializationGroupOutcome;
    type Error = MetadataMaterializationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> MaterializationTurn<MaterializationGroupOutcome> {
        let Some(document_id) = self.jobs.front().map(|(_, job)| job.document_id) else {
            return self.done();
        };
        Ok(Next::Call(IoCall::child(GroupJobsOperation::new(
            document_id,
        ))))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<MaterializationGroupOutcome> {
        match self.step(result) {
            Err(error) => {
                self.outcome.error = Some(error);
                self.done()
            }
            turn => turn,
        }
    }
}

impl JobGroupOperation {
    fn new(jobs: ScannedJobs, node: GitNode) -> Self {
        Self {
            jobs: jobs.into(),
            node,
            mode: JobMode::default(),
            group: GroupJobs::default(),
            advanced: BTreeSet::new(),
            cache: RawStateCache::default(),
            outcome: MaterializationGroupOutcome::default(),
            stage: GroupStage::Load,
            now_ms: 0,
        }
    }

    fn with_mode(mut self, mode: JobMode) -> Self {
        self.mode = mode;
        self
    }

    fn done(&mut self) -> MaterializationTurn<MaterializationGroupOutcome> {
        Ok(Next::Done(std::mem::take(&mut self.outcome)))
    }

    fn job(&mut self) -> MaterializationTurn<MaterializationGroupOutcome> {
        let Some((job_key, job)) = self.jobs.pop_front() else {
            return self.done();
        };
        let pending = older_candidates(&self.group, &job, &self.advanced);
        if pending.is_empty() {
            return self.run(job_key, job);
        }
        self.stage = GroupStage::Older(job_key, job);
        Ok(Next::Call(IoCall::child(OlderJobOperation::new(pending))))
    }

    fn run(
        &mut self,
        job_key: Vec<u8>,
        job: MetadataMaterializationRecord,
    ) -> MaterializationTurn<MaterializationGroupOutcome> {
        self.stage = GroupStage::Job(job.event_id);
        let status = self.group.status.clone();
        let cache = std::mem::take(&mut self.cache);
        let unbuilt = (self.group.pending.iter()).map(|pending| pending.event_id);
        let unbuilt = unbuilt.filter(|id| !self.advanced.contains(id)).collect();
        let mut run =
            MaterializationJobOperation::new((job_key, job), status, cache, self.node.clone());
        run.unbuilt = unbuilt;
        Ok(Next::Call(IoCall::child(run.with_mode(self.mode))))
    }

    fn step(&mut self, result: IoResult) -> MaterializationTurn<MaterializationGroupOutcome> {
        match std::mem::replace(&mut self.stage, GroupStage::Load) {
            GroupStage::Load => {
                self.group = result.child::<GroupJobs, MetadataMaterializationError>()??;
                self.job()
            }
            GroupStage::Older(job_key, job) => {
                let older = result
                    .child::<Option<MetadataMaterializationRecord>, MetadataMaterializationError>(
                    )??;
                match older {
                    None => self.run(job_key, job),
                    // A new try may lie behind more jobs of its document than one scan reads.
                    Some(older) if older.due_at_ms <= self.now_ms => {
                        self.jobs.push_front((job_key, job));
                        self.run(materialization_job_key(&older).to_vec(), older)
                    }
                    Some(_) => self.done(),
                }
            }
            GroupStage::Job(event_id) => {
                let processed = result
                    .child::<ProcessedMaterializationJob, MetadataMaterializationError>()??;
                self.cache = processed.cache;
                let outcome = &mut self.outcome;
                outcome.craqle_elapsed =
                    (outcome.craqle_elapsed).saturating_add(processed.craqle_elapsed);
                if processed.attempted {
                    outcome.processed = outcome.processed.saturating_add(1);
                }
                if let Some(finished) = processed.finished {
                    if matches!(finished, FinishedMaterializationJob::Completed(_)) {
                        self.advanced.insert(event_id);
                    }
                    outcome.finished.push(finished);
                }
                outcome.staged = processed.staged;
                let stored = outcome.staged.is_some()
                    || matches!(
                        outcome.finished.last(),
                        Some(FinishedMaterializationJob::Completed(_))
                    );
                if processed.stop_group && stored {
                    outcome.rest = std::mem::take(&mut self.jobs).into();
                }
                if processed.stop_group {
                    return self.done();
                }
                self.job()
            }
        }
    }
}

/// Everything a document's group needs to order its own events: its queued jobs
/// and its status, loaded once instead of once per event.
#[derive(Debug, Default, PartialEq)]
struct GroupJobs {
    pending: Vec<MetadataMaterializationRecord>,
    status: Option<MaterializationStatusRecord>,
}

#[derive(Debug, PartialEq)]
enum LoadStage {
    Status,
    Page,
    Delete,
}

// The sidecar keyspace is per-document and event-ordered, so this costs one
// prefix scan plus one status read for the whole group.
#[derive(Debug, PartialEq)]
struct GroupJobsOperation {
    document_id: Ulid,
    group: GroupJobs,
    malformed: Vec<SettledRow>,
    stage: LoadStage,
}

impl Operation for GroupJobsOperation {
    type Output = GroupJobs;
    type Error = MetadataMaterializationError;

    fn first(&mut self) -> MaterializationTurn<GroupJobs> {
        Ok(Next::Call(IoCall::Read(vec![status_read(
            self.document_id,
        )])))
    }

    fn next(&mut self, result: IoResult) -> MaterializationTurn<GroupJobs> {
        match self.stage {
            LoadStage::Status => {
                self.group.status = decode_status(result.value()?)?;
                self.page(None)
            }
            LoadStage::Page => {
                let (rows, next) = result.page()?;
                for (key, value) in rows {
                    match postcard::from_bytes::<MetadataMaterializationRecord>(&value) {
                        Ok(job) if job.document_id == self.document_id => {
                            self.group.pending.push(job)
                        }
                        Ok(_) => {}
                        Err(error) => {
                            warn!(error = %error, key = ?key.to_vec(), "Deleting malformed metadata materialization document job");
                            self.malformed.push(SettledRow {
                                space: DOCUMENT_JOB_KEYSPACE,
                                key,
                                seen: value,
                                write: None,
                            });
                        }
                    }
                }
                if let Some(after) = next {
                    return self.page(Some(after));
                }
                if self.malformed.is_empty() {
                    return self.loaded();
                }
                self.stage = LoadStage::Delete;
                let settle = SettleRowsOperation::new(std::mem::take(&mut self.malformed));
                Ok(Next::Call(settle.into_call()))
            }
            LoadStage::Delete => {
                result.child::<(), IoError>()??;
                self.loaded()
            }
        }
    }
}

impl GroupJobsOperation {
    fn new(document_id: Ulid) -> Self {
        Self {
            document_id,
            group: GroupJobs::default(),
            malformed: Vec::new(),
            stage: LoadStage::Status,
        }
    }

    fn page(&mut self, after: Option<Key>) -> MaterializationTurn<GroupJobs> {
        self.stage = LoadStage::Page;
        Ok(Next::Call(IoCall::Page {
            space: DOCUMENT_JOB_KEYSPACE,
            prefix: Key::from(document_job_prefix(self.document_id)),
            after,
            limit: MATERIALIZATION_PAGE_SIZE,
        }))
    }

    fn loaded(&mut self) -> MaterializationTurn<GroupJobs> {
        let mut group = std::mem::take(&mut self.group);
        group.pending.sort_by_key(|job| job.event_id);
        Ok(Next::Done(group))
    }
}

/// A change runs under the fence of its graph. What a job reads of it is for its own rows, so it
/// also reads a hidden graph.
fn graph_call(effect: MetadataEffect) -> Next<ProcessedMaterializationJob> {
    Next::Call(match effect.mutates_graph() {
        true => metadata_call(effect),
        false => IoCall::from(Effect::Metadata(effect)),
    })
}

/// The graph store's answer to one metadata effect; an error answer is the effect's failure.
fn graph_event(result: IoResult) -> Result<MetadataEvent, MetadataMaterializationError> {
    match result.event()? {
        Event::Metadata(MetadataEvent::Error { error, .. }) => Err(error.into()),
        Event::Metadata(answer) => Ok(answer),
        other => Err(MetadataMaterializationError::UnexpectedEvent(
            other.label().to_string(),
        )),
    }
}

fn unexpected(answer: MetadataEvent) -> MetadataMaterializationError {
    MetadataMaterializationError::UnexpectedEvent(Event::Metadata(answer).label().to_string())
}

fn event_policy(event: &MetadataEventRecord) -> MetadataGraphPolicy {
    MetadataGraphPolicy {
        public: event.record.public,
        permission_paths: vec![event.record.permission_path.clone()],
    }
    .normalized()
}

fn status_read(document_id: Ulid) -> (&'static str, Key) {
    let key = materialization_status_key(document_id);
    (MATERIALIZATION_STATUS_KEYSPACE, key)
}

fn record_read(document_id: Ulid) -> (&'static str, Key) {
    (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id))
}

fn lifecycle_read(document_id: Ulid) -> (&'static str, Key) {
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    (GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(&graph_iri))
}

/// Whether a lifecycle row says that its graph is gone for good; a graph without one is not.
fn is_final(value: Option<Value>) -> Result<bool, ConversionError> {
    let record = value.map(|value| postcard::from_bytes::<GraphLifecycleRecord>(&value));
    Ok(record.transpose()?.is_some_and(|record| record.is_final()))
}

fn sidecar_read(document_id: Ulid, event_id: Ulid) -> (&'static str, Key) {
    let key = document_job_key(document_id, event_id);
    (DOCUMENT_JOB_KEYSPACE, key)
}

fn decode_status(value: Option<Value>) -> Result<Option<Status>, MetadataMaterializationError> {
    let status = value.map(|value| postcard::from_bytes(&value)).transpose();
    Ok(status.map_err(ConversionError::from)?)
}

/// The create event a job materializes, read from the event log row for its key.
fn logged_event(
    document_id: Ulid,
    event_id: Ulid,
    value: Option<Value>,
) -> Result<MetadataEventRecord, MetadataMaterializationError> {
    let Some(value) = value else {
        return Err(MetadataMaterializationError::CreateEventMissing {
            document_id,
            event_id,
        });
    };
    let event: MetadataEventRecord = postcard::from_bytes(&value).map_err(ConversionError::from)?;
    if event.record.document_id != document_id || event.event_id != event_id {
        return Err(MetadataMaterializationError::UnexpectedEvent(format!(
            "metadata event log key mismatch for {document_id}/{event_id}"
        )));
    }
    Ok(event)
}

fn job_obsolescence(
    status: Option<&MaterializationStatusRecord>,
    job: &MetadataMaterializationRecord,
) -> MaterializationJobObsolescence {
    let Some(status) = status else {
        return MaterializationJobObsolescence::Live;
    };
    if status_obsoletes_job(status, job) {
        return MaterializationJobObsolescence::Final;
    }
    if status.event_id == job.event_id && status.attempts > job.attempts {
        return MaterializationJobObsolescence::RetryAdvanced;
    }
    MaterializationJobObsolescence::Live
}

fn status_is_final(status: &MaterializationStatusRecord) -> bool {
    matches!(
        status.state,
        MaterializationState::Materialized | MaterializationState::Failed
    )
}

/// Batches and checkpoints merge by dot, in any order and more than once.
fn merges(event: &MetadataEventRecord) -> bool {
    matches!(
        event.payload,
        MetadataEventPayload::ApplyBatch { .. } | MetadataEventPayload::Checkpoint { .. }
    )
}

fn status_obsoletes_job(
    status: &MaterializationStatusRecord,
    job: &MetadataMaterializationRecord,
) -> bool {
    status.event_id >= job.event_id && status_is_final(status)
}

fn retry_already_advanced(
    status: &MaterializationStatusRecord,
    job: &MetadataMaterializationRecord,
) -> bool {
    status_obsoletes_job(status, job)
        || (status.event_id == job.event_id && status.attempts > job.attempts)
}

/// Whether the status moved past the job; only a retry of the same event does for a merge.
fn job_superseded(
    status: &MaterializationStatusRecord,
    job: &MetadataMaterializationRecord,
    merge: bool,
) -> bool {
    if merge {
        status.event_id == job.event_id && status.attempts > job.attempts
    } else {
        retry_already_advanced(status, job)
    }
}

fn should_write_final(
    current: Option<&MaterializationStatusRecord>,
    next: &MaterializationStatusRecord,
) -> bool {
    !current.is_some_and(|current| {
        current.event_id > next.event_id
            || (current.event_id == next.event_id && current.attempts >= next.attempts)
            || (current.event_id == next.event_id && status_is_final(current))
    })
}

fn should_write_retry(
    current: Option<&MaterializationStatusRecord>,
    next: &MaterializationStatusRecord,
) -> bool {
    !current.is_some_and(|current| {
        current.event_id > next.event_id
            || retry_already_advanced(
                current,
                &MetadataMaterializationRecord {
                    document_id: next.document_id,
                    event_id: next.event_id,
                    due_at_ms: 0,
                    attempts: next.attempts,
                    failures: next.failures,
                    parks: 0,
                },
            )
    })
}

#[cfg(test)]
#[path = "materialization_queue_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "queue_calls.rs"]
mod call_tests;

#[cfg(test)]
#[path = "set_tests.rs"]
mod set_tests;
