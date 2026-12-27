//! Drains due blob replication jobs, retries failed ones and keeps the scan cursor.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id_mint::IdMint;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, SystemTime};

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::errors::ConversionError;
use aruna_core::events::{Event, GroupEvent, GroupResult};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    NODE_STATE_KEYSPACE, RELATIONSHIP_OUT_KEYSPACE, REPLICATION_JOB_KEYSPACE,
    REPLICATION_OBLIGATION_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode, boxed_suboperation};
use aruna_core::row_plan::{PlanOperation, PlanRows, PlanStop, Planned, RowPlan};
use aruna_core::rows::{SettleRowsOperation, SettledRow, outside_answer, outside_call, read_row};
use aruna_core::structs::execution::notification_watch::{
    WatchEvent, WatchEventDetail, WatchEventKind, schedule_watch_drain, watch_event_entry,
    watch_resource_path,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::replication::ReplicationFailure;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::sync_relationship::{
    ReferenceHandling, SyncMode, SyncRelationship, SyncState, sync_relationship_key,
};
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::types::{GroupId, Key, Value};
use byteview::ByteView;
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};
use ulid::Ulid;

use super::catch_up::{
    BOOTSTRAP_POLL, BootstrapWaitingOperation, CatchUpCursors, ProcessBootstrapOperation, Waited,
};
use super::members::{BoundRecord, BoundRecordOperation, RecordError, member_publication};
use super::obligations::{LiveRepairResult, ProcessObligationsOperation};
use super::page::PAGE_RECORDS;
use super::page::deliver::{DeliverPagesOperation, PageReport, PageTransport, pageable};
use super::parking::{PARKED_DUE, ParkJobOperation};
use super::plaintext::{HolderCheckOperation, PlaintextError, job_consent, relationship_consent};
use super::queue::{BlobQueueError, settled_job};
use super::retire::{BlobJobOutcome, RetireJobOperation, resume_row};
use super::source_rules::SourceAuthOperation;
use super::version_replication::{
    ReplicateScopeError, ReplicateScopeOperation, ReplicateScopeResult, ScopeResume,
    SourceAuthorization, SourceAuthorizationError,
};
use crate::replication::mirror_repair::SyncMirrorError;
use crate::replication::mirror_repair::kick::KickRepairOperation;
use crate::replication::mirror_repair::status::StoreStatusOperation;
use crate::replication::sync_relationship::{ACCESS_DENIED, ACCOUNT_DEACTIVATED};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::structs::storage::replication_queue::MemberTarget;
use aruna_core::structs::storage::replication_queue::ReplicateScopeTarget;
use aruna_core::structs::storage::replication_queue::{
    BlobJobRecord, blob_job_entry, blob_job_key, blob_job_preferred, merge_due_job,
    validate_sync_key,
};
use aruna_ops_identity::groups::routing::{QuotaOperation, RoutingInputsError};
use aruna_ops_identity::placement::policy::gate::{GateContext, GateContextError, GateOperation};
use aruna_ops_identity::queue_backoff::{due_after, min_due_at, retry_delay_ms};
use aruna_ops_identity::users::install_account::{read_user_call, read_user_result};

const REPLICATION_BATCH_SIZE: usize = 64;

/// Single jobs one drain runs at once; clashing jobs still wait their turn.
const PARALLEL_JOBS: usize = 4;

/// How long a window waits before a further round checks the queue.
const ROUND_DELAY: Duration = Duration::from_secs(2);

pub(super) const REPLICATION_CURSOR_KEY: &[u8] = b"blob_replication_cursor";

pub const REPLICATION_RETRY_AFTER: Duration = Duration::from_secs(1);

type Turn<T> = Result<Next<T>, BlobQueueError>;
type Job = (Vec<u8>, BlobJobRecord);
/// This node and its realm, where it serves one.
type Serving = Option<(NodeId, RealmId)>;
type Relationships = HashMap<(String, Ulid), SyncRelationship>;

type BatchTurn = Turn<BlobDrainResult>;

/// A source check that ended without a usable authorization, with the bucket's group if known.
pub(super) type SourceRefusal = (SourceAuthorizationError, Option<GroupId>);

type JobResult = Result<BlobJobOutcome, String>;

type JobTurn = Turn<JobResult>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobDrainResult {
    pub processed: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub has_more_due: bool,
    pub next_due_after: Option<Duration>,
    /// Where the next drain's bootstrap work goes on; the input keeps it for that drain.
    pub catch_up: CatchUpCursors,
}

#[derive(Debug, PartialEq)]
pub(super) struct BlobJobScan {
    pub(super) jobs: Vec<Job>,
    /// The generation the scan started in.
    generation: u64,
    pub(super) has_more_due: bool,
    next_due_ms: Option<u64>,
    pub(super) next_cursor: ReplicationScanCursor,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct ReplicationScanCursor {
    pub(super) generation: u64,
    pub(super) after: Option<Vec<u8>>,
    #[serde(rename = "next_due_at_ms")]
    pub(super) next_due_ms: Option<u64>,
}

/// Sets the drain's timer from the queue when the node starts.
#[derive(Debug, Default, PartialEq)]
pub struct RestoreDrainOperation {
    setting: bool,
}

impl Operation for RestoreDrainOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(Next::Call(IoCall::child(NextTimerOperation::new())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.setting {
            if let Event::Task(TaskEvent::Error { message, .. }) = result.event()? {
                warn!(message = %message, "Failed to restore blob replication timer");
            }
            return Ok(Next::Done(()));
        }
        match result.child::<Option<Duration>, BlobQueueError>()? {
            Ok(None) => Ok(Next::Done(())),
            Ok(Some(after)) => {
                self.setting = true;
                let timer = Effect::Task(TaskEffect::ResetTimer {
                    key: TaskKey::DrainReplicationQueue,
                    after,
                });
                Ok(Next::Call(timer.into()))
            }
            Err(error) => {
                warn!(error = ?error, "Failed to scan blob replication jobs");
                Ok(Next::Done(()))
            }
        }
    }
}

/// When the drain must run next, from the obligations, bootstraps and due jobs.
#[derive(Debug, PartialEq)]
pub struct NextTimerOperation {
    now_ms: u64,
    step: TimerStep,
}

#[derive(Debug, PartialEq)]
enum TimerStep {
    Obligations,
    Bootstrap,
    Scan,
    Cursor(Option<Duration>),
}

impl Operation for NextTimerOperation {
    type Output = Option<Duration>;
    type Error = BlobQueueError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Option<Duration>> {
        Ok(Next::Call(IoCall::Page {
            space: REPLICATION_OBLIGATION_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: None,
            limit: 1,
        }))
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<Duration>> {
        match std::mem::replace(&mut self.step, TimerStep::Scan) {
            TimerStep::Obligations => {
                if !result.page()?.0.is_empty() {
                    return Ok(Next::Done(Some(Duration::ZERO)));
                }
                self.step = TimerStep::Bootstrap;
                Ok(Next::Call(IoCall::child(BootstrapWaitingOperation)))
            }
            TimerStep::Bootstrap => {
                if result.child::<bool, IoError>()?.unwrap_or(false) {
                    return Ok(Next::Done(Some(Duration::ZERO)));
                }
                let scan = ScanJobsOperation::new(self.now_ms, 1);
                Ok(Next::Call(IoCall::child(scan)))
            }
            TimerStep::Scan => {
                let scan = result.child::<BlobJobScan, BlobQueueError>()??;
                if !scan.jobs.is_empty() {
                    return Ok(Next::Done(Some(Duration::ZERO)));
                }
                let after = match scan.has_more_due {
                    true => Some(Duration::ZERO),
                    false => (scan.next_due_ms).map(|due| due_after(self.now_ms, due)),
                };
                self.advance(scan.next_cursor, after)
            }
            TimerStep::Cursor(after) => {
                result.child::<(), BlobQueueError>()??;
                Ok(Next::Done(after))
            }
        }
    }
}

impl NextTimerOperation {
    pub fn new() -> Self {
        Self {
            now_ms: 0,
            step: TimerStep::Obligations,
        }
    }

    fn advance(
        &mut self,
        cursor: ReplicationScanCursor,
        after: Option<Duration>,
    ) -> Turn<Option<Duration>> {
        self.step = TimerStep::Cursor(after);
        let advance = AdvanceCursorOperation::new(cursor);
        Ok(Next::Call(IoCall::child(advance)))
    }
}

impl Default for NextTimerOperation {
    fn default() -> Self {
        Self::new()
    }
}

/// One drain: runs one round up front, then drives single jobs in a window up to `PARALLEL_JOBS`
/// while further rounds keep picking up obligations, bootstraps, pages and free singles.
#[derive(Debug, PartialEq)]
pub struct ProcessBatchOperation<T> {
    catch_up: CatchUpCursors,
    now_ms: u64,
    transport: T,
    routing: NodeRouting,
    serving: Serving,
    started_ms: u64,
    scan_ms: u64,
    step: BatchStep,
    repair: LiveRepairResult,
    bootstrap: bool,
    next_due_ms: Option<u64>,
    has_more_due: bool,
    job_count: usize,
    oldest_lag_ms: u64,
    batch: SingleBatch,
    /// Window member index of the ticking delay, of the running further round, and of the write
    /// that moves the cursor back to the start for the due jobs a round left out.
    delay: Option<usize>,
    round: Option<usize>,
    rewind: Option<usize>,
    left_out: bool,
    generation: u64,
    failure: Option<BlobQueueError>,
    succeeded: usize,
    failed: usize,
}

#[derive(Debug, PartialEq)]
enum BatchStep {
    First,
    Window,
}

impl<T: PageTransport> Operation for ProcessBatchOperation<T> {
    type Output = BlobDrainResult;
    type Error = BlobQueueError;

    fn first(&mut self) -> BatchTurn {
        self.started_ms = self.now_ms;
        let round = self.next_round(Vec::new(), REPLICATION_BATCH_SIZE);
        Ok(Next::Call(IoCall::child(round)))
    }

    fn next(&mut self, result: IoResult) -> BatchTurn {
        match std::mem::replace(&mut self.step, BatchStep::Window) {
            BatchStep::First => {
                let output = result.child::<RoundOutput, BlobQueueError>()??;
                self.first_round(output)
            }
            BatchStep::Window => match result {
                IoResult::Group(event) => self.window_event(event),
                other => Err(BlobQueueError::UnexpectedEvent(other.label().to_string())),
            },
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

impl<T: PageTransport> ProcessBatchOperation<T> {
    pub fn new(transport: T, routing: NodeRouting, serving: Serving) -> Self {
        Self {
            catch_up: CatchUpCursors::default(),
            now_ms: 0,
            transport,
            routing,
            serving,
            started_ms: 0,
            scan_ms: 0,
            step: BatchStep::First,
            repair: LiveRepairResult::default(),
            bootstrap: false,
            next_due_ms: None,
            has_more_due: false,
            job_count: 0,
            oldest_lag_ms: 0,
            batch: SingleBatch::default(),
            delay: None,
            round: None,
            rewind: None,
            left_out: false,
            generation: 0,
            failure: None,
            succeeded: 0,
            failed: 0,
        }
    }

    /// Goes on with the bootstrap work where the previous drain left it.
    pub fn with_catch_up(mut self, cursors: CatchUpCursors) -> Self {
        self.catch_up = cursors;
        self
    }

    fn next_round(&self, busy: Vec<JobLock>, single_room: usize) -> DrainRoundOperation<T> {
        DrainRoundOperation::new(
            self.transport.clone(),
            self.serving,
            self.catch_up.clone(),
            (busy, single_room),
            self.now_ms,
        )
    }

    fn job_members(&self, jobs: Vec<Job>) -> Vec<Effect> {
        (jobs.into_iter())
            .map(|job| {
                let run =
                    DeliverJobOperation::new(job, self.routing.clone(), self.serving, self.now_ms);
                Effect::SubOperation(boxed_suboperation(run, |result| {
                    Event::Child(ChildOutcome::new(result))
                }))
            })
            .collect()
    }

    fn window_call(&self, members: Vec<Effect>) -> IoCall {
        IoCall::Group(EffectGroup {
            members,
            // Room for one delay or further round alongside up to `PARALLEL_JOBS` running jobs.
            limit: PARALLEL_JOBS + 1,
            form: GroupForm::Window,
        })
    }

    fn record_done(&mut self, done: SingleDone) {
        self.succeeded = self.succeeded.saturating_add(done.succeeded);
        self.failed = self.failed.saturating_add(done.failed);
        self.has_more_due |= done.has_more_due;
        if let Some(due_at_ms) = done.next_due_ms {
            self.next_due_ms = min_due_at(self.next_due_ms, due_at_ms);
        }
    }

    fn absorb_round(&mut self, output: RoundOutput, further: bool) {
        if further && (output.jobs > 0 || output.repair.processed > 0) {
            info!(
                event = "pipeline.blob_replication.round",
                jobs = output.jobs,
                repaired_obligations = output.repair.processed,
                repaired_jobs = output.repair.queued,
                succeeded = output.succeeded,
                failed = output.failed,
                scan_ms = output.scan_ms,
                oldest_lag_ms = output.oldest_lag_ms,
                has_more_due = output.has_more_due,
                "Blob replication further round"
            );
        }
        self.repair.processed = self
            .repair
            .processed
            .saturating_add(output.repair.processed);
        self.repair.queued = self.repair.queued.saturating_add(output.repair.queued);
        self.repair.has_more |= output.repair.has_more;
        self.left_out |= output.left_out;
        self.generation = output.generation;
        self.bootstrap = output.bootstrap;
        self.catch_up = output.catch_up;
        self.job_count = self.job_count.saturating_add(output.jobs);
        self.succeeded = self.succeeded.saturating_add(output.succeeded);
        self.failed = self.failed.saturating_add(output.failed);
        self.oldest_lag_ms = self.oldest_lag_ms.max(output.oldest_lag_ms);
        self.has_more_due |= output.has_more_due;
        if let Some(due_at_ms) = output.next_due_ms {
            self.next_due_ms = min_due_at(self.next_due_ms, due_at_ms);
        }
        self.batch.push_waiting(output.singles);
    }

    fn first_round(&mut self, output: RoundOutput) -> BatchTurn {
        self.scan_ms = output.scan_ms;
        self.absorb_round(output, false);
        let ready = self.batch.take_ready(PARALLEL_JOBS);
        if ready.is_empty() {
            return self.finish();
        }
        let mut members = self.job_members(ready);
        self.delay = Some(self.batch.next_index());
        members.push(Effect::Delay(ROUND_DELAY));
        Ok(Next::Call(self.window_call(members)))
    }

    fn window_event(&mut self, event: GroupEvent) -> BatchTurn {
        let (index, result) = match event {
            GroupEvent::Member { index, result } => (index, result),
            GroupEvent::Closed => return self.after_window(),
            GroupEvent::Finished { .. } => {
                return Err(BlobQueueError::UnexpectedEvent(
                    "unexpected replication group answer".to_string(),
                ));
            }
        };
        let mut start_round = false;
        if self.delay == Some(index) {
            self.delay = None;
            match result {
                GroupResult::Done(event) if *event == Event::Delayed => start_round = true,
                other => self.record_failure(BlobQueueError::UnexpectedEvent(format!("{other:?}"))),
            }
        } else if self.round == Some(index) {
            self.round = None;
            match child_result::<RoundOutput>(result)? {
                Ok(output) => self.absorb_round(output, true),
                Err(error) => self.record_failure(error),
            }
        } else if self.rewind == Some(index) {
            self.rewind = None;
            if let Err(error) = child_result::<()>(result)? {
                self.failure.get_or_insert(error);
            }
        } else {
            self.batch.finish(index)?;
            match child_result::<SingleDone>(result)? {
                Ok(done) => self.record_done(done),
                Err(error) => self.record_failure(error),
            }
        }
        let ready = self.batch.take_ready(PARALLEL_JOBS);
        let mut members = self.job_members(ready);
        // Nothing waits here once no job runs: what is free was just started.
        if self.batch.active() == 0 && self.round.is_none() {
            return self.close_window();
        }
        if self.batch.active() > 0 && self.delay.is_none() && self.round.is_none() {
            if start_round {
                let room = REPLICATION_BATCH_SIZE.saturating_sub(self.batch.waiting.len());
                let round = self.next_round(self.batch.locks(), room);
                self.round = Some(self.batch.next_index());
                members.push(Effect::SubOperation(boxed_suboperation(round, |result| {
                    Event::Child(ChildOutcome::new(result))
                })));
            } else {
                self.delay = Some(self.batch.next_index());
                members.push(Effect::Delay(ROUND_DELAY));
            }
        }
        if members.is_empty() {
            return Ok(Next::Wait);
        }
        Ok(Next::Call(self.window_call(members)))
    }

    /// Ends the drain, once the next scan starts where it finds every due job that was left out.
    fn close_window(&mut self) -> BatchTurn {
        if self.rewind.is_some() {
            return Ok(Next::Wait);
        }
        if !std::mem::take(&mut self.left_out) {
            return self.after_window();
        }
        let start = AdvanceCursorOperation::new(ReplicationScanCursor {
            generation: self.generation.saturating_add(1),
            ..ReplicationScanCursor::default()
        });
        self.rewind = Some(self.batch.next_index());
        let member = Effect::SubOperation(boxed_suboperation(start, |result| {
            Event::Child(ChildOutcome::new(result))
        }));
        Ok(Next::Call(self.window_call(vec![member])))
    }

    /// Leaves the waiting jobs queued. While a long copy runs, a later round tries them again.
    fn record_failure(&mut self, error: BlobQueueError) {
        warn!(%error, "A blob replication job or round could not be settled");
        self.batch.waiting.clear();
        self.left_out = true;
        self.failure.get_or_insert(error);
    }

    fn after_window(&mut self) -> BatchTurn {
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        self.finish()
    }

    fn finish(&mut self) -> BatchTurn {
        let now_ms = self.now_ms;
        if self.job_count > 0 || self.repair.processed > 0 {
            info!(
                event = "pipeline.blob_replication.summary",
                jobs = self.job_count,
                repaired_obligations = self.repair.processed,
                repaired_jobs = self.repair.queued,
                succeeded = self.succeeded,
                failed = self.failed,
                scan_ms = self.scan_ms,
                total_ms = now_ms.saturating_sub(self.started_ms),
                oldest_lag_ms = self.oldest_lag_ms,
                has_more_due = self.has_more_due,
                "Blob replication batch summary"
            );
        }
        let next = (self.next_due_ms).map(|due_at_ms| due_after(now_ms, due_at_ms));
        // A bootstrap waiting for its jobs or the publisher is looked at again soon.
        let next = match self.bootstrap {
            true => Some(next.map_or(BOOTSTRAP_POLL, |after| after.min(BOOTSTRAP_POLL))),
            false => next,
        };
        Ok(Next::Done(BlobDrainResult {
            processed: self.job_count,
            succeeded: self.succeeded,
            failed: self.failed,
            has_more_due: self.has_more_due,
            next_due_after: next.filter(|_| !self.has_more_due),
            catch_up: std::mem::take(&mut self.catch_up),
        }))
    }
}

/// Loads what the source node allows a job's caller, for the bucket's group.
#[derive(Debug, PartialEq)]
pub(super) struct LoadAuthOperation {
    auth_context: Option<AuthContext>,
    source_node_id: NodeId,
    bucket: String,
    group_id: Option<GroupId>,
}

impl Operation for LoadAuthOperation {
    type Output = Result<SourceAuthorization, SourceRefusal>;
    type Error = BlobQueueError;

    fn first(&mut self) -> Turn<Self::Output> {
        let read = GetBucketOperation::new(self.bucket.clone());
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Self::Output> {
        if let Some(group_id) = self.group_id {
            let loaded = result.child::<SourceAuthorization, SourceAuthorizationError>()?;
            return Ok(Next::Done(loaded.map_err(|error| (error, Some(group_id)))));
        }
        let info = match result.child::<BucketInfo, GetBucketError>()? {
            Ok(info) => info,
            Err(error) => {
                let error = SourceAuthorizationError::Unavailable(error.to_string());
                return Ok(Next::Done(Err((error, None))));
            }
        };
        self.group_id = Some(info.group_id);
        let auth = self.auth_context.take().ok_or(IoError::Unfinished)?;
        let load = SourceAuthOperation::new(auth, info.group_id, self.source_node_id);
        Ok(Next::Call(IoCall::child(load)))
    }
}

impl LoadAuthOperation {
    pub(super) fn new(auth_context: AuthContext, source_node_id: NodeId, bucket: &str) -> Self {
        Self {
            auth_context: Some(auth_context),
            source_node_id,
            bucket: bucket.to_string(),
            group_id: None,
        }
    }
}

/// Stores a relationship's status and wakes the mirror repair. Outputs whether the status was
/// stored, or why it could not be.
#[derive(Debug, PartialEq)]
pub(super) struct StoreRelationshipOperation {
    relationship: Option<SyncRelationship>,
    stored: bool,
}

impl Operation for StoreRelationshipOperation {
    type Output = Result<bool, String>;
    type Error = BlobQueueError;

    fn first(&mut self) -> Turn<Self::Output> {
        let relationship = self.relationship.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(StoreStatusOperation::new(
            relationship,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Turn<Self::Output> {
        if self.stored {
            // The repair also runs on its timer, so a failed kick costs only time.
            result.child::<(), SyncMirrorError>()?.ok();
            return Ok(Next::Done(Ok(true)));
        }
        match result.child::<bool, SyncMirrorError>()? {
            Ok(true) => {
                self.stored = true;
                Ok(Next::Call(IoCall::child(KickRepairOperation::new())))
            }
            Ok(false) => Ok(Next::Done(Ok(false))),
            Err(error) => Ok(Next::Done(Err(error.to_string()))),
        }
    }
}

impl StoreRelationshipOperation {
    pub(super) fn new(relationship: SyncRelationship) -> Self {
        Self {
            relationship: Some(relationship),
            stored: false,
        }
    }
}

/// Reads the relationships the jobs name, each once.
#[derive(Debug, PartialEq)]
pub(super) struct JobRelationshipsOperation {
    keys: Vec<(String, Ulid)>,
}

impl Operation for JobRelationshipsOperation {
    type Output = Relationships;
    type Error = BlobQueueError;

    fn first(&mut self) -> Turn<Relationships> {
        if self.keys.is_empty() {
            return Ok(Next::Done(HashMap::new()));
        }
        let reads = (self.keys.iter())
            .map(|(bucket, relationship_id)| {
                let key = sync_relationship_key(bucket, *relationship_id).into();
                (RELATIONSHIP_OUT_KEYSPACE, key)
            })
            .collect();
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Turn<Relationships> {
        let values = result.values()?;
        if values.len() != self.keys.len() {
            return Err(BlobQueueError::UnexpectedEvent(
                "blob replication relationship read count mismatch".to_string(),
            ));
        }
        let mut relationships = HashMap::with_capacity(self.keys.len());
        for ((bucket, relationship_id), value) in
            std::mem::take(&mut self.keys).into_iter().zip(values)
        {
            let Some(value) = value else {
                continue;
            };
            let key = sync_relationship_key(&bucket, relationship_id);
            let relationship = SyncRelationship::from_bytes(&value)?;
            validate_sync_key(&bucket, &ByteView::from(key), &relationship)?;
            if relationship.id != relationship_id {
                return Err(ConversionError::FromStrError(
                    "sync relationship id does not match requested id".to_string(),
                )
                .into());
            }
            relationships.insert((bucket, relationship_id), relationship);
        }
        Ok(Next::Done(relationships))
    }
}

impl JobRelationshipsOperation {
    pub(super) fn new(jobs: &[Job]) -> Self {
        let mut requested = HashSet::new();
        let mut keys = Vec::new();
        for (_, job) in jobs {
            let Some(relationship_id) = job.relationship_id else {
                continue;
            };
            let identity = (job.input.bucket.clone(), relationship_id);
            if requested.insert(identity.clone()) {
                keys.push(identity);
            }
        }
        Self { keys }
    }
}

/// Moves the stored scan cursor forward; an older candidate only lowers its next due time.
#[derive(Debug, PartialEq)]
pub(super) struct AdvanceCursorOperation {
    candidate: ReplicationScanCursor,
    writing: bool,
}

impl Operation for AdvanceCursorOperation {
    type Output = ();
    type Error = BlobQueueError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Turn<()> {
        Ok(Next::Call(cursor_read()))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let (current, valid) = match result.value()? {
            None => (ReplicationScanCursor::default(), true),
            Some(value) => match postcard::from_bytes(value.as_ref()) {
                Ok(cursor) => (cursor, true),
                Err(_) => (ReplicationScanCursor::default(), false),
            },
        };
        let merged = cursor_merge(std::mem::take(&mut self.candidate), current.clone());
        if valid && merged == current {
            return Ok(Next::Done(()));
        }
        let value = postcard::to_allocvec(&merged).map_err(ConversionError::from)?;
        self.writing = true;
        let row = (NODE_STATE_KEYSPACE, cursor_key(), value.into());
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

impl AdvanceCursorOperation {
    pub(super) fn new(candidate: ReplicationScanCursor) -> Self {
        Self {
            candidate,
            writing: false,
        }
    }
}

/// Reads one page of the job queue after the stored cursor, repairs rows under foreign keys and
/// collects the jobs due now.
#[derive(Debug, PartialEq)]
pub(super) struct ScanJobsOperation {
    now_ms: u64,
    limit: usize,
    step: ScanStep,
    cursor: ReplicationScanCursor,
    rows: VecDeque<(Key, Value)>,
    next_start: Option<Key>,
    page_empty: bool,
    last_key: Option<Vec<u8>>,
    jobs: Vec<Job>,
    next_due_ms: Option<u64>,
    canonical_changed: bool,
    /// The scan meets each key once; only after a key repair may a job already be taken.
    repaired: bool,
}

#[derive(Debug, PartialEq)]
enum ScanStep {
    Cursor,
    Page,
    Dropped,
    Repaired(Vec<u8>),
    Refreshed(Box<(Vec<u8>, BlobJobRecord)>),
}

impl Operation for ScanJobsOperation {
    type Output = BlobJobScan;
    type Error = BlobQueueError;

    fn first(&mut self) -> Turn<BlobJobScan> {
        Ok(Next::Call(cursor_read()))
    }

    fn next(&mut self, result: IoResult) -> Turn<BlobJobScan> {
        match std::mem::replace(&mut self.step, ScanStep::Dropped) {
            ScanStep::Cursor => {
                self.cursor = (result.value()?)
                    .and_then(|value| postcard::from_bytes(value.as_ref()).ok())
                    .unwrap_or_default();
                // A pass from the start drops the last pass's due time, which may be past.
                let from_start = self.cursor.after.is_none();
                self.next_due_ms = self.cursor.next_due_ms.filter(|_| !from_start);
                let page = IoCall::Page {
                    space: REPLICATION_JOB_KEYSPACE,
                    prefix: Key::from(Vec::new()),
                    after: self.cursor.after.clone().map(ByteView::from),
                    limit: PAGE_RECORDS,
                };
                self.call(ScanStep::Page, page)
            }
            ScanStep::Page => {
                let (rows, next) = result.page()?;
                self.page_empty = rows.is_empty();
                self.rows = rows.into();
                self.next_start = next;
                self.next_row()
            }
            ScanStep::Dropped => {
                result.done()?;
                self.next_row()
            }
            ScanStep::Repaired(canonical) => {
                let repaired =
                    result.child::<Option<(BlobJobRecord, bool)>, BlobQueueError>()??;
                let Some((job, moved)) = repaired else {
                    return self.next_row();
                };
                if moved {
                    self.canonical_changed = true;
                    self.jobs.retain(|(existing, _)| *existing != canonical);
                }
                self.continue_with(canonical, job)
            }
            ScanStep::Refreshed(row) => {
                let (key, job) = *row;
                let job = match result.value()? {
                    Some(value) => BlobJobRecord::from_bytes(&value)?,
                    None => job,
                };
                self.continue_with(key, job)
            }
        }
    }
}

impl ScanJobsOperation {
    pub(super) fn new(now_ms: u64, limit: usize) -> Self {
        Self {
            now_ms,
            limit,
            step: ScanStep::Cursor,
            cursor: ReplicationScanCursor::default(),
            rows: VecDeque::new(),
            next_start: None,
            page_empty: false,
            last_key: None,
            jobs: Vec::new(),
            next_due_ms: None,
            canonical_changed: false,
            repaired: false,
        }
    }

    fn call(&mut self, step: ScanStep, call: IoCall) -> Turn<BlobJobScan> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn scan(
        &mut self,
        has_more_due: bool,
        next_cursor: ReplicationScanCursor,
    ) -> Turn<BlobJobScan> {
        Ok(Next::Done(BlobJobScan {
            next_cursor,
            generation: self.cursor.generation,
            jobs: std::mem::take(&mut self.jobs),
            has_more_due,
            next_due_ms: self.next_due_ms,
        }))
    }

    fn next_row(&mut self) -> Turn<BlobJobScan> {
        while let Some((key, value)) = self.rows.pop_front() {
            let key = key.to_vec();
            self.last_key = Some(key.clone());
            // An unreadable row stays, so the hand over check of its range fails on it; like a
            // job not due, it is no work.
            let job = match BlobJobRecord::from_bytes(&value) {
                Ok(job) => job,
                Err(error) => {
                    let queue = REPLICATION_JOB_KEYSPACE;
                    let key_bytes = key.len();
                    warn!(%error, queue, key_bytes, "Keeping an unreadable blob replication job");
                    continue;
                }
            };
            let canonical = blob_job_key(&job)?.to_vec();
            if canonical != key {
                self.repaired = true;
                warn!(key = ?key, "Repairing blob replication job stored under non-canonical key");
                let plan = RepairJobPlan { key, seen: value };
                let repair = move || PlanOperation::new(plan.clone());
                let repair = IoCall::retry_with(repair, &canonical);
                return self.call(ScanStep::Repaired(canonical), repair);
            }
            if self.canonical_changed {
                let read = read_row(REPLICATION_JOB_KEYSPACE, canonical);
                return self.call(ScanStep::Refreshed(Box::new((key, job))), read);
            }
            if let Some(done) = self.take_job(key, job) {
                return done;
            }
        }
        if let Some(next) = self.next_start.take() {
            let cursor = ReplicationScanCursor {
                generation: self.cursor.generation,
                after: Some(next.to_vec()),
                next_due_ms: self.next_due_ms,
            };
            return self.scan(true, cursor);
        }
        let generation = match self.page_empty && self.cursor.after.is_none() {
            true => self.cursor.generation,
            false => self.cursor.generation.saturating_add(1),
        };
        let cursor = ReplicationScanCursor {
            generation,
            after: None,
            next_due_ms: self.next_due_ms,
        };
        self.scan(false, cursor)
    }

    /// Notes a job that is not due, or takes a due one; a full batch ends the scan.
    fn take_job(&mut self, key: Vec<u8>, job: BlobJobRecord) -> Option<Turn<BlobJobScan>> {
        if job.due_at_ms == PARKED_DUE {
            return None;
        }
        if job.due_at_ms > self.now_ms {
            self.next_due_ms = min_due_at(self.next_due_ms, job.due_at_ms);
            return None;
        }
        if !merge_due_job(&mut self.jobs, key, job, (self.repaired, self.limit)) {
            return None;
        }
        let cursor = ReplicationScanCursor {
            generation: self.cursor.generation,
            after: self.last_key.take(),
            next_due_ms: self.next_due_ms,
        };
        Some(self.scan(true, cursor))
    }

    fn continue_with(&mut self, key: Vec<u8>, job: BlobJobRecord) -> Turn<BlobJobScan> {
        match self.take_job(key, job) {
            Some(done) => done,
            None => self.next_row(),
        }
    }
}

/// Runs one replication job and keeps its relationship's status.
#[derive(Debug, PartialEq)]
struct ProcessJobOperation {
    ids: IdMint,
    job: BlobJobRecord,
    relationship: Option<SyncRelationship>,
    routing: NodeRouting,
    serving: Serving,
    now_ms: u64,
    step: JobStep,
    node_routing: Option<NodeRouting>,
    operation: Option<ReplicateScopeOperation>,
    watch_group: Option<GroupId>,
    creator: Option<AuthContext>,
}

#[derive(Debug, PartialEq)]
enum JobStep {
    Quota,
    Gate,
    Member,
    RelationAuth,
    WriterAuth,
    /// The account the copy works for, before the plaintext check.
    Account(Box<(SourceAuthorization, HolderCheckOperation)>),
    Plaintext(Box<SourceAuthorization>),
    Scope,
    Store(Option<(u64, Option<String>)>, Box<AfterStore>),
    Emit(Box<AfterStore>),
    Armed(Box<AfterStore>),
}

impl Operation for ProcessJobOperation {
    type Output = JobResult;
    type Error = BlobQueueError;

    /// Only a new watch event is written here.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> JobTurn {
        if self.job.reference_advance.is_some() && self.job.relationship_id.is_none() {
            return self.finish(Ok(BlobJobOutcome::Failed));
        }
        let quota = QuotaOperation::new(self.routing.clone());
        Ok(Next::Call(IoCall::child(quota)))
    }

    fn next(&mut self, result: IoResult) -> JobTurn {
        match std::mem::replace(&mut self.step, JobStep::Scope) {
            JobStep::Quota => match result.child::<NodeRouting, RoutingInputsError>()? {
                Ok(routing) => {
                    self.node_routing = Some(routing);
                    // Reference materialization writes real bytes on this node, so the job
                    // carries this node's destination details; a node mid-transition refuses.
                    let realm_id = self.job.input.auth_context.realm_id;
                    let gate = GateOperation::new(realm_id, self.now_ms);
                    self.call(JobStep::Gate, IoCall::child(gate))
                }
                // Retrying a record that will never decode only pins the queue at its backoff
                // ceiling; the drain repair re-enqueues once it is repaired.
                Err(error) if error.storage().is_none() => {
                    error!(error = %error, "Dropping blob replication job with undecodable routing inputs");
                    self.finish(Ok(BlobJobOutcome::Failed))
                }
                Err(error) => self.finish(Err(error.to_string())),
            },
            JobStep::Gate => match result.child::<Option<GateContext>, GateContextError>()? {
                Ok(gate) => self.gated(gate),
                Err(error) => self.finish(Err(error.to_string())),
            },
            JobStep::Member => match result.child::<Option<BoundRecord>, RecordError>()? {
                Ok(record) => self.record_read(record),
                Err(error) => self.finish(Err(error.to_string())),
            },
            JobStep::RelationAuth => {
                let loaded = result
                    .child::<Result<SourceAuthorization, SourceRefusal>, BlobQueueError>()??;
                self.relation_auth(loaded)
            }
            JobStep::WriterAuth => {
                let loaded = result
                    .child::<Result<SourceAuthorization, SourceRefusal>, BlobQueueError>()??;
                self.writer_auth(loaded)
            }
            JobStep::Account(next) => match read_user_result(result) {
                Ok(Some(user)) if user.stops_work() => self.denied(ACCOUNT_DEACTIVATED),
                Ok(_) => {
                    let (authorization, check) = *next;
                    let step = JobStep::Plaintext(Box::new(authorization));
                    self.call(step, IoCall::child(check))
                }
                Err(error) => self.finish(Err(error.to_string())),
            },
            JobStep::Plaintext(authorization) => match result.child::<bool, PlaintextError>()? {
                Ok(plaintext) => self.plaintext_known(*authorization, plaintext),
                Err(error) => self.finish(Err(error.to_string())),
            },
            JobStep::Scope => self.scope_done(result.child()?),
            JobStep::Store(watch, after) => {
                let stored = result.child::<Result<bool, String>, BlobQueueError>()??;
                self.stored(watch, *after, stored)
            }
            // A queued event leaves with the drain; a failed queue write only warns.
            JobStep::Emit(after) => match outside_answer(result).and_then(IoResult::done) {
                Ok(()) => self.call(JobStep::Armed(after), IoCall::from(schedule_watch_drain())),
                Err(error) => {
                    warn!(%error, "A sync watch event could not be queued");
                    self.after_store(*after)
                }
            },
            JobStep::Armed(after) => {
                if let Err(error) = result.event() {
                    warn!(%error, "The watch drain could not be armed");
                }
                self.after_store(*after)
            }
        }
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl ProcessJobOperation {
    fn new(
        job: BlobJobRecord,
        relationship: Option<SyncRelationship>,
        routing: NodeRouting,
        serving: Serving,
    ) -> Self {
        Self {
            ids: IdMint::default(),
            job,
            relationship,
            routing,
            serving,
            now_ms: 0,
            step: JobStep::Quota,
            node_routing: None,
            operation: None,
            watch_group: None,
            creator: None,
        }
    }

    fn call(&mut self, step: JobStep, call: IoCall) -> JobTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn finish(&mut self, result: JobResult) -> JobTurn {
        Ok(Next::Done(result))
    }

    fn local_node(&self) -> Result<NodeId, String> {
        (self.serving.map(|(node, _)| node))
            .ok_or_else(|| "source node identity unavailable".to_string())
    }

    fn gated(&mut self, gate: Option<GateContext>) -> JobTurn {
        let routing = self.node_routing.take().ok_or(IoError::Unfinished)?;
        let resume = ScopeResume {
            row: resume_row(&self.job)?,
            job: self.job.clone(),
        };
        let mut operation = ReplicateScopeOperation::new(self.job.input.clone())
            .with_routing(routing)
            .with_resume(resume);
        if let Some(gate) = gate {
            operation = operation.with_gate(gate);
        }
        self.operation = Some(operation);
        if self.job.distribution.is_some() {
            // A member publication keeps no relationship status.
            self.relationship = None;
            if !matches!(self.job.input.target, ReplicateScopeTarget::Version { .. }) {
                return self.finish(Ok(BlobJobOutcome::Failed));
            }
            if let Err(error) = self.local_node() {
                return self.finish(Err(error));
            }
            let read = BoundRecordOperation::new(&self.job.input.bucket);
            return self.call(JobStep::Member, IoCall::child(read));
        }
        match self.job.relationship_id {
            Some(relationship_id) => self.load_relationship_auth(relationship_id),
            None => self.load_writer_auth(),
        }
    }

    /// Sends a distributed bucket's version to one member under the publication this node's
    /// record gives now. A job whose publication ended is done: the current coordinator owes it.
    fn record_read(&mut self, record: Option<BoundRecord>) -> JobTurn {
        let job = &self.job;
        let publication = (|| {
            let ReplicateScopeTarget::Version { key, .. } = &job.input.target else {
                return None;
            };
            let target: &MemberTarget = job.distribution.as_ref()?;
            let (binding, snapshot) = record.as_ref()?;
            member_publication(binding, snapshot, key, target)
                .filter(|(_, node_id)| *node_id == job.input.target_node_id)
        })();
        let Some((publication, _)) = publication else {
            info!(
                bucket = %job.input.bucket,
                "Dropping a publication this node no longer owes"
            );
            return self.finish(Ok(BlobJobOutcome::Retired));
        };
        let local = match self.local_node() {
            Ok(local) => local,
            Err(error) => return self.finish(Err(error)),
        };
        let operation = self.operation.take().ok_or(IoError::Unfinished)?;
        self.operation = Some(operation.with_distribution(publication, local));
        self.run_scope()
    }

    fn load_relationship_auth(&mut self, relationship_id: Ulid) -> JobTurn {
        let Some(relationship) = self.relationship.as_ref() else {
            info!(
                relationship_id = %relationship_id,
                "Skipping replication job for missing sync relationship"
            );
            return self.finish(Ok(BlobJobOutcome::Retired));
        };
        let bucket = match relationship_bucket(&self.job, relationship, relationship_id) {
            Ok(bucket) => bucket.to_string(),
            Err(outcome) => return self.finish(Ok(outcome)),
        };
        let creator = AuthContext {
            user_id: relationship.created_by,
            realm_id: relationship.source.realm_id,
            path_restrictions: None,
            session: None,
        };
        let source_auth = job_source_auth(&self.job, &creator).clone();
        let source_node = relationship.source.node_id;
        self.creator = Some(creator);
        let load = LoadAuthOperation::new(source_auth, source_node, &bucket);
        self.call(JobStep::RelationAuth, IoCall::child(load))
    }

    fn load_writer_auth(&mut self) -> JobTurn {
        let Some(writer) = self.job.writer_auth_context.clone() else {
            error!(
                bucket = %self.job.input.bucket,
                "Dropping replication job without durable source writer"
            );
            return self.finish(Ok(BlobJobOutcome::Failed));
        };
        let local = match self.local_node() {
            Ok(local) => local,
            Err(error) => return self.finish(Err(error)),
        };
        let load = LoadAuthOperation::new(writer, local, &self.job.input.bucket);
        self.call(JobStep::WriterAuth, IoCall::child(load))
    }

    fn relation_auth(&mut self, loaded: Result<SourceAuthorization, SourceRefusal>) -> JobTurn {
        let authorization = match loaded {
            Ok(authorization) => authorization,
            Err((SourceAuthorizationError::Denied, group_id)) => {
                if self.job.reference_advance.is_some() {
                    return self.finish(Ok(BlobJobOutcome::Failed));
                }
                self.watch_group = group_id;
                return self.denied(ACCESS_DENIED);
            }
            Err((SourceAuthorizationError::Unavailable(error), group_id)) => {
                self.watch_group = group_id;
                if let Some(relationship) = self.relationship.as_mut() {
                    mark_failure(relationship, &error);
                }
                let watch = Some((0, Some(error.clone())));
                return self.store(watch, AfterStore::Finish(Err(error)));
            }
        };
        self.watch_group = Some(authorization.group_id());
        let Some(relationship) = self.relationship.as_ref() else {
            return self.finish(Ok(BlobJobOutcome::Retired));
        };
        let bucket = relationship.source.bucket().unwrap_or_default();
        let realm_id = self.job.input.auth_context.realm_id;
        let creator = relationship.created_by;
        let check = HolderCheckOperation::new(realm_id, bucket, creator)
            .with_consent(relationship_consent(relationship.id));
        let step = JobStep::Account(Box::new((authorization, check)));
        self.call(step, read_user_call(creator))
    }

    fn writer_auth(&mut self, loaded: Result<SourceAuthorization, SourceRefusal>) -> JobTurn {
        let authorization = match loaded {
            Ok(authorization) => authorization,
            Err((SourceAuthorizationError::Denied, _)) => {
                return self.finish(Ok(BlobJobOutcome::Failed));
            }
            Err((SourceAuthorizationError::Unavailable(error), _)) => {
                return self.finish(Err(error));
            }
        };
        let Some(writer) = self.job.writer_auth_context.as_ref() else {
            return self.finish(Ok(BlobJobOutcome::Failed));
        };
        let consent = match blob_job_key(&self.job) {
            Ok(key) => job_consent(&key),
            Err(error) => return self.finish(Err(error.to_string())),
        };
        let realm_id = self.job.input.auth_context.realm_id;
        let read = read_user_call(writer.user_id);
        let check = HolderCheckOperation::new(realm_id, &self.job.input.bucket, writer.user_id)
            .with_consent(consent);
        let step = JobStep::Account(Box::new((authorization, check)));
        self.call(step, read)
    }

    fn plaintext_known(&mut self, authorization: SourceAuthorization, plaintext: bool) -> JobTurn {
        let operation = self.operation.take().ok_or(IoError::Unfinished)?;
        let job = &self.job;
        let operation = match self
            .relationship
            .as_ref()
            .filter(|_| job.relationship_id.is_some())
        {
            Some(relationship) => {
                let writer = match job.reference_advance {
                    Some(_) => None,
                    None => job.writer_auth_context.clone().or(self.creator.take()),
                };
                let operation = operation
                    .with_plaintext(plaintext)
                    .with_relationship(
                        relationship.clone(),
                        job.origin.clone(),
                        job.upstream_sources.clone(),
                        writer,
                    )
                    .with_source_authorization(authorization);
                match job.reference_advance {
                    Some(advance) => operation.with_reference_advance(advance),
                    None => operation,
                }
            }
            None => {
                let writer = job.writer_auth_context.clone().ok_or(IoError::Unfinished)?;
                operation
                    .with_source_authorization(authorization)
                    .with_writer_auth(writer)
                    .with_plaintext(plaintext)
            }
        };
        self.operation = Some(operation);
        self.run_scope()
    }

    fn run_scope(&mut self) -> JobTurn {
        let operation = self.operation.take().ok_or(IoError::Unfinished)?;
        self.call(JobStep::Scope, IoCall::child(operation))
    }

    fn tracked(&self) -> bool {
        self.relationship.is_some() && self.job.relationship_id.is_some()
    }

    fn store(&mut self, watch: Option<(u64, Option<String>)>, after: AfterStore) -> JobTurn {
        let relationship = self.relationship.clone().filter(|_| self.tracked());
        let Some(relationship) = relationship else {
            return self.after_store(after);
        };
        let store = StoreRelationshipOperation::new(relationship);
        self.call(JobStep::Store(watch, Box::new(after)), IoCall::child(store))
    }

    fn stored(
        &mut self,
        watch: Option<(u64, Option<String>)>,
        after: AfterStore,
        stored: Result<bool, String>,
    ) -> JobTurn {
        let stored = match stored {
            Ok(stored) => stored,
            Err(error) => return self.finish(Err(error)),
        };
        let Some(relationship) = self.relationship.as_ref() else {
            return self.after_store(after);
        };
        let event = watch.filter(|_| stored).zip(self.watch_group).and_then(
            |((versions, error), group_id)| {
                sync_event(
                    relationship,
                    group_id,
                    versions,
                    error.as_deref(),
                    (self.now_ms, self.ids.mint(self.now_ms)),
                )
            },
        );
        match event {
            Some(event) => match watch_event_entry(&event) {
                Ok(entry) => {
                    let write = outside_call(IoCall::Write(vec![entry]));
                    self.call(JobStep::Emit(Box::new(after)), write)
                }
                Err(error) => {
                    warn!(%error, "A sync watch event could not be queued");
                    self.after_store(after)
                }
            },
            None => self.after_store(after),
        }
    }

    fn after_store(&mut self, after: AfterStore) -> JobTurn {
        match after {
            AfterStore::Finish(result) => self.finish(result),
            AfterStore::Failure(failure, error) => self.after_failure(failure, error),
        }
    }

    /// Fails the relationship for `reason` until its creator resumes it.
    fn denied(&mut self, reason: &str) -> JobTurn {
        if let Some(relationship) = self.relationship.as_mut() {
            relationship.state = SyncState::Failed {
                reason: reason.to_string(),
            };
            mark_failure(relationship, reason);
        }
        let watch = Some((0, Some(reason.to_string())));
        self.store(watch, AfterStore::Finish(Ok(BlobJobOutcome::Failed)))
    }

    fn scope_done(
        &mut self,
        outcome: Result<ReplicateScopeResult, ReplicateScopeError>,
    ) -> JobTurn {
        let result = match outcome {
            Ok(result) => result,
            Err(error) => return self.failure(Some(scope_failure(&error)), error.to_string()),
        };
        if result.resumes || (result.failed == 0 && !result.awaiting.is_empty()) {
            let outcome = Ok(match result.resumes {
                true => BlobJobOutcome::Continues,
                false => BlobJobOutcome::AwaitingKey(result.awaiting),
            });
            let progressed = (self.relationship.as_mut()).filter(|_| result.replicated > 0);
            let Some(relationship) = progressed else {
                return self.finish(outcome);
            };
            mark_progress(
                relationship,
                (result.replicated, result.replicated_bytes),
                self.now_ms,
            );
            return self.store(None, AfterStore::Finish(outcome));
        }
        if result.failed == 0 {
            let outcome = AfterStore::Finish(Ok(BlobJobOutcome::Completed));
            if let Some(relationship) = self.relationship.as_mut() {
                // Without a failure the text is the note on left out files, which only a run or
                // a copy replaces.
                let idle = matches!(self.job.input.target, ReplicateScopeTarget::Version { .. })
                    && result.replicated == 0
                    && relationship.status.counters.consecutive_failures == 0;
                let note = relationship.status.last_error.take().filter(|_| idle);
                mark_success(
                    relationship,
                    (result.replicated, result.replicated_bytes),
                    self.now_ms,
                );
                relationship.status.last_error = note;
                if result.unverified > 0 {
                    relationship.status.last_error = Some(format!(
                        "linked files left out, their source gives nothing to verify them with: {}",
                        result.unverified
                    ));
                }
            }
            return self.store(Some((result.replicated, None)), outcome);
        }
        let failure = result.failure;
        // A version failed for good must not retire another one still waiting for its key.
        let ended = failure.is_some_and(|failure| failure != ReplicationFailure::Other);
        if ended && !result.awaiting.is_empty() {
            return self.finish(Ok(BlobJobOutcome::AwaitingKey(result.awaiting)));
        }
        if failure.is_some_and(ReplicationFailure::is_writer_denied) {
            return self.finish(Ok(BlobJobOutcome::Failed));
        }
        let denied = failure.is_some_and(ReplicationFailure::is_access_denied);
        if self.job.reference_advance.is_some() {
            if denied {
                return self.finish(Ok(BlobJobOutcome::Failed));
            }
            if failure == Some(ReplicationFailure::OrdinaryNeeded)
                && let Some(creator) = self.creator.take()
            {
                return self.finish(Ok(BlobJobOutcome::Ordinary(creator)));
            }
        }
        if result.replicated > 0
            && let Some(relationship) = self.relationship.as_mut()
        {
            mark_progress(
                relationship,
                (result.replicated, result.replicated_bytes),
                self.now_ms,
            );
        }
        let counts = format!(
            "replication completed with {} replicated, {} skipped, {} failed",
            result.replicated, result.skipped, result.failed
        );
        let error = match result.last_error.as_deref() {
            Some(last_error) => format!("{counts}: {last_error}"),
            None => counts,
        };
        if denied && self.relationship.is_some() {
            return self.denied(ACCESS_DENIED);
        }
        self.failure(failure, error)
    }

    /// A refused plaintext copy fails the relationship until it is changed and run again.
    fn failure(&mut self, failure: Option<ReplicationFailure>, error: String) -> JobTurn {
        if failure == Some(ReplicationFailure::PlaintextRefused)
            && let Some(relationship) = self.relationship.as_mut()
        {
            relationship.state = SyncState::Failed {
                reason: "plaintext_required".to_string(),
            };
            mark_failure(relationship, &error);
            let watch = Some((0, Some(error.clone())));
            return self.store(watch, AfterStore::Failure(failure, error));
        }
        self.after_failure(failure, error)
    }

    fn after_failure(&mut self, failure: Option<ReplicationFailure>, error: String) -> JobTurn {
        // A requested version that is gone or changed fails the request instead of retrying.
        let missing = failure == Some(ReplicationFailure::SourceVersionMissing);
        if missing || failure.is_some_and(ReplicationFailure::is_denied) {
            return self.finish(Ok(BlobJobOutcome::Failed));
        }
        let Some(relationship) = self.relationship.as_mut() else {
            return self.finish(Err(error));
        };
        mark_failure(relationship, &error);
        let watch = Some((0, Some(error.clone())));
        self.store(watch, AfterStore::Finish(Err(error)))
    }
}

/// What follows a stored relationship status.
#[derive(Debug, PartialEq)]
enum AfterStore {
    Finish(JobResult),
    /// The failure path goes on after a refused plaintext copy failed the relationship.
    Failure(Option<ReplicationFailure>, String),
}

/// Moves a job found under a key that is not its own to its canonical key, unless the job there
/// is preferred. Answers the job kept there and whether it moved, or `None` when the row changed
/// since it was read.
#[derive(Clone, Debug, PartialEq)]
struct RepairJobPlan {
    key: Vec<u8>,
    seen: Value,
}

impl RowPlan for RepairJobPlan {
    type Output = Option<(BlobJobRecord, bool)>;
    type Error = BlobQueueError;

    fn plan(&self, rows: &mut PlanRows) -> Result<Planned<Self::Output>, PlanStop<BlobQueueError>> {
        let failed = |error: ConversionError| PlanStop::Failed(error.into());
        let job = BlobJobRecord::from_bytes(&self.seen).map_err(failed)?;
        let entry = blob_job_entry(&job).map_err(failed)?;
        rows.want(REPLICATION_JOB_KEYSPACE, self.key.clone());
        let existing = rows.read(REPLICATION_JOB_KEYSPACE, entry.1.clone())?;
        if rows
            .read(REPLICATION_JOB_KEYSPACE, self.key.clone())?
            .as_ref()
            != Some(&self.seen)
        {
            return Ok(Planned::output(None));
        }
        let existing = (existing.as_deref()).map(BlobJobRecord::from_bytes);
        let existing = existing.transpose().map_err(failed)?;
        let deletes = vec![(REPLICATION_JOB_KEYSPACE, Key::from(self.key.clone()))];
        Ok(
            match existing.filter(|existing| blob_job_preferred(existing, &job)) {
                Some(kept) => Planned::changes(Some((kept, false)), deletes, Vec::new()),
                None => Planned::changes(Some((job, true)), deletes, vec![entry]),
            },
        )
    }

    fn conflict_retries() -> u32 {
        3
    }
}

/// What one round found before any single job runs.
#[derive(Debug, Default, PartialEq)]
struct RoundOutput {
    singles: Vec<Job>,
    /// A due job stays queued behind the cursor, whose generation follows.
    left_out: bool,
    generation: u64,
    repair: LiveRepairResult,
    bootstrap: bool,
    catch_up: CatchUpCursors,
    jobs: usize,
    succeeded: usize,
    failed: usize,
    scan_ms: u64,
    oldest_lag_ms: u64,
    has_more_due: bool,
    next_due_ms: Option<u64>,
}

/// Runs one drain round up to the singles it hands back: obligations, bootstrap, scan, paged
/// delivery and cursor move. Never runs a single job itself.
#[derive(Debug, PartialEq)]
struct DrainRoundOperation<T> {
    transport: T,
    serving: Serving,
    busy: Vec<JobLock>,
    /// Single jobs this round may still take; zero leaves every single queued.
    single_room: usize,
    now_ms: u64,
    started_ms: u64,
    step: RoundStep,
    generation: u64,
    next_cursor: ReplicationScanCursor,
    out: RoundOutput,
}

#[derive(Debug, PartialEq)]
enum RoundStep {
    Repair,
    Bootstrap,
    Scan,
    Deliver,
    CursorWrite,
}

impl<T: PageTransport> Operation for DrainRoundOperation<T> {
    type Output = RoundOutput;
    type Error = BlobQueueError;

    /// A round never judges what is due by an earlier time than its drain.
    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = self.now_ms.max(now_ms);
    }

    fn first(&mut self) -> Turn<RoundOutput> {
        self.started_ms = self.now_ms;
        Ok(Next::Call(
            IoCall::child(ProcessObligationsOperation::new()),
        ))
    }

    fn next(&mut self, result: IoResult) -> Turn<RoundOutput> {
        match std::mem::replace(&mut self.step, RoundStep::CursorWrite) {
            RoundStep::Repair => {
                self.out.repair = result.child::<LiveRepairResult, BlobQueueError>()??;
                let cursors = self.out.catch_up.clone();
                let bootstrap = ProcessBootstrapOperation::new(self.serving, cursors);
                self.call(RoundStep::Bootstrap, IoCall::child(bootstrap))
            }
            RoundStep::Bootstrap => {
                self.out.bootstrap = match result.child::<Waited, BlobQueueError>()? {
                    Ok((waiting, cursors)) => {
                        self.out.catch_up = cursors;
                        waiting
                    }
                    Err(error) => {
                        warn!(%error, "Distributed bucket bootstrap failed; retrying");
                        true
                    }
                };
                let scan = ScanJobsOperation::new(self.now_ms, PAGE_RECORDS);
                self.call(RoundStep::Scan, IoCall::child(scan))
            }
            RoundStep::Scan => {
                let scan = result.child::<BlobJobScan, BlobQueueError>()??;
                self.scanned(scan)
            }
            RoundStep::Deliver => {
                let pages = result.child::<PageReport, BlobQueueError>()??;
                self.delivered(pages)
            }
            RoundStep::CursorWrite => {
                result.child::<(), BlobQueueError>()??;
                Ok(Next::Done(std::mem::take(&mut self.out)))
            }
        }
    }
}

impl<T: PageTransport> DrainRoundOperation<T> {
    fn new(
        transport: T,
        serving: Serving,
        catch_up: CatchUpCursors,
        (busy, single_room): (Vec<JobLock>, usize),
        now_ms: u64,
    ) -> Self {
        Self {
            transport,
            serving,
            busy,
            single_room,
            now_ms,
            started_ms: 0,
            step: RoundStep::Repair,
            generation: 0,
            next_cursor: ReplicationScanCursor::default(),
            out: RoundOutput {
                catch_up,
                ..RoundOutput::default()
            },
        }
    }

    fn call(&mut self, step: RoundStep, call: IoCall) -> Turn<RoundOutput> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn is_busy(&self, job: &BlobJobRecord) -> bool {
        if self.busy.is_empty() {
            return false;
        }
        let lock = JobLock::of(job);
        self.busy.iter().any(|held| held.clashes(&lock))
    }

    fn scanned(&mut self, scan: BlobJobScan) -> Turn<RoundOutput> {
        let now_ms = self.started_ms.max(self.now_ms);
        self.out.scan_ms = now_ms.saturating_sub(self.started_ms);
        self.out.next_due_ms = scan.next_due_ms;
        self.generation = scan.generation;
        self.next_cursor = scan.next_cursor;
        let scanned = scan.jobs.len();
        let jobs: Vec<Job> = (scan.jobs.into_iter())
            .filter(|(_, job)| !self.is_busy(job))
            .collect();
        let skipped = jobs.len() < scanned;
        self.out.left_out = skipped;
        self.out.has_more_due = self.out.repair.has_more || scan.has_more_due || skipped;
        self.out.jobs = jobs.len();
        // Lag counts from the obligation, which a version's id dates, not from a retry's due
        // time.
        self.out.oldest_lag_ms = (jobs.iter())
            .map(|(_, job)| now_ms.saturating_sub(job.owed_since_ms()))
            .chain(
                self.out
                    .repair
                    .oldest_ms
                    .map(|owed| now_ms.saturating_sub(owed)),
            )
            .max()
            .unwrap_or(0);
        let (paged, singles): (Vec<_>, Vec<_>) =
            (jobs.into_iter()).partition(|(_, job)| pageable(job));
        self.out.singles = singles;
        let deliver = DeliverPagesOperation::new(self.transport.clone(), paged);
        self.call(RoundStep::Deliver, IoCall::child(deliver))
    }

    fn delivered(&mut self, pages: PageReport) -> Turn<RoundOutput> {
        if let Some(due_at_ms) = pages.next_due_ms {
            self.out.next_due_ms = min_due_at(self.out.next_due_ms, due_at_ms);
        }
        // A record held back for a later page is still due.
        self.out.has_more_due |= pages.later > 0;
        let mut singles = std::mem::take(&mut self.out.singles);
        singles.extend(pages.single);
        singles.sort_by(|left, right| left.0.cmp(&right.0));
        // Singles past the room stay due; the cursor stops at the last one taken. Without any room
        // it goes on, so that later pages still run.
        let dropped = singles.len().saturating_sub(self.single_room);
        if dropped > 0 {
            self.out.jobs = self.out.jobs.saturating_sub(dropped);
            singles.truncate(self.single_room);
            if let Some((last, _)) = singles.last() {
                self.next_cursor.generation = self.generation;
                self.next_cursor.after = Some(last.clone());
            }
            self.out.left_out |= singles.is_empty();
            self.out.has_more_due = true;
        }
        self.out.singles = singles;
        self.out.succeeded = pages.delivered;
        self.out.failed = pages.failed;
        self.out.generation = self.next_cursor.generation;
        // Move the scan cursor before singles start so further rounds scan past this slice.
        let advance = AdvanceCursorOperation::new(std::mem::take(&mut self.next_cursor));
        self.call(RoundStep::CursorWrite, IoCall::child(advance))
    }
}

/// What one single job left behind once settled.
#[derive(Debug, Default, PartialEq)]
struct SingleDone {
    succeeded: usize,
    failed: usize,
    has_more_due: bool,
    next_due_ms: Option<u64>,
}

/// Reads its relationship, runs one replication job and settles its queue row.
#[derive(Debug, PartialEq)]
struct DeliverJobOperation {
    job: Option<Job>,
    routing: NodeRouting,
    serving: Serving,
    now_ms: u64,
    step: SingleStep,
    done: SingleDone,
}

#[derive(Debug, PartialEq)]
enum SingleStep {
    Relationship,
    Job,
    Retired,
    Rescheduled,
    Parked,
}

impl Operation for DeliverJobOperation {
    type Output = SingleDone;
    type Error = BlobQueueError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<SingleDone> {
        let job = self.job.as_ref().ok_or(IoError::Unfinished)?;
        // Read again for each job: a pause while an earlier copy ran must stop this one.
        let read = JobRelationshipsOperation::new(std::slice::from_ref(job));
        self.call(SingleStep::Relationship, IoCall::child(read))
    }

    fn next(&mut self, result: IoResult) -> Turn<SingleDone> {
        match std::mem::replace(&mut self.step, SingleStep::Retired) {
            SingleStep::Relationship => {
                let found = result.child::<Relationships, BlobQueueError>()??;
                self.run_job(found.into_values().next())
            }
            SingleStep::Job => {
                let run = result.child::<JobResult, BlobQueueError>()?;
                self.job_done(run.unwrap_or_else(|error| Err(error.to_string())))
            }
            SingleStep::Retired => {
                result.child::<(), BlobQueueError>()??;
                self.finish()
            }
            SingleStep::Rescheduled => {
                result.child::<(), IoError>()??;
                self.finish()
            }
            SingleStep::Parked => {
                if let Some(due_at_ms) = result.child::<Option<u64>, BlobQueueError>()?? {
                    self.done.next_due_ms = min_due_at(self.done.next_due_ms, due_at_ms);
                }
                self.finish()
            }
        }
    }
}

impl DeliverJobOperation {
    fn new(job: Job, routing: NodeRouting, serving: Serving, now_ms: u64) -> Self {
        Self {
            job: Some(job),
            routing,
            serving,
            now_ms,
            step: SingleStep::Relationship,
            done: SingleDone::default(),
        }
    }

    fn call(&mut self, step: SingleStep, call: IoCall) -> Turn<SingleDone> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn finish(&mut self) -> Turn<SingleDone> {
        Ok(Next::Done(std::mem::take(&mut self.done)))
    }

    fn run_job(&mut self, relationship: Option<SyncRelationship>) -> Turn<SingleDone> {
        let (_, job) = self.job.as_ref().ok_or(IoError::Unfinished)?;
        let run = ProcessJobOperation::new(
            job.clone(),
            relationship,
            self.routing.clone(),
            self.serving,
        );
        self.call(SingleStep::Job, IoCall::child(run))
    }

    fn retire(&mut self, (key, job): Job, outcome: &BlobJobOutcome) -> Turn<SingleDone> {
        let retire = RetireJobOperation::new(key, job, outcome, self.now_ms);
        self.call(SingleStep::Retired, IoCall::child(retire))
    }

    fn reschedule(&mut self, (key, job): Job, error: String) -> Turn<SingleDone> {
        let (row, due) = reschedule_row(key, &job, error, self.now_ms)?;
        self.done.next_due_ms = min_due_at(self.done.next_due_ms, due);
        self.done.failed = self.done.failed.saturating_add(1);
        let settle = SettleRowsOperation::new(vec![row]);
        self.call(SingleStep::Rescheduled, settle.into_call())
    }

    fn job_done(&mut self, run: JobResult) -> Turn<SingleDone> {
        let job = self.job.take().ok_or(IoError::Unfinished)?;
        match run {
            Ok(outcome @ (BlobJobOutcome::Completed | BlobJobOutcome::Retired)) => {
                self.done.succeeded = self.done.succeeded.saturating_add(1);
                self.retire(job, &outcome)
            }
            // A member job ends only once delivered or no longer owed: a bootstrap counts a
            // deleted job as delivered, so a refusal retries instead.
            Ok(BlobJobOutcome::Failed) if job.1.distribution.is_some() => {
                self.reschedule(job, "the member did not take the version".to_string())
            }
            Ok(outcome @ BlobJobOutcome::Failed) => {
                self.done.failed = self.done.failed.saturating_add(1);
                self.retire(job, &outcome)
            }
            // No attempt, no error: the next unlock of a key makes the job due again.
            Ok(BlobJobOutcome::AwaitingKey(keys)) => {
                let park = ParkJobOperation::new(job.0, job.1, keys, self.now_ms);
                self.call(SingleStep::Parked, IoCall::child(park))
            }
            // The run saved its place: the job stays queued and due, and a later drain goes on.
            Ok(BlobJobOutcome::Continues) => {
                self.done.has_more_due = true;
                self.finish()
            }
            Ok(BlobJobOutcome::Ordinary(creator)) => {
                self.done.has_more_due = true;
                let settle = SettleRowsOperation::new(vec![ordinary_row(job, creator)?]);
                self.call(SingleStep::Rescheduled, settle.into_call())
            }
            Err(error) => self.reschedule(job, error),
        }
    }
}

/// Locks a running single job holds so clashing jobs wait for it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct JobLock {
    relationship: Option<Ulid>,
    target_node: NodeId,
    bucket: String,
    scope: LockScope,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LockScope {
    Bucket,
    Prefix(String),
    Key(String),
}

impl LockScope {
    fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Bucket, _) | (_, Self::Bucket) => true,
            (Self::Prefix(left), Self::Prefix(right)) => {
                left.starts_with(right.as_str()) || right.starts_with(left.as_str())
            }
            (Self::Prefix(prefix), Self::Key(key)) | (Self::Key(key), Self::Prefix(prefix)) => {
                key.starts_with(prefix.as_str())
            }
            (Self::Key(left), Self::Key(right)) => left == right,
        }
    }
}

impl JobLock {
    fn of(job: &BlobJobRecord) -> Self {
        let scope = match &job.input.target {
            ReplicateScopeTarget::Bucket => LockScope::Bucket,
            ReplicateScopeTarget::Prefix(prefix) => LockScope::Prefix(prefix.clone()),
            ReplicateScopeTarget::Object { key } | ReplicateScopeTarget::Version { key, .. } => {
                LockScope::Key(key.clone())
            }
        };
        Self {
            relationship: job.relationship_id,
            target_node: job.input.target_node_id,
            bucket: job.input.bucket.clone(),
            scope,
        }
    }

    fn clashes(&self, other: &Self) -> bool {
        if self.relationship.is_some() && self.relationship == other.relationship {
            return true;
        }
        self.target_node == other.target_node
            && self.bucket == other.bucket
            && self.scope.overlaps(&other.scope)
    }
}

/// Tracks waiting and running single jobs so clashing jobs never overlap.
#[derive(Debug, Default, PartialEq)]
struct SingleBatch {
    waiting: Vec<Job>,
    /// Lock of each running job, keyed by its window member index.
    running: HashMap<usize, JobLock>,
    /// Next window member index to assign, matching the group's emission order.
    next: usize,
}

impl SingleBatch {
    fn active(&self) -> usize {
        self.running.len()
    }

    /// Allocates the next window member index, matching the group's emission order.
    fn next_index(&mut self) -> usize {
        let index = self.next;
        self.next += 1;
        index
    }

    fn push_waiting(&mut self, jobs: Vec<Job>) {
        self.waiting.extend(jobs);
    }

    fn locks(&self) -> Vec<JobLock> {
        (self.running.values().cloned())
            .chain(self.waiting.iter().map(|(_, job)| JobLock::of(job)))
            .collect()
    }

    fn take_ready(&mut self, limit: usize) -> Vec<Job> {
        let mut ready = Vec::new();
        let mut kept = Vec::new();
        let mut held = Vec::new();
        for job in std::mem::take(&mut self.waiting) {
            let lock = JobLock::of(&job.1);
            let blocked = self.running.len() >= limit
                || self.running.values().any(|active| active.clashes(&lock))
                || held.iter().any(|waiting: &JobLock| waiting.clashes(&lock));
            if blocked {
                held.push(lock);
                kept.push(job);
            } else {
                let index = self.next_index();
                self.running.insert(index, lock);
                ready.push(job);
            }
        }
        self.waiting = kept;
        ready
    }

    fn finish(&mut self, index: usize) -> Result<(), BlobQueueError> {
        if self.running.remove(&index).is_none() {
            return Err(BlobQueueError::UnexpectedEvent(
                "unknown replication window member".to_string(),
            ));
        }
        Ok(())
    }
}

fn child_result<O>(result: GroupResult) -> Result<Result<O, BlobQueueError>, BlobQueueError>
where
    O: Send + std::fmt::Debug + PartialEq + 'static,
{
    match result {
        GroupResult::Done(event) => match *event {
            Event::Child(outcome) => Ok(IoResult::Child(outcome).child()?),
            other => Ok(Err(BlobQueueError::UnexpectedEvent(
                other.label().to_string(),
            ))),
        },
        other => Ok(Err(BlobQueueError::UnexpectedEvent(format!("{other:?}")))),
    }
}

pub(super) fn mark_failure(relationship: &mut SyncRelationship, error: &str) {
    relationship.status.last_error = Some(error.to_string());
    relationship.status.counters.failures = relationship.status.counters.failures.saturating_add(1);
    relationship.status.counters.consecutive_failures = relationship
        .status
        .counters
        .consecutive_failures
        .saturating_add(1);
}

pub(super) fn mark_progress(
    relationship: &mut SyncRelationship,
    (replicated, bytes): (u64, u64),
    now_ms: u64,
) {
    relationship.status.last_synced_at =
        Some(SystemTime::UNIX_EPOCH + Duration::from_millis(now_ms));
    relationship.status.counters.versions_synced = relationship
        .status
        .counters
        .versions_synced
        .saturating_add(replicated);
    relationship.status.counters.bytes_synced = relationship
        .status
        .counters
        .bytes_synced
        .saturating_add(bytes);
}

pub(super) fn mark_success(relationship: &mut SyncRelationship, synced: (u64, u64), now_ms: u64) {
    mark_progress(relationship, synced, now_ms);
    relationship.status.last_error = None;
    relationship.status.counters.consecutive_failures = 0;
}

pub(super) fn job_source_auth<'a>(
    job: &'a BlobJobRecord,
    creator: &'a AuthContext,
) -> &'a AuthContext {
    if job.reference_advance.is_some()
        && job
            .origin
            .as_ref()
            .is_some_and(|origin| origin.hop_count == 0)
    {
        &job.input.auth_context
    } else {
        creator
    }
}

/// The settle that puts an advance back as an ordinary version, still due, which the target
/// admits by the rights of the relationship's creator.
fn ordinary_row((key, job): Job, creator: AuthContext) -> Result<SettledRow, ConversionError> {
    let mut next_job = BlobJobRecord {
        writer_auth_context: Some(creator.clone()),
        reference_advance: None,
        ..job.clone()
    };
    next_job.input.auth_context = creator;
    settled_job(key, &job, Some(&next_job))
}

/// The settle that puts a failed job back with a backoff, and when it is due.
pub(super) fn reschedule_row(
    key: Vec<u8>,
    job: &BlobJobRecord,
    error: String,
    now_ms: u64,
) -> Result<(SettledRow, u64), BlobQueueError> {
    let attempts = job.attempts.saturating_add(1);
    let due_at_ms = now_ms.saturating_add(retry_delay_ms(attempts));
    let next_job = BlobJobRecord {
        input: job.input.clone(),
        source_delete_marker: job.source_delete_marker,
        due_at_ms,
        attempts,
        last_error: Some(error),
        relationship_id: job.relationship_id,
        enqueued_at_ms: job.enqueued_at_ms,
        origin: job.origin.clone(),
        upstream_sources: job.upstream_sources.clone(),
        writer_auth_context: job.writer_auth_context.clone(),
        reference_advance: job.reference_advance,
        distribution: job.distribution.clone(),
        job_id: job.job_id,
    };
    Ok((settled_job(key, job, Some(&next_job))?, due_at_ms))
}

fn cursor_key() -> Key {
    ByteView::from(REPLICATION_CURSOR_KEY.to_vec())
}

fn cursor_read() -> IoCall {
    read_row(NODE_STATE_KEYSPACE, cursor_key())
}

/// The stable failure category of a scope-level error. Only a peer rejection
/// carries one through; everything else is retryable.
fn scope_failure(error: &ReplicateScopeError) -> ReplicationFailure {
    error.failure()
}

/// The event of a finished or failed sync of `relationship`; `None` without a source bucket.
fn sync_event(
    relationship: &SyncRelationship,
    group_id: GroupId,
    versions_synced: u64,
    error: Option<&str>,
    (now_ms, event_id): (u64, Ulid),
) -> Option<WatchEvent> {
    let bucket = relationship.source.bucket()?;
    let node_id = relationship.source.node_id;
    let (kind, detail) = match error {
        Some(error) => (
            WatchEventKind::SyncFailed,
            WatchEventDetail::SyncFailed {
                group_id,
                node_id,
                bucket: bucket.to_string(),
                relationship_id: relationship.id,
                error: error.to_string(),
            },
        ),
        None => (
            WatchEventKind::SyncCompleted,
            WatchEventDetail::SyncCompleted {
                group_id,
                node_id,
                bucket: bucket.to_string(),
                relationship_id: relationship.id,
                versions_synced,
            },
        ),
    };
    Some(WatchEvent {
        event_id,
        realm_id: relationship.source.realm_id,
        kind,
        path: watch_resource_path(
            group_id,
            node_id,
            bucket,
            relationship.source.key_prefix().unwrap_or_default(),
        ),
        actor: relationship.created_by,
        occurred_at_ms: now_ms,
        detail,
    })
}

fn relationship_bucket<'a>(
    job: &BlobJobRecord,
    relationship: &'a SyncRelationship,
    relationship_id: Ulid,
) -> Result<&'a str, BlobJobOutcome> {
    if relationship.state != SyncState::Enabled {
        info!(
            %relationship_id,
            state = ?relationship.state,
            "Skipping replication job for disabled sync relationship"
        );
        return Err(BlobJobOutcome::Retired);
    }
    if job.reference_advance.is_some()
        && relationship.mode != SyncMode::Reference
        && relationship.reference_handling != ReferenceHandling::Preserve
    {
        return Err(BlobJobOutcome::Failed);
    }
    relationship.source.bucket().ok_or(BlobJobOutcome::Failed)
}

fn cursor_newer(candidate: &ReplicationScanCursor, current: &ReplicationScanCursor) -> bool {
    if candidate.generation != current.generation {
        return candidate.generation > current.generation;
    }
    match (&candidate.after, &current.after) {
        (Some(candidate), Some(current)) => candidate > current,
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => false,
    }
}

fn cursor_merge(
    candidate: ReplicationScanCursor,
    current: ReplicationScanCursor,
) -> ReplicationScanCursor {
    if cursor_newer(&candidate, &current) {
        candidate
    } else {
        ReplicationScanCursor {
            next_due_ms: match (candidate.next_due_ms, current.next_due_ms) {
                (Some(candidate), Some(current)) => Some(candidate.min(current)),
                (Some(candidate), None) => Some(candidate),
                (None, Some(current)) => Some(current),
                (None, None) => None,
            },
            ..current
        }
    }
}

#[cfg(test)]
mod step_tests {
    use super::super::page::deliver::MetadataPages;
    use super::*;
    use aruna_core::errors::StorageError;
    use aruna_core::structs::storage::encryption::BucketKeyRef;
    use aruna_core::structs::storage::replication_queue::{
        ReferenceAdvance, ReplicateScopeInput, ReplicationMode,
    };
    use aruna_core::user::id::UserId;

    fn empty_page() -> IoResult {
        IoResult::Page {
            rows: Vec::new(),
            next: None,
        }
    }

    #[test]
    fn empty_queue_ends() {
        let mut scan = ScanJobsOperation::new(5, 1);
        assert!(matches!(scan.first(), Ok(Next::Call(IoCall::Read(_)))));
        let turn = scan.next(IoResult::Values(vec![None]));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
        let Ok(Next::Done(found)) = scan.next(empty_page()) else {
            panic!("an empty queue ends the scan");
        };
        assert!(found.jobs.is_empty() && !found.has_more_due);
        assert_eq!(found.next_cursor.generation, 0);
    }

    #[test]
    fn unchanged_cursor_skipped() {
        let mut advance = AdvanceCursorOperation::new(ReplicationScanCursor::default());
        assert!(matches!(advance.first(), Ok(Next::Call(IoCall::Read(_)))));
        let answer = IoResult::Values(vec![None]);
        assert_eq!(advance.next(answer), Ok(Next::Done(())));
    }

    #[test]
    fn newer_cursor_written() {
        let candidate = ReplicationScanCursor {
            generation: 1,
            ..ReplicationScanCursor::default()
        };
        let mut advance = AdvanceCursorOperation::new(candidate);
        advance.first().unwrap();
        let turn = advance.next(IoResult::Values(vec![None]));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
        assert_eq!(advance.next(IoResult::Done), Ok(Next::Done(())));
    }

    #[test]
    fn jobless_reads_nothing() {
        let mut read = JobRelationshipsOperation::new(&[]);
        assert_eq!(read.first(), Ok(Next::Done(HashMap::new())));
    }

    /// An on-demand job of one version.
    fn version_job() -> BlobJobRecord {
        let input = ReplicateScopeInput {
            bucket: "bucket".to_string(),
            target: ReplicateScopeTarget::Version {
                key: "key".to_string(),
                version_id: Ulid::from_parts(5, 5),
            },
            target_node_id: iroh::SecretKey::from_bytes(&[2; 32]).public(),
            auth_context: AuthContext::anonymous(RealmId::from_bytes([9; 32])),
            replicate_delete_markers: true,
            mode: ReplicationMode::OnDemand,
        };
        BlobJobRecord::new(input, None, 0, Ulid::from_parts(9, 9))
    }

    /// The run of an on-demand version job whose scope ended with `outcome`.
    fn scoped(outcome: Result<ReplicateScopeResult, ReplicateScopeError>) -> JobResult {
        run_scoped(version_job(), outcome)
    }

    fn run_scoped(
        record: BlobJobRecord,
        outcome: Result<ReplicateScopeResult, ReplicateScopeError>,
    ) -> JobResult {
        let mut job = ProcessJobOperation::new(record, None, NodeRouting::default(), None);
        job.step = JobStep::Scope;
        let Ok(Next::Done(run)) = job.next(IoResult::Child(ChildOutcome::new(outcome))) else {
            panic!("the job run ends after its scope");
        };
        run
    }

    #[test]
    fn missing_source_fails() {
        let failed = |failure| ReplicateScopeResult {
            failed: 1,
            last_error: Some("failed".to_string()),
            failure: Some(failure),
            ..Default::default()
        };
        let missing = ReplicationFailure::SourceVersionMissing;
        assert_eq!(scoped(Ok(failed(missing))), Ok(BlobJobOutcome::Failed));
        let absent = Err(ReplicateScopeError::VersionNotFound);
        assert_eq!(scoped(absent), Ok(BlobJobOutcome::Failed));
        let key = BucketKeyRef::new(Ulid::from_parts(7, 7), 1);
        let mut mixed = failed(missing);
        mixed.awaiting.push(key);
        assert_eq!(
            scoped(Ok(mixed)),
            Ok(BlobJobOutcome::AwaitingKey(vec![key]))
        );
        // Temporary faults keep the job queued for its next attempt.
        assert!(scoped(Ok(failed(ReplicationFailure::Other))).is_err());
        let storage = Err(ReplicateScopeError::StorageError(StorageError::KeyNotFound));
        assert!(scoped(storage).is_err());
    }

    #[test]
    fn copied_predecessor_requeued() {
        // The target kept a copy of the version before, so the same job goes on without its
        // advance, still due, and the target asks for the rights of the sync's creator.
        let mut job = version_job().with_reference_advance(ReferenceAdvance {
            generation: 8,
            predecessor: Ulid::from_parts(4, 4),
        });
        job.writer_auth_context = None;
        let creator = AuthContext {
            user_id: UserId::local(Ulid::from_parts(6, 6), RealmId::from_bytes([9; 32])),
            ..AuthContext::anonymous(RealmId::from_bytes([9; 32]))
        };
        let refused = ReplicateScopeResult {
            failed: 1,
            failure: Some(ReplicationFailure::OrdinaryNeeded),
            ..Default::default()
        };
        let mut run = ProcessJobOperation::new(job.clone(), None, NodeRouting::default(), None);
        run.step = JobStep::Scope;
        run.creator = Some(creator.clone());
        let outcome: Result<_, ReplicateScopeError> = Ok(refused);
        let ended = run.next(IoResult::Child(ChildOutcome::new(outcome)));
        let ordinary = BlobJobOutcome::Ordinary(creator.clone());
        assert_eq!(ended, Ok(Next::Done(Ok(ordinary))));
        let key = blob_job_key(&job).unwrap();
        let row = ordinary_row((key.to_vec(), job.clone()), creator.clone()).unwrap();
        let (_, stored, value) = row.write.unwrap();
        assert_eq!(stored, key);
        let again = BlobJobRecord::from_bytes(&value).unwrap();
        let mut expected = version_job().with_writer_auth(creator.clone());
        expected.input.auth_context = creator;
        assert_eq!(again, expected);
        assert_eq!(*row.seen, *job.to_bytes().unwrap());
    }

    #[test]
    fn refusal_keeps_waiting() {
        // A version refused for good does not retire one that still waits for its key.
        let key = BucketKeyRef::new(Ulid::from_parts(7, 7), 1);
        for failure in [
            ReplicationFailure::AccessDenied,
            ReplicationFailure::WriterDenied,
            ReplicationFailure::PlaintextRefused,
        ] {
            let refused = ReplicateScopeResult {
                failed: 1,
                failure: Some(failure),
                awaiting: vec![key],
                ..Default::default()
            };
            let waits = BlobJobOutcome::AwaitingKey(vec![key]);
            assert_eq!(scoped(Ok(refused)), Ok(waits));
        }
    }

    #[test]
    fn batch_starts_obligations() {
        let routing = NodeRouting::default();
        let mut batch = ProcessBatchOperation::new(MetadataPages, routing, None);
        assert!(matches!(batch.first(), Ok(Next::Call(IoCall::Child(_)))));
    }

    /// A copy of `key`, or of the whole bucket without one, to node `target` for the sync `link`.
    fn copy_job(link: Option<u64>, target: u8, key: &str) -> Job {
        let realm_id = RealmId::from_bytes([9; 32]);
        let scope = match key {
            "" => ReplicateScopeTarget::Bucket,
            key => ReplicateScopeTarget::Object {
                key: key.to_string(),
            },
        };
        let input = ReplicateScopeInput {
            bucket: "bucket".to_string(),
            target: scope,
            target_node_id: iroh::SecretKey::from_bytes(&[target; 32]).public(),
            auth_context: AuthContext::anonymous(realm_id),
            replicate_delete_markers: true,
            mode: ReplicationMode::OnDemand,
        };
        let mut job = BlobJobRecord::new(input, None, 0, Ulid::generate());
        job.relationship_id = link.map(|link| Ulid::from_parts(link, 1));
        (blob_job_key(&job).unwrap().to_vec(), job)
    }

    fn copy_key(job: &BlobJobRecord) -> &str {
        match &job.input.target {
            ReplicateScopeTarget::Object { key } => key,
            _ => "",
        }
    }

    /// A drain whose jobs, delays and rounds end only when a test says so.
    struct Window {
        batch: ProcessBatchOperation<MetadataPages>,
        emitted: usize,
    }

    impl Window {
        /// The window over the jobs that the first round found.
        fn open(jobs: Vec<Job>) -> Self {
            let batch = ProcessBatchOperation::new(MetadataPages, NodeRouting::default(), None);
            let mut window = Self { batch, emitted: 0 };
            window.batch.first().unwrap();
            let found = IoResult::Child(ChildOutcome::new(round_found(jobs)));
            let turn = window.batch.next(found);
            assert_eq!(window.took(turn), None);
            assert!(window.batch.delay.is_some());
            window
        }

        /// Counts the members a turn starts, or answers how the drain ended.
        fn took(&mut self, turn: BatchTurn) -> Option<Result<BlobDrainResult, BlobQueueError>> {
            match turn {
                Ok(Next::Call(IoCall::Group(group))) => self.emitted += group.members.len(),
                Ok(Next::Wait) => {}
                Ok(Next::Done(result)) => return Some(Ok(result)),
                Err(error) => return Some(Err(error)),
                other => panic!("unexpected turn: {other:?}"),
            }
            assert_eq!(
                self.batch.batch.next, self.emitted,
                "indexes follow the members"
            );
            None
        }

        fn member(
            &mut self,
            index: usize,
            event: Event,
        ) -> Option<Result<BlobDrainResult, BlobQueueError>> {
            let result = GroupResult::Done(Box::new(event));
            let event = IoResult::Group(GroupEvent::Member { index, result });
            let turn = self.batch.next(event);
            self.took(turn)
        }

        /// Ends the running copy of `key`.
        fn end(
            &mut self,
            key: &str,
            done: Result<SingleDone, BlobQueueError>,
        ) -> Option<Result<BlobDrainResult, BlobQueueError>> {
            let running = self.batch.batch.running.iter();
            let index = running.filter(|(_, lock)| lock.scope == LockScope::Key(key.to_string()));
            let index = index
                .map(|(index, _)| *index)
                .min()
                .expect("a running copy");
            self.member(index, Event::Child(ChildOutcome::new(done)))
        }

        fn copied(&mut self, key: &str) -> Option<Result<BlobDrainResult, BlobQueueError>> {
            let done = SingleDone {
                succeeded: 1,
                ..SingleDone::default()
            };
            self.end(key, Ok(done))
        }

        /// Runs the next further round over the queued `rows`, which holds back what clashes.
        fn round(&mut self, rows: Vec<Job>) {
            let delay = self.batch.delay.expect("a delay runs beside the copies");
            assert_eq!(self.member(delay, Event::Delayed), None);
            let round = self.batch.round.expect("a round follows the delay");
            let room = REPLICATION_BATCH_SIZE - self.batch.batch.waiting.len();
            let (found, _) = scan_round(self.batch.batch.locks(), room, rows);
            assert_eq!(
                self.member(
                    round,
                    Event::Child(ChildOutcome::new(Ok::<_, BlobQueueError>(found)))
                ),
                None
            );
        }

        /// Ends the last copy, after which the cursor goes back for the jobs that were left out.
        fn last(&mut self, key: &str) -> Result<BlobDrainResult, BlobQueueError> {
            assert_eq!(self.copied(key), None);
            let rewind = self.batch.rewind.expect("the cursor goes back");
            let moved = ChildOutcome::new(Ok::<_, BlobQueueError>(()));
            self.member(rewind, Event::Child(moved))
                .expect("the drain ends")
        }

        fn running(&self) -> Vec<String> {
            let scopes = self
                .batch
                .batch
                .running
                .values()
                .map(|lock| match &lock.scope {
                    LockScope::Key(key) => key.clone(),
                    _ => "bucket".to_string(),
                });
            let mut keys: Vec<String> = scopes.collect();
            keys.sort();
            keys
        }
    }

    fn round_found(singles: Vec<Job>) -> Result<RoundOutput, BlobQueueError> {
        Ok(RoundOutput {
            jobs: singles.len(),
            singles,
            ..RoundOutput::default()
        })
    }

    /// What a round hands back from the due `rows`, and how it moves the scan cursor.
    fn scan_round(busy: Vec<JobLock>, room: usize, mut rows: Vec<Job>) -> (RoundOutput, IoCall) {
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        let cursors = CatchUpCursors::default();
        let mut round = DrainRoundOperation::new(MetadataPages, None, cursors, (busy, room), 0);
        let scan = BlobJobScan {
            jobs: rows,
            generation: 3,
            has_more_due: false,
            next_due_ms: None,
            next_cursor: ReplicationScanCursor {
                generation: 4,
                ..ReplicationScanCursor::default()
            },
        };
        round.scanned(scan).unwrap();
        let Ok(Next::Call(moved)) = round.delivered(PageReport::default()) else {
            panic!("a round moves the cursor last");
        };
        (std::mem::take(&mut round.out), moved)
    }

    // A long copy holds only its own place: the others go on, and the drain ends with the last one.
    #[test]
    fn stalled_allows_others() {
        let jobs = (0..6).map(|number| copy_job(None, number + 2, &format!("k{number}")));
        let mut window = Window::open(jobs.collect());
        assert_eq!(window.running(), ["k0", "k1", "k2", "k3"]);
        for key in ["k1", "k2", "k3", "k4", "k5"] {
            assert_eq!(window.copied(key), None);
            assert!(window.running().len() <= PARALLEL_JOBS);
        }
        assert_eq!(window.running(), ["k0"]);
        let ended = window.copied("k0").unwrap().unwrap();
        assert_eq!((ended.processed, ended.succeeded, ended.failed), (6, 6, 0));
    }

    // Two copies of one key to one node, copies of one sync, and a copy of the whole bucket beside
    // one of its files never run together.
    #[test]
    fn clashing_jobs_wait() {
        let mut window = Window::open(vec![
            copy_job(None, 2, "a"),
            copy_job(None, 2, "a"),
            copy_job(Some(1), 3, "b"),
            copy_job(Some(1), 4, "c"),
            copy_job(None, 3, ""),
        ]);
        assert_eq!(window.running(), ["a", "b"]);
        assert_eq!(window.copied("a"), None);
        assert_eq!(window.running(), ["a", "b"]);
        assert_eq!(window.copied("b"), None);
        assert_eq!(window.running(), ["a", "bucket", "c"]);
    }

    // A file that is queued while a long copy runs is copied beside it, and the row of the running
    // copy, which is still due, does not start it again.
    #[test]
    fn late_job_starts() {
        let long = copy_job(Some(1), 2, "long");
        let mut window = Window::open(vec![long.clone()]);
        window.round(vec![long.clone(), copy_job(Some(2), 3, "late")]);
        assert_eq!(window.running(), ["late", "long"]);
        assert_eq!(window.copied("late"), None);
        window.round(vec![long]);
        assert_eq!(window.running(), ["long"]);
        let ended = window.last("long").unwrap();
        assert_eq!((ended.processed, ended.succeeded), (2, 2));
        assert!(ended.has_more_due);
    }

    // When the first of two long copies ends, the next file of its sync starts beside the other.
    #[test]
    fn overlap_frees_sync() {
        let (first, second) = (copy_job(Some(1), 2, "a1"), copy_job(Some(2), 3, "b1"));
        let next = copy_job(Some(1), 2, "a2");
        let mut window = Window::open(vec![first.clone()]);
        window.round(vec![first.clone(), second.clone()]);
        window.round(vec![first, second.clone(), next.clone()]);
        assert_eq!(window.running(), ["a1", "b1"]);
        assert_eq!(window.copied("a1"), None);
        window.round(vec![second, next]);
        assert_eq!(window.running(), ["a2", "b1"]);
    }

    // After an error the waiting jobs stay queued, and later rounds go on while a copy runs.
    #[test]
    fn error_keeps_rounds() {
        let (long, waits) = (copy_job(Some(1), 2, "long"), copy_job(Some(1), 2, "waits"));
        let mut window = Window::open(vec![long.clone(), waits, copy_job(Some(2), 3, "fails")]);
        let error = BlobQueueError::Storage(StorageError::KeyNotFound);
        assert_eq!(window.end("fails", Err(error)), None);
        assert!(window.batch.batch.waiting.is_empty());
        window.round(vec![long, copy_job(Some(3), 4, "late")]);
        assert_eq!(window.running(), ["late", "long"]);
        assert_eq!(window.copied("late"), None);
        assert!(window.last("long").is_err());
    }

    // What a round leaves out stays due: a clash, and what has no room behind the cursor.
    #[test]
    fn left_out_stays() {
        let rows = vec![copy_job(Some(1), 2, "a"), copy_job(Some(2), 3, "b")];
        let busy = vec![JobLock::of(&rows[0].1)];
        let (found, _) = scan_round(busy, 64, rows.clone());
        assert_eq!((found.jobs, copy_key(&found.singles[0].1)), (1, "b"));
        assert!(found.has_more_due && found.left_out);

        // A scan that finds nothing due rests, also at the end of a long queue.
        let (found, _) = scan_round(Vec::new(), 64, Vec::new());
        assert!(!found.has_more_due && !found.left_out);

        let moves = |generation, after| {
            let cursor = ReplicationScanCursor {
                generation,
                after,
                next_due_ms: None,
            };
            IoCall::child(AdvanceCursorOperation::new(cursor))
        };
        let (found, moved) = scan_round(Vec::new(), 1, rows.clone());
        assert_eq!((found.jobs, found.singles.len()), (1, 1));
        assert_eq!(moved, moves(3, Some(found.singles[0].0.clone())));
        assert!(found.has_more_due && !found.left_out);

        let (found, moved) = scan_round(Vec::new(), 0, rows);
        assert_eq!((found.jobs, found.singles.len()), (0, 0));
        assert!(found.has_more_due && found.left_out);
        assert_eq!(moved, moves(4, None));
    }
}
