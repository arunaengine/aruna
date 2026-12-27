//! Runs a storage purge in turns: each turn is one operation up to the next point where the job
//! may stop, so the caller checks for a cancel or shutdown between turns.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobEffect, JobEvent, JobReport, JobStops};
use aruna_core::keyspaces::{
    BLOB_VERSIONS_KEYSPACE, BUCKET_CREATION_KEYSPACE, RENAMED_ROW_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::{JobError, JobProgress, JobResultPayload};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BucketInfo, VersionKey, incarnation, object_permission_path,
};
use aruna_core::structs::storage::multipart::MultipartUpload;
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::storage_purge::{
    StoragePurgeCheckpoint, StoragePurgeResult, StoragePurgeScope, StoragePurgeSpec,
};
use aruna_core::structs::storage::table_bucket::{TableClass, TableWrite};
use aruna_core::types::Key;
use ulid::Ulid;

use super::super::store::job_calls::{RenewOutcome, flush_progress, put_purge_checkpoint};
use super::super::store::mutation_error::JobMutationError;
use super::super::store::row_calls::read_purge_checkpoint;
use super::storage_audit::{WriteAuditOperation, purge_audit_record};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::jobs::JobRunOutcome;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::storage::listing::{
    ListUploadsResult, ListVersionsItem, ListVersionsResult,
};
use aruna_ops_data::blob::pause::{PauseError, PausePurgeOperation, PausedOperation};
use aruna_ops_data::blob::purge::{
    PlanFilesOperation, PurgeFilesError, StorageFile, StorageFilesOperation,
};
use aruna_ops_data::s3::bucket::delete::{DeleteBucketError, DeleteBucketOperation};
use aruna_ops_data::s3::bucket::table::{LiveTablesOperation, ReadTableError};
use aruna_ops_data::s3::fence_store::AcquireFenceOperation;
use aruna_ops_data::s3::multipart::abort::{
    AbortUploadError, AbortUploadInput, AbortUploadOperation,
};
use aruna_ops_data::s3::multipart::uploads::{
    ListUploadsError, ListUploadsInput, ListUploadsOperation,
};
use aruna_ops_data::s3::object::delete::DeleteObjectError;
use aruna_ops_data::s3::object::delete::bulk::{
    BulkDeleteEntry, BulkDeleteInput, BulkDeleteOperation, BulkDeleteOutcome,
};
use aruna_ops_data::s3::object::versions::{
    ListVersionsError, ListVersionsInput, ListVersionsOperation,
};
use aruna_ops_data::s3::purge_fence::PurgeFenceError;
use aruna_ops_data::transfer::pinned::{PinnedError, ReleaseGuards, VersionPinsOperation};
use aruna_ops_data::transfer::release::BucketScope;
use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;

const PURGE_BATCH_SIZE: usize = 1_000;
/// How often a paused purge looks whether it was resumed.
const PAUSE_POLL: Duration = Duration::from_secs(2);

/// Runs a whole storage purge for its job: it takes the write fence, then runs turn after turn
/// and asks the job's host between them whether to stop. With `files` it also plans the release
/// of the linked-storage files of the versions.
#[derive(Debug, PartialEq)]
pub struct PurgeJobOperation {
    job_id: JobId,
    scope: StoragePurgeScope,
    run: Option<PurgeRun>,
    step: JobStep,
}

type JobNext = Result<Next<JobRunOutcome>, IoError>;

impl Operation for PurgeJobOperation {
    type Output = JobRunOutcome;
    type Error = IoError;

    fn first(&mut self) -> JobNext {
        let (job_id, scope) = (self.job_id, self.scope.clone());
        let build = move || AcquireFenceOperation::new(job_id, scope.clone());
        Ok(Next::Call(IoCall::retry_with(build, &job_id.to_bytes())))
    }

    fn next(&mut self, result: IoResult) -> JobNext {
        match std::mem::replace(&mut self.step, JobStep::Stops) {
            JobStep::Fence => self.fence_acquired(result),
            JobStep::Tables => self.tables_checked(result),
            JobStep::Stops => self.stops_answered(result),
            JobStep::Turn => Ok(self.turn_ended(result.child()?)),
            JobStep::Reported(turn) => self.turn_reported(result, turn),
            JobStep::Paused => self.pause_waited(result),
            JobStep::Resume(outcome) => self.pause_lifted(result, *outcome),
        }
    }
}

impl PurgeJobOperation {
    pub fn new(run: PurgeRun) -> Self {
        Self {
            job_id: run.job_id,
            scope: run.spec.scope.clone(),
            run: Some(run),
            step: JobStep::Fence,
        }
    }

    fn check_tables(&mut self) -> Next<JobRunOutcome> {
        let (StoragePurgeScope::Bucket { bucket }, Some(run)) = (&self.scope, &self.run) else {
            return self.ask_stops();
        };
        self.step = JobStep::Tables;
        let live = LiveTablesOperation::new(bucket.clone(), run.spec.group_id);
        Next::Call(IoCall::child(live))
    }

    fn ask_stops(&mut self) -> Next<JobRunOutcome> {
        self.step = JobStep::Stops;
        Next::Call(job_call(JobEffect::Stops))
    }

    /// The planned files wait in the cleanup queue until the job has ended, so every end but a
    /// shutdown lifts the pause mark.
    fn finish(&mut self, outcome: JobRunOutcome) -> Next<JobRunOutcome> {
        if outcome == JobRunOutcome::Interrupted {
            return Next::Done(outcome);
        }
        self.step = JobStep::Resume(Box::new(outcome));
        let resume = PausePurgeOperation::new(self.job_id.as_ulid(), false);
        Next::Call(IoCall::child(resume))
    }

    fn stops_read(&mut self, stops: JobStops) -> JobNext {
        if stops.cancelled {
            return Ok(self.finish(JobRunOutcome::Cancelled));
        }
        if stops.shutdown {
            return Ok(self.finish(JobRunOutcome::Interrupted));
        }
        let Some(run) = self.run.take() else {
            return Err(IoError::Unfinished);
        };
        self.step = JobStep::Turn;
        Ok(Next::Call(IoCall::child(PurgeTurnOperation::new(run, 0))))
    }

    fn turn_ended(&mut self, end: Result<TurnEnd, PurgeStop>) -> Next<JobRunOutcome> {
        let end = match end {
            Ok(end) => end,
            Err(PurgeStop::Cancelled) => return self.finish(JobRunOutcome::Cancelled),
            Err(PurgeStop::Failed(error)) => return self.finish(JobRunOutcome::Failed(error)),
        };
        let report = JobReport {
            current: Some(end.run.progress.current),
            total: end.run.progress.total,
            ..JobReport::default()
        };
        self.run = Some(*end.run);
        self.step = JobStep::Reported(end.turn);
        Next::Call(job_call(JobEffect::Report(report)))
    }

    fn fence_acquired(&mut self, result: IoResult) -> JobNext {
        match result.child::<(), PurgeFenceError>()? {
            Ok(()) => Ok(self.check_tables()),
            Err(error) => Ok(Next::Done(JobRunOutcome::Failed(fence_error(error)))),
        }
    }

    fn tables_checked(&mut self, result: IoResult) -> JobNext {
        match result.child::<bool, ReadTableError>()? {
            Ok(false) => Ok(self.ask_stops()),
            Ok(true) => Ok(self.finish(JobRunOutcome::Failed(JobError::permanent(
                "the table bucket still holds a live namespace",
            )))),
            Err(error) => Ok(self.finish(JobRunOutcome::Failed(JobError::retryable(
                error.to_string(),
            )))),
        }
    }

    fn stops_answered(&mut self, result: IoResult) -> JobNext {
        match job_event(result)? {
            JobEvent::Stops(stops) => self.stops_read(stops),
            _ => Err(IoError::Unexpected {
                expected: "JobEvent::Stops",
                got: "another job event",
            }),
        }
    }

    fn turn_reported(&mut self, result: IoResult, turn: PurgeTurn) -> JobNext {
        job_event(result)?;
        match turn {
            PurgeTurn::Continue => Ok(self.ask_stops()),
            PurgeTurn::Paused => {
                self.step = JobStep::Paused;
                Ok(Next::Call(job_call(JobEffect::Pause(PAUSE_POLL))))
            }
            PurgeTurn::Finished(result) => {
                let payload = JobResultPayload::StoragePurge(result);
                Ok(self.finish(JobRunOutcome::Succeeded(payload)))
            }
        }
    }

    fn pause_waited(&mut self, result: IoResult) -> JobNext {
        job_event(result)?;
        Ok(self.ask_stops())
    }

    fn pause_lifted(&mut self, result: IoResult, outcome: JobRunOutcome) -> JobNext {
        if let Err(error) = result.child::<(), PauseError>()? {
            tracing::warn!(%error, "A purge's pause mark could not be removed");
        }
        Ok(Next::Done(outcome))
    }
}

#[derive(Debug, PartialEq)]
enum JobStep {
    Fence,
    /// A whole table bucket is purged only while no namespace is live, checked under the fence.
    Tables,
    Stops,
    Turn,
    Reported(PurgeTurn),
    Paused,
    Resume(Box<JobRunOutcome>),
}

/// The state of one purge across its turns.
#[derive(Debug, PartialEq)]
pub struct PurgeRun {
    job_id: JobId,
    token: Ulid,
    spec: StoragePurgeSpec,
    files: bool,
    routing: NodeRouting,
    serving: Option<(NodeId, RealmId)>,
    progress: JobProgress,
    checkpoint: StoragePurgeCheckpoint,
    /// The bucket as the purge found it, when it exists in the authorized group.
    bucket: Option<BucketInfo>,
    /// The trail is published only for the bucket incarnation the purge began on.
    incarnation: Option<u128>,
    guards: Option<ReleaseGuards>,
    phase: PurgePhase,
}

impl PurgeRun {
    pub fn new(
        (job_id, token): (JobId, Ulid),
        spec: &StoragePurgeSpec,
        files: bool,
        (routing, serving): (NodeRouting, Option<(NodeId, RealmId)>),
        progress: JobProgress,
    ) -> Self {
        Self {
            job_id,
            token,
            spec: spec.clone(),
            files,
            routing,
            serving,
            progress,
            checkpoint: StoragePurgeCheckpoint::default(),
            bucket: None,
            incarnation: None,
            guards: None,
            phase: PurgePhase::Begin,
        }
    }

    /// The progress so far, which the job's heartbeat reports.
    pub fn progress(&self) -> &JobProgress {
        &self.progress
    }

    fn scope(&self) -> &StoragePurgeScope {
        &self.spec.scope
    }

    fn total(&self) -> u64 {
        (self.checkpoint.initial_versions)
            .saturating_add(self.checkpoint.initial_multipart_uploads)
            .saturating_add(u64::from(self.scope().is_bucket()))
    }

    fn versions_call(
        &self,
        limit: usize,
        key_marker: Option<String>,
        version_id_marker: Option<Ulid>,
    ) -> IoCall {
        IoCall::child(ListVersionsOperation::new(ListVersionsInput {
            bucket: self.scope().bucket().to_string(),
            prefix: self.scope().list_prefix().map(str::to_string),
            delimiter: None,
            key_marker,
            version_id_marker,
            max_keys: Some(limit),
        }))
    }

    fn uploads_call(
        &self,
        limit: usize,
        key_marker: Option<String>,
        upload_id_marker: Option<Ulid>,
    ) -> IoCall {
        let list = ListUploadsOperation::new(ListUploadsInput {
            bucket: self.scope().bucket().to_string(),
            prefix: self.scope().list_prefix().map(str::to_string),
            delimiter: None,
            key_marker,
            upload_id_marker,
            max_uploads: limit,
        });
        IoCall::child(list.including_in_progress())
    }

    fn rows_call(&self, after: Option<Key>) -> Result<IoCall, PurgeStop> {
        let prefix = match self.scope() {
            StoragePurgeScope::File { bucket, key } => VersionKey::object_prefix(bucket, key),
            StoragePurgeScope::Prefix { bucket, .. } | StoragePurgeScope::Bucket { bucket } => {
                VersionKey::bucket_prefix(bucket)
            }
        }
        .map_err(|error| retry(format!("purge version key prefix failed: {error}")))?;
        Ok(IoCall::Page {
            space: BLOB_VERSIONS_KEYSPACE,
            prefix: prefix.into(),
            after,
            limit: PURGE_BATCH_SIZE,
        })
    }

    fn pins_call(&self, queries: Vec<MembershipQuery>) -> Result<IoCall, PurgeStop> {
        let Some(info) = &self.bucket else {
            return Err(retry("the purge lost its bucket"));
        };
        let spec = &self.spec;
        let scope = BucketScope {
            realm_id: spec.auth_context.realm_id,
            node_id: spec.node_id,
            bucket: spec.scope.bucket(),
            info,
        };
        let pins = VersionPinsOperation::new(scope, &spec.auth_context, queries);
        Ok(IoCall::child(pins))
    }

    fn authorize_call(&self, key: &str) -> IoCall {
        let spec = &self.spec;
        let path = object_permission_path(
            spec.auth_context.realm_id,
            spec.group_id,
            spec.node_id,
            spec.scope.bucket(),
            key,
        );
        IoCall::child(AuthorizeOperation::new(
            spec.auth_context.realm_id,
            &spec.auth_context,
            &path,
            &Permission::WRITE,
            PolicyRequestExtras::rest(),
        ))
    }

    fn bucket_exists(&self) -> bool {
        self.bucket.is_some()
    }
}

/// Runs one turn of a purge.
#[derive(Debug, PartialEq)]
pub struct PurgeTurnOperation {
    run: Option<Box<PurgeRun>>,
    now_ms: u64,
    step: TurnStep,
    /// Where `DeleteRows` goes once its current batch is deleted.
    after_batch: Option<PurgePhase>,
}

type TurnNext = Result<Next<TurnEnd>, PurgeStop>;

impl Operation for PurgeTurnOperation {
    type Output = TurnEnd;
    type Error = PurgeStop;

    /// The job's token owns the purge; it drops the index keys of versions it deleted.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> TurnNext {
        let run = self.run()?;
        match &run.phase {
            PurgePhase::Begin => {
                let read = GetBucketOperation::new(run.scope().bucket().to_string());
                self.call(TurnStep::Bucket, IoCall::child(read))
            }
            PurgePhase::CountVersions {
                key_marker,
                version_marker,
                ..
            } => {
                let list = run.versions_call(PURGE_BATCH_SIZE, key_marker.clone(), *version_marker);
                self.call(TurnStep::Versions, list)
            }
            PurgePhase::CountUploads {
                key_marker,
                upload_marker,
                ..
            } => {
                let list = run.uploads_call(PURGE_BATCH_SIZE, key_marker.clone(), *upload_marker);
                self.call(TurnStep::Uploads, list)
            }
            PurgePhase::AbortPage | PurgePhase::DeletePage | PurgePhase::DeleteRows { .. } => {
                self.pause_check()
            }
            PurgePhase::AbortUpload { .. } => self.abort_next(),
            PurgePhase::Guards {
                key_marker,
                version_marker,
            } => {
                let list = run.versions_call(PURGE_BATCH_SIZE, key_marker.clone(), *version_marker);
                self.call(TurnStep::GuardList, list)
            }
            PurgePhase::FinalList => {
                let list = run.versions_call(1, None, None);
                self.call(TurnStep::FinalVersions, list)
            }
        }
    }

    fn next(&mut self, result: IoResult) -> TurnNext {
        match std::mem::replace(&mut self.step, TurnStep::Start) {
            TurnStep::Start => Err(retry("the purge turn got an answer before a call")),
            TurnStep::Bucket => self.bucket_read(result.child()?),
            TurnStep::Incarnation(info) => self.incarnation_read(result, *info),
            TurnStep::Checkpoint => self.begun(result),
            TurnStep::Versions => self.versions_counted(result),
            TurnStep::Uploads => self.uploads_counted(result),
            TurnStep::PutInitial => self.initial_written(result),
            TurnStep::PutBatch { prove } => self.batch_written(result, prove),
            TurnStep::Flush(after) => self.progress_flushed(result, after),
            TurnStep::Paused => self.pause_read(result),
            TurnStep::AbortList => self.abort_listed(result),
            TurnStep::AbortAuthorized => self.abort_authorized(result),
            TurnStep::Aborted => self.aborted(result.child()?),
            TurnStep::GuardList => self.guard_listed(result),
            TurnStep::GuardPins {
                truncated,
                key_marker,
                version_marker,
            } => self.guards_read(result, truncated, key_marker, version_marker),
            TurnStep::DeleteList => self.delete_listed(result),
            TurnStep::RowList => self.rows_listed(result),
            TurnStep::RowPins(entries) => self.row_pins_read(result, entries),
            TurnStep::DeleteAuthorized { keys, entries } => {
                self.key_authorized(result, keys, entries)
            }
            TurnStep::Files(entries) => self.files_listed(result, entries),
            TurnStep::Plan { entries, indexes } => self.files_planned(result, entries, indexes),
            TurnStep::Deleted { indexes, batch } => self.deleted(result.child()?, indexes, batch),
            TurnStep::Dropped { batch } => self.indexes_dropped(result, batch),
            TurnStep::FinalVersions => self.final_versions_read(result),
            TurnStep::FinalUploads => self.final_uploads_read(result),
            TurnStep::BucketDeleted => self.bucket_deleted(result),
            TurnStep::Proved { deleted } => self.absence_proved(result, deleted),
            TurnStep::Audit { deleted } => self.audit_written(result, deleted),
        }
    }
}

impl PurgeTurnOperation {
    pub fn new(run: PurgeRun, now_ms: u64) -> Self {
        Self {
            run: Some(Box::new(run)),
            now_ms,
            step: TurnStep::Start,
            after_batch: None,
        }
    }

    fn run(&mut self) -> Result<&mut PurgeRun, PurgeStop> {
        self.run
            .as_deref_mut()
            .ok_or_else(|| retry("the purge turn already ended"))
    }

    fn end(&mut self, turn: PurgeTurn) -> TurnNext {
        let run = self
            .run
            .take()
            .ok_or_else(|| retry("the purge turn already ended"))?;
        Ok(Next::Done(TurnEnd { run, turn }))
    }

    fn call(&mut self, step: TurnStep, call: IoCall) -> TurnNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn flush(&mut self, after: AfterFlush) -> TurnNext {
        let now_ms = self.now_ms;
        let run = self.run()?;
        let flush = flush_progress(run.job_id, run.token, run.progress.clone(), now_ms);
        self.call(TurnStep::Flush(after), IoCall::child(flush))
    }

    fn put_checkpoint(&mut self, step: TurnStep) -> TurnNext {
        let run = self.run()?;
        let put = put_purge_checkpoint(run.job_id, run.token, &run.checkpoint);
        self.call(step, IoCall::child(put))
    }

    /// Records a finished batch of `completed` objects: progress first, then the checkpoint.
    fn finish_batch(&mut self, completed: u64, prove: bool) -> TurnNext {
        let run = self.run()?;
        run.checkpoint.batches_completed = run.checkpoint.batches_completed.saturating_add(1);
        run.progress.current = run.progress.current.saturating_add(completed);
        self.flush(AfterFlush::Checkpoint { prove })
    }

    fn set_phase(&mut self, phase: PurgePhase) -> Result<(), PurgeStop> {
        self.run()?.phase = phase;
        Ok(())
    }

    fn count_versions(purpose: CountFor) -> PurgePhase {
        PurgePhase::CountVersions {
            purpose,
            key_marker: None,
            version_marker: None,
            counted: 0,
        }
    }

    fn begun(&mut self, result: IoResult) -> TurnNext {
        let checkpoint = result
            .child::<Option<StoragePurgeCheckpoint>, JobMutationError>()?
            .map_err(|error| retry(format!("purge checkpoint read failed: {error}")))?;
        let run = self.run()?;
        let purpose = match checkpoint {
            Some(checkpoint) => {
                run.checkpoint = checkpoint;
                run.progress.total = Some(run.total());
                CountFor::Remaining
            }
            None => CountFor::Initial,
        };
        run.phase = Self::count_versions(purpose);
        self.end(PurgeTurn::Continue)
    }

    fn versions_counted(&mut self, result: IoResult) -> TurnNext {
        let page = version_page(self.run()?.scope(), versions_of(result)?);
        let run = self.run()?;
        let PurgePhase::CountVersions {
            purpose,
            counted,
            key_marker,
            version_marker,
        } = &mut run.phase
        else {
            return Err(retry("the purge lost its version count"));
        };
        *counted = counted.saturating_add(page.items.len() as u64);
        if page.is_truncated {
            if page.next_key_marker.is_none() {
                return Err(retry("version inventory truncated without a cursor"));
            }
            *key_marker = page.next_key_marker;
            *version_marker = page.next_version_marker;
        } else {
            run.phase = PurgePhase::CountUploads {
                purpose: *purpose,
                versions: *counted,
                key_marker: None,
                upload_marker: None,
                counted: 0,
            };
        }
        self.end(PurgeTurn::Continue)
    }

    fn uploads_counted(&mut self, result: IoResult) -> TurnNext {
        let page = upload_page(self.run()?.scope(), uploads_of(result)?);
        let run = self.run()?;
        let PurgePhase::CountUploads {
            purpose,
            versions,
            counted,
            key_marker,
            upload_marker,
        } = &mut run.phase
        else {
            return Err(retry("the purge lost its upload count"));
        };
        *counted = counted.saturating_add(page.uploads.len() as u64);
        if page.is_truncated {
            if page.next_key_marker.is_none() {
                return Err(retry("multipart inventory truncated without a cursor"));
            }
            *key_marker = page.next_key_marker;
            *upload_marker = page.next_upload_marker;
            return self.end(PurgeTurn::Continue);
        }
        let (purpose, versions, uploads) = (*purpose, *versions, *counted);
        match purpose {
            CountFor::Initial => {
                run.checkpoint.initial_versions = versions;
                run.checkpoint.initial_multipart_uploads = uploads;
                run.phase = Self::count_versions(CountFor::Remaining);
                run.progress.total = Some(run.total());
                self.put_checkpoint(TurnStep::PutInitial)
            }
            CountFor::Remaining => {
                let bucket = u64::from(run.scope().is_bucket() && run.bucket_exists());
                let remaining = versions.saturating_add(uploads).saturating_add(bucket);
                run.progress.current = run.total().saturating_sub(remaining);
                match run.bucket {
                    Some(_) => {
                        run.phase = PurgePhase::AbortPage;
                        self.flush(AfterFlush::Turn)
                    }
                    None => self.flush(AfterFlush::BucketEnd),
                }
            }
        }
    }

    /// Checks whether the purge is paused before it works on the next page.
    fn pause_check(&mut self) -> TurnNext {
        let job = self.run()?.job_id.as_ulid();
        self.call(TurnStep::Paused, IoCall::child(PausedOperation::new(job)))
    }

    fn page_after_pause(&mut self) -> TurnNext {
        let run = self.run()?;
        match &run.phase {
            PurgePhase::AbortPage => {
                let list = run.uploads_call(PURGE_BATCH_SIZE, None, None);
                self.call(TurnStep::AbortList, list)
            }
            PurgePhase::DeleteRows { after } => {
                let list = run.rows_call(after.clone())?;
                self.call(TurnStep::RowList, list)
            }
            _ => {
                let list = run.versions_call(PURGE_BATCH_SIZE, None, None);
                self.call(TurnStep::DeleteList, list)
            }
        }
    }

    fn abort_listed(&mut self, result: IoResult) -> TurnNext {
        let uploads = upload_page(self.run()?.scope(), uploads_of(result)?).uploads;
        let run = self.run()?;
        if uploads.is_empty() {
            run.phase = PurgePhase::Guards {
                key_marker: None,
                version_marker: None,
            };
        } else {
            run.phase = PurgePhase::AbortUpload {
                uploads: uploads.into(),
                removed: 0,
            };
        }
        self.end(PurgeTurn::Continue)
    }

    fn abort_next(&mut self) -> TurnNext {
        let run = self.run()?;
        let PurgePhase::AbortUpload { uploads, .. } = &run.phase else {
            return Err(retry("the purge lost its upload page"));
        };
        let Some(upload) = uploads.front() else {
            return Err(retry("the purge upload page is empty"));
        };
        let authorize = run.authorize_call(&upload.key);
        self.call(TurnStep::AbortAuthorized, authorize)
    }

    fn abort_authorized(&mut self, result: IoResult) -> TurnNext {
        authorized(result)?;
        let now_ms = self.now_ms;
        let run = self.run()?;
        let PurgePhase::AbortUpload { uploads, .. } = &run.phase else {
            return Err(retry("the purge lost its upload page"));
        };
        let Some(upload) = uploads.front() else {
            return Err(retry("the purge upload page is empty"));
        };
        let abort = AbortUploadOperation::new(AbortUploadInput {
            bucket: upload.bucket.clone(),
            key: upload.key.clone(),
            upload_id: upload.upload_id,
            now_ms,
        })
        .including_in_progress();
        self.call(TurnStep::Aborted, IoCall::child(abort))
    }

    fn aborted(&mut self, result: Result<(), AbortUploadError>) -> TurnNext {
        match result {
            Ok(()) | Err(AbortUploadError::NoSuchUpload) => {}
            Err(AbortUploadError::UploadNotOpen) => {
                return Err(retry(
                    "matching multipart upload changed state during purge",
                ));
            }
            Err(error) => return Err(retry(format!("multipart abort failed: {error}"))),
        }
        let run = self.run()?;
        let PurgePhase::AbortUpload { uploads, removed } = &mut run.phase else {
            return Err(retry("the purge lost its upload page"));
        };
        uploads.pop_front();
        *removed += 1;
        if !uploads.is_empty() {
            return self.end(PurgeTurn::Continue);
        }
        let completed = *removed;
        run.phase = PurgePhase::AbortPage;
        self.finish_batch(completed, false)
    }

    /// Refuses the purge while a release pins any version in its scope, also one published after
    /// it was submitted; else keeps the guards of the first check, which every delete keeps.
    fn guard_listed(&mut self, result: IoResult) -> TurnNext {
        let page = version_page(self.run()?.scope(), versions_of(result)?);
        let queries: Vec<MembershipQuery> = (page.items.iter())
            .map(|item| MembershipQuery {
                key: item_key(item).to_string(),
                version_id: item_version(item),
            })
            .collect();
        let pins = self.run()?.pins_call(queries)?;
        let step = TurnStep::GuardPins {
            truncated: page.is_truncated,
            key_marker: page.next_key_marker,
            version_marker: page.next_version_marker,
        };
        self.call(step, pins)
    }

    fn guards_read(
        &mut self,
        result: IoResult,
        truncated: bool,
        key_marker: Option<String>,
        version_marker: Option<Ulid>,
    ) -> TurnNext {
        let (pins, read) = result
            .child::<(Vec<bool>, ReleaseGuards), PinnedError>()?
            .map_err(|error| retry(error.to_string()))?;
        if pins.contains(&true) {
            let refused = JobError::permanent(PinnedError::Scope.to_string());
            return Err(PurgeStop::Failed(refused));
        }
        let run = self.run()?;
        run.guards.get_or_insert(read);
        run.phase = match (truncated, key_marker) {
            (false, _) => PurgePhase::DeletePage,
            (true, None) => return Err(retry("version inventory truncated without a cursor")),
            (true, Some(key_marker)) => PurgePhase::Guards {
                key_marker: Some(key_marker),
                version_marker,
            },
        };
        self.end(PurgeTurn::Continue)
    }

    fn delete_listed(&mut self, result: IoResult) -> TurnNext {
        let mut page = version_page(self.run()?.scope(), versions_of(result)?);
        if page.items.is_empty() {
            self.set_phase(PurgePhase::DeleteRows { after: None })?;
            return self.end(PurgeTurn::Continue);
        }
        if page.is_truncated {
            hold_newest(&mut page.items);
        }
        let entries: Vec<BulkDeleteEntry> = (page.items.iter())
            .map(|item| BulkDeleteEntry {
                key: item_key(item).to_string(),
                version_id: Some(item_version(item)),
                if_match: None,
            })
            .collect();
        self.authorize_entries(entries)
    }

    /// Sweeps stored version rows that head-based listing missed, one page per turn.
    fn rows_listed(&mut self, result: IoResult) -> TurnNext {
        let (rows, next) = result
            .page()
            .map_err(|error| retry(format!("purge version row list failed: {error}")))?;
        if rows.is_empty() && next.is_some() {
            return Err(retry("version row inventory truncated without rows"));
        }
        let run = self.run()?;
        let mut entries = Vec::new();
        for (key, _) in rows {
            let version = VersionKey::from_bytes(key.as_ref())
                .map_err(|error| retry(format!("purge version key decode failed: {error}")))?;
            if run.scope().matches_key(&version.bucket, &version.key) {
                entries.push(BulkDeleteEntry {
                    key: version.key,
                    version_id: Some(version.version_id),
                    if_match: None,
                });
            }
        }
        let next_phase = match next {
            Some(after) => PurgePhase::DeleteRows { after: Some(after) },
            None => PurgePhase::FinalList,
        };
        if entries.is_empty() {
            self.set_phase(next_phase)?;
            return self.end(PurgeTurn::Continue);
        }
        let queries = (entries.iter())
            .filter_map(|entry| {
                Some(MembershipQuery {
                    key: entry.key.clone(),
                    version_id: entry.version_id?,
                })
            })
            .collect();
        let pins = self.run()?.pins_call(queries)?;
        self.after_batch = Some(next_phase);
        self.call(TurnStep::RowPins(entries), pins)
    }

    fn row_pins_read(&mut self, result: IoResult, entries: Vec<BulkDeleteEntry>) -> TurnNext {
        let (pins, read) = result
            .child::<(Vec<bool>, ReleaseGuards), PinnedError>()?
            .map_err(|error| retry(error.to_string()))?;
        if pins.contains(&true) {
            let refused = JobError::permanent(PinnedError::Scope.to_string());
            return Err(PurgeStop::Failed(refused));
        }
        if !read.is_empty() {
            self.run()?.guards = Some(read);
        }
        self.authorize_entries(entries)
    }

    fn authorize_entries(&mut self, entries: Vec<BulkDeleteEntry>) -> TurnNext {
        let keys: BTreeSet<&str> = entries.iter().map(|entry| entry.key.as_str()).collect();
        let keys = keys.into_iter().map(str::to_string).collect();
        self.authorize_next(keys, entries)
    }

    fn authorize_next(
        &mut self,
        mut keys: VecDeque<String>,
        entries: Vec<BulkDeleteEntry>,
    ) -> TurnNext {
        let Some(key) = keys.pop_front() else {
            return self.after_authorized(entries);
        };
        let authorize = self.run()?.authorize_call(&key);
        self.call(TurnStep::DeleteAuthorized { keys, entries }, authorize)
    }

    /// Plans the release of the linked-storage files the entries read, before they go.
    fn after_authorized(&mut self, entries: Vec<BulkDeleteEntry>) -> TurnNext {
        let run = self.run()?;
        if !run.files {
            return self.delete_entries(entries, Vec::new());
        }
        let versions: Vec<(String, Ulid)> = (entries.iter())
            .filter_map(|entry| Some((entry.key.clone(), entry.version_id?)))
            .collect();
        let scope = (run.spec.scope.bucket(), run.spec.group_id);
        let files = StorageFilesOperation::new(run.routing.clone(), scope, &versions, None);
        self.call(TurnStep::Files(entries), IoCall::child(files))
    }

    fn delete_entries(&mut self, entries: Vec<BulkDeleteEntry>, indexes: Vec<Key>) -> TurnNext {
        let run = self.run()?;
        let batch = entries.len() as u64;
        let spec = &run.spec;
        let delete = BulkDeleteOperation::new(BulkDeleteInput {
            bucket: spec.scope.bucket().to_string(),
            entries,
            group_id: spec.group_id,
            realm_id: spec.auth_context.realm_id,
            node_id: spec.node_id,
            deleted_by: spec.auth_context.user_id,
            restrictions: spec.auth_context.path_restrictions.clone(),
            guards: run.guards.clone().unwrap_or_default(),
            table: (run.incarnation).map(|incarnation| TableWrite {
                class: TableClass::Teardown,
                incarnation,
            }),
        });
        self.call(TurnStep::Deleted { indexes, batch }, IoCall::child(delete))
    }

    fn deleted(
        &mut self,
        outcomes: Result<Vec<BulkDeleteOutcome>, DeleteObjectError>,
        indexes: Vec<Key>,
        batch: u64,
    ) -> TurnNext {
        let failed = |error| retry(format!("versioned purge delete failed: {error}"));
        for outcome in outcomes.map_err(failed)? {
            match outcome.result {
                Ok(_) | Err(DeleteObjectError::NoSuchVersion) => {}
                Err(error) => return Err(failed(error)),
            }
        }
        // The rows and files of second copies go through the planned releases.
        let deletes = (indexes.into_iter())
            .map(|key| (RENAMED_ROW_KEYSPACE, key))
            .collect();
        self.call(TurnStep::Dropped { batch }, IoCall::Delete(deletes))
    }

    fn bucket_end(&mut self) -> TurnNext {
        let run = self.run()?;
        if !run.scope().is_bucket() {
            return self.audit(false);
        }
        if run.bucket.is_none() {
            run.progress.current = run.total();
            return self.flush(AfterFlush::Prove);
        }
        let bucket = run.scope().bucket().to_string();
        let delete = DeleteBucketOperation::new(bucket).purge_notices(run.serving);
        self.call(TurnStep::BucketDeleted, IoCall::child(delete))
    }

    fn prove(&mut self) -> TurnNext {
        let bucket = self.run()?.scope().bucket().to_string();
        let read = GetBucketOperation::new(bucket);
        self.call(TurnStep::Proved { deleted: true }, IoCall::child(read))
    }

    /// Records the completed purge once; see [`WriteAuditOperation`].
    fn audit(&mut self, deleted: bool) -> TurnNext {
        let now_ms = self.now_ms;
        let run = self.run()?;
        let incarnation = run.incarnation.filter(|_| !deleted);
        let record = purge_audit_record(&run.spec, now_ms);
        let write = WriteAuditOperation::new(record, run.job_id.as_ulid(), incarnation)
            .map_err(|error| retry(format!("purge audit encode failed: {error}")))?;
        self.call(TurnStep::Audit { deleted }, IoCall::child(write))
    }

    fn finished(&mut self, bucket_deleted: bool) -> TurnNext {
        let run = self.run()?;
        run.progress.current = run.total();
        let result = StoragePurgeResult {
            scope: run.spec.scope.clone(),
            versions_removed: run.checkpoint.initial_versions,
            multipart_uploads_removed: run.checkpoint.initial_multipart_uploads,
            batches_completed: run.checkpoint.batches_completed,
            bucket_deleted,
            emptiness_proven: true,
        };
        self.end(PurgeTurn::Finished(result))
    }

    fn bucket_read(&mut self, read: Result<BucketInfo, GetBucketError>) -> TurnNext {
        let run = self.run()?;
        match read {
            // A member bucket of a distributed bucket is purged only by deleting its set.
            Ok(info) if info.distribution.is_some() => Err(PurgeStop::Failed(JobError::permanent(
                "purge bucket is a member of a distributed bucket; delete the distributed bucket",
            ))),
            Ok(info) if info.group_id == run.spec.group_id => {
                let key = Key::from(run.scope().bucket().as_bytes().to_vec());
                let rows = vec![
                    (S3_BUCKET_KEYSPACE, key.clone()),
                    (BUCKET_CREATION_KEYSPACE, key),
                ];
                self.call(TurnStep::Incarnation(Box::new(info)), IoCall::Read(rows))
            }
            Ok(_) => Err(PurgeStop::Failed(JobError::permanent(
                "purge bucket is outside the authorized group",
            ))),
            Err(GetBucketError::NotFound) => self.read_checkpoint(),
            Err(error) => Err(retry(format!("purge bucket read failed: {error}"))),
        }
    }

    fn read_checkpoint(&mut self) -> TurnNext {
        let read = read_purge_checkpoint(self.run()?.job_id);
        self.call(TurnStep::Checkpoint, IoCall::child(read))
    }

    fn incarnation_read(&mut self, result: IoResult, info: BucketInfo) -> TurnNext {
        let [bucket, creation] = aruna_core::rows::values::<2>(result)?;
        let run = self.run()?;
        run.incarnation = bucket.map(|_| incarnation(creation.as_deref()));
        run.bucket = Some(info);
        self.read_checkpoint()
    }

    fn initial_written(&mut self, result: IoResult) -> TurnNext {
        checkpoint_written(result)?;
        self.end(PurgeTurn::Continue)
    }

    fn batch_written(&mut self, result: IoResult, prove: bool) -> TurnNext {
        checkpoint_written(result)?;
        if let Some(phase) = self.after_batch.take() {
            self.set_phase(phase)?;
        }
        match prove {
            true => self.prove(),
            false => self.end(PurgeTurn::Continue),
        }
    }

    fn progress_flushed(&mut self, result: IoResult, after: AfterFlush) -> TurnNext {
        let renew = result
            .child::<RenewOutcome, JobMutationError>()?
            .map_err(|error| retry(format!("purge progress write failed: {error}")))?;
        if renew.cancel_requested {
            return Err(PurgeStop::Cancelled);
        }
        match after {
            AfterFlush::Checkpoint { prove } => self.put_checkpoint(TurnStep::PutBatch { prove }),
            AfterFlush::Turn => self.end(PurgeTurn::Continue),
            AfterFlush::BucketEnd => self.bucket_end(),
            AfterFlush::Prove => self.prove(),
        }
    }

    fn pause_read(&mut self, result: IoResult) -> TurnNext {
        let paused = result
            .child::<bool, PauseError>()?
            .map_err(|error| retry(format!("purge pause read failed: {error}")))?;
        match paused {
            true => self.end(PurgeTurn::Paused),
            false => self.page_after_pause(),
        }
    }

    fn key_authorized(
        &mut self,
        result: IoResult,
        keys: VecDeque<String>,
        entries: Vec<BulkDeleteEntry>,
    ) -> TurnNext {
        authorized(result)?;
        self.authorize_next(keys, entries)
    }

    fn files_listed(&mut self, result: IoResult, entries: Vec<BulkDeleteEntry>) -> TurnNext {
        let files = result
            .child::<Vec<StorageFile>, PurgeFilesError>()?
            .map_err(file_plan_error)?;
        let indexes = files.iter().filter_map(|file| file.index.clone()).collect();
        let plan = PlanFilesOperation::new(self.run()?.job_id.as_ulid(), &files);
        let step = TurnStep::Plan { entries, indexes };
        self.call(step, IoCall::child(plan))
    }

    fn files_planned(
        &mut self,
        result: IoResult,
        entries: Vec<BulkDeleteEntry>,
        indexes: Vec<Key>,
    ) -> TurnNext {
        result
            .child::<(), PurgeFilesError>()?
            .map_err(file_plan_error)?;
        self.delete_entries(entries, indexes)
    }

    fn indexes_dropped(&mut self, result: IoResult, batch: u64) -> TurnNext {
        result
            .done()
            .map_err(|error| retry(format!("purge could not drop copy indexes: {error}")))?;
        self.finish_batch(batch, false)
    }

    fn final_versions_read(&mut self, result: IoResult) -> TurnNext {
        let page = version_page(self.run()?.scope(), versions_of(result)?);
        if !page.items.is_empty() {
            return Err(retry("final purge version re-list was not empty"));
        }
        let list = self.run()?.uploads_call(1, None, None);
        self.call(TurnStep::FinalUploads, list)
    }

    fn final_uploads_read(&mut self, result: IoResult) -> TurnNext {
        let page = upload_page(self.run()?.scope(), uploads_of(result)?);
        if !page.uploads.is_empty() {
            return Err(retry("final purge multipart re-list was not empty"));
        }
        self.bucket_end()
    }

    fn bucket_deleted(&mut self, result: IoResult) -> TurnNext {
        match result.child::<(), DeleteBucketError>()? {
            Ok(()) | Err(DeleteBucketError::NotFound) => {}
            Err(error) => {
                return Err(retry(format!("purge bucket delete failed: {error}")));
            }
        }
        self.finish_batch(1, true)
    }

    fn absence_proved(&mut self, result: IoResult, deleted: bool) -> TurnNext {
        match result.child::<BucketInfo, GetBucketError>()? {
            Err(GetBucketError::NotFound) => self.audit(deleted),
            Ok(_) => Err(retry("bucket still exists after purge")),
            Err(error) => Err(retry(format!("bucket emptiness proof failed: {error}"))),
        }
    }

    fn audit_written(&mut self, result: IoResult, deleted: bool) -> TurnNext {
        result
            .child::<(), IoError>()?
            .map_err(|error| retry(format!("purge audit write failed: {error}")))?;
        self.finished(deleted)
    }
}

/// How one turn ended.
#[derive(Debug, PartialEq)]
pub enum PurgeTurn {
    Continue,
    /// The caller paused the purge; the same turn runs again after a wait.
    Paused,
    Finished(StoragePurgeResult),
}

/// The run after a turn, and how the turn ended.
#[derive(Debug, PartialEq)]
pub struct TurnEnd {
    pub run: Box<PurgeRun>,
    pub turn: PurgeTurn,
}

/// What a turn does once a batch is on record.
#[derive(Clone, Copy, Debug, PartialEq)]
enum AfterFlush {
    /// Writes the checkpoint, then ends the turn or, after the bucket went, proves it gone.
    Checkpoint { prove: bool },
    /// Ends the turn.
    Turn,
    /// Goes on to the bucket itself, with no stop in between.
    BucketEnd,
    /// Proves the bucket is gone.
    Prove,
}

#[derive(Debug, PartialEq)]
enum TurnStep {
    Start,
    Bucket,
    Incarnation(Box<BucketInfo>),
    Checkpoint,
    Versions,
    Uploads,
    PutInitial,
    Flush(AfterFlush),
    PutBatch {
        prove: bool,
    },
    Paused,
    AbortList,
    AbortAuthorized,
    Aborted,
    GuardList,
    GuardPins {
        truncated: bool,
        key_marker: Option<String>,
        version_marker: Option<Ulid>,
    },
    DeleteList,
    RowList,
    RowPins(Vec<BulkDeleteEntry>),
    DeleteAuthorized {
        keys: VecDeque<String>,
        entries: Vec<BulkDeleteEntry>,
    },
    Files(Vec<BulkDeleteEntry>),
    Plan {
        entries: Vec<BulkDeleteEntry>,
        indexes: Vec<Key>,
    },
    Deleted {
        indexes: Vec<Key>,
        batch: u64,
    },
    Dropped {
        batch: u64,
    },
    FinalVersions,
    FinalUploads,
    BucketDeleted,
    Proved {
        deleted: bool,
    },
    Audit {
        deleted: bool,
    },
}

/// Why a purge turn ended the run.
#[derive(Debug, PartialEq)]
pub enum PurgeStop {
    /// The job record asks for a cancel.
    Cancelled,
    Failed(JobError),
}

impl From<JobError> for PurgeStop {
    fn from(error: JobError) -> Self {
        Self::Failed(error)
    }
}

impl From<IoError> for PurgeStop {
    fn from(error: IoError) -> Self {
        Self::Failed(error.into())
    }
}

/// Where the purge stands between two turns.
#[derive(Debug, PartialEq)]
enum PurgePhase {
    Begin,
    CountVersions {
        purpose: CountFor,
        key_marker: Option<String>,
        version_marker: Option<Ulid>,
        counted: u64,
    },
    CountUploads {
        purpose: CountFor,
        versions: u64,
        key_marker: Option<String>,
        upload_marker: Option<Ulid>,
        counted: u64,
    },
    AbortPage,
    AbortUpload {
        uploads: VecDeque<MultipartUpload>,
        removed: u64,
    },
    Guards {
        key_marker: Option<String>,
        version_marker: Option<Ulid>,
    },
    DeletePage,
    DeleteRows {
        after: Option<Key>,
    },
    FinalList,
}

/// Which count a page belongs to: the first one fixes the job's total.
#[derive(Clone, Copy, Debug, PartialEq)]
enum CountFor {
    Initial,
    Remaining,
}

fn retry(message: impl Into<String>) -> PurgeStop {
    PurgeStop::Failed(JobError::retryable(message))
}

/// A fence that cannot be acquired fails the job only when no retry can change that.
fn fence_error(error: PurgeFenceError) -> JobError {
    match error {
        PurgeFenceError::Invalid
        | PurgeFenceError::TableBucket
        | PurgeFenceError::Registration(_) => JobError::permanent(error.to_string()),
        PurgeFenceError::Suspended
        | PurgeFenceError::Busy
        | PurgeFenceError::Storage(_)
        | PurgeFenceError::Unexpected(_)
        | PurgeFenceError::Distribution(_) => JobError::retryable(error.to_string()),
    }
}

fn job_call(effect: JobEffect) -> IoCall {
    IoCall::Effect(Box::new(Effect::Job(effect)))
}

/// The job event that answers a call to the job's host.
fn job_event(result: IoResult) -> Result<JobEvent, IoError> {
    match result.event()? {
        Event::Job(event) => Ok(event),
        other => Err(IoError::Unexpected {
            expected: "Event::Job",
            got: other.label(),
        }),
    }
}

/// One listed page of versions, narrowed to the file a file purge names.
/// Holds back what a page has of its last key, whose older versions may follow on the next page: a
/// stop in between would bring one of them back. Of a key that fills the page only the newest stays.
fn hold_newest(items: &mut Vec<ListVersionsItem>) {
    let Some(last) = items.last().map(|item| item_key(item).to_string()) else {
        return;
    };
    let first = items.iter().position(|item| item_key(item) == last);
    match first {
        Some(0) if items.len() > 1 => drop(items.remove(0)),
        Some(0) | None => {}
        Some(first) => items.truncate(first),
    }
}

fn version_page(scope: &StoragePurgeScope, mut page: ListVersionsResult) -> ListVersionsResult {
    if let StoragePurgeScope::File { key, .. } = scope {
        page.items.retain(|item| item_key(item) == key.as_str());
        if page.next_key_marker.as_deref() != Some(key.as_str()) {
            page.is_truncated = false;
            page.next_key_marker = None;
            page.next_version_marker = None;
        }
    }
    page
}

fn upload_page(scope: &StoragePurgeScope, mut page: ListUploadsResult) -> ListUploadsResult {
    if let StoragePurgeScope::File { key, .. } = scope {
        page.uploads.retain(|upload| upload.key == *key);
        if page.next_key_marker.as_deref() != Some(key.as_str()) {
            page.is_truncated = false;
            page.next_key_marker = None;
            page.next_upload_marker = None;
        }
    }
    page
}

fn item_key(item: &ListVersionsItem) -> &str {
    match item {
        ListVersionsItem::Version { key, .. } | ListVersionsItem::DeleteMarker { key, .. } => key,
    }
}

fn item_version(item: &ListVersionsItem) -> Ulid {
    match item {
        ListVersionsItem::Version { version_id, .. }
        | ListVersionsItem::DeleteMarker { version_id, .. } => *version_id,
    }
}

fn versions_of(result: IoResult) -> Result<ListVersionsResult, PurgeStop> {
    result
        .child::<ListVersionsResult, ListVersionsError>()?
        .map_err(|error| retry(format!("purge version list failed: {error}")))
}

fn uploads_of(result: IoResult) -> Result<ListUploadsResult, PurgeStop> {
    result
        .child::<ListUploadsResult, ListUploadsError>()?
        .map_err(|error| retry(format!("purge multipart list failed: {error}")))
}

fn authorized(result: IoResult) -> Result<(), PurgeStop> {
    result
        .child::<(), AuthorizeError>()?
        .map_err(|error| match error {
            AuthorizeError::PermissionDenied
            | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. }) => PurgeStop::Failed(
                JobError::permanent(format!("purge object authorization failed: {error}")),
            ),
            other => retry(format!("purge object authorization failed: {other}")),
        })
}

fn checkpoint_written(result: IoResult) -> Result<(), PurgeStop> {
    result
        .child::<(), JobMutationError>()?
        .map_err(|error| retry(format!("purge checkpoint write failed: {error}")))
}

fn file_plan_error(error: PurgeFilesError) -> PurgeStop {
    retry(format!("purge file plan failed: {error}"))
}

#[cfg(test)]
#[path = "purge_tests.rs"]
mod tests;
