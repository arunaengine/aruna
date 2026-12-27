//! Sweeps hidden blobs, upload cleanup rows and abandoned RO-Crate uploads on a timer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::{Duration, UNIX_EPOCH};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::BlobError;
use aruna_core::events::{BlobEvent, Event};
use aruna_core::keyspaces::{
    ATTACHMENT_KEYSPACE, CACHE_ENTRY_KEYSPACE, JOB_KEYSPACE, NODE_STATE_KEYSPACE,
    ROCRATE_UPLOAD_KEYSPACE, UPLOAD_CLEANUP_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::read_row;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::{RoCrateUploadCleanup, RoCrateUploadRecord};
use aruna_core::structs::execution::job::local::{JobRecord, JobResultPayload, job_record_key};
use aruna_core::structs::storage::blob::{HiddenBlobEntry, HiddenBlobKey};
use aruna_core::structs::storage::distribution::on_use::{
    ATTACHMENT_NAMESPACE, Attachment, CACHE_NAMESPACE, CacheEntry, attachment_key,
};
use aruna_core::types::{Key, Value};
use serde::{Deserialize, Serialize};
use tracing::warn;
use ulid::Ulid;

use crate::blob::migration::shared::MigrationError;

const SWEEP_PAGE_SIZE: usize = 128;
const SWEEP_BUDGET: Duration = Duration::from_secs(30);
const MAX_JOB_BYTES: usize = 1024 * 1024;
pub const HIDDEN_SWEEP_AFTER: Duration = Duration::from_secs(60 * 60);
pub const HIDDEN_SWEEP_RETRY: Duration = Duration::from_secs(30);
const ORPHAN_GRACE: Duration = Duration::from_secs(60 * 60);
const HIDDEN_CURSOR_KEY: &[u8] = b"hidden-sweep";

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HiddenSweepOutcome {
    pub cleanup_pending: bool,
    pub uploads_deleted: usize,
    pub orphans_deleted: usize,
}

/// Runs one page of the phase the stored cursor names and stores where the next run goes on.
#[derive(Clone, Debug, PartialEq)]
pub struct ProcessHiddenOperation {
    /// The runner clock, read at the start for the sweep budget.
    clock_ms: u64,
    now_ms: u64,
    started_ms: u64,
    step: SweepStep,
}

#[derive(Clone, Debug, PartialEq)]
enum SweepStep {
    Cursor,
    Page(SweepPhase),
    Saved(HiddenSweepOutcome),
}

type Turn<T> = Result<Next<T>, MigrationError>;

impl Operation for ProcessHiddenOperation {
    type Output = HiddenSweepOutcome;
    type Error = MigrationError;

    /// Only the sweep timer writes the cursor, and a lost step repeats a page.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn<HiddenSweepOutcome> {
        self.started_ms = self.clock_ms;
        let read = read_row(NODE_STATE_KEYSPACE, HIDDEN_CURSOR_KEY.to_vec());
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Turn<HiddenSweepOutcome> {
        match std::mem::replace(&mut self.step, SweepStep::Cursor) {
            SweepStep::Cursor => {
                let cursor = decode_cursor(result.value()?)?;
                self.run_phase(cursor)
            }
            SweepStep::Page(phase) => {
                let pass = result.child::<PagePass, MigrationError>()??;
                self.page_done(phase, pass)
            }
            SweepStep::Saved(outcome) => {
                result.done()?;
                Ok(Next::Done(outcome))
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.clock_ms = now_ms;
    }
}

impl ProcessHiddenOperation {
    pub fn new(now_ms: u64) -> Self {
        Self {
            clock_ms: 0,
            now_ms,
            started_ms: 0,
            step: SweepStep::Cursor,
        }
    }

    fn run_phase(&mut self, cursor: SweepCursor) -> Turn<HiddenSweepOutcome> {
        let scope = PageScope {
            after: cursor.start_after,
            now_ms: self.now_ms,
            started_ms: self.started_ms,
        };
        self.step = SweepStep::Page(cursor.phase);
        Ok(Next::Call(match cursor.phase {
            SweepPhase::Cleanup => IoCall::child(CleanupPageOperation::new(scope)),
            SweepPhase::Uploads => IoCall::child(UploadsPageOperation::new(scope)),
            SweepPhase::Hidden => IoCall::child(HiddenPageOperation::new(scope)),
        }))
    }

    fn page_done(&mut self, phase: SweepPhase, pass: PagePass) -> Turn<HiddenSweepOutcome> {
        let more = pass.next.is_some();
        let next_phase = match phase {
            SweepPhase::Cleanup => SweepPhase::Uploads,
            SweepPhase::Uploads => SweepPhase::Hidden,
            SweepPhase::Hidden => SweepPhase::Cleanup,
        };
        let cursor = match more {
            true => SweepCursor {
                phase,
                start_after: pass.next,
            },
            false => SweepCursor {
                phase: next_phase,
                start_after: None,
            },
        };
        // Only the end of the last phase ends a cycle.
        let again = phase != SweepPhase::Hidden || more;
        let mut outcome = HiddenSweepOutcome {
            cleanup_pending: pass.pending || again,
            ..HiddenSweepOutcome::default()
        };
        match phase {
            SweepPhase::Cleanup => {}
            SweepPhase::Uploads => outcome.uploads_deleted = pass.deleted,
            SweepPhase::Hidden => outcome.orphans_deleted = pass.deleted,
        }
        let value = postcard::to_allocvec(&cursor).map_err(failed)?;
        let row = (
            NODE_STATE_KEYSPACE,
            HIDDEN_CURSOR_KEY.to_vec().into(),
            value.into(),
        );
        self.step = SweepStep::Saved(outcome);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Deletes one hidden blob.
#[derive(Debug, PartialEq)]
pub struct DeleteHiddenOperation {
    key: HiddenBlobKey,
}

impl Operation for DeleteHiddenOperation {
    type Output = ();
    type Error = MigrationError;

    fn first(&mut self) -> Turn<()> {
        Ok(Next::Call(delete_call(self.key.clone())))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        hidden_deleted(result.event()?)?;
        Ok(Next::Done(()))
    }
}

impl DeleteHiddenOperation {
    fn of_key(key: HiddenBlobKey) -> Self {
        Self { key }
    }
}

/// Compensates the upload records of one page of cleanup rows and deletes their blobs.
#[derive(Debug, PartialEq)]
struct CleanupPageOperation {
    clock_ms: u64,
    scope: PageScope,
    rows: VecDeque<(Key, Value)>,
    pass: PagePass,
    step: CleanupStep,
}

#[derive(Debug, PartialEq)]
enum CleanupStep {
    Page,
    Claim(Key, HiddenBlobKey),
    Blob(Key),
    Row,
}

impl Operation for CleanupPageOperation {
    type Output = PagePass;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<PagePass> {
        let after = self.scope.after.take();
        Ok(Next::Call(page_call(UPLOAD_CLEANUP_KEYSPACE, after)))
    }

    fn next(&mut self, result: IoResult) -> Turn<PagePass> {
        match std::mem::replace(&mut self.step, CleanupStep::Row) {
            CleanupStep::Page => {
                self.rows = take_page(result, &mut self.pass)?;
                self.next_row()
            }
            CleanupStep::Claim(key, hidden) => self.claimed(key, hidden, result.child()?),
            CleanupStep::Blob(key) => {
                if let Err(error) = result.child::<(), MigrationError>()? {
                    warn!(error = %error, "Failed to delete upload cleanup blob");
                    self.pass.pending = true;
                    return self.next_row();
                }
                let delete = DeleteRowOperation { key: Some(key) };
                self.step = CleanupStep::Row;
                Ok(Next::Call(IoCall::child(delete)))
            }
            CleanupStep::Row => {
                if let Err(error) = result.child::<(), MigrationError>()? {
                    warn!(error = %error, "Failed to delete upload cleanup row");
                    self.pass.pending = true;
                }
                self.next_row()
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.clock_ms = now_ms;
    }
}

impl CleanupPageOperation {
    fn new(scope: PageScope) -> Self {
        Self {
            clock_ms: 0,
            scope,
            rows: VecDeque::new(),
            pass: PagePass::default(),
            step: CleanupStep::Page,
        }
    }

    fn next_row(&mut self) -> Turn<PagePass> {
        while let Some((key, value)) = self.rows.pop_front() {
            within_budget(self.scope.started_ms, self.clock_ms)?;
            let cleanup = match RoCrateUploadCleanup::from_bytes(&value) {
                Ok(cleanup) => cleanup,
                Err(error) => {
                    warn!(error = %error, "Failed to decode RO-Crate upload cleanup");
                    continue;
                }
            };
            if key.as_ref() != cleanup.upload_id.to_bytes().as_slice() {
                warn!("RO-Crate upload cleanup key does not match its upload id");
                self.pass.pending = true;
                continue;
            }
            let claim = DeleteUnclaimedOperation::new(cleanup.upload_id, self.scope.now_ms);
            self.step = CleanupStep::Claim(key, cleanup.hidden_key);
            return Ok(Next::Call(IoCall::child(claim)));
        }
        Ok(Next::Done(std::mem::take(&mut self.pass)))
    }

    fn claimed(
        &mut self,
        key: Key,
        hidden: HiddenBlobKey,
        claim: Result<RecordCleanup, MigrationError>,
    ) -> Turn<PagePass> {
        match claim {
            Ok(RecordCleanup::Protected) => self.pass.pending = true,
            Ok(RecordCleanup::Missing | RecordCleanup::Deleted) => {
                let delete = DeleteHiddenOperation::of_key(hidden);
                self.step = CleanupStep::Blob(key);
                return Ok(Next::Call(IoCall::child(delete)));
            }
            Err(error) => {
                warn!(error = %error, "Failed to compensate RO-Crate upload record");
                self.pass.pending = true;
            }
        }
        self.next_row()
    }
}

/// Deletes one upload cleanup row; a failure leaves it for a later sweep.
#[derive(Debug, PartialEq)]
struct DeleteRowOperation {
    key: Option<Key>,
}

impl Operation for DeleteRowOperation {
    type Output = ();
    type Error = MigrationError;

    /// An upload id is never used again, so its row goes whatever it holds.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn<()> {
        let key = self.key.take().ok_or_else(|| failed("no cleanup row"))?;
        let row = (UPLOAD_CLEANUP_KEYSPACE, key);
        Ok(Next::Call(IoCall::Delete(vec![row])))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        result.done()?;
        Ok(Next::Done(()))
    }
}

/// Claims and deletes the stale RO-Crate uploads of one page.
#[derive(Debug, PartialEq)]
struct UploadsPageOperation {
    clock_ms: u64,
    scope: PageScope,
    rows: VecDeque<(Key, Value)>,
    pass: PagePass,
    step: UploadsStep,
}

#[derive(Debug, PartialEq)]
enum UploadsStep {
    Page,
    Claim(HiddenBlobKey),
    Blob,
}

impl Operation for UploadsPageOperation {
    type Output = PagePass;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<PagePass> {
        let after = self.scope.after.take();
        Ok(Next::Call(page_call(ROCRATE_UPLOAD_KEYSPACE, after)))
    }

    fn next(&mut self, result: IoResult) -> Turn<PagePass> {
        match std::mem::replace(&mut self.step, UploadsStep::Blob) {
            UploadsStep::Page => {
                self.rows = take_page(result, &mut self.pass)?;
                self.next_row()
            }
            UploadsStep::Claim(hidden) => match result.child::<RecordCleanup, MigrationError>()? {
                Ok(RecordCleanup::Protected) => self.next_row(),
                Ok(_) => {
                    let delete = DeleteHiddenOperation::of_key(hidden);
                    self.step = UploadsStep::Blob;
                    Ok(Next::Call(IoCall::child(delete)))
                }
                Err(error) => {
                    warn!(error = %error, "Failed to claim stale RO-Crate upload cleanup");
                    self.pass.pending = true;
                    self.next_row()
                }
            },
            UploadsStep::Blob => {
                match result.child::<(), MigrationError>()? {
                    Ok(()) => self.pass.deleted = self.pass.deleted.saturating_add(1),
                    Err(error) => {
                        warn!(error = %error, "Failed to delete stale upload blob");
                        self.pass.pending = true;
                    }
                }
                self.next_row()
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.clock_ms = now_ms;
    }
}

impl UploadsPageOperation {
    fn new(scope: PageScope) -> Self {
        Self {
            clock_ms: 0,
            scope,
            rows: VecDeque::new(),
            pass: PagePass::default(),
            step: UploadsStep::Page,
        }
    }

    fn next_row(&mut self) -> Turn<PagePass> {
        while let Some((key, value)) = self.rows.pop_front() {
            within_budget(self.scope.started_ms, self.clock_ms)?;
            let record: RoCrateUploadRecord = match postcard::from_bytes(&value) {
                Ok(record) => record,
                Err(error) => {
                    warn!(error = %error, "Failed to decode RO-Crate upload");
                    continue;
                }
            };
            if key.as_ref() != record.upload_id.to_bytes().as_slice() {
                warn!("RO-Crate upload key does not match its upload id");
                self.pass.pending = true;
                continue;
            }
            let hidden = match HiddenBlobKey::try_from(&record.location) {
                Ok(hidden) => hidden,
                Err(error) => {
                    warn!(error = %error, "Invalid RO-Crate upload location");
                    continue;
                }
            };
            let claim = DeleteUnclaimedOperation::new(record.upload_id, self.scope.now_ms);
            self.step = UploadsStep::Claim(hidden);
            return Ok(Next::Call(IoCall::child(claim)));
        }
        Ok(Next::Done(std::mem::take(&mut self.pass)))
    }
}

/// Deletes the old hidden blobs of one listing page that nothing protects.
#[derive(Debug, PartialEq)]
struct HiddenPageOperation {
    clock_ms: u64,
    scope: PageScope,
    entries: VecDeque<HiddenBlobEntry>,
    pass: PagePass,
    step: HiddenStep,
}

#[derive(Debug, PartialEq)]
enum HiddenStep {
    List,
    Protected(HiddenBlobKey),
    Blob,
}

impl Operation for HiddenPageOperation {
    type Output = PagePass;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<PagePass> {
        let list = BlobEffect::ListHidden {
            namespace: None,
            cursor: self.scope.after.take(),
        };
        Ok(Next::Call(Effect::blob(list).into()))
    }

    fn next(&mut self, result: IoResult) -> Turn<PagePass> {
        match std::mem::replace(&mut self.step, HiddenStep::Blob) {
            HiddenStep::List => self.listed(result.event()?),
            HiddenStep::Protected(key) => match result.child::<bool, MigrationError>()? {
                Ok(true) => self.next_entry(),
                Ok(false) => {
                    let delete = DeleteHiddenOperation::of_key(key);
                    self.step = HiddenStep::Blob;
                    Ok(Next::Call(IoCall::child(delete)))
                }
                Err(error) => {
                    warn!(error = %error, "Failed to validate hidden blob ownership");
                    self.pass.pending = true;
                    self.next_entry()
                }
            },
            HiddenStep::Blob => {
                match result.child::<(), MigrationError>()? {
                    Ok(()) => self.pass.deleted = self.pass.deleted.saturating_add(1),
                    Err(error) => {
                        warn!(error = %error, "Failed to delete hidden orphan");
                        self.pass.pending = true;
                    }
                }
                self.next_entry()
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.clock_ms = now_ms;
    }
}

impl HiddenPageOperation {
    fn new(scope: PageScope) -> Self {
        Self {
            clock_ms: 0,
            scope,
            entries: VecDeque::new(),
            pass: PagePass::default(),
            step: HiddenStep::List,
        }
    }

    fn listed(&mut self, event: Event) -> Turn<PagePass> {
        match event.into_blob() {
            Ok(BlobEvent::HiddenListed {
                entries,
                next_cursor,
            }) => {
                self.entries = entries.into();
                self.pass.next = next_cursor;
                self.next_entry()
            }
            Ok(BlobEvent::Error(BlobError::HandleMissing)) => Err(no_blob_handle()),
            Ok(BlobEvent::Error(error)) => Err(failed(error)),
            Ok(other) => Err(MigrationError::Failed(format!(
                "unexpected hidden blob list event: {}",
                other.label()
            ))),
            Err(other) => Err(MigrationError::Failed(format!(
                "unexpected hidden blob list event: {}",
                other.label()
            ))),
        }
    }

    fn next_entry(&mut self) -> Turn<PagePass> {
        let grace = ORPHAN_GRACE.as_millis() as u64;
        let cutoff_ms = self.scope.now_ms.saturating_sub(grace);
        while let Some(entry) = self.entries.pop_front() {
            within_budget(self.scope.started_ms, self.clock_ms)?;
            if !hidden_is_old(&entry, cutoff_ms) {
                continue;
            }
            let check = IsProtectedOperation::new(entry.key.clone(), self.scope.now_ms);
            self.step = HiddenStep::Protected(entry.key);
            return Ok(Next::Call(IoCall::child(check)));
        }
        Ok(Next::Done(std::mem::take(&mut self.pass)))
    }
}

/// Whether something still needs a hidden blob: a kept copy's row, a live upload or a job.
#[derive(Debug, PartialEq)]
struct IsProtectedOperation {
    key: HiddenBlobKey,
    now_ms: u64,
    namespace: Option<Ulid>,
    step: ProtectStep,
}

#[derive(Debug, PartialEq)]
enum ProtectStep {
    /// Whether a read holds the kept copy of this namespace.
    Held(Ulid),
    Kept(bool),
    Upload,
    UploadJob(Box<RoCrateUploadRecord>),
    Job,
}

impl Operation for IsProtectedOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        let namespace = self.key.namespace()?;
        self.namespace = Some(namespace);
        if namespace == ATTACHMENT_NAMESPACE || namespace == CACHE_NAMESPACE {
            // An evicted copy a read still holds stays until the read ends.
            self.step = ProtectStep::Held(namespace);
            let held = crate::distribution::held::held_call(&self.key.backend_path);
            return Ok(Next::Call(held));
        }
        let key = namespace.to_bytes().to_vec();
        Ok(Next::Call(read_row(ROCRATE_UPLOAD_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match std::mem::replace(&mut self.step, ProtectStep::Job) {
            ProtectStep::Held(namespace) => {
                if crate::distribution::held::held_answer(result)? {
                    return Ok(Next::Done(true));
                }
                let Some((key_space, row_key)) = kept_row(&self.key, namespace) else {
                    return Ok(Next::Done(false));
                };
                self.step = ProtectStep::Kept(namespace == ATTACHMENT_NAMESPACE);
                Ok(Next::Call(read_row(key_space, row_key)))
            }
            ProtectStep::Kept(attachment) => self.kept_read(attachment, result.value()?),
            ProtectStep::Upload => self.upload_read(result.value()?),
            ProtectStep::UploadJob(record) => {
                let claimed = job_live(result.value()?)?;
                self.upload_checked(&record, claimed)
            }
            ProtectStep::Job => self.job_read(result.value()?),
        }
    }
}

impl IsProtectedOperation {
    fn new(key: HiddenBlobKey, now_ms: u64) -> Self {
        Self {
            key,
            now_ms,
            namespace: None,
            step: ProtectStep::Upload,
        }
    }

    fn read_job(&mut self) -> Turn<bool> {
        let namespace = self.namespace.ok_or_else(|| failed("no blob namespace"))?;
        let Ok(job_id) = JobId::try_from_bytes(namespace.to_bytes()) else {
            return Ok(Next::Done(false));
        };
        self.step = ProtectStep::Job;
        Ok(Next::Call(read_row(JOB_KEYSPACE, job_record_key(job_id))))
    }

    fn upload_read(&mut self, value: Option<Value>) -> Turn<bool> {
        let Some(value) = value else {
            return self.read_job();
        };
        if value.len() > MAX_JOB_BYTES {
            return Err(MigrationError::Failed(
                "RO-Crate upload record exceeds limit".to_string(),
            ));
        }
        let record: RoCrateUploadRecord = postcard::from_bytes(&value).map_err(failed)?;
        let record_key = HiddenBlobKey::try_from(&record.location).map_err(failed)?;
        if record_key != self.key {
            return self.read_job();
        }
        match record.claimed_by {
            Some(job_id) => {
                self.step = ProtectStep::UploadJob(Box::new(record));
                Ok(Next::Call(read_row(JOB_KEYSPACE, job_record_key(job_id))))
            }
            None => self.upload_checked(&record, false),
        }
    }

    fn upload_checked(&mut self, record: &RoCrateUploadRecord, claimed: bool) -> Turn<bool> {
        match upload_is_live(record, claimed, self.now_ms) {
            true => Ok(Next::Done(true)),
            false => self.read_job(),
        }
    }

    fn job_read(&self, value: Option<Value>) -> Turn<bool> {
        let Some(value) = value else {
            return Ok(Next::Done(false));
        };
        let record = job_row(&value)?;
        if !record.state.is_terminal() && record.payload.is_rocrate() {
            return Ok(Next::Done(true));
        }
        if let Some(JobResultPayload::ExportRoCrate(result)) = &record.result
            && let Some(artifact) = &result.artifact
        {
            let artifact_key = HiddenBlobKey::try_from(&artifact.location).map_err(failed)?;
            return Ok(Next::Done(artifact_key == self.key));
        }
        Ok(Next::Done(false))
    }

    fn kept_read(&self, attachment: bool, value: Option<Value>) -> Turn<bool> {
        let Some(value) = value else {
            return Ok(Next::Done(false));
        };
        let location = match attachment {
            true => Attachment::from_bytes(&value).map(|kept| kept.location),
            false => CacheEntry::from_bytes(&value).map(|kept| kept.location),
        }
        .map_err(failed)?;
        let same = HiddenBlobKey::try_from(&location).is_ok_and(|kept| kept == self.key);
        Ok(Next::Done(same))
    }
}

/// Removes an upload record nothing claims any more, in one transaction with its check.
#[derive(Debug, PartialEq)]
struct DeleteUnclaimedOperation {
    upload_id: Ulid,
    now_ms: u64,
    step: ClaimStep,
}

#[derive(Debug, PartialEq)]
enum ClaimStep {
    Record,
    Job(Box<RoCrateUploadRecord>),
    Deleted,
}

impl Operation for DeleteUnclaimedOperation {
    type Output = RecordCleanup;
    type Error = MigrationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Turn<RecordCleanup> {
        Ok(Next::Call(read_row(
            ROCRATE_UPLOAD_KEYSPACE,
            self.row_key(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn<RecordCleanup> {
        match std::mem::replace(&mut self.step, ClaimStep::Deleted) {
            ClaimStep::Record => {
                let Some(value) = result.value()? else {
                    return Ok(Next::Done(RecordCleanup::Missing));
                };
                let record: RoCrateUploadRecord =
                    postcard::from_bytes(value.as_ref()).map_err(failed)?;
                match record.claimed_by {
                    Some(job_id) => {
                        self.step = ClaimStep::Job(Box::new(record));
                        Ok(Next::Call(read_row(JOB_KEYSPACE, job_record_key(job_id))))
                    }
                    None => self.decide(&record, false),
                }
            }
            ClaimStep::Job(record) => {
                let claimed = job_live(result.value()?)?;
                self.decide(&record, claimed)
            }
            ClaimStep::Deleted => {
                result.done()?;
                Ok(Next::Done(RecordCleanup::Deleted))
            }
        }
    }
}

impl DeleteUnclaimedOperation {
    fn new(upload_id: Ulid, now_ms: u64) -> Self {
        Self {
            upload_id,
            now_ms,
            step: ClaimStep::Record,
        }
    }

    fn row_key(&self) -> Key {
        self.upload_id.to_bytes().to_vec().into()
    }

    fn decide(&mut self, record: &RoCrateUploadRecord, claimed: bool) -> Turn<RecordCleanup> {
        if upload_is_live(record, claimed, self.now_ms) {
            return Ok(Next::Done(RecordCleanup::Protected));
        }
        self.step = ClaimStep::Deleted;
        let row = (ROCRATE_UPLOAD_KEYSPACE, self.row_key());
        Ok(Next::Call(IoCall::Delete(vec![row])))
    }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct SweepCursor {
    phase: SweepPhase,
    start_after: Option<Vec<u8>>,
}

impl Default for SweepCursor {
    fn default() -> Self {
        Self {
            phase: SweepPhase::Cleanup,
            start_after: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
enum SweepPhase {
    Cleanup,
    Uploads,
    Hidden,
}

/// Where one sweep page starts and the clock it runs on.
#[derive(Debug, PartialEq)]
struct PageScope {
    after: Option<Vec<u8>>,
    now_ms: u64,
    started_ms: u64,
}

/// What one sweep page did.
#[derive(Debug, Default, PartialEq)]
struct PagePass {
    deleted: usize,
    /// Rows stayed that a later run must look at again.
    pending: bool,
    /// Where the next page of this phase starts; `None` after the last one.
    next: Option<Vec<u8>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RecordCleanup {
    Missing,
    Protected,
    Deleted,
}

fn decode_cursor(value: Option<Value>) -> Result<SweepCursor, MigrationError> {
    match value {
        Some(value) => postcard::from_bytes(value.as_ref()).map_err(failed),
        None => Ok(SweepCursor::default()),
    }
}

/// Ends a sweep that used up its time at `now_ms`; the next one goes on from the stored cursor.
fn within_budget(started_ms: u64, now_ms: u64) -> Result<(), MigrationError> {
    let spent = now_ms.saturating_sub(started_ms);
    if spent >= SWEEP_BUDGET.as_millis() as u64 {
        return Err(MigrationError::Failed(
            "hidden sweep budget exhausted".to_string(),
        ));
    }
    Ok(())
}

fn page_call(space: &'static str, after: Option<Vec<u8>>) -> IoCall {
    IoCall::Page {
        space,
        prefix: Key::from(Vec::new()),
        after: after.map(Into::into),
        limit: SWEEP_PAGE_SIZE,
    }
}

fn delete_call(key: HiddenBlobKey) -> IoCall {
    Effect::blob(BlobEffect::DeleteHidden { key }).into()
}

/// Takes the answer of a hidden blob delete.
fn hidden_deleted(event: Event) -> Result<(), MigrationError> {
    match event.into_blob() {
        Ok(BlobEvent::HiddenDeleted) => Ok(()),
        Ok(BlobEvent::Error(BlobError::HandleMissing)) => Err(no_blob_handle()),
        Ok(BlobEvent::Error(error)) => Err(failed(error)),
        Ok(other) => Err(MigrationError::Failed(format!(
            "unexpected hidden blob delete event: {}",
            other.label()
        ))),
        Err(other) => Err(MigrationError::Failed(format!(
            "unexpected hidden blob delete event: {}",
            other.label()
        ))),
    }
}

fn no_blob_handle() -> MigrationError {
    MigrationError::Failed("blob handle unavailable".to_string())
}

fn take_page(
    result: IoResult,
    pass: &mut PagePass,
) -> Result<VecDeque<(Key, Value)>, MigrationError> {
    let (rows, next) = result.page()?;
    pass.next = next.map(|key| key.to_vec());
    Ok(rows.into())
}

fn upload_is_live(record: &RoCrateUploadRecord, claimed_live: bool, now_ms: u64) -> bool {
    match record.claimed_by {
        Some(_) => claimed_live,
        None => record.expires_at_ms > now_ms,
    }
}

fn hidden_is_old(entry: &HiddenBlobEntry, cutoff_ms: u64) -> bool {
    entry.modified_at.is_some_and(|modified| {
        modified
            .duration_since(UNIX_EPOCH)
            .ok()
            .is_some_and(|time| time.as_millis() as u64 <= cutoff_ms)
    })
}

/// Whether a stored job row keeps an RO-Crate job running.
fn job_live(value: Option<Value>) -> Result<bool, MigrationError> {
    let Some(value) = value else {
        return Ok(false);
    };
    let record = job_row(&value)?;
    Ok(!record.state.is_terminal() && record.payload.is_rocrate())
}

fn job_row(value: &[u8]) -> Result<JobRecord, MigrationError> {
    if value.len() > MAX_JOB_BYTES {
        return Err(MigrationError::Failed(
            "job record exceeds limit".to_string(),
        ));
    }
    JobRecord::from_bytes(value).map_err(failed)
}

/// The row a kept copy's name points at: set and version id for an attachment, the hex BLAKE3
/// for a cache entry.
fn kept_row(key: &HiddenBlobKey, namespace: Ulid) -> Option<(&'static str, Vec<u8>)> {
    let name = std::path::Path::new(&key.backend_path)
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.rsplit_once('_'))
        .map(|(name, _)| name)?;
    if namespace == ATTACHMENT_NAMESPACE {
        let (set, version) = name.split_once('-')?;
        let (set, version) = (
            Ulid::from_string(set).ok()?,
            Ulid::from_string(version).ok()?,
        );
        return Some((ATTACHMENT_KEYSPACE, attachment_key(set, version)));
    }
    let blake3 = hex::decode(name).ok().filter(|blake3| blake3.len() == 32)?;
    Some((CACHE_ENTRY_KEYSPACE, blake3))
}

fn failed(error: impl std::fmt::Display) -> MigrationError {
    MigrationError::failed(error)
}

#[cfg(test)]
#[path = "hidden_tests.rs"]
mod tests;
