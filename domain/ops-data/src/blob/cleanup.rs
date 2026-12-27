//! Works off the blob cleanup backlog and sweeps multipart uploads that went stale.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::blob_records::dht_registration_effect;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::events::{BlobEvent, DhtEvent, Event, NetEvent};
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_OUTBOARD_KEYSPACE,
    CLEANUP_CURSOR_KEYSPACE, COPY_OWNER_KEYSPACE, JOB_KEYSPACE, PENDING_LOCATION_KEYSPACE,
    RECEIPT_EXPIRY_KEYSPACE, RENAMED_ROW_KEYSPACE, STORAGE_BACKEND_KEYSPACE, UPLOAD_KEYSPACE,
    UPLOAD_PART_KEYSPACE, UPLOAD_RECEIPT_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{
    PrefixPages, SettleRowsOperation, SettledRow, decoded, outside_call, read_row,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::execution::job::local::{JobRecord, decode_job_record, job_record_key};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BackendRef, BlobCleanupWork, BlobLocationKey, CopyOwner,
    WriteOwner,
};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::storage::multipart::{
    COMPLETION_DEADLINE_MS, MultipartPart, MultipartPartKey, MultipartUpload,
    MultipartUploadStatus, receipt_expiry_parts,
};
use aruna_core::types::{Key, KeySpace, Value};
use tracing::{error, warn};
use ulid::Ulid;

use crate::blob::migration::drain::SettleMoveOperation;
use crate::blob::migration::shared::MigrationError;
use crate::blob::release::{
    DropClaimsOperation, LeaveFileOperation, ReleaseFile, ReleaseRenamedOperation,
};
use crate::blob::trail::{DropTrailOperation, TrailError};
use crate::s3::multipart::abort::{AbortUploadError, AbortUploadInput, AbortUploadOperation};
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_ops_identity::groups::backends::backend_key;

pub const BLOB_CLEANUP_AFTER: Duration = Duration::from_secs(300);
pub const BLOB_CLEANUP_RETRY: Duration = Duration::from_secs(30);
const CLEANUP_PAGE_SIZE: usize = 128;
/// An `Open` upload that got no part for this long is abandoned; S3 lifecycle rules
/// use the same order of magnitude.
const OPEN_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// A `Completing` upload past the completion deadline lost the request that
/// owned it; the margin keeps the sweep off a completion still running.
const COMPLETING_TTL_MS: u64 = COMPLETION_DEADLINE_MS + BLOB_CLEANUP_AFTER.as_millis() as u64;

/// How long a recorded copy upload may go without a copied part before the cleanup takes it
/// for a leftover; each part renews it.
const SETTLE_GRACE_MS: u64 = 60 * 60 * 1000;

/// Rows one drain pass looks at, at most; the next pass continues after the last one.
const PASS_ROWS: usize = 4096;
/// Where the next drain pass starts.
const CURSOR_KEY: &[u8] = b"cursor";

type Turn<T> = Result<Next<T>, MigrationError>;

/// What a drain needs to know about this node.
#[derive(Clone, Debug, PartialEq)]
pub struct CleanupNode {
    pub routing: NodeRouting,
    /// Whether this node has blob storage to delete files with.
    pub has_blob: bool,
}

#[derive(Debug, Default, PartialEq)]
pub struct BlobCleanupOutcome {
    pub processed: usize,
    pub failed: usize,
    pub dropped: usize,
    /// Rows that must stay queued without being failures, such as a live upload's target.
    pub kept: usize,
    /// The pass stopped at its row limit; the next one continues after it.
    pub more: bool,
}

#[derive(Debug, Default, PartialEq)]
pub struct UploadSweepOutcome {
    pub aborted: usize,
    pub failed: usize,
    /// Completion receipts past their time that the sweep dropped.
    pub receipts: usize,
}

/// Pages through the whole queue so persistently failing rows cannot starve the rows behind
/// them, deleting each page's completed rows before the next fetch. A row replaced while its work
/// ran names newer work and stays.
#[derive(Debug, PartialEq)]
pub struct ProcessCleanupOperation {
    node: CleanupNode,
    step: DrainStep,
    outcome: BlobCleanupOutcome,
    rows: VecDeque<(Key, Value)>,
    done: Vec<SettledRow>,
    last: Option<Key>,
    more: Option<Key>,
    seen: usize,
}

#[derive(Debug, PartialEq)]
enum DrainStep {
    Cursor,
    Page,
    Backend(SettledRow, Box<BlobCleanupWork>),
    Work(SettledRow, bool),
    /// The end of a release whose file stays at the provider.
    Left(SettledRow),
    Deleted,
    Stored,
}

impl Operation for ProcessCleanupOperation {
    type Output = BlobCleanupOutcome;
    type Error = MigrationError;

    /// Only the cleanup timer moves the cursor; a row goes only while it is the one that was read.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> DrainTurn {
        Ok(Next::Call(read_row(
            CLEANUP_CURSOR_KEYSPACE,
            CURSOR_KEY.to_vec(),
        )))
    }

    fn next(&mut self, result: IoResult) -> DrainTurn {
        match std::mem::replace(&mut self.step, DrainStep::Stored) {
            DrainStep::Cursor => self.read_page(result.value()?),
            DrainStep::Page => {
                let (rows, next) = result.page()?;
                self.last = rows.last().map(|(key, _)| key.clone());
                self.seen += rows.len();
                self.rows = rows.into();
                self.more = next;
                self.next_row()
            }
            DrainStep::Backend(row, work) => {
                // Only a record that is provably absent counts as removed; an unreadable one
                // leaves the row queued.
                let record = result.child::<Option<GroupStorage>, IoError>()?;
                if record == Ok(None) {
                    if let Some(backend) = work_backend(&work) {
                        error!(backend = %backend, "Dropping blob cleanup for a removed backend");
                    }
                    self.row_dropped(row);
                    return self.next_row();
                }
                let path = work
                    .location()
                    .map_or("", |location| &location.backend_path);
                let record = record.ok().flatten();
                let deletes = record.map_or(Some(false), |record| record.may_delete(path));
                let release = LeaveFileOperation::new(&work);
                let waits = release.is_some() && deletes == Some(false);
                match release.filter(|_| deletes.is_none()) {
                    // Another connection has the place, so the file stays at the provider.
                    Some(leave) => self.call(DrainStep::Left(row), IoCall::child(leave)),
                    None => self.run_work(row, *work, waits),
                }
            }
            DrainStep::Left(row) => {
                match result.child::<bool, MigrationError>()? {
                    Ok(true) => self.row_dropped(row),
                    Ok(false) => self.worked(row, RowOutcome::Kept),
                    Err(error) => {
                        warn!(%error, "The release of a file that stays failed");
                        self.worked(row, RowOutcome::Failed);
                    }
                }
                self.next_row()
            }
            DrainStep::Work(row, waits) => {
                let outcome = match result.child::<RowOutcome, MigrationError>()? {
                    Ok(RowOutcome::Failed) if waits => RowOutcome::Kept,
                    Ok(outcome) => outcome,
                    Err(error) => {
                        warn!(%error, "A blob cleanup row failed");
                        RowOutcome::Failed
                    }
                };
                self.worked(row, outcome);
                self.next_row()
            }
            DrainStep::Deleted => {
                result.child::<(), IoError>()??;
                self.after_deletes()
            }
            DrainStep::Stored => {
                result.done()?;
                Ok(Next::Done(std::mem::take(&mut self.outcome)))
            }
        }
    }
}

type DrainTurn = Turn<BlobCleanupOutcome>;

impl ProcessCleanupOperation {
    pub fn new(node: CleanupNode) -> Self {
        Self {
            node,
            step: DrainStep::Cursor,
            outcome: BlobCleanupOutcome::default(),
            rows: VecDeque::new(),
            done: Vec::new(),
            last: None,
            more: None,
            seen: 0,
        }
    }

    fn call(&mut self, step: DrainStep, call: IoCall) -> DrainTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn read_page(&mut self, after: Option<Key>) -> DrainTurn {
        let page = IoCall::Page {
            space: BLOB_CLEANUP_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after,
            limit: CLEANUP_PAGE_SIZE,
        };
        self.call(DrainStep::Page, page)
    }

    fn row_dropped(&mut self, row: SettledRow) {
        self.done.push(row);
        self.outcome.dropped = self.outcome.dropped.saturating_add(1);
    }

    fn next_row(&mut self) -> DrainTurn {
        while let Some((key, value)) = self.rows.pop_front() {
            let row = SettledRow {
                space: BLOB_CLEANUP_KEYSPACE,
                key,
                seen: value,
                write: None,
            };
            // A row nobody can decode would wedge the drain forever.
            let work = match BlobCleanupWork::from_bytes(&row.seen) {
                Ok(work) => work,
                Err(error) => {
                    warn!(error = %error, "Dropping undecodable blob cleanup row");
                    self.row_dropped(row);
                    continue;
                }
            };
            // A tenant backend that is gone can never resolve credentials, so retrying this
            // row forever would wedge the drain.
            if let Some(BackendRef::Group(id)) = work_backend(&work) {
                let check = RemovedBackendOperation { backend_id: *id };
                let step = DrainStep::Backend(row, Box::new(work));
                return self.call(step, IoCall::child(check));
            }
            return self.run_work(row, work, false);
        }
        self.page_done()
    }

    /// A release that `waits` for other servers runs as on a node that cannot delete files.
    fn run_work(&mut self, row: SettledRow, work: BlobCleanupWork, waits: bool) -> DrainTurn {
        let mut node = self.node.clone();
        node.has_blob &= !waits;
        let run = CleanupWorkOperation::new(work, node);
        self.call(DrainStep::Work(row, waits), IoCall::child(run))
    }

    fn worked(&mut self, row: SettledRow, outcome: RowOutcome) {
        let totals = &mut self.outcome;
        match outcome {
            RowOutcome::Done => {
                totals.processed = totals.processed.saturating_add(1);
                self.done.push(row);
            }
            RowOutcome::Failed => totals.failed = totals.failed.saturating_add(1),
            RowOutcome::Kept => totals.kept = totals.kept.saturating_add(1),
        }
    }

    fn page_done(&mut self) -> DrainTurn {
        if self.done.is_empty() {
            return self.after_deletes();
        }
        let settle = SettleRowsOperation::new(std::mem::take(&mut self.done));
        self.call(DrainStep::Deleted, settle.into_call())
    }

    fn after_deletes(&mut self) -> DrainTurn {
        let Some(next) = self.more.take() else {
            return self.store_cursor(None);
        };
        // A bounded pass keeps its place, so every row gets its turn over the passes.
        if self.seen >= PASS_ROWS {
            self.outcome.more = true;
            let last = self.last.take();
            return self.store_cursor(last);
        }
        self.read_page(Some(next))
    }

    fn store_cursor(&mut self, cursor: Option<Key>) -> DrainTurn {
        let key: Key = CURSOR_KEY.to_vec().into();
        let space = CLEANUP_CURSOR_KEYSPACE;
        let call = match cursor {
            Some(value) => IoCall::Write(vec![(space, key, value)]),
            None => IoCall::Delete(vec![(space, key)]),
        };
        self.call(DrainStep::Stored, call)
    }
}

/// Reclaims stale multipart uploads, their part rows and their part blobs. The abort operation
/// owns the transaction, so a refused record stays for the next run instead of leaving
/// half-deleted state behind.
#[derive(Debug, PartialEq)]
pub struct SweepUploadsOperation {
    now_ms: u64,
    pages: PrefixPages,
    stale: VecDeque<MultipartUpload>,
    /// The upload being aborted, with the status the scan saw.
    aborting: Option<(Ulid, MultipartUploadStatus)>,
    outcome: UploadSweepOutcome,
    /// The receipt expiry index, paged once the stale uploads are handled, due rows first.
    receipts: PrefixPages,
    receipt_pass: bool,
    /// The index reached a receipt that is not due yet, so no later row is due either.
    receipts_later: bool,
    /// Expired receipts the delete in flight removes.
    dropping: Option<usize>,
}

impl Operation for SweepUploadsOperation {
    type Output = UploadSweepOutcome;
    type Error = MigrationError;

    /// A receipt is stored once with its expiry, so a due one never gets a later time.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn<UploadSweepOutcome> {
        Ok(Next::Call(self.pages.call()))
    }

    fn next(&mut self, result: IoResult) -> Turn<UploadSweepOutcome> {
        if let Some(dropped) = self.dropping.take() {
            result.done()?;
            self.outcome.receipts = self.outcome.receipts.saturating_add(dropped);
            return self.next_receipts();
        }
        if self.receipt_pass {
            let rows = self.receipts.take(result)?;
            return self.receipts_read(rows);
        }
        let Some((upload_id, status)) = self.aborting.take() else {
            let rows = self.pages.take(result)?;
            return self.page_read(rows);
        };
        match result.child::<(), AbortUploadError>()? {
            Ok(()) => {
                self.outcome.aborted = self.outcome.aborted.saturating_add(1);
                warn!(%upload_id, ?status, "Reclaimed a stale multipart upload");
            }
            Err(AbortUploadError::StillActive) => {}
            Err(error) => {
                self.outcome.failed = self.outcome.failed.saturating_add(1);
                warn!(%upload_id, error = %error, "Failed to reclaim a stale multipart upload");
            }
        }
        self.next_abort()
    }
}

impl SweepUploadsOperation {
    pub fn new(now_ms: u64) -> Self {
        let prefix = Key::from(Vec::new());
        Self {
            now_ms,
            pages: PrefixPages::new(UPLOAD_KEYSPACE, prefix, CLEANUP_PAGE_SIZE),
            stale: VecDeque::new(),
            aborting: None,
            outcome: UploadSweepOutcome::default(),
            receipts: PrefixPages::new(RECEIPT_EXPIRY_KEYSPACE, Vec::new(), CLEANUP_PAGE_SIZE),
            receipt_pass: false,
            receipts_later: false,
            dropping: None,
        }
    }

    fn next_receipts(&mut self) -> Turn<UploadSweepOutcome> {
        if self.receipts.done() || self.receipts_later {
            return Ok(Next::Done(std::mem::take(&mut self.outcome)));
        }
        Ok(Next::Call(self.receipts.call()))
    }

    /// Deletes the page's due receipts with their index rows, up to the first that is not due.
    fn receipts_read(&mut self, rows: Vec<(Key, Value)>) -> Turn<UploadSweepOutcome> {
        let mut expired = Vec::new();
        for (key, _) in rows {
            match receipt_expiry_parts(&key) {
                Some((due, _)) if due > self.now_ms => {
                    self.receipts_later = true;
                    break;
                }
                Some((_, receipt)) => {
                    let receipt = Key::from(receipt.to_vec());
                    expired.push((UPLOAD_RECEIPT_KEYSPACE, receipt));
                }
                None => warn!("Dropping a malformed receipt expiry row"),
            }
            expired.push((RECEIPT_EXPIRY_KEYSPACE, key));
        }
        if expired.is_empty() {
            return self.next_receipts();
        }
        let receipts = expired.iter();
        let receipts = receipts.filter(|(space, _)| *space == UPLOAD_RECEIPT_KEYSPACE);
        self.dropping = Some(receipts.count());
        Ok(Next::Call(IoCall::Delete(expired)))
    }

    fn next_abort(&mut self) -> Turn<UploadSweepOutcome> {
        let Some(record) = self.stale.pop_front() else {
            // Later pages follow, so uploads whose abort keeps failing hide no later one.
            if !self.pages.done() {
                return Ok(Next::Call(self.pages.call()));
            }
            self.receipt_pass = true;
            return self.next_receipts();
        };
        let upload_id = record.upload_id;
        let mut abort = AbortUploadOperation::new(AbortUploadInput {
            bucket: record.bucket,
            key: record.key,
            upload_id,
            now_ms: self.now_ms,
        });
        // The scan may be stale; the transaction judges the newest part of an open upload.
        abort = abort.only_idle(OPEN_TTL_MS);
        // An abort is transactional, so finishing one that stopped midway is safe to repeat.
        // The status is checked again in that transaction: this scan may be stale.
        if record.status == MultipartUploadStatus::Aborting {
            abort = abort.resuming_abort();
        }
        self.aborting = Some((upload_id, record.status));
        Ok(Next::Call(IoCall::child(abort)))
    }

    fn page_read(&mut self, rows: Vec<(Key, Value)>) -> Turn<UploadSweepOutcome> {
        for (_, value) in rows {
            match MultipartUpload::from_bytes(&value) {
                Ok(record) if stale_upload(&record, self.now_ms) => self.stale.push_back(record),
                Ok(_) => {}
                Err(error) => warn!(error = %error, "Skipping an undecodable multipart upload"),
            }
        }
        self.next_abort()
    }
}

/// Whether the record of a tenant backend is absent.
#[derive(Debug, PartialEq)]
struct RemovedBackendOperation {
    backend_id: Ulid,
}

impl Operation for RemovedBackendOperation {
    type Output = Option<GroupStorage>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Self::Output>, IoError> {
        let read = read_row(STORAGE_BACKEND_KEYSPACE, backend_key(self.backend_id));
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, IoError> {
        Ok(Next::Done(decoded(result)?))
    }
}

/// Drops a page of `key_space` rows under `prefix`. Outputs `true` once none is left.
#[derive(Debug, PartialEq)]
struct DropRowsOperation {
    key_space: KeySpace,
    prefix: Vec<u8>,
    deleting: bool,
}

impl Operation for DropRowsOperation {
    type Output = bool;
    type Error = MigrationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Turn<bool> {
        Ok(Next::Call(IoCall::Page {
            space: self.key_space,
            prefix: self.prefix.clone().into(),
            after: None,
            limit: CLEANUP_PAGE_SIZE,
        }))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        if self.deleting {
            result.done()?;
            return Ok(Next::Done(false));
        }
        let (rows, _) = result.page()?;
        if rows.is_empty() {
            return Ok(Next::Done(true));
        }
        self.deleting = true;
        let deletes = (rows.into_iter())
            .map(|(key, _)| (self.key_space, key))
            .collect();
        Ok(Next::Call(IoCall::Delete(deletes)))
    }
}

/// Runs one queued cleanup row. Execution is best effort: a failed row stays queued and retries
/// in a later drain.
#[derive(Debug, PartialEq)]
struct CleanupWorkOperation {
    work: Option<BlobCleanupWork>,
    node: CleanupNode,
    now_ms: u64,
    step: WorkStep,
}

/// How the result of a finished step decides the row.
#[derive(Debug, PartialEq)]
enum WorkStep {
    Start,
    /// A child that answers with the row's outcome.
    Outcome,
    /// A child that answers whether the row is done.
    Finished,
    /// A child that answers done or not yet, and the message of its failure.
    Pass(&'static str),
    Trail,
    Owner(WriteOwner, Box<BackendLocation>),
    Reservation(WriteOwner),
    Delete,
    Reconcile,
    Dht,
    Planned(Box<ReleaseFile>, JobId),
    Settle,
}

impl Operation for CleanupWorkOperation {
    type Output = RowOutcome;
    type Error = MigrationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> WorkTurn {
        match self.work.take() {
            Some(work) => self.start(work),
            None => Err(MigrationError::Failed("no cleanup work".to_string())),
        }
    }

    fn next(&mut self, result: IoResult) -> WorkTurn {
        match std::mem::replace(&mut self.step, WorkStep::Start) {
            WorkStep::Start => Err(MigrationError::Failed("no cleanup call".to_string())),
            WorkStep::Outcome => Ok(Next::Done(result.child::<RowOutcome, MigrationError>()??)),
            WorkStep::Finished => {
                let done = result.child::<bool, MigrationError>()?;
                let done = done.unwrap_or_else(|error| {
                    warn!(%error, "A renamed file could not be released");
                    false
                });
                Ok(Next::Done(done.into()))
            }
            WorkStep::Pass(failure) => Ok(Next::Done(
                match result.child::<bool, MigrationError>()? {
                    Ok(true) => RowOutcome::Done,
                    Ok(false) => RowOutcome::Kept,
                    Err(error) => {
                        warn!(%error, "{failure}");
                        RowOutcome::Failed
                    }
                },
            )),
            WorkStep::Trail => Ok(Next::Done(match result.child::<(), TrailError>()? {
                Ok(()) => RowOutcome::Done,
                Err(error) => {
                    warn!(%error, "Delete trail of a removed bucket could not be dropped");
                    RowOutcome::Failed
                }
            })),
            WorkStep::Owner(owner, location) => {
                let owned = result.child::<Option<bool>, IoError>()?.unwrap_or(None);
                self.owner_known(owner, *location, owned)
            }
            WorkStep::Reservation(owner) => match result.blob()? {
                BlobEvent::ReservationReleased { .. }
                | BlobEvent::Error(aruna_core::errors::BlobError::HandleMissing) => {
                    self.reservation_cleared(owner)
                }
                event => {
                    warn!(
                        event = event.label(),
                        "Deferred blob reservation release failed"
                    );
                    Ok(Next::Done(RowOutcome::Failed))
                }
            },
            WorkStep::Delete => Ok(Next::Done(deleted(result.event()?))),
            WorkStep::Reconcile => Ok(Next::Done(match result.blob()? {
                BlobEvent::ReservationReconciled { done } => done.into(),
                event => {
                    let event = event.label();
                    warn!(event, "Deferred bucket reservation reconciliation failed");
                    RowOutcome::Failed
                }
            })),
            WorkStep::Dht => Ok(Next::Done(registered(result.event()?))),
            WorkStep::Planned(file, job_id) => {
                let row = result
                    .child::<IoResult, IoError>()?
                    .and_then(IoResult::value);
                self.planned(*file, row.map(|row| decode_job_record(job_id, row)))
            }
            // The settlement removes the record itself, and only while it is unchanged.
            WorkStep::Settle => Ok(Next::Done(match result.blob()? {
                BlobEvent::UploadAborted => RowOutcome::Kept,
                event => {
                    warn!(event = event.label(), "A copy upload could not be settled");
                    RowOutcome::Failed
                }
            })),
        }
    }
}

type WorkTurn = Turn<RowOutcome>;

impl CleanupWorkOperation {
    fn new(work: BlobCleanupWork, node: CleanupNode) -> Self {
        Self {
            work: Some(work),
            node,
            now_ms: 0,
            step: WorkStep::Start,
        }
    }

    fn call(&mut self, step: WorkStep, call: IoCall) -> WorkTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn release(&mut self, file: ReleaseFile) -> WorkTurn {
        let release = ReleaseRenamedOperation::new(file);
        self.call(WorkStep::Finished, IoCall::child(release))
    }

    fn delete_blob(&mut self, location: BackendLocation) -> WorkTurn {
        // An imported object is never Aruna's to delete; a part still ends its provider part
        // claim.
        if location.is_external() && !location.partial {
            return Ok(Next::Done(RowOutcome::Done));
        }
        let delete = Effect::blob(BlobEffect::Delete { location });
        self.call(WorkStep::Delete, delete.into())
    }

    fn register_dht(&mut self, blake3: [u8; 32], realm_id: RealmId, ttl_ms: u64) -> WorkTurn {
        let limits = RoCrateLimits {
            holder_ttl_ms: ttl_ms,
            ..RoCrateLimits::default()
        };
        let Ok(effect) = dht_registration_effect(&blake3, realm_id, &limits) else {
            return Ok(Next::Done(RowOutcome::Failed));
        };
        self.call(WorkStep::Dht, effect.into())
    }

    fn start(&mut self, work: BlobCleanupWork) -> WorkTurn {
        match work {
            BlobCleanupWork::DeleteBlob { location } => self.delete_blob(location),
            BlobCleanupWork::ReconcileWrite {
                location,
                owner: WriteOwner::Upload { upload_id },
            } => {
                let target = ReconcileTargetOperation::new(upload_id, None, location);
                self.call(WorkStep::Outcome, IoCall::child(target))
            }
            BlobCleanupWork::ReconcileWrite {
                location,
                owner:
                    WriteOwner::CompletedUpload {
                        upload_id,
                        blake3,
                        realm_id,
                        ttl_ms,
                        announce,
                    },
            } => {
                let holder = Some((blake3, realm_id, ttl_ms, announce));
                let target = ReconcileTargetOperation::new(upload_id, holder, location);
                self.call(WorkStep::Outcome, IoCall::child(target))
            }
            // The committed metadata decides. An unreadable owner is not a proof of either
            // outcome, so the row waits for a drain that can read it.
            BlobCleanupWork::ReconcileWrite { location, owner } => {
                let owns = OwnsWriteOperation::new(&owner, &location);
                let step = WorkStep::Owner(owner, Box::new(location));
                self.call(step, IoCall::child(owns))
            }
            BlobCleanupWork::ReconcileReservation { location } => {
                let reconcile = Effect::blob(BlobEffect::ReconcileReservation { location });
                self.call(WorkStep::Reconcile, reconcile.into())
            }
            BlobCleanupWork::RegisterDht {
                blake3,
                realm_id,
                ttl_ms,
            } => self.register_dht(blake3, realm_id, ttl_ms),
            BlobCleanupWork::ReleaseRenamed {
                location,
                import_id,
                version_id,
                version,
            } => self.release(ReleaseFile {
                location,
                import_id,
                version_id,
                version,
                has_blob: self.node.has_blob,
                purged: false,
            }),
            BlobCleanupWork::ReleasePlanned {
                job_id,
                location,
                import_id,
                version_id,
                version,
            } => {
                let file = ReleaseFile {
                    location,
                    import_id,
                    version_id,
                    version,
                    has_blob: self.node.has_blob,
                    purged: true,
                };
                // A purge job id that cannot exist has no purge left to wait for.
                let Ok(job_id) = JobId::try_from_bytes(job_id.to_bytes()) else {
                    return self.release(file);
                };
                // An outside read, so the purge job's row never joins this cleanup's commit.
                let read = outside_call(read_row(JOB_KEYSPACE, job_record_key(job_id)));
                self.call(WorkStep::Planned(Box::new(file), job_id), read)
            }
            BlobCleanupWork::SettleUpload {
                attempt,
                location,
                upload_id,
                since_ms,
            } => {
                // A copy may still be running; only an upload past the grace is its leftover.
                if self.now_ms < since_ms.saturating_add(SETTLE_GRACE_MS) {
                    return Ok(Next::Done(RowOutcome::Kept));
                }
                // Exactly the decoded upload; a newer try of the attempt keeps its own.
                let upload = Some((Box::new(location), upload_id));
                let settle = Effect::blob(BlobEffect::SettleCopy { attempt, upload });
                self.call(WorkStep::Settle, settle.into())
            }
            BlobCleanupWork::SettleMove { version, intents } => {
                let routing = self.node.routing.clone();
                let settle = SettleMoveOperation::new(routing, &version, intents);
                let step = WorkStep::Pass("A rename's move could not be settled");
                self.call(step, IoCall::child(settle))
            }
            BlobCleanupWork::DropRows { key_space, prefix } => {
                let drop = DropRowsOperation {
                    key_space: drop_rows_space(&key_space)?,
                    prefix,
                    deleting: false,
                };
                let step = WorkStep::Pass("Rows of a removed rule could not be dropped");
                self.call(step, IoCall::child(drop))
            }
            BlobCleanupWork::DropClaims { import_id } => {
                let drop = move || DropClaimsOperation::new(import_id);
                let step = WorkStep::Pass("Claims of a removed rule could not be dropped");
                self.call(step, IoCall::retry_with(drop, &import_id.to_bytes()))
            }
            BlobCleanupWork::DropTrail {
                group_id,
                bucket,
                incarnation,
            } => {
                let drop = DropTrailOperation::new(group_id, bucket.as_deref(), incarnation);
                self.call(WorkStep::Trail, IoCall::child(drop))
            }
        }
    }

    fn owner_known(
        &mut self,
        owner: WriteOwner,
        location: BackendLocation,
        owned: Option<bool>,
    ) -> WorkTurn {
        match owned {
            None => Ok(Next::Done(RowOutcome::Failed)),
            Some(true) => {
                let clear = Effect::blob(BlobEffect::ReleaseReservation { id: location.ulid });
                self.call(WorkStep::Reservation(owner), clear.into())
            }
            Some(false) => self.delete_blob(location),
        }
    }

    fn reservation_cleared(&mut self, owner: WriteOwner) -> WorkTurn {
        match owner {
            WriteOwner::Blob {
                blake3,
                realm_id,
                ttl_ms,
                announce: true,
            } => self.register_dht(blake3, realm_id, ttl_ms),
            // A copy of a distributed bucket is found through its content index.
            WriteOwner::Blob {
                announce: false, ..
            }
            | WriteOwner::UploadPart { .. }
            | WriteOwner::Upload { .. }
            | WriteOwner::CompletedUpload { .. }
            | WriteOwner::Pending => Ok(Next::Done(RowOutcome::Done)),
        }
    }

    fn planned(
        &mut self,
        file: ReleaseFile,
        record: Result<Option<JobRecord>, IoError>,
    ) -> WorkTurn {
        match record {
            Ok(record) if record.as_ref().is_none_or(|record| record.is_settled()) => {
                self.release(file)
            }
            Ok(_) => Ok(Next::Done(RowOutcome::Kept)),
            Err(error) => {
                warn!(%error, "A purge job could not be read");
                Ok(Next::Done(RowOutcome::Failed))
            }
        }
    }
}

/// A live upload's target row stays queued: it is also the bucket reservation abort or
/// completion settles. A committed version takes it over; otherwise, after the grace a running
/// create needs, the target goes with its provider uploads.
#[derive(Debug, PartialEq)]
struct ReconcileTargetOperation {
    upload_id: Ulid,
    holder: Option<Holder>,
    location: BackendLocation,
    now_ms: u64,
    step: TargetStep,
}

/// The DHT announcement a committed upload still owes.
type Holder = ([u8; 32], RealmId, u64, bool);

#[derive(Debug, PartialEq)]
enum TargetStep {
    Upload,
    Holder,
    Reservation(bool),
    Dht,
    Row,
    Settled,
}

impl Operation for ReconcileTargetOperation {
    type Output = RowOutcome;
    type Error = MigrationError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> WorkTurn {
        let owner = WriteOwner::Upload {
            upload_id: self.upload_id,
        };
        let owns = OwnsWriteOperation::new(&owner, &self.location);
        Ok(Next::Call(IoCall::child(owns)))
    }

    fn next(&mut self, result: IoResult) -> WorkTurn {
        match self.step {
            TargetStep::Upload => match result.child::<Option<bool>, IoError>()?.unwrap_or(None) {
                None => Ok(Next::Done(RowOutcome::Failed)),
                Some(true) => Ok(Next::Done(RowOutcome::Kept)),
                Some(false) => self.check_holder(),
            },
            TargetStep::Holder => match result.child::<Option<bool>, IoError>()?.unwrap_or(None) {
                None => Ok(Next::Done(RowOutcome::Failed)),
                Some(true) => {
                    let announce = self.holder.is_some_and(|(.., announce)| announce);
                    let clear = BlobEffect::ReleaseReservation {
                        id: self.location.ulid,
                    };
                    let step = TargetStep::Reservation(announce);
                    self.call(step, Effect::blob(clear).into())
                }
                Some(false) => self.past_grace(),
            },
            TargetStep::Reservation(announce) => {
                result.event()?;
                let Some((blake3, realm_id, ttl_ms, _)) = self.holder.filter(|_| announce) else {
                    return Ok(Next::Done(RowOutcome::Done));
                };
                let limits = RoCrateLimits {
                    holder_ttl_ms: ttl_ms,
                    ..RoCrateLimits::default()
                };
                let Ok(effect) = dht_registration_effect(&blake3, realm_id, &limits) else {
                    return Ok(Next::Done(RowOutcome::Failed));
                };
                self.call(TargetStep::Dht, effect.into())
            }
            TargetStep::Dht => Ok(Next::Done(registered(result.event()?))),
            TargetStep::Row => self.row_read(result.value()?),
            TargetStep::Settled => Ok(Next::Done(match result.blob()? {
                BlobEvent::DeleteFinished | BlobEvent::UploadAborted => RowOutcome::Done,
                event => {
                    let event = event.label();
                    warn!(event, "Discarding an in-place upload target failed");
                    RowOutcome::Failed
                }
            })),
        }
    }
}

impl ReconcileTargetOperation {
    fn new(upload_id: Ulid, holder: Option<Holder>, location: BackendLocation) -> Self {
        Self {
            upload_id,
            holder,
            location,
            now_ms: 0,
            step: TargetStep::Upload,
        }
    }

    fn call(&mut self, step: TargetStep, call: IoCall) -> WorkTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn check_holder(&mut self) -> WorkTurn {
        let Some((blake3, realm_id, ttl_ms, announce)) = self.holder else {
            return self.past_grace();
        };
        let owner = WriteOwner::Blob {
            blake3,
            realm_id,
            ttl_ms,
            announce,
        };
        let owns = OwnsWriteOperation::new(&owner, &self.location);
        self.call(TargetStep::Holder, IoCall::child(owns))
    }

    fn past_grace(&mut self) -> WorkTurn {
        let opened_ms = self.location.ulid.timestamp_ms();
        let age = self.now_ms.saturating_sub(opened_ms);
        if age < BLOB_CLEANUP_AFTER.as_millis() as u64 {
            return Ok(Next::Done(RowOutcome::Kept));
        }
        // Read after the upload: a completion replaces this row in the commit that removes it.
        let key = self.location.ulid.to_bytes().to_vec();
        self.call(TargetStep::Row, read_row(BLOB_CLEANUP_KEYSPACE, key))
    }

    /// Whether the target's own row still names an upload. A committed version replaced it
    /// with its own row, which settles the object instead.
    fn row_read(&mut self, value: Option<Value>) -> WorkTurn {
        let names_upload = |value: &Value| {
            matches!(
                BlobCleanupWork::from_bytes(value),
                Ok(BlobCleanupWork::ReconcileWrite {
                    location: row,
                    owner: WriteOwner::Upload { .. } | WriteOwner::CompletedUpload { .. },
                }) if row.same_object(&self.location)
            )
        };
        let own_row = value.is_some();
        if value.as_ref().is_some_and(|value| !names_upload(value)) {
            return Ok(Next::Done(RowOutcome::Kept));
        }
        // Only the target's own row may delete it; a later abort's row may outlive a completion.
        let location = self.location.clone();
        let settle = match own_row {
            true => BlobEffect::DiscardTarget { location },
            false => BlobEffect::AbortTarget { location },
        };
        self.call(TargetStep::Settled, Effect::blob(settle).into())
    }
}

/// Whether committed metadata still names this exact physical copy. `None` means the record
/// could not be decoded, so nothing is proven; a failed read ends as an error.
#[derive(Debug, PartialEq)]
struct OwnsWriteOperation {
    owner: WriteOwner,
    location: BackendLocation,
    scanning: bool,
}

impl Operation for OwnsWriteOperation {
    type Output = Option<bool>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Option<bool>>, IoError> {
        match self.owner_row() {
            Some((space, key)) => Ok(Next::Call(read_row(space, key))),
            None => Ok(Next::Done(None)),
        }
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<bool>>, IoError> {
        if self.scanning {
            return Ok(Next::Done(Some(!result.page()?.0.is_empty())));
        }
        if let Some(value) = result.value()? {
            return Ok(Next::Done(self.owned(&value)));
        }
        // A promoted archive has no pending row; its versions still own it.
        if !matches!(self.owner, WriteOwner::Pending) {
            return Ok(Next::Done(Some(false)));
        }
        self.scanning = true;
        Ok(Next::Call(IoCall::Page {
            space: COPY_OWNER_KEYSPACE,
            prefix: CopyOwner::prefix(&ArchiveKey::of(&self.location)).into(),
            after: None,
            limit: 1,
        }))
    }
}

impl OwnsWriteOperation {
    fn new(owner: &WriteOwner, location: &BackendLocation) -> Self {
        Self {
            owner: owner.clone(),
            location: location.clone(),
            scanning: false,
        }
    }

    fn owner_row(&self) -> Option<(&'static str, Key)> {
        let location = &self.location;
        Some(match &self.owner {
            WriteOwner::Blob { blake3, .. } => (
                BLOB_LOCATIONS_KEYSPACE,
                BlobLocationKey::new(
                    *blake3,
                    location.format.encoding(),
                    location.backend.clone(),
                )
                .to_bytes()
                .into(),
            ),
            WriteOwner::UploadPart {
                upload_id,
                part_number,
            } => (
                UPLOAD_PART_KEYSPACE,
                MultipartPartKey::new(*upload_id, *part_number)
                    .to_bytes()
                    .ok()?
                    .into(),
            ),
            WriteOwner::Upload { upload_id } | WriteOwner::CompletedUpload { upload_id, .. } => {
                (UPLOAD_KEYSPACE, upload_id.to_bytes().to_vec().into())
            }
            WriteOwner::Pending => (
                PENDING_LOCATION_KEYSPACE,
                ArchiveKey::of(location).to_bytes().into(),
            ),
        })
    }

    fn owned(&self, value: &[u8]) -> Option<bool> {
        let owned = match &self.owner {
            WriteOwner::Blob { .. } | WriteOwner::Pending => {
                BackendLocation::from_bytes(value).ok()?
            }
            WriteOwner::UploadPart { .. } => MultipartPart::from_bytes(value).ok()?.location,
            WriteOwner::Upload { .. } | WriteOwner::CompletedUpload { .. } => {
                // An aborting upload still owns its target: a failed abort reopens it for a
                // completion, and the abort itself, also when resumed, removes the target.
                match MultipartUpload::from_bytes(value).ok()?.backend_upload {
                    Some(upload) => upload.location,
                    None => return Some(false),
                }
            }
        };
        Some(owned.same_object(&self.location))
    }
}

/// What one drain pass did with a row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RowOutcome {
    Done,
    Failed,
    /// Not finished, but nothing went wrong: the row waits for a later pass.
    Kept,
}

impl From<bool> for RowOutcome {
    fn from(done: bool) -> Self {
        match done {
            true => Self::Done,
            false => Self::Failed,
        }
    }
}

/// An upload that may be abandoned: an `Open` record past its TTL, unless parts still arrive, a
/// `Completing` one whose lease lapsed long enough ago, or an abort that stopped midway.
fn stale_upload(record: &MultipartUpload, now_ms: u64) -> bool {
    let age = record
        .created_at
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| now_ms.saturating_sub(since.as_millis() as u64))
        .unwrap_or_default();
    match record.status {
        MultipartUploadStatus::Open => age >= OPEN_TTL_MS,
        MultipartUploadStatus::Completing => record
            .completing_since_ms
            .map(|since| now_ms.saturating_sub(since) >= COMPLETING_TTL_MS)
            .unwrap_or(age >= COMPLETING_TTL_MS),
        MultipartUploadStatus::Aborting => true,
    }
}

/// The backend a row needs credentials for, if it needs any.
fn work_backend(work: &BlobCleanupWork) -> Option<&BackendRef> {
    work.location().map(|location| &location.backend)
}

/// The key space a stored `DropRows` row names; any other name fails the row.
fn drop_rows_space(stored: &str) -> Result<KeySpace, MigrationError> {
    match stored {
        RENAMED_ROW_KEYSPACE => Ok(RENAMED_ROW_KEYSPACE),
        BLOB_OUTBOARD_KEYSPACE => Ok(BLOB_OUTBOARD_KEYSPACE),
        other => Err(MigrationError::Failed(format!(
            "unknown key space {other} in a cleanup row"
        ))),
    }
}

fn deleted(event: Event) -> RowOutcome {
    match event.into_blob() {
        Ok(BlobEvent::DeleteFinished) => RowOutcome::Done,
        Ok(event) => {
            let event = Event::blob(event);
            {
                warn!(event = event.label(), "Deferred blob delete failed");
                RowOutcome::Failed
            }
        }
        Err(event) => {
            warn!(event = event.label(), "Deferred blob delete failed");
            RowOutcome::Failed
        }
    }
}

fn registered(event: Event) -> RowOutcome {
    match event {
        Event::Net(NetEvent::Dht(DhtEvent::PutComplete { .. })) => RowOutcome::Done,
        event => {
            warn!(
                event = event.label(),
                "Deferred blob DHT registration failed"
            );
            RowOutcome::Failed
        }
    }
}

#[cfg(test)]
#[path = "backlog_cleanup_tests.rs"]
mod tests;
