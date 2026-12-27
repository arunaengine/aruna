//! Releases the file a rename replaced in a linked folder, once nothing else names it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::{Duration, SystemTime};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect, IterStart, StorageEffect};
use aruna_core::errors::BlobError;
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, BACKEND_VERSION_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
    BLOB_VERSIONS_KEYSPACE, CLAIM_INDEX_KEYSPACE, DELETE_CLAIM_KEYSPACE, IMPORT_COUNT_KEYSPACE,
    IMPORTED_OBJECT_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{HeldChange, PrefixPages, read_row, values};
use aruna_core::structs::storage::backend_import::{
    BackendImport, ImportedObject, claim_key, names_version, object_key, version_key,
};
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BackendRef, BlobCleanupWork, BlobLocationKey, BlobVersion,
    HashIndex, ResolvedBackend, VersionKey,
};
use aruna_core::structs::storage::cleanup::ReclaimCandidateKey;
use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
use aruna_core::structs::storage::overflow::count_key;
use aruna_core::types::{Key, PageRows, Value};
use tracing::warn;
use ulid::Ulid;

use crate::blob::import_rows::{
    BackendRulesOperation, ImportRowsError, SecondCopiesOperation, SecondCopy,
};
use crate::blob::migration::shared::MigrationError;
use crate::blob::reclaim::{ReclaimBlobError, ReclaimBlobOperation, ReclaimVerdict};
use crate::s3::usage::LinkDelta;
use aruna_core::blob_records::{iter_index_effect, owners_scan_effect};
use aruna_ops_identity::groups::backends::backend_key;

const RULE_PAGE: usize = 128;
/// Claim index pages one pass reads past claims whose delete was sent.
const DROP_PAGES: usize = 16;

/// The value of a pending delete claim, of one whose delete was sent, and of the tombstone of
/// a deleted backend version. Only a pending claim, or one whose delete was refused, is cleared.
const PENDING: &[u8] = b"";
pub(super) const DELETING: &[u8] = b"deleting";
const TOMBSTONE: &[u8] = b"deleted";

type Turn<T> = Result<Next<T>, MigrationError>;

/// The file a release works on and the claim that holds it.
#[derive(Clone, Debug, PartialEq)]
pub struct ReleaseFile {
    pub location: BackendLocation,
    pub import_id: Ulid,
    pub version_id: Ulid,
    /// The backend version of the file; empty when the storage keeps none.
    pub version: String,
    /// Whether this node has blob storage to delete the file with.
    pub has_blob: bool,
    /// Whether a purge planned the release.
    pub purged: bool,
}

impl ReleaseFile {
    fn claim(&self) -> Result<Claim, MigrationError> {
        Claim::new(&self.location, self.import_id, &self.version)
    }

    fn row_key(&self) -> Key {
        object_key(self.import_id, &self.location.backend_path)
    }

    /// Frees the records of the location at once; `None` when it has none yet.
    fn retire(&self, now_ms: u64) -> Option<IoCall> {
        let key = self.location.location_key().ok()?;
        let candidate = ReclaimCandidateKey::new(key.backend, key.encoding, key.blake3_hash);
        let now = SystemTime::UNIX_EPOCH + Duration::from_millis(now_ms);
        let retire = ReclaimBlobOperation::new(candidate, now, now).forced();
        Some(IoCall::child(retire))
    }

    /// Reads the file's row and the count of its provider bucket, which only one with limits has.
    fn row_call(&self) -> IoCall {
        IoCall::Read(vec![
            (IMPORTED_OBJECT_KEYSPACE, self.row_key()),
            (IMPORT_COUNT_KEYSPACE, count_key(self.import_id)),
        ])
    }

    fn delete_call(&self, etag: Option<String>) -> IoCall {
        let delete = BlobEffect::DeletePlain {
            location: self.location.clone(),
            version: self.version.clone(),
            etag,
        };
        Effect::blob(delete).into()
    }

    /// Removes the empty reservation below the deleted version. Without backend versions the
    /// delete leaves nothing at the path, and a folder has none.
    fn reservation(&self) -> Option<BlobEffect> {
        let path = self.location.backend_path.clone();
        (!self.version.is_empty() && !path.ends_with('/')).then(|| BlobEffect::DropReservation {
            backend: self.location.backend.clone(),
            path,
            // The newest of the two: an upload that was opened first may be completed last.
            version_id: self.version_id.max(self.location.ulid),
            older: true,
        })
    }
}

/// Deletes the old file of a rename at its recorded backend version, then the import row naming
/// it; any other reference keeps both, and `false` retries. A durable claim of that version
/// comes first and holds until the release settles, against new readers of the file.
#[derive(Debug, PartialEq)]
pub struct ReleaseRenamedOperation {
    file: ReleaseFile,
    claim: Option<Claim>,
    step: ReleaseStep,
    now_ms: u64,
}

/// A delete claim and its entry under the file's rule.
#[derive(Clone, Debug, PartialEq)]
struct Claim {
    key: Key,
    index: Key,
}

impl Claim {
    fn new(
        location: &BackendLocation,
        import_id: Ulid,
        version: &str,
    ) -> Result<Self, MigrationError> {
        let key = claim_key(location, version)?;
        let index = [&import_id.to_bytes()[..], &key[..]].concat().into();
        Ok(Self { key, index })
    }
}

#[derive(Debug, PartialEq)]
enum ReleaseStep {
    Claim,
    Tail,
    Claimed,
    Synced,
    Released,
    Cleared,
    Retired,
}

impl Operation for ReleaseRenamedOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        let file = &self.file;
        // Without a backend version only a file whose name carries the version's id may go. Any
        // other stays, and only its records go, whatever the storage's cleanup strategy.
        if file.version.is_empty() && !names_version(&file.location.backend_path, file.version_id) {
            let retire = file
                .location
                .is_external()
                .then(|| file.retire(self.now_ms));
            let Some(retire) = retire.flatten() else {
                return Ok(Next::Done(true));
            };
            self.step = ReleaseStep::Retired;
            return Ok(Next::Call(retire));
        }
        let Ok(claim) = file.claim() else {
            return Ok(Next::Done(false));
        };
        let read = read_row(DELETE_CLAIM_KEYSPACE, claim.key.clone());
        self.claim = Some(claim);
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match self.step {
            ReleaseStep::Claim => self.claim_read(result.value()?),
            ReleaseStep::Tail => Ok(Next::Done(result.child::<bool, MigrationError>()??)),
            ReleaseStep::Claimed => {
                // Another release marked the claim meanwhile, so this one looks at it again.
                if !result.child::<bool, IoError>()?? {
                    return Ok(Next::Done(false));
                }
                self.step = ReleaseStep::Synced;
                Ok(Next::Call(IoCall::Sync))
            }
            ReleaseStep::Synced => {
                result.done()?;
                let release =
                    ReleaseClaimedOperation::new(self.file.clone(), self.claim()?.clone());
                self.step = ReleaseStep::Released;
                Ok(Next::Call(IoCall::child(release)))
            }
            // A deleted version keeps its claim as a tombstone; only a kept file frees its claim.
            ReleaseStep::Released => match result.child::<Released, MigrationError>()?? {
                Released::Kept => {
                    self.step = ReleaseStep::Cleared;
                    let pending = Some(PENDING.to_vec().into());
                    Ok(Next::Call(held_claim(self.claim()?, pending, None)))
                }
                Released::Deleted => Ok(Next::Done(true)),
                Released::Retry => Ok(Next::Done(false)),
            },
            ReleaseStep::Cleared => {
                result.child::<bool, IoError>()??;
                Ok(Next::Done(true))
            }
            // Records that something else still uses stay for the ordinary reclaim.
            ReleaseStep::Retired => {
                let retired = result.child::<ReclaimVerdict, ReclaimBlobError>()?;
                Ok(Next::Done(retired.is_ok()))
            }
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

impl ReleaseRenamedOperation {
    pub fn new(file: ReleaseFile) -> Self {
        Self {
            file,
            claim: None,
            step: ReleaseStep::Claim,
            now_ms: 0,
        }
    }

    fn claim(&self) -> Result<&Claim, MigrationError> {
        (self.claim.as_ref()).ok_or_else(|| MigrationError::Failed("no claim".to_string()))
    }

    fn tail(&mut self, call: IoCall) -> Turn<bool> {
        self.step = ReleaseStep::Tail;
        Ok(Next::Call(call))
    }

    fn claim_read(&mut self, value: Option<Value>) -> Turn<bool> {
        let claim = self.claim()?.clone();
        // A completed tombstone is never written over or cleared: those bytes are gone.
        match value.as_deref() {
            // An unversioned tombstone lasts only until the row of the deleted file is gone. After
            // a stop, the row and the reservation of the path may still be there.
            Some(value) if value == TOMBSTONE => {
                let forget = ForgetDeletedOperation::new(self.file.clone(), claim);
                self.tail(IoCall::child(forget))
            }
            // A delete was sent without a known outcome: only that delete is finished, never
            // undone.
            Some(value) if value == DELETING => {
                let finish = FinishDeleteOperation::new(self.file.clone(), claim);
                self.tail(IoCall::child(finish))
            }
            _ => {
                self.step = ReleaseStep::Claimed;
                Ok(Next::Call(held_claim(&claim, value, Some(PENDING))))
            }
        }
    }
}

/// Ends the release of a file that stays at the provider and frees a claim whose delete was never
/// sent. After a delete that was sent the release has to wait, `false`, until it may finish it.
#[derive(Debug, PartialEq)]
pub struct LeaveFileOperation {
    claim: Claim,
    freeing: bool,
}

impl Operation for LeaveFileOperation {
    type Output = bool;
    type Error = MigrationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Turn<bool> {
        let read = read_row(DELETE_CLAIM_KEYSPACE, self.claim.key.clone());
        Ok(Next::Call(read))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        if self.freeing {
            result.done()?;
            return Ok(Next::Done(true));
        }
        match result.value()?.as_deref() {
            Some(value) if value == DELETING => Ok(Next::Done(false)),
            Some(value) if value == PENDING => {
                self.freeing = true;
                Ok(Next::Call(claim_call(&self.claim, None)))
            }
            _ => Ok(Next::Done(true)),
        }
    }
}

impl LeaveFileOperation {
    /// The end of the release `work`; `None` for other work or a file that no claim can name.
    pub fn new(work: &BlobCleanupWork) -> Option<Self> {
        let (location, import_id, version) = match work {
            BlobCleanupWork::ReleaseRenamed {
                location,
                import_id,
                version,
                ..
            }
            | BlobCleanupWork::ReleasePlanned {
                location,
                import_id,
                version,
                ..
            } => (location, import_id, version),
            _ => return None,
        };
        let claim = Claim::new(location, *import_id, version).ok()?;
        Some(Self {
            claim,
            freeing: false,
        })
    }
}

/// Drops a page of the claims and tombstones of a removed rule; a claim whose delete was sent
/// stays until its release settles it. Outputs `true` once none is left.
#[derive(Debug, PartialEq)]
pub struct DropClaimsOperation {
    pages: PrefixPages,
    read: usize,
    seen: bool,
    step: DropStep,
}

#[derive(Debug, PartialEq)]
enum DropStep {
    Page,
    Claims(Vec<(Key, Key)>),
    Deleted,
}

impl Operation for DropClaimsOperation {
    type Output = bool;
    type Error = MigrationError;

    /// The mark of a delete that is sent while this runs must not go with the other claims.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Turn<bool> {
        self.next_page()
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match std::mem::replace(&mut self.step, DropStep::Deleted) {
            DropStep::Page => {
                let rows = self.pages.take(result)?;
                self.seen |= !rows.is_empty();
                if rows.is_empty() {
                    return self.next_page();
                }
                let keys: Vec<(Key, Key)> = (rows.into_iter())
                    .map(|(key, _)| {
                        let claim: Key = key.get(16..).unwrap_or_default().to_vec().into();
                        (key, claim)
                    })
                    .collect();
                let reads = (keys.iter())
                    .map(|(_, claim)| (DELETE_CLAIM_KEYSPACE, claim.clone()))
                    .collect();
                self.step = DropStep::Claims(keys);
                Ok(Next::Call(IoCall::Read(reads)))
            }
            DropStep::Claims(keys) => {
                let mut deletes = Vec::with_capacity(keys.len() * 2);
                for ((key, claim), value) in keys.into_iter().zip(result.values()?) {
                    if value.as_deref() == Some(DELETING) {
                        continue;
                    }
                    deletes.push((DELETE_CLAIM_KEYSPACE, claim));
                    deletes.push((CLAIM_INDEX_KEYSPACE, key));
                }
                if deletes.is_empty() {
                    return self.next_page();
                }
                self.step = DropStep::Deleted;
                Ok(Next::Call(IoCall::Delete(deletes)))
            }
            DropStep::Deleted => {
                result.done()?;
                Ok(Next::Done(false))
            }
        }
    }
}

impl DropClaimsOperation {
    pub fn new(import_id: Ulid) -> Self {
        let prefix = import_id.to_bytes().to_vec();
        Self {
            pages: PrefixPages::new(CLAIM_INDEX_KEYSPACE, prefix, RULE_PAGE),
            read: 0,
            seen: false,
            step: DropStep::Page,
        }
    }

    fn next_page(&mut self) -> Turn<bool> {
        if self.pages.done() || self.read == DROP_PAGES {
            return Ok(Next::Done(!self.seen));
        }
        self.read += 1;
        self.step = DropStep::Page;
        Ok(Next::Call(self.pages.call()))
    }
}

/// Sends the delete of a claim marked deleting once more; it answers for a missing file too.
/// The tombstone follows, then the row that named the version.
#[derive(Debug, PartialEq)]
struct FinishDeleteOperation {
    file: ReleaseFile,
    claim: Claim,
    step: FinishStep,
}

#[derive(Debug, PartialEq)]
enum FinishStep {
    Synced,
    Row,
    Delete,
    Tombstone,
    TombstoneSynced,
    Forget,
}

impl Operation for FinishDeleteOperation {
    type Output = bool;
    type Error = MigrationError;

    /// A claim marked deleting is only ever finished, so its tombstone follows every answer.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn<bool> {
        if !self.file.has_blob {
            return Ok(Next::Done(false));
        }
        // The deleting mark may be only buffered from a failed sync; it must be on disk first.
        Ok(Next::Call(IoCall::Sync))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match self.step {
            FinishStep::Synced => {
                result.done()?;
                // An unversioned delete must find the ETag the import recorded.
                if !self.file.version.is_empty() {
                    return self.send_delete(None);
                }
                let read = read_row(IMPORTED_OBJECT_KEYSPACE, self.file.row_key());
                self.call(FinishStep::Row, read)
            }
            FinishStep::Row => {
                let row = imported_row(&result.value()?)?;
                let version_id = self.file.version_id;
                let etag = row
                    .filter(|row| row.version_id == version_id)
                    .and_then(|row| row.etag);
                self.send_delete(etag)
            }
            FinishStep::Delete => self.deleted(result.event()?),
            FinishStep::Tombstone => {
                result.done()?;
                self.call(FinishStep::TombstoneSynced, IoCall::Sync)
            }
            FinishStep::TombstoneSynced => {
                result.done()?;
                let forget = ForgetDeletedOperation::new(self.file.clone(), self.claim.clone());
                self.call(FinishStep::Forget, IoCall::child(forget))
            }
            FinishStep::Forget => Ok(Next::Done(result.child::<bool, MigrationError>()??)),
        }
    }
}

impl FinishDeleteOperation {
    fn new(file: ReleaseFile, claim: Claim) -> Self {
        Self {
            file,
            claim,
            step: FinishStep::Synced,
        }
    }

    fn call(&mut self, step: FinishStep, call: IoCall) -> Turn<bool> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn send_delete(&mut self, etag: Option<String>) -> Turn<bool> {
        let delete = self.file.delete_call(etag);
        self.call(FinishStep::Delete, delete)
    }

    fn deleted(&mut self, event: Event) -> Turn<bool> {
        match event.into_blob() {
            Ok(BlobEvent::DeleteFinished) => {
                let write = claim_call(&self.claim, Some(TOMBSTONE));
                self.call(FinishStep::Tombstone, write)
            }
            // Other bytes at an unversioned path stay, and so does the claim: an earlier send
            // may still land.
            Ok(BlobEvent::Error(BlobError::CleanupUnsupported)) if self.file.version.is_empty() => {
                Ok(Next::Done(true))
            }
            Ok(event) => {
                let event = Event::blob(event);
                {
                    warn!(event = event.label(), "A sent delete could not be finished");
                    Ok(Next::Done(false))
                }
            }
            Err(event) => {
                warn!(event = event.label(), "A sent delete could not be finished");
                Ok(Next::Done(false))
            }
        }
    }
}

/// Drops the row that named the deleted file, unless another location of the path keeps it;
/// an unversioned claim goes after it.
#[derive(Debug, PartialEq)]
struct ForgetDeletedOperation {
    file: ReleaseFile,
    claim: Claim,
    step: ForgetStep,
}

#[derive(Debug, PartialEq)]
enum ForgetStep {
    Row,
    /// The row, and whether the file is counted.
    Pinned(Option<Value>, bool),
    Dropped,
    Freed,
    Cleared,
}

impl Operation for ForgetDeletedOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        Ok(Next::Call(self.file.row_call()))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match std::mem::replace(&mut self.step, ForgetStep::Cleared) {
            ForgetStep::Row => {
                let [row, count] = values::<2>(result)?;
                let pinned = PinnedOperation::new(&self.file.location, &self.file.version);
                self.step = ForgetStep::Pinned(row, count.is_some());
                Ok(Next::Call(IoCall::child(pinned)))
            }
            ForgetStep::Pinned(observed, counted) => {
                // Another location of the path at another backend version keeps the row.
                let pinned = result.child::<Option<bool>, MigrationError>()?;
                let shared = !matches!(pinned, Ok(Some(false)));
                let row = observed.as_deref().map(ImportedObject::from_bytes);
                let version_id = self.file.version_id;
                let named = matches!(row, Some(Ok(row)) if row.version_id == version_id);
                // A path in use keeps it: the release of that file takes all older ones along.
                let unused = observed.is_none() && !shared;
                let reservation = self.file.reservation().filter(|_| unused);
                match observed.filter(|_| named && !shared) {
                    Some(observed) => {
                        let drop = SettleRowOperation::new(&self.file, observed.to_vec(), counted);
                        self.step = ForgetStep::Dropped;
                        Ok(Next::Call(IoCall::child(drop)))
                    }
                    None => match reservation {
                        Some(reservation) => {
                            self.step = ForgetStep::Freed;
                            Ok(Next::Call(Effect::blob(reservation).into()))
                        }
                        None => self.after_row(),
                    },
                }
            }
            ForgetStep::Dropped => match result.child::<bool, MigrationError>()?? {
                true => self.after_row(),
                false => Ok(Next::Done(false)),
            },
            ForgetStep::Freed => match path_freed(result.event()?) {
                true => self.after_row(),
                false => Ok(Next::Done(false)),
            },
            ForgetStep::Cleared => {
                result.child::<bool, IoError>()??;
                Ok(Next::Done(true))
            }
        }
    }
}

impl ForgetDeletedOperation {
    fn new(file: ReleaseFile, claim: Claim) -> Self {
        Self {
            file,
            claim,
            step: ForgetStep::Row,
        }
    }

    fn after_row(&mut self) -> Turn<bool> {
        if !self.file.version.is_empty() {
            return Ok(Next::Done(true));
        }
        self.step = ForgetStep::Cleared;
        let tombstone = Some(TOMBSTONE.to_vec().into());
        Ok(Next::Call(held_claim(&self.claim, tombstone, None)))
    }
}

/// Releases a claimed file: it goes when nothing reads it, its old location retires first, and
/// the claim records each step that cannot be undone.
#[derive(Debug, PartialEq)]
struct ReleaseClaimedOperation {
    file: ReleaseFile,
    claim: Claim,
    step: ClaimedStep,
    observed: Option<Value>,
    /// The file is counted for the limits of its provider bucket.
    counted: bool,
    etag: Option<String>,
    shared: bool,
    now_ms: u64,
}

#[derive(Debug, PartialEq)]
enum ClaimedStep {
    Row,
    Referenced,
    Pinned,
    Retired,
    RetireSynced,
    Deleting,
    DeletingSynced,
    Delete,
    Refused,
    Tombstone,
    TombstoneSynced,
    Dropped,
    Freed,
    Cleared,
}

impl Operation for ReleaseClaimedOperation {
    type Output = Released;
    type Error = MigrationError;

    /// Each mark must be stored and synced before the delete it announces is sent.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn<Released> {
        Ok(Next::Call(self.file.row_call()))
    }

    fn next(&mut self, result: IoResult) -> Turn<Released> {
        match self.step {
            ClaimedStep::Row => {
                let [row, count] = values::<2>(result)?;
                self.counted = count.is_some();
                self.row_read(row)
            }
            ClaimedStep::Referenced => match result.child::<bool, MigrationError>()? {
                Ok(true) => Ok(Next::Done(Released::Kept)),
                Ok(false) => {
                    let pinned = PinnedOperation::new(&self.file.location, &self.file.version);
                    self.call(ClaimedStep::Pinned, IoCall::child(pinned))
                }
                Err(error) => {
                    warn!(%error, "References of a renamed file could not be read");
                    Ok(Next::Done(Released::Retry))
                }
            },
            // A stored location of the file, also one waiting for reclaim, may still be reused;
            // one of another backend version at the path keeps the path's row.
            ClaimedStep::Pinned => match result.child::<Option<bool>, MigrationError>()? {
                Ok(Some(shared)) => {
                    self.shared = shared;
                    self.retire()
                }
                Ok(None) => Ok(Next::Done(Released::Retry)),
                Err(error) => {
                    warn!(%error, "Locations of a renamed file could not be read");
                    Ok(Next::Done(Released::Retry))
                }
            },
            ClaimedStep::Retired => self.retired(result.child()?),
            // The rename and the retirement are on disk before the file is deleted.
            ClaimedStep::RetireSynced => {
                result.done()?;
                if !self.file.has_blob {
                    return Ok(Next::Done(Released::Retry));
                }
                // The storage keeps such a file for sure, so no mark may outlive a stop.
                if self.file.version.is_empty() && self.etag.is_none() {
                    return Ok(Next::Done(Released::Kept));
                }
                // From here only a refusal clears the claim: the delete may land after any error.
                let write = claim_call(&self.claim, Some(DELETING));
                self.call(ClaimedStep::Deleting, write)
            }
            ClaimedStep::Deleting => {
                result.done()?;
                self.call(ClaimedStep::DeletingSynced, IoCall::Sync)
            }
            ClaimedStep::DeletingSynced => {
                result.done()?;
                let etag = self.etag.take().filter(|_| self.file.version.is_empty());
                let delete = self.file.delete_call(etag);
                self.call(ClaimedStep::Delete, delete)
            }
            ClaimedStep::Delete => self.deleted(result.event()?),
            ClaimedStep::Refused => {
                result.child::<bool, IoError>()??;
                Ok(Next::Done(Released::Kept))
            }
            ClaimedStep::Tombstone => {
                result.done()?;
                self.call(ClaimedStep::TombstoneSynced, IoCall::Sync)
            }
            ClaimedStep::TombstoneSynced => {
                result.done()?;
                self.drop_row()
            }
            ClaimedStep::Dropped => match result.child::<bool, MigrationError>()?? {
                true => self.clear_claim(),
                false => Ok(Next::Done(Released::Retry)),
            },
            ClaimedStep::Freed => match path_freed(result.event()?) {
                true => self.clear_claim(),
                false => Ok(Next::Done(Released::Retry)),
            },
            ClaimedStep::Cleared => {
                result.done()?;
                Ok(Next::Done(Released::Deleted))
            }
        }
    }
}

impl ReleaseClaimedOperation {
    fn new(file: ReleaseFile, claim: Claim) -> Self {
        Self {
            file,
            claim,
            step: ClaimedStep::Row,
            observed: None,
            counted: false,
            etag: None,
            shared: false,
            now_ms: 0,
        }
    }

    fn call(&mut self, step: ClaimedStep, call: IoCall) -> Turn<Released> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn row_read(&mut self, observed: Option<Value>) -> Turn<Released> {
        let row = imported_row(&observed)?;
        let other = (row.as_ref()).is_some_and(|row| row.version_id != self.file.version_id);
        // Another write took the path, so the file there is not the renamed one.
        if other && (self.file.version.is_empty() || !self.file.purged) {
            return Ok(Next::Done(Released::Kept));
        }
        // A purged one still goes by its exact version, and the row of the other write stays.
        self.observed = observed.filter(|_| !other);
        self.etag = row.and_then(|row| row.etag);
        let referenced = ReferencedOperation::new(&self.file);
        self.call(ClaimedStep::Referenced, IoCall::child(referenced))
    }

    /// The rename's own old location goes first, whatever the storage's cleanup strategy.
    fn retire(&mut self) -> Turn<Released> {
        let Some(retire) = self.file.retire(self.now_ms) else {
            return Ok(Next::Done(Released::Retry));
        };
        self.call(ClaimedStep::Retired, retire)
    }

    fn retired(&mut self, verdict: Result<ReclaimVerdict, ReclaimBlobError>) -> Turn<Released> {
        match verdict {
            Ok(ReclaimVerdict::Freed { .. } | ReclaimVerdict::Dropped) => {
                self.call(ClaimedStep::RetireSynced, IoCall::Sync)
            }
            Ok(ReclaimVerdict::Pinned | ReclaimVerdict::NotDue) => Ok(Next::Done(Released::Retry)),
            Err(error) => {
                warn!(%error, "Old location of a renamed file could not be retired");
                Ok(Next::Done(Released::Retry))
            }
        }
    }

    fn deleted(&mut self, event: Event) -> Turn<Released> {
        match event.into_blob() {
            // The tombstone is on disk before anything else may fail.
            Ok(BlobEvent::DeleteFinished) => {
                let write = claim_call(&self.claim, Some(TOMBSTONE));
                self.call(ClaimedStep::Tombstone, write)
            }
            // A storage that cannot delete this exact version surely kept the file and its row.
            Ok(BlobEvent::Error(BlobError::CleanupUnsupported)) => {
                let deleting = Some(DELETING.to_vec().into());
                let clear = held_claim(&self.claim, deleting, None);
                self.call(ClaimedStep::Refused, clear)
            }
            Ok(event) => {
                let event = Event::blob(event);
                {
                    warn!(event = event.label(), "Renamed file could not be deleted");
                    Ok(Next::Done(Released::Retry))
                }
            }
            Err(event) => {
                warn!(event = event.label(), "Renamed file could not be deleted");
                Ok(Next::Done(Released::Retry))
            }
        }
    }

    fn drop_row(&mut self) -> Turn<Released> {
        match self.observed.take().filter(|_| !self.shared) {
            Some(observed) => {
                let drop = SettleRowOperation::new(&self.file, observed.to_vec(), self.counted);
                self.call(ClaimedStep::Dropped, IoCall::child(drop))
            }
            // A write folder of its own has no rows.
            None => match self.file.reservation() {
                Some(reservation) => {
                    self.call(ClaimedStep::Freed, Effect::blob(reservation).into())
                }
                None => self.clear_claim(),
            },
        }
    }

    /// An unversioned path has no exact version to tombstone: once its row is gone, a later
    /// file there is new and may be registered again.
    fn clear_claim(&mut self) -> Turn<Released> {
        if !self.file.version.is_empty() {
            return Ok(Next::Done(Released::Deleted));
        }
        let clear = claim_call(&self.claim, None);
        self.call(ClaimedStep::Cleared, clear)
    }
}

/// Whether a version, an archive owner or another rule's row still names the copy.
#[derive(Debug, PartialEq)]
struct ReferencedOperation {
    location: BackendLocation,
    import_id: Ulid,
    version: String,
    wanted: Option<BlobLocationKey>,
    step: ReferenceStep,
    start: Option<Key>,
    more: Option<Key>,
    aliases: VecDeque<HashIndex>,
    /// The copies that a version on another storage record reads, or may read after a cleanup.
    foreign: VecDeque<BackendLocation>,
    rules: PrefixPages,
    found_rules: VecDeque<Value>,
}

#[derive(Debug, PartialEq)]
enum ReferenceStep {
    Aliases,
    Version(HashIndex),
    Location,
    Provider,
    ForeignLocation(HashIndex),
    ForeignRules(HashIndex),
    ForeignCopies,
    ForeignProvider,
    ForeignPlace(BackendLocation),
    Owners,
    Rules,
    RuleRow,
}

impl Operation for ReferencedOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        self.wanted = Some(self.location.location_key()?);
        self.read_aliases()
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        match std::mem::replace(&mut self.step, ReferenceStep::Aliases) {
            ReferenceStep::Aliases => {
                let (rows, next) = iter_rows(result.event()?)?;
                self.more = next;
                self.aliases = (rows.iter())
                    .map(|(key, _)| HashIndex::from_bytes(key.as_ref()))
                    .collect::<Result<_, _>>()?;
                self.next_alias()
            }
            ReferenceStep::Version(alias) => self.version_read(result.value()?, alias),
            ReferenceStep::Location => self.location_read(result.value()?),
            ReferenceStep::Provider => match other_version(result.value()?, &self.version)? {
                true => self.next_alias(),
                false => Ok(Next::Done(true)),
            },
            ReferenceStep::ForeignLocation(alias) => {
                let Some(value) = result.value()? else {
                    return self.next_alias();
                };
                let other = BackendLocation::from_bytes(&value)?;
                let rules = BackendRulesOperation::new(alias.group_id, other.backend.clone());
                self.foreign.push_back(other);
                self.call(ReferenceStep::ForeignRules(alias), IoCall::child(rules))
            }
            ReferenceStep::ForeignRules(alias) => {
                let rules = result.child::<Vec<BackendImport>, ImportRowsError>()??;
                let place = (alias.bucket.as_str(), alias.key.as_str());
                let copies = SecondCopiesOperation::for_rules(&rules, place, &[alias.version_id])?;
                self.call(ReferenceStep::ForeignCopies, IoCall::child(copies))
            }
            ReferenceStep::ForeignCopies => {
                let copies = result.child::<Vec<SecondCopy>, ImportRowsError>()??;
                self.foreign
                    .extend(copies.into_iter().map(|(copy, ..)| copy));
                self.next_foreign()
            }
            ReferenceStep::ForeignProvider => {
                match result.value()?.as_deref() == Some(self.version.as_bytes()) {
                    true => Ok(Next::Done(true)),
                    false => self.next_foreign(),
                }
            }
            ReferenceStep::ForeignPlace(copy) => {
                let records = (result.values()?.iter())
                    .map(|value| value.as_deref().map(GroupStorage::from_bytes).transpose())
                    .collect::<Result<Vec<_>, _>>()?;
                match records.as_slice() {
                    [Some(own), Some(other)]
                        if !same_file((own, &self.location), (other, &copy)) =>
                    {
                        self.next_foreign()
                    }
                    _ => Ok(Next::Done(true)),
                }
            }
            ReferenceStep::Owners => {
                if !iter_rows(result.event()?)?.0.is_empty() {
                    return Ok(Next::Done(true));
                }
                self.next_rule()
            }
            ReferenceStep::Rules => {
                let rows = self.rules.take(result)?;
                self.found_rules = rows.into_iter().map(|(_, value)| value).collect();
                self.next_rule()
            }
            ReferenceStep::RuleRow => match result.value()? {
                Some(_) => Ok(Next::Done(true)),
                None => self.next_rule(),
            },
        }
    }
}

impl ReferencedOperation {
    fn new(file: &ReleaseFile) -> Self {
        Self {
            location: file.location.clone(),
            import_id: file.import_id,
            version: file.version.clone(),
            wanted: None,
            step: ReferenceStep::Aliases,
            start: None,
            more: None,
            aliases: VecDeque::new(),
            foreign: VecDeque::new(),
            rules: PrefixPages::new(BACKEND_IMPORT_KEYSPACE, Key::from(Vec::new()), RULE_PAGE),
            found_rules: VecDeque::new(),
        }
    }

    fn call(&mut self, step: ReferenceStep, call: IoCall) -> Turn<bool> {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn wanted(&self) -> Result<&BlobLocationKey, MigrationError> {
        (self.wanted.as_ref()).ok_or_else(|| MigrationError::Failed("no location".to_string()))
    }

    fn read_aliases(&mut self) -> Turn<bool> {
        let hash = self.wanted()?.blake3_hash;
        let aliases = iter_index_effect(&hash, self.start.take())?;
        self.call(ReferenceStep::Aliases, aliases.into())
    }

    fn next_alias(&mut self) -> Turn<bool> {
        let Some(alias) = self.aliases.pop_front() else {
            return match self.more.take() {
                Some(next) => {
                    self.start = Some(next);
                    self.read_aliases()
                }
                None => {
                    let owners = owners_scan_effect(&ArchiveKey::of(&self.location));
                    self.call(ReferenceStep::Owners, owners.into())
                }
            };
        };
        let version = VersionKey::new(&alias.bucket, &alias.key, alias.version_id);
        let read = read_row(BLOB_VERSIONS_KEYSPACE, version.to_bytes()?);
        self.call(ReferenceStep::Version(alias), read)
    }

    fn version_read(&mut self, value: Option<Value>, alias: HashIndex) -> Turn<bool> {
        // A missing indexed version proves nothing, so the copy stays.
        let Some(value) = value else {
            return Ok(Next::Done(true));
        };
        let Some(other) = BlobVersion::from_bytes(&value)?.location_key() else {
            return self.next_alias();
        };
        let wanted = self.wanted()?;
        if other == *wanted {
            return Ok(Next::Done(true));
        }
        let step = match other.backend == wanted.backend {
            true => ReferenceStep::Location,
            false => ReferenceStep::ForeignLocation(alias),
        };
        let read = read_row(BLOB_LOCATIONS_KEYSPACE, other.to_bytes());
        self.call(step, read)
    }

    /// Another copy of the same bytes, such as a literal-name import, may read the same file:
    /// the same path and no other known backend version.
    fn location_read(&mut self, value: Option<Value>) -> Turn<bool> {
        let Some(value) = value else {
            return self.next_alias();
        };
        let other = BackendLocation::from_bytes(&value)?;
        if !same_path(&other, &self.location) {
            return self.next_alias();
        }
        let read = version_read(&other);
        self.call(ReferenceStep::Provider, read)
    }

    /// Two storage records may name one provider bucket, whose version ids are unique. Without
    /// one only the place of a file tells it.
    fn next_foreign(&mut self) -> Turn<bool> {
        let Some(copy) = self.foreign.pop_front() else {
            return self.next_alias();
        };
        if !self.version.is_empty() {
            return self.call(ReferenceStep::ForeignProvider, version_read(&copy));
        }
        let (BackendRef::Group(own), BackendRef::Group(other)) =
            (&self.location.backend, &copy.backend)
        else {
            return self.next_foreign();
        };
        let reads = [*own, *other].map(|id| (STORAGE_BACKEND_KEYSPACE, backend_key(id)));
        self.call(
            ReferenceStep::ForeignPlace(copy),
            IoCall::Read(reads.to_vec()),
        )
    }

    /// Another rule on the same storage, such as one sharing the folder, may have a row there.
    fn next_rule(&mut self) -> Turn<bool> {
        while let Some(value) = self.found_rules.pop_front() {
            let rule = BackendImport::from_bytes(&value)?;
            let backend = &self.location.backend;
            let on = |id: Ulid| BackendRef::Group(id) == *backend;
            if rule.import_id == self.import_id
                || !(on(rule.backend_id) || on(rule.write_backend()))
            {
                continue;
            }
            let key = object_key(rule.import_id, &self.location.backend_path);
            let read = read_row(IMPORTED_OBJECT_KEYSPACE, key);
            return self.call(ReferenceStep::RuleRow, read);
        }
        if self.rules.done() {
            return Ok(Next::Done(false));
        }
        let page = self.rules.call();
        self.call(ReferenceStep::Rules, page)
    }
}

/// `None` while another location row of these bytes on the same storage reads the same file:
/// reclaim drops such rows without touching the file, so the release waits for them. Else
/// whether a row reads another backend version at the same path, which keeps the path in use.
#[derive(Debug, PartialEq)]
struct PinnedOperation {
    location: BackendLocation,
    version: String,
    wanted: Vec<u8>,
    start: Option<Key>,
    more: Option<Key>,
    rows: VecDeque<(Key, Value)>,
    shared: bool,
    step: PinnedStep,
}

#[derive(Debug, PartialEq)]
enum PinnedStep {
    Page,
    Provider,
}

impl Operation for PinnedOperation {
    type Output = Option<bool>;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<Option<bool>> {
        self.read_page()
    }

    fn next(&mut self, result: IoResult) -> Turn<Option<bool>> {
        match self.step {
            PinnedStep::Page => {
                let (rows, next) = iter_rows(result.event()?)?;
                self.rows = rows.into();
                self.more = next;
                self.next_row()
            }
            PinnedStep::Provider => match other_version(result.value()?, &self.version)? {
                true => {
                    self.shared = true;
                    self.next_row()
                }
                false => Ok(Next::Done(None)),
            },
        }
    }
}

impl PinnedOperation {
    fn new(location: &BackendLocation, version: &str) -> Self {
        Self {
            location: location.clone(),
            version: version.to_string(),
            wanted: Vec::new(),
            start: None,
            more: None,
            rows: VecDeque::new(),
            shared: false,
            step: PinnedStep::Page,
        }
    }

    fn read_page(&mut self) -> Turn<Option<bool>> {
        let key = self.location.location_key()?;
        self.wanted = key.to_bytes();
        self.step = PinnedStep::Page;
        let scan = StorageEffect::Iter {
            key_space: BLOB_LOCATIONS_KEYSPACE,
            prefix: Some(key.blake3_hash.to_vec().into()),
            start: self.start.take().map(IterStart::After),
            limit: RULE_PAGE,
            txn_id: None,
        };
        Ok(Next::Call(Effect::Storage(scan).into()))
    }

    fn next_row(&mut self) -> Turn<Option<bool>> {
        while let Some((key, value)) = self.rows.pop_front() {
            let row = BackendLocation::from_bytes(&value)?;
            let own = key.as_ref() == self.wanted.as_slice();
            if !own && row.backend == self.location.backend && same_path(&row, &self.location) {
                self.step = PinnedStep::Provider;
                return Ok(Next::Call(version_read(&row)));
            }
        }
        match self.more.take() {
            Some(next) => {
                self.start = Some(next);
                self.read_page()
            }
            None => Ok(Next::Done(Some(self.shared))),
        }
    }
}

/// Drops the row of a deleted file. A purged one keeps it while the provider shows another file
/// at its path, such as an older backend version: an import would take that for a new file.
/// The write's own empty reservation below the deleted version goes too, or the path stays taken.
#[derive(Debug, PartialEq)]
struct SettleRowOperation {
    stat: Option<BlobEffect>,
    reservation: Option<BlobEffect>,
    purged: bool,
    drop: Option<DropRowOperation>,
    /// The reservation is still there, so the release has to come again.
    again: bool,
}

impl Operation for SettleRowOperation {
    type Output = bool;
    type Error = MigrationError;

    fn first(&mut self) -> Turn<bool> {
        match self.stat.take() {
            Some(stat) => Ok(Next::Call(Effect::blob(stat).into())),
            None => self.free_path(),
        }
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        if self.drop.is_none() {
            let dropped = result.child::<bool, MigrationError>()??;
            return Ok(Next::Done(dropped && !self.again));
        }
        match result.event()?.into_blob() {
            Ok(BlobEvent::ExternalStat {
                location: Some(left),
                ..
            }) => self.drop_row(Some(left.blob_size)),
            Ok(BlobEvent::ExternalStat { .. }) => self.free_path(),
            Ok(BlobEvent::DeleteFinished) => self.drop_row(None),
            // Without an answer the release looks again later. The row of a renamed file goes at
            // once, as it names a version whose file lies elsewhere now.
            _ if self.purged => Ok(Next::Done(false)),
            _ => {
                self.again = true;
                self.drop_row(None)
            }
        }
    }
}

impl SettleRowOperation {
    fn new(file: &ReleaseFile, observed: Vec<u8>, counted: bool) -> Self {
        // Without backend versions the delete leaves nothing at the path. A folder also answers
        // for its children, so its row always goes.
        let folder = file.location.backend_path.ends_with('/');
        let versioned = !file.version.is_empty() && !folder;
        Self {
            stat: (versioned && file.purged).then(|| BlobEffect::StatExternal {
                resolved: ResolvedBackend::new(file.location.backend.clone(), None),
                path: file.location.backend_path.clone(),
                created_by: file.location.created_by,
            }),
            reservation: file.reservation(),
            purged: file.purged,
            drop: Some(DropRowOperation::new(file, observed, counted)),
            again: false,
        }
    }

    fn free_path(&mut self) -> Turn<bool> {
        match self.reservation.take() {
            Some(reservation) => Ok(Next::Call(Effect::blob(reservation).into())),
            None => self.drop_row(None),
        }
    }

    fn drop_row(&mut self, left: Option<u64>) -> Turn<bool> {
        let drop = self.drop.take();
        let mut drop = drop.ok_or_else(|| MigrationError::Failed("no row to drop".to_string()))?;
        drop.left = left;
        Ok(Next::Call(IoCall::child(drop)))
    }
}

/// Deletes the row only if it is still the one read before the file went; an import may have
/// committed a replacement meanwhile. With a file left at the path the row stays with the size
/// of that one. The count of the provider bucket follows in the same transaction.
#[derive(Debug, PartialEq)]
struct DropRowOperation {
    import_id: Ulid,
    key: Key,
    observed: Vec<u8>,
    counted: bool,
    /// The size of the file left at the path.
    left: Option<u64>,
    changing: bool,
}

impl Operation for DropRowOperation {
    type Output = bool;
    type Error = MigrationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Turn<bool> {
        Ok(Next::Call(read_row(
            IMPORTED_OBJECT_KEYSPACE,
            self.key.clone(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        if self.changing {
            result.done()?;
            if !std::mem::take(&mut self.counted) {
                return Ok(Next::Done(true));
            }
            let row = ImportedObject::from_bytes(&self.observed)?;
            let changed = LinkDelta {
                import_id: self.import_id,
                objects: -i128::from(self.left.is_none()),
                bytes: i128::from(self.left.unwrap_or_default()) - i128::from(row.size),
            };
            return Ok(Next::Call(changed.call()));
        }
        if result.value()?.as_deref() != Some(self.observed.as_slice()) {
            return Ok(Next::Done(true));
        }
        self.changing = true;
        let (space, key) = (IMPORTED_OBJECT_KEYSPACE, self.key.clone());
        let Some(size) = self.left else {
            return Ok(Next::Call(IoCall::Delete(vec![(space, key)])));
        };
        let row = ImportedObject::from_bytes(&self.observed)?;
        let row = ImportedObject { size, ..row }.to_bytes()?;
        Ok(Next::Call(IoCall::Write(vec![(space, key, row.into())])))
    }
}

impl DropRowOperation {
    fn new(file: &ReleaseFile, observed: Vec<u8>, counted: bool) -> Self {
        Self {
            import_id: file.import_id,
            key: file.row_key(),
            observed,
            counted,
            left: None,
            changing: false,
        }
    }
}

/// How a release ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Released {
    /// Something still reads the file, or the storage cannot delete one version: it stays.
    Kept,
    Deleted,
    Retry,
}

/// Stores the claim with `value` and its entry under the file's rule, which removes the rule's
/// claims with the rule, or drops both with `None`.
fn claim_call(claim: &Claim, value: Option<&[u8]>) -> IoCall {
    let change = claim_change(claim, value);
    match value {
        Some(_) => IoCall::Write(change.writes),
        None => IoCall::Delete(change.deletes),
    }
}

/// As [`claim_call`], but only while the claim row still holds `seen`; answers whether it did.
fn held_claim(claim: &Claim, seen: Option<Value>, value: Option<&[u8]>) -> IoCall {
    let held = vec![(DELETE_CLAIM_KEYSPACE, claim.key.clone(), seen)];
    let change = HeldChange {
        held,
        ..claim_change(claim, value)
    };
    change.into_call()
}

fn claim_change(claim: &Claim, value: Option<&[u8]>) -> HeldChange {
    let (row, index) = (claim.key.clone(), claim.index.clone());
    match value {
        Some(value) => HeldChange {
            writes: vec![
                (DELETE_CLAIM_KEYSPACE, row, value.to_vec().into()),
                (CLAIM_INDEX_KEYSPACE, index, Vec::new().into()),
            ],
            ..HeldChange::default()
        },
        None => HeldChange {
            deletes: vec![(DELETE_CLAIM_KEYSPACE, row), (CLAIM_INDEX_KEYSPACE, index)],
            ..HeldChange::default()
        },
    }
}

fn imported_row(value: &Option<Value>) -> Result<Option<ImportedObject>, MigrationError> {
    Ok(value
        .as_deref()
        .map(ImportedObject::from_bytes)
        .transpose()?)
}

/// Whether the reservation of a path is gone; without a sure answer the release comes again.
fn path_freed(event: Event) -> bool {
    matches!(event.into_blob(), Ok(BlobEvent::DeleteFinished))
}

fn same_path(left: &BackendLocation, right: &BackendLocation) -> bool {
    (&left.root, &left.storage_bucket, &left.backend_path)
        == (&right.root, &right.storage_bucket, &right.backend_path)
}

/// Whether two storage records name one file by the same path in a bucket of the same name. Their
/// addresses tell nothing, as a provider may have several.
fn same_file(
    left: (&GroupStorage, &BackendLocation),
    right: (&GroupStorage, &BackendLocation),
) -> bool {
    let place = |(record, location): (&GroupStorage, &BackendLocation)| {
        let names = |part: &str| -> Vec<String> {
            let names = part.split('/').filter(|name| !name.is_empty());
            names.map(str::to_string).collect()
        };
        let mut path = names(&format!(
            "{}/{}",
            location.storage_bucket, location.backend_path
        ));
        // On a storage without a bucket the first folder names it, and the root lies below it.
        let bucket = match record.splits() && !path.is_empty() {
            true => vec![path.remove(0)],
            false => names(record.container().unwrap_or_default()),
        };
        [bucket, names(&location.root), path].concat()
    };
    // An import root of the node may lie in another one, which only the node's settings tell.
    let folders = [left.0.kind, right.0.kind] == [GroupBackendKind::Fs; 2];
    let (left, right) = (place(left), place(right));
    left == right || (folders && (left.ends_with(&right) || right.ends_with(&left)))
}

fn version_read(location: &BackendLocation) -> IoCall {
    read_row(BACKEND_VERSION_KEYSPACE, version_key(location.ulid))
}

/// Whether a backend version row names other bytes than `version`.
fn other_version(value: Option<Value>, version: &str) -> Result<bool, MigrationError> {
    let found = value
        .map(|value| String::from_utf8(value.to_vec()))
        .transpose()
        .map_err(MigrationError::failed)?;
    Ok(found.is_some_and(|found| found != version))
}

fn iter_rows(event: Event) -> Result<PageRows, MigrationError> {
    match event {
        Event::Storage(StorageEvent::IterResult {
            values,
            next_start_after,
        }) => Ok((values, next_start_after)),
        other => Err(MigrationError::Failed(format!(
            "could not read rows: {}",
            other.label()
        ))),
    }
}

#[cfg(test)]
#[path = "release_tests.rs"]
mod tests;
