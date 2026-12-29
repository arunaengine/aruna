//! Runs the owner's explicit sync actions that may replace or remove local bytes.
//! Automatic sync never does this, and every action writes an audit row.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::SYNC_BASE_KEYSPACE;
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::rows::{outside_answer, outside_call, read_row};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::synced_folder::{
    ActionKind, ActionOutcome, ActionScope, EntryState, FolderMode, FolderState, SyncActionRecord,
    SyncBase, SyncedBytes, SyncedFolder, WriteGuard,
};
use aruna_core::task::TaskKey;
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use thiserror::Error;
use ulid::Ulid;

use crate::device::sync_status::ArmTimerOperation;

use super::download::{Blob, FetchError, FetchRemoteOperation};
use super::folders::FolderError;
use super::materialize::{
    MaterializeEntryOperation, MaterializeError, MaterializeInput, MaterializeOutcome,
};
use super::remove::RemoveEntryOperation;
use super::repository::{
    SyncUpload, UploadState, action_entry, base_entry, base_key, upload_entry,
};
use crate::device::sync::folder_scope;
use crate::device::sync::folders::reads::{list_entries, read_bound};
use crate::staging::offer::run::renew_version;
use crate::staging::offered_directory::OfferedDirectoryError;

/// The identity of the bytes the owner acted on. A replace applies to exactly
/// these bytes or to nothing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExpectedEntry {
    pub fingerprint: String,
    pub blake3: [u8; 32],
    pub remote_version: Option<Ulid>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApplyActionInput {
    pub folder_id: Ulid,
    pub kind: ActionKind,
    pub scope: ActionScope,
    pub expected: Option<ExpectedEntry>,
    pub actor: UserId,
}

#[derive(Debug, Error, PartialEq)]
pub enum ActionError {
    #[error("no such entry in this folder")]
    NotFound,
    #[error("replacing an entry needs the hashes the owner was shown")]
    ExpectedMissing,
    #[error("the remote version could not be read")]
    RemoteUnavailable,
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("the device store is unavailable")]
    Unavailable,
    #[error(transparent)]
    Folder(#[from] FolderError),
}

impl From<IoError> for ActionError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

/// Runs one owner action; the realm comes from this node's network identity.
pub fn apply_action(
    ids: Option<(NodeId, RealmId)>,
    input: ApplyActionInput,
) -> ApplyActionOperation {
    ApplyActionOperation {
        now_ms: 0,
        ids: IdMint::default(),
        node: ids,
        input,
        step: ActionStep::Folder,
        folder: None,
        cursor: None,
        pending: VecDeque::new(),
        applied: 0,
        stale: 0,
        record: None,
    }
}

/// Runs one owner action and answers the audit row it wrote.
#[derive(Debug, PartialEq)]
pub struct ApplyActionOperation {
    node: Option<(NodeId, RealmId)>,
    input: ApplyActionInput,
    step: ActionStep,
    folder: Option<SyncedFolder>,
    cursor: Option<Key>,
    pending: VecDeque<(String, SyncBase)>,
    applied: usize,
    stale: usize,
    record: Option<SyncActionRecord>,
    now_ms: u64,
    ids: IdMint,
}

/// What the pending call of an owner action answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ActionStep {
    Folder,
    Entry,
    Listing,
    Pending,
    Audit,
}

type ActionTurn = Result<Next<SyncActionRecord>, ActionError>;

impl Operation for ApplyActionOperation {
    type Output = SyncActionRecord;
    type Error = ActionError;

    /// The pass scope of the folder keeps every other writer of these rows out.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    /// The folder's pass scope, so no reconcile writes a base row this action replaces or drops.
    fn hold_scope(&self) -> Option<HoldScope> {
        Some(folder_scope(self.input.folder_id))
    }

    fn first(&mut self) -> ActionTurn {
        Ok(Next::Call(IoCall::child(read_bound(self.input.folder_id))))
    }

    fn next(&mut self, result: IoResult) -> ActionTurn {
        match self.step {
            ActionStep::Folder => self.bound(result.child::<SyncedFolder, FolderError>()??),
            ActionStep::Entry => {
                let record = result.child::<SyncActionRecord, ActionError>()??;
                Ok(Next::Done(record))
            }
            ActionStep::Listing => {
                let (entries, next) =
                    result.child::<(Vec<(String, SyncBase)>, Option<Key>), FolderError>()??;
                self.pending = (entries.into_iter())
                    .filter(|(_, base)| {
                        matches!(
                            base.entry,
                            EntryState::Conflict { .. } | EntryState::PendingReplace { .. }
                        )
                    })
                    .collect();
                self.cursor = next;
                self.next_pending()
            }
            ActionStep::Pending => {
                match result.child::<SyncActionRecord, ActionError>()? {
                    Ok(record) if record.outcome == ActionOutcome::Applied => self.applied += 1,
                    Ok(_) | Err(_) => self.stale += 1,
                }
                self.next_pending()
            }
            ActionStep::Audit => {
                row_written(result)?;
                let record = self.record.take().ok_or(IoError::Unfinished)?;
                Ok(Next::Done(record))
            }
        }
    }
}

impl ApplyActionOperation {
    /// A fresh action id and the time of this step.
    fn mint(&mut self) -> (Ulid, u64) {
        (self.ids.mint(self.now_ms), self.now_ms)
    }

    fn folder(&self) -> Result<SyncedFolder, IoError> {
        self.folder.clone().ok_or(IoError::Unfinished)
    }

    fn entry(&self, input: ApplyActionInput, relative: String) -> Result<IoCall, ActionError> {
        let entry = EntryActionOperation::new(self.node, self.folder()?, input, relative);
        Ok(IoCall::child(entry))
    }

    fn bound(&mut self, folder: SyncedFolder) -> ActionTurn {
        if folder.state == FolderState::Deleting {
            return Err(FolderError::NotFound.into());
        }
        self.folder = Some(folder);
        match self.input.scope.clone() {
            ActionScope::Entry { relative } => {
                self.step = ActionStep::Entry;
                Ok(Next::Call(self.entry(self.input.clone(), relative)?))
            }
            ActionScope::AllPending => self.list_page(),
        }
    }

    fn list_page(&mut self) -> ActionTurn {
        self.step = ActionStep::Listing;
        let list = list_entries(self.input.folder_id, None, self.cursor.take());
        Ok(Next::Call(IoCall::child(list)))
    }

    /// Takes the next pending entry; a removal is per entry, so only the entries that name a
    /// remote version to take are replaced in bulk.
    fn next_pending(&mut self) -> ActionTurn {
        while let Some((relative, base)) = self.pending.pop_front() {
            let Some(expected) = observed_expected(&base) else {
                self.stale += 1;
                continue;
            };
            let step = ApplyActionInput {
                scope: ActionScope::Entry {
                    relative: relative.clone(),
                },
                expected: Some(expected),
                ..self.input.clone()
            };
            self.step = ActionStep::Pending;
            return Ok(Next::Call(self.entry(step, relative)?));
        }
        match self.cursor {
            Some(_) => self.list_page(),
            None => self.audit(),
        }
    }

    fn audit(&mut self) -> ActionTurn {
        let minted = self.mint();
        let record = SyncActionRecord {
            entries: self.applied,
            outcome: match self.stale {
                0 => ActionOutcome::Applied,
                stale => ActionOutcome::Failed {
                    reason: format!("{stale} entries changed since the owner saw them"),
                },
            },
            ..record_for(&self.input, ActionScope::AllPending, minted)
        };
        let row = action_entry(&record).map_err(|_| ActionError::Unavailable)?;
        self.record = Some(record);
        self.step = ActionStep::Audit;
        Ok(Next::Call(write_call(vec![row])))
    }
}

/// Applies the owner's action to one entry.
#[derive(Debug, PartialEq)]
struct EntryActionOperation {
    node: Option<(NodeId, RealmId)>,
    folder: SyncedFolder,
    input: ApplyActionInput,
    relative: String,
    step: EntryStep,
    base: Option<SyncBase>,
    version: Option<Ulid>,
    record: Option<SyncActionRecord>,
    now_ms: u64,
    ids: IdMint,
}

/// What the pending call of an action on one entry answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EntryStep {
    Base,
    Fetch,
    Write,
    Renewed,
    Kept,
    Armed,
    Settled,
    Removed,
}

type EntryTurn = Result<Next<SyncActionRecord>, ActionError>;

impl Operation for EntryActionOperation {
    type Output = SyncActionRecord;
    type Error = ActionError;

    /// It runs under the pass scope of the folder, which keeps other writers out.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> EntryTurn {
        let key = base_key(self.folder.folder_id, &self.relative);
        Ok(Next::Call(outside_call(read_row(SYNC_BASE_KEYSPACE, key))))
    }

    fn next(&mut self, result: IoResult) -> EntryTurn {
        match self.step {
            EntryStep::Base => {
                let row = outside_answer(result)
                    .and_then(IoResult::value)
                    .map_err(|_| ActionError::Unavailable)?;
                let base = row.and_then(|bytes| SyncBase::from_bytes(&bytes).ok());
                self.decide(base.ok_or(ActionError::NotFound)?)
            }
            EntryStep::Fetch => {
                let fetched = result.child::<Blob, FetchError>()?;
                self.write(fetched.map_err(|_| ActionError::RemoteUnavailable)?)
            }
            // Anything but the guarded write keeps the file and is audited as stale or failed.
            EntryStep::Write => {
                let outcome = result.child::<MaterializeOutcome, MaterializeError>()?;
                let outcome = outcome.map_err(|_| ActionError::Unavailable)?;
                let record = self.take_record()?;
                Ok(Next::Done(SyncActionRecord {
                    outcome: match outcome {
                        MaterializeOutcome::Written | MaterializeOutcome::Copied { .. } => {
                            ActionOutcome::Applied
                        }
                        MaterializeOutcome::Refused { .. } => ActionOutcome::Stale,
                        MaterializeOutcome::Failed { message } => {
                            ActionOutcome::Failed { reason: message }
                        }
                    },
                    ..record
                }))
            }
            EntryStep::Renewed => {
                let version = result.child::<Ulid, OfferedDirectoryError>()?;
                let version = version.map_err(|_| ActionError::Unavailable)?;
                let mut base = self.base.take().ok_or(IoError::Unfinished)?;
                if let Some(local) = base.local.as_mut() {
                    local.version_id = Some(version);
                }
                self.publish(&base)
            }
            EntryStep::Kept => {
                row_written(result)?;
                self.step = EntryStep::Armed;
                let arm = ArmTimerOperation::new(TaskKey::DrainUploadOutbox);
                Ok(Next::Call(IoCall::child(arm)))
            }
            EntryStep::Armed => {
                result.child::<(), IoError>()?.ok();
                Ok(Next::Done(self.take_record()?))
            }
            EntryStep::Settled => {
                row_written(result)?;
                Ok(Next::Done(self.take_record()?))
            }
            EntryStep::Removed => {
                let removed = result.child::<SyncActionRecord, ActionError>()?;
                Ok(Next::Done(removed.map_err(|_| ActionError::Unavailable)?))
            }
        }
    }
}

impl EntryActionOperation {
    /// A fresh action id and the time of this step.
    fn mint(&mut self) -> (Ulid, u64) {
        (self.ids.mint(self.now_ms), self.now_ms)
    }

    fn new(
        node: Option<(NodeId, RealmId)>,
        folder: SyncedFolder,
        input: ApplyActionInput,
        relative: String,
    ) -> Self {
        Self {
            now_ms: 0,
            ids: IdMint::default(),
            node,
            folder,
            input,
            relative,
            step: EntryStep::Base,
            base: None,
            version: None,
            record: None,
        }
    }

    fn take_record(&mut self) -> Result<SyncActionRecord, IoError> {
        self.record.take().ok_or(IoError::Unfinished)
    }

    fn decide(&mut self, base: SyncBase) -> EntryTurn {
        let scope = ActionScope::Entry {
            relative: self.relative.clone(),
        };
        let minted = self.mint();
        self.record = Some(record_for(&self.input, scope, minted));
        match self.input.kind {
            ActionKind::Replace => self.replace(base),
            ActionKind::KeepLocal => self.keep_local(base),
            ActionKind::RemoveLocal => self.remove_local(&base),
            // Without the hashes only a failure is accepted, never a newer decision.
            ActionKind::Resolve
                if self.input.expected.is_none()
                    && !matches!(base.entry, EntryState::Error { .. }) =>
            {
                self.refuse()
            }
            ActionKind::Resolve => self.settle(&base),
        }
    }

    /// Asks for the remote version the owner chose to replace the local bytes with.
    fn replace(&mut self, base: SyncBase) -> EntryTurn {
        let expected = (self.input.expected.as_ref()).ok_or(ActionError::ExpectedMissing)?;
        let named = (expected.remote_version).or_else(|| pending_version(&base.entry));
        // The conflict is settled, or the owner kept their bytes, which may not be published yet.
        let Some(version) = named else {
            return self.refuse();
        };
        let (_, realm_id) = self.node.ok_or(ActionError::RemoteUnavailable)?;
        let fetch = FetchRemoteOperation::new(realm_id, &self.folder, &self.relative, version);
        self.base = Some(base);
        self.version = Some(version);
        self.step = EntryStep::Fetch;
        Ok(Next::Call(IoCall::child(fetch)))
    }

    /// Audits an action that found nothing left to do for the owner.
    fn refuse(&mut self) -> EntryTurn {
        let record = SyncActionRecord {
            outcome: ActionOutcome::Stale,
            ..self.take_record()?
        };
        let row = action_entry(&record).map_err(|_| ActionError::Unavailable)?;
        self.record = Some(record);
        self.step = EntryStep::Settled;
        Ok(Next::Call(write_call(vec![row])))
    }

    /// Writes the fetched bytes under a guard built from the hashes the owner was shown.
    fn write(&mut self, blob: Blob) -> EntryTurn {
        let expected = (self.input.expected.as_ref()).ok_or(ActionError::ExpectedMissing)?;
        let base = self.base.take().ok_or(IoError::Unfinished)?;
        let write = MaterializeEntryOperation::new(MaterializeInput {
            folder: self.folder.clone(),
            relative: self.relative.clone(),
            remote_version: self.version.ok_or(IoError::Unfinished)?,
            guard: WriteGuard::MatchesBase {
                fingerprint: expected.fingerprint.clone(),
                blake3: expected.blake3,
            },
            conflicted: false,
            local_fingerprint: Some(expected.fingerprint.clone()),
            local: base.local,
            remote: base.remote,
            synced: base.synced,
            audit: self.record.clone(),
            upload: None,
            blob,
        });
        self.step = EntryStep::Write;
        Ok(Next::Call(IoCall::child(write)))
    }

    /// Keeps the local bytes and publishes them: the automatic sync never makes an
    /// unknown-base copy the realm head, so this turns the file into the next realm version.
    fn keep_local(&mut self, base: SyncBase) -> EntryTurn {
        // Kept or published already: the queued upload names what the owner saw then.
        let waits = base.pending_at.is_some() || base.synced.is_some();
        if base.entry == EntryState::LocalChanged && !waits {
            return self.refuse();
        }
        // The owner decides about the version that the entry shows. In a two-way folder theirs
        // replaces it, so they have to name it.
        let shown = (self.input.expected.as_ref()).and_then(|expected| expected.remote_version);
        let waiting = pending_version(&base.entry);
        let replaces = self.folder.mode == FolderMode::TwoWay
            && !matches!(base.entry, EntryState::RemoteDeleted { .. });
        if waiting.is_some() && shown != waiting && (shown.is_some() || replaces) {
            return self.refuse();
        }
        // A download-only folder keeps the owner's bytes without publishing them.
        let publishes = self.folder.mode != FolderMode::DownloadOnly && base.local.is_some();
        let Some(node) = self.node.filter(|_| publishes) else {
            return self.publish(&base);
        };
        // The realm answers a version it took before with the old receipt, so the same bytes go
        // out as a new one.
        self.base = Some(base);
        self.step = EntryStep::Renewed;
        let owner = (self.folder.group_id, self.folder.created_by);
        let renew = renew_version(&self.folder.local_bucket, owner, node, &self.relative);
        Ok(Next::Call(renew))
    }

    fn publish(&mut self, base: &SyncBase) -> EntryTurn {
        // The file goes out only while nothing newer is there than the owner saw. After a deletion
        // the base goes too, so that another person's new file never replaces the kept one.
        let deleted = matches!(base.entry, EntryState::RemoteDeleted { .. });
        let head = (base.pending_at.as_ref()).and_then(|mark| mark.remote_version);
        let synced = (base.synced.as_ref()).map(|synced| synced.remote_version_id);
        let guard = head
            .or(deleted.then(Ulid::nil))
            .or(synced)
            .filter(|_| self.folder.mode == FolderMode::TwoWay);
        let cleared = SyncBase {
            entry: EntryState::LocalChanged,
            pending_at: None,
            synced: self.seen(base).filter(|_| !deleted),
            ..base.clone()
        };
        let mut rows = self.cleared_rows(&cleared)?;
        if self.folder.mode != FolderMode::DownloadOnly
            && let Some(mut upload) =
                queued_upload(self.folder.folder_id, &self.relative, base, self.now_ms)
        {
            upload.remote_version = guard;
            rows.push(upload_entry(&upload).map_err(|_| ActionError::Unavailable)?);
        }
        self.step = EntryStep::Kept;
        Ok(Next::Call(write_call(rows)))
    }

    /// Accepts the current state: the entry stops being reported and the automatic sync
    /// decides it again on the next pass.
    fn settle(&mut self, base: &SyncBase) -> EntryTurn {
        let synced = self.seen(base);
        let entry = match (&base.entry, &synced) {
            // Answered before: the same request came again.
            (EntryState::LocalChanged | EntryState::LocalNew, _) => base.entry.clone(),
            _ if synced == base.synced => EntryState::InSync,
            (_, Some(_)) => EntryState::LocalChanged,
            (_, None) => EntryState::LocalNew,
        };
        let cleared = SyncBase {
            entry,
            pending_at: None,
            synced,
            ..base.clone()
        };
        let rows = self.cleared_rows(&cleared)?;
        self.step = EntryStep::Settled;
        Ok(Next::Call(write_call(rows)))
    }

    /// The base after an answer. A folder that only downloads publishes nothing, so the answered
    /// version counts as seen there, with bytes that no file has: only another one asks again.
    fn seen(&self, base: &SyncBase) -> Option<SyncedBytes> {
        match base.entry {
            _ if self.folder.mode != FolderMode::DownloadOnly => base.synced.clone(),
            EntryState::Conflict { remote_version, .. }
            | EntryState::PendingReplace { remote_version, .. } => Some(SyncedBytes {
                fingerprint: String::new(),
                blake3: [0; 32],
                size: 0,
                remote_version_id: remote_version,
            }),
            EntryState::RemoteDeleted { .. } => None,
            _ => base.synced.clone(),
        }
    }

    fn cleared_rows(
        &self,
        cleared: &SyncBase,
    ) -> Result<Vec<(&'static str, Key, aruna_core::types::Value)>, ActionError> {
        let record = self.record.as_ref().ok_or(IoError::Unfinished)?;
        let unavailable = |_| ActionError::Unavailable;
        Ok(vec![
            base_entry(self.folder.folder_id, &self.relative, cleared).map_err(unavailable)?,
            action_entry(record).map_err(unavailable)?,
        ])
    }

    /// Moves the file the owner named into the folder's trash, under a guard built from the
    /// bytes they were shown when they gave one.
    fn remove_local(&mut self, base: &SyncBase) -> EntryTurn {
        let expected = (self.input.expected.clone())
            .or_else(|| observed_expected(base))
            .ok_or(ActionError::ExpectedMissing)?;
        let guard = WriteGuard::MatchesBase {
            fingerprint: expected.fingerprint,
            blake3: expected.blake3,
        };
        let record = self.take_record()?;
        let remove =
            RemoveEntryOperation::new(self.folder.clone(), self.relative.clone(), guard, record);
        self.step = EntryStep::Removed;
        Ok(Next::Call(IoCall::child(remove)))
    }
}

/// The audit record of one action, with the id and time the run gives it.
fn record_for(
    input: &ApplyActionInput,
    scope: ActionScope,
    (action_id, at_ms): (Ulid, u64),
) -> SyncActionRecord {
    SyncActionRecord {
        action_id,
        folder_id: input.folder_id,
        kind: input.kind,
        scope,
        actor: input.actor,
        at_ms,
        before: input.expected.as_ref().map(|expected| expected.blake3),
        after: None,
        outcome: ActionOutcome::Applied,
        trashed_to: None,
        entries: 1,
    }
}

/// `rows` as a call whose failure reaches the action as an answer.
fn write_call(rows: Vec<(&'static str, Key, aruna_core::types::Value)>) -> IoCall {
    outside_call(IoCall::Write(rows))
}

fn row_written(result: IoResult) -> Result<(), ActionError> {
    (outside_answer(result).and_then(IoResult::done)).map_err(|_| ActionError::Unavailable)
}

/// The bytes the last observation saw, which a bulk replace is guarded by. An
/// entry whose file changed since then is refused rather than overwritten.
fn observed_expected(base: &SyncBase) -> Option<ExpectedEntry> {
    let local = base.local.as_ref()?;
    Some(ExpectedEntry {
        fingerprint: local.fingerprint.clone()?,
        blake3: local.blake3?,
        remote_version: pending_version(&base.entry),
    })
}

/// The remote version a pending entry was reported against.
pub fn pending_version(entry: &EntryState) -> Option<Ulid> {
    match entry {
        EntryState::Conflict { remote_version, .. }
        | EntryState::PendingReplace { remote_version, .. }
        | EntryState::RemoteDeleted { remote_version } => Some(*remote_version),
        _ => None,
    }
}

/// The outbox row that publishes the bytes the last observation saw. An entry
/// whose local side was never observed has nothing to publish yet.
fn queued_upload(folder_id: Ulid, relative: &str, base: &SyncBase, now: u64) -> Option<SyncUpload> {
    let local = base.local.as_ref()?;
    Some(SyncUpload {
        folder_id,
        relative: relative.to_string(),
        deleted: false,
        fingerprint: local.fingerprint.clone()?,
        blake3: local.blake3,
        size: local.size,
        local_version: local.version_id.or(base.local_version_id),
        remote_version: None,
        queued_at_ms: now,
        state: UploadState::Pending {
            due_at_ms: now,
            attempts: 0,
            last_error: None,
        },
    })
}

#[cfg(test)]
#[path = "actions_tests.rs"]
mod operation_tests;

#[cfg(test)]
mod pure_tests {
    use super::queued_upload;
    use aruna_core::structs::synced_folder::{EntrySide, EntryState, SyncBase};
    use ulid::Ulid;

    fn base(local: Option<EntrySide>) -> SyncBase {
        SyncBase {
            synced: None,
            local_version_id: Some(Ulid::from_bytes([2u8; 16])),
            synced_at_ms: 1,
            entry: EntryState::LocalChanged,
            pending_at: None,
            local,
            remote: None,
        }
    }

    #[test]
    fn publishes_observed_bytes() {
        // Keeping the local copy is what publishes an unknown-base conflict, so
        // it must queue exactly the bytes the owner was shown.
        let local = EntrySide {
            size: 4,
            modified_at_ms: None,
            fingerprint: Some("4-1".to_string()),
            blake3: Some([7u8; 32]),
            version_id: Some(Ulid::from_bytes([3u8; 16])),
        };
        let folder_id = Ulid::from_bytes([1u8; 16]);
        let upload = queued_upload(folder_id, "note.txt", &base(Some(local)), 7).expect("a row");
        assert_eq!(upload.fingerprint, "4-1");
        assert_eq!(upload.blake3, Some([7u8; 32]));
        assert_eq!(upload.local_version, Some(Ulid::from_bytes([3u8; 16])));
        assert!(!upload.deleted);
        assert!(queued_upload(folder_id, "note.txt", &base(None), 7).is_none());
    }
}
