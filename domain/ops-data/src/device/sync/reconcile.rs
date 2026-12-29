//! Decides one page of a synced folder without any network, writing only device-local rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, LocalFileEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, LocalFileEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{SYNC_BASE_KEYSPACE, SYNC_UPLOAD_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::offered_directory::fingerprint_complete;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::synced_folder::{
    EntrySide, EntryState, FolderMode, Observed, PendingMark, RemoteHead, SyncAction, SyncBase,
    SyncedBytes, SyncedFolder, WriteGuard, decide, scannable,
};
use aruna_core::types::{Key, Value};
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use super::RECONCILE_IDLE_AFTER;
use super::repository::{
    MAX_HASH_BATCH, SyncUpload, UploadState, base_entry, base_key, upload_entry,
};
use crate::staging::offer::run::renew_version;
use crate::staging::offered_directory::OfferedDirectoryError;

/// How long a file must have been still before its stat may stand in for its
/// bytes. Below it a rewrite can share the timestamps of the observation that
/// preceded it, whatever resolution the filesystem keeps.
const SETTLE_WINDOW_MS: u64 = 2_000;

type ReconcileNext = Result<Next<ReconcilePlan>, ReconcileError>;

/// One remote version the plan asks the driver to fetch and write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Download {
    pub relative: String,
    pub remote_version: Ulid,
    pub guard: WriteGuard,
    /// The bytes land beside the file instead of replacing it, and the local
    /// version is published as its own realm version.
    pub conflicted: bool,
    /// The local side as this pass observed it, strong hash included, so the
    /// written row keeps the bytes an explicit action has to echo back.
    pub local: Option<EntrySide>,
    /// The listed realm side, so that an entry that waits shows the version it waits on.
    pub remote: Option<EntrySide>,
    /// The synced bytes the entry already had, carried so a refused write
    /// cannot lose them.
    pub synced: Option<SyncedBytes>,
    /// The outbox row of the local version. Its upload covers the remote one, so the row is
    /// written only with the conflicted copy.
    pub upload: Option<(&'static str, Key, Value)>,
}

/// What one reconciled page decided.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconcilePlan {
    pub downloads: Vec<Download>,
    /// Rows this pass newly queued for upload. A row that was already queued is
    /// not counted, so a waiting backoff never keeps the timer hot.
    pub uploads: usize,
    /// The outbox must be woken: a refused upload was queued for a later try, or a waiting one
    /// became due, for example while its folder was paused.
    pub postponed: bool,
    pub pending: usize,
    /// The realm listing was cut short; the next pass resumes where it stopped.
    pub truncated: bool,
}

impl ReconcilePlan {
    pub fn absorb(&mut self, other: ReconcilePlan) {
        self.downloads.extend(other.downloads);
        self.uploads += other.uploads;
        self.postponed |= other.postponed;
        self.pending += other.pending;
        self.truncated |= other.truncated;
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconcileInput {
    pub folder: SyncedFolder,
    pub local: BTreeMap<String, Observed>,
    pub remote: BTreeMap<String, RemoteHead>,
    /// Synced paths a complete walk no longer saw; each is decided as a local removal.
    pub removed: BTreeSet<String>,
    pub now_ms: u64,
}

#[derive(Debug, Error, PartialEq)]
pub enum ReconcileError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("unexpected answer to a file hash: {0}")]
    UnexpectedEvent(&'static str),
}

impl From<IoError> for ReconcileError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

#[derive(Debug, PartialEq)]
pub struct ReconcileFolderOperation {
    input: ReconcileInput,
    state: ReconcileState,
    /// Every path this page decides, in key order.
    paths: Vec<String>,
    bases: Vec<Option<SyncBase>>,
    /// Rows already waiting in the outbox, so a pass never re-queues an entry
    /// whose backoff has not elapsed.
    queued: Vec<Option<SyncUpload>>,
    /// Indices of `paths` whose strong hash the decision still needs.
    hashing: Vec<usize>,
    /// Indices this pass could not hash within its batch. They are left for the
    /// next pass rather than decided on bytes nobody read.
    deferred: BTreeSet<usize>,
    /// Whether this folder's filesystem timestamps below the second. Without
    /// that, a rewrite can land inside one timestamp and no stat can tell.
    fine_timestamps: bool,
    /// This node, which gives a file a new version.
    node: Option<(NodeId, RealmId)>,
    writes: Vec<(&'static str, Key, Value)>,
    deletes: Vec<(&'static str, Key)>,
    plan: ReconcilePlan,
}

/// What the pending call of a page answers.
#[derive(Clone, Copy, Debug, PartialEq)]
enum ReconcileState {
    ReadBases,
    HashEntry { index: usize },
    Renew { index: usize },
    CommitRows,
}

impl Operation for ReconcileFolderOperation {
    type Output = ReconcilePlan;
    type Error = ReconcileError;

    fn first(&mut self) -> ReconcileNext {
        let mut paths: Vec<String> = self
            .input
            .local
            .keys()
            .chain(self.input.remote.keys())
            .chain(self.input.removed.iter())
            .cloned()
            .collect();
        paths.sort();
        paths.dedup();
        if paths.is_empty() {
            return Ok(Next::Done(ReconcilePlan::default()));
        }
        let folder_id = self.input.folder.folder_id;
        // Both rows of every path in one read: the base decides, and the outbox
        // row says whether an upload is already owed.
        let reads = paths
            .iter()
            .map(|relative| (SYNC_BASE_KEYSPACE, base_key(folder_id, relative)))
            .chain(
                paths
                    .iter()
                    .map(|relative| (SYNC_UPLOAD_KEYSPACE, base_key(folder_id, relative))),
            )
            .collect();
        self.paths = paths;
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> ReconcileNext {
        match self.state {
            ReconcileState::ReadBases => self.read_bases(result.values()?),
            ReconcileState::HashEntry { index } => self.hashed(index, result.event()?),
            ReconcileState::Renew { index } => {
                match result.child::<Ulid, OfferedDirectoryError>()? {
                    Ok(version) => {
                        let local = self.input.local.get_mut(&self.paths[index]);
                        local
                            .into_iter()
                            .for_each(|local| local.version_id = Some(version));
                    }
                    // The next pass tries again; until then nothing is decided for the file.
                    Err(error) => {
                        warn!(%error, "Could not give a changed file a new version");
                        self.deferred.insert(index);
                    }
                }
                self.renew_next(index + 1)
            }
            ReconcileState::CommitRows => {
                result.child::<(), ReconcileError>()??;
                Ok(Next::Done(std::mem::take(&mut self.plan)))
            }
        }
    }
}

impl ReconcileFolderOperation {
    pub fn new(input: ReconcileInput) -> Self {
        Self {
            fine_timestamps: input.local.values().any(fine_stat),
            node: None,
            input,
            state: ReconcileState::ReadBases,
            paths: Vec::new(),
            bases: Vec::new(),
            queued: Vec::new(),
            hashing: Vec::new(),
            deferred: BTreeSet::new(),
            writes: Vec::new(),
            deletes: Vec::new(),
            plan: ReconcilePlan::default(),
        }
    }

    pub fn on_node(mut self, node: Option<(NodeId, RealmId)>) -> Self {
        self.node = node;
        self
    }

    /// Whether the bytes of a file changed while its size and times stayed, as on a disk with
    /// coarse times.
    fn hidden_change(&self, index: usize) -> bool {
        let base = self.bases.get(index).and_then(Option::as_ref);
        let synced = base.and_then(|base| base.synced.as_ref());
        let local = self.input.local.get(&self.paths[index]);
        synced.zip(local).is_some_and(|(synced, local)| {
            synced.fingerprint == local.fingerprint
                && local.blake3.is_some_and(|blake3| blake3 != synced.blake3)
        })
    }

    /// Whether a file has other bytes than when it was last decided. Without a note of those
    /// only a hidden change tells.
    fn unseen_change(&self, index: usize) -> bool {
        let base = self.bases.get(index).and_then(Option::as_ref);
        let noted = base.and_then(|base| base.local.as_ref()?.blake3);
        let local = self.input.local.get(&self.paths[index]);
        match (noted, local.and_then(|local| local.blake3)) {
            (Some(noted), Some(local)) => noted != local,
            _ => self.hidden_change(index),
        }
    }

    /// Whether the version of a file was published with other bytes than it has now: the realm
    /// would answer it with the receipt of those. A version that was made for these bytes stands in
    /// the waiting upload or in the base.
    fn stale_version(&self, index: usize) -> bool {
        let Some(local) = self.input.local.get(&self.paths[index]) else {
            return false;
        };
        let made = |blake3, version| blake3 == local.blake3 && version == local.version_id;
        let queued = self.queued.get(index).and_then(Option::as_ref);
        // The realm may have taken an unanswered upload with the bytes that it was queued for.
        let sent = queued.is_some_and(|queued| {
            queued.local_version.is_some()
                && queued.local_version == local.version_id
                && (queued.blake3.zip(local.blake3)).is_some_and(|(sent, now)| sent != now)
        });
        let base = self.bases.get(index).and_then(Option::as_ref);
        let noted = base.and_then(|base| base.local.as_ref());
        let made = queued.is_some_and(|queued| made(queued.blake3, queued.local_version))
            || noted.is_some_and(|noted| made(noted.blake3, noted.version_id));
        self.input.folder.mode != FolderMode::DownloadOnly
            && (sent || self.hidden_change(index) && !made)
    }

    /// Gives the next file with a stale version a new one, then goes on to the decisions.
    fn renew_next(&mut self, from: usize) -> ReconcileNext {
        let stale = (from..self.paths.len()).find(|index| self.stale_version(*index));
        let (Some(index), Some(node)) = (stale, self.node) else {
            return self.settle();
        };
        self.state = ReconcileState::Renew { index };
        let folder = &self.input.folder;
        let owner = (folder.group_id, folder.created_by);
        let renew = renew_version(&folder.local_bucket, owner, node, &self.paths[index]);
        Ok(Next::Call(renew))
    }

    /// Asks for the next strong hash, or moves on to the decisions when the batch is done.
    fn next_hash(&mut self, index: usize) -> ReconcileNext {
        let Some(position) = self.hashing.get(index) else {
            return self.renew_next(0);
        };
        let relative = self.paths[*position].clone();
        self.state = ReconcileState::HashEntry { index };
        let hash = LocalFileEffect::Hash {
            root: self.input.folder.root.clone(),
            relative,
        };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::LocalFile(
            hash,
        )))))
    }

    /// Turns every decision of the page into rows and downloads.
    fn settle(&mut self) -> ReconcileNext {
        let policy = self.input.folder.policy();
        let paths = self.paths.clone();
        for (index, relative) in paths.iter().enumerate() {
            let base = self.bases.get(index).cloned().flatten();
            let remote = self.input.remote.get(relative).cloned();
            let mut local = self.input.local.get(relative).cloned();
            // A settled observation carries the base's strong hash; anything
            // else was read instead, so its own hash is already in place.
            if let Some(local) = local.as_mut()
                && self.reuses_hash(index, local)
                && let Some(synced) = base.as_ref().and_then(|base| base.synced.as_ref())
            {
                local.blake3 = Some(synced.blake3);
            }
            // A local deletion held while it did not propagate is decided again once it does.
            let reopened = policy.propagate_deletes
                && base
                    .as_ref()
                    .is_some_and(|base| base.entry == EntryState::LocalDeleted);
            // So is a file whose bytes changed behind the same size and times.
            if !reopened
                && !self.unseen_change(index)
                && base
                    .as_ref()
                    .is_some_and(|base| base.holds_pending(local.as_ref(), remote.as_ref()))
            {
                self.plan.pending += 1;
                // A row of an earlier release may not show the version that waits.
                let head = remote.as_ref().filter(|head| !head.deleted);
                let shown = head.map(EntrySide::from_remote);
                if let Some(waiting) = base.filter(|base| shown.is_some() && base.remote != shown) {
                    let row = SyncBase {
                        remote: shown,
                        ..waiting
                    };
                    let folder_id = self.input.folder.folder_id;
                    self.writes.push(base_entry(folder_id, relative, &row)?);
                }
                continue;
            }
            if self.awaits_upload(index, local.as_ref(), base.as_ref())
                || self.deferred.contains(&index)
            {
                continue;
            }
            let action = match remote.as_ref() {
                // Such a file would never be found on the disk again, which reads as a deletion.
                Some(head) if !head.deleted && !scannable(relative) => {
                    let reason = "a folder cannot hold a file of this name".to_string();
                    SyncAction::Report(EntryState::Error { reason })
                }
                remote => match decide(policy, local.as_ref(), base.as_ref(), remote) {
                    SyncAction::ConflictCopy { .. }
                        if self.refused_answer(index, local.as_ref(), remote) =>
                    {
                        SyncAction::Upload { deleted: false }
                    }
                    action => action,
                },
            };
            if self.awaits_answer(index, &action) {
                continue;
            }
            self.record(
                index,
                relative,
                action,
                local.as_ref(),
                base,
                remote.as_ref(),
            )?;
        }
        if self.writes.is_empty() && self.deletes.is_empty() {
            return Ok(Next::Done(std::mem::take(&mut self.plan)));
        }
        self.state = ReconcileState::CommitRows;
        // The rows commit on their own: the reads and hashes before them hold no transaction.
        Ok(Next::Call(IoCall::child(CommitRowsOperation {
            writes: std::mem::take(&mut self.writes),
            deletes: Some(std::mem::take(&mut self.deletes)),
        })))
    }

    fn read_bases(&mut self, values: Vec<Option<Value>>) -> ReconcileNext {
        let (bases, queued) = values.split_at(self.paths.len().min(values.len()));
        self.bases = (bases.iter())
            .map(|value| {
                value
                    .as_ref()
                    .and_then(|bytes| SyncBase::from_bytes(bytes.as_ref()).ok())
            })
            .collect();
        self.queued = (queued.iter())
            .map(|value| {
                value
                    .as_ref()
                    .and_then(|bytes| SyncUpload::from_bytes(bytes.as_ref()).ok())
            })
            .collect();
        let now_ms = self.input.now_ms;
        self.plan.postponed |= self.queued.iter().flatten().any(|row| row.is_due(now_ms));
        let eligible = self.hash_batch();
        // A page that cannot hash every moved file decides only what it read:
        // the rest waits for the next pass, which is asked for promptly.
        self.plan.truncated |= eligible.len() > MAX_HASH_BATCH;
        self.deferred = eligible.iter().copied().skip(MAX_HASH_BATCH).collect();
        self.hashing = eligible.into_iter().take(MAX_HASH_BATCH).collect();
        self.next_hash(0)
    }

    fn hashed(&mut self, index: usize, event: Event) -> ReconcileNext {
        let Some(position) = self.hashing.get(index).copied() else {
            return self.settle();
        };
        let Event::LocalFile(event) = event else {
            return Err(ReconcileError::UnexpectedEvent(event.label()));
        };
        // A refusal or an error simply leaves the strong hash unknown,
        // which every later decision already treats as changed bytes.
        if let LocalFileEvent::Hashed {
            fingerprint,
            blake3,
            size,
        } = event
            && let Some(local) = self.input.local.get_mut(&self.paths[position])
            && local.fingerprint == fingerprint
        {
            local.blake3 = Some(blake3);
            local.size = size;
        }
        self.next_hash(index + 1)
    }

    /// One decision, as the rows and downloads it implies.
    fn record(
        &mut self,
        index: usize,
        relative: &str,
        action: SyncAction,
        local: Option<&Observed>,
        base: Option<SyncBase>,
        remote: Option<&RemoteHead>,
    ) -> Result<(), ReconcileError> {
        let folder_id = self.input.folder.folder_id;
        match action {
            SyncAction::Nothing => {
                // Neither side holds the entry, so there is nothing to record:
                // a delete marker must not churn a row into existence.
                if local.is_none() && base.is_none() {
                    return Ok(());
                }
                let current = base.unwrap_or_else(|| unsynced(local, self.input.now_ms));
                let next = SyncBase {
                    entry: self.kept_state(local, &current),
                    local: local.map(EntrySide::from_local),
                    remote: remote.map(EntrySide::from_remote),
                    ..settled(current.clone())
                };
                // An entry that already reads this way must not be rewritten on
                // every pass: a large folder would rewrite its whole base table.
                if next != current {
                    self.push_base(relative, next, local, remote)?;
                }
            }
            SyncAction::AdoptBase => {
                let (Some(local), Some(remote)) = (local, remote) else {
                    return Ok(());
                };
                self.push_base(
                    relative,
                    adopted(local, remote, self.input.now_ms),
                    Some(local),
                    Some(remote),
                )?;
            }
            SyncAction::Upload { deleted } => {
                let due = self.push_upload(index, relative, deleted, local, base.as_ref())?;
                self.plan.uploads += usize::from(due == Some(true));
                let entry = upload_entry_state(deleted, base.is_some());
                let base = base.unwrap_or_else(|| unsynced(local, self.input.now_ms));
                let base = SyncBase {
                    entry,
                    pending_at: None,
                    ..base
                };
                self.push_base(relative, base, local, remote)?;
            }
            SyncAction::Materialize {
                remote_version,
                guard,
            } => {
                let entry = match base.is_some() {
                    true => EntryState::RemoteChanged,
                    false => EntryState::RemoteNew,
                };
                self.push_download(
                    relative,
                    Planned {
                        remote_version,
                        guard,
                        conflicted: false,
                        entry,
                    },
                    base,
                    local,
                    remote,
                )?;
            }
            SyncAction::ConflictCopy {
                remote_version,
                upload,
            } => {
                self.push_download(
                    relative,
                    Planned {
                        remote_version,
                        guard: WriteGuard::MustNotExist,
                        conflicted: true,
                        entry: EntryState::RemoteChanged,
                    },
                    base.clone(),
                    local,
                    remote,
                )?;
                if upload
                    && self
                        .push_upload(index, relative, false, local, base.as_ref())?
                        .is_some()
                    && let Some(download) = self.plan.downloads.last_mut()
                {
                    download.upload = self.writes.pop();
                }
            }
            SyncAction::Report(entry) => {
                let mark = PendingMark {
                    fingerprint: local.map(|local| local.fingerprint.clone()),
                    remote_version: remote.map(|remote| remote.version_id),
                };
                let base = base.unwrap_or_else(|| unsynced(local, self.input.now_ms));
                self.plan.pending += usize::from(entry.is_pending());
                self.push_base(
                    relative,
                    SyncBase {
                        entry,
                        pending_at: Some(mark),
                        ..base
                    },
                    local,
                    remote,
                )?;
            }
            SyncAction::Forget => self
                .deletes
                .push((SYNC_BASE_KEYSPACE, base_key(folder_id, relative))),
        }
        Ok(())
    }

    /// What an entry reads as that nothing is done for. A folder that only downloads keeps an edited
    /// or a new file to itself, so that one is not in sync with the realm.
    fn kept_state(&self, local: Option<&Observed>, base: &SyncBase) -> EntryState {
        let downloads = self.input.folder.mode == FolderMode::DownloadOnly;
        match (local.filter(|_| downloads), &base.synced) {
            (Some(_), None) => EntryState::LocalNew,
            (Some(local), Some(synced)) if !synced.matches(local) => EntryState::LocalChanged,
            _ => EntryState::InSync,
        }
    }

    fn push_base(
        &mut self,
        relative: &str,
        base: SyncBase,
        local: Option<&Observed>,
        remote: Option<&RemoteHead>,
    ) -> Result<(), ReconcileError> {
        let base = SyncBase {
            local: local.map(EntrySide::from_local),
            remote: remote.map(EntrySide::from_remote),
            ..base
        };
        self.writes
            .push(base_entry(self.input.folder.folder_id, relative, &base)?);
        Ok(())
    }

    /// Records one planned download and the row that reports it as in flight.
    /// The row never adopts the remote version: a download that never lands
    /// must be retried, not mistaken for a synced state.
    fn push_download(
        &mut self,
        relative: &str,
        planned: Planned,
        base: Option<SyncBase>,
        local: Option<&Observed>,
        remote: Option<&RemoteHead>,
    ) -> Result<(), ReconcileError> {
        let base = base.unwrap_or_else(|| unsynced(local, self.input.now_ms));
        self.plan.downloads.push(Download {
            relative: relative.to_string(),
            remote_version: planned.remote_version,
            guard: planned.guard,
            conflicted: planned.conflicted,
            local: local.map(EntrySide::from_local),
            remote: remote.map(EntrySide::from_remote),
            synced: base.synced.clone(),
            upload: None,
        });
        self.push_base(
            relative,
            // A transfer that fails is planned again, so the entry no longer waits for its owner.
            SyncBase {
                entry: planned.entry,
                pending_at: None,
                ..base
            },
            local,
            remote,
        )
    }

    /// Queues one upload unless the same local version is already owed.
    /// Answers whether a row that this pass added is due at once.
    fn push_upload(
        &mut self,
        index: usize,
        relative: &str,
        deleted: bool,
        local: Option<&Observed>,
        base: Option<&SyncBase>,
    ) -> Result<Option<bool>, ReconcileError> {
        // A two-way delete is planned only when the remote head matches the synced base; an
        // upload names the head this pass listed, or the nil id for a key without one.
        let synced = base.and_then(|base| base.synced.as_ref());
        let listed = self.input.remote.get(relative);
        let remote_version = match deleted {
            true => synced.map(|synced| synced.remote_version_id),
            false => Some(listed.map_or(Ulid::nil(), |head| head.version_id)),
        }
        .filter(|_| self.input.folder.mode == FolderMode::TwoWay);
        let upload = SyncUpload {
            folder_id: self.input.folder.folder_id,
            relative: relative.to_string(),
            deleted,
            remote_version,
            fingerprint: local
                .map(|local| local.fingerprint.clone())
                .unwrap_or_default(),
            blake3: local.and_then(|local| local.blake3),
            size: local.map(|local| local.size).unwrap_or_default(),
            // A downloaded file has no local version, so its delete is named by the synced
            // remote version: a later delete of a recreated key must not replay this one.
            local_version: local
                .and_then(|local| local.version_id)
                .or_else(|| base.and_then(|base| base.local_version_id))
                .or_else(|| {
                    let synced = base.and_then(|base| base.synced.as_ref());
                    synced
                        .filter(|_| deleted)
                        .map(|synced| synced.remote_version_id)
                }),
            queued_at_ms: self.input.now_ms,
            state: UploadState::Pending {
                due_at_ms: self.input.now_ms,
                attempts: 0,
                last_error: None,
            },
        };
        // Rewriting the row would reset its backoff and its attempt count, so an entry
        // that is already owed or spent its attempts is left exactly as the drain left it.
        if self
            .queued
            .get(index)
            .and_then(Option::as_ref)
            .filter(|queued| queued.remote_version == upload.remote_version)
            .is_some_and(|queued| {
                matches!(
                    &queued.state,
                    UploadState::Pending { .. }
                        | UploadState::Transferring { .. }
                        | UploadState::Failed {
                            retryable: true,
                            ..
                        }
                ) && queued.deleted == upload.deleted
                    && queued.local_version == upload.local_version
            })
        {
            return Ok(None);
        }
        // The realm refused this upload for good, for example without the right to write there. That
        // can end, but not at once.
        let refused = (self.queued.get(index).and_then(Option::as_ref))
            .filter(|queued| {
                queued.deleted == upload.deleted
                    && queued.local_version == upload.local_version
                    && queued.remote_version == upload.remote_version
            })
            .and_then(|queued| match &queued.state {
                UploadState::Failed {
                    retryable: false,
                    reason,
                } => Some(reason.clone()),
                _ => None,
            });
        let mut upload = upload;
        if refused.is_some() {
            let later = RECONCILE_IDLE_AFTER.as_millis() as u64;
            upload.state = UploadState::Pending {
                due_at_ms: self.input.now_ms.saturating_add(later),
                attempts: 1,
                last_error: refused.clone(),
            };
            self.plan.postponed = true;
        }
        self.writes.push(upload_entry(&upload)?);
        Ok(Some(refused.is_none()))
    }
}

impl ReconcileFolderOperation {
    /// Whether the realm is already owed exactly these local bytes. The queued
    /// row is the decision this pass would take again, and repeating it before
    /// the realm answers or the owner retries adds a second conflicted copy.
    fn awaits_upload(
        &self,
        index: usize,
        local: Option<&Observed>,
        base: Option<&SyncBase>,
    ) -> bool {
        if base.is_some_and(|base| base.synced.is_some()) {
            return false;
        }
        let Some(version) = local.and_then(|local| local.version_id) else {
            return false;
        };
        self.queued
            .get(index)
            .and_then(Option::as_ref)
            .is_some_and(|queued| {
                matches!(
                    &queued.state,
                    UploadState::Pending { .. }
                        | UploadState::Transferring { .. }
                        | UploadState::Failed {
                            retryable: true,
                            ..
                        }
                ) && !queued.deleted
                    && queued.local_version == Some(version)
            })
    }

    /// Whether the realm refused exactly these bytes over this very head. The conflict was settled
    /// before they were queued, so they go out again and no second copy is written.
    fn refused_answer(
        &self,
        index: usize,
        local: Option<&Observed>,
        remote: Option<&RemoteHead>,
    ) -> bool {
        let version = local.and_then(|local| local.version_id);
        let head = remote.map(|head| head.version_id);
        (self.queued.get(index).and_then(Option::as_ref)).is_some_and(|queued| {
            matches!(queued.state, UploadState::Failed { .. })
                && !queued.deleted
                && version.is_some()
                && (version, head) == (queued.local_version, queued.remote_version)
        })
    }

    /// Whether `action` replaces a file, or brings back a deleted one, while an earlier edit of it
    /// is on its way to the realm. The new head may be that edit, which must not undo what the
    /// owner did since.
    fn awaits_answer(&self, index: usize, action: &SyncAction) -> bool {
        let SyncAction::Materialize { guard, .. } = action else {
            return false;
        };
        let queued = self.queued.get(index).and_then(Option::as_ref);
        let waiting = queued.filter(|queued| {
            !queued.deleted && !matches!(queued.state, UploadState::Failed { .. })
        });
        // A deleted file comes back at once when the head is surely another one's.
        let head = self.input.remote.get(&self.paths[index]);
        waiting.is_some_and(|queued| {
            *guard != WriteGuard::MustNotExist
                || head.is_none_or(|head| {
                    let hashes = head.blake3.zip(queued.blake3);
                    head.size == queued.size && hashes.is_none_or(|(head, sent)| head == sent)
                })
        })
    }

    /// Paths the recorded stat no longer vouches for: it moved, it was never
    /// recorded, or the filesystem could not answer for it. Only those need a
    /// strong hash, and only the first [`MAX_HASH_BATCH`] of them are read here.
    fn hash_batch(&self) -> Vec<usize> {
        self.paths
            .iter()
            .enumerate()
            .filter(|(index, relative)| {
                self.input
                    .local
                    .get(*relative)
                    .is_some_and(|local| !self.reuses_hash(*index, local))
            })
            .map(|(index, _)| index)
            .collect()
    }

    /// Whether the recorded hash may stand in for reading this file. Only a
    /// settled observation may: the same complete stat, a filesystem that
    /// timestamps finely, and a file still since before the window.
    fn reuses_hash(&self, index: usize, local: &Observed) -> bool {
        let Some(synced) = self
            .bases
            .get(index)
            .and_then(Option::as_ref)
            .and_then(|base| base.synced.as_ref())
        else {
            return false;
        };
        synced.fingerprint == local.fingerprint
            && fingerprint_complete(&local.fingerprint)
            && self.fine_timestamps
            && stat_settled(local, self.input.now_ms)
    }
}

/// Commits the rows one page decided, together.
#[derive(Debug, PartialEq)]
struct CommitRowsOperation {
    writes: Vec<(&'static str, Key, Value)>,
    deletes: Option<Vec<(&'static str, Key)>>,
}

impl Operation for CommitRowsOperation {
    type Output = ();
    type Error = ReconcileError;

    fn first(&mut self) -> Result<Next<()>, ReconcileError> {
        let writes = std::mem::take(&mut self.writes);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, ReconcileError> {
        result.done()?;
        Ok(match self.deletes.take() {
            Some(deletes) => Next::Call(IoCall::Delete(deletes)),
            None => Next::Done(()),
        })
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// One decided download, so the recording call keeps a readable signature.
struct Planned {
    remote_version: Ulid,
    guard: WriteGuard,
    conflicted: bool,
    entry: EntryState,
}

/// Whether one observation shows sub-second timestamps. A whole-second stat may
/// be a coarse filesystem or a file that happened to land on the second, so the
/// answer is taken over the whole page and never from one file alone.
fn fine_stat(local: &Observed) -> bool {
    local.stat.is_some_and(|stat| {
        [stat.modified_ns, stat.changed_ns]
            .into_iter()
            .flatten()
            .any(|nanos| nanos % 1_000_000_000 != 0)
    })
}

/// Whether the file has been still long enough that a rewrite could not have
/// happened inside the observation's own timestamp.
fn stat_settled(local: &Observed, now_ms: u64) -> bool {
    let Some(changed_ns) = local.stat.and_then(|stat| stat.changed_ns) else {
        return false;
    };
    let changed_ms = u64::try_from(changed_ns / 1_000_000).unwrap_or(u64::MAX);
    now_ms.saturating_sub(changed_ms) >= SETTLE_WINDOW_MS
}

/// The base a settled entry keeps: the synced bytes and their timestamp are
/// unchanged, only the reported state and the pending mark clear.
fn settled(base: SyncBase) -> SyncBase {
    SyncBase {
        entry: EntryState::InSync,
        pending_at: None,
        ..base
    }
}

/// The base of a file whose local bytes provably equal the remote version. An
/// unknown local hash records no synced bytes rather than a fabricated one.
fn adopted(local: &Observed, remote: &RemoteHead, now_ms: u64) -> SyncBase {
    SyncBase {
        synced: local.blake3.map(|blake3| SyncedBytes {
            fingerprint: local.fingerprint.clone(),
            blake3,
            size: local.size,
            remote_version_id: remote.version_id,
        }),
        local_version_id: local.version_id,
        synced_at_ms: now_ms,
        entry: EntryState::InSync,
        pending_at: None,
        local: None,
        remote: None,
    }
}

/// A base row for an entry the realm never acknowledged. It carries no synced
/// bytes at all, so no guard can ever be built from it.
fn unsynced(local: Option<&Observed>, now_ms: u64) -> SyncBase {
    SyncBase {
        synced: None,
        local_version_id: local.and_then(|local| local.version_id),
        synced_at_ms: now_ms,
        entry: EntryState::InSync,
        pending_at: None,
        local: None,
        remote: None,
    }
}

fn upload_entry_state(deleted: bool, had_base: bool) -> EntryState {
    match (deleted, had_base) {
        (true, _) => EntryState::LocalDeleted,
        (false, true) => EntryState::LocalChanged,
        (false, false) => EntryState::LocalNew,
    }
}

#[cfg(test)]
pub(super) mod pure_tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::execution::offered_directory::FileStat;
    use aruna_core::structs::synced_folder::{FolderMode, FolderState, RemoteBinding};
    use aruna_core::user::id::UserId;
    use byteview::ByteView;

    pub(crate) fn folder() -> SyncedFolder {
        let realm_id = RealmId::from_bytes([7u8; 32]);
        SyncedFolder {
            folder_id: Ulid::from_bytes([1u8; 16]),
            root: "/home/ada/data".to_string(),
            local_bucket: "folder-x".to_string(),
            group_id: Ulid::from_bytes([2u8; 16]),
            remote: RemoteBinding {
                node_id: aruna_core::id::NodeId::from_bytes(&[3u8; 32]).expect("node id"),
                bucket: "lab".to_string(),
                prefix: String::new(),
            },
            mode: FolderMode::TwoWay,
            propagate_deletes: true,
            state: FolderState::Active,
            created_by: UserId::new(Ulid::from_bytes([4u8; 16]), realm_id),
            created_at_ms: 1,
            last_reconcile_ms: None,
            last_error: None,
            last_error_ms: None,
            observed_files: 0,
            list_cursor: None,
        }
    }

    fn base(fingerprint: &str, remote: Option<Ulid>) -> SyncBase {
        SyncBase {
            synced: remote.map(|remote_version_id| SyncedBytes {
                fingerprint: fingerprint.to_string(),
                blake3: [9u8; 32],
                size: 5,
                remote_version_id,
            }),
            local_version_id: None,
            synced_at_ms: 1,
            entry: EntryState::InSync,
            pending_at: None,
            local: None,
            remote: None,
        }
    }

    /// When every fixture pass observes, far enough past the fixture's stat
    /// timestamps that a file which has not changed reads as settled.
    const OBSERVED_AT_MS: u64 = 10_000;

    /// An observation of a file that has been still for a while, on a
    /// filesystem that timestamps below the second.
    fn observed(fingerprint: &str) -> Observed {
        Observed {
            fingerprint: fingerprint.to_string(),
            size: 5,
            blake3: None,
            modified_at_ms: Some(3),
            version_id: Some(Ulid::from_bytes([6u8; 16])),
            stat: Some(FileStat {
                size: 5,
                modified_ns: Some(1_500_000),
                changed_ns: Some(1_500_000),
                inode: Some(42),
            }),
        }
    }

    /// The same file as the sweep saw it moments ago: the write that made it
    /// could still be hiding inside these timestamps.
    fn observed_now(fingerprint: &str, now_ms: u64) -> Observed {
        Observed {
            stat: Some(FileStat {
                size: 5,
                modified_ns: Some(u128::from(now_ms) * 1_000_000 + 500_000),
                changed_ns: Some(u128::from(now_ms) * 1_000_000 + 500_000),
                inode: Some(42),
            }),
            ..observed(fingerprint)
        }
    }

    fn head(version: Ulid, deleted: bool) -> RemoteHead {
        RemoteHead {
            relative: "paper.txt".to_string(),
            version_id: version,
            size: 5,
            blake3: Some([8u8; 32]),
            modified_at_ms: Some(4),
            deleted,
        }
    }

    fn operation(
        local: Option<Observed>,
        base: Option<SyncBase>,
        remote: Option<RemoteHead>,
    ) -> (ReconcileFolderOperation, Option<SyncBase>) {
        let input = ReconcileInput {
            folder: folder(),
            local: local
                .map(|local| BTreeMap::from([("paper.txt".to_string(), local)]))
                .unwrap_or_default(),
            remote: remote
                .map(|remote| BTreeMap::from([("paper.txt".to_string(), remote)]))
                .unwrap_or_default(),
            removed: BTreeSet::new(),
            now_ms: OBSERVED_AT_MS,
        };
        (ReconcileFolderOperation::new(input), base)
    }

    /// Feeds the stored base back and runs the operation to completion.
    fn run(operation: ReconcileFolderOperation, base: Option<SyncBase>) -> ReconcilePlan {
        run_queued(operation, base, None)
    }

    fn stored_rows(base: Option<SyncBase>, queued: Option<SyncUpload>) -> IoResult {
        let value = base.map(|base| ByteView::from(base.to_bytes().expect("base encodes")));
        let queued = queued.map(|row| ByteView::from(row.to_bytes().expect("row encodes")));
        IoResult::Values(vec![value, queued])
    }

    /// The same, with an upload row already waiting for this path.
    fn run_queued(
        mut operation: ReconcileFolderOperation,
        base: Option<SyncBase>,
        queued: Option<SyncUpload>,
    ) -> ReconcilePlan {
        assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
        let mut next = operation.next(stored_rows(base, queued));
        loop {
            match next.expect("the page must decide") {
                Next::Done(plan) => return plan,
                Next::Call(IoCall::Effect(effect)) => {
                    assert!(matches!(
                        *effect,
                        Effect::LocalFile(LocalFileEffect::Hash { .. })
                    ));
                    let hashed = Event::LocalFile(LocalFileEvent::Hashed {
                        fingerprint: "5-2-2-2".to_string(),
                        blake3: [5u8; 32],
                        size: 5,
                    });
                    next = operation.next(IoResult::Event(Box::new(hashed)));
                }
                Next::Call(IoCall::Child(_)) => {
                    let committed: Result<(), ReconcileError> = Ok(());
                    next = operation.next(IoResult::Child(ChildOutcome::new(committed)));
                }
                other => panic!("unexpected step {other:?}"),
            }
        }
    }

    #[test]
    fn rejects_wrong_result() {
        // A result the state cannot explain must fail loudly, not be ignored.
        let (mut operation, _) = operation(Some(observed("5-1-1-1")), None, None);
        operation.first().unwrap();
        assert!(matches!(
            operation.next(IoResult::Done),
            Err(ReconcileError::Storage(_))
        ));
    }

    // The decided rows commit together in their own transaction.
    #[test]
    fn commits_rows_together() {
        let key = ByteView::from(vec![1u8]);
        let row = ("space", key.clone(), ByteView::from(vec![2u8]));
        let delete = ("space", key);
        let mut commit = CommitRowsOperation {
            writes: vec![row.clone()],
            deletes: Some(vec![delete.clone()]),
        };
        assert_eq!(commit.transaction(), TransactionMode::Write);
        assert_eq!(commit.first(), Ok(Next::Call(IoCall::Write(vec![row]))));
        assert_eq!(
            commit.next(IoResult::Done),
            Ok(Next::Call(IoCall::Delete(vec![delete])))
        );
        assert_eq!(commit.next(IoResult::Done), Ok(Next::Done(())));
    }

    #[test]
    fn defers_unhashed_paths() {
        // More moved files than one pass may hash: the rest stay undecided, and
        // the folder asks to be passed again rather than waiting out the idle.
        let mut local = BTreeMap::new();
        let mut paths = Vec::new();
        for index in 0..(MAX_HASH_BATCH + 2) {
            let relative = format!("file-{index:04}.txt");
            local.insert(relative.clone(), observed("5-1-1-1"));
            paths.push(relative);
        }
        let mut operation = ReconcileFolderOperation::new(ReconcileInput {
            folder: folder(),
            local,
            remote: BTreeMap::new(),
            removed: BTreeSet::new(),
            now_ms: 10,
        });
        operation.first().unwrap();
        let values = vec![None; paths.len() * 2];
        operation.next(IoResult::Values(values)).unwrap();

        assert_eq!(operation.deferred.len(), 2);
        assert!(operation.plan.truncated, "the folder must be passed again");
    }

    #[test]
    fn holds_queued_upload() {
        // The owner kept their copy and the realm has not answered: deciding again
        // would write another conflicted copy of a file already on its way.
        let version = Ulid::from_bytes([3u8; 16]);
        let queued = SyncUpload {
            folder_id: folder().folder_id,
            relative: "paper.txt".to_string(),
            deleted: false,
            fingerprint: "5-1-1-1".to_string(),
            blake3: Some([5u8; 32]),
            size: 5,
            local_version: observed("5-1-1-1").version_id,
            remote_version: None,
            queued_at_ms: 1,
            state: UploadState::Pending {
                due_at_ms: 1,
                attempts: 3,
                last_error: Some("the realm is unreachable".to_string()),
            },
        };
        for _ in 0..2 {
            let (operation, base) = operation(
                Some(observed("5-1-1-1")),
                Some(base("5-1-1-1", None)),
                Some(head(version, false)),
            );
            let plan = run_queued(operation, base, Some(queued.clone()));
            assert!(plan.downloads.is_empty(), "no second conflicted copy");
            assert_eq!(plan.uploads, 0);
        }
    }

    // The owner chose another version while the device published its edit. That edit is the new
    // head until its answer is settled, and must not replace the choice.
    #[test]
    fn choice_survives_pass() {
        let (chosen, edit) = (Ulid::from_bytes([3; 16]), Ulid::from_bytes([4; 16]));
        let mut queued = failed_upload(&observed("5-0-0-0"), "", true);
        queued.blake3 = head(edit, false).blake3;
        let downloads = |queued| {
            let (local, base) = (observed("5-1-1-1"), base("5-1-1-1", Some(chosen)));
            let (operation, base) = operation(Some(local), Some(base), Some(head(edit, false)));
            run_queued(operation, base, queued).downloads.len()
        };
        assert_eq!(downloads(Some(queued.clone())), 1, "nothing is on its way");
        queued.state = UploadState::Transferring {
            attempts: 0,
            bytes_done: 5,
        };
        assert_eq!(downloads(Some(queued)), 0);
        assert_eq!(downloads(None), 1);
    }

    fn failed_upload(local: &Observed, reason: &str, retryable: bool) -> SyncUpload {
        SyncUpload {
            folder_id: folder().folder_id,
            relative: "paper.txt".to_string(),
            deleted: false,
            fingerprint: local.fingerprint.clone(),
            blake3: Some([5u8; 32]),
            size: local.size,
            local_version: local.version_id,
            remote_version: Some(Ulid::nil()),
            queued_at_ms: 1,
            state: UploadState::Failed {
                reason: reason.to_string(),
                retryable,
            },
        }
    }

    #[test]
    fn hidden_change_renewed() {
        // The bytes changed while size and times stayed. The version of the old bytes was taken by
        // the realm, so the new ones go out under a new version, which is made only once.
        let local = Observed {
            stat: Some(FileStat {
                size: 5,
                modified_ns: Some(1_000_000_000),
                changed_ns: Some(1_000_000_000),
                inode: Some(42),
            }),
            ..observed("5-1-1-1")
        };
        let synced = base("5-1-1-1", Some(Ulid::from_bytes([4u8; 16])));
        let version = Ulid::from_bytes([7u8; 16]);
        let node = Some((
            aruna_core::id::NodeId::from_bytes(&[3u8; 32]).unwrap(),
            RealmId::from_bytes([7u8; 32]),
        ));
        let hashed = |queued| {
            let remote = head(Ulid::from_bytes([4u8; 16]), false);
            let (pass, row) = operation(Some(local.clone()), Some(synced.clone()), Some(remote));
            let mut pass = pass.on_node(node);
            pass.first().unwrap();
            pass.next(stored_rows(row, queued)).unwrap();
            let turn = pass.next(IoResult::Event(Box::new(Event::LocalFile(
                LocalFileEvent::Hashed {
                    fingerprint: "5-1-1-1".to_string(),
                    blake3: [5u8; 32],
                    size: 5,
                },
            ))));
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
            pass
        };
        let mut pass = hashed(None);
        assert_eq!(pass.state, ReconcileState::Renew { index: 0 });
        let renewed = Ok::<_, OfferedDirectoryError>(version);
        pass.next(IoResult::Child(ChildOutcome::new(renewed)))
            .unwrap();
        assert_eq!(
            (pass.state, pass.plan.uploads),
            (ReconcileState::CommitRows, 1)
        );
        assert_eq!(pass.input.local["paper.txt"].version_id, Some(version));

        let mut queued = failed_upload(&local, "", true);
        queued.remote_version = Some(Ulid::from_bytes([4u8; 16]));
        assert_eq!(hashed(Some(queued)).state, ReconcileState::CommitRows);

        // Also while the entry waits for its owner, which the changed bytes end.
        let noted = Observed {
            blake3: Some([5u8; 32]),
            ..local.clone()
        };
        let mut pass = hashed(None);
        pass.bases[0] = Some(SyncBase {
            local: Some(EntrySide::from_local(&noted)),
            pending_at: Some(PendingMark {
                fingerprint: Some("5-1-1-1".to_string()),
                remote_version: Some(Ulid::from_bytes([4u8; 16])),
            }),
            ..synced.clone()
        });
        // An entry that was decided for these bytes waits on, or each pass adds one more copy.
        assert!(pass.hidden_change(0) && !pass.stale_version(0) && !pass.unseen_change(0));
        let earlier = pass.bases[0].as_mut().and_then(|base| base.local.as_mut());
        earlier.unwrap().blake3 = Some([9u8; 32]);
        assert!(pass.unseen_change(0));
        pass.settle().unwrap();
        assert_eq!(pass.plan.uploads, 1);
        // It no longer waits for its owner then, so a transfer that fails is planned again.
        let waiting = pass.bases[0].clone();
        assert!(
            waiting
                .as_ref()
                .is_some_and(|base| base.pending_at.is_some())
        );
        for action in [
            SyncAction::Upload { deleted: false },
            SyncAction::ConflictCopy {
                remote_version: Ulid::from_bytes([4u8; 16]),
                upload: false,
            },
        ] {
            pass.writes.clear();
            pass.record(0, "paper.txt", action, Some(&noted), waiting.clone(), None)
                .unwrap();
            let rows = pass.writes.iter();
            let rows = rows.filter(|(space, ..)| *space == SYNC_BASE_KEYSPACE);
            let bases: Vec<_> = rows
                .map(|(.., row)| SyncBase::from_bytes(row).unwrap().pending_at)
                .collect();
            assert_eq!(bases, [None]);
        }

        // Behind an upload whose answer is missing, the bytes changed once more: its version may
        // stand for the first ones, whatever the base last confirmed.
        let mut queued = failed_upload(&local, "", true);
        queued.local_version = Some(version);
        let mut pass = hashed(None);
        pass.input.local.get_mut("paper.txt").unwrap().version_id = Some(version);
        pass.bases[0] = Some(base("4-1-1-1", Some(Ulid::from_bytes([4u8; 16]))));
        for (sent, stale) in [([9u8; 32], true), ([5u8; 32], false)] {
            queued.blake3 = Some(sent);
            pass.queued[0] = Some(queued.clone());
            assert_eq!(pass.stale_version(0), stale);
            // An entry that waits for its owner opens with them as well.
            let mut decided = noted.clone();
            decided.blake3 = Some(sent);
            let decided = Some(EntrySide::from_local(&decided));
            pass.bases[0].as_mut().unwrap().local = decided;
            assert_eq!(pass.unseen_change(0), stale);
        }
    }

    #[test]
    fn deletion_survives_upload() {
        // A new file that was deleted before the answer to its upload arrived is not fetched back;
        // once nothing is on its way anymore, the head decides again.
        let remote = head(Ulid::from_bytes([4u8; 16]), false);
        let mut queued = failed_upload(&observed("5-2-2-2"), "", true);
        queued.blake3 = remote.blake3;
        let downloads = |queued| {
            let base = Some(base("5-2-2-2", None));
            let (pass, row) = operation(None, base, Some(remote.clone()));
            run_queued(pass, row, queued).downloads.len()
        };
        assert_eq!(downloads(Some(queued.clone())), 1);
        queued.state = UploadState::Transferring {
            attempts: 0,
            bytes_done: 5,
        };
        assert_eq!(downloads(Some(queued.clone())), 0);
        assert_eq!(downloads(None), 1);
        // Another person's file of that name is no answer to the upload.
        queued.blake3 = Some([5u8; 32]);
        assert_eq!(downloads(Some(queued)), 1);
    }

    #[test]
    fn requeues_failed_upload() {
        // A permanent refusal may become valid, for example after the remote bucket appears. The
        // unchanged upload waits before it is tried again, a changed one goes out at once.
        let local = observed("5-1-1-1");
        let queued = failed_upload(&local, "NotFound", false);
        let changed = SyncUpload {
            local_version: Some(Ulid::from_bytes([7u8; 16])),
            ..queued.clone()
        };
        for (queued, uploads) in [(queued, 0), (changed, 1)] {
            let (mut pass, _) = operation(Some(local.clone()), None, None);
            pass.queued = vec![Some(queued.clone())];
            let due = pass.push_upload(0, "paper.txt", false, Some(&local), None);
            assert_eq!(due, Ok(Some(uploads == 1)));
            let row = SyncUpload::from_bytes(&pass.writes[0].2).unwrap();
            let waits = pass.input.now_ms + RECONCILE_IDLE_AFTER.as_millis() as u64;
            assert_eq!(row.is_due(waits - 1), uploads == 1);
            assert!(row.is_due(waits));
            // Only the refused one still says why it waits.
            let refused = format!("{:?}", row.state).contains("NotFound");
            assert_eq!(refused, uploads == 0);
            let (pass, base) = operation(Some(local.clone()), None, None);
            assert_eq!(run_queued(pass, base, Some(queued)).uploads, uploads);
        }
    }

    // The owner kept a file over this very head and the realm refused it. That answer holds until
    // another version arrives, so the file waits for its next try and no second copy is written.
    #[test]
    fn refused_answer_holds() {
        let (seen, newer) = (Ulid::from_bytes([3; 16]), Ulid::from_bytes([4; 16]));
        let local = observed("5-1-1-1");
        let mut queued = failed_upload(&local, "Forbidden", false);
        queued.remote_version = Some(seen);
        for (version, copies) in [(seen, 0), (newer, 1)] {
            let base = base("5-1-1-1", None);
            let head = head(version, false);
            let (pass, base) = operation(Some(local.clone()), Some(base), Some(head));
            let plan = run_queued(pass, base, Some(queued.clone()));
            assert_eq!(plan.downloads.len(), copies);
            assert_eq!(plan.postponed, copies == 0);
        }
    }

    /// What a pass plans for a file whose upload the realm refused for good.
    pub(crate) fn refused_plan() -> ReconcilePlan {
        let failed = UploadState::Failed {
            reason: "Forbidden".to_string(),
            retryable: false,
        };
        queued_plan(failed)
    }

    /// What a pass plans for a file whose upload waits until then.
    pub(crate) fn waiting_plan(due_at_ms: u64) -> ReconcilePlan {
        queued_plan(UploadState::Pending {
            due_at_ms,
            attempts: 1,
            last_error: None,
        })
    }

    fn queued_plan(state: UploadState) -> ReconcilePlan {
        let local = observed("5-1-1-1");
        let mut queued = failed_upload(&local, "", false);
        queued.state = state;
        let (pass, base) = operation(Some(local), None, None);
        run_queued(pass, base, Some(queued))
    }

    #[test]
    fn local_change_named() {
        // Nothing leaves a folder that only downloads, so an edited or a new file there never reads
        // as in sync with the realm.
        let synced = Ulid::from_bytes([3u8; 16]);
        let remote = || Some(head(synced, false));
        for (local, base, remote, entry) in [
            (
                "5-2-2-2",
                Some(base("5-1-1-1", Some(synced))),
                remote(),
                EntryState::LocalChanged,
            ),
            ("5-2-2-2", None, None, EntryState::LocalNew),
            (
                "5-1-1-1",
                Some(base("5-1-1-1", Some(synced))),
                remote(),
                EntryState::InSync,
            ),
        ] {
            let (mut pass, _) = operation(None, None, None);
            pass.input.folder.mode = FolderMode::DownloadOnly;
            let mut local = observed(local);
            local.blake3 = (entry == EntryState::InSync).then_some([9u8; 32]);
            pass.record(
                0,
                "paper.txt",
                SyncAction::Nothing,
                Some(&local),
                base,
                remote.as_ref(),
            )
            .unwrap();
            let row = SyncBase::from_bytes(&pass.writes[0].2).unwrap();
            assert_eq!(row.entry, entry);
        }
    }

    #[test]
    fn keeps_exhausted_upload() {
        // Spent attempts wait for an explicit sync: an automatic pass must not start
        // them over, while a new local version is published on its own.
        let local = observed("5-1-1-1");
        let queued = failed_upload(&local, "the realm is unreachable", true);
        let changed = Observed {
            version_id: Some(Ulid::from_bytes([7u8; 16])),
            ..local.clone()
        };
        for (observed, uploads) in [(local, 0), (changed, 1)] {
            let (operation, base) = operation(Some(observed), None, None);
            assert_eq!(
                run_queued(operation, base, Some(queued.clone())).uploads,
                uploads
            );
        }
    }

    #[test]
    fn plans_conflict_copy() {
        // Both sides changed: the remote version is only ever added beside the local bytes,
        // which are published with that copy and never without it.
        let version = Ulid::from_bytes([3u8; 16]);
        let (operation, base) = operation(
            Some(observed("5-2-2-2")),
            Some(base("5-1-1-1", Some(Ulid::from_bytes([4u8; 16])))),
            Some(head(version, false)),
        );
        let plan = run(operation, base);
        assert_eq!(plan.uploads, 0);
        assert_eq!(plan.downloads.len(), 1);
        assert!(plan.downloads[0].conflicted);
        assert_eq!(plan.downloads[0].guard, WriteGuard::MustNotExist);
        let (_, _, row) = plan.downloads[0]
            .upload
            .as_ref()
            .expect("the copy queues it");
        let row = SyncUpload::from_bytes(row).expect("row decodes");
        assert_eq!(row.remote_version, Some(version));
    }

    #[test]
    fn decides_upload_removal() {
        // A synced file the walk no longer saw publishes a delete marker, or is reported when
        // the owner keeps deletions local.
        let version = Ulid::from_bytes([4u8; 16]);
        for propagate_deletes in [true, false] {
            let input = ReconcileInput {
                folder: SyncedFolder {
                    mode: FolderMode::UploadOnly,
                    propagate_deletes,
                    ..folder()
                },
                local: BTreeMap::new(),
                remote: BTreeMap::new(),
                removed: BTreeSet::from(["paper.txt".to_string()]),
                now_ms: OBSERVED_AT_MS,
            };
            let synced = Some(base("5-1-1-1", Some(version)));
            let mut operation = ReconcileFolderOperation::new(input.clone());
            operation.first().unwrap();
            let decided = operation.next(stored_rows(synced.clone(), None)).unwrap();
            assert!(
                matches!(decided, Next::Call(IoCall::Child(_))),
                "the entry is recorded"
            );
            let plan = run(ReconcileFolderOperation::new(input), synced);
            assert_eq!(plan.uploads, usize::from(propagate_deletes));
        }
    }

    // A scan never answers these names, so they are neither downloaded nor deleted in the realm.
    #[test]
    fn unscannable_name_reported() {
        let version = Ulid::from_bytes([4u8; 16]);
        for (relative, usable) in [("a/b", true), ("a//b", false), ("a/.aruna/b", false)] {
            for known in [None, Some(base("5-1-1-1", Some(version)))] {
                let input = ReconcileInput {
                    folder: folder(),
                    local: BTreeMap::new(),
                    remote: BTreeMap::from([(relative.to_string(), head(version, false))]),
                    removed: BTreeSet::new(),
                    now_ms: OBSERVED_AT_MS,
                };
                let (uploads, downloads) = match (usable, known.is_some()) {
                    (true, true) => (1, 0),
                    (true, false) => (0, 1),
                    (false, _) => (0, 0),
                };
                let plan = run(ReconcileFolderOperation::new(input), known);
                assert_eq!(plan.uploads, uploads, "{relative}");
                assert_eq!(plan.downloads.len(), downloads, "{relative}");
            }
        }
    }

    // A conflict that an earlier release stored shows no version. The next pass adds it once and
    // leaves the rest of the row as it is.
    #[test]
    fn waiting_row_completed() {
        let version = Ulid::from_bytes([4u8; 16]);
        let waiting = SyncBase {
            entry: EntryState::Conflict {
                remote_version: version,
                conflicted_copy: "paper (conflicted copy).txt".to_string(),
            },
            pending_at: Some(PendingMark {
                fingerprint: Some("5-1-1-1".to_string()),
                remote_version: Some(version),
            }),
            local: Some(EntrySide {
                blake3: Some([7u8; 32]),
                ..EntrySide::from_local(&observed("5-1-1-1"))
            }),
            ..base("5-0-0-0", Some(Ulid::from_bytes([3u8; 16])))
        };
        let shown = SyncBase {
            remote: Some(EntrySide::from_remote(&head(version, false))),
            ..waiting.clone()
        };
        let row = base_entry(folder().folder_id, "paper.txt", &shown).unwrap();
        for (stored, written) in [(waiting, vec![row]), (shown, Vec::new())] {
            let head = Some(head(version, false));
            let (mut pass, _) = operation(Some(observed("5-1-1-1")), None, head);
            pass.first().unwrap();
            (pass.bases, pass.queued) = (vec![Some(stored)], vec![None]);
            let settled = pass.settle().unwrap();
            let commit = CommitRowsOperation {
                writes: written.clone(),
                deletes: Some(Vec::new()),
            };
            match written.is_empty() {
                true => assert!(matches!(settled, Next::Done(plan) if plan.pending == 1)),
                false => assert_eq!(settled, Next::Call(IoCall::child(commit))),
            }
        }
    }

    #[test]
    fn reopens_held_delete() {
        // The owner turned propagation on after a deletion was held: it now publishes.
        let version = Ulid::from_bytes([4u8; 16]);
        let held = SyncBase {
            entry: EntryState::LocalDeleted,
            pending_at: Some(PendingMark {
                fingerprint: None,
                remote_version: Some(version),
            }),
            ..base("5-1-1-1", Some(version))
        };
        let (operation, base) = operation(None, Some(held), Some(head(version, false)));
        let plan = run(operation, base);
        assert_eq!(plan.uploads, 1);
        assert_eq!(plan.pending, 0);
    }

    #[test]
    fn delete_names_head() {
        // A two-way delete names the realm head it replaces, so a later save is never covered.
        let version = Ulid::from_bytes([4u8; 16]);
        let synced = base("5-1-1-1", Some(version));
        let (mut operation, _) = operation(None, None, Some(head(version, false)));
        assert_eq!(
            operation.push_upload(0, "paper.txt", true, None, Some(&synced)),
            Ok(Some(true))
        );
        let mut row = SyncUpload::from_bytes(&operation.writes[0].2).expect("row decodes");
        assert_eq!(row.remote_version, Some(version));
        row.remote_version = Some(Ulid::from_bytes([7; 16]));
        operation.queued = vec![Some(row)];
        assert_eq!(
            operation.push_upload(0, "paper.txt", true, None, Some(&synced)),
            Ok(Some(true))
        );
    }

    #[test]
    fn upload_names_head() {
        // A two-way upload names the head or delete marker it was planned on, or that there was
        // none. An upload-only folder publishes over any head.
        let version = Ulid::from_bytes([4u8; 16]);
        let local = observed("5-2-2-2");
        for (remote, named) in [
            (Some(head(version, false)), version),
            (Some(head(version, true)), version),
            (None, Ulid::nil()),
        ] {
            for (mode, named) in [
                (FolderMode::TwoWay, Some(named)),
                (FolderMode::UploadOnly, None),
            ] {
                let (mut operation, _) = operation(None, None, remote.clone());
                operation.input.folder.mode = mode;
                let queued = operation.push_upload(0, "paper.txt", false, Some(&local), None);
                assert_eq!(queued, Ok(Some(true)));
                let row = SyncUpload::from_bytes(&operation.writes[0].2).expect("row decodes");
                assert_eq!(row.remote_version, named);
            }
        }
    }

    #[test]
    fn keeps_remote_delete() {
        // A realm deletion never plans a write on the owner's disk.
        let version = Ulid::from_bytes([4u8; 16]);
        let (operation, base) = operation(
            Some(observed("5-1-1-1")),
            Some(base("5-1-1-1", Some(version))),
            Some(head(Ulid::from_bytes([5u8; 16]), true)),
        );
        let plan = run(operation, base);
        assert!(plan.downloads.is_empty());
        assert_eq!(plan.uploads, 0);
        assert_eq!(plan.pending, 1);
    }

    #[test]
    fn names_each_delete() {
        // Two deletes of downloaded files at one key must not share a receipt,
        // while a pass over a delete that is still owed adds no second row.
        let mut rows = Vec::new();
        for version in [Ulid::from_bytes([4u8; 16]), Ulid::from_bytes([5u8; 16])] {
            let downloaded = Some(base("5-1-1-1", Some(version)));
            let (mut operation, stored) = operation(None, downloaded, None);
            assert!(
                operation
                    .push_upload(0, "paper.txt", true, None, stored.as_ref())
                    .unwrap()
                    .is_some()
            );
            let row = SyncUpload::from_bytes(&operation.writes[0].2).expect("a row");
            assert_eq!(row.local_version, Some(version));
            rows.push((version, row));
        }
        assert_ne!(rows[0].1.local_version, rows[1].1.local_version);

        let (version, row) = rows.swap_remove(0);
        let downloaded = Some(base("5-1-1-1", Some(version)));
        let (operation, stored) = operation(None, downloaded, Some(head(version, false)));
        let plan = run_queued(operation, stored, Some(row));
        assert_eq!(plan.uploads, 0);
    }

    /// Whether the first thing this pass asks for is a hash of the file.
    fn hashes_first(local: Observed, base: Option<SyncBase>) -> bool {
        let (mut operation, base) = operation(Some(local), base, None);
        asks_hash(&mut operation, base)
    }

    fn asks_hash(operation: &mut ReconcileFolderOperation, base: Option<SyncBase>) -> bool {
        operation.first().unwrap();
        let Ok(Next::Call(IoCall::Effect(effect))) = operation.next(stored_rows(base, None)) else {
            return false;
        };
        matches!(*effect, Effect::LocalFile(LocalFileEffect::Hash { .. }))
    }

    #[test]
    fn hashes_young_file() {
        // A rewrite can restore size, inode and modification time, so a file that
        // changed moments ago is hashed rather than trusted; a still one keeps the base hash.
        let settled = base("5-1-1-1", Some(Ulid::from_bytes([4u8; 16])));
        assert!(hashes_first(
            observed_now("5-1-1-1", OBSERVED_AT_MS),
            Some(settled.clone())
        ));
        assert!(!hashes_first(observed("5-1-1-1"), Some(settled)));
    }

    #[test]
    fn hashes_coarse_stat() {
        // Whole-second timestamps cannot tell a rewrite from the write before
        // it, so the bytes are always read on such a filesystem.
        let coarse = Observed {
            stat: Some(FileStat {
                size: 5,
                modified_ns: Some(1_000_000_000),
                changed_ns: Some(1_000_000_000),
                inode: Some(42),
            }),
            ..observed("5-1-1-1")
        };
        assert!(hashes_first(
            coarse,
            Some(base("5-1-1-1", Some(Ulid::from_bytes([4u8; 16]))))
        ));
    }

    #[test]
    fn hashes_partial_fingerprint() {
        // A stat the filesystem could not fill in proves nothing, so the file is
        // read instead of being assumed to still carry the recorded bytes.
        let (mut operation, base) = operation(
            Some(observed("5-1")),
            Some(base("5-1", Some(Ulid::from_bytes([4u8; 16])))),
            Some(head(Ulid::from_bytes([5u8; 16]), false)),
        );
        assert!(asks_hash(&mut operation, base));
    }

    #[test]
    fn guards_unchanged_replace() {
        // The one automatic overwrite carries the base it was decided on.
        let (operation, base) = operation(
            Some(observed("5-1-1-1")),
            Some(base("5-1-1-1", Some(Ulid::from_bytes([4u8; 16])))),
            Some(head(Ulid::from_bytes([5u8; 16]), false)),
        );
        let plan = run(operation, base);
        assert_eq!(plan.uploads, 0);
        assert_eq!(plan.downloads.len(), 1);
        assert!(!plan.downloads[0].conflicted);
        assert!(matches!(
            plan.downloads[0].guard,
            WriteGuard::MatchesBase { .. }
        ));
    }
}
