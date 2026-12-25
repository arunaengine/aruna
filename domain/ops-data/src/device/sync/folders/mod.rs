//! Binds, lists and unbinds the realm folders this device keeps in sync, and creates realm buckets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod bind;
pub mod reads;
pub mod unbind;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{REALM_CONFIG_KEYSPACE, SYNCED_FOLDER_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{read_row, values};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::synced_folder::{FolderMode, FolderState, RemoteBinding, SyncedFolder};
use aruna_core::types::{GroupId, Key};
use aruna_core::user::id::UserId;
use thiserror::Error;
use ulid::Ulid;

use crate::s3::bucket::delete::DeleteBucketError;
use crate::s3::multipart::abort::AbortUploadError;
use crate::s3::multipart::uploads::ListUploadsError;
use crate::s3::object::delete::DeleteObjectError;
use crate::s3::object::versions::ListVersionsError;
use crate::staging::offered_directory::OfferedDirectoryError;

use super::repository::{folder_entry, folder_key};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BindFolderInput {
    /// Minted by the caller so it can check the derived bucket first.
    pub folder_id: Ulid,
    pub root: String,
    pub group_id: GroupId,
    pub remote: RemoteBinding,
    pub create_bucket: bool,
    pub mode: FolderMode,
    pub propagate_deletes: bool,
    pub realm_id: RealmId,
    pub user_id: UserId,
}

/// A bucket the owner creates on a realm node without binding a folder to it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RealmBucketInput {
    pub bucket: String,
    pub group_id: GroupId,
    pub node_id: NodeId,
    pub realm_id: RealmId,
    pub user_id: UserId,
}

#[derive(Debug, Error, PartialEq)]
pub enum FolderError {
    #[error("this device already binds the maximum of {0} folders")]
    TooManyFolders(usize),
    #[error("`{0}` overlaps a folder this device already binds")]
    RootOverlaps(String),
    #[error("bucket `{0}` is already bound to another folder")]
    BucketBound(String),
    #[error("no such synced folder")]
    NotFound,
    #[error("the device store is unavailable")]
    Unavailable,
    #[error("node {0} is not a realm server")]
    NotRealmNode(NodeId),
    #[error("the bucket \"{bucket}\" does not exist on node {node}")]
    RemoteBucketMissing { node: NodeId, bucket: String },
    #[error("access to bucket \"{bucket}\" is forbidden")]
    RemoteForbidden { bucket: String },
    #[error("cannot bind bucket \"{bucket}\": {reason}")]
    RemoteBucketConflict { bucket: String, reason: String },
    #[error("node {node} is unreachable: {reason}")]
    RemoteUnreachable { node: NodeId, reason: String },
    #[error("the bucket \"{bucket}\" already exists on node {node}")]
    BucketExists { node: NodeId, bucket: String },
    #[error("the folder is still being bound")]
    StillBinding,
    #[error(transparent)]
    Offer(#[from] OfferedDirectoryError),
    #[error("a download-only folder never propagates deletions")]
    DownloadOnly,
    #[error(transparent)]
    ListVersions(#[from] ListVersionsError),
    #[error(transparent)]
    DeleteObject(#[from] DeleteObjectError),
    #[error(transparent)]
    DeleteBucket(#[from] DeleteBucketError),
    #[error(transparent)]
    ListUploads(#[from] ListUploadsError),
    #[error(transparent)]
    AbortUpload(#[from] AbortUploadError),
}

impl From<IoError> for FolderError {
    fn from(_: IoError) -> Self {
        Self::Unavailable
    }
}

/// How much of a folder still needs attention. Every counter is derived from
/// the base rows, so it always describes what the owner would see.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FolderCounters {
    pub in_sync: usize,
    pub uploading: usize,
    pub conflicts: usize,
    pub pending_replacements: usize,
    pub remote_deleted: usize,
    pub errors: usize,
}

/// One change to a folder row, decided on the row as stored.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum FolderChange {
    /// A binding the realm accepted becomes active.
    Activate,
    /// A binding keeps the reason its remote could not be confirmed.
    NoteError {
        reason: String,
        at_ms: u64,
    },
    Deleting,
    State(FolderState),
    Propagate(bool),
    /// What one reconcile pass learned; an owner change made during the pass is kept.
    Progress(Box<SyncedFolder>),
}

impl FolderChange {
    fn apply(self, current: SyncedFolder) -> Result<SyncedFolder, FolderError> {
        let binding = matches!(current.state, FolderState::Binding { .. });
        Ok(match self {
            Self::Activate if binding => SyncedFolder {
                state: FolderState::Active,
                last_error: None,
                last_error_ms: None,
                ..current
            },
            Self::NoteError { reason, at_ms } if binding => SyncedFolder {
                last_error: Some(reason),
                last_error_ms: Some(at_ms),
                ..current
            },
            Self::Activate | Self::NoteError { .. } => current,
            Self::Deleting => SyncedFolder {
                state: FolderState::Deleting,
                ..current
            },
            Self::State(state) => match current.state {
                // A folder whose cleanup is running is on its way out, not resumable.
                FolderState::Deleting => return Err(FolderError::NotFound),
                // Pausing or resuming must not skip the bucket a binding still has to confirm.
                FolderState::Binding { .. } => return Err(FolderError::StillBinding),
                _ => SyncedFolder { state, ..current },
            },
            Self::Propagate(propagate_deletes) => match current.state {
                FolderState::Deleting => return Err(FolderError::NotFound),
                _ if propagate_deletes && current.mode == FolderMode::DownloadOnly => {
                    return Err(FolderError::DownloadOnly);
                }
                _ => SyncedFolder {
                    propagate_deletes,
                    ..current
                },
            },
            Self::Progress(progress) => SyncedFolder {
                last_reconcile_ms: progress.last_reconcile_ms,
                last_error: progress.last_error,
                last_error_ms: progress.last_error_ms,
                observed_files: progress.observed_files,
                list_cursor: progress.list_cursor,
                ..current
            },
        })
    }
}

/// Rewrites one folder row from its stored value in one transaction.
#[derive(Debug, PartialEq)]
pub struct UpdateFolderOperation {
    folder_id: Ulid,
    change: Option<FolderChange>,
    changed: Option<SyncedFolder>,
}

impl UpdateFolderOperation {
    pub(super) fn new(folder_id: Ulid, change: FolderChange) -> Self {
        Self {
            folder_id,
            change: Some(change),
            changed: None,
        }
    }
}

impl Operation for UpdateFolderOperation {
    type Output = SyncedFolder;
    type Error = FolderError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<SyncedFolder>, FolderError> {
        let key = folder_key(self.folder_id);
        Ok(Next::Call(read_row(SYNCED_FOLDER_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<SyncedFolder>, FolderError> {
        if let Some(changed) = self.changed.take() {
            result.done()?;
            return Ok(Next::Done(changed));
        }
        let row = result.value()?;
        let current = row.and_then(|row| SyncedFolder::from_bytes(&row).ok());
        let current = current.ok_or(FolderError::NotFound)?;
        let change = self.change.take().ok_or(IoError::Unfinished)?;
        let changed = change.apply(current)?;
        let row = folder_entry(&changed).map_err(|_| FolderError::Unavailable)?;
        self.changed = Some(changed);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }
}

/// Reads one bound folder and hands it to the device's present owner. An account merge gives the
/// device to another account, and realm nodes take its calls only in that account's name.
#[derive(Debug, PartialEq)]
pub(super) struct OwnedFolderOperation {
    ids: (RealmId, NodeId),
    folder_id: Ulid,
    changed: Option<SyncedFolder>,
}

impl OwnedFolderOperation {
    pub(super) fn new(ids: (RealmId, NodeId), folder_id: Ulid) -> Self {
        Self {
            ids,
            folder_id,
            changed: None,
        }
    }
}

impl Operation for OwnedFolderOperation {
    type Output = SyncedFolder;
    type Error = FolderError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<SyncedFolder>, FolderError> {
        let realm = Key::from(self.ids.0.as_bytes().to_vec());
        Ok(Next::Call(IoCall::Read(vec![
            (SYNCED_FOLDER_KEYSPACE, folder_key(self.folder_id)),
            (REALM_CONFIG_KEYSPACE, realm),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<SyncedFolder>, FolderError> {
        if let Some(changed) = self.changed.take() {
            result.done()?;
            return Ok(Next::Done(changed));
        }
        let [folder, config] = values::<2>(result)?;
        let folder = folder.and_then(|bytes| SyncedFolder::from_bytes(&bytes).ok());
        let mut folder = folder.ok_or(FolderError::NotFound)?;
        let config = config.and_then(|bytes| RealmConfigDocument::from_bytes(&bytes).ok());
        let owner = (config.as_ref())
            .and_then(|config| config.node_kind(&self.ids.1))
            .and_then(|kind| kind.owner());
        match owner {
            Some(owner) if owner != folder.created_by => {
                folder.created_by = owner;
                let row = folder_entry(&folder).map_err(|_| FolderError::Unavailable)?;
                self.changed = Some(folder);
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
            _ => Ok(Next::Done(folder)),
        }
    }
}

/// Pauses or resumes one folder.
pub fn set_folder_state(folder_id: Ulid, state: FolderState) -> UpdateFolderOperation {
    UpdateFolderOperation::new(folder_id, FolderChange::State(state))
}

/// Turns the propagation of local deletions on or off for one folder.
pub fn set_propagate_deletes(folder_id: Ulid, propagate: bool) -> UpdateFolderOperation {
    UpdateFolderOperation::new(folder_id, FolderChange::Propagate(propagate))
}

/// Stores what one reconcile pass learned onto the current row, so an owner change made during
/// the pass is kept and an unbound folder is not written back.
pub(super) fn store_progress(progress: &SyncedFolder) -> UpdateFolderOperation {
    let change = FolderChange::Progress(Box::new(progress.clone()));
    UpdateFolderOperation::new(progress.folder_id, change)
}

#[cfg(test)]
mod tests;
