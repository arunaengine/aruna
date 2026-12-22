//! Opens and byte access of one shared file instance: open and create, exact-version reads,
//! staged writes and resizes, durable NFS checkpoints, byte-range locks and instance queries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod commit;
mod locks;
mod open;
mod read;
mod write;

pub use commit::{CommitInput, VfsCommitOperation};
pub use locks::{
    DispositionInput, LockInput, LockOutcome, LockRequest, VfsDispositionOperation,
    VfsLockOperation,
};
pub use open::{OpenInput, OpenResult, VfsOpenOperation};
pub use read::{ReadInput, ReadResult, VfsReadOperation};
pub use write::{StageChange, VfsTruncateOperation, VfsWriteOperation, WriteInput, WriteResult};

use super::policy::{VfsAccessContext, VfsGrant};
use super::{CHUNK_BYTES, VfsError, unexpected, vfs_call, vfs_event};
use crate::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::BlobError;
use aruna_core::events::BlobEvent;
use aruna_core::operation::Operation;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_core::structs::storage::vfs::{BucketScope, DetachReason};
use aruna_core::vfs_effects::{
    ByteRange, InstanceSummary, ShareMode, VfsEffect, VfsEvent, VfsFailure,
};
use ulid::Ulid;

/// How durable a write must be before it is acknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteStable {
    Unstable,
    DataSync,
    FileSync,
}

/// A failed exact-version read as the file server error it means.
pub(crate) fn read_error(error: GetObjectError) -> VfsError {
    match error {
        GetObjectError::NoSuchKey
        | GetObjectError::NoSuchVersion
        | GetObjectError::DeleteMarker => VfsError::StaleHandle,
        GetObjectError::PendingContent(_) | GetObjectError::Abe(_) => VfsError::KeyRequired,
        GetObjectError::GovernedUnavailable | GetObjectError::HolderAccessDenied => {
            VfsError::Denied
        }
        // Neither other bytes in a linked file nor a missing backend are cleared by a retry.
        error @ (GetObjectError::FileChanged | GetObjectError::BackendMissing(_)) => {
            VfsError::Storage(error.to_string())
        }
        // A quarantined copy fails closed inside the read; its refusal names it.
        other => match other.to_string() {
            text if text.to_ascii_lowercase().contains("quarantin") => VfsError::Quarantined,
            text => VfsError::Unavailable(text),
        },
    }
}

/// One exact-version range read of `[start, start + length)` for `grant`'s caller.
pub(crate) fn range_read(
    context: &VfsAccessContext,
    grant: &VfsGrant,
    key: &str,
    version_id: Ulid,
    range: ByteRange,
) -> IoCall {
    let end = range.offset + range.length.max(1) - 1;
    let input = GetObjectInput {
        bucket: (context.bucket_scope()).map_or_else(String::new, |(bucket, _)| bucket.to_string()),
        key: key.to_string(),
        version_id: Some(version_id),
        range: Some(ObjectRangeRequest::StartEnd {
            start: range.offset,
            end,
        }),
        group_id: grant.bucket.group_id,
        user_identity: grant.access.user_identity,
        realm_id: context.realm_id,
        node_id: context.node_id,
    };
    let restrictions = grant.access.path_restrictions.clone();
    IoCall::child(GetObjectOperation::new(input).with_restrictions(restrictions))
}

/// The stream of a range read, collected in memory up to the requested length; an empty or
/// past-the-end range reads as nothing.
pub(crate) fn collect_call(result: IoResult, length: u64) -> Result<Option<IoCall>, VfsError> {
    match result.child::<GetObjectResult, GetObjectError>()? {
        Ok(read) => {
            let collect = BlobEffect::CollectStream {
                blob: read.blob,
                limit: Some(length),
            };
            Ok(Some(Effect::blob(collect).into()))
        }
        Err(GetObjectError::InvalidRange) => Ok(None),
        Err(error) => Err(read_error(error)),
    }
}

/// The bytes a `CollectStream` answered.
pub(crate) fn collected(result: IoResult) -> Result<Vec<u8>, VfsError> {
    // A collected stream keeps only its error's text; a changed linked file still fails for good.
    let changed = BlobError::FileChanged.to_string();
    match result.blob()? {
        BlobEvent::StreamCollected { bytes: Ok(bytes) } => Ok(bytes),
        BlobEvent::StreamCollected { bytes: Err(reason) } if reason == changed => {
            Err(read_error(GetObjectError::FileChanged))
        }
        BlobEvent::StreamCollected { bytes: Err(reason) } => Err(VfsError::Unavailable(reason)),
        BlobEvent::StreamTooLarge { .. } => Err(VfsError::Conflict),
        other => Err(VfsError::Unavailable(format!(
            "unexpected blob answer {other:?}"
        ))),
    }
}

/// The chunks of `ranges`, each at most [`CHUNK_BYTES`], in order.
pub fn chunked(ranges: &[ByteRange]) -> Vec<ByteRange> {
    let mut chunks = Vec::new();
    for range in ranges {
        let mut offset = range.offset;
        let end = range.offset.saturating_add(range.length);
        while offset < end {
            let length = (end - offset).min(CHUNK_BYTES);
            chunks.push(ByteRange { offset, length });
            offset += length;
        }
    }
    chunks
}

/// Identifies a live shared instance by exact key, durable NFS handle id or instance id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstanceTarget {
    Key(String),
    Handle(u64),
    Instance(u64),
}

/// Looks up one live or detached shared instance without issuing raw VFS effects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LookupInstanceOperation {
    scope: BucketScope,
    target: InstanceTarget,
}

impl LookupInstanceOperation {
    pub fn new(scope: BucketScope, target: InstanceTarget) -> Self {
        Self { scope, target }
    }
}

impl Operation for LookupInstanceOperation {
    type Output = Option<InstanceSummary>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<InstanceSummary>>, VfsError> {
        let effect = match &self.target {
            InstanceTarget::Key(key) => VfsEffect::LookupInstance {
                scope: self.scope.clone(),
                key: key.clone(),
            },
            InstanceTarget::Handle(handle_id) => VfsEffect::LookupHandle {
                scope: self.scope.clone(),
                handle_id: *handle_id,
            },
            InstanceTarget::Instance(instance_id) => VfsEffect::LookupById {
                scope: self.scope.clone(),
                instance_id: *instance_id,
            },
        };
        Ok(Next::Call(vfs_call(effect)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<InstanceSummary>>, VfsError> {
        match vfs_event(result)? {
            VfsEvent::Instance(summary) => Ok(Next::Done(summary)),
            other => Err(unexpected(&other)),
        }
    }
}

/// Moves the open instance of one handle off its name; `None` when no instance holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DetachInstanceOperation {
    scope: BucketScope,
    handle_id: u64,
    instance_id: Option<u64>,
    reason: DetachReason,
}

impl DetachInstanceOperation {
    pub fn new(
        scope: BucketScope,
        handle_id: u64,
        instance_id: Option<u64>,
        reason: DetachReason,
    ) -> Self {
        Self {
            scope,
            handle_id,
            instance_id,
            reason,
        }
    }
}

impl Operation for DetachInstanceOperation {
    type Output = Option<InstanceSummary>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<InstanceSummary>>, VfsError> {
        Ok(Next::Call(vfs_call(VfsEffect::DetachInstance {
            scope: self.scope.clone(),
            handle_id: self.handle_id,
            instance_id: self.instance_id,
            reason: self.reason,
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<InstanceSummary>>, VfsError> {
        match vfs_event(result) {
            Ok(VfsEvent::Instance(summary)) => Ok(Next::Done(summary)),
            Err(VfsError::Vfs(VfsFailure::NotFound)) => Ok(Next::Done(None)),
            Ok(other) => Err(unexpected(&other)),
            Err(error) => Err(error),
        }
    }
}

/// Changes the share reservation of one open after the adapter checks every other open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateShareOperation {
    scope: BucketScope,
    open_id: Ulid,
    share: ShareMode,
}

impl UpdateShareOperation {
    pub fn new(scope: BucketScope, open_id: Ulid, share: ShareMode) -> Self {
        Self {
            scope,
            open_id,
            share,
        }
    }
}

impl Operation for UpdateShareOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<()>, VfsError> {
        Ok(Next::Call(vfs_call(VfsEffect::UpdateShare {
            scope: self.scope.clone(),
            open_id: self.open_id,
            share: self.share,
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, VfsError> {
        match vfs_event(result)? {
            VfsEvent::Done => Ok(Next::Done(())),
            other => Err(unexpected(&other)),
        }
    }
}

/// Sampled change counters together with the head-observer sequence token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeSnapshot {
    pub sequence: u64,
    pub values: Vec<u64>,
}

/// Samples current boot-fenced change counters for a set of keys without raw VFS effects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadChangeOperation {
    scope: BucketScope,
    keys: Vec<String>,
}

impl ReadChangeOperation {
    pub fn new(scope: BucketScope, keys: Vec<String>) -> Self {
        Self { scope, keys }
    }
}

impl Operation for ReadChangeOperation {
    type Output = ChangeSnapshot;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<ChangeSnapshot>, VfsError> {
        Ok(Next::Call(vfs_call(VfsEffect::ReadChange {
            scope: self.scope.clone(),
            keys: self.keys.clone(),
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<ChangeSnapshot>, VfsError> {
        match vfs_event(result)? {
            VfsEvent::ChangeSnapshot { sequence, values } => {
                Ok(Next::Done(ChangeSnapshot { sequence, values }))
            }
            other => Err(unexpected(&other)),
        }
    }
}

#[cfg(test)]
mod tests;
