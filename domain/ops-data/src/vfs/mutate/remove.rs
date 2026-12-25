//! Removes one file or empty directory: the delete, the handle and reverse rows and the receipt
//! commit in one transaction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles::Held;
use super::super::path::{marker_key, split_parent};
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::recovery::{ReceiptInput, ReceiptOutcome, VfsReceiptOperation};
use super::super::{
    VfsError, head_key, head_of, live_life, name_reads, record_of, state_read, state_row,
    unexpected, vfs_call, vfs_event, watch_key,
};
use super::plan::{GuardedWriteOperation, MovePlan};
use super::{
    Scan, bucket_of, head_page, head_range, identity_present, marker_admitted, move_refusal,
    page_scan, parent_updates, scope_of, share_checked, unlink_rows,
};
use crate::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};
use crate::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectOperation, PutObjectResult, RowFence, SourceDelete,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::StorageError;
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, VFS_WATCH_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::vfs::{
    BucketScope, DirectoryWitness, FileIdentity, HandleIdentity, HandleKind, ReceiptChange,
    VfsHandleRow, VfsKey, VfsReceipt,
};
use aruna_core::types::Key;
use aruna_core::vfs_effects::{VfsEffect, VfsEvent, WitnessUpdate};
use ulid::Ulid;

/// One unlink or empty-directory removal.
#[derive(Clone, Debug, PartialEq)]
pub struct RemoveInput {
    pub context: VfsAccessContext,
    pub key: String,
    pub kind: HandleKind,
    pub handle_id: Option<u64>,
    /// The identity the caller resolved; another life or token refuses the removal.
    pub identity: HandleIdentity,
    /// The shared instance whose opens survive the unlink on their own bytes.
    pub instance_id: Option<u64>,
    pub attempt_id: Ulid,
}

/// Removes one file or one empty directory. The delete, the detached or retired handle, the
/// reverse row, the old cookie position and the receipt commit in one transaction; surviving
/// opens keep reading their own bytes until the last close.
#[derive(Debug, PartialEq)]
pub struct VfsRemoveOperation {
    input: RemoveInput,
    step: RemoveStep,
    grant: Option<VfsGrant>,
    held: Held,
    begun: bool,
    unknown: bool,
    now_ms: u64,
    ids: aruna_core::id_mint::IdMint,
    /// The prepared write of the source parent's marker, used when it is admitted.
    marker: Option<PutObjectConfig>,
    /// The caller may not write the parent marker, so an implicit parent may not lose a child.
    refused: bool,
    /// The removal commits as the marker's put with the target's delete marker.
    pub(super) joint: bool,
    probe_after: Option<Key>,
    /// What the directories that rested on the target rest on instead.
    updates: Vec<WitnessUpdate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RemoveStep {
    Authorize,
    Marker,
    Permit,
    Share,
    Staged,
    Probe,
    Rows,
    Change,
    Synced,
    Receipt,
}

type RemoveTurn = Result<Next<()>, VfsError>;

impl Operation for VfsRemoveOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> RemoveTurn {
        let bucket = bucket_of(&self.input.context)?;
        let target = self.target();
        let request = VfsRequest::new(VfsAccess::Delete, &bucket, Some(&target));
        let call = authorize_call(&self.input.context, request);
        self.call(RemoveStep::Authorize, call)
    }

    fn next(&mut self, result: IoResult) -> RemoveTurn {
        match self.step {
            RemoveStep::Authorize => {
                self.grant = Some(grant_of(result)?);
                match self
                    .marker
                    .as_ref()
                    .map(|config| config.request.key.clone())
                {
                    Some(marker) => {
                        let bucket = bucket_of(&self.input.context)?;
                        let mut request = VfsRequest::new(VfsAccess::Put, &bucket, Some(&marker));
                        request.length = Some(0);
                        let call = authorize_call(&self.input.context, request);
                        self.call(RemoveStep::Marker, call)
                    }
                    None => self.permit(),
                }
            }
            RemoveStep::Marker => {
                // A refused marker is needed only when the parent has no live marker yet.
                self.refused = !marker_admitted(result)?;
                self.permit()
            }
            RemoveStep::Permit => {
                self.held.permit_taken(result)?;
                let (scope, key) = (self.scope()?, self.input.key.clone());
                let lookup = VfsEffect::LookupInstance { scope, key };
                self.call(RemoveStep::Share, vfs_call(lookup))
            }
            RemoveStep::Share => {
                // A final delete of a close keeps its obligation on this error and comes back.
                let saving = VfsError::Unavailable("the file is being saved".to_string());
                share_checked(result, false, saving)?;
                if self.input.kind == HandleKind::File {
                    return self.read_rows();
                }
                let (scope, prefix) = (self.scope()?, marker_key(&self.input.key));
                let list = VfsEffect::ListStaged {
                    scope,
                    prefix,
                    after: None,
                    limit: Some(1),
                };
                self.call(RemoveStep::Staged, vfs_call(list))
            }
            RemoveStep::Staged => self.staged_read(result),
            RemoveStep::Probe => self.probed(result),
            RemoveStep::Rows => self.rows_read(result),
            RemoveStep::Change => self.changed(result),
            RemoveStep::Synced => {
                result.done()?;
                self.finalize()
            }
            RemoveStep::Receipt => {
                let outcome = result.child::<ReceiptOutcome, VfsError>()??;
                (self.begun, self.unknown) = (false, false);
                match outcome {
                    ReceiptOutcome::Applied { .. } => Ok(Next::Then {
                        output: (),
                        calls: self.held.release(),
                    }),
                    ReceiptOutcome::RolledBack => Err(VfsError::Conflict),
                }
            }
        }
    }

    /// An attempt whose outcome is unknown stays registered until its receipt is resolved.
    fn abort(&mut self) -> Vec<IoCall> {
        let resolved = (self.begun && !self.unknown).then_some(self.input.attempt_id);
        self.held.abandon(resolved)
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = aruna_core::id_mint::IdMint::new(entropy);
    }
}

impl VfsRemoveOperation {
    pub fn new(input: RemoveInput) -> Self {
        Self {
            input,
            step: RemoveStep::Authorize,
            grant: None,
            held: Held::default(),
            begun: false,
            unknown: false,
            now_ms: 0,
            ids: aruna_core::id_mint::IdMint::default(),
            marker: None,
            refused: false,
            joint: false,
            probe_after: None,
            updates: Vec::new(),
        }
    }

    /// The zero-length write of the parent marker `p/`, which the removal creates in its own
    /// transaction when it removes the last child of an implicit directory `p`.
    pub fn with_parent_marker(mut self, put: PutObjectConfig) -> Self {
        self.marker = Some(put);
        self
    }

    fn call(&mut self, step: RemoveStep, call: IoCall) -> RemoveTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn scope(&self) -> Result<BucketScope, VfsError> {
        scope_of(&self.input.context, self.grant.as_ref())
    }

    /// The key whose head the removal deletes: the file, or the directory's marker.
    fn target(&self) -> String {
        match self.input.kind {
            HandleKind::File => self.input.key.clone(),
            HandleKind::Directory => marker_key(&self.input.key),
        }
    }

    /// A directory with any staged name below it is not empty.
    fn staged_read(&mut self, result: IoResult) -> RemoveTurn {
        let entries = match vfs_event(result)? {
            VfsEvent::StagedList { entries, .. } => entries,
            other => return Err(unexpected(&other)),
        };
        let below = marker_key(&self.input.key);
        if entries.iter().any(|entry| entry.key.starts_with(&below)) {
            return Err(VfsError::NotEmpty);
        }
        self.probe()
    }

    fn probe(&mut self) -> RemoveTurn {
        let bucket = bucket_of(&self.input.context)?;
        let below = marker_key(&self.input.key);
        let call = head_page(&bucket, &below, self.probe_after.clone())?;
        self.call(RemoveStep::Probe, call)
    }

    /// Hidden S3 descendants still make a directory nonempty; only the marker may be live.
    fn probed(&mut self, result: IoResult) -> RemoveTurn {
        let marker = head_key(&bucket_of(&self.input.context)?, &self.target())?;
        match page_scan(result, &marker)? {
            Scan::Live => Err(VfsError::NotEmpty),
            Scan::More(after) => {
                self.probe_after = Some(after);
                self.probe()
            }
            Scan::Empty => self.read_rows(),
        }
    }

    /// The parent marker key of a non-root parent, read when a marker write is prepared or a
    /// committed removal may take the last route to an implicit parent.
    fn marker_needed(&self) -> Option<String> {
        let (parent, _) = split_parent(&self.input.key)?;
        let committed = !matches!(
            self.input.identity,
            HandleIdentity::File(FileIdentity::Unpublished { .. })
        );
        let prepared =
            (self.marker.as_ref()).is_some_and(|config| config.request.key == marker_key(parent));
        (!parent.is_empty() && (committed || prepared)).then(|| marker_key(parent))
    }

    /// The prepared parent marker write, when admitted and the parent is a directory.
    fn marker_write(&mut self) -> Option<PutObjectConfig> {
        let (parent, _) = split_parent(&self.input.key)?;
        let config = self.marker.take().filter(|_| !self.refused)?;
        let fits = !parent.is_empty() && config.request.key == marker_key(parent);
        fits.then_some(config)
    }

    /// The receipt, handle and reverse rows, the target's head and watch rows, and any parent
    /// marker head.
    fn read_rows(&mut self) -> RemoveTurn {
        let scope = self.scope()?;
        let mut keys = vec![VfsKey::Receipt(self.input.attempt_id)];
        if let Some(handle_id) = self.input.handle_id {
            keys.push(VfsKey::Handle(scope.clone(), handle_id));
            keys.push(VfsKey::Name(scope.clone(), self.input.key.clone()));
        }
        let IoCall::Read(mut reads) = state_read(&keys)? else {
            return Err(VfsError::Conflict);
        };
        reads.extend(name_reads(&scope.bucket, &self.target())?);
        if let Some(marker) = self.marker_needed() {
            reads.push((BLOB_HEAD_KEYSPACE, head_key(&scope.bucket, &marker)?));
        }
        self.call(RemoveStep::Rows, IoCall::Read(reads))
    }

    /// Builds the one transaction of the removal from the rows as they were read.
    fn rows_read(&mut self, result: IoResult) -> RemoveTurn {
        let mut values = result.values()?;
        let parent_marker = self.marker_needed();
        let parent_row = parent_marker.as_ref().and_then(|_| values.pop().flatten());
        let (watch, head) = (values.pop().flatten(), values.pop().flatten());
        if values.first().is_some_and(Option::is_some) {
            return Err(VfsError::Conflict);
        }
        let scope = self.scope()?;
        let target = self.target();
        if !identity_present(&self.input.identity, head.as_ref(), watch.as_ref())? {
            return Err(VfsError::StaleHandle);
        }
        let mut plan = MovePlan::default();
        plan.guard(&VfsKey::Receipt(self.input.attempt_id), None)?;
        if let Some(handle_id) = self.input.handle_id {
            let row = values.get(1).cloned().flatten();
            let name = values.get(2).cloned().flatten();
            plan.guard(&VfsKey::Handle(scope.clone(), handle_id), row.clone())?;
            plan.guard(
                &VfsKey::Name(scope.clone(), self.input.key.clone()),
                name.clone(),
            )?;
            if let Some(VfsHandleRow::Live(live)) = record_of::<VfsHandleRow>(row.as_ref())? {
                let open = self.input.instance_id.is_some();
                let (rows, gone) =
                    unlink_rows(&scope, handle_id, &live, open, self.now_ms, name.as_ref())?;
                plan.writes.extend(rows);
                plan.deletes.extend(gone);
            }
        }
        let committed = !matches!(
            self.input.identity,
            HandleIdentity::File(FileIdentity::Unpublished { .. })
        );
        let parent_life = live_life(head_of(parent_row.as_ref())?.as_ref());
        let parent_live = parent_life.is_some();
        // The last route to an implicit parent never goes without its admitted marker.
        if committed && !parent_live && self.refused && parent_marker.is_some() {
            return Err(VfsError::Denied);
        }
        let mut marker = self.marker_write().filter(|_| committed && !parent_live);
        // Without a prepared marker the caller retries with one; the parent never just goes.
        if committed && !parent_live && parent_marker.is_some() && marker.is_none() {
            return Err(VfsError::Conflict);
        }
        let marker_life = self.ids.mint(self.now_ms);
        let kept = parent_life.or(marker.as_ref().map(|_| marker_life));
        let gone = live_life(head_of(head.as_ref())?.as_ref());
        if let (Some(gone), Some(kept)) = (gone, parent_marker.clone().zip(kept)) {
            self.updates = parent_updates(&(target.clone(), gone), &[kept]);
        }
        if committed
            && parent_live
            && let Some(key) = parent_marker
        {
            plan.guards.push((
                BLOB_HEAD_KEYSPACE,
                head_key(&scope.bucket, &key)?,
                parent_row,
            ));
        }
        let marker_version = (marker.as_mut()).map(|config| {
            *config
                .preassigned_version_id
                .get_or_insert(self.input.attempt_id)
        });
        let receipt = VfsReceipt {
            attempt_id: self.input.attempt_id,
            scope: scope.clone(),
            created_at_ms: self.now_ms,
            change: ReceiptChange::Remove {
                key: self.input.key.clone(),
                marker_version,
                handle_id: self.input.handle_id,
            },
        };
        plan.writes.push(state_row(
            &VfsKey::Receipt(self.input.attempt_id),
            &receipt,
        )?);
        self.begun = true;
        let seed = self.input.attempt_id.to_bytes();
        match self.input.identity.clone() {
            HandleIdentity::File(FileIdentity::Unpublished { .. }) => {
                let heads = BLOB_HEAD_KEYSPACE;
                let watches = VFS_WATCH_KEYSPACE;
                plan.guards
                    .push((heads, head_key(&scope.bucket, &target)?, head));
                plan.guards
                    .push((watches, watch_key(&scope.bucket, &target)?, watch));
                plan.deletes
                    .push((watches, watch_key(&scope.bucket, &target)?));
                let change = GuardedWriteOperation::new(plan);
                self.call(RemoveStep::Change, IoCall::retry(change, &seed))
            }
            HandleIdentity::File(FileIdentity::Committed { life_id })
            | HandleIdentity::Directory(DirectoryWitness::Marker { life_id }) => {
                let mut fence = RowFence::new(plan.guards, Vec::new())
                    .with_writes(plan.writes)
                    .with_deletes(plan.deletes);
                // The directory must still be empty when the delete commits.
                if self.input.kind == HandleKind::Directory {
                    let own = head_key(&scope.bucket, &target)?;
                    let below = marker_key(&self.input.key);
                    let range = head_range(&scope.bucket, &below, Some(own))?;
                    fence = fence.with_range_guards(vec![range]);
                }
                let grant = self.grant.clone().ok_or(VfsError::Denied)?;
                if let Some(config) = marker {
                    let source = SourceDelete {
                        key: target,
                        expected_life: Some(life_id),
                        expected_version: head_of(head.as_ref())?.map(|head| head.version_id),
                        deleted_by: grant.owner,
                        marker_version: self.ids.mint(self.now_ms),
                    };
                    let put = PutObjectOperation::new(config)
                        .with_bucket_guard(grant.bucket.clone())
                        .with_preserve_envelope(true)
                        .with_life(marker_life)
                        .with_expected_life(None)
                        .with_source_delete(source)
                        .with_row_fence(fence);
                    self.joint = true;
                    return self.call(RemoveStep::Change, IoCall::child(put));
                }
                let input = delete_input(&self.input.context, &grant, &target)?;
                let delete = DeleteObjectOperation::new(input)
                    .with_expected_life(Some(life_id))
                    .with_row_fence(fence);
                self.call(RemoveStep::Change, IoCall::child(delete))
            }
            // A directory without a marker exists only through children, so it is not empty.
            HandleIdentity::Directory(_) => Err(VfsError::NotEmpty),
        }
    }

    /// A definite refusal ends the removal; an unknown outcome is settled by the receipt.
    fn changed(&mut self, result: IoResult) -> RemoveTurn {
        let refused = match &self.input.identity {
            HandleIdentity::File(FileIdentity::Unpublished { .. }) => {
                match result.child::<(), VfsError>()? {
                    Ok(()) => None,
                    Err(VfsError::Conflict) => Some(VfsError::Conflict),
                    Err(_) => None,
                }
            }
            _ if self.joint => match result.child::<PutObjectResult, PutObjectError>()? {
                Ok(_) => None,
                Err(error) => move_refusal(&error),
            },
            _ => match result.child::<DeleteObjectResult, DeleteObjectError>()? {
                Ok(_) => None,
                Err(error) => delete_refusal(&error),
            },
        };
        if let Some(refused) = refused {
            return Err(refused);
        }
        self.unknown = true;
        self.call(RemoveStep::Synced, IoCall::Sync)
    }

    fn finalize(&mut self) -> RemoveTurn {
        let input = ReceiptInput {
            scope: self.scope()?,
            attempt_id: self.input.attempt_id,
            instance_id: self.input.instance_id,
            updates: std::mem::take(&mut self.updates),
            logical_size: None,
            expected_edit: None,
        };
        self.call(
            RemoveStep::Receipt,
            IoCall::child(VfsReceiptOperation::new(input)),
        )
    }
}

impl VfsRemoveOperation {
    fn permit(&mut self) -> RemoveTurn {
        let scope = self.scope()?;
        self.call(
            RemoveStep::Permit,
            vfs_call(VfsEffect::AcquirePermit { scope }),
        )
    }
}

/// The delete of one exact key as the admitted caller.
fn delete_input(
    context: &VfsAccessContext,
    grant: &VfsGrant,
    key: &str,
) -> Result<DeleteObjectInput, VfsError> {
    Ok(DeleteObjectInput {
        bucket: bucket_of(context)?,
        key: key.to_string(),
        version_id: None,
        group_id: grant.bucket.group_id,
        realm_id: context.realm_id,
        node_id: context.node_id,
        deleted_by: grant.owner,
    })
}

/// A definite refusal of a delete; `None` when the commit may have happened.
fn delete_refusal(error: &DeleteObjectError) -> Option<VfsError> {
    match error {
        DeleteObjectError::VersionChanged
        | DeleteObjectError::FenceTaken
        | DeleteObjectError::StorageError(StorageError::TransactionConflict) => {
            Some(VfsError::Conflict)
        }
        DeleteObjectError::NoSuchVersion => Some(VfsError::StaleHandle),
        DeleteObjectError::StorageError(_) => None,
        other => Some(VfsError::Storage(other.to_string())),
    }
}
