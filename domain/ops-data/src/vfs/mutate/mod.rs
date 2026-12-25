//! Namespace changes through the file servers: directory markers, rename and unlink. Holds the
//! checks they share and the handle, name and receipt rows their transactions commit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod mkdir;
mod plan;
mod remove;
mod rename;

pub use mkdir::{MkdirInput, VfsMkdirOperation};
pub(crate) use plan::{GuardedWriteOperation, MovePlan};
pub use remove::{RemoveInput, VfsRemoveOperation};
pub use rename::{JOINT_MOVE, RenameInput, VfsRenameOperation};

use super::handles::{position_key, retire_rows};
use super::path::{ancestors, marker_key, split_parent};
use super::policy::{VfsAccessContext, VfsGrant, grant_of};
use super::publish::refusal;
use super::{
    STATE_PAGE, VfsError, head_key, head_of, record_of, state_delete, state_key, state_row,
    token_of, unexpected, vfs_event, watch_key, watch_row,
};
use crate::s3::object::put::{PutObjectError, RangeGuard};
use aruna_core::calls::{IoCall, IoResult};
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, NFS_STATE_KEYSPACE, VFS_WATCH_KEYSPACE};
use aruna_core::structs::storage::blob::{BlobHeadKey, CurrentVersionPointer};
use aruna_core::structs::storage::vfs::{
    BucketScope, DetachReason, DirectoryWitness, FileIdentity, HandleIdentity, HandleKind,
    LiveHandle, ReceiptChange, RetireReason, StageBase, VfsHandleRow, VfsKey, VfsReceipt,
    decode_handle_id, encode_handle_id,
};
use aruna_core::types::{Key, Value};
use aruna_core::vfs_effects::{InstanceSummary, VfsEvent, WitnessUpdate};
use ulid::Ulid;

fn bucket_of(context: &VfsAccessContext) -> Result<String, VfsError> {
    let bucket = context.bucket_scope().ok_or(VfsError::Denied)?.0;
    Ok(bucket.to_string())
}

fn scope_of(context: &VfsAccessContext, grant: Option<&VfsGrant>) -> Result<BucketScope, VfsError> {
    let grant = grant.ok_or(VfsError::Denied)?;
    Ok(BucketScope::new(bucket_of(context)?, grant.incarnation))
}

/// Whether an authorization admitted the marker write; only a denial leaves it out.
fn marker_admitted(result: IoResult) -> Result<bool, VfsError> {
    match grant_of(result) {
        Ok(_) => Ok(true),
        Err(VfsError::Denied) => Ok(false),
        Err(error) => Err(error),
    }
}

/// What one head page below a directory holds besides its own marker.
enum Scan {
    Live,
    /// Only delete markers so far; the probe goes on after this key.
    More(Key),
    Empty,
}

/// Reads one head page below a directory, paging on through delete markers.
fn page_scan(result: IoResult, own: &Key) -> Result<Scan, VfsError> {
    let (rows, next) = result.page()?;
    let live = rows.iter().any(|(key, value)| {
        let head = CurrentVersionPointer::from_bytes(value.as_ref());
        key != own && head.is_ok_and(|head| head.life_id.is_some())
    });
    let full = rows.len() >= STATE_PAGE;
    match (live, rows.last(), next) {
        (true, _, _) => Ok(Scan::Live),
        (false, Some((last, _)), Some(_)) if full => Ok(Scan::More(last.clone())),
        _ => Ok(Scan::Empty),
    }
}

/// One page of raw heads below the directory `below`, after `after` when given.
fn head_page(bucket: &str, below: &str, after: Option<Key>) -> Result<IoCall, VfsError> {
    Ok(IoCall::Page {
        space: BLOB_HEAD_KEYSPACE,
        prefix: BlobHeadKey::object_prefix(bucket, below)?.into(),
        after,
        limit: STATE_PAGE,
    })
}

/// An open whose holders do not all share delete access refuses a removal or a move; an SMB
/// handle that is the sole open on the file may still rename itself. A file that is being saved
/// answers `saving`, since the save commits under the name it started with.
fn share_checked(
    result: IoResult,
    own_smb: bool,
    saving: VfsError,
) -> Result<Option<InstanceSummary>, VfsError> {
    match vfs_event(result)? {
        VfsEvent::Instance(Some(summary))
            if !summary.allows_delete && !(own_smb && summary.open_count <= 1) =>
        {
            Err(VfsError::ShareViolation)
        }
        VfsEvent::Instance(Some(summary)) if summary.saving => Err(saving),
        VfsEvent::Instance(found) => Ok(found),
        other => Err(unexpected(&other)),
    }
}

/// The head range below `prefix` of `bucket`, which must hold no live head but `exclude`.
fn head_range(bucket: &str, prefix: &str, exclude: Option<Key>) -> Result<RangeGuard, VfsError> {
    Ok(RangeGuard {
        key_space: BLOB_HEAD_KEYSPACE,
        prefix: BlobHeadKey::object_prefix(bucket, prefix)?.into(),
        exclude_key: exclude,
    })
}

/// A definite refusal of a joint put and delete; `None` when the commit may have happened.
fn move_refusal(error: &PutObjectError) -> Option<VfsError> {
    match error {
        PutObjectError::ObjectExists => Some(VfsError::Exists),
        other => refusal(other),
    }
}

/// Whether the target rows still hold the identity the caller resolved.
fn identity_present(
    identity: &HandleIdentity,
    head: Option<&Value>,
    watch: Option<&Value>,
) -> Result<bool, VfsError> {
    let (head, token) = (head_of(head)?, token_of(watch)?);
    Ok(super::handles::identity_holds(
        identity,
        head.as_ref(),
        token,
    ))
}

/// A live object by its head key and life.
type LiveObject = (String, Ulid);

/// Every directory above `gone` that rests on it takes the first object of `left` below it.
fn parent_updates(gone: &LiveObject, left: &[LiveObject]) -> Vec<WitnessUpdate> {
    let mut updates = Vec::new();
    for key in ancestors(&gone.0) {
        let below = marker_key(&key);
        if let Some(kept) = left.iter().find(|(kept, _)| kept.starts_with(&below)) {
            updates.push(WitnessUpdate {
                handle_id: None,
                witness: witness_of(&below, kept),
                replaced: Some(witness_of(&below, gone)),
                key,
            });
        }
    }
    updates
}

/// How a live object proves the directory whose marker key is `marker`.
fn witness_of(marker: &str, (key, life_id): &LiveObject) -> DirectoryWitness {
    let (key, life_id) = (key.clone(), *life_id);
    match key == marker {
        true => DirectoryWitness::Marker { life_id },
        false => DirectoryWitness::Descendant { key, life_id },
    }
}

/// The handle rows of an unlink: an instance with opens stays readable as detached, any other
/// handle retires as stale; the reverse row goes and the cookie keeps its old position.
pub(crate) fn unlink_rows(
    scope: &BucketScope,
    handle_id: u64,
    live: &LiveHandle,
    open: bool,
    now_ms: u64,
    name: Option<&Value>,
) -> Result<super::StateChanges, VfsError> {
    let (mut writes, deletes) =
        retire_rows(scope, handle_id, live, RetireReason::Stale, now_ms, name)?;
    if open {
        let mut detached = live.clone();
        detached.detached = Some(DetachReason::Unlinked);
        let row = VfsHandleRow::Live(detached);
        writes[0] = state_row(&VfsKey::Handle(scope.clone(), handle_id), &row)?;
    }
    Ok((writes, deletes))
}

/// The one transaction that moves an unpublished file to a fresh destination token. `rows`
/// are as read: source head and watch, destination head, watch and marker, the receipt, both
/// reverse rows and the source handle row.
pub(crate) fn unpublished_move(
    input: &RenameInput,
    scope: &BucketScope,
    rows: &[Option<Value>],
    token: Ulid,
    now_ms: u64,
) -> Result<MovePlan, VfsError> {
    let (from, to) = (input.from.clone(), input.to.clone());
    let at = |index: usize| rows.get(index).cloned().flatten();
    let head = head_of(at(2).as_ref())?;
    let predecessor = head.as_ref().map(|head| head.version_id);
    let heads = BLOB_HEAD_KEYSPACE;
    let watches = VFS_WATCH_KEYSPACE;
    let mut plan = MovePlan::default();
    for (index, (key, watch)) in [(&from, false), (&from, true), (&to, false), (&to, true)]
        .into_iter()
        .enumerate()
    {
        let (space, row) = match watch {
            true => (watches, watch_key(&scope.bucket, key)?),
            false => (heads, head_key(&scope.bucket, key)?),
        };
        plan.guards.push((space, row, at(index)));
    }
    plan.guard(&VfsKey::Receipt(input.attempt_id), None)?;
    plan.guard(&VfsKey::Name(scope.clone(), from.clone()), at(6))?;
    plan.guard(&VfsKey::Name(scope.clone(), to.clone()), at(7))?;
    plan.deletes
        .push((watches, watch_key(&scope.bucket, &from)?));
    plan.writes.push(watch_row(&scope.bucket, &to, token)?);
    let identity = HandleIdentity::File(FileIdentity::Unpublished { token, predecessor });
    let displaced = moved_handle(&mut plan, input, scope, rows, identity, now_ms)?;
    if let Some(stage) = input.stage.clone() {
        let key = super::stage_key(scope, &stage);
        plan.guard(
            &key,
            Some(Value::from(
                aruna_core::structs::storage::vfs::VfsRecord::to_bytes(&stage)?,
            )),
        )?;
        let mut moved = stage;
        moved.key = to.clone();
        moved.base =
            aruna_core::structs::storage::vfs::StageBase::Unpublished { token, predecessor };
        moved.updated_at_ms = now_ms;
        plan.writes.push(state_row(&key, &moved)?);
    }
    let receipt = VfsReceipt {
        attempt_id: input.attempt_id,
        scope: scope.clone(),
        created_at_ms: now_ms,
        change: ReceiptChange::UnpublishedRename {
            from,
            to,
            token,
            handle_id: input.handle_id,
            displaced,
        },
    };
    plan.writes
        .push(state_row(&VfsKey::Receipt(input.attempt_id), &receipt)?);
    Ok(plan)
}

/// The rows of a committed move besides its put, and the destination handle it displaces.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct CommittedMove {
    pub rows: MovePlan,
    pub displaced: Option<u64>,
}

/// The nfs rows a file or marker directory move commits in its put: the moved handle under the
/// destination version and life, reverse rows, stage and receipt; an unpublished source's token
/// and stage row go with it. `rows` are as [`unpublished_move`] reads them.
pub(crate) fn committed_move(
    input: &RenameInput,
    scope: &BucketScope,
    rows: &[Option<Value>],
    (version_id, life_id): (Ulid, Ulid),
    now_ms: u64,
) -> Result<CommittedMove, VfsError> {
    let (from, to) = (input.from.clone(), input.to.clone());
    let at = |index: usize| rows.get(index).cloned().flatten();
    let mut plan = MovePlan::default();
    // A staged destination name is displaced; its token goes with the head write.
    let watch = watch_key(&scope.bucket, &to)?;
    plan.guards.push((VFS_WATCH_KEYSPACE, watch, at(3)));
    plan.guard(&VfsKey::Receipt(input.attempt_id), None)?;
    plan.guard(&VfsKey::Name(scope.clone(), from.clone()), at(6))?;
    plan.guard(&VfsKey::Name(scope.clone(), to.clone()), at(7))?;
    let identity = match input.kind {
        HandleKind::File => HandleIdentity::File(FileIdentity::Committed { life_id }),
        HandleKind::Directory => HandleIdentity::Directory(DirectoryWitness::Marker { life_id }),
    };
    let displaced = moved_handle(&mut plan, input, scope, rows, identity, now_ms)?;
    let stage = input
        .stage
        .clone()
        .filter(|_| input.kind == HandleKind::File);
    let stage_id = stage.as_ref().map(|stage| stage.stage_id);
    if let HandleIdentity::File(FileIdentity::Unpublished { .. }) = input.identity {
        let heads = BLOB_HEAD_KEYSPACE;
        let watches = VFS_WATCH_KEYSPACE;
        let source_watch = watch_key(&scope.bucket, &from)?;
        plan.guards
            .push((heads, head_key(&scope.bucket, &from)?, at(0)));
        plan.guards.push((watches, source_watch.clone(), at(1)));
        plan.deletes.push((watches, source_watch));
        // The put publishes the stage image, so the live stage row goes with it.
        if let Some(stage) = stage {
            let key = super::stage_key(scope, &stage);
            let row = aruna_core::structs::storage::vfs::VfsRecord::to_bytes(&stage)?;
            plan.guard(&key, Some(Value::from(row)))?;
            plan.deletes.push(state_delete(&key)?);
        }
    } else if let Some(stage) = stage {
        // A dirty source keeps its overlay on top of the destination's new version.
        let key = super::stage_key(scope, &stage);
        let row = aruna_core::structs::storage::vfs::VfsRecord::to_bytes(&stage)?;
        plan.guard(&key, Some(Value::from(row)))?;
        let mut moved = stage;
        moved.key = to.clone();
        moved.base = StageBase::Committed {
            version_id,
            life_id,
        };
        moved.updated_at_ms = now_ms;
        plan.writes.push(state_row(&key, &moved)?);
    }
    let change = match input.kind {
        HandleKind::File => ReceiptChange::FilePublish {
            key: to,
            version_id,
            life_id,
            handle_id: input.handle_id,
            stage_id,
        },
        HandleKind::Directory => ReceiptChange::DirectoryRename {
            from,
            to,
            handle_id: input.handle_id,
        },
    };
    let receipt = VfsReceipt {
        attempt_id: input.attempt_id,
        scope: scope.clone(),
        created_at_ms: now_ms,
        change,
    };
    plan.writes
        .push(state_row(&VfsKey::Receipt(input.attempt_id), &receipt)?);
    Ok(CommittedMove {
        rows: plan,
        displaced,
    })
}

/// Moves the source handle to the destination with `identity`: its old cookie position, the
/// handle row and both reverse rows. Answers the other handle the destination named.
fn moved_handle(
    plan: &mut MovePlan,
    input: &RenameInput,
    scope: &BucketScope,
    rows: &[Option<Value>],
    identity: HandleIdentity,
    now_ms: u64,
) -> Result<Option<u64>, VfsError> {
    let (from, to) = (input.from.clone(), input.to.clone());
    let at = |index: usize| rows.get(index).cloned().flatten();
    let displaced = at(7)
        .map(|value| decode_handle_id(value.as_ref()))
        .transpose()?;
    if let Some(handle_id) = input.handle_id {
        let row = at(8);
        plan.guard(&VfsKey::Handle(scope.clone(), handle_id), row.clone())?;
        // A checkpoint stored since the caller looked has to move too, so the caller comes back.
        if input.stage.is_none() {
            plan.guard(&VfsKey::LiveStage(scope.clone(), handle_id), None)?;
        }
        if let Some(VfsHandleRow::Live(mut live)) = record_of::<VfsHandleRow>(row.as_ref())? {
            let position = aruna_core::structs::storage::vfs::CookiePosition {
                directory_key: split_parent(&from).unwrap_or_default().0.to_string(),
                entry_key: position_key(&live),
                retired_at_ms: now_ms,
            };
            plan.writes.push(state_row(
                &VfsKey::Cookie(scope.clone(), live.cookie_id),
                &position,
            )?);
            live.key = to.clone();
            live.identity = identity.clone();
            plan.writes.push(state_row(
                &VfsKey::Handle(scope.clone(), handle_id),
                &VfsHandleRow::Live(live),
            )?);
        }
        let name = Value::from(encode_handle_id(handle_id).to_vec());
        plan.writes.push((
            NFS_STATE_KEYSPACE,
            state_key(&VfsKey::Name(scope.clone(), to.clone()))?,
            name,
        ));
        plan.deletes
            .push(state_delete(&VfsKey::Name(scope.clone(), from))?);
    }
    Ok(displaced.filter(|displaced| Some(*displaced) != input.handle_id))
}

#[cfg(test)]
pub(super) mod tests;
