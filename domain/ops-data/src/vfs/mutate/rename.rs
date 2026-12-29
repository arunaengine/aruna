//! Renames a file or empty directory inside one export in one transaction, as an unpublished
//! stage rebind or a joint put and delete of a committed source.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles::Held;
use super::super::path::{
    NameUse, check_component, check_key, creates_cycle, export_holds, marker_key, split_parent,
};
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::publish::unwritten;
use super::super::recovery::{ReceiptInput, ReceiptOutcome, VfsReceiptOperation};
use super::super::{
    VfsError, head_key, head_of, live_life, name_reads, state_read, token_of, unexpected, vfs_call,
    vfs_event,
};
use super::plan::GuardedWriteOperation;
use super::{
    Scan, bucket_of, committed_move, head_page, head_range, identity_present, marker_admitted,
    move_refusal, page_scan, parent_updates, scope_of, share_checked, unpublished_move,
};
use crate::s3::object::put::{
    ParentMarker, PutObjectConfig, PutObjectError, PutObjectOperation, PutObjectResult, RowFence,
    SourceDelete,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::BLOB_HEAD_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::storage::vfs::{
    BucketScope, DetachReason, DirectoryWitness, FileIdentity, HandleIdentity, HandleKind,
    NfsStageRecord, VfsKey,
};
use aruna_core::types::{Key, Value};
use aruna_core::vfs_effects::{VfsEffect, VfsEvent, VfsProtocol, WitnessUpdate};
use ulid::Ulid;

/// The refusal of a committed move whose caller prepared no destination write: a committed
/// source or a marker-backed directory moves only in the joint put and delete transaction.
pub const JOINT_MOVE: &str = "a committed source moves only with a joint put and delete";

/// One rename of a file or empty directory inside one export.
#[derive(Clone, Debug, PartialEq)]
pub struct RenameInput {
    pub context: VfsAccessContext,
    pub from: String,
    pub to: String,
    pub kind: HandleKind,
    /// The source identity the caller resolved and pinned.
    pub identity: HandleIdentity,
    pub handle_id: Option<u64>,
    pub instance_id: Option<u64>,
    /// SMB `ReplaceIfExists`; NFS replaces a compatible destination.
    pub replace: bool,
    pub attempt_id: Ulid,
    /// The source's live checkpoint row, moved with it.
    pub stage: Option<NfsStageRecord>,
    /// The committed source version the destination body was copied from; the move refuses
    /// when the source head moved on.
    pub source_version: Option<Ulid>,
}

/// Renames inside one export in one transaction, never as separate put and delete. An
/// unpublished file rebinds its stage to a fresh token or publishes it over a live destination;
/// a committed file or empty marker directory publishes under a fresh life and deletes its source.
#[derive(Debug, PartialEq)]
pub struct VfsRenameOperation {
    input: RenameInput,
    step: RenameStep,
    ids: aruna_core::id_mint::IdMint,
    grant: Option<VfsGrant>,
    held: Held,
    rows: Vec<Option<Value>>,
    begun: bool,
    unknown: bool,
    now_ms: u64,
    /// The prepared write of the source's exact version under the destination key.
    destination: Option<PutObjectOperation>,
    /// The prepared write of the source parent's marker, used when it is admitted.
    pub(super) marker: Option<PutObjectConfig>,
    /// The caller may not write the parent marker, so an implicit parent may not lose a child.
    refused: bool,
    /// The move is one put: a committed source with its delete, or an unpublished source whose
    /// stage publishes over a live destination.
    pub(super) committed: bool,
    /// An NFS directory move replaces the empty directory marker at its destination.
    replacing: bool,
    /// The destination's handle the move displaced, detached once the move is settled.
    displaced: Option<u64>,
    probe_after: Option<Key>,
    /// What the directories that rested on the source or a replaced target rest on instead.
    updates: Vec<WitnessUpdate>,
    /// The edit generation and size of an unpublished source pinned for its copy.
    source_edit: Option<(u64, u64)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RenameStep {
    Source,
    Read,
    Target,
    Marker,
    Permit,
    ShareFrom,
    ShareTo,
    Parent,
    Rows,
    /// Live `s3.DeleteObject` admission of the destination the move replaces.
    Displace,
    Staged,
    /// Live S3 descendants below a replaced NFS directory make it nonempty.
    TargetProbe,
    /// Staged names below a moved directory make it nonempty.
    Emptied,
    Probe,
    Released,
    Guard,
    Wait,
    Guarded,
    Copy,
    /// Writes the parent marker of a linked folder before the move.
    Linked,
    Change,
    Synced,
    Receipt,
}

type RenameTurn = Result<Next<()>, VfsError>;

impl Operation for VfsRenameOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> RenameTurn {
        self.checked()?;
        let source = match self.input.kind {
            HandleKind::File => self.input.from.clone(),
            HandleKind::Directory => marker_key(&self.input.from),
        };
        self.authorize(RenameStep::Source, VfsAccess::Delete, &source)
    }

    fn next(&mut self, result: IoResult) -> RenameTurn {
        match self.step {
            RenameStep::Source => {
                grant_of(result)?;
                let from = self.input.from.clone();
                self.authorize(RenameStep::Read, VfsAccess::Get, &from)
            }
            RenameStep::Read => {
                grant_of(result)?;
                let to = self.input.to.clone();
                self.authorize(RenameStep::Target, VfsAccess::Copy, &to)
            }
            RenameStep::Target => {
                self.grant = Some(grant_of(result)?);
                // The same exact name is a no-op once its source is admitted.
                if self.input.from == self.input.to {
                    return Ok(Next::Done(()));
                }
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
                        self.call(RenameStep::Marker, call)
                    }
                    None => self.permit(),
                }
            }
            RenameStep::Marker => {
                if !marker_admitted(result)? {
                    (self.marker, self.refused) = (None, true);
                }
                self.permit()
            }
            RenameStep::Permit => {
                self.held.permit_taken(result)?;
                let (scope, key) = (self.scope()?, self.input.from.clone());
                let lookup = VfsEffect::LookupInstance { scope, key };
                self.call(RenameStep::ShareFrom, vfs_call(lookup))
            }
            RenameStep::ShareFrom => {
                let own_smb = self.input.context.protocol == VfsProtocol::Smb;
                let found = share_checked(result, own_smb, VfsError::Conflict)?;
                let copied = self
                    .destination
                    .as_ref()
                    .is_some_and(|put| !put.unwritten());
                // An open that came after the caller looked moves with the file.
                if let Some(found) = found.filter(|found| found.identity == self.input.identity) {
                    if copied
                        && self.is_unpublished()
                        && let Some((edit, size)) = self.source_edit
                        && (found.edit_generation != edit || found.logical_size != size)
                    {
                        return Err(VfsError::Conflict);
                    }
                    self.input.handle_id = found.handle_id.or(self.input.handle_id);
                    self.input.instance_id = Some(found.instance_id);
                }
                let (scope, key) = (self.scope()?, self.input.to.clone());
                let lookup = VfsEffect::LookupInstance { scope, key };
                self.call(RenameStep::ShareTo, vfs_call(lookup))
            }
            RenameStep::ShareTo => {
                share_checked(result, false, VfsError::Conflict)?;
                self.shared()
            }
            RenameStep::Parent => self.parent_read(result),
            RenameStep::Rows => self.rows_read(result),
            RenameStep::Displace => {
                grant_of(result)?;
                self.list_target()
            }
            RenameStep::Staged => self.staged_read(result),
            RenameStep::TargetProbe | RenameStep::Probe => self.probed(result),
            RenameStep::Emptied => self.emptied_read(result),
            RenameStep::Released => {
                vfs_event(result)?;
                if self.is_unpublished() && self.input.instance_id.is_some() {
                    self.guard()
                } else {
                    self.copy(None)
                }
            }
            RenameStep::Guard => match self.held.guard_taken(result)? {
                Some(attempt_id) => self.call(
                    RenameStep::Wait,
                    vfs_call(VfsEffect::WaitAttempt { attempt_id }),
                ),
                None => {
                    let scope = self.scope()?;
                    let instance_id = self.input.instance_id.ok_or(VfsError::Conflict)?;
                    let effect = VfsEffect::LookupById { scope, instance_id };
                    self.call(RenameStep::Guarded, vfs_call(effect))
                }
            },
            RenameStep::Wait => {
                vfs_event(result)?;
                self.guard()
            }
            RenameStep::Guarded => self.guarded(result),
            RenameStep::Copy => self.copy(Some(result)),
            RenameStep::Linked => {
                let marked = result.child::<PutObjectResult, PutObjectError>()?;
                marked.map_err(unwritten)?;
                (self.committed, self.probe_after) = (false, None);
                self.read_rows()
            }
            RenameStep::Change => self.changed(result),
            RenameStep::Synced => {
                result.done()?;
                self.finalize()
            }
            RenameStep::Receipt => {
                let outcome = result.child::<ReceiptOutcome, VfsError>()??;
                (self.begun, self.unknown) = (false, false);
                match outcome {
                    ReceiptOutcome::Applied { .. } => Ok(Next::Then {
                        output: (),
                        calls: self.settled()?,
                    }),
                    ReceiptOutcome::RolledBack => Err(VfsError::Conflict),
                }
            }
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        let resolved = (self.begun && !self.unknown).then_some(self.input.attempt_id);
        let mut calls = self.held.abandon(resolved);
        calls.extend(self.destination.iter_mut().flat_map(Operation::abort));
        calls
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = aruna_core::id_mint::IdMint::new(entropy);
    }
}

impl VfsRenameOperation {
    pub fn new(input: RenameInput) -> Self {
        Self {
            input,
            step: RenameStep::Source,
            ids: aruna_core::id_mint::IdMint::default(),
            grant: None,
            held: Held::default(),
            rows: Vec::new(),
            begun: false,
            unknown: false,
            now_ms: 0,
            destination: None,
            marker: None,
            refused: false,
            committed: false,
            replacing: false,
            displaced: None,
            probe_after: None,
            updates: Vec::new(),
            source_edit: None,
        }
    }

    /// Pins the edit generation and size of an unpublished source whose bytes are copied.
    pub fn with_source_edit(mut self, edit: u64, size: u64) -> Self {
        self.source_edit = Some((edit, size));
        self
    }

    fn is_unpublished(&self) -> bool {
        matches!(
            self.input.identity,
            HandleIdentity::File(FileIdentity::Unpublished { .. })
        )
    }

    /// The write of a committed source's pinned version, a directory's empty marker, or an
    /// unpublished source's stage image when it replaces a live destination, under the
    /// destination key; its body streams the source bytes outside the namespace permit.
    pub fn with_destination_put(mut self, mut put: PutObjectConfig) -> Self {
        put.preassigned_version_id
            .get_or_insert(self.input.attempt_id);
        self.destination = Some(PutObjectOperation::new(put).with_preserve_envelope(true));
        self
    }

    /// The zero-length write of the source parent's marker `p/`, which a move out of an
    /// implicit directory `p` creates in its own transaction when no live marker exists, or
    /// before it in a linked folder.
    pub fn with_parent_marker(mut self, put: PutObjectConfig) -> Self {
        self.marker = Some(put);
        self
    }

    /// The source and destination head keys: the names, or the directories' markers.
    fn heads(&self) -> (String, String) {
        match self.input.kind {
            HandleKind::File => (self.input.from.clone(), self.input.to.clone()),
            HandleKind::Directory => (marker_key(&self.input.from), marker_key(&self.input.to)),
        }
    }

    fn call(&mut self, step: RenameStep, call: IoCall) -> RenameTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn scope(&self) -> Result<BucketScope, VfsError> {
        scope_of(&self.input.context, self.grant.as_ref())
    }

    fn authorize(&mut self, step: RenameStep, access: VfsAccess, key: &str) -> RenameTurn {
        let bucket = bucket_of(&self.input.context)?;
        let request = VfsRequest::new(access, &bucket, Some(key));
        let call = authorize_call(&self.input.context, request);
        self.call(step, call)
    }

    /// Paths, export and cycle checks that need no storage.
    fn checked(&self) -> Result<(), VfsError> {
        let context = &self.input.context;
        let bucket = bucket_of(context)?;
        let (from, to) = (&self.input.from, &self.input.to);
        if !export_holds(&context.target, &bucket, from)
            || !export_holds(&context.target, &bucket, to)
        {
            return Err(VfsError::CrossExport);
        }
        let (parent, name) = split_parent(to).ok_or(VfsError::InvalidName)?;
        check_component(name, context.protocol, NameUse::Create, parent.is_empty())?;
        match self.input.kind {
            HandleKind::File => check_key(to)?,
            HandleKind::Directory => check_key(&marker_key(to))?,
        }
        if self.input.kind == HandleKind::Directory && creates_cycle(from, to) {
            return Err(VfsError::InvalidName);
        }
        Ok(())
    }

    /// Source and destination heads, watch keys, the destination marker, the nfs rows and the
    /// marker of a parent the move leaves.
    fn read_rows(&mut self) -> RenameTurn {
        let scope = self.scope()?;
        let (source, _) = self.heads();
        let (from, to) = (&self.input.from, &self.input.to);
        let mut reads = name_reads(&scope.bucket, &source)?;
        reads.extend(name_reads(&scope.bucket, to)?);
        reads.push((
            BLOB_HEAD_KEYSPACE,
            head_key(&scope.bucket, &marker_key(to))?,
        ));
        let mut keys = vec![
            VfsKey::Receipt(self.input.attempt_id),
            VfsKey::Name(scope.clone(), from.clone()),
            VfsKey::Name(scope.clone(), to.clone()),
        ];
        if let Some(handle_id) = self.input.handle_id {
            keys.push(VfsKey::Handle(scope.clone(), handle_id));
        }
        let IoCall::Read(state) = state_read(&keys)? else {
            return Err(VfsError::Conflict);
        };
        reads.extend(state);
        if let Some(marker) = self.left_parent() {
            reads.push((BLOB_HEAD_KEYSPACE, head_key(&scope.bucket, &marker)?));
        }
        self.call(RenameStep::Rows, IoCall::Read(reads))
    }

    fn rows_read(&mut self, result: IoResult) -> RenameTurn {
        self.rows = result.values()?;
        let at = |index: usize| self.rows.get(index).cloned().flatten();
        let (to_head, to_watch, to_marker) = (at(2), at(3), at(4));
        if !identity_present(&self.input.identity, at(0).as_ref(), at(1).as_ref())? {
            return Err(VfsError::StaleHandle);
        }
        if at(5).is_some() {
            return Err(VfsError::Conflict);
        }
        match &self.input.identity {
            HandleIdentity::File(FileIdentity::Unpublished { .. }) => {}
            // A directory without a marker exists only through children, so it is not empty.
            HandleIdentity::Directory(witness)
                if !matches!(witness, DirectoryWitness::Marker { .. }) =>
            {
                return Err(VfsError::NotEmpty);
            }
            _ if self.destination.is_none() => {
                return Err(VfsError::Unavailable(JOINT_MOVE.to_string()));
            }
            _ => self.committed = true,
        }
        let marker = head_of(to_marker.as_ref())?;
        let head = head_of(to_head.as_ref())?;
        let directory = self.input.kind == HandleKind::Directory;
        let nfs = self.input.context.protocol == VfsProtocol::Nfs;
        if live_life(marker.as_ref()).is_some() {
            // NFS replaces an empty directory with a directory; any other move collides.
            if !(directory && nfs && self.input.replace) {
                return Err(match directory {
                    true => VfsError::Exists,
                    false => VfsError::IsDirectory,
                });
            }
            self.replacing = true;
            return self.displace(marker_key(&self.input.to));
        }
        let to = self.input.to.clone();
        if live_life(head.as_ref()).is_some() {
            // A committed file replaces a live destination in its own put transaction.
            match (self.input.replace, self.committed, directory) {
                (true, true, false) => return self.displace(to),
                // An unpublished file publishes its prepared stage image over the destination.
                (true, false, false) if self.destination.is_some() => {
                    self.committed = true;
                    return self.displace(to);
                }
                (true, false, false) => {
                    return Err(VfsError::Unavailable(JOINT_MOVE.to_string()));
                }
                _ => return Err(VfsError::Exists),
            }
        }
        let staged = token_of(to_watch.as_ref())?;
        if staged.is_some() && !self.input.replace && !nfs {
            return Err(VfsError::Exists);
        }
        match staged {
            Some(_) => self.displace(to),
            None => self.list_target(),
        }
    }

    /// The destination the move replaces is admitted for deletion as it reads now, under the
    /// permit, so a destination that appeared after the first checks is admitted too.
    fn displace(&mut self, key: String) -> RenameTurn {
        self.authorize(RenameStep::Displace, VfsAccess::Delete, &key)
    }

    fn list_target(&mut self) -> RenameTurn {
        let (scope, prefix) = (self.scope()?, marker_key(&self.input.to));
        let list = VfsEffect::ListStaged {
            scope,
            prefix,
            after: None,
            limit: Some(1),
        };
        self.call(RenameStep::Staged, vfs_call(list))
    }

    /// A file never moves onto a projected directory, staged ones included; a directory moves
    /// onto one only when NFS replaces it empty.
    fn staged_read(&mut self, result: IoResult) -> RenameTurn {
        if !staged_entries(result)?.is_empty() {
            return Err(match (self.input.kind, self.replacing) {
                (HandleKind::File, _) => VfsError::IsDirectory,
                (HandleKind::Directory, true) => VfsError::NotEmpty,
                (HandleKind::Directory, false) => VfsError::Exists,
            });
        }
        match (self.input.kind, self.replacing) {
            (HandleKind::File, _) => self.change(),
            (HandleKind::Directory, true) => self.probe(RenameStep::TargetProbe),
            (HandleKind::Directory, false) => self.list_source(),
        }
    }

    fn list_source(&mut self) -> RenameTurn {
        let (scope, prefix) = (self.scope()?, marker_key(&self.input.from));
        let list = VfsEffect::ListStaged {
            scope,
            prefix,
            after: None,
            limit: Some(1),
        };
        self.call(RenameStep::Emptied, vfs_call(list))
    }

    /// A moved directory must be empty of staged names and of live S3 descendants.
    fn emptied_read(&mut self, result: IoResult) -> RenameTurn {
        if !staged_entries(result)?.is_empty() {
            return Err(VfsError::NotEmpty);
        }
        self.probe(RenameStep::Probe)
    }

    /// The directory a probe step pages below: the replaced destination or the moved source.
    fn probed_key(&self, step: RenameStep) -> &str {
        match step {
            RenameStep::TargetProbe => &self.input.to,
            _ => &self.input.from,
        }
    }

    fn probe(&mut self, step: RenameStep) -> RenameTurn {
        let bucket = bucket_of(&self.input.context)?;
        let below = marker_key(self.probed_key(step));
        let call = head_page(&bucket, &below, self.probe_after.clone())?;
        self.call(step, call)
    }

    fn probed(&mut self, result: IoResult) -> RenameTurn {
        let step = self.step;
        let marker = marker_key(self.probed_key(step));
        let marker = head_key(&bucket_of(&self.input.context)?, &marker)?;
        match page_scan(result, &marker)? {
            Scan::Live => Err(VfsError::NotEmpty),
            Scan::More(after) => {
                self.probe_after = Some(after);
                self.probe(step)
            }
            Scan::Empty if step == RenameStep::TargetProbe => {
                self.probe_after = None;
                self.list_source()
            }
            Scan::Empty => self.change(),
        }
    }

    /// The source parent's marker key, when the move leaves a non-root parent.
    fn left_parent(&self) -> Option<String> {
        let (parent, _) = split_parent(&self.input.from)?;
        let (target, _) = split_parent(&self.input.to)?;
        (!parent.is_empty() && parent != target).then(|| marker_key(parent))
    }

    /// A committed source moving out of a parent without a live marker needs that marker.
    fn parent_read(&mut self, result: IoResult) -> RenameTurn {
        let [row] = aruna_core::rows::values::<1>(result)?;
        if live_life(head_of(row.as_ref())?.as_ref()).is_none() {
            return Err(VfsError::Denied);
        }
        self.read_rows()
    }

    /// After the share checks, a refused marker write is checked against the live parent.
    fn shared(&mut self) -> RenameTurn {
        let unpublished = matches!(
            self.input.identity,
            HandleIdentity::File(FileIdentity::Unpublished { .. })
        );
        let parent = self.left_parent().filter(|_| self.refused && !unpublished);
        let Some(parent) = parent else {
            return self.read_rows();
        };
        let bucket = bucket_of(&self.input.context)?;
        let read = (BLOB_HEAD_KEYSPACE, head_key(&bucket, &parent)?);
        self.call(RenameStep::Parent, IoCall::Read(vec![read]))
    }

    /// The source parent's marker, when admitted and the move leaves that parent.
    fn parent_marker(&mut self) -> Option<ParentMarker> {
        let (parent, _) = split_parent(&self.input.from)?;
        let (target, _) = split_parent(&self.input.to)?;
        let config = self.marker.take()?;
        if parent.is_empty() || parent == target || config.request.key != marker_key(parent) {
            return None;
        }
        Some(ParentMarker {
            key: config.request.key.clone(),
            version_id: (config.preassigned_version_id)
                .unwrap_or_else(|| self.ids.mint(self.now_ms)),
            life_id: self.ids.mint(self.now_ms),
            owner: config.user_id,
        })
    }

    /// The write of the left parent's missing marker in a linked folder. It goes first, as the
    /// joint put would store it in Aruna's own layout; `again` keeps it for a second look at
    /// the parent after the copy.
    fn linked_marker(&mut self, again: bool) -> Result<Option<PutObjectOperation>, VfsError> {
        let (left, id) = (self.left_parent(), self.input.attempt_id);
        let linked = self.marker.take_if(|put| {
            let (bucket, key) = (&put.request.bucket, &put.request.key);
            left.as_ref() == Some(key) && put.routing.plain_target(bucket, key, id).is_some()
        });
        if let Some(put) = linked.as_ref().filter(|_| again) {
            let mut kept = put.without_body();
            kept.request.body = Some(BackendStream::empty());
            self.marker = Some(kept);
        }
        let row = self
            .rows
            .get(8 + usize::from(self.input.handle_id.is_some()));
        let head = head_of(row.and_then(Option::as_ref))?;
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let missing = linked.filter(|_| live_life(head.as_ref()).is_none());
        Ok(missing.map(|put| {
            PutObjectOperation::new(put)
                .with_bucket_guard(grant.bucket.clone())
                .with_expected_life(None)
        }))
    }

    /// One put transaction: the destination version under a fresh life, the source's delete
    /// marker, the moved handle, stage and reverse rows, both range checks and the receipt. An
    /// unpublished source has no head to delete; its token goes with the put instead.
    fn joint_change(&mut self) -> RenameTurn {
        let scope = self.scope()?;
        let grant = self.grant.clone().ok_or(VfsError::Denied)?;
        let (source, target) = self.heads();
        let at = |index: usize| self.rows.get(index).cloned().flatten();
        let source_head = head_of(at(0).as_ref())?;
        let unpublished = matches!(
            self.input.identity,
            HandleIdentity::File(FileIdentity::Unpublished { .. })
        );
        let life_id = match unpublished {
            true => None,
            false => Some(live_life(source_head.as_ref()).ok_or(VfsError::StaleHandle)?),
        };
        // An S3 overwrite keeps the life: the copied version must still be the source head.
        let current = source_head.as_ref().map(|head| head.version_id);
        let copied = self.input.source_version.filter(|_| life_id.is_some());
        if copied.is_some_and(|copied| current != Some(copied)) {
            return Err(VfsError::Conflict);
        }
        let target_head = match self.input.kind {
            HandleKind::File => head_of(at(2).as_ref())?,
            HandleKind::Directory => head_of(at(4).as_ref())?,
        };
        let put = self.destination.as_ref().ok_or(VfsError::Conflict)?;
        let (key, version_id) = put.planned();
        if key != target {
            return Err(VfsError::InvalidName);
        }
        let version_id = version_id.ok_or(VfsError::Conflict)?;
        let (fresh, marker_version) = (self.ids.mint(self.now_ms), self.ids.mint(self.now_ms));
        let plan = committed_move(
            &self.input,
            &scope,
            &self.rows,
            (version_id, fresh),
            self.now_ms,
        )?;
        self.displaced = plan.displaced;
        // The left parent's marker follows the source handle row and keeps a life it has.
        let parent = at(8 + usize::from(self.input.handle_id.is_some()));
        let marker = self.parent_marker();
        let parent = live_life(head_of(parent.as_ref())?.as_ref());
        let parent = parent.or(marker.as_ref().map(|marker| marker.life_id));
        let mut left = vec![(target.clone(), fresh)];
        left.extend(self.left_parent().zip(parent));
        let moved = life_id.map(|life_id| (source.clone(), life_id));
        let replaced = live_life(target_head.as_ref()).map(|life_id| (target.clone(), life_id));
        let gone = moved.iter().chain(&replaced);
        self.updates = gone.flat_map(|gone| parent_updates(gone, &left)).collect();
        // A replaced NFS directory keeps only its own marker, which the put overwrites.
        let kept = match self.replacing {
            true => Some(head_key(&scope.bucket, &target)?),
            false => None,
        };
        let mut ranges = vec![head_range(
            &scope.bucket,
            &marker_key(&self.input.to),
            kept,
        )?];
        if self.input.kind == HandleKind::Directory {
            let own = head_key(&scope.bucket, &source)?;
            let below = marker_key(&self.input.from);
            ranges.push(head_range(&scope.bucket, &below, Some(own))?);
        }
        let fence = RowFence::new(plan.rows.guards, Vec::new())
            .with_writes(plan.rows.writes)
            .with_deletes(plan.rows.deletes)
            .with_range_guards(ranges);
        let delete = life_id.map(|life_id| SourceDelete {
            key: source,
            expected_life: Some(life_id),
            expected_version: self.input.source_version.or(current),
            deleted_by: grant.owner,
            marker_version,
        });
        let put = self.destination.take().ok_or(VfsError::Conflict)?;
        let mut put = put
            .with_bucket_guard(grant.bucket.clone())
            .with_life(fresh)
            .with_expected_head(target_head.as_ref().map(|head| head.version_id))
            .with_expected_life(live_life(target_head.as_ref()))
            .with_row_fence(fence);
        if let Some(delete) = delete {
            put = put.with_source_delete(delete);
        }
        if let Some(marker) = marker {
            put = put.with_parent_marker(marker);
        }
        self.begun = true;
        self.call(RenameStep::Change, IoCall::child(put))
    }

    /// Acquires the source file guard after releasing the permit, so writers wait across copy.
    fn guard(&mut self) -> RenameTurn {
        let scope = self.scope()?;
        let instance_id = self.input.instance_id.ok_or(VfsError::Conflict)?;
        let effect = VfsEffect::AcquireGuards {
            scope,
            instances: vec![instance_id],
        };
        self.call(RenameStep::Guard, vfs_call(effect))
    }

    /// Confirms under the file guard that an unpublished source still matches its copy size.
    fn guarded(&mut self, result: IoResult) -> RenameTurn {
        let instance_id = self.input.instance_id.ok_or(VfsError::Conflict)?;
        let summary = match vfs_event(result)? {
            VfsEvent::Instance(Some(summary))
                if summary.instance_id == instance_id
                    && summary.detached.is_none()
                    && summary.identity == self.input.identity =>
            {
                summary
            }
            VfsEvent::Instance(_) => return Err(VfsError::Conflict),
            other => return Err(unexpected(&other)),
        };
        if let Some((edit, size)) = self.source_edit
            && (summary.edit_generation != edit || summary.logical_size != size)
        {
            return Err(VfsError::Conflict);
        }
        self.source_edit = Some((summary.edit_generation, summary.logical_size));
        self.copy(None)
    }

    /// Copies the bytes while the bucket is free, then checks everything again from the start.
    fn copy(&mut self, result: Option<IoResult>) -> RenameTurn {
        let put = self.destination.as_mut().ok_or(VfsError::Conflict)?;
        let call = put.write_ahead(result, (self.now_ms, &mut self.ids));
        match call.map_err(unwritten)? {
            Some(call) => self.call(RenameStep::Copy, call),
            None => {
                self.committed = false;
                self.input.context.now_ms = self.now_ms;
                self.first()
            }
        }
    }

    /// The source token, handle, reverse rows and stage move to a fresh destination token.
    fn change(&mut self) -> RenameTurn {
        if self.committed {
            let unwritten = self.destination.as_ref();
            let unwritten = unwritten.is_some_and(PutObjectOperation::unwritten);
            if let Some(marker) = self.linked_marker(unwritten)? {
                return self.call(RenameStep::Linked, IoCall::child(marker));
            }
            // Every open of the bucket waits for the permit, so it goes before the copy.
            if unwritten {
                let permit_id = self.held.permit.take().ok_or(VfsError::Conflict)?;
                let release = vfs_call(VfsEffect::ReleasePermit { permit_id });
                return self.call(RenameStep::Released, release);
            }
            return self.joint_change();
        }
        let token = self.ids.mint(self.now_ms);
        let scope = self.scope()?;
        let plan = unpublished_move(&self.input, &scope, &self.rows, token, self.now_ms)?;
        self.begun = true;
        let seed = self.input.attempt_id.to_bytes();
        self.call(
            RenameStep::Change,
            IoCall::retry(GuardedWriteOperation::new(plan), &seed),
        )
    }

    /// A conflict is a definite refusal; any other end is settled by the receipt.
    fn changed(&mut self, result: IoResult) -> RenameTurn {
        let refused = match self.committed {
            true => match result.child::<PutObjectResult, PutObjectError>()? {
                Ok(_) => None,
                Err(error) => move_refusal(&error),
            },
            false => match result.child::<(), VfsError>()? {
                Err(VfsError::Conflict) => Some(VfsError::Conflict),
                _ => None,
            },
        };
        if let Some(refused) = refused {
            return Err(refused);
        }
        self.unknown = true;
        self.call(RenameStep::Synced, IoCall::Sync)
    }

    /// The settled move releases the permit, detaches the instance it displaced and drops a copy
    /// it did not need.
    fn settled(&mut self) -> Result<Vec<IoCall>, VfsError> {
        let mut calls = Vec::new();
        if let Some(handle_id) = self.displaced.take() {
            calls.push(vfs_call(VfsEffect::DetachInstance {
                scope: self.scope()?,
                handle_id,
                instance_id: None,
                reason: DetachReason::Displaced,
            }));
        }
        calls.extend(self.held.release());
        calls.extend(self.destination.iter_mut().flat_map(Operation::abort));
        Ok(calls)
    }

    fn finalize(&mut self) -> RenameTurn {
        let (expected_edit, logical_size) = match self.committed && self.is_unpublished() {
            true => (
                self.source_edit.map(|(edit, _)| edit),
                self.source_edit.map(|(_, size)| size),
            ),
            false => (None, None),
        };
        let input = ReceiptInput {
            scope: self.scope()?,
            attempt_id: self.input.attempt_id,
            instance_id: self.input.instance_id,
            updates: std::mem::take(&mut self.updates),
            logical_size,
            expected_edit,
        };
        self.call(
            RenameStep::Receipt,
            IoCall::child(VfsReceiptOperation::new(input)),
        )
    }
}

impl VfsRenameOperation {
    fn permit(&mut self) -> RenameTurn {
        let scope = self.scope()?;
        self.call(
            RenameStep::Permit,
            vfs_call(VfsEffect::AcquirePermit { scope }),
        )
    }
}

fn staged_entries(result: IoResult) -> Result<Vec<aruna_core::vfs_effects::StagedEntry>, VfsError> {
    match vfs_event(result)? {
        VfsEvent::StagedList { entries, .. } => Ok(entries),
        other => Err(unexpected(&other)),
    }
}
