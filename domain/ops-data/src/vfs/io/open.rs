//! Open and create operations on one shared file instance, plus watch-token installation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles::{
    ClaimHandleOperation, HandleAllocation, HandleClaim, Held, WitnessFacts, select_witness,
};
use super::super::path::{
    NameFacts, NameUse, Projected, check_component, check_key, marker_key, project_name,
};
use super::super::policy::{
    VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of,
};
use super::super::{
    STATE_PAGE, VfsError, head_of, live_life, name_reads, token_of, unexpected, vfs_call,
    vfs_event, watch_row,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::blob::{
    BackendLocation, BlobHeadKey, BlobVersion, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::vfs::{
    BucketScope, DirectoryWitness, ExclusiveCreate, FileIdentity, HandleIdentity, HandleKind,
    StageOwner, StageScope,
};
use aruna_core::types::Key;
use aruna_core::vfs_effects::{
    InstanceSummary, OpenRequest, RebindRequest, ShareMode, VfsEffect, VfsEvent, VfsProtocol,
};
use ulid::Ulid;

/// What an open request asks for.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenInput {
    pub context: VfsAccessContext,
    pub key: String,
    pub kind: HandleKind,
    pub create: bool,
    /// Refuses an existing name.
    pub exclusive: bool,
    pub write: bool,
    pub share: ShareMode,
    pub delete_on_close: bool,
    pub open_id: Ulid,
    /// NFS needs a durable handle; SMB opens stay volatile.
    pub stable: bool,
    pub mode: u32,
    /// The mount binding of an NFS writer; SMB uses the nil id.
    pub mount_id: Ulid,
    pub stage_scope: StageScope,
}

/// An admitted open on one shared instance.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenResult {
    pub instance_id: u64,
    pub identity: HandleIdentity,
    pub handle: Option<HandleAllocation>,
    pub size: u64,
    pub created: bool,
    pub change: u64,
    pub grant: VfsGrant,
}

/// Opens or creates one name: live admission, path projection under the namespace permit, a
/// create-only watch token for a new name and a durable handle where NFS needs stability.
#[derive(Debug, PartialEq)]
pub struct VfsOpenOperation {
    input: OpenInput,
    step: OpenStep,
    ids: IdMint,
    now_ms: u64,
    grant: Option<VfsGrant>,
    held: Held,
    head: Option<CurrentVersionPointer>,
    facts: NameFacts,
    witness: WitnessFacts,
    joined: Option<InstanceSummary>,
    identity: Option<HandleIdentity>,
    base_version: Option<Ulid>,
    base_size: u64,
    opened: Option<(u64, bool, u64, u64)>,
    handle: Option<HandleAllocation>,
    probe_after: Option<Key>,
    /// The last probe page was full and more heads follow it.
    probe_more: bool,
    /// The probe pages on only for more child witnesses of an implicit directory.
    witnessing: bool,
    /// The directory's own witness, the same for every caller whatever child admits them.
    canonical: Option<DirectoryWitness>,
    /// Kept with the handle of a file this open creates.
    exclusive_create: Option<ExclusiveCreate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OpenStep {
    Authorize,
    Permit,
    Rows,
    Probe,
    Staged,
    Witness,
    Instance,
    Version,
    Location,
    Watch,
    Opened,
    Handle,
    Synced,
    Bound,
}

type OpenTurn = Result<Next<OpenResult>, VfsError>;

impl Operation for VfsOpenOperation {
    type Output = OpenResult;
    type Error = VfsError;

    fn first(&mut self) -> OpenTurn {
        let bucket = self.bucket();
        let target = match self.input.kind {
            HandleKind::File => self.input.key.clone(),
            HandleKind::Directory => marker_key(&self.input.key),
        };
        let request = match (self.input.kind, self.input.write || self.input.create) {
            (HandleKind::Directory, false) => {
                let mut list = VfsRequest::new(VfsAccess::List, &bucket, None);
                list.prefix = Some(target);
                list
            }
            (_, true) => VfsRequest::new(VfsAccess::Put, &bucket, Some(&target)),
            (HandleKind::File, false) => VfsRequest::new(VfsAccess::Head, &bucket, Some(&target)),
        };
        let call = authorize_call(&self.input.context, request);
        self.call(OpenStep::Authorize, call)
    }

    fn next(&mut self, result: IoResult) -> OpenTurn {
        match self.step {
            OpenStep::Authorize => {
                self.grant = Some(grant_of(result)?);
                let scope = self.scope()?;
                self.call(
                    OpenStep::Permit,
                    vfs_call(VfsEffect::AcquirePermit { scope }),
                )
            }
            OpenStep::Permit => {
                self.held.permit_taken(result)?;
                let (bucket, key) = (self.bucket(), self.input.key.clone());
                let mut reads = name_reads(&bucket, &key)?;
                reads.push((
                    BLOB_HEAD_KEYSPACE,
                    super::super::head_key(&bucket, &marker_key(&key))?,
                ));
                self.call(OpenStep::Rows, IoCall::Read(reads))
            }
            OpenStep::Rows => self.rows_read(result),
            OpenStep::Probe => self.probed(result),
            OpenStep::Staged => self.staged_read(result),
            OpenStep::Witness => match grant_of(result) {
                Ok(_) => {
                    let witness = self.canonical.clone().ok_or(VfsError::NotFound)?;
                    self.identity = Some(HandleIdentity::Directory(witness));
                    self.open_instance()
                }
                Err(VfsError::Denied) => self.next_witness(),
                Err(error) => Err(error),
            },
            OpenStep::Instance => self.instance_read(result),
            OpenStep::Version => self.version_read(result),
            OpenStep::Location => self.location_read(result),
            OpenStep::Watch => {
                result.child::<(), VfsError>()??;
                self.open_instance()
            }
            OpenStep::Opened => self.instance_opened(result),
            OpenStep::Handle => {
                self.handle = Some(result.child::<HandleAllocation, VfsError>()??);
                self.call(OpenStep::Synced, IoCall::Sync)
            }
            OpenStep::Synced => {
                result.done()?;
                let (instance_id, _, _, _) = self.opened.ok_or(VfsError::NotFound)?;
                let request = RebindRequest {
                    scope: self.scope()?,
                    instance_id,
                    key: self.input.key.clone(),
                    handle_id: self.handle.map(|handle| handle.handle_id),
                    identity: self.identity.clone().ok_or(VfsError::NotFound)?,
                    base_size: None,
                    clear_dirty: false,
                    stage_id: None,
                    generation: None,
                    base_version: self.base_version,
                    expected_edit: None,
                };
                self.call(
                    OpenStep::Bound,
                    vfs_call(VfsEffect::RebindInstance(request)),
                )
            }
            OpenStep::Bound => match vfs_event(result)? {
                VfsEvent::Instance(Some(summary)) => {
                    if let Some((_, _, _, change)) = &mut self.opened {
                        *change = summary.change;
                    }
                    self.finish()
                }
                other => Err(unexpected(&other)),
            },
        }
    }

    /// Releases the permit and closes an open this run registered but could not finish.
    fn abort(&mut self) -> Vec<IoCall> {
        let mut calls = Vec::new();
        if self.opened.take().is_some()
            && let Ok(scope) = self.scope()
        {
            let open_id = self.input.open_id;
            calls.push(vfs_call(VfsEffect::CloseOpen {
                scope,
                open_id,
                detach_unstable: false,
            }));
        }
        calls.extend(self.held.release());
        calls
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl VfsOpenOperation {
    pub fn new(input: OpenInput) -> Self {
        Self {
            input,
            step: OpenStep::Authorize,
            ids: IdMint::default(),
            now_ms: 0,
            grant: None,
            held: Held::default(),
            head: None,
            facts: NameFacts::default(),
            witness: WitnessFacts::default(),
            joined: None,
            identity: None,
            base_version: None,
            base_size: 0,
            opened: None,
            handle: None,
            probe_after: None,
            probe_more: false,
            witnessing: false,
            canonical: None,
            exclusive_create: None,
        }
    }

    /// Keeps the NFS exclusive create with the handle of a file this open creates.
    pub fn with_exclusive_create(mut self, exclusive: Option<ExclusiveCreate>) -> Self {
        self.exclusive_create = exclusive;
        self
    }

    fn call(&mut self, step: OpenStep, call: IoCall) -> OpenTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn bucket(&self) -> String {
        let scope = self.input.context.bucket_scope();
        scope.map_or_else(String::new, |(bucket, _)| bucket.to_string())
    }

    fn scope(&self) -> Result<BucketScope, VfsError> {
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        Ok(BucketScope::new(self.bucket(), grant.incarnation))
    }

    fn rows_read(&mut self, result: IoResult) -> OpenTurn {
        let [head, _watch, marker] = aruna_core::rows::values::<3>(result)?;
        self.head = head_of(head.as_ref())?;
        let marker = head_of(marker.as_ref())?;
        self.facts.live_file = live_life(self.head.as_ref()).is_some();
        self.facts.live_marker = live_life(marker.as_ref()).is_some();
        self.witness.marker = live_life(marker.as_ref());
        self.probe_call()
    }

    fn probe_call(&mut self) -> OpenTurn {
        let below = marker_key(&self.input.key);
        let prefix = BlobHeadKey::object_prefix(&self.bucket(), &below)?;
        self.call(
            OpenStep::Probe,
            IoCall::Page {
                space: BLOB_HEAD_KEYSPACE,
                prefix: prefix.into(),
                after: self.probe_after.clone(),
                limit: STATE_PAGE,
            },
        )
    }

    /// Raw heads below `d/` are paged past delete markers until a live descendant shows or the
    /// range ends.
    fn probed(&mut self, result: IoResult) -> OpenTurn {
        let (rows, next) = result.page()?;
        let full = rows.len() >= STATE_PAGE;
        for (key, value) in rows {
            let head = CurrentVersionPointer::from_bytes(value.as_ref())?;
            let name = BlobHeadKey::from_bytes(key.as_ref())?;
            if let Some(life_id) = head.life_id {
                self.witness.descendants.push((name.key, life_id));
            }
            self.probe_after = Some(key);
        }
        self.probe_more = full && next.is_some();
        if self.witness.descendants.is_empty() && self.probe_more {
            return self.probe_call();
        }
        if self.witnessing {
            return self.next_witness();
        }
        self.facts.descendant = !self.witness.descendants.is_empty();
        let (scope, prefix) = (self.scope()?, self.input.key.clone());
        let list = VfsEffect::ListStaged {
            scope,
            prefix,
            after: None,
            limit: None,
        };
        self.call(OpenStep::Staged, vfs_call(list))
    }

    fn staged_read(&mut self, result: IoResult) -> OpenTurn {
        let entries = match vfs_event(result)? {
            VfsEvent::StagedList { entries, .. } => entries,
            other => return Err(unexpected(&other)),
        };
        let below = marker_key(&self.input.key);
        for entry in entries {
            if entry.key == self.input.key && entry.kind == HandleKind::File {
                self.facts.staged_file = true;
            } else if entry.key.starts_with(&below) {
                self.facts.staged_below = true;
                if let Some(token) = entry.unpublished_token {
                    self.witness.unpublished.push((entry.key, token));
                }
            }
        }
        self.project()
    }

    fn project(&mut self) -> OpenTurn {
        let projected = project_name(self.facts);
        match (projected, self.input.kind) {
            (Projected::Missing, _) if !self.input.create => Err(VfsError::NotFound),
            (Projected::Missing, HandleKind::Directory) => Err(VfsError::NotFound),
            (Projected::Missing, HandleKind::File) => self.create(),
            (_, _) if self.input.exclusive => Err(VfsError::Exists),
            (Projected::Directory, HandleKind::File) => Err(VfsError::IsDirectory),
            (Projected::File, HandleKind::Directory) => Err(VfsError::NotDirectory),
            (Projected::Directory, HandleKind::Directory) => {
                self.witness.unpublished.sort();
                if let Some(life_id) = self.witness.marker {
                    self.canonical = Some(DirectoryWitness::Marker { life_id });
                    let marker = marker_key(&self.input.key);
                    let request = VfsRequest::new(VfsAccess::Head, &self.bucket(), Some(&marker));
                    let call = authorize_call(&self.input.context, request);
                    return self.call(OpenStep::Witness, call);
                }
                self.canonical = select_witness(&self.witness);
                self.next_witness()
            }
            (Projected::File, HandleKind::File) => {
                let (scope, key) = (self.scope()?, self.input.key.clone());
                self.call(
                    OpenStep::Instance,
                    vfs_call(VfsEffect::LookupInstance { scope, key }),
                )
            }
        }
    }

    /// An implicit directory shows only through a child the caller may see: committed children
    /// in key order, page by page, then unpublished ones. The child only admits the caller.
    fn next_witness(&mut self) -> OpenTurn {
        self.witness.descendants.sort();
        let child = if !self.witness.descendants.is_empty() {
            self.witness.descendants.remove(0).0
        } else if self.probe_more && self.probe_after.is_some() {
            self.witnessing = true;
            return self.probe_call();
        } else if !self.witness.unpublished.is_empty() {
            self.witness.unpublished.remove(0).0
        } else {
            return Err(VfsError::NotFound);
        };
        let request = VfsRequest::new(VfsAccess::Head, &self.bucket(), Some(&child));
        let call = authorize_call(&self.input.context, request);
        self.call(OpenStep::Witness, call)
    }

    /// An existing stage is joined with its own identity; a committed head opens its life.
    fn instance_read(&mut self, result: IoResult) -> OpenTurn {
        match vfs_event(result)? {
            VfsEvent::Instance(Some(summary)) if summary.detached.is_none() => {
                self.identity = Some(summary.identity.clone());
                self.base_size = summary.base_limit;
                self.joined = Some(summary);
                self.open_instance()
            }
            VfsEvent::Instance(_) => {
                let head = self.head.clone().ok_or(VfsError::NotFound)?;
                let life_id = head.life_id.ok_or(VfsError::NotFound)?;
                self.identity = Some(HandleIdentity::File(FileIdentity::Committed { life_id }));
                let version = VersionKey::new(self.bucket(), &self.input.key, head.version_id);
                let read = (BLOB_VERSIONS_KEYSPACE, Key::from(version.to_bytes()?));
                self.call(OpenStep::Version, IoCall::Read(vec![read]))
            }
            other => Err(unexpected(&other)),
        }
    }

    fn version_read(&mut self, result: IoResult) -> OpenTurn {
        let [version] = aruna_core::rows::values::<1>(result)?;
        let version = version.ok_or(VfsError::StaleHandle)?;
        let version = BlobVersion::from_bytes(version.as_ref())?;
        let Some(location) = version.location_key() else {
            return self.open_instance();
        };
        let read = (BLOB_LOCATIONS_KEYSPACE, Key::from(location.to_bytes()));
        self.call(OpenStep::Location, IoCall::Read(vec![read]))
    }

    fn location_read(&mut self, result: IoResult) -> OpenTurn {
        let [location] = aruna_core::rows::values::<1>(result)?;
        let location = location.map(|value| BackendLocation::from_bytes(value.as_ref()));
        self.base_size = location
            .transpose()?
            .map_or(0, |location| location.blob_size);
        self.open_instance()
    }

    /// A new name binds a fresh watch token over its exact absent or marker predecessor.
    fn create(&mut self) -> OpenTurn {
        let protocol = self.input.context.protocol;
        let (parent, name) =
            super::super::path::split_parent(&self.input.key).ok_or(VfsError::InvalidName)?;
        check_component(name, protocol, NameUse::Create, parent.is_empty())?;
        check_key(&self.input.key)?;
        if !self.input.write {
            return Err(VfsError::Denied);
        }
        let token = self.ids.mint(self.now_ms);
        let predecessor = self.head.as_ref().map(|head| head.version_id);
        let install =
            WatchInstallOperation::new(&self.bucket(), &self.input.key, token, predecessor);
        self.identity = Some(HandleIdentity::File(FileIdentity::Unpublished {
            token,
            predecessor,
        }));
        let seed = token.to_bytes();
        self.call(OpenStep::Watch, IoCall::retry(install, &seed))
    }

    fn open_instance(&mut self) -> OpenTurn {
        let grant = self.grant.as_ref().ok_or(VfsError::Denied)?;
        let identity = self.identity.clone().ok_or(VfsError::NotFound)?;
        let base_version = self
            .joined
            .as_ref()
            .and_then(|summary| summary.base_version)
            .or_else(|| match identity {
                HandleIdentity::File(FileIdentity::Committed { .. }) => {
                    self.head.as_ref().map(|head| head.version_id)
                }
                _ => None,
            });
        self.base_version = base_version;
        // A writable NFS file open may upgrade to write in place later, so it carries its owner.
        let may_write = self.input.write
            || (self.input.context.protocol == VfsProtocol::Nfs
                && self.input.kind == HandleKind::File
                && !self.input.context.read_only
                && !self.input.mount_id.is_nil());
        let owner = (may_write || self.input.delete_on_close).then(|| StageOwner {
            user: grant.owner,
            access_key: self.input.context.access_key.clone(),
            mount_id: self.input.mount_id,
            scope: self.input.stage_scope.clone(),
        });
        let request = OpenRequest {
            scope: self.scope()?,
            key: self.input.key.clone(),
            kind: self.input.kind,
            handle_id: self.joined.as_ref().and_then(|summary| summary.handle_id),
            identity,
            open_id: self.input.open_id,
            protocol: self.input.context.protocol,
            share: self.input.share,
            delete_on_close: self.input.delete_on_close,
            owner,
            base_size: self.base_size,
            group_id: grant.bucket.group_id,
            base_version,
        };
        self.call(OpenStep::Opened, vfs_call(VfsEffect::OpenInstance(request)))
    }

    fn instance_opened(&mut self, result: IoResult) -> OpenTurn {
        let (instance_id, created, size, change) = match vfs_event(result)? {
            VfsEvent::Opened {
                instance_id,
                created,
                size,
                change,
            } => (instance_id, created, size, change),
            other => return Err(unexpected(&other)),
        };
        self.opened = Some((instance_id, created, size, change));
        let known = self.joined.as_ref().and_then(|summary| summary.handle_id);
        if !self.input.stable || known.is_some() {
            return self.finish();
        }
        // The permit is held, so the claim runs as a plain child, never through its own permit.
        let claim = HandleClaim {
            scope: self.scope()?,
            key: self.input.key.clone(),
            identity: self.identity.clone().ok_or(VfsError::NotFound)?,
            mode: self.input.mode,
            exclusive_create: self.exclusive_create.filter(|_| created),
        };
        let claim = ClaimHandleOperation::new(claim, change, self.now_ms);
        let seed = self.input.open_id.to_bytes();
        self.call(OpenStep::Handle, IoCall::retry(claim, &seed))
    }

    fn finish(&mut self) -> OpenTurn {
        let (instance_id, created, size, change) = self.opened.ok_or(VfsError::NotFound)?;
        let output = OpenResult {
            instance_id,
            identity: self.identity.clone().ok_or(VfsError::NotFound)?,
            handle: self.handle,
            size,
            created,
            change,
            grant: self.grant.clone().ok_or(VfsError::Denied)?,
        };
        self.opened = None;
        let calls = self.held.release();
        Ok(Next::Then { output, calls })
    }
}

/// Installs the watch token of a new name only while its head is still the exact absent or
/// marker predecessor and no other token holds the name.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct WatchInstallOperation {
    pub bucket: String,
    pub key: String,
    pub token: Ulid,
    pub predecessor: Option<Ulid>,
    step: WatchStep,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WatchStep {
    Read,
    Written,
}

impl Operation for WatchInstallOperation {
    type Output = ();
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<()>, VfsError> {
        Ok(Next::Call(IoCall::Read(name_reads(
            &self.bucket,
            &self.key,
        )?)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, VfsError> {
        if self.step == WatchStep::Written {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let [head, token] = aruna_core::rows::values::<2>(result)?;
        let head = head_of(head.as_ref())?;
        let same = head.as_ref().map(|head| head.version_id) == self.predecessor;
        if !same || live_life(head.as_ref()).is_some() || token_of(token.as_ref())?.is_some() {
            return Err(VfsError::Exists);
        }
        self.step = WatchStep::Written;
        let row = watch_row(&self.bucket, &self.key, self.token)?;
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl WatchInstallOperation {
    pub(crate) fn new(bucket: &str, key: &str, token: Ulid, predecessor: Option<Ulid>) -> Self {
        Self {
            bucket: bucket.to_string(),
            key: key.to_string(),
            token,
            predecessor,
            step: WatchStep::Read,
        }
    }
}
