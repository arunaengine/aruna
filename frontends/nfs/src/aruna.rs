//! The Aruna side of the NFS server: enrolled hosts, mount bindings, live bucket and folder
//! exports through the shared file server operations, and immutable job input views.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod admit;
mod bodies;
mod exports;
mod views;
mod writes;

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::Arc;

use aruna_core::id::NodeId;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::vfs::{HandleIdentity, NfsMountBinding, NfsMountTarget};
use aruna_ops_data::vfs::VfsError;
use aruna_ops_work::jobs::workflow::input_view::ViewError;
use aruna_runner::driver::DriverContext;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::broadcast;
use ulid::Ulid;

use crate::backend::{
    AttributeChange, Caller, ChangeInfo, CreateMode, CreateReply, DirectoryPage, HandleStatus,
    HostIdentity, IoState, LockError, LockKind, LockRange, MountExport, NfsBackend,
    ObjectAttributes, ObjectRef, OwnerKey, ReadReply, ReplayGrant, Revocation, ShareRequest,
    WriteReply,
};
use crate::types::{NfsStat4, StableHow};

pub use admit::network_allows;

/// The object id of a live export's root directory; durable handle ids start above it.
pub const LIVE_ROOT: u64 = 0;
/// Revocations a slow server task may lag behind before it resubscribes.
const REVOCATION_BACKLOG: usize = 256;
/// Directory cookie names kept in memory; an evicted cookie resumes from its durable position.
const COOKIE_CACHE: usize = 65_536;

/// The NFS backend over Aruna local buckets, scoped folders and job input views. Every call
/// drives the shared operations through the runner; AUTH_SYS ids never select a principal.
pub struct ArunaNfsBackend {
    context: Arc<DriverContext>,
    realm_id: RealmId,
    node_id: NodeId,
    events: broadcast::Sender<Revocation>,
    tables: Mutex<Tables>,
    /// The directory cookie verifier of this server instance.
    verifier: [u8; 8],
}

impl ArunaNfsBackend {
    pub fn new(config: ArunaNfsConfig) -> Self {
        let (events, _) = broadcast::channel(REVOCATION_BACKLOG);
        let boot = Ulid::generate().to_bytes();
        let mut verifier = [0; 8];
        verifier.copy_from_slice(&boot[8..]);
        Self {
            context: config.context,
            realm_id: config.realm_id,
            node_id: config.node_id,
            events,
            tables: Mutex::new(Tables::default()),
            verifier,
        }
    }

    /// Forwards one revocation from the node's file server adapter to every NFS server task,
    /// and drops the bookkeeping of a deleted binding; its opens and locks stay releasable.
    pub fn publish_revocation(&self, event: Revocation) {
        if let Revocation::Mount(mount_id) = &event {
            let mut tables = self.tables.lock();
            if let Some(binding) = tables.mounts.remove(mount_id) {
                tables.closing.insert(*mount_id, binding);
            }
            tables.cookies.forget(*mount_id);
            tables.exclusive.retain(|(mount, _), _| mount != mount_id);
            let other_mount = |object: &ObjectRef| object.mount_id != *mount_id;
            tables
                .closed_errors
                .retain(|(object, _), _| other_mount(object));
        }
        // No subscriber means no server runs yet; nothing holds state to revoke.
        let _ = self.events.send(event);
    }

    /// The binding `caller`'s export was admitted with in this compound.
    fn binding(&self, caller: &Caller) -> Result<NfsMountBinding, NfsStat4> {
        let tables = self.tables.lock();
        let binding = tables.mounts.get(&caller.export.mount_id).cloned();
        binding.ok_or(NfsStat4::Stale)
    }

    /// The binding a close or unlock releases through, also after the binding was deleted.
    fn release_binding(&self, caller: &Caller) -> Result<NfsMountBinding, NfsStat4> {
        let tables = self.tables.lock();
        let mount_id = caller.export.mount_id;
        let binding = tables.mounts.get(&mount_id);
        let binding = binding.or_else(|| tables.closing.get(&mount_id)).cloned();
        binding.ok_or(NfsStat4::Stale)
    }

    /// Forgets a deleted binding once none of its opens or locks remain.
    fn settle_closing(&self, mount_id: Ulid) {
        let mut tables = self.tables.lock();
        if !tables.closing.contains_key(&mount_id) {
            return;
        }
        let held = |object: &ObjectRef| object.mount_id == mount_id;
        let busy = tables.opens.keys().any(|(object, _)| held(object))
            || tables.created.keys().any(|(object, _)| held(object))
            || tables.locks.keys().any(|(object, _)| held(object));
        if !busy {
            tables.closing.remove(&mount_id);
        }
    }
}

impl ArunaNfsBackend {
    /// Records a granted lock range of `owner`.
    fn remember_lock(&self, object: ObjectRef, owner: &OwnerKey, range: LockRange) {
        let mut tables = self.tables.lock();
        let held = tables.locks.entry((object, owner.clone())).or_default();
        held.push(range);
    }

    /// Cuts the unlocked range out of the ranges of `owner`; answers whether any lock remains.
    fn forget_lock(&self, object: ObjectRef, owner: &OwnerKey, range: LockRange) -> bool {
        let mut tables = self.tables.lock();
        let key = (object, owner.clone());
        let Some(held) = tables.locks.get_mut(&key) else {
            return false;
        };
        let end = range.offset.saturating_add(range.length);
        let pieces = held.iter().flat_map(|lock| {
            let lock_end = lock.offset.saturating_add(lock.length);
            let before = (lock.offset, lock_end.min(range.offset));
            [before, (lock.offset.max(end), lock_end)]
        });
        *held = (pieces.filter(|(start, end)| start < end))
            .map(|(offset, end)| LockRange {
                offset,
                length: end - offset,
            })
            .collect();
        let remaining = !held.is_empty();
        if !remaining {
            tables.locks.remove(&key);
        }
        remaining
    }
}

impl NfsBackend for ArunaNfsBackend {
    async fn enrolled_host(&self, fingerprint: [u8; 32], peer: IpAddr) -> Option<HostIdentity> {
        self.admit_host(fingerprint, peer).await
    }

    async fn loopback_host(&self, peer: IpAddr) -> Option<HostIdentity> {
        self.admit_loopback(peer).await
    }

    async fn mount_export(
        &self,
        host: &HostIdentity,
        peer: IpAddr,
        mount_id: Ulid,
    ) -> Result<MountExport, NfsStat4> {
        self.admit_mount(host, peer, mount_id).await
    }

    async fn recheck_replay(&self, grant: &ReplayGrant) -> Result<(), NfsStat4> {
        self.recheck_grant(grant).await
    }

    async fn resolve(&self, caller: &Caller, object: ObjectRef) -> HandleStatus {
        let Ok(binding) = self.binding(caller) else {
            return HandleStatus::Stale;
        };
        match job_view(&binding) {
            true => self.view_resolve(&binding, object).await,
            false => self.live_resolve(&binding, object).await,
        }
    }

    async fn lookup(
        &self,
        caller: &Caller,
        directory: ObjectRef,
        name: &str,
    ) -> Result<ObjectRef, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => self.view_lookup(&binding, directory, name).await,
            false => self.live_lookup(&binding, directory, name).await,
        }
    }

    async fn parent(&self, caller: &Caller, object: ObjectRef) -> Result<ObjectRef, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => self.view_parent(&binding, object).await,
            false => self.live_parent(&binding, object).await,
        }
    }

    async fn attributes(
        &self,
        caller: &Caller,
        object: ObjectRef,
    ) -> Result<ObjectAttributes, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => self.view_attributes(&binding, object).await,
            false => self.live_attributes(&binding, object).await,
        }
    }

    async fn access(
        &self,
        caller: &Caller,
        object: ObjectRef,
        requested: u32,
    ) -> Result<u32, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => self.view_access(&binding, object, requested).await,
            false => self.live_access(&binding, object, requested).await,
        }
    }

    async fn set_attributes(
        &self,
        caller: &Caller,
        object: ObjectRef,
        state: &IoState,
        change: &AttributeChange,
    ) -> Result<(), NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => Err(NfsStat4::ReadOnly),
            false => self.live_setattr(&binding, object, state, change).await,
        }
    }

    async fn read_directory(
        &self,
        caller: &Caller,
        directory: ObjectRef,
        cookie: u64,
        verifier: [u8; 8],
        limit: usize,
    ) -> Result<DirectoryPage, NfsStat4> {
        let binding = self.binding(caller)?;
        let position = (cookie, verifier, limit);
        match job_view(&binding) {
            true => self.view_directory(&binding, directory, position).await,
            false => self.live_directory(&binding, directory, position).await,
        }
    }

    async fn open(
        &self,
        caller: &Caller,
        object: ObjectRef,
        share: &ShareRequest,
    ) -> Result<(), NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => self.view_open(&binding, object, share).await,
            false => self.live_open(&binding, object, share).await,
        }
    }

    async fn close(
        &self,
        caller: &Caller,
        object: ObjectRef,
        owner: &OwnerKey,
    ) -> Result<(), NfsStat4> {
        let binding = self.release_binding(caller)?;
        let closed = match job_view(&binding) {
            true => Ok(()),
            false => self.live_close(caller, &binding, object, owner).await,
        };
        self.settle_closing(binding.mount_id);
        closed
    }

    async fn release_open(
        &self,
        caller: &Caller,
        object: ObjectRef,
        owner: &OwnerKey,
    ) -> Result<(), NfsStat4> {
        // A close that ended the open released it, whatever it answered the client; one that
        // kept it stays pending, also when it failed as stale.
        let _ = self.close(caller, object, owner).await;
        let key = (object, owner.clone());
        let mut tables = self.tables.lock();
        tables.closed_errors.remove(&key);
        match tables.opens.contains_key(&key) {
            true => Err(NfsStat4::Delay),
            false => Ok(()),
        }
    }

    async fn read(
        &self,
        caller: &Caller,
        object: ObjectRef,
        state: &IoState,
        offset: u64,
        count: u32,
    ) -> Result<ReadReply, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => self.view_read(&binding, object, offset, count).await,
            false => self.live_read(&binding, object, state, offset, count).await,
        }
    }

    async fn write(
        &self,
        caller: &Caller,
        object: ObjectRef,
        state: &IoState,
        offset: u64,
        data: Bytes,
        stable: StableHow,
    ) -> Result<WriteReply, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => Err(NfsStat4::ReadOnly),
            false => {
                let write = (offset, data, stable);
                self.live_write(&binding, object, state, write).await
            }
        }
    }

    async fn commit(
        &self,
        caller: &Caller,
        object: ObjectRef,
        _offset: u64,
        _count: u32,
    ) -> Result<[u8; 8], NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => Err(NfsStat4::ReadOnly),
            false => self.live_commit(&binding, object).await,
        }
    }

    async fn create_file(
        &self,
        caller: &Caller,
        directory: ObjectRef,
        name: &str,
        mode: CreateMode,
        share: &ShareRequest,
        change: &AttributeChange,
    ) -> Result<CreateReply, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => Err(NfsStat4::ReadOnly),
            false => {
                let request = (name, mode, change);
                self.live_create(&binding, directory, request, share).await
            }
        }
    }

    async fn create_directory(
        &self,
        caller: &Caller,
        directory: ObjectRef,
        name: &str,
        _change: &AttributeChange,
    ) -> Result<CreateReply, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => Err(NfsStat4::ReadOnly),
            false => self.live_mkdir(&binding, directory, name).await,
        }
    }

    async fn remove(
        &self,
        caller: &Caller,
        directory: ObjectRef,
        name: &str,
    ) -> Result<ChangeInfo, NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => Err(NfsStat4::ReadOnly),
            false => self.live_remove(&binding, directory, name).await,
        }
    }

    async fn rename(
        &self,
        caller: &Caller,
        source: ObjectRef,
        old: &str,
        target: ObjectRef,
        new: &str,
    ) -> Result<(ChangeInfo, ChangeInfo), NfsStat4> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => Err(NfsStat4::ReadOnly),
            false => {
                let names = (source, old, target, new);
                self.live_rename(&binding, names).await
            }
        }
    }

    async fn lock(
        &self,
        caller: &Caller,
        object: ObjectRef,
        owner: &OwnerKey,
        kind: LockKind,
        range: LockRange,
    ) -> Result<(), LockError> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            true => self.view_lock(object, owner, kind, range),
            false => self.live_lock(&binding, object, owner, (kind, range)).await,
        }
    }

    async fn test_lock(
        &self,
        caller: &Caller,
        object: ObjectRef,
        owner: &OwnerKey,
        kind: LockKind,
        range: LockRange,
    ) -> Result<(), LockError> {
        let binding = self.binding(caller)?;
        match job_view(&binding) {
            // Only read locks exist on a read-only view, and they never conflict.
            true => Ok(()),
            false => self.live_test(&binding, object, owner, (kind, range)).await,
        }
    }

    async fn unlock(
        &self,
        caller: &Caller,
        object: ObjectRef,
        owner: &OwnerKey,
        range: LockRange,
    ) -> Result<bool, NfsStat4> {
        let binding = self.release_binding(caller)?;
        let remaining = match job_view(&binding) {
            true => Ok(self.forget_lock(object, owner, range)),
            false => self.live_unlock(&binding, object, owner, range).await,
        };
        self.settle_closing(binding.mount_id);
        remaining
    }

    fn revocations(&self) -> broadcast::Receiver<Revocation> {
        self.events.subscribe()
    }
}

/// What the node supplies to the NFS backend.
#[derive(Clone)]
pub struct ArunaNfsConfig {
    pub context: Arc<DriverContext>,
    pub realm_id: RealmId,
    pub node_id: NodeId,
}

/// The NFS status of a file server failure.
pub fn vfs_status(error: &VfsError) -> NfsStat4 {
    match error {
        VfsError::NotFound => NfsStat4::NoEntry,
        VfsError::Denied
        | VfsError::Distributed
        | VfsError::VaultLocked
        | VfsError::KeyRequired
        | VfsError::Quarantined
        | VfsError::DeletePending => NfsStat4::Access,
        VfsError::InvalidName => NfsStat4::Invalid,
        VfsError::IsDirectory => NfsStat4::IsDirectory,
        VfsError::NotDirectory => NfsStat4::NotDirectory,
        VfsError::NotEmpty => NfsStat4::NotEmpty,
        VfsError::Exists => NfsStat4::Exist,
        VfsError::CrossExport => NfsStat4::Xdev,
        VfsError::ReadOnly => NfsStat4::ReadOnly,
        VfsError::QuotaExceeded => NfsStat4::QuotaExceeded,
        VfsError::NoSpace => NfsStat4::NoSpace,
        VfsError::ShareViolation => NfsStat4::ShareDenied,
        VfsError::LockConflict => NfsStat4::Denied,
        VfsError::StaleHandle => NfsStat4::Stale,
        VfsError::ExpiredHandle => NfsStat4::FilehandleExpired,
        VfsError::BadCookie => NfsStat4::BadCookie,
        VfsError::Conflict | VfsError::Unavailable(_) => NfsStat4::Delay,
        VfsError::CorruptStage | VfsError::Storage(_) | VfsError::Vfs(_) => NfsStat4::Io,
    }
}

/// The NFS status of a job input view failure; a view never substitutes another version.
pub fn view_status(error: &ViewError) -> NfsStat4 {
    match error {
        ViewError::NotFound => NfsStat4::NoEntry,
        ViewError::Denied | ViewError::Locked | ViewError::KeyRequired => NfsStat4::Access,
        ViewError::MissingVersion => NfsStat4::Stale,
        ViewError::Unavailable(_) | ViewError::AmbiguousTree => NfsStat4::Io,
    }
}

/// One NFS open of an owner on a shared file instance.
#[derive(Clone, Debug, PartialEq)]
struct OpenSlot {
    open_id: Ulid,
    instance_id: u64,
    key: String,
    write: bool,
    identity: HandleIdentity,
    /// The committed version the instance's untouched bytes come from.
    version_id: Option<Ulid>,
    size: u64,
    access: u32,
    deny: u32,
}

/// The name each issued directory cookie was emitted for, by mount and cookie, oldest first
/// out once full.
#[derive(Default)]
struct CookieCache {
    names: HashMap<(Ulid, u64), String>,
    order: VecDeque<(Ulid, u64)>,
}

impl CookieCache {
    fn insert(&mut self, cookie: (Ulid, u64), name: String) {
        if self.names.insert(cookie, name).is_none() {
            self.order.push_back(cookie);
        }
        while self.names.len() > COOKIE_CACHE {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.names.remove(&oldest);
        }
    }

    fn get(&self, cookie: &(Ulid, u64)) -> Option<String> {
        self.names.get(cookie).cloned()
    }

    fn forget(&mut self, mount_id: Ulid) {
        self.names.retain(|(mount, _), _| *mount != mount_id);
        self.order.retain(|(mount, _)| *mount != mount_id);
    }
}

/// Protocol bookkeeping only; every request admits its caller again from live state.
#[derive(Default)]
struct Tables {
    /// The binding each export of the current compounds was admitted with.
    mounts: HashMap<Ulid, NfsMountBinding>,
    /// Deleted bindings whose opens and locks the engine still releases.
    closing: HashMap<Ulid, NfsMountBinding>,
    opens: HashMap<(ObjectRef, OwnerKey), OpenSlot>,
    /// The answer of each close that ended its open with an error, so a retried CLOSE of the
    /// same stateid gets it again; a new open of the owner or its release forgets it.
    closed_errors: HashMap<(ObjectRef, OwnerKey), NfsStat4>,
    /// The open of a new file with its creating owner's modes, until that owner's OPEN takes
    /// it over.
    created: HashMap<(ObjectRef, OwnerKey), OpenSlot>,
    cookies: CookieCache,
    /// Exclusive create verifier and the durable handle of the file it created.
    exclusive: HashMap<(Ulid, String), ([u8; 8], ObjectRef)>,
    locks: HashMap<(ObjectRef, OwnerKey), Vec<LockRange>>,
    write_verifier: Option<[u8; 8]>,
}

impl Tables {
    /// Drops an open that ended, but not one its owner made of the same file meanwhile.
    fn end_open(&mut self, key: &(ObjectRef, OwnerKey), open_id: Ulid) -> bool {
        let ended = self
            .opens
            .get(key)
            .is_some_and(|slot| slot.open_id == open_id);
        if ended {
            self.opens.remove(key);
        }
        ended
    }
}

/// Whether a binding exports an immutable job input view.
fn job_view(binding: &NfsMountBinding) -> bool {
    matches!(binding.target, NfsMountTarget::JobInputView { .. })
}

#[cfg(test)]
#[path = "aruna_tests.rs"]
mod aruna_tests;
