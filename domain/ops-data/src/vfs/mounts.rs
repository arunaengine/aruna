//! NFS mount bindings and bucket scope reads: creation, idempotent worker-pool mounts,
//! lookup, revocation and bucket incarnation queries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::{Duration, SystemTime};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{BUCKET_CREATION_KEYSPACE, S3_BUCKET_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::storage::blob::{BucketInfo, UserAccess, incarnation};
use aruna_core::structs::storage::vfs::{
    BucketScope, MOUNT_TAG, NfsMountBinding, NfsMountTarget, VfsKey,
};
use aruna_core::types::{GroupId, Key};
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::hosts::{OwnedRowsOperation, check_networks, owned_host, pool_host};
use super::policy::{VfsAccess, VfsAccessContext, VfsGrant, VfsRequest, authorize_call, grant_of};
use super::{STATE_PAGE, VfsError, record_of, revoke_call, state_page, state_read, state_row};
use crate::s3::access::admit::{
    AdmitOwnerConfig, AdmitOwnerError, AdmitOwnerOperation, check_credential_usable,
    is_local_access,
};
use crate::s3::access::get::{GetAccessError, GetAccessOperation};

/// Lists a caller's mounts, optionally of one host; see [`OwnedRowsOperation`].
pub type ListMountsOperation = OwnedRowsOperation<NfsMountBinding>;

/// A new mount binding of an enrolled host.
#[derive(Clone, Debug, PartialEq)]
pub struct MountInput {
    /// The caller's live credential whose grants admit every request of the mount.
    pub context: VfsAccessContext,
    pub caller: UserId,
    pub host_id: Ulid,
    pub group_id: GroupId,
    /// Target bucket for bucket/folder mounts; empty when `job_id` is set.
    pub bucket: String,
    /// A folder prefix, canonicalized; `None` exports the whole bucket.
    pub prefix: Option<String>,
    /// Target job id for an immutable read-only job input view mount.
    pub job_id: Option<JobId>,
    pub read_only: bool,
    pub allowed_networks: Vec<String>,
    pub display_uid: u32,
    pub display_gid: u32,
    pub mode: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MountStep {
    Authorize,
    Access,
    Owner,
    Host,
    Written,
}

/// Binds a mount to its owner's host: the credential, owner and local ordinary bucket (or
/// read-only job input view) are admitted live, the target is canonical and the host is checked
/// again in the write.
#[derive(Debug, PartialEq)]
pub struct CreateMountOperation {
    input: MountInput,
    step: MountStep,
    ids: IdMint,
    now_ms: u64,
    binding: Option<NfsMountBinding>,
    /// The host is a live trusted worker pool rather than one the caller owns.
    worker_pool: bool,
    /// The caller's own mount id, which makes a repeated create return the same binding.
    fixed_mount_id: Option<Ulid>,
}

impl CreateMountOperation {
    pub fn new(input: MountInput) -> Self {
        Self {
            input,
            step: MountStep::Authorize,
            ids: IdMint::default(),
            now_ms: 0,
            binding: None,
            worker_pool: false,
            fixed_mount_id: None,
        }
    }

    /// Creates the mount under `mount_id`; an existing equal binding is returned unchanged and
    /// a different one is a conflict.
    pub fn with_mount_id(mut self, mount_id: Ulid) -> Self {
        self.fixed_mount_id = Some(mount_id);
        self
    }

    /// Binds the mount to a live trusted worker pool host instead of one the caller owns.
    pub fn for_worker_pool(mut self) -> Self {
        self.worker_pool = true;
        self
    }

    fn target(&self, incarnation: u128) -> Result<NfsMountTarget, VfsError> {
        if let Some(job_id) = self.input.job_id {
            return Ok(NfsMountTarget::JobInputView { job_id });
        }
        let bucket = &self.input.bucket;
        let target = match self.input.prefix.as_deref() {
            Some(prefix) => NfsMountTarget::for_folder(bucket, incarnation, prefix),
            None => NfsMountTarget::for_bucket(bucket, incarnation),
        };
        target.map_err(|_| VfsError::InvalidName)
    }

    fn start_host(&mut self, target: NfsMountTarget) -> Result<Next<NfsMountBinding>, VfsError> {
        let mount_id = (self.fixed_mount_id).unwrap_or_else(|| self.ids.mint(self.now_ms));
        self.binding = Some(NfsMountBinding {
            mount_id,
            host_id: self.input.host_id,
            owner: self.input.caller,
            access_key: self.input.context.access_key.clone(),
            group_id: self.input.group_id,
            target,
            read_only: self.input.read_only,
            allowed_networks: self.input.allowed_networks.clone(),
            display_uid: self.input.display_uid,
            display_gid: self.input.display_gid,
            mode: self.input.mode,
            created_at_ms: self.now_ms,
            revoked_at_ms: None,
        });
        self.step = MountStep::Host;
        let mut keys = vec![VfsKey::Host(self.input.host_id)];
        if self.fixed_mount_id.is_some() {
            keys.push(VfsKey::Mount(mount_id));
        }
        Ok(Next::Call(state_read(&keys)?))
    }

    fn authorized(&mut self, grant: VfsGrant) -> Result<Next<NfsMountBinding>, VfsError> {
        if grant.owner != self.input.caller || grant.access.group_id != self.input.group_id {
            return Err(VfsError::Denied);
        }
        let target = self.target(grant.incarnation)?;
        self.start_host(target)
    }

    fn access_loaded(&mut self, result: IoResult) -> Result<Next<NfsMountBinding>, VfsError> {
        let access = match result.child::<UserAccess, GetAccessError>()? {
            Ok(access) => access,
            Err(GetAccessError::NotFound) => return Err(VfsError::Denied),
            Err(error) => return Err(VfsError::Storage(error.to_string())),
        };
        let now = SystemTime::UNIX_EPOCH + Duration::from_millis(self.input.context.now_ms);
        if !is_local_access(&access)
            || check_credential_usable(&access, now).is_err()
            || access.user_identity != self.input.caller
            || access.group_id != self.input.group_id
        {
            return Err(VfsError::Denied);
        }
        let owner = AdmitOwnerOperation::new(AdmitOwnerConfig {
            realm_id: self.input.context.realm_id,
            access_key: self.input.context.access_key.clone(),
            user_id: access.user_identity,
            issued_by: access.issued_by,
            revoke: false,
        });
        self.step = MountStep::Owner;
        Ok(Next::Call(IoCall::child(owner)))
    }
}

impl Operation for CreateMountOperation {
    type Output = NfsMountBinding;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<NfsMountBinding>, VfsError> {
        check_networks(&self.input.allowed_networks)?;
        if self.input.job_id.is_some() {
            if !self.input.read_only {
                return Err(VfsError::ReadOnly);
            }
            if !self.input.bucket.is_empty() || self.input.prefix.is_some() {
                return Err(VfsError::InvalidName);
            }
            self.step = MountStep::Access;
            let access = GetAccessOperation::new(self.input.context.access_key.clone());
            return Ok(Next::Call(IoCall::child(access)));
        }
        let bucket = self.input.bucket.clone();
        let mut request = VfsRequest::new(VfsAccess::List, &bucket, None);
        request.prefix = self.input.prefix.clone();
        Ok(Next::Call(authorize_call(&self.input.context, request)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<NfsMountBinding>, VfsError> {
        match self.step {
            MountStep::Authorize => self.authorized(grant_of(result)?),
            MountStep::Access => self.access_loaded(result),
            MountStep::Owner => {
                match result.child::<(), AdmitOwnerError>()? {
                    Ok(()) => {}
                    Err(
                        AdmitOwnerError::IssuerUnknown
                        | AdmitOwnerError::Revoked
                        | AdmitOwnerError::Deactivated
                        | AdmitOwnerError::MalformedNode,
                    ) => return Err(VfsError::Denied),
                    Err(error) => {
                        return Err(VfsError::Storage(error.to_string()));
                    }
                }
                let target = self.target(0)?;
                self.start_host(target)
            }
            MountStep::Host => {
                let mut rows = result.values()?.into_iter();
                let row = rows.next().flatten();
                match self.worker_pool {
                    true => pool_host(row.as_ref())?,
                    false => owned_host(row.as_ref(), self.input.caller)?,
                };
                let binding = self.binding.as_ref().ok_or(VfsError::Conflict)?;
                let stored = rows.next().flatten();
                if let Some(mut existing) = record_of::<NfsMountBinding>(stored.as_ref())? {
                    // A revoked mount id is never bound again, also not by a retried create.
                    if existing.revoked_at_ms.is_some() {
                        return Err(VfsError::Denied);
                    }
                    // Every field but the creation time must match for the create to repeat.
                    let created_at_ms = existing.created_at_ms;
                    existing.created_at_ms = binding.created_at_ms;
                    if existing != *binding {
                        return Err(VfsError::Conflict);
                    }
                    existing.created_at_ms = created_at_ms;
                    self.binding = None;
                    return Ok(Next::Done(existing));
                }
                let write = state_row(&VfsKey::Mount(binding.mount_id), binding)?;
                // The host row is read in the same transaction, so a revocation conflicts.
                self.step = MountStep::Written;
                Ok(Next::Call(IoCall::Write(vec![write])))
            }
            MountStep::Written => {
                result.done()?;
                self.binding
                    .take()
                    .map(Next::Done)
                    .ok_or(VfsError::Conflict)
            }
        }
    }

    /// The authorization child runs on its own; the host read and the write share one
    /// transaction that opens at the host read.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

/// Reads or deletes one mount of its owner; a deletion keeps the row as a revoked tombstone
/// and revokes the mount's live state.
#[derive(Debug, PartialEq)]
pub struct MountRowOperation {
    mount_id: Ulid,
    caller: UserId,
    delete: bool,
    now_ms: u64,
    found: Option<NfsMountBinding>,
}

/// Reads one mount; see [`MountRowOperation`].
pub type GetMountOperation = MountRowOperation;
/// Deletes one mount; see [`MountRowOperation`].
pub type DeleteMountOperation = MountRowOperation;

impl MountRowOperation {
    pub fn get(mount_id: Ulid, caller: UserId) -> Self {
        Self {
            mount_id,
            caller,
            delete: false,
            now_ms: 0,
            found: None,
        }
    }

    pub fn delete(mount_id: Ulid, caller: UserId) -> Self {
        Self {
            delete: true,
            ..Self::get(mount_id, caller)
        }
    }
}

impl Operation for MountRowOperation {
    type Output = NfsMountBinding;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<NfsMountBinding>, VfsError> {
        Ok(Next::Call(state_read(&[VfsKey::Mount(self.mount_id)])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<NfsMountBinding>, VfsError> {
        if let Some(binding) = self.found.take() {
            result.done()?;
            return Ok(Next::Then {
                output: binding,
                calls: vec![revoke_call(None, Some(self.mount_id))],
            });
        }
        let [row] = aruna_core::rows::values::<1>(result)?;
        let mut binding = record_of::<NfsMountBinding>(row.as_ref())?.ok_or(VfsError::NotFound)?;
        if binding.revoked_at_ms.is_some() || binding.owner != self.caller {
            return Err(VfsError::NotFound);
        }
        if !self.delete {
            return Ok(Next::Done(binding));
        }
        binding.revoked_at_ms = Some(self.now_ms.max(1));
        let write = state_row(&VfsKey::Mount(self.mount_id), &binding)?;
        self.found = Some(binding);
        Ok(Next::Call(IoCall::Write(vec![write])))
    }

    fn transaction(&self) -> TransactionMode {
        match self.delete {
            true => TransactionMode::Write,
            false => TransactionMode::None,
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

/// Revokes every mount bound to one access key, as when that key is revoked, and the live
/// state of each one. The rows are read and kept as revoked tombstones in one transaction.
#[derive(Debug, PartialEq)]
pub struct RevokeMountsOperation {
    access_key: String,
    after: Option<Key>,
    now_ms: u64,
    found: Vec<NfsMountBinding>,
    deleted: bool,
}

impl RevokeMountsOperation {
    pub fn new(access_key: String) -> Self {
        Self {
            access_key,
            after: None,
            now_ms: 0,
            found: Vec::new(),
            deleted: false,
        }
    }

    fn page(&self) -> IoCall {
        state_page(vec![MOUNT_TAG], self.after.clone(), STATE_PAGE)
    }
}

impl Operation for RevokeMountsOperation {
    type Output = usize;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<usize>, VfsError> {
        Ok(Next::Call(self.page()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<usize>, VfsError> {
        if self.deleted {
            result.done()?;
            let calls =
                (self.found.iter()).map(|binding| revoke_call(None, Some(binding.mount_id)));
            return Ok(Next::Then {
                output: self.found.len(),
                calls: calls.collect(),
            });
        }
        let (rows, next) = result.page()?;
        let full = rows.len() >= STATE_PAGE;
        for (key, value) in rows {
            self.after = Some(key);
            let Some(mut binding) = record_of::<NfsMountBinding>(Some(&value))? else {
                continue;
            };
            if binding.revoked_at_ms.is_none() && binding.access_key == self.access_key {
                binding.revoked_at_ms = Some(self.now_ms.max(1));
                self.found.push(binding);
            }
        }
        if next.is_some() && full {
            return Ok(Next::Call(self.page()));
        }
        if self.found.is_empty() {
            return Ok(Next::Done(0));
        }
        let writes =
            (self.found.iter()).map(|binding| state_row(&VfsKey::Mount(binding.mount_id), binding));
        self.deleted = true;
        Ok(Next::Call(IoCall::Write(writes.collect::<Result<_, _>>()?)))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

/// Reads the live incarnation scope of a local bucket so frontends and REST handlers can bind
/// mounts or inspect retained stages without issuing raw storage effects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketScopeOperation {
    bucket: String,
}

impl BucketScopeOperation {
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
        }
    }
}

impl Operation for BucketScopeOperation {
    type Output = BucketScope;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<BucketScope>, VfsError> {
        let key = Key::from(self.bucket.as_bytes());
        Ok(Next::Call(IoCall::Read(vec![
            (S3_BUCKET_KEYSPACE.to_string(), key.clone()),
            (BUCKET_CREATION_KEYSPACE.to_string(), key),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<BucketScope>, VfsError> {
        let [bucket, creation] = aruna_core::rows::values::<2>(result)?;
        let Some(bucket) = bucket else {
            return Err(VfsError::NotFound);
        };
        let info = BucketInfo::from_bytes(&bucket)
            .map_err(|error| VfsError::Storage(error.to_string()))?;
        if info.distribution.is_some() {
            return Err(VfsError::Distributed);
        }
        Ok(Next::Done(BucketScope::new(
            self.bucket.clone(),
            incarnation(creation.as_deref()),
        )))
    }
}

/// Reads one mount binding by mount id without requiring a REST admin caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LookupMountOperation {
    mount_id: Ulid,
}

impl LookupMountOperation {
    pub fn new(mount_id: Ulid) -> Self {
        Self { mount_id }
    }
}

impl Operation for LookupMountOperation {
    type Output = Option<NfsMountBinding>;
    type Error = VfsError;

    fn first(&mut self) -> Result<Next<Option<NfsMountBinding>>, VfsError> {
        Ok(Next::Call(state_read(&[VfsKey::Mount(self.mount_id)])?))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<NfsMountBinding>>, VfsError> {
        let [row] = aruna_core::rows::values::<1>(result)?;
        let binding = record_of::<NfsMountBinding>(row.as_ref())?;
        let live = binding.filter(|binding| binding.revoked_at_ms.is_none());
        Ok(Next::Done(live))
    }
}

#[cfg(test)]
#[path = "mounts_tests.rs"]
mod tests;
