//! Transfers LFS content through Aruna object operations on any document holder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::git::{GitRecord, LfsObject, StoredObject};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::object_permission_path;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::structs::storage::routing::NodeRouting;
use ulid::Ulid;

use super::access::{Repository, RepositoryOperation};
use super::objects::{self, Blob, StoreObjectOperation};
use super::state::reduce;
use super::{GitError, records};
use crate::replication::bao_read::{BaoReadError, BaoReadOutput};
use crate::replication::managed_read::ManagedReadOperation;
use aruna_core::git_state::Ancestry;
use aruna_core::replication_protocol::{BaoReadRequest, BaoReadTarget};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;

type Document = MetadataRegistryRecord;

/// The stored location of an LFS object the caller may reach with `permission`.
pub fn inspect(
    node: Option<NodeId>,
    auth: &AuthContext,
    id: Ulid,
    object: &LfsObject,
    permission: Permission,
) -> InspectObjectOperation {
    InspectObjectOperation {
        node,
        object: object.clone(),
        open: Some(RepositoryOperation::new(node, auth, id, permission)),
        step: InspectStep::Open,
        document: None,
        found: None,
    }
}

#[derive(Debug, PartialEq)]
pub struct InspectObjectOperation {
    node: Option<NodeId>,
    object: LfsObject,
    open: Option<RepositoryOperation>,
    step: InspectStep,
    document: Option<Document>,
    found: Located,
}

/// What the pending call of an inspection answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InspectStep {
    Open,
    Locate,
    Stored,
    Copy,
}

impl Operation for InspectObjectOperation {
    type Output = Located;
    type Error = GitError;

    fn first(&mut self) -> Result<Next<Located>, GitError> {
        if !self.object.valid() {
            return Err(GitError::Invalid);
        }
        let open = self.open.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(open)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Located>, GitError> {
        match self.step {
            InspectStep::Open => {
                let (document, _) = result.child::<Repository, GitError>()??;
                let locate = locate(&document, &self.object.oid);
                self.document = Some(document);
                self.step = InspectStep::Locate;
                Ok(Next::Call(IoCall::child(locate)))
            }
            InspectStep::Locate => {
                let location = result.child::<Located, GitError>()??;
                if (location.as_ref()).is_some_and(|location| location.size != self.object.size) {
                    return Err(GitError::Invalid);
                }
                match location {
                    Some(found) if Some(found.node_id) == self.node => self.check(found),
                    location => Ok(Next::Done(location)),
                }
            }
            InspectStep::Stored => {
                // Only a proven absence counts; a store that fails for now still has the object.
                if objects::stored_answer(result).unwrap_or(true) {
                    return Ok(Next::Done(self.found.take()));
                }
                let document = self.document.as_ref().ok_or(IoError::Unfinished)?;
                let copy = objects::copy(document, &self.object.oid);
                self.step = InspectStep::Copy;
                Ok(Next::Call(IoCall::child(copy)))
            }
            // Content uploaded again has a newer copy than the one its record names.
            InspectStep::Copy => match result.child::<Located, GitError>()?? {
                copy if copy == self.found => Ok(Next::Done(None)),
                Some(copy) => self.check(copy),
                None => Ok(Next::Done(None)),
            },
        }
    }
}

impl InspectObjectOperation {
    /// Also answers content whose version was deleted for good, as long as a record names it. A
    /// push may keep such a file, or nobody could push to the dataset any more.
    pub fn recorded(mut self) -> Self {
        self.node = None;
        self
    }

    fn check(&mut self, found: StoredObject) -> Result<Next<Located>, GitError> {
        let call = objects::stored_call(&found);
        self.found = Some(found);
        self.step = InspectStep::Stored;
        Ok(Next::Call(call))
    }
}

/// Stores LFS content the caller may write, unless this node already has it.
pub fn upload(
    (node, routing): (Option<NodeId>, NodeRouting),
    auth: &AuthContext,
    id: Ulid,
    object: LfsObject,
    body: Blob,
) -> UploadObjectOperation {
    UploadObjectOperation {
        node,
        routing,
        auth: auth.clone(),
        id,
        object,
        body: Some(body),
        open: Some(RepositoryOperation::new(node, auth, id, Permission::WRITE)),
        step: UploadStep::Open,
        document: None,
        bucket: None,
        copy: None,
        target: None,
    }
}

#[derive(Debug, PartialEq)]
pub struct UploadObjectOperation {
    node: Option<NodeId>,
    routing: NodeRouting,
    auth: AuthContext,
    id: Ulid,
    object: LfsObject,
    body: Option<Blob>,
    open: Option<RepositoryOperation>,
    step: UploadStep,
    document: Option<Document>,
    bucket: Option<String>,
    /// The copy the index names, while its version is looked for.
    copy: Option<StoredObject>,
    target: Option<StoredObject>,
}

type UploadTurn = Result<Next<()>, GitError>;

/// What the pending call of an upload answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum UploadStep {
    Open,
    Copy,
    Stored,
    Forget,
    Permit,
    Store,
}

impl Operation for UploadObjectOperation {
    type Output = ();
    type Error = GitError;

    fn first(&mut self) -> UploadTurn {
        if !self.object.valid() {
            return Err(GitError::Invalid);
        }
        let open = self.open.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(open)))
    }

    fn next(&mut self, result: IoResult) -> UploadTurn {
        match self.step {
            UploadStep::Open => {
                let (document, repository) = result.child::<Repository, GitError>()??;
                self.document = Some(document);
                self.bucket = Some(repository.bucket);
                self.look_up()
            }
            UploadStep::Copy => {
                let Some(copy) = result.child::<Located, GitError>()?? else {
                    return self.permit();
                };
                self.step = UploadStep::Stored;
                let stored = objects::stored_call(&copy);
                self.copy = Some(copy);
                Ok(Next::Call(stored))
            }
            UploadStep::Stored => {
                if objects::stored_answer(result)? {
                    return Ok(Next::Done(()));
                }
                let document = self.document.as_ref().ok_or(IoError::Unfinished)?;
                let gone = self.copy.take().ok_or(IoError::Unfinished)?;
                let forget = objects::forget(document, gone);
                self.step = UploadStep::Forget;
                let seed = self.object.oid.as_bytes();
                Ok(Next::Call(IoCall::retry(forget, seed)))
            }
            UploadStep::Forget => match result.child::<bool, GitError>()?? {
                true => self.permit(),
                // Another upload was first, so its copy is looked at like any other.
                false => self.look_up(),
            },
            UploadStep::Permit => {
                result.child::<(), GitError>()??;
                self.store()
            }
            UploadStep::Store => {
                result.child::<StoredObject, GitError>()??;
                Ok(Next::Done(()))
            }
        }
    }
}

impl UploadObjectOperation {
    fn look_up(&mut self) -> UploadTurn {
        let document = self.document.as_ref().ok_or(IoError::Unfinished)?;
        let copy = objects::copy(document, &self.object.oid);
        self.step = UploadStep::Copy;
        Ok(Next::Call(IoCall::child(copy)))
    }

    fn permit(&mut self) -> UploadTurn {
        let bucket = self.bucket.take().ok_or(IoError::Unfinished)?;
        let document = self.document.as_ref().ok_or(IoError::Unfinished)?;
        let target = StoredObject {
            node_id: self.node.ok_or(GitError::Unavailable)?,
            group_id: Some(document.group_id),
            bucket,
            key: key(self.id, &self.object.oid),
            version_id: Ulid::nil(),
            size: self.object.size,
            sha256: self.object.oid.clone(),
            blake3: [0; 32],
            global: None,
        };
        let permit = PermitObjectOperation::new(&self.auth, &target, Permission::WRITE);
        self.target = Some(target);
        self.step = UploadStep::Permit;
        Ok(Next::Call(IoCall::child(permit)))
    }

    fn store(&mut self) -> UploadTurn {
        let target = self.target.take().ok_or(IoError::Unfinished)?;
        let document = self.document.as_ref().ok_or(IoError::Unfinished)?;
        let body = self.body.take().ok_or(IoError::Unfinished)?;
        let store = StoreObjectOperation::new(
            (self.node, self.routing.clone()),
            &self.auth,
            document,
            (target.key, self.object.size, &self.object.oid),
            body,
        );
        self.step = UploadStep::Store;
        Ok(Next::Call(IoCall::child(store)))
    }
}

/// Where content was originally stored: a replicated record, or an upload not pushed yet.
pub(super) fn locate(document: &Document, oid: &str) -> LocateObjectOperation {
    LocateObjectOperation {
        document: document.clone(),
        oid: oid.to_string(),
        scanned: false,
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct LocateObjectOperation {
    document: Document,
    oid: String,
    scanned: bool,
}

type Located = Option<StoredObject>;

impl Operation for LocateObjectOperation {
    type Output = Located;
    type Error = GitError;

    fn first(&mut self) -> Result<Next<Located>, GitError> {
        let scan = records::scan(self.document.document_id);
        Ok(Next::Call(IoCall::child(scan)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Located>, GitError> {
        if self.scanned {
            return Ok(Next::Done(result.child::<Located, GitError>()??));
        }
        let records = result.child::<Vec<GitRecord>, GitError>()??;
        let mut state = reduce(&records, &Ancestry::new()).0;
        if let Some(object) = state.lfs.remove(&self.oid) {
            return Ok(Next::Done(Some(object)));
        }
        self.scanned = true;
        let copy = objects::copy(&self.document, &self.oid);
        Ok(Next::Call(IoCall::child(copy)))
    }
}

/// Access is always decided for the original object, never for a node's copy of it. With a
/// known bucket group the path policy decides here; otherwise the source node decides.
#[derive(Debug, PartialEq)]
pub(super) struct PermitObjectOperation {
    auth: AuthContext,
    object: StoredObject,
    permission: Permission,
}

impl Operation for PermitObjectOperation {
    type Output = ();
    type Error = GitError;

    fn first(&mut self) -> Result<Next<()>, GitError> {
        let (auth, object) = (&self.auth, &self.object);
        let Some(group_id) = object.group_id else {
            if self.permission != Permission::READ {
                return Err(GitError::Invalid);
            }
            return Ok(Next::Call(described_call(auth, object)));
        };
        let path = object_permission_path(
            auth.realm_id,
            group_id,
            object.node_id,
            &object.bucket,
            &object.key,
        );
        let authorize = AuthorizeOperation::new(
            auth.realm_id,
            auth,
            &path,
            &self.permission,
            PolicyRequestExtras::rest(),
        );
        Ok(Next::Call(IoCall::child(authorize)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, GitError> {
        if self.object.group_id.is_some() {
            result.child::<(), AuthorizeError>()??;
            return Ok(Next::Done(()));
        }
        match result.child::<BaoReadOutput, BaoReadError>()? {
            Ok(_) => Ok(Next::Done(())),
            Err(BaoReadError::Refused(_)) => Err(GitError::NotFound),
            Err(_) => Err(GitError::Unavailable),
        }
    }
}

impl PermitObjectOperation {
    pub(super) fn new(auth: &AuthContext, object: &StoredObject, permission: Permission) -> Self {
        Self {
            auth: auth.clone(),
            object: object.clone(),
            permission,
        }
    }
}

fn key(id: Ulid, oid: &str) -> String {
    format!("git-lfs/{id}/{oid}")
}

fn described_call(auth: &AuthContext, object: &StoredObject) -> IoCall {
    let read = ManagedReadOperation::new(object.node_id, described(auth, object));
    IoCall::child(read)
}

/// A metadata-only read of the exact version on its own node.
fn described(auth: &AuthContext, object: &StoredObject) -> BaoReadRequest {
    BaoReadRequest {
        auth_context: auth.clone(),
        realm_id: auth.realm_id,
        target: BaoReadTarget::ExactVersion(VersionedObjectArn {
            realm_id: auth.realm_id,
            node_id: object.node_id,
            bucket: object.bucket.clone(),
            key: object.key.clone(),
            version: object.version_id,
        }),
        expected_blake3: Some(object.blake3),
        metadata_only: true,
        destination: None,
        known_refs: Vec::new(),
        range: None,
        disallow_encrypted: false,
    }
}

#[cfg(test)]
#[path = "lfs_tests.rs"]
mod tests;
