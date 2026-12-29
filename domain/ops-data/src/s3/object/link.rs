//! Follows links for reads: authorizes the target for the caller, like an S3 read of it, and
//! reads its exact version here or, through a delegation, at its node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id_mint::IdMint;
use aruna_core::stream::ByteStream;
use aruna_core::structs::storage::backend_import::WritePrecondition;
use std::collections::HashMap;
use std::ops::Range;
use std::time::{Duration, UNIX_EPOCH};

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::errors::{ConversionError, StagingSourceError};
use aruna_core::events::{Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::native_reference::{DelegatedBody, DelegatedReadEffect, NativeRange};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{CONTENT_TYPE_KEY, UserAccess, object_permission_path};
use aruna_core::structs::storage::distribution::delegation::{MAX_VALID_SECS, Payload};
use aruna_core::structs::storage::link::LinkTarget;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::types::GroupId;
use thiserror::Error;
use ulid::Ulid;

use crate::distribution::delegate::{DelegationInput, unsigned_delegation};
use crate::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult};
use crate::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use crate::s3::object::read_access::{SourceReadError, SourceReadOperation};
use crate::s3::object::reference::{
    MaterializeReferenceError, ReferenceWrite, WriteReferenceOperation,
};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::storage::abe::AbeError;
use aruna_core::structs::storage::encryption::BucketKeyError;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_core::structs::storage::read_grant::{self, GrantScope, HEAD_OPERATION, READ_OPERATION};
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::error::PolicyEnforcementError;
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LinkError {
    #[error("the link target is denied")]
    Denied,
    #[error("the link target is not found")]
    NotFound,
    #[error("the bucket of the link target is locked")]
    Locked,
    #[error("the link target lacks a byte-bound validator")]
    PreconditionFailed,
    #[error("the link target is unavailable: {0}")]
    Unavailable(String),
    #[error("the link request is invalid: {0}")]
    Invalid(String),
}

impl From<IoError> for LinkError {
    fn from(error: IoError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

/// Who reads through a link, as the node that verified the request's credential saw them.
#[derive(Clone, Debug, PartialEq)]
pub struct LinkCaller {
    pub auth: AuthContext,
    /// The verified credential's id, group and expiry in Unix seconds, for delegations.
    pub credential: (String, GroupId, u64),
    /// The session comes from the S3 key, so it only narrows what the rules allow.
    pub session_narrows: bool,
}

impl LinkCaller {
    /// The caller of an S3 request signed with `access`.
    pub fn of_access(auth: AuthContext, access: &UserAccess) -> Self {
        let expiry = access
            .expiry
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        Self {
            auth,
            credential: (access.access_key.clone(), access.group_id, expiry),
            session_narrows: access.session.is_some(),
        }
    }

    /// The rule context of one read `operation` of this caller.
    pub fn extras(&self, operation: &str) -> PolicyRequestExtras {
        PolicyRequestExtras {
            session_narrows: self.session_narrows,
            ..PolicyRequestExtras::operation(operation)
        }
    }
}

/// This node as a link read needs it: its id, and the ids a delegation is signed under.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LinkNode {
    pub local: NodeId,
    pub ids: Option<(NodeId, RealmId)>,
}

type LinkTurn<T> = Result<Next<T>, LinkError>;

/// Whether the caller may read the target, evaluated here from the target's recorded group and
/// the replicated roles and policies; the target's node checks again on every byte read.
#[derive(Debug, PartialEq)]
pub struct AuthorizeTargetOperation {
    check: Option<AuthorizeOperation>,
}

impl Operation for AuthorizeTargetOperation {
    type Output = ();
    type Error = LinkError;

    fn first(&mut self) -> LinkTurn<()> {
        let check = self.check.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> LinkTurn<()> {
        match result.child::<(), AuthorizeError>()? {
            Ok(()) => Ok(Next::Done(())),
            Err(
                AuthorizeError::PermissionDenied
                | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. }),
            ) => Err(LinkError::Denied),
            Err(error) => Err(unavailable(error)),
        }
    }
}

impl AuthorizeTargetOperation {
    pub fn new(auth: &AuthContext, target: &LinkTarget, extras: PolicyRequestExtras) -> Self {
        let arn = &target.arn;
        let path = object_permission_path(
            auth.realm_id,
            target.group_id,
            arn.node_id,
            &arn.bucket,
            &arn.key,
        );
        let check = AuthorizeOperation::new(auth.realm_id, auth, &path, &Permission::READ, extras);
        Self { check: Some(check) }
    }
}

/// Whether the caller may HEAD the target: checked here and, for a target on another node, by
/// that node in one delegated HEAD.
#[derive(Debug, PartialEq)]
pub struct HeadTargetOperation {
    caller: LinkCaller,
    target: LinkTarget,
    node: LinkNode,
    now_ms: u64,
    asking: bool,
}

impl Operation for HeadTargetOperation {
    type Output = ();
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> LinkTurn<()> {
        let check = AuthorizeTargetOperation::new(
            &self.caller.auth,
            &self.target,
            self.caller.extras(HEAD_OPERATION),
        );
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> LinkTurn<()> {
        if self.asking {
            let answer = result.child::<DelegatedBody, StagingSourceError>()?;
            answer.map_err(staging_error)?;
            return Ok(Next::Done(()));
        }
        result.child::<(), LinkError>()??;
        let arn = &self.target.arn;
        if arn.node_id == self.node.local {
            return Ok(Next::Done(()));
        }
        let caller = delegation(&self.caller, arn.node_id, self.now_ms / 1000);
        let read = delegated_read(self.node.ids, caller, arn, None, true);
        self.asking = true;
        Ok(Next::Call(IoCall::child(read)))
    }
}

impl HeadTargetOperation {
    pub fn new(caller: &LinkCaller, target: &LinkTarget, node: LinkNode) -> Self {
        Self {
            caller: caller.clone(),
            target: target.clone(),
            node,
            now_ms: 0,
            asking: false,
        }
    }
}

/// Whether a listing may show a link: the caller may read its target.
#[derive(Debug, PartialEq)]
pub struct TargetVisibleOperation {
    head: Option<HeadTargetOperation>,
}

impl Operation for TargetVisibleOperation {
    type Output = bool;
    type Error = LinkError;

    fn first(&mut self) -> LinkTurn<bool> {
        let head = self.head.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(head)))
    }

    fn next(&mut self, result: IoResult) -> LinkTurn<bool> {
        match result.child::<(), LinkError>()? {
            Ok(()) => Ok(Next::Done(true)),
            Err(LinkError::Denied | LinkError::NotFound) => Ok(Next::Done(false)),
            Err(error) => Err(error),
        }
    }
}

impl TargetVisibleOperation {
    pub fn new(caller: &LinkCaller, target: &LinkTarget, node: LinkNode) -> Self {
        Self {
            head: Some(HeadTargetOperation::new(caller, target, node)),
        }
    }
}

/// The target's bytes, or `range` of them, at its exact version. A target on another node is
/// read through one delegation that carries the caller this node verified.
#[derive(Debug, PartialEq)]
pub struct ReadTargetOperation {
    caller: LinkCaller,
    target: LinkTarget,
    node: LinkNode,
    range: Option<Range<u64>>,
    require_bound: bool,
    now_ms: u64,
    step: ReadTargetStep,
}

#[derive(Debug, PartialEq)]
enum ReadTargetStep {
    Authorize,
    Local,
    Remote,
}

impl Operation for ReadTargetOperation {
    type Output = ByteStream;
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> LinkTurn<ByteStream> {
        let check = AuthorizeTargetOperation::new(
            &self.caller.auth,
            &self.target,
            self.caller.extras(READ_OPERATION),
        );
        Ok(Next::Call(IoCall::child(check)))
    }

    fn next(&mut self, result: IoResult) -> LinkTurn<ByteStream> {
        match self.step {
            ReadTargetStep::Authorize => {
                result.child::<(), LinkError>()??;
                self.read()
            }
            ReadTargetStep::Local => {
                let read = result.child::<GetObjectResult, GetObjectError>()?;
                let read = read.map_err(read_error)?;
                if self.require_bound && !read.reference_byte_bound() {
                    return Err(LinkError::PreconditionFailed);
                }
                Ok(Next::Done(read.blob))
            }
            ReadTargetStep::Remote => {
                let read = result.child::<DelegatedBody, StagingSourceError>()?;
                Ok(Next::Done(read.map_err(staging_error)?.blob))
            }
        }
    }
}

impl ReadTargetOperation {
    pub fn new(
        caller: &LinkCaller,
        target: &LinkTarget,
        node: LinkNode,
        range: Option<Range<u64>>,
    ) -> Self {
        Self {
            caller: caller.clone(),
            target: target.clone(),
            node,
            range,
            require_bound: false,
            now_ms: 0,
            step: ReadTargetStep::Authorize,
        }
    }

    /// Requires byte-identity proof on the target read (rejecting unvalidated references).
    pub fn require_bound(mut self, required: bool) -> Self {
        self.require_bound = required;
        self
    }

    fn read(&mut self) -> LinkTurn<ByteStream> {
        let arn = &self.target.arn;
        let range = self.range.take();
        if arn.node_id != self.node.local {
            let caller = delegation(&self.caller, arn.node_id, self.now_ms / 1000);
            let read = delegated_read(self.node.ids, caller, arn, range, false)
                .require_bound(self.require_bound);
            self.step = ReadTargetStep::Remote;
            return Ok(Next::Call(IoCall::child(read)));
        }
        let get = GetObjectOperation::new(GetObjectInput {
            bucket: arn.bucket.clone(),
            key: arn.key.clone(),
            version_id: Some(arn.version),
            range: range.map(|range| ObjectRangeRequest::StartEnd {
                start: range.start,
                end: range.end.saturating_sub(1),
            }),
            group_id: self.target.group_id,
            user_identity: self.caller.auth.user_id,
            realm_id: self.caller.auth.realm_id,
            node_id: self.node.local,
        });
        self.step = ReadTargetStep::Local;
        Ok(Next::Call(IoCall::child(get)))
    }
}

/// Where a link should point: a node, a bucket and key there, and maybe an exact version.
#[derive(Clone, Debug, PartialEq)]
pub struct LinkSource {
    pub node_id: NodeId,
    pub bucket: String,
    pub key: String,
    pub version: Option<Ulid>,
}

/// Writes a link at a destination to the source's exact version, for a caller who may read that
/// version now. A source on another node must name its version.
#[derive(Debug, PartialEq)]
pub struct CreateLinkOperation {
    ids: IdMint,
    caller: LinkCaller,
    bucket: String,
    key: String,
    group_id: GroupId,
    node: LinkNode,
    source: LinkSource,
    fresh: Ulid,
    now_ms: u64,
    step: CreateLinkStep,
    condition: WritePrecondition,
    metadata: Option<HashMap<String, String>>,
}

#[derive(Debug, PartialEq)]
enum CreateLinkStep {
    Access,
    Head(GroupId),
    Remote(VersionedObjectArn),
    Write,
}

impl Operation for CreateLinkOperation {
    type Output = Ulid;
    type Error = LinkError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> LinkTurn<Ulid> {
        self.fresh = self.ids.mint(self.now_ms);
        let source = &self.source;
        if source.node_id != self.node.local {
            return self.ask_remote();
        }
        let object = (source.bucket.as_str(), source.key.as_str());
        let read = SourceReadOperation::of_object(
            &self.caller.auth,
            source.node_id,
            object,
            HEAD_OPERATION,
        )
        .with_narrowing(self.caller.session_narrows);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> LinkTurn<Ulid> {
        match std::mem::replace(&mut self.step, CreateLinkStep::Write) {
            CreateLinkStep::Access => {
                let group_id =
                    (result.child::<GroupId, SourceReadError>()?).map_err(|error| match error {
                        SourceReadError::NotFound => LinkError::NotFound,
                        SourceReadError::Denied => LinkError::Denied,
                        SourceReadError::Unavailable(error) => LinkError::Unavailable(error),
                    })?;
                let head = HeadObjectOperation::new(HeadObjectInput {
                    bucket: self.source.bucket.clone(),
                    key: self.source.key.clone(),
                    version_id: self.source.version,
                });
                self.step = CreateLinkStep::Head(group_id);
                Ok(Next::Call(IoCall::child(head)))
            }
            CreateLinkStep::Head(group_id) => {
                let head =
                    (result.child::<HeadObjectResult, HeadObjectError>()?).map_err(|error| {
                        match error {
                            HeadObjectError::NoSuchKey
                            | HeadObjectError::NoSuchVersion
                            | HeadObjectError::DeleteMarker => LinkError::NotFound,
                            other => unavailable(other),
                        }
                    })?;
                let version =
                    (head.resolved_version_id.or(head.version_id)).ok_or(LinkError::NotFound)?;
                let metadata = local_metadata(&head, version);
                let source = &self.source;
                let target = LinkTarget {
                    arn: VersionedObjectArn {
                        realm_id: self.caller.auth.realm_id,
                        node_id: source.node_id,
                        bucket: source.bucket.clone(),
                        key: source.key.clone(),
                        version,
                    },
                    group_id,
                };
                self.write(target, metadata)
            }
            CreateLinkStep::Remote(arn) => {
                let answer = result.child::<DelegatedBody, StagingSourceError>()?;
                let answer = answer.map_err(staging_error)?;
                let group_id = answer
                    .group_id
                    .ok_or_else(|| unavailable("the source node did not name its bucket group"))?;
                let metadata = SourceMetadata {
                    etag: Some(arn.version.to_string()),
                    ..answer.metadata
                };
                self.write(LinkTarget { arn, group_id }, metadata)
            }
            CreateLinkStep::Write => {
                let written = result.child::<(Ulid, bool), MaterializeReferenceError>()?;
                match written {
                    Ok((version, _)) => Ok(Next::Done(version)),
                    Err(MaterializeReferenceError::PreconditionFailed) => {
                        Err(LinkError::PreconditionFailed)
                    }
                    Err(error) => Err(unavailable(error)),
                }
            }
        }
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }
}

impl CreateLinkOperation {
    pub fn new(
        caller: &LinkCaller,
        (bucket, key, group_id): (&str, &str, GroupId),
        node: LinkNode,
        source: LinkSource,
    ) -> Self {
        Self {
            caller: caller.clone(),
            bucket: bucket.to_string(),
            key: key.to_string(),
            group_id,
            node,
            source,
            fresh: Ulid::nil(),
            now_ms: 0,
            ids: IdMint::default(),
            step: CreateLinkStep::Access,
            condition: WritePrecondition::default(),
            metadata: None,
        }
    }

    pub fn with_condition(mut self, condition: WritePrecondition) -> Self {
        self.condition = condition;
        self
    }

    /// Sets metadata of the link itself, which a read shows beside that of its target.
    pub fn with_metadata(mut self, metadata: Option<HashMap<String, String>>) -> Self {
        self.metadata = metadata;
        self
    }

    /// A source on another node, described by that node for the caller in one delegated HEAD.
    fn ask_remote(&mut self) -> LinkTurn<Ulid> {
        let source = &self.source;
        let version = source.version.ok_or_else(|| {
            LinkError::Invalid("a link to another node names the exact version".to_string())
        })?;
        let arn = VersionedObjectArn {
            realm_id: self.caller.auth.realm_id,
            node_id: source.node_id,
            bucket: source.bucket.clone(),
            key: source.key.clone(),
            version,
        };
        let caller = delegation(&self.caller, arn.node_id, self.now_ms / 1000);
        let read = delegated_read(self.node.ids, caller, &arn, None, true);
        self.step = CreateLinkStep::Remote(arn);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn write(&mut self, target: LinkTarget, metadata: SourceMetadata) -> LinkTurn<Ulid> {
        let caller = &self.caller;
        let write = ReferenceWrite {
            job_id: None,
            preassigned_version_id: None,
            group_id: self.group_id,
            user_id: caller.auth.user_id,
            realm_id: caller.auth.realm_id,
            node_id: self.node.local,
            bucket: self.bucket.clone(),
            key: self.key.clone(),
            expected_bucket: None,
            version_source: target.binding(),
            metadata,
            inherited_policies: Vec::new(),
            connector_guard: None,
            restrictions: caller.auth.path_restrictions.clone(),
            mirror_guards: Vec::new(),
        };
        let now = UNIX_EPOCH + Duration::from_millis(self.now_ms);
        self.step = CreateLinkStep::Write;
        let mut write = WriteReferenceOperation::new(write, now, self.fresh)
            .with_condition(self.condition.clone());
        if let Some(metadata) = self.metadata.take() {
            write = write.with_metadata(metadata);
        }
        Ok(Next::Call(IoCall::child(write)))
    }
}

#[derive(Debug, PartialEq)]
pub struct DelegatedReadOperation {
    ids: Option<(NodeId, RealmId)>,
    caller: Option<DelegationInput>,
    arn: VersionedObjectArn,
    range: Option<Range<u64>>,
    head: bool,
    require_bound: bool,
    now_ms: u64,
    mint: IdMint,
}

impl Operation for DelegatedReadOperation {
    type Output = DelegatedBody;
    type Error = StagingSourceError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.mint = IdMint::new(entropy);
    }

    fn first(&mut self) -> Result<Next<DelegatedBody>, StagingSourceError> {
        let range = NativeRange::checked(self.range.clone())?;
        let operation = match self.head {
            true => HEAD_OPERATION,
            false => READ_OPERATION,
        };
        let arn = &self.arn;
        let scope = GrantScope::Version(arn.clone());
        let digest = read_grant::request_digest(
            operation,
            &scope,
            range.map(|range| (range.start, range.end)),
        )
        .map_err(|error| StagingSourceError::ReadError(error.to_string()))?;
        let ids = self.ids.ok_or(StagingSourceError::HandleMissing)?;
        let caller = self.caller.take().ok_or(IoError::Unfinished)?;
        let input = DelegationInput {
            target: arn.node_id,
            operation: operation.to_string(),
            bucket: arn.bucket.clone(),
            key: arn.key.clone(),
            request_digest: digest,
            ..caller
        };
        let now = self.now_ms / 1000;
        let nonce = self.mint.mint(self.now_ms).to_bytes();
        let read = DelegatedReadEffect {
            delegation: unsigned_delegation(ids, input, (now, nonce)),
            version_id: arn.version,
            head: self.head,
            range,
            require_bound: self.require_bound,
        };
        let effect = Effect::Net(NetEffect::DelegatedRead(Box::new(read)));
        Ok(Next::Call(IoCall::from(effect)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<DelegatedBody>, StagingSourceError> {
        match result.event()? {
            Event::Net(NetEvent::DelegatedRead(answer)) => Ok(Next::Done(*answer?)),
            other => Err(IoError::Unexpected {
                expected: "Event::Net(NetEvent::DelegatedRead)",
                got: other.label(),
            }
            .into()),
        }
    }
}

impl DelegatedReadOperation {
    pub fn require_bound(mut self, required: bool) -> Self {
        self.require_bound = required;
        self
    }
}

/// One exact version read from the holder for a caller this node verified itself, bound by a
/// D33 delegation to this operation, version and range.
pub fn delegated_read(
    ids: Option<(NodeId, RealmId)>,
    caller: DelegationInput,
    arn: &VersionedObjectArn,
    range: Option<Range<u64>>,
    head: bool,
) -> DelegatedReadOperation {
    DelegatedReadOperation {
        now_ms: 0,
        mint: IdMint::default(),
        ids,
        caller: Some(caller),
        arn: arn.clone(),
        range,
        head,
        require_bound: false,
    }
}

fn unavailable(error: impl std::fmt::Display) -> LinkError {
    LinkError::Unavailable(error.to_string())
}

/// Why the target itself cannot be read on this node.
fn read_error(error: GetObjectError) -> LinkError {
    match error {
        GetObjectError::NoSuchKey
        | GetObjectError::NoSuchVersion
        | GetObjectError::DeleteMarker
        | GetObjectError::HistoricalReferenceUnavailable
        | GetObjectError::StagingSourceError(StagingSourceError::NotFound) => LinkError::NotFound,
        GetObjectError::ConversionError(ConversionError::BucketKey(BucketKeyError::Locked(_)))
        | GetObjectError::PendingContent(_)
        | GetObjectError::Abe(AbeError::Pending | AbeError::Required) => LinkError::Locked,
        other => unavailable(other),
    }
}

/// The verified caller a delegation carries; the read fills in what it binds. A signed-out
/// caller has no credential to bound it, so its own validity does and the target checks READ.
fn delegation(caller: &LinkCaller, target: NodeId, now_secs: u64) -> DelegationInput {
    let (credential_id, group_id, expiry) = caller.credential.clone();
    let expiry = match caller.auth.user_id.is_nil() {
        true => now_secs.saturating_add(MAX_VALID_SECS),
        false => expiry,
    };
    DelegationInput {
        set_id: Ulid::nil(),
        range_id: Ulid::nil(),
        target,
        user_id: caller.auth.user_id,
        group_id,
        credential_id,
        restrictions: caller.auth.path_restrictions.clone(),
        credential_expiry: expiry,
        operation: String::new(),
        bucket: String::new(),
        key: String::new(),
        copy_source: None,
        request_digest: [0; 32],
        payload: Payload::Empty,
    }
}

fn staging_error(error: StagingSourceError) -> LinkError {
    match error {
        StagingSourceError::AccessDenied => LinkError::Denied,
        StagingSourceError::NotFound => LinkError::NotFound,
        StagingSourceError::ConditionFailed => LinkError::PreconditionFailed,
        other => LinkError::Unavailable(other.to_string()),
    }
}

/// A source on this node as a link records it.
fn local_metadata(head: &HeadObjectResult, version: Ulid) -> SourceMetadata {
    let (location, source) = (head.location.as_ref(), head.source_metadata.as_ref());
    SourceMetadata {
        content_length: (location.map(|location| location.blob_size))
            .or_else(|| source.map(|source| source.content_length))
            .unwrap_or_default(),
        content_type: (head.metadata.get(CONTENT_TYPE_KEY).cloned())
            .or_else(|| source.and_then(|source| source.content_type.clone())),
        etag: Some(version.to_string()),
        last_modified: head.version_created_at,
        source_version: None,
        digests: Default::default(),
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::structs::identity::realm::RealmId;

    use super::*;
    use aruna_runner::driver::drive;
    use aruna_runner::testing::seed_access;
    use aruna_runner::testing::test_context;
    use aruna_test_harness::s3::test_storage;

    #[tokio::test]
    async fn head_asks_target() {
        // Local roles allow both targets, but one on another node shows only once that node
        // answers a delegated HEAD, which it cannot without a network here.
        let (_directory, storage) = test_storage();
        let context = test_context(storage);
        let (realm_id, group_id) = (RealmId::from_bytes([1; 32]), Ulid::from_parts(2, 2));
        let local = iroh::SecretKey::from_bytes(&[4; 32]).public();
        let remote = iroh::SecretKey::from_bytes(&[5; 32]).public();
        let auth = seed_access(&context, (realm_id, group_id, local), "/denied").await;
        let caller = LinkCaller {
            auth,
            credential: ("key".to_string(), group_id, u64::MAX),
            session_narrows: false,
        };
        let target = |node_id| LinkTarget {
            arn: VersionedObjectArn {
                realm_id,
                node_id,
                bucket: "db".to_string(),
                key: "bakta.db".to_string(),
                version: Ulid::from_parts(3, 3),
            },
            group_id,
        };
        let node = LinkNode {
            local,
            ids: context.node_and_realm(),
        };
        let visible = |target| TargetVisibleOperation::new(&caller, &target, node);
        let here = drive(visible(target(local)), &context).await;
        assert_eq!(here, Ok(true));
        let there = drive(visible(target(remote)), &context).await;
        assert!(matches!(there, Err(LinkError::Unavailable(_))), "{there:?}");
    }

    #[test]
    fn signed_out_delegation() {
        // A signed-out caller has no credential expiry; its delegation must still be valid now.
        let realm_id = RealmId::from_bytes([1; 32]);
        let target = iroh::SecretKey::from_bytes(&[5; 32]).public();
        let caller = |auth| LinkCaller {
            auth,
            credential: (String::new(), Ulid::from_parts(2, 2), 0),
            session_narrows: false,
        };
        let now = 1_000;
        let visitor = delegation(&caller(AuthContext::anonymous(realm_id)), target, now);
        assert_eq!(visitor.credential_expiry, now + MAX_VALID_SECS);
        let member = AuthContext {
            user_id: aruna_core::user::id::UserId::new(Ulid::from_parts(7, 7), realm_id),
            ..AuthContext::anonymous(realm_id)
        };
        assert_eq!(
            delegation(&caller(member), target, now).credential_expiry,
            0
        );
    }

    #[tokio::test]
    async fn remote_needs_version() {
        // A link to another node without a version is a bad request, not an unavailable target.
        let (_directory, storage) = test_storage();
        let context = test_context(storage);
        let (realm_id, group_id) = (RealmId::from_bytes([1; 32]), Ulid::from_parts(2, 2));
        let local = iroh::SecretKey::from_bytes(&[4; 32]).public();
        let remote = iroh::SecretKey::from_bytes(&[5; 32]).public();
        let auth = seed_access(&context, (realm_id, group_id, local), "/denied").await;
        let caller = LinkCaller {
            auth,
            credential: ("key".to_string(), group_id, u64::MAX),
            session_narrows: false,
        };
        let source = LinkSource {
            node_id: remote,
            bucket: "work3".to_string(),
            key: "n3.txt".to_string(),
            version: None,
        };
        let node = LinkNode {
            local,
            ids: context.node_and_realm(),
        };
        let created = CreateLinkOperation::new(&caller, ("work", "n3.txt", group_id), node, source);
        let error = drive(created, &context).await.unwrap_err();
        assert!(matches!(&error, LinkError::Invalid(_)), "{error:?}");
        assert!(error.to_string().contains("names the exact version"));
    }

    fn step_target() -> (LinkCaller, LinkTarget, LinkNode) {
        let realm_id = RealmId::from_bytes([1; 32]);
        let node = iroh::SecretKey::from_bytes(&[4; 32]).public();
        let caller = LinkCaller {
            auth: AuthContext::anonymous(realm_id),
            credential: (String::new(), Ulid::from_parts(2, 2), 0),
            session_narrows: false,
        };
        let target = LinkTarget {
            arn: VersionedObjectArn {
                realm_id,
                node_id: node,
                bucket: "db".to_string(),
                key: "file".to_string(),
                version: Ulid::from_parts(3, 3),
            },
            group_id: Ulid::from_parts(2, 2),
        };
        let here = LinkNode {
            local: node,
            ids: None,
        };
        (caller, target, here)
    }

    fn outcome<T>(result: Result<T, LinkError>) -> IoResult
    where
        T: std::fmt::Debug + PartialEq + Send + 'static,
    {
        IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
    }

    #[test]
    fn local_head_ends() {
        let (caller, target, node) = step_target();
        let mut head = HeadTargetOperation::new(&caller, &target, node);
        head.first().unwrap();
        assert_eq!(head.next(outcome(Ok(()))), Ok(Next::Done(())));
    }

    #[test]
    fn denied_target_hidden() {
        let (caller, target, node) = step_target();
        let mut visible = TargetVisibleOperation::new(&caller, &target, node);
        visible.first().unwrap();
        let denied = outcome::<()>(Err(LinkError::Denied));
        assert_eq!(visible.next(denied), Ok(Next::Done(false)));
    }

    #[test]
    fn failed_head_surfaces() {
        let (caller, target, node) = step_target();
        let mut visible = TargetVisibleOperation::new(&caller, &target, node);
        visible.first().unwrap();
        let failed = LinkError::Unavailable("down".to_string());
        let answer = visible.next(outcome::<()>(Err(failed.clone())));
        assert_eq!(answer, Err(failed));
    }

    #[test]
    fn denied_read_stops() {
        let (caller, target, node) = step_target();
        let mut read = ReadTargetOperation::new(&caller, &target, node, None);
        read.first().unwrap();
        let answer = read.next(outcome::<()>(Err(LinkError::Denied)));
        assert_eq!(answer, Err(LinkError::Denied));
    }

    #[test]
    fn local_failure_named() {
        // Only a failure that a retry may clear answers as unavailable.
        let answer = |error: GetObjectError| {
            let (caller, target, node) = step_target();
            let mut read = ReadTargetOperation::new(&caller, &target, node, None);
            read.first().unwrap();
            read.next(outcome(Ok(()))).unwrap();
            let failed = Err::<GetObjectResult, _>(error);
            let failed = IoResult::Child(aruna_core::calls::ChildOutcome::new(failed));
            read.next(failed).unwrap_err()
        };
        for gone in [
            GetObjectError::NoSuchKey,
            GetObjectError::NoSuchVersion,
            GetObjectError::DeleteMarker,
            GetObjectError::HistoricalReferenceUnavailable,
            GetObjectError::StagingSourceError(StagingSourceError::NotFound),
        ] {
            assert_eq!(answer(gone), LinkError::NotFound);
        }
        let locked = BucketKeyError::Locked(Ulid::from_parts(4, 4));
        let locked = answer(ConversionError::BucketKey(locked).into());
        assert_eq!(locked, LinkError::Locked);
        let down = answer(GetObjectError::HoldersUnavailable);
        assert!(matches!(down, LinkError::Unavailable(_)), "{down:?}");
    }

    #[test]
    fn unbound_link_refused() {
        use aruna_core::structs::storage::multipart::MultipartChecksumType;
        use aruna_core::structs::storage::object_read::ObjectInfo;
        let (caller, target, node) = step_target();
        let mut read = ReadTargetOperation::new(&caller, &target, node, None).require_bound(true);
        read.first().unwrap();
        assert!(matches!(
            read.next(outcome(Ok(()))),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let unbound = GetObjectResult {
            blob: aruna_core::stream::BackendStream::empty(),
            location: None,
            metadata: Default::default(),
            info: ObjectInfo {
                size: 4,
                version_created_at: None,
                etag: None,
                checksum_type: MultipartChecksumType::FullObject,
                hashes: Default::default(),
                composite_hashes: Default::default(),
                part_count: None,
            },
            source_metadata: Some(SourceMetadata {
                content_length: 4,
                content_type: None,
                etag: None,
                last_modified: None,
                source_version: None,
                digests: Default::default(),
            }),
            source_binding: None,
            last_refresh: None,
            version_id: Some(target.arn.version),
            resolved_version_id: Some(target.arn.version),
            resolved_range: None,
            source_policies: Vec::new(),
            served_source: None,
            reference_bound: false,
            holder_encrypted: false,
        };
        let local_err = read.next(IoResult::Child(aruna_core::calls::ChildOutcome::new(Ok::<
            GetObjectResult,
            GetObjectError,
        >(
            unbound,
        ))));
        assert_eq!(local_err, Err(LinkError::PreconditionFailed));

        // Remote delegated rejection maps ConditionFailed -> LinkError::PreconditionFailed.
        let mut remote_target = target;
        remote_target.arn.node_id = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let mut remote =
            ReadTargetOperation::new(&caller, &remote_target, node, None).require_bound(true);
        remote.first().unwrap();
        remote.next(outcome(Ok(()))).unwrap();
        let remote_err = remote.next(IoResult::Child(aruna_core::calls::ChildOutcome::new(
            Err::<DelegatedBody, StagingSourceError>(StagingSourceError::ConditionFailed),
        )));
        assert_eq!(remote_err, Err(LinkError::PreconditionFailed));
    }

    #[test]
    fn write_keeps_condition() {
        // A link copy guards its reference write with both `If-Match` and `If-None-Match: *`,
        // and a refused write answers as a failed precondition.
        use aruna_core::structs::storage::backend_import::ObjectIfMatch;

        let (caller, target, node) = step_target();
        let metadata = SourceMetadata {
            content_length: 1,
            content_type: None,
            etag: Some("tag".to_string()),
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        };
        let write = |condition: WritePrecondition| {
            let source = LinkSource {
                node_id: node.local,
                bucket: "db".to_string(),
                key: "file".to_string(),
                version: None,
            };
            let destination = ("work", "copy", target.group_id);
            let mut create = CreateLinkOperation::new(&caller, destination, node, source)
                .with_condition(condition);
            let turn = create.write(target.clone(), metadata.clone());
            (create, turn)
        };
        let tag = Some(ObjectIfMatch::Strong("tag".to_string()));
        let guarded = WritePrecondition {
            create_only: true,
            if_match: tag.clone(),
        };
        let (mut create, turn) = write(guarded.clone());
        assert_eq!(turn, write(guarded).1);
        for partial in [
            WritePrecondition::default(),
            WritePrecondition {
                create_only: true,
                if_match: None,
            },
            WritePrecondition {
                create_only: false,
                if_match: tag,
            },
        ] {
            assert_ne!(turn, write(partial).1);
        }
        let refused = Err::<(Ulid, bool), _>(MaterializeReferenceError::PreconditionFailed);
        assert_eq!(
            create.next(IoResult::Child(aruna_core::calls::ChildOutcome::new(
                refused
            ))),
            Err(LinkError::PreconditionFailed)
        );
    }
}
