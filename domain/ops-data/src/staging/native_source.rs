//! Requests and serves object bytes and metadata between nodes over the native source ALPN.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StagingSourceError;
use aruna_core::id::NodeId;
use aruna_core::native_reference::{
    NativeAuthority, NativeReferenceReject, NativeReferenceRequest, NativeReferenceResponse,
};
use aruna_core::operation::Operation;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_core::structs::storage::distribution::delegation::SignedDelegation;
use aruna_core::structs::storage::read_grant::{
    self, GrantScope, HEAD_OPERATION, MAX_REQUEST_SECS, READ_OPERATION, SignedRequest,
};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::structs::sync_relationship::{SyncRelationship, SyncState};
use aruna_core::types::GroupId;
use bytes::Bytes;
use tracing::warn;
use ulid::Ulid;

use crate::distribution::nonce::{NonceError, SpendNonceOperation};
use crate::replication::mirror_repair::SyncMirrorError;
use crate::replication::mirror_repair::kick::KickRepairOperation;
use crate::replication::mirror_repair::status::StoreStatusOperation;
use crate::replication::sync_relationship::get::GetRelationshipOperation;
use crate::replication::sync_relationship::{
    ACCESS_DENIED, ACCOUNT_DEACTIVATED, SyncRelationshipDirection, SyncRelationshipError,
};
use crate::s3::object::get::{GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult};
use crate::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::keyspaces::BUCKET_ENCRYPTION_KEYSPACE;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::storage::encryption::BucketEncryption;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_core::types::Key;
use aruna_ops_identity::auth::bearer_token::AccountDeactivatedOperation;
use aruna_ops_identity::auth::error::{ArunaBearerError, AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::peer_trust::is_sync_eligible;
use aruna_ops_identity::users::install_account::{read_user_call, read_user_result};

/// This node and its realm.
type Ids = (NodeId, RealmId);

type Reject = NativeReferenceReject;

/// What a peer's request prepared: the answer's metadata and, for a read, its bytes.
#[derive(Debug, PartialEq)]
pub struct PreparedReference {
    pub metadata: SourceMetadata,
    pub group_id: Option<GroupId>,
    pub body: Option<BackendStream<Result<Bytes, StreamError>>>,
}

/// Checks a peer's read under its relationship, grant or delegation, then prepares the answer.
#[derive(Debug, PartialEq)]
pub struct PrepareReferenceOperation {
    ids: Option<Ids>,
    peer: NodeId,
    request: NativeReferenceRequest,
    step: PrepareStep,
    vouched: Option<VouchedRead>,
    relationship: Option<SyncRelationship>,
    now_ms: u64,
}

/// What the pending call of preparing a peer's read answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrepareStep {
    Relationship,
    RelationshipConfig,
    OwnerStatus,
    CreatorStatus,
    RelationshipRead,
    Denied,
    Config,
    Nonce,
    Governed,
    VouchedRead,
}

/// What a signed grant or delegation vouches for, once its signature and scope are checked.
#[derive(Debug, PartialEq)]
struct VouchedRead {
    issuer: NodeId,
    nonce: [u8; 16],
    expires: u64,
    now: u64,
    auth: AuthContext,
}

type PrepareTurn = Result<Next<PreparedReference>, Reject>;

impl Operation for PrepareReferenceOperation {
    type Output = PreparedReference;
    type Error = Reject;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> PrepareTurn {
        let ids = self.ids()?;
        let now = self.now_ms / 1000;
        match &self.request.authority {
            NativeAuthority::Relationship(relationship_id) => {
                let direction = SyncRelationshipDirection::Outgoing;
                let get = GetRelationshipOperation::new(*relationship_id, direction);
                Ok(Next::Call(IoCall::child(get)))
            }
            NativeAuthority::Granted(signed) => {
                let vouched = vouched_grant(ids, &self.request, signed, now)?;
                self.vouched(vouched)
            }
            NativeAuthority::Delegated(signed) => {
                let vouched = vouched_delegation(ids, &self.request, signed, now)?;
                self.vouched(vouched)
            }
        }
    }

    fn next(&mut self, result: IoResult) -> PrepareTurn {
        match self.step {
            PrepareStep::Relationship => {
                let relationship = result.child::<SyncRelationship, SyncRelationshipError>()?;
                let relationship = relationship.map_err(map_relationship_error)?;
                let ids = self.ids()?;
                validate_relationship(ids, self.peer, &relationship, &self.request)?;
                self.relationship = Some(relationship);
                self.step = PrepareStep::RelationshipConfig;
                Ok(Next::Call(IoCall::child(GetConfigOperation::new(ids.1))))
            }
            PrepareStep::RelationshipConfig => {
                self.peer_checked(result.child::<RealmConfigDocument, GetConfigError>()?)
            }
            PrepareStep::OwnerStatus => match result.child::<bool, ArunaBearerError>()? {
                Ok(false) => self.relationship_read(),
                Ok(true) => Err(Reject::AccessDenied),
                Err(_) => Err(Reject::Unavailable("owner status unavailable".to_string())),
            },
            PrepareStep::CreatorStatus => match read_user_result(result) {
                Ok(Some(user)) if user.stops_work() => self.denied(ACCOUNT_DEACTIVATED),
                Ok(_) => self.relationship_read(),
                Err(_) => Err(Reject::Unavailable(
                    "creator status unavailable".to_string(),
                )),
            },
            PrepareStep::RelationshipRead => match result.child::<PreparedReference, Reject>()? {
                Err(Reject::AccessDenied) => self.denied(ACCESS_DENIED),
                read => Ok(Next::Done(read?)),
            },
            PrepareStep::Denied => {
                result.child::<(), IoError>()?.ok();
                Err(Reject::AccessDenied)
            }
            PrepareStep::Config => {
                self.configured(result.child::<RealmConfigDocument, GetConfigError>()?)
            }
            PrepareStep::Nonce => {
                let spent = result.child::<(), NonceError>()?;
                spent.map_err(|_| Reject::AccessDenied)?;
                self.step = PrepareStep::Governed;
                Ok(Next::Call(self.head_call()))
            }
            // Governed content answers only the managed read's destination challenge.
            PrepareStep::Governed => {
                let head = result.child::<HeadObjectResult, HeadObjectError>()?;
                if !head.map_err(map_head_error)?.source_policies.is_empty() {
                    return Err(Reject::AccessDenied);
                }
                let node_id = self.ids()?.0;
                let auth = self.vouched_read()?.auth.clone();
                self.step = PrepareStep::VouchedRead;
                Ok(Next::Call(self.read_call(auth, node_id)))
            }
            PrepareStep::VouchedRead => {
                Ok(Next::Done(result.child::<PreparedReference, Reject>()??))
            }
        }
    }
}

impl PrepareReferenceOperation {
    pub fn new(ids: Option<Ids>, peer: NodeId, request: NativeReferenceRequest) -> Self {
        Self {
            now_ms: 0,
            ids,
            peer,
            request,
            step: PrepareStep::Relationship,
            vouched: None,
            relationship: None,
        }
    }

    fn ids(&self) -> Result<Ids, Reject> {
        (self.ids).ok_or_else(|| Reject::Unavailable("network handle unavailable".to_string()))
    }

    fn head_call(&self) -> IoCall {
        IoCall::child(HeadObjectOperation::new(HeadObjectInput {
            bucket: self.request.bucket.clone(),
            key: self.request.key.clone(),
            version_id: Some(self.request.version_id),
        }))
    }

    fn read_call(&self, auth: AuthContext, node_id: NodeId) -> IoCall {
        IoCall::child(ReadExactOperation::new(auth, node_id, self.request.clone()))
    }

    // A device reads only for its owner and only while that owner is active: a relationship
    // carries no credential that the owner's cutoff could judge.
    fn peer_checked(&mut self, config: Result<RealmConfigDocument, GetConfigError>) -> PrepareTurn {
        let config =
            config.map_err(|_| Reject::Unavailable("realm config unavailable".to_string()))?;
        let relationship = self.relationship.as_ref().ok_or(IoError::Unfinished)?;
        let creator = relationship.created_by;
        let Some(owner) = config.node_kind(&self.peer).and_then(RealmNodeKind::owner) else {
            // The stub of a deleted sync copies nothing new and only keeps old data readable.
            if relationship.state == SyncState::Detached {
                return self.relationship_read();
            }
            self.step = PrepareStep::CreatorStatus;
            return Ok(Next::Call(read_user_call(creator)));
        };
        if owner != creator {
            return Err(Reject::AccessDenied);
        }
        self.step = PrepareStep::OwnerStatus;
        let status = AccountDeactivatedOperation::new(&owner);
        Ok(Next::Call(IoCall::child(status)))
    }

    /// Fails the relationship for `reason`, then answers the peer that it is denied.
    fn denied(&mut self, reason: &'static str) -> PrepareTurn {
        let relationship = self.relationship.take().ok_or(IoError::Unfinished)?;
        self.step = PrepareStep::Denied;
        let mark = MarkDeniedOperation::new(relationship, reason);
        Ok(Next::Call(IoCall::child(mark)))
    }

    fn relationship_read(&mut self) -> PrepareTurn {
        let relationship = self.relationship.as_ref().ok_or(IoError::Unfinished)?;
        let auth = AuthContext {
            user_id: relationship.created_by,
            realm_id: relationship.source.realm_id,
            path_restrictions: None,
            session: None,
        };
        let call = self.read_call(auth, relationship.source.node_id);
        self.step = PrepareStep::RelationshipRead;
        Ok(Next::Call(call))
    }

    fn vouched(&mut self, vouched: VouchedRead) -> PrepareTurn {
        let realm_id = self.ids()?.1;
        self.vouched = Some(vouched);
        self.step = PrepareStep::Config;
        Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
    }

    fn vouched_read(&self) -> Result<&VouchedRead, IoError> {
        self.vouched.as_ref().ok_or(IoError::Unfinished)
    }

    fn configured(&mut self, config: Result<RealmConfigDocument, GetConfigError>) -> PrepareTurn {
        let config = config.map_err(|error| {
            warn!(%error, "realm config unavailable; querying the local replica");
            Reject::Unavailable("realm config unavailable".to_string())
        })?;
        let vouched = self.vouched_read()?;
        if vouched.issuer != self.peer || !is_sync_eligible(&config, self.peer) {
            return Err(Reject::AccessDenied);
        }
        let spend = SpendNonceOperation::new(vouched.nonce, vouched.expires, vouched.now);
        self.step = PrepareStep::Nonce;
        Ok(Next::Call(IoCall::child(spend)))
    }
}

/// Fails a relationship for `reason`. A detached stub has no visible status entry, and marking it
/// failed would stop retained reads, so only the request reports denial.
#[derive(Debug, PartialEq)]
pub struct MarkDeniedOperation {
    relationship: SyncRelationship,
    reason: &'static str,
    kicking: bool,
}

impl Operation for MarkDeniedOperation {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let relationship = &mut self.relationship;
        if relationship.state == SyncState::Detached {
            return Ok(Next::Done(()));
        }
        relationship.state = SyncState::Failed {
            reason: self.reason.to_string(),
        };
        relationship.status.last_error = Some(self.reason.to_string());
        let counters = &mut relationship.status.counters;
        counters.failures = counters.failures.saturating_add(1);
        counters.consecutive_failures = counters.consecutive_failures.saturating_add(1);
        let store = StoreStatusOperation::new(relationship.clone());
        Ok(Next::Call(IoCall::child(store)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        if self.kicking {
            result.child::<(), SyncMirrorError>()?.ok();
            return Ok(Next::Done(()));
        }
        match result.child::<bool, SyncMirrorError>()? {
            Ok(true) => {
                self.kicking = true;
                Ok(Next::Call(IoCall::child(KickRepairOperation::new())))
            }
            Ok(false) => Ok(Next::Done(())),
            Err(error) => {
                warn!(%error, "Failed to persist native reference denial");
                Ok(Next::Done(()))
            }
        }
    }
}

impl MarkDeniedOperation {
    fn new(relationship: SyncRelationship, reason: &'static str) -> Self {
        Self {
            relationship,
            reason,
            kicking: false,
        }
    }
}

/// The answer to a native reference stream and its bytes, for a read.
pub type NativeAnswer = (
    NativeReferenceResponse,
    Option<BackendStream<Result<Bytes, StreamError>>>,
);

/// Prepares a peer's native reference request and decides its answer: a caller read names the
/// group, while a sync relationship knows its own bucket; a refusal is answered as such.
#[derive(Clone, Debug, PartialEq)]
pub struct NativeAnswerOperation {
    ids: Option<Ids>,
    peer: NodeId,
    request: Option<NativeReferenceRequest>,
    relationship: bool,
}

impl Operation for NativeAnswerOperation {
    type Output = NativeAnswer;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<NativeAnswer>, IoError> {
        let request = self.request.take().ok_or(IoError::Unfinished)?;
        let prepare = PrepareReferenceOperation::new(self.ids, self.peer, request);
        Ok(Next::Call(IoCall::child(prepare)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<NativeAnswer>, IoError> {
        let answer = match result.child::<PreparedReference, Reject>()? {
            Ok(prepared) => {
                let response = match prepared.group_id.filter(|_| !self.relationship) {
                    None => NativeReferenceResponse::Content(prepared.metadata),
                    Some(group_id) => NativeReferenceResponse::Described {
                        metadata: prepared.metadata,
                        group_id,
                    },
                };
                (response, prepared.body)
            }
            Err(reject) => (NativeReferenceResponse::Rejected(reject), None),
        };
        Ok(Next::Done(answer))
    }
}

impl NativeAnswerOperation {
    pub fn new(ids: Option<Ids>, peer: NodeId, request: NativeReferenceRequest) -> Self {
        let relationship = matches!(request.authority, NativeAuthority::Relationship(_));
        Self {
            ids,
            peer,
            request: Some(request),
            relationship,
        }
    }
}

/// Authorizes the caller like an S3 read of the exact version, then reads it.
#[derive(Debug, PartialEq)]
struct ReadExactOperation {
    auth: AuthContext,
    node_id: NodeId,
    request: NativeReferenceRequest,
    step: ReadStep,
    group_id: Option<GroupId>,
}

/// What the pending call of an authorized read answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReadStep {
    Bucket,
    Authorize,
    Encryption,
    Head,
    Get,
}

type ReadTurn = Result<Next<PreparedReference>, Reject>;

impl Operation for ReadExactOperation {
    type Output = PreparedReference;
    type Error = Reject;

    fn first(&mut self) -> ReadTurn {
        let bucket = GetBucketOperation::new(self.request.bucket.clone());
        Ok(Next::Call(IoCall::child(bucket)))
    }

    fn next(&mut self, result: IoResult) -> ReadTurn {
        let version_id = self.request.version_id;
        match self.step {
            ReadStep::Bucket => match result.child::<BucketInfo, GetBucketError>()? {
                Ok(bucket) => self.authorize(bucket),
                Err(GetBucketError::NotFound) => Err(Reject::NotFound),
                Err(error) => Err(Reject::Unavailable(error.to_string())),
            },
            ReadStep::Authorize => {
                let allowed = result.child::<(), AuthorizeError>()?;
                allowed.map_err(map_authorize_error)?;
                if self.request.disallow_encrypted {
                    let key = Key::from(self.request.bucket.as_bytes().to_vec());
                    self.step = ReadStep::Encryption;
                    return Ok(Next::Call(IoCall::Read(vec![(
                        BUCKET_ENCRYPTION_KEYSPACE,
                        key,
                    )])));
                }
                self.read()
            }
            ReadStep::Encryption => {
                let row = result.value()?;
                let settings = BucketEncryption::from_row(row.as_deref())
                    .map_err(|error| Reject::Unavailable(error.to_string()))?;
                if settings.is_encrypted() {
                    return Err(Reject::AccessDenied);
                }
                self.read()
            }
            ReadStep::Head => {
                let head = result.child::<HeadObjectResult, HeadObjectError>()?;
                let head = head.map_err(map_head_error)?;
                Ok(Next::Done(PreparedReference {
                    metadata: head_metadata(&head, version_id)?,
                    group_id: Some(self.group()?),
                    body: None,
                }))
            }
            ReadStep::Get => {
                let get = result.child::<GetObjectResult, GetObjectError>()?;
                let get = get.map_err(map_get_error)?;
                if self.request.disallow_encrypted
                    && get
                        .location
                        .as_ref()
                        .is_some_and(|loc| loc.format.bucket_key().is_some())
                {
                    return Err(Reject::AccessDenied);
                }
                if self.request.require_bound
                    && get.location.is_none()
                    && get.source_metadata.is_some()
                    && !get.reference_bound
                {
                    return Err(Reject::ConditionFailed);
                }
                Ok(Next::Done(PreparedReference {
                    metadata: result_metadata(&get, version_id)?,
                    group_id: Some(self.group()?),
                    body: Some(get.blob),
                }))
            }
        }
    }
}

impl ReadExactOperation {
    fn new(auth: AuthContext, node_id: NodeId, request: NativeReferenceRequest) -> Self {
        Self {
            auth,
            node_id,
            request,
            step: ReadStep::Bucket,
            group_id: None,
        }
    }

    fn group(&self) -> Result<GroupId, IoError> {
        self.group_id.ok_or(IoError::Unfinished)
    }

    fn authorize(&mut self, bucket: BucketInfo) -> ReadTurn {
        self.group_id = Some(bucket.group_id);
        let request = &self.request;
        let path = object_permission_path(
            self.auth.realm_id,
            bucket.group_id,
            self.node_id,
            &request.bucket,
            &request.key,
        );
        let extras = PolicyRequestExtras::operation(request_operation(request));
        let authorize = AuthorizeOperation::new(
            self.auth.realm_id,
            &self.auth,
            &path,
            &Permission::READ,
            extras,
        );
        self.step = ReadStep::Authorize;
        Ok(Next::Call(IoCall::child(authorize)))
    }

    fn read(&mut self) -> ReadTurn {
        let request = &self.request;
        if request.head {
            self.step = ReadStep::Head;
            let head = HeadObjectOperation::new(HeadObjectInput {
                bucket: request.bucket.clone(),
                key: request.key.clone(),
                version_id: Some(request.version_id),
            });
            return Ok(Next::Call(IoCall::child(head)));
        }
        let range = match request.range {
            Some(range) if range.start < range.end => Some(ObjectRangeRequest::StartEnd {
                start: range.start,
                end: range.end - 1,
            }),
            Some(_) => return Err(Reject::Unavailable("invalid source range".to_string())),
            None => None,
        };
        let get = GetObjectOperation::new(GetObjectInput {
            bucket: request.bucket.clone(),
            key: request.key.clone(),
            version_id: Some(request.version_id),
            range,
            group_id: self.group()?,
            user_identity: self.auth.user_id,
            realm_id: self.auth.realm_id,
            node_id: self.node_id,
        })
        .with_disallow_encrypted(request.disallow_encrypted);
        self.step = ReadStep::Get;
        Ok(Next::Call(IoCall::child(get)))
    }
}

/// A read a grant of this node covers: signed by the reading node, for exactly the version and
/// range the grant and request name.
fn vouched_grant(
    ids: Ids,
    request: &NativeReferenceRequest,
    signed: &SignedRequest,
    now: u64,
) -> Result<VouchedRead, Reject> {
    let granted = (signed.verify(ids.1, ids.0, now)).map_err(|_| Reject::AccessDenied)?;
    let grant = &granted.grant.grant;
    let scope = version_scope(ids, request);
    let digest = request_digest(&scope, request)?;
    if grant.scope != scope
        || granted.operation != request_operation(request)
        || granted.request_digest != digest
    {
        return Err(Reject::AccessDenied);
    }
    Ok(VouchedRead {
        issuer: granted.issuer,
        nonce: granted.nonce,
        expires: granted.issued_at.saturating_add(2 * MAX_REQUEST_SECS),
        now,
        auth: AuthContext {
            user_id: grant.user_id,
            realm_id: grant.realm_id,
            path_restrictions: grant.restrictions.clone(),
            session: grant.session.clone(),
        },
    })
}

/// A read the reading node vouches for in one D33 delegation naming this exact version,
/// operation and range.
fn vouched_delegation(
    ids: Ids,
    request: &NativeReferenceRequest,
    signed: &SignedDelegation,
    now: u64,
) -> Result<VouchedRead, Reject> {
    let delegation = (signed.verify(ids.1, ids.0, now)).map_err(|_| Reject::AccessDenied)?;
    let digest = request_digest(&version_scope(ids, request), request)?;
    if delegation.operation != request_operation(request)
        || delegation.bucket != request.bucket
        || delegation.key != request.key
        || delegation.request_digest != digest
    {
        return Err(Reject::AccessDenied);
    }
    Ok(VouchedRead {
        issuer: delegation.issuer,
        nonce: delegation.nonce,
        expires: delegation.issued_at.saturating_add(2 * MAX_REQUEST_SECS),
        now,
        auth: AuthContext {
            user_id: delegation.user_id,
            realm_id: delegation.realm_id,
            path_restrictions: delegation.restrictions.clone(),
            session: None,
        },
    })
}

fn version_scope((node_id, realm_id): Ids, request: &NativeReferenceRequest) -> GrantScope {
    GrantScope::Version(VersionedObjectArn {
        realm_id,
        node_id,
        bucket: request.bucket.clone(),
        key: request.key.clone(),
        version: request.version_id,
    })
}

fn request_digest(
    scope: &GrantScope,
    request: &NativeReferenceRequest,
) -> Result<[u8; 32], Reject> {
    let range = request.range.map(|range| (range.start, range.end));
    read_grant::request_digest(request_operation(request), scope, range)
        .map_err(|_| Reject::AccessDenied)
}

fn request_operation(request: &NativeReferenceRequest) -> &'static str {
    match request.head {
        true => HEAD_OPERATION,
        false => READ_OPERATION,
    }
}

fn map_relationship_error(error: SyncRelationshipError) -> NativeReferenceReject {
    match error {
        SyncRelationshipError::NotFound => NativeReferenceReject::AccessDenied,
        error => NativeReferenceReject::Unavailable(error.to_string()),
    }
}

fn validate_relationship(
    (node_id, realm_id): Ids,
    peer: NodeId,
    relationship: &SyncRelationship,
    request: &NativeReferenceRequest,
) -> Result<(), NativeReferenceReject> {
    let valid_prefix = relationship
        .source
        .key_prefix()
        .is_none_or(|prefix| request.key.starts_with(prefix));
    // Detached stubs keep serving retained references after relationship deletion.
    // Other disabled states refuse access.
    if !relationship.serves_references()
        || !matches!(relationship.state, SyncState::Enabled | SyncState::Detached)
        || relationship.source.realm_id != realm_id
        || relationship.source.node_id != node_id
        || relationship.target.node_id != peer
        || relationship.source.bucket() != Some(request.bucket.as_str())
        || !valid_prefix
    {
        return Err(NativeReferenceReject::AccessDenied);
    }
    Ok(())
}

fn map_head_error(error: HeadObjectError) -> NativeReferenceReject {
    match error {
        HeadObjectError::NoSuchKey
        | HeadObjectError::NoSuchVersion
        | HeadObjectError::DeleteMarker => NativeReferenceReject::NotFound,
        HeadObjectError::StagingSourceError(StagingSourceError::NotFound) => {
            NativeReferenceReject::NotFound
        }
        HeadObjectError::StagingSourceError(StagingSourceError::AccessDenied) => {
            NativeReferenceReject::AccessDenied
        }
        error => NativeReferenceReject::Unavailable(error.to_string()),
    }
}

fn map_authorize_error(error: AuthorizeError) -> Reject {
    match error {
        AuthorizeError::PermissionDenied
        | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. }) => Reject::AccessDenied,
        AuthorizeError::Policy(PolicyEnforcementError::Unavailable(error))
        | AuthorizeError::CheckFailed(error) => Reject::Unavailable(error),
        AuthorizeError::Storage(error) => Reject::Unavailable(error.to_string()),
    }
}

fn head_metadata(
    result: &HeadObjectResult,
    version_id: Ulid,
) -> Result<SourceMetadata, NativeReferenceReject> {
    let mut metadata = if let Some(metadata) = result.source_metadata.clone() {
        metadata
    } else if let Some(location) = result.location.as_ref() {
        SourceMetadata {
            content_length: location.blob_size,
            content_type: None,
            etag: None,
            last_modified: result.version_created_at,
            source_version: None,
            digests: Default::default(),
        }
    } else {
        return Err(NativeReferenceReject::Unavailable(
            "source metadata unavailable".to_string(),
        ));
    };
    metadata.source_version = Some(version_id.to_string());
    Ok(metadata)
}

fn map_get_error(error: GetObjectError) -> NativeReferenceReject {
    match error {
        GetObjectError::NoSuchKey
        | GetObjectError::NoSuchVersion
        | GetObjectError::DeleteMarker
        // The pinned observation no longer has bytes to relay.
        // Drift and exhausted bindings remain retryable through rebinding.
        | GetObjectError::HistoricalReferenceUnavailable
        | GetObjectError::ReferenceChecksumMismatch => NativeReferenceReject::NotFound,
        GetObjectError::EncryptedDisallowed => NativeReferenceReject::AccessDenied,
        GetObjectError::ReferenceSourceChanged | GetObjectError::ReferenceAdvanceExhausted => {
            NativeReferenceReject::Unavailable(error.to_string())
        }
        GetObjectError::StagingSourceError(StagingSourceError::NotFound) => {
            NativeReferenceReject::NotFound
        }
        GetObjectError::StagingSourceError(StagingSourceError::AccessDenied) => {
            NativeReferenceReject::AccessDenied
        }
        error => NativeReferenceReject::Unavailable(error.to_string()),
    }
}

fn result_metadata(
    result: &GetObjectResult,
    version_id: Ulid,
) -> Result<SourceMetadata, NativeReferenceReject> {
    let mut metadata = if let Some(metadata) = result.source_metadata.clone() {
        metadata
    } else if let Some(location) = result.location.as_ref() {
        SourceMetadata {
            content_length: location.blob_size,
            content_type: None,
            etag: None,
            last_modified: result.info.version_created_at,
            source_version: None,
            digests: Default::default(),
        }
    } else {
        return Err(NativeReferenceReject::Unavailable(
            "source metadata unavailable".to_string(),
        ));
    };
    metadata.source_version = Some(version_id.to_string());
    Ok(metadata)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::user::User;
    use aruna_core::structs::storage::replication::ArunaArn;
    use aruna_core::structs::sync_relationship::{ReferenceHandling, SyncMode, SyncStatusSnapshot};
    use aruna_core::user::id::UserId;
    use aruna_core::user::validation::{DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE};
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage::memory::MemoryStorage;

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn ids() -> Ids {
        let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
        (node, RealmId::from_bytes([2; 32]))
    }

    fn read_request(authority: NativeAuthority) -> NativeReferenceRequest {
        NativeReferenceRequest {
            authority,
            bucket: "source".to_string(),
            key: "data.txt".to_string(),
            version_id: Ulid::from_bytes([3; 16]),
            head: false,
            range: None,
            disallow_encrypted: false,
            require_bound: false,
        }
    }

    // A relationship read never names the group, a caller read does, and a refusal is answered.
    #[test]
    fn native_answer_chosen() {
        let metadata = SourceMetadata {
            content_length: 3,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        };
        let group_id = GroupId::from_bytes([5; 16]);
        let prepared = || PreparedReference {
            metadata: metadata.clone(),
            group_id: Some(group_id),
            body: None,
        };
        let authority = NativeAuthority::Relationship(Ulid::from_bytes([4; 16]));
        let mut answer = NativeAnswerOperation::new(Some(ids()), ids().0, read_request(authority));
        assert!(matches!(answer.first(), Ok(Next::Call(IoCall::Child(_)))));
        let content = NativeReferenceResponse::Content(metadata.clone());
        let Ok(Next::Done((response, None))) = answer.next(child(Ok::<_, Reject>(prepared())))
        else {
            panic!("a prepared read is answered");
        };
        assert_eq!(response, content);
        answer.relationship = false;
        let Ok(Next::Done((response, None))) = answer.next(child(Ok::<_, Reject>(prepared())))
        else {
            panic!("a prepared read is answered");
        };
        let described = NativeReferenceResponse::Described { metadata, group_id };
        assert_eq!(response, described);
        let refused = Reject::Unavailable("gone".to_string());
        let rejected = answer.next(child(Err::<PreparedReference, _>(refused.clone())));
        let Ok(Next::Done((NativeReferenceResponse::Rejected(reason), None))) = rejected else {
            panic!("a refusal is answered");
        };
        assert_eq!(reason, refused);
    }

    // Without a network there is no identity to check a peer's read against.
    #[test]
    fn needs_network_ids() {
        let peer = ids().0;
        let authority = NativeAuthority::Relationship(Ulid::from_bytes([4; 16]));
        let mut prepare = PrepareReferenceOperation::new(None, peer, read_request(authority));
        assert!(matches!(prepare.first(), Err(Reject::Unavailable(_))));
    }

    // An unknown relationship is denied, so its existence stays hidden.
    #[test]
    fn unknown_relationship_denied() {
        let peer = ids().0;
        let authority = NativeAuthority::Relationship(Ulid::from_bytes([4; 16]));
        let mut prepare =
            PrepareReferenceOperation::new(Some(ids()), peer, read_request(authority));
        prepare.first().unwrap();
        let answer = prepare.next(child(Err::<SyncRelationship, _>(
            SyncRelationshipError::NotFound,
        )));
        assert_eq!(answer, Err(Reject::AccessDenied));
    }

    // A device reads under a relationship only for its owner, and only while that owner is
    // active; a refusal leaves the relationship as it is.
    #[test]
    fn device_reads_owner() {
        let device = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let owner = user(6);
        let config = || {
            let mut config = RealmConfigDocument::default_for_realm(ids().1, Vec::new());
            config.ensure_node(device, RealmNodeKind::User { owner });
            child(Ok::<_, GetConfigError>(config))
        };
        let status = || IoCall::child(AccountDeactivatedOperation::new(&owner));
        let mut stranger = relationship_checked(device, user(7));
        assert_eq!(stranger.next(config()), Err(Reject::AccessDenied));
        let mut deactivated = relationship_checked(device, owner);
        assert_eq!(deactivated.next(config()), Ok(Next::Call(status())));
        let refused = deactivated.next(child(Ok::<_, ArunaBearerError>(true)));
        assert_eq!(refused, Err(Reject::AccessDenied));
        let mut failed = relationship_checked(device, owner);
        assert_eq!(failed.next(config()), Ok(Next::Call(status())));
        let unknown = failed.next(child(Err::<bool, _>(
            ArunaBearerError::RevocationUnavailable,
        )));
        assert!(matches!(unknown, Err(Reject::Unavailable(_))));
        let mut active = relationship_checked(device, owner);
        assert_eq!(active.next(config()), Ok(Next::Call(status())));
        let read = active.next(child(Ok::<_, ArunaBearerError>(false)));
        assert_eq!(read, Ok(Next::Call(creator_read(owner))));
    }

    // An infrastructure peer reads as the relationship's creator, whose account must not be
    // switched off. An account this node lacks or cannot read proves nothing.
    #[test]
    fn server_reads_creator() {
        let server = iroh::SecretKey::from_bytes(&[8; 32]).public();
        let creator = user(7);
        let status = |row: Option<Vec<u8>>| {
            let mut config = RealmConfigDocument::default_for_realm(ids().1, Vec::new());
            config.ensure_node(server, RealmNodeKind::Server);
            let mut prepare = relationship_checked(server, creator);
            let asked = prepare.next(child(Ok::<_, GetConfigError>(config)));
            assert_eq!(asked, Ok(Next::Call(read_user_call(creator))));
            let relationship = prepare.relationship.clone().unwrap();
            let row = row.map(|row| row.into());
            (relationship, prepare.next(IoResult::Values(vec![row])))
        };
        let (off, merged) = (DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE);
        for row in [
            None,
            Some(account(creator, &[])),
            Some(account(creator, &[off, merged])),
        ] {
            let read = Ok(Next::Call(creator_read(creator)));
            assert_eq!(status(row).1, read);
        }
        let (relationship, refused) = status(Some(account(creator, &[off])));
        let mark = MarkDeniedOperation::new(relationship, ACCOUNT_DEACTIVATED);
        assert_eq!(refused, Ok(Next::Call(IoCall::child(mark))));
        let unread = status(Some(b"x".to_vec())).1;
        assert!(matches!(unread, Err(Reject::Unavailable(_))), "{unread:?}");
        let mut unknown = relationship_checked(server, creator);
        let missing = unknown.next(child(Err::<RealmConfigDocument, _>(
            GetConfigError::DocumentNotFound,
        )));
        assert!(matches!(missing, Err(Reject::Unavailable(_))));
    }

    // The stub of a deleted sync keeps old data readable for others, whatever its creator is.
    #[test]
    fn detached_stub_serves() {
        let server = iroh::SecretKey::from_bytes(&[8; 32]).public();
        let config = RealmConfigDocument::default_for_realm(ids().1, Vec::new());
        let mut prepare = relationship_checked(server, user(7));
        prepare.relationship.as_mut().unwrap().state = SyncState::Detached;
        let read = prepare.next(child(Ok::<_, GetConfigError>(config)));
        assert_eq!(read, Ok(Next::Call(creator_read(user(7)))));
    }

    fn user(seed: u8) -> UserId {
        UserId::local(Ulid::from_bytes([seed; 16]), ids().1)
    }

    /// The stored row of an account with `marks`, each naming another account.
    fn account(user_id: UserId, marks: &[&str]) -> Vec<u8> {
        let mark = |key: &&str| (key.to_string(), user(9).to_string());
        let account = User {
            user_id,
            name: "member".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: marks.iter().map(mark).collect(),
        };
        let actor = Actor {
            node_id: ids().0,
            user_id,
            realm_id: ids().1,
        };
        account.to_bytes(&actor).unwrap()
    }

    /// A read `peer` asks under a relationship of `creator`, past its relationship lookup.
    fn relationship_checked(peer: NodeId, creator: UserId) -> PrepareReferenceOperation {
        let (node, realm_id) = ids();
        let relationship = SyncRelationship {
            id: Ulid::from_bytes([4; 16]),
            source: ArunaArn::s3_bucket(realm_id, node, "source").unwrap(),
            target: ArunaArn::s3_bucket(realm_id, peer, "target").unwrap(),
            mode: SyncMode::Continuous,
            reference_handling: ReferenceHandling::Preserve,
            reference_serving: true,
            replicate_deletes: true,
            created_by: creator,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            state: SyncState::Enabled,
            status: SyncStatusSnapshot::default(),
        };
        let request = read_request(NativeAuthority::Relationship(relationship.id));
        let mut prepare = PrepareReferenceOperation::new(Some(ids()), peer, request);
        prepare.first().unwrap();
        let config = IoCall::child(GetConfigOperation::new(realm_id));
        let found = prepare.next(child(Ok::<_, SyncRelationshipError>(relationship)));
        assert_eq!(found, Ok(Next::Call(config)));
        prepare
    }

    /// The exact read of this node's object as `creator`.
    fn creator_read(creator: UserId) -> IoCall {
        let auth = AuthContext {
            user_id: creator,
            realm_id: ids().1,
            path_restrictions: None,
            session: None,
        };
        let authority = NativeAuthority::Relationship(Ulid::from_bytes([4; 16]));
        let read = ReadExactOperation::new(auth, ids().0, read_request(authority));
        IoCall::child(read)
    }

    // A missing bucket answers not found before any permission is checked.
    #[test]
    fn missing_bucket_found() {
        let authority = NativeAuthority::Relationship(Ulid::from_bytes([4; 16]));
        let auth = AuthContext {
            user_id: aruna_core::user::id::UserId::local(Ulid::from_bytes([5; 16]), ids().1),
            realm_id: ids().1,
            path_restrictions: None,
            session: None,
        };
        let mut read = ReadExactOperation::new(auth, ids().0, read_request(authority));
        read.first().unwrap();
        let answer = read.next(child(Err::<BucketInfo, _>(GetBucketError::NotFound)));
        assert_eq!(answer, Err(Reject::NotFound));
    }

    // A denied policy is a denial; a failed check stays retryable.
    #[test]
    fn maps_authorize_errors() {
        assert_eq!(
            map_authorize_error(AuthorizeError::PermissionDenied),
            Reject::AccessDenied
        );
        let failed = map_authorize_error(AuthorizeError::CheckFailed("down".to_string()));
        assert_eq!(failed, Reject::Unavailable("down".to_string()));
    }

    // The relaying peer must learn that a pinned observation is gone (NotFound)
    // rather than treating it as a transient origin failure.
    #[test]
    fn maps_reference_rejects() {
        assert_eq!(
            map_get_error(GetObjectError::HistoricalReferenceUnavailable),
            NativeReferenceReject::NotFound
        );
        for error in [
            GetObjectError::ReferenceSourceChanged,
            GetObjectError::ReferenceAdvanceExhausted,
        ] {
            assert!(matches!(
                map_get_error(error),
                NativeReferenceReject::Unavailable(_)
            ));
        }
    }

    #[tokio::test]
    async fn denial_journals_failure() {
        // A native read whose creator lost READ fails the relationship and journals its
        // `sync_failed` with that status write, with no replication job queued.
        use crate::replication::sync_relationship::SyncRelationshipDirection;
        use crate::replication::sync_relationship::store::StoreRelationshipOperation;
        use aruna_core::structs::storage::blob::BucketInfo;
        use aruna_core::structs::storage::format::Compression;
        let storage = MemoryStorage::open();
        let context = DriverContext {
            storage_handle: storage.clone(),
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        };
        let realm_id = aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]);
        let source = iroh::SecretKey::from_bytes(&[3; 32]).public();
        let target = iroh::SecretKey::from_bytes(&[4; 32]).public();
        let creator = aruna_core::user::id::UserId::local(Ulid::from_parts(5, 5), realm_id);
        let relationship = SyncRelationship {
            id: Ulid::from_parts(2, 2),
            source: ArunaArn::s3_bucket(realm_id, source, "source").unwrap(),
            target: ArunaArn::s3_bucket(realm_id, target, "target").unwrap(),
            mode: SyncMode::Continuous,
            reference_handling: ReferenceHandling::Preserve,
            reference_serving: true,
            replicate_deletes: true,
            created_by: creator,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            state: SyncState::Enabled,
            status: SyncStatusSnapshot::default(),
        };
        let direction = SyncRelationshipDirection::Outgoing;
        let store = StoreRelationshipOperation::new(relationship.clone(), direction);
        drive(store, &context).await.unwrap();
        let info = BucketInfo {
            group_id: Ulid::from_parts(6, 6),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: creator,
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        };
        let write = aruna_core::effects::StorageEffect::Write {
            key_space: aruna_core::keyspaces::S3_BUCKET_KEYSPACE,
            key: b"source".to_vec().into(),
            value: info.to_bytes().unwrap().into(),
            txn_id: None,
        };
        storage.send_storage_effect(write).await;

        let mark = MarkDeniedOperation::new(relationship.clone(), "access_denied");
        drive(mark, &context).await.unwrap();

        let pending = aruna_core::plugin_runs::PENDING_ROW;
        let rows = crate::tests::journal_events(&context, pending, 10).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].resource, relationship.id.to_string());
        let transition = format!("sync_failed/{source}/{}/", relationship.id);
        assert!(rows[0].source.starts_with(&transition));
    }

    #[test]
    fn preserve_allows_native() {
        let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
        let realm_id = RealmId::from_bytes([8; 32]);
        let peer = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let mut relationship = SyncRelationship {
            id: Ulid::generate(),
            source: ArunaArn::s3_bucket(realm_id, node, "source").unwrap(),
            target: ArunaArn::s3_bucket(realm_id, peer, "target").unwrap(),
            mode: SyncMode::Continuous,
            reference_handling: ReferenceHandling::Materialize,
            reference_serving: false,
            replicate_deletes: true,
            created_by: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            state: SyncState::Enabled,
            status: SyncStatusSnapshot::default(),
        };
        let request = NativeReferenceRequest {
            authority: NativeAuthority::Relationship(relationship.id),
            bucket: "source".to_string(),
            key: "data.txt".to_string(),
            version_id: Ulid::generate(),
            head: true,
            range: None,
            disallow_encrypted: false,
            require_bound: false,
        };

        assert_eq!(
            validate_relationship((node, realm_id), peer, &relationship, &request),
            Err(NativeReferenceReject::AccessDenied)
        );
        relationship.set_reference_handling(ReferenceHandling::Preserve);
        assert!(validate_relationship((node, realm_id), peer, &relationship, &request).is_ok());
        relationship.set_reference_handling(ReferenceHandling::Materialize);
        assert!(validate_relationship((node, realm_id), peer, &relationship, &request).is_ok());
    }

    // Disallowing encrypted reads refuses an encrypting bucket before opening the object.
    #[test]
    fn refuses_encrypted_read() {
        use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
        use aruna_core::structs::storage::format::Compression;
        let authority = NativeAuthority::Relationship(Ulid::from_bytes([4; 16]));
        let mut request = read_request(authority);
        request.disallow_encrypted = true;
        let auth = AuthContext {
            user_id: aruna_core::user::id::UserId::local(Ulid::from_bytes([5; 16]), ids().1),
            realm_id: ids().1,
            path_restrictions: None,
            session: None,
        };
        let mut read = ReadExactOperation::new(auth, ids().0, request);
        read.first().unwrap();
        let info = BucketInfo {
            group_id: GroupId::from_bytes([6; 16]),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: aruna_core::user::id::UserId::local(Ulid::from_bytes([5; 16]), ids().1),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        };
        assert!(matches!(
            read.next(child(Ok::<_, GetBucketError>(info))),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert!(matches!(
            read.next(child(Ok::<(), AuthorizeError>(()))),
            Ok(Next::Call(IoCall::Read(_)))
        ));
        let encrypted = BucketEncryption {
            mode: EncryptionMode::VaultLocked,
            bucket_id: Some(Ulid::from(30u128)),
            key_generation: 1,
            ..BucketEncryption::default()
        };
        let row = IoResult::Values(vec![Some(encrypted.to_bytes().unwrap().into())]);
        assert_eq!(read.next(row), Err(Reject::AccessDenied));
    }

    // A granted read is checked as the caller with the session its issuer read with, and a grant
    // without one is checked without, as before.
    #[test]
    fn grant_carries_session() {
        use aruna_core::structs::execution::job::family::SubmissionId;
        use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
        use aruna_core::structs::storage::read_grant::{GrantedRequest, ReadGrant};

        let holder = iroh::SecretKey::from_bytes(&[1; 32]);
        let reader = iroh::SecretKey::from_bytes(&[7; 32]);
        let (node_id, realm_id) = ids();
        let asked = read_request(NativeAuthority::Relationship(Ulid::nil()));
        let scope = version_scope(ids(), &asked);
        let digest = request_digest(&scope, &asked).unwrap();
        let session = SessionRef {
            sid: "portal-session".to_string(),
            kind: SessionKind::Portal,
            name: None,
            via: None,
        };
        for session in [Some(session), None] {
            let grant = ReadGrant {
                realm_id,
                issuer: node_id,
                submission_id: SubmissionId([4; 32]),
                user_id: user(5),
                restrictions: None,
                scope: scope.clone(),
                operations: vec![READ_OPERATION.to_string()],
                expires_at: 1_000,
                session: session.clone(),
            };
            let signed = GrantedRequest {
                realm_id,
                issuer: reader.public(),
                target: node_id,
                operation: READ_OPERATION.to_string(),
                request_digest: digest,
                nonce: [6; 16],
                issued_at: 100,
                valid_secs: 15,
                grant: grant.sign(&holder).unwrap(),
            }
            .sign(&reader)
            .unwrap();
            let request = read_request(NativeAuthority::Granted(Box::new(signed.clone())));
            let vouched = vouched_grant(ids(), &request, &signed, 105).unwrap();
            assert_eq!(vouched.auth.user_id, user(5));
            assert_eq!(vouched.auth.session, session);
        }
    }
}
