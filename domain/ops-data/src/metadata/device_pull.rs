//! Serves a device's sync: lists local object versions and pulls one exact version on request.
//! The pull commits through the ordinary object write, so all write side effects stay intact.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::task::PullProgress;
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::SYNC_RECEIPT_KEYSPACE;
use aruna_core::metadata::AuthToken;
use aruna_core::operation::Operation;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::storage::blob::{
    BucketInfo, bucket_permission_path, object_permission_path,
};
use aruna_core::structs::storage::distribution::fence::LocalFence;
use aruna_core::structs::storage::distribution::route::{RouteError, WriteRoute};
use aruna_core::structs::storage::distribution::snapshot::DistributionView;
use aruna_core::structs::storage::distribution::{DistributionBinding, KeyRange};
use aruna_core::structs::storage::origin::{UploadClient, VersionOrigin};
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_core::structs::synced_folder::{
    ORIGIN_DEVICE_TAG, RemoteHead, SYNC_VERSION_TAG, SyncListCursor, SyncPageLimit, SyncPull,
    SyncPullAck, SyncRefusal, SyncVersionPage, refusal_kind,
};
use aruna_core::types::{GroupId, Key, Value};
use tracing::{debug, warn};
use ulid::Ulid;

use crate::distribution::guard::GuardError;
use crate::distribution::routing::{bound_view, local_fence, route_write};
use crate::distribution::versions::{
    InventoryVersionsError, InventoryVersionsInput, InventoryVersionsOperation,
};
use crate::replication::bao_read::{BaoReadError, BaoReadOutput};
use crate::replication::live_queue::{CompletePutInput, CompletePutOperation, QueueLiveOperation};
use crate::replication::managed_read::ManagedReadOperation;
use crate::s3::bucket::write_guard::{BucketGuardError, BucketGuardOperation};
use crate::s3::object::delete::{
    DeleteObjectError, DeleteObjectInput, DeleteObjectOperation, DeleteObjectResult,
};
use crate::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectInput, PutObjectOperation, PutObjectResult,
};
use crate::s3::object::versions::{ListVersionsError, ListVersionsInput, ListVersionsOperation};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::live_version::LiveVersionInput;
use aruna_core::metadata::protocol::{
    MetadataTransportMessage, encode_message, peer_call, peer_reply,
};
use aruna_core::replication_protocol::{BaoReadRefusal, BaoReadRequest, BaoReadTarget};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::storage::listing::{ListVersionsItem, ListVersionsResult};
use aruna_ops_identity::auth::error::{AuthorizeError, pull_refusal};
use aruna_ops_identity::auth::request_authorization::{
    AuthorizeOperation, BucketAccess, BucketAccessOperation,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::forward::authorize::{ForwardAuthError, ForwardedCallerOperation};
use aruna_ops_identity::groups::routing::{BucketRules, RoutingInputsError, SnapshotOperation};
use aruna_ops_identity::placement::policy::gate::{GateContext, GateContextError, GateOperation};
use aruna_ops_identity::realm::mutate_placement::node_kind;

/// How long a forwarded listing waits for the holder of a range.
const HOLDER_TIMEOUT: Duration = Duration::from_secs(15);

/// Ranges one page of a distributed bucket's heads visits at most.
const MAX_PAGE_RANGES: usize = 64;

/// The node and realm a pull or listing is served on.
pub type ServingNode = (NodeId, RealmId);

/// Guard rows and receipt keys of one fenced write.
type FenceRows = (
    Vec<(&'static str, Key, Option<Value>)>,
    Vec<(&'static str, Key)>,
);

/// Why a pull or listing operation ended without its answer: the refusal for the device, or a
/// lost storage conflict the runner may retry.
#[derive(Debug, PartialEq)]
pub enum PullError {
    Refused(SyncRefusal),
    Conflict,
}

impl PullError {
    /// The refusal the device is told; a conflict that outlived its retries is unavailable.
    pub fn refusal(self) -> SyncRefusal {
        match self {
            Self::Refused(refusal) => refusal,
            Self::Conflict => SyncRefusal::Unavailable,
        }
    }
}

impl From<SyncRefusal> for PullError {
    fn from(refusal: SyncRefusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<IoError> for PullError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Conflict,
            _ => Self::Refused(SyncRefusal::Unavailable),
        }
    }
}

/// The owner of a pull `peer` forwards, checked to name `peer` as its source.
#[derive(Debug, PartialEq)]
pub struct PullCallerOperation {
    peer: NodeId,
    realm_id: RealmId,
    auth_token: Option<AuthToken>,
    request: SyncPull,
}

impl Operation for PullCallerOperation {
    type Output = AuthContext;
    type Error = PullError;

    fn first(&mut self) -> Result<Next<AuthContext>, PullError> {
        let token = self.auth_token.take().ok_or(SyncRefusal::Unauthorized)?;
        Ok(Next::Call(caller(self.peer, self.realm_id, token)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AuthContext>, PullError> {
        let auth = called(result)?;
        own_source(self.peer, &self.request)?;
        Ok(Next::Done(auth))
    }
}

impl PullCallerOperation {
    pub fn new(
        (peer, realm_id): (NodeId, RealmId),
        auth_token: AuthToken,
        request: SyncPull,
    ) -> Self {
        Self {
            peer,
            realm_id,
            auth_token: Some(auth_token),
            request,
        }
    }
}

/// The version this device's exact source already produced here, if any. Its receipt commits
/// with it, so a later unrelated write cannot make a replay mint a second copy.
#[derive(Debug, PartialEq)]
pub struct ReceiptOperation {
    key: Option<Key>,
}

impl Operation for ReceiptOperation {
    type Output = Option<Ulid>;
    type Error = PullError;

    fn first(&mut self) -> Result<Next<Option<Ulid>>, PullError> {
        let Some(key) = self.key.take() else {
            return Ok(Next::Done(None));
        };
        Ok(Next::Call(IoCall::Read(vec![(SYNC_RECEIPT_KEYSPACE, key)])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<Ulid>>, PullError> {
        let value = result.value().ok().flatten();
        let version = value.and_then(|value| <[u8; 16]>::try_from(value.as_ref()).ok());
        Ok(Next::Done(version.map(Ulid::from_bytes)))
    }
}

impl ReceiptOperation {
    pub fn new(request: &SyncPull) -> Self {
        Self {
            key: receipt_of(request).ok(),
        }
    }
}

/// Where an accepted pull stands before it runs.
#[derive(Debug, PartialEq)]
pub enum Admission {
    /// The device version already committed here.
    Replayed(SyncPullAck),
    /// The pull may write the target bucket.
    Admitted(BucketInfo),
}

/// Admits one pull of the authorized owner: a replay answers with its receipt; otherwise the
/// target bucket must exist, accept client writes, be coordinated here and be writable.
#[derive(Debug, PartialEq)]
pub struct AdmitPullOperation {
    node_id: NodeId,
    auth: AuthContext,
    request: SyncPull,
    stage: AdmitStage,
}

#[derive(Debug, PartialEq)]
enum AdmitStage {
    Receipt,
    Bucket,
    Guard(BucketInfo),
    Route(BucketInfo),
    Write(BucketInfo),
}

impl Operation for AdmitPullOperation {
    type Output = Admission;
    type Error = PullError;

    fn first(&mut self) -> Result<Next<Admission>, PullError> {
        Ok(Next::Call(IoCall::child(ReceiptOperation::new(
            &self.request,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Admission>, PullError> {
        match std::mem::replace(&mut self.stage, AdmitStage::Receipt) {
            AdmitStage::Receipt => {
                // A replay answers with the version it produced, even after its range moved away.
                let receipt = result
                    .child::<Option<Ulid>, PullError>()
                    .map_err(unavailable)??;
                if let Some(version_id) = receipt {
                    return Ok(Next::Done(Admission::Replayed(replay_ack(version_id))));
                }
                self.stage = AdmitStage::Bucket;
                let bucket = self.request.target_bucket.clone();
                Ok(Next::Call(IoCall::child(GetBucketOperation::new(bucket))))
            }
            AdmitStage::Bucket => {
                let bucket = read_bucket(result, &self.request.target_bucket)?;
                self.stage = AdmitStage::Guard(bucket);
                let guard = BucketGuardOperation::new(self.request.target_bucket.as_str());
                Ok(Next::Call(IoCall::child(guard)))
            }
            AdmitStage::Guard(bucket) => {
                let guarded = result
                    .child::<(), BucketGuardError>()
                    .map_err(unavailable)?;
                guarded.map_err(|error| guard_refusal(error, &self.request.target_bucket))?;
                let Some(binding) = bucket.distribution.as_ref() else {
                    return self.authorize(bucket);
                };
                let route = route_write(binding, &self.request.target_key);
                self.stage = AdmitStage::Route(bucket);
                Ok(Next::Call(IoCall::child(route)))
            }
            AdmitStage::Route(bucket) => {
                let route = result
                    .child::<WriteRoute, GuardError>()
                    .map_err(unavailable)?;
                route_refusal(route)?;
                self.authorize(bucket)
            }
            AdmitStage::Write(bucket) => {
                let checked = result.child::<(), AuthorizeError>().map_err(unavailable)?;
                checked.map_err(pull_refusal)?;
                Ok(Next::Done(Admission::Admitted(bucket)))
            }
        }
    }
}

impl AdmitPullOperation {
    pub fn new(node_id: NodeId, auth: AuthContext, request: SyncPull) -> Self {
        Self {
            node_id,
            auth,
            request,
            stage: AdmitStage::Receipt,
        }
    }
}

impl AdmitPullOperation {
    fn authorize(&mut self, bucket: BucketInfo) -> Result<Next<Admission>, PullError> {
        let check = write_authorization(&self.auth, self.node_id, &bucket, &self.request);
        self.stage = AdmitStage::Write(bucket);
        Ok(Next::Call(IoCall::child(check)))
    }
}

/// Commits one admitted pull as the owner's own write: a delete marker, or the device's exact
/// version read from the device, counting the bytes that arrive into `bytes_done`. A failure
/// whose device version committed anyway answers with that receipt.
#[derive(Debug, PartialEq)]
pub struct CommitPullOperation {
    node: (NodeId, NodeRouting),
    auth: AuthContext,
    bucket: BucketInfo,
    request: SyncPull,
    bytes_done: PullProgress,
    now_ms: u64,
    stage: CommitStage,
}

#[derive(Debug, PartialEq)]
enum CommitStage {
    Start,
    Replay,
    Deleted,
    Read,
    Routing(Box<PullBody>),
    Quota(Box<PullBody>, RoutingSnapshot),
    Gate(Box<PullBody>, RoutingSnapshot, Option<u64>),
    Written,
    /// A step failed; an overlapping pull of the same version may have committed first.
    Failed(SyncRefusal),
}

type PullBody = BackendStream<Result<bytes::Bytes, StreamError>>;

type CommitTurn = Result<Next<SyncPullAck>, PullError>;

impl Operation for CommitPullOperation {
    type Output = SyncPullAck;
    type Error = PullError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> CommitTurn {
        self.stage = CommitStage::Replay;
        Ok(Next::Call(IoCall::child(ReceiptOperation::new(
            &self.request,
        ))))
    }

    fn next(&mut self, result: IoResult) -> CommitTurn {
        match std::mem::replace(&mut self.stage, CommitStage::Start) {
            CommitStage::Start => Err(SyncRefusal::Unavailable.into()),
            CommitStage::Replay => {
                let receipt = result
                    .child::<Option<Ulid>, PullError>()
                    .map_err(unavailable)??;
                if let Some(version_id) = receipt {
                    return Ok(Next::Done(replay_ack(version_id)));
                }
                match self.request.deleted {
                    true => self.delete(),
                    false => self.read(),
                }
            }
            CommitStage::Deleted => {
                let deleted = result.child::<DeleteObjectResult, DeleteObjectError>();
                let deleted = match deleted.map_err(unavailable).and_then(|deleted| {
                    deleted.map_err(|error| match error {
                        DeleteObjectError::VersionChanged => SyncRefusal::HeadChanged,
                        error => {
                            debug!(error = %error, "A forwarded sync delete failed");
                            SyncRefusal::Unavailable
                        }
                    })
                }) {
                    Ok(deleted) => deleted,
                    Err(refusal) => return self.failed(refusal),
                };
                let live = QueueLiveOperation::new(LiveVersionInput {
                    local_node_id: self.node.0,
                    auth_context: self.auth.clone(),
                    bucket: self.request.target_bucket.clone(),
                    key: self.request.target_key.clone(),
                    version_id: deleted.version_id,
                    delete_marker: deleted.delete_marker,
                });
                Ok(Next::Then {
                    output: SyncPullAck {
                        version_id: deleted.version_id,
                        already_applied: false,
                    },
                    calls: vec![IoCall::child(live)],
                })
            }
            CommitStage::Read => {
                let read = result
                    .child::<BaoReadOutput, BaoReadError>()
                    .map_err(unavailable);
                let blob = match read {
                    Ok(Ok(BaoReadOutput::Stream { blob, .. })) => {
                        blob.counted(self.bytes_done.0.clone())
                    }
                    // A metadata-only answer to a full read is a broken exchange, not an absent
                    // object: parking the upload on it would lose the file.
                    Ok(Ok(BaoReadOutput::Metadata { .. } | BaoReadOutput::Authorized)) | Err(_) => {
                        return self.failed(SyncRefusal::Unavailable);
                    }
                    Ok(Err(error)) => {
                        debug!(error = %error, "Could not read a device version for a sync pull");
                        return self.failed(read_refusal(&error));
                    }
                };
                let rules = BucketRules::Named(self.request.target_bucket.clone());
                let routing = SnapshotOperation::new(&self.node.1, self.bucket.group_id, rules);
                self.stage = CommitStage::Routing(Box::new(blob));
                Ok(Next::Call(IoCall::child(routing)))
            }
            CommitStage::Routing(blob) => {
                let routing = result.child::<RoutingSnapshot, RoutingInputsError>();
                let Ok(Ok(routing)) = routing else {
                    return self.failed(SyncRefusal::Unavailable);
                };
                self.stage = CommitStage::Quota(blob, routing);
                Ok(Next::Call(IoCall::child(GetConfigOperation::new(
                    self.auth.realm_id,
                ))))
            }
            CommitStage::Quota(blob, routing) => {
                let config = result.child::<RealmConfigDocument, GetConfigError>();
                let group_id = self.bucket.group_id;
                let quota = match config {
                    Ok(Ok(config)) => config.quota.effective_group_ceiling(&group_id),
                    Ok(Err(error)) => {
                        aruna_ops_identity::realm::load_config::config_unavailable(&error);
                        None
                    }
                    Err(_) => None,
                };
                self.stage = CommitStage::Gate(blob, routing, quota);
                let gate = GateOperation::new(self.auth.realm_id, self.now_ms);
                Ok(Next::Call(IoCall::child(gate)))
            }
            CommitStage::Gate(blob, routing, quota) => {
                let gate = result.child::<Option<GateContext>, GateContextError>();
                let Ok(Ok(gate)) = gate else {
                    return self.failed(SyncRefusal::Unavailable);
                };
                self.put(*blob, (routing, gate), quota)
            }
            CommitStage::Written => {
                let written = result.child::<PutObjectResult, PutObjectError>();
                let written = match written {
                    Ok(Ok(written)) => written,
                    Ok(Err(PutObjectError::HeadChanged)) => {
                        return self.failed(SyncRefusal::HeadChanged);
                    }
                    Ok(Err(error)) => {
                        debug!(error = %error, "A forwarded sync pull could not be written");
                        return self.failed(SyncRefusal::Unavailable);
                    }
                    Err(_) => return self.failed(SyncRefusal::Unavailable),
                };
                let complete = CompletePutOperation::new(CompletePutInput {
                    realm_id: self.auth.realm_id,
                    node_id: self.node.0,
                    auth: self.auth.clone(),
                    group_id: self.bucket.group_id,
                    bucket: self.request.target_bucket.clone(),
                    key: self.request.target_key.clone(),
                    version_id: written.version_id,
                    size_bytes: written.location.blob_size,
                });
                Ok(Next::Then {
                    output: SyncPullAck {
                        version_id: written.version_id,
                        already_applied: false,
                    },
                    calls: vec![IoCall::child(complete)],
                })
            }
            CommitStage::Failed(refusal) => {
                // An overlapping pull of the same version committed first; its receipt is the
                // answer.
                let receipt = result.child::<Option<Ulid>, PullError>();
                match receipt {
                    Ok(Ok(Some(version_id))) => Ok(Next::Done(replay_ack(version_id))),
                    _ => Err(refusal.into()),
                }
            }
        }
    }
}

impl CommitPullOperation {
    /// `routing` is this node's storage routing, which the write is placed by.
    pub fn new(
        node: (NodeId, NodeRouting),
        (auth, bucket): (AuthContext, BucketInfo),
        request: SyncPull,
        bytes_done: PullProgress,
    ) -> Self {
        Self {
            node,
            auth,
            bucket,
            request,
            bytes_done,
            now_ms: 0,
            stage: CommitStage::Start,
        }
    }

    fn failed(&mut self, refusal: SyncRefusal) -> CommitTurn {
        self.stage = CommitStage::Failed(refusal);
        Ok(Next::Call(IoCall::child(ReceiptOperation::new(
            &self.request,
        ))))
    }

    fn delete(&mut self) -> CommitTurn {
        let (guards, receipts) = match pull_fence(&self.request) {
            Ok(fence) => fence,
            Err(refusal) => return self.failed(refusal),
        };
        let input = DeleteObjectInput {
            bucket: self.request.target_bucket.clone(),
            key: self.request.target_key.clone(),
            version_id: None,
            group_id: self.bucket.group_id,
            realm_id: self.auth.realm_id,
            node_id: self.node.0,
            deleted_by: self.auth.user_id,
        };
        // The marker carries the device version it came from, and the receipt committed with
        // it makes a retried delete the same one.
        let mut delete = DeleteObjectOperation::new(input)
            .with_metadata(pull_tags(&self.request))
            .with_fence(guards, receipts);
        // A two-way delete never covers a head written after the device planned it.
        if let Some(head) = self.request.expected_head {
            delete = delete.with_head(head);
        }
        self.stage = CommitStage::Deleted;
        Ok(Next::Call(IoCall::child(delete)))
    }

    fn read(&mut self) -> CommitTurn {
        let read = BaoReadRequest {
            auth_context: self.auth.clone(),
            realm_id: self.auth.realm_id,
            target: BaoReadTarget::ExactVersion(self.request.source.clone()),
            expected_blake3: self.request.blake3,
            metadata_only: false,
            destination: None,
            known_refs: Vec::new(),
            range: None,
            disallow_encrypted: false,
        };
        self.stage = CommitStage::Read;
        let read = ManagedReadOperation::new(self.request.source.node_id, read);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn put(
        &mut self,
        blob: PullBody,
        (routing, gate): (RoutingSnapshot, Option<GateContext>),
        quota: Option<u64>,
    ) -> CommitTurn {
        let (guards, receipts) = match pull_fence(&self.request) {
            Ok(fence) => fence,
            Err(refusal) => return self.failed(refusal),
        };
        let (auth, request) = (&self.auth, &self.request);
        let node_id = self.node.0;
        let mut put = PutObjectOperation::new(PutObjectConfig {
            user_id: auth.user_id,
            group_id: self.bucket.group_id,
            realm_id: auth.realm_id,
            node_id,
            request: PutObjectInput {
                bucket: request.target_bucket.clone(),
                key: request.target_key.clone(),
                content_length: Some(request.size),
                body: Some(blob),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: None,
            quota_ceiling: quota,
            routing,
        })
        .with_bucket_guard(self.bucket.clone())
        .with_metadata(pull_tags(request))
        .with_version_origin(Some(pull_origin(node_id, request)))
        .with_fence(guards, receipts);
        // A two-way upload never covers a head the device did not know when it planned it.
        if let Some(head) = request.expected_head {
            put = put.with_expected_head(Some(head).filter(|head| !head.is_nil()));
        }
        if let Some(gate) = gate {
            put = put.with_gate(gate);
        }
        self.stage = CommitStage::Written;
        Ok(Next::Call(IoCall::child(put)))
    }
}

/// One device listing of a bucket's heads.
#[derive(Clone, Debug, PartialEq)]
pub struct SetListing {
    pub bucket: String,
    pub prefix: String,
    pub cursor: Option<SyncListCursor>,
    pub limit: SyncPageLimit,
}

/// One bounded listing of the current heads under a bucket prefix for the owner `peer` forwards.
#[derive(Debug, PartialEq)]
pub struct ListHeadsOperation {
    peer: NodeId,
    node: ServingNode,
    auth_token: Option<AuthToken>,
    auth: Option<AuthContext>,
    bucket: String,
    prefix: String,
    listing: Option<SetListing>,
    /// What the owner may read of the bucket, key by key.
    access: Option<BucketAccess>,
    stage: HeadsStage,
}

#[derive(Debug, PartialEq)]
enum HeadsStage {
    Caller,
    Bucket,
    Read(BucketInfo),
    Access(BucketInfo),
    Plain,
    Set,
}

type HeadsTurn = Result<Next<SyncVersionPage>, PullError>;

impl Operation for ListHeadsOperation {
    type Output = SyncVersionPage;
    type Error = PullError;

    fn first(&mut self) -> HeadsTurn {
        let token = self.auth_token.take().ok_or(SyncRefusal::Unauthorized)?;
        Ok(Next::Call(caller(self.peer, self.node.1, token)))
    }

    fn next(&mut self, result: IoResult) -> HeadsTurn {
        match std::mem::replace(&mut self.stage, HeadsStage::Plain) {
            HeadsStage::Caller => {
                self.auth = Some(called(result)?);
                self.stage = HeadsStage::Bucket;
                let read = GetBucketOperation::new(self.bucket.clone());
                Ok(Next::Call(IoCall::child(read)))
            }
            HeadsStage::Bucket => {
                let info = read_bucket(result, &self.bucket)?;
                let auth = self.auth.as_ref().ok_or(SyncRefusal::Unavailable)?;
                let check = read_authorization(auth, self.node.0, info.group_id, &self.bucket);
                self.stage = HeadsStage::Read(info);
                Ok(Next::Call(IoCall::child(check)))
            }
            HeadsStage::Read(info) => {
                let checked = result.child::<(), AuthorizeError>().map_err(unavailable)?;
                checked.map_err(pull_refusal)?;
                let auth = self.auth.as_ref().ok_or(SyncRefusal::Unavailable)?;
                let place = (auth.realm_id, info.group_id, self.node.0);
                let access = BucketAccessOperation::new(auth, place, &self.bucket);
                self.stage = HeadsStage::Access(info);
                Ok(Next::Call(IoCall::child(access)))
            }
            HeadsStage::Access(info) => {
                let access = result.child::<BucketAccess, AuthorizeError>();
                let access = access.map_err(unavailable)?.map_err(pull_refusal)?;
                let listing = self.listing()?;
                let auth = self.auth.take().ok_or(SyncRefusal::Unavailable)?;
                if let Some(binding) = info.distribution {
                    let node = (self.peer, self.node);
                    let set = SetHeadsOperation::new(node, (auth, access), binding, listing);
                    self.stage = HeadsStage::Set;
                    return Ok(Next::Call(IoCall::child(set)));
                }
                self.access = Some(access);
                let (key_marker, version_id_marker) = match listing.cursor {
                    Some(cursor) => (Some(cursor.key), cursor.version_id),
                    None => (None, None),
                };
                let prefix = (!listing.prefix.is_empty()).then(|| listing_prefix(&listing.prefix));
                let list = ListVersionsOperation::new(ListVersionsInput {
                    bucket: listing.bucket,
                    prefix,
                    delimiter: None,
                    key_marker,
                    version_id_marker,
                    max_keys: Some(listing.limit.get()),
                });
                self.stage = HeadsStage::Plain;
                Ok(Next::Call(IoCall::child(list)))
            }
            HeadsStage::Plain => {
                let listed = result.child::<ListVersionsResult, ListVersionsError>();
                let listed = listed.map_err(unavailable)?.map_err(unavailable)?;
                let access = self.access.as_ref().ok_or(SyncRefusal::Unavailable)?;
                let heads = (listed.items.iter())
                    .filter_map(|item| head_of(item, &self.prefix, access))
                    .collect();
                let page = SyncVersionPage::new(heads, next_cursor(listed, access));
                Ok(Next::Done(page.map_err(|error| {
                    SyncRefusal::Invalid(error.to_string())
                })?))
            }
            HeadsStage::Set => {
                let page = result
                    .child::<SyncVersionPage, PullError>()
                    .map_err(unavailable)??;
                Ok(Next::Done(page))
            }
        }
    }
}

impl ListHeadsOperation {
    pub fn new(
        peer: NodeId,
        node: ServingNode,
        auth_token: AuthToken,
        listing: SetListing,
    ) -> Self {
        Self {
            peer,
            node,
            auth_token: Some(auth_token),
            auth: None,
            bucket: listing.bucket.clone(),
            prefix: listing.prefix.clone(),
            listing: Some(listing),
            access: None,
            stage: HeadsStage::Caller,
        }
    }

    fn listing(&mut self) -> Result<SetListing, SyncRefusal> {
        self.listing.take().ok_or(SyncRefusal::Unavailable)
    }
}

/// One page of a distributed bucket's heads in key order, range by range from this member's
/// inventory. A range it does not list ends the page there; a page that starts there is read
/// from a holder of the range for a device, and refused for a forwarded listing.
#[derive(Debug, PartialEq)]
pub struct SetHeadsOperation {
    peer: NodeId,
    node: ServingNode,
    auth: AuthContext,
    access: BucketAccess,
    binding: DistributionBinding,
    listing: SetListing,
    view: Option<DistributionView>,
    fence: LocalFence,
    ranges: Vec<KeyRange>,
    visited: usize,
    marker: Option<String>,
    version_marker: Option<Ulid>,
    heads: Vec<RemoteHead>,
    stage: SetStage,
}

#[derive(Debug, PartialEq)]
enum SetStage {
    View,
    Fence(DistributionView),
    Range,
    Holder,
    Forwarded(NodeId),
}

impl Operation for SetHeadsOperation {
    type Output = SyncVersionPage;
    type Error = PullError;

    fn first(&mut self) -> HeadsTurn {
        Ok(Next::Call(IoCall::child(bound_view(&self.binding))))
    }

    fn next(&mut self, result: IoResult) -> HeadsTurn {
        match std::mem::replace(&mut self.stage, SetStage::Range) {
            SetStage::View => {
                let view = result
                    .child::<DistributionView, GuardError>()
                    .map_err(unavailable)?;
                let view = view.map_err(unavailable)?;
                self.stage = SetStage::Fence(view);
                Ok(Next::Call(IoCall::child(local_fence(self.binding.set_id))))
            }
            SetStage::Fence(view) => {
                let fence = result
                    .child::<LocalFence, GuardError>()
                    .map_err(unavailable)?;
                self.fence = fence.map_err(unavailable)?;
                let start = self.marker.clone().unwrap_or_default();
                let prefix = self.prefix().unwrap_or_default();
                let listed = view.snapshot().listed_ranges(&prefix).into_iter();
                self.ranges = listed
                    .filter(|range| {
                        range
                            .upper
                            .as_deref()
                            .is_none_or(|upper| start.as_str() < upper)
                    })
                    .cloned()
                    .collect();
                self.view = Some(view);
                self.range()
            }
            SetStage::Range => {
                let listed = result.child::<ListVersionsResult, InventoryVersionsError>();
                let listed = listed.map_err(unavailable)?.map_err(unavailable)?;
                let prefix = self.listing.prefix.clone();
                let heads = listed
                    .items
                    .iter()
                    .filter_map(|item| head_of(item, &prefix, &self.access));
                self.heads.extend(heads);
                match next_cursor(listed, &self.access) {
                    Some(next) => self.page(Some(next)),
                    None => self.range(),
                }
            }
            SetStage::Holder => {
                let config = result
                    .child::<RealmConfigDocument, GetConfigError>()
                    .map_err(unavailable)?;
                let config = config
                    .inspect_err(aruna_ops_identity::realm::load_config::config_unavailable)
                    .map_err(unavailable)?;
                self.holder(config)
            }
            SetStage::Forwarded(holder) => match peer_reply(holder, result).map_err(unavailable)? {
                Ok(MetadataTransportMessage::ForwardedVersions { result }) => {
                    Ok(Next::Done(result?))
                }
                _ => Err(SyncRefusal::Unavailable.into()),
            },
        }
    }
}

impl SetHeadsOperation {
    pub fn new(
        (peer, node): (NodeId, ServingNode),
        (auth, access): (AuthContext, BucketAccess),
        binding: DistributionBinding,
        listing: SetListing,
    ) -> Self {
        let (marker, version_marker) = match listing.cursor.clone() {
            Some(cursor) => (Some(cursor.key), cursor.version_id),
            None => (None, None),
        };
        Self {
            peer,
            node,
            auth,
            access,
            binding,
            listing,
            view: None,
            fence: LocalFence::default(),
            ranges: Vec::new(),
            visited: 0,
            marker,
            version_marker,
            heads: Vec::new(),
            stage: SetStage::View,
        }
    }

    fn prefix(&self) -> Option<String> {
        (!self.listing.prefix.is_empty()).then(|| listing_prefix(&self.listing.prefix))
    }

    fn page(&mut self, next: Option<SyncListCursor>) -> HeadsTurn {
        let heads = std::mem::take(&mut self.heads);
        let page = SyncVersionPage::new(heads, next);
        Ok(Next::Done(page.map_err(|error| {
            SyncRefusal::Invalid(error.to_string())
        })?))
    }

    /// Lists the next range here, ends the page, or asks a holder for a first range kept
    /// elsewhere.
    fn range(&mut self) -> HeadsTurn {
        let Some(range) = self.ranges.get(self.visited).cloned() else {
            return self.page(None);
        };
        let snapshot = self
            .view
            .as_ref()
            .ok_or(SyncRefusal::Unavailable)?
            .snapshot();
        let remaining = self.listing.limit.get().saturating_sub(self.heads.len());
        let here = snapshot.lists_locally(self.binding.member_id, &range, &self.fence);
        if remaining == 0 || self.visited == MAX_PAGE_RANGES || (!here && self.visited > 0) {
            // The nil version id starts the next page at the first key of this range.
            let next = SyncListCursor {
                key: range.lower.clone(),
                version_id: Some(Ulid::nil()),
            };
            return self.page(Some(next));
        }
        if !here {
            self.stage = SetStage::Holder;
            return Ok(Next::Call(IoCall::child(GetConfigOperation::new(
                self.auth.realm_id,
            ))));
        }
        self.visited += 1;
        let list = InventoryVersionsOperation::new(InventoryVersionsInput {
            set_id: self.binding.set_id,
            bucket: self.listing.bucket.clone(),
            prefix: self.prefix(),
            delimiter: None,
            key_marker: self.marker.take(),
            version_id_marker: self.version_marker.take(),
            max_keys: remaining,
            lower: range.lower.clone(),
            upper: range.upper.clone(),
        });
        self.stage = SetStage::Range;
        Ok(Next::Call(IoCall::child(list)))
    }

    /// The page a ready holder of the first range answers; only a device's listing is passed
    /// on, once.
    fn holder(&mut self, config: RealmConfigDocument) -> HeadsTurn {
        let range = self
            .ranges
            .get(self.visited)
            .cloned()
            .ok_or(SyncRefusal::Unavailable)?;
        let snapshot = self
            .view
            .as_ref()
            .ok_or(SyncRefusal::Unavailable)?
            .snapshot();
        let device = node_kind(&config, self.peer).is_some_and(|kind| kind.owner().is_some());
        let (local, peer) = (self.node.0, self.peer);
        let holder = (snapshot.list_holder(&range).into_iter())
            .map(|member| member.node_id)
            .find(|node_id| *node_id != local && *node_id != peer);
        let (Some(holder), true) = (holder, device) else {
            return Err(SyncRefusal::Unavailable.into());
        };
        let message = MetadataTransportMessage::ForwardListVersions {
            auth_token: AuthToken::internal(self.auth.clone()),
            bucket: self.listing.bucket.clone(),
            prefix: self.listing.prefix.clone(),
            cursor: self.listing.cursor.clone(),
            limit: self.listing.limit,
        };
        let frame = encode_message(&message).map_err(|_| SyncRefusal::Unavailable)?;
        self.stage = SetStage::Forwarded(holder);
        Ok(Next::Call(peer_call(holder, frame, HOLDER_TIMEOUT)))
    }
}

/// The receipt row of this device version: absent until the version or marker commits.
pub fn receipt_of(request: &SyncPull) -> Result<Key, SyncRefusal> {
    request
        .receipt_key()
        .map(Key::from)
        .map_err(|error| SyncRefusal::Invalid(error.to_string()))
}

/// Logs a refused pull and answers with the refusal.
pub fn refused(peer: NodeId, request: &SyncPull, refusal: SyncRefusal) -> SyncRefusal {
    let bucket = &request.target_bucket;
    warn!(peer = %peer, bucket = %bucket, refusal = refusal_kind(&refusal), "Refused a synced-folder pull");
    refusal
}

/// A failed step whose cause the device need not know.
fn unavailable<E>(_: E) -> SyncRefusal {
    SyncRefusal::Unavailable
}

/// The owner the device forwards for. A User peer is owner-bound, so the binding is checked
/// rather than trusted; a pull carries no binding proof, so the owner's WRITE permission is the
/// authority, exactly as for S3.
fn caller(peer: NodeId, realm_id: RealmId, auth_token: AuthToken) -> IoCall {
    IoCall::child(ForwardedCallerOperation::owner_token(
        peer, realm_id, auth_token,
    ))
}

fn called(result: IoResult) -> Result<AuthContext, SyncRefusal> {
    let caller = result.child::<AuthContext, ForwardAuthError>();
    caller
        .map_err(|_| SyncRefusal::Unavailable)?
        .map_err(forward_refusal)
}

fn forward_refusal(error: ForwardAuthError) -> SyncRefusal {
    match error {
        ForwardAuthError::Unauthorized | ForwardAuthError::Forbidden => SyncRefusal::Unauthorized,
        ForwardAuthError::Unavailable(_) => SyncRefusal::Unavailable,
    }
}

/// The device may only ask for a version it serves itself: a peer must not make this node read
/// another node's object under its own authority.
fn own_source(peer: NodeId, request: &SyncPull) -> Result<(), SyncRefusal> {
    match request.source.node_id == peer {
        true => Ok(()),
        false => Err(SyncRefusal::Invalid(
            "a sync pull must name the requesting device".to_string(),
        )),
    }
}

fn replay_ack(version_id: Ulid) -> SyncPullAck {
    SyncPullAck {
        version_id,
        already_applied: true,
    }
}

/// Reads the target bucket. Only a bucket that is really absent is `NotFound`: the drain parks
/// that permanently, so a storage or decoding failure has to stay retryable instead.
fn read_bucket(result: IoResult, bucket: &str) -> Result<BucketInfo, SyncRefusal> {
    let read = result
        .child::<BucketInfo, GetBucketError>()
        .map_err(|_| SyncRefusal::Unavailable)?;
    read.map_err(|error| {
        debug!(error = %error, bucket = %bucket, "A sync pull could not read its target bucket");
        bucket_refusal(error)
    })
}

/// A pull writes like a client, so a bucket that is read-only for clients refuses it too.
fn guard_refusal(error: BucketGuardError, bucket: &str) -> SyncRefusal {
    match error {
        BucketGuardError::ReadOnly(_) | BucketGuardError::TableBucket(_) => SyncRefusal::Forbidden,
        error => {
            debug!(error = %error, bucket = %bucket, "A sync pull could not check its target bucket");
            SyncRefusal::Unavailable
        }
    }
}

/// Only the coordinator of the key's range writes a distributed bucket; the device takes the
/// pull there, since the pull reads the device's bytes under its own peer identity.
fn route_refusal(route: Result<WriteRoute, GuardError>) -> Result<(), SyncRefusal> {
    match route {
        Ok(WriteRoute::Local { .. }) => Ok(()),
        Ok(WriteRoute::Forward { node_id, .. }) => Err(SyncRefusal::Coordinator(node_id)),
        Err(
            GuardError::RecordMissing(_)
            | GuardError::Unreadable(_)
            | GuardError::Route(
                RouteError::Pending(_) | RouteError::Moving(_) | RouteError::StaleRange(_),
            ),
        ) => Err(SyncRefusal::Unavailable),
        Err(error) => Err(SyncRefusal::Invalid(error.to_string())),
    }
}

/// A bucket that is not there is permanent; everything else is this node's problem and must not
/// park the device's upload.
fn bucket_refusal(error: GetBucketError) -> SyncRefusal {
    match error {
        GetBucketError::NotFound => SyncRefusal::NotFound,
        _ => SyncRefusal::Unavailable,
    }
}

/// The WRITE check of a pull, judged as the put or delete it performs.
fn write_authorization(
    auth: &AuthContext,
    node_id: NodeId,
    bucket: &BucketInfo,
    request: &SyncPull,
) -> AuthorizeOperation {
    let operation = match request.deleted {
        true => "s3.DeleteObject",
        false => "s3.PutObject",
    };
    let (bucket_name, key) = (&request.target_bucket, &request.target_key);
    let path = object_permission_path(auth.realm_id, bucket.group_id, node_id, bucket_name, key);
    authorization(auth, path, Permission::WRITE, operation)
}

/// The READ check of a listing, judged as the version listing an S3 client would make.
fn read_authorization(
    auth: &AuthContext,
    node_id: NodeId,
    group_id: GroupId,
    bucket: &str,
) -> AuthorizeOperation {
    let path = bucket_permission_path(auth.realm_id, group_id, node_id, bucket);
    authorization(auth, path, Permission::READ, "s3.ListObjectVersions")
}

/// The same boundary the equivalent S3 request passes: RBAC first, then the realm and group
/// request policies. A pull is an ordinary write by the owner, so a policy that denies their
/// put or delete denies this too.
fn authorization(
    auth: &AuthContext,
    path: String,
    permission: Permission,
    operation: &'static str,
) -> AuthorizeOperation {
    let extras = PolicyRequestExtras::operation(operation);
    AuthorizeOperation::new(auth.realm_id, auth, &path, &permission, extras)
}

/// Why a device read failed. Bytes that do not answer for the hash the upload named are the
/// request's own fault: retrying re-reads the same mismatch, so the row is parked for the owner
/// instead. Everything else is infrastructure.
fn read_refusal(error: &BaoReadError) -> SyncRefusal {
    match error {
        BaoReadError::Refused(BaoReadRefusal::HashMismatch) => SyncRefusal::Invalid(
            "the device version no longer carries the bytes this pull named".to_string(),
        ),
        _ => SyncRefusal::Unavailable,
    }
}

/// The device version a realm version came from and the device that published it. The local
/// path stays on the device.
fn pull_tags(request: &SyncPull) -> HashMap<String, String> {
    HashMap::from([
        (
            SYNC_VERSION_TAG.to_string(),
            request.source.version.to_string(),
        ),
        (
            ORIGIN_DEVICE_TAG.to_string(),
            request.source.node_id.to_string(),
        ),
    ])
}

/// An upload this node received from the authenticated device that published the version.
fn pull_origin(node_id: NodeId, request: &SyncPull) -> VersionOrigin {
    VersionOrigin::Upload {
        node_id,
        device: Some(request.source.node_id.to_string()),
        client: Some(UploadClient::Device),
    }
}

/// The receipt must still be absent in the write's transaction, which then records it.
fn pull_fence(request: &SyncPull) -> Result<FenceRows, SyncRefusal> {
    let key = receipt_of(request)?;
    let space = SYNC_RECEIPT_KEYSPACE;
    Ok((vec![(space, key.clone(), None)], vec![(space, key)]))
}

/// The listing prefix a bound folder maps to, always ending in a separator so a sibling
/// directory with the same leading characters is not listed too.
fn listing_prefix(prefix: &str) -> String {
    format!("{}/", prefix.trim_end_matches('/'))
}

/// Where the page after `listed` starts: after its last key that the owner may read, because the
/// device judges its own files only up to the last name it got. A page without one goes on as is.
fn next_cursor(listed: ListVersionsResult, access: &BucketAccess) -> Option<SyncListCursor> {
    let marker = listed.is_truncated.then_some(SyncListCursor {
        key: listed.next_key_marker.unwrap_or_default(),
        version_id: listed.next_version_marker,
    })?;
    let readable = |key: &String| access.allows(Some(key), &Permission::READ);
    if readable(&marker.key) {
        return Some(marker);
    }
    let mut keys = listed.items.into_iter().rev().map(|item| match item {
        ListVersionsItem::Version { key, .. } | ListVersionsItem::DeleteMarker { key, .. } => key,
    });
    let after = |key| SyncListCursor {
        key,
        version_id: None,
    };
    Some(keys.find(readable).map_or(marker, after))
}

/// One current head that the owner may read, named relative to the requested prefix. Only the
/// latest version of a key is a head; older versions are not the folder's state.
fn head_of(item: &ListVersionsItem, prefix: &str, access: &BucketAccess) -> Option<RemoteHead> {
    let (key, version_id, deleted, location, metadata, created_at) = match item {
        ListVersionsItem::Version {
            key,
            version_id,
            is_latest: true,
            location,
            source_metadata,
            created_at,
            ..
        } => (
            key,
            version_id,
            false,
            location.as_ref(),
            source_metadata,
            created_at,
        ),
        ListVersionsItem::DeleteMarker {
            key,
            version_id,
            is_latest: true,
            created_at,
        } => (key, version_id, true, None, &None, created_at),
        _ => return None,
    };
    if !access.allows(Some(key), &Permission::READ) {
        return None;
    }
    Some(RemoteHead {
        relative: relative_key(key, prefix)?,
        version_id: *version_id,
        size: location
            .map(|location| location.blob_size)
            .or_else(|| metadata.as_ref().map(|metadata| metadata.content_length))
            .unwrap_or_default(),
        blake3: location
            .and_then(|location| location.get_blake3())
            .and_then(|hash| <[u8; 32]>::try_from(hash).ok()),
        modified_at_ms: created_at
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|since| u64::try_from(since.as_millis()).ok()),
        deleted,
    })
}

fn relative_key(key: &str, prefix: &str) -> Option<String> {
    match prefix.is_empty() {
        true => Some(key.to_string()),
        false => key
            .strip_prefix(&listing_prefix(prefix))
            .map(ToOwned::to_owned),
    }
}

#[cfg(test)]
#[path = "device_pull_tests.rs"]
mod call_tests;

#[cfg(test)]
#[path = "synced_folder_tests.rs"]
mod tests;
