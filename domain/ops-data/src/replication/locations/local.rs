//! Answers which copy of one version this node holds, for local callers and peer requests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::LocationSummaryError;
use crate::distribution::guard::GuardError;
use crate::distribution::routing::read_coordinator;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect, StorageEffect};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::managed_copy::{CopyRequest, read_effect, registration_for, serve_reads};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::replication_protocol::{
    CopyCompliance, LocationCopyStorage, LocationSummary, LocationSummaryRequest,
    VersionReplicationMessage,
};
use aruna_core::request_policy::{
    CompiledPolicySet, PolicyDecision, PolicyRequestExtras, policy_request_with,
};
use aruna_core::rows::read_row;
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::node_subject::NodeSubjectRecord;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion, BucketInfo,
    CurrentVersionPointer, ManagedCopyKey, VersionKey, bucket_permission_path,
    object_permission_path,
};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::synced_folder::ORIGIN_DEVICE_TAG;
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::check_permissions::CheckPermissionsConfig;
use aruna_ops_identity::realm::peer_trust::ensure_realm_peer;
use std::time::SystemTime;
use ulid::Ulid;

type Turn = Result<Next<LocalSummary>, LocationSummaryError>;

/// A local answer, plus the content hash that never goes on the wire and the
/// bucket record the answer was authorized against. The hash is what lets the
/// caller ask the durable holder index which other nodes store these bytes.
#[derive(Clone, Debug, PartialEq)]
pub struct LocalSummary {
    pub summary: LocationSummary,
    pub blake3: Option<[u8; 32]>,
    pub bucket: Option<BucketInfo>,
    /// The resolved version is a delete marker. Relationship and queue policy
    /// may decline to replicate one, so no copy is coming for it.
    pub delete_marker: bool,
}

/// Answers "which copy does THIS node hold" for one version, locally or on a peer's stream; the
/// peer path also proves realm membership. The READ check and the answer's rows are read by a
/// child of this type in one read snapshot.
#[derive(Debug, PartialEq)]
pub struct LocationSummaryOperation {
    request: LocationSummaryRequest,
    peer: Option<NodeId>,
    local_node: Option<NodeId>,
    stream_id: Option<Ulid>,
    snapshot: bool,
    bucket: Option<BucketInfo>,
    /// Identity of the bucket record the READ check was evaluated against.
    authorized: Option<(Ulid, SystemTime, UserId)>,
    permission_path: Option<String>,
    policy_allowed: bool,
    policy_current: bool,
    state: SummaryState,
    version_id: Option<Ulid>,
    blake3: Option<[u8; 32]>,
    delete_marker: bool,
    summary: LocationSummary,
    /// Refs of the resolved version, compared against its registration before
    /// the summary may claim the copy is held.
    version_refs: Vec<PlacementPolicyRef>,
    pending_copy: Option<(ManagedCopyKey, BackendLocation)>,
    /// The answer sent on the stream, returned once the stream is closed.
    answer: Option<LocalSummary>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SummaryState {
    Init,
    ReadRealm,
    ReadBucket,
    ReadCoordinator,
    Snapshot,
    ReadPolicy,
    ReadHead,
    ReadVersion,
    ReadLocation,
    ReadCopyOrigin,
    CheckManagedCopy,
    ReadBackend,
    SendSummary,
    SendDenial,
    Close,
}

impl Operation for LocationSummaryOperation {
    type Output = LocalSummary;
    type Error = LocationSummaryError;

    fn first(&mut self) -> Turn {
        if self.snapshot {
            return self.read_policy();
        }
        let user_id = self.request.auth_context.user_id;
        if self.request.auth_context.realm_id != self.request.realm_id
            || (user_id.is_nil() && user_id.realm_id != self.request.realm_id)
        {
            return self.deny();
        }
        match self.peer {
            Some(_) => self.read_realm(),
            None => self.read_bucket(),
        }
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.state {
            SummaryState::Init => self.first(),
            SummaryState::ReadRealm => self.accept_realm(result.value()?),
            SummaryState::ReadBucket => self.accept_bucket(result.value()?),
            // Another member may take an older version for the current one, so it tells none. An
            // answer without a group is no refusal: the part is moving, or did already.
            SummaryState::ReadCoordinator => {
                match result.child::<Option<(Ulid, NodeId)>, GuardError>()? {
                    Ok(None) => self.open_snapshot(),
                    _ => self.refuse(VersionReplicationMessage::LocationSummaryResponse(
                        LocationSummary::absent(),
                    )),
                }
            }
            SummaryState::Snapshot => {
                self.accept_snapshot(result.child::<LocalSummary, LocationSummaryError>()?)
            }
            SummaryState::ReadPolicy => self.accept_policy(result.values()?),
            SummaryState::ReadHead => self.accept_head(result.value()?),
            SummaryState::ReadVersion => self.accept_version(result.value()?),
            SummaryState::ReadLocation => self.accept_location(result.value()?),
            SummaryState::ReadCopyOrigin => self.accept_copy_origin(result.value()?),
            SummaryState::CheckManagedCopy => self.accept_managed_copy(result.values()?),
            SummaryState::ReadBackend => self.accept_backend(result.value()?),
            SummaryState::SendSummary | SummaryState::SendDenial => {
                self.accept_sent(result.event()?)
            }
            SummaryState::Close => self.accept_closed(result.event()?),
        }
    }

    fn transaction(&self) -> TransactionMode {
        match self.snapshot {
            true => TransactionMode::ReadSnapshot,
            false => TransactionMode::None,
        }
    }

    /// A failed run closes the stream it still holds.
    fn abort(&mut self) -> Vec<IoCall> {
        let close = |stream_id| Effect::blob(BlobEffect::CloseConnection { stream_id }).into();
        self.stream_id.take().map(close).into_iter().collect()
    }
}

impl LocationSummaryOperation {
    /// Local read. The operation reads the bucket and checks READ itself, so
    /// the answer and its authorization come from the same bucket record.
    pub fn new_local(local_node: NodeId, request: LocationSummaryRequest) -> Self {
        Self::build(request, None, Some(local_node), None)
    }

    pub fn new_incoming(
        peer: NodeId,
        local_node: NodeId,
        stream_id: Ulid,
        request: LocationSummaryRequest,
    ) -> Self {
        Self::build(request, Some(peer), Some(local_node), Some(stream_id))
    }

    fn build(
        request: LocationSummaryRequest,
        peer: Option<NodeId>,
        local_node: Option<NodeId>,
        stream_id: Option<Ulid>,
    ) -> Self {
        let version_id = request.version_id;
        Self {
            request,
            peer,
            local_node,
            stream_id,
            snapshot: false,
            bucket: None,
            authorized: None,
            permission_path: None,
            policy_allowed: false,
            policy_current: false,
            state: SummaryState::Init,
            version_id,
            blake3: None,
            delete_marker: false,
            summary: LocationSummary::absent(),
            version_refs: Vec::new(),
            pending_copy: None,
            answer: None,
        }
    }

    pub fn with_policy(mut self, allowed: bool) -> Self {
        self.policy_allowed = allowed;
        self
    }

    fn state_name(&self) -> &'static str {
        match self.state {
            SummaryState::Init => "init",
            SummaryState::ReadRealm => "read_realm",
            SummaryState::ReadBucket => "read_bucket",
            SummaryState::ReadCoordinator => "read_coordinator",
            SummaryState::Snapshot => "snapshot",
            SummaryState::ReadPolicy => "read_policy",
            SummaryState::ReadHead => "read_head",
            SummaryState::ReadVersion => "read_version",
            SummaryState::ReadLocation => "read_location",
            SummaryState::ReadCopyOrigin => "read_copy_origin",
            SummaryState::CheckManagedCopy => "check_managed_copy",
            SummaryState::ReadBackend => "read_backend",
            SummaryState::SendSummary => "send_summary",
            SummaryState::SendDenial => "send_denial",
            SummaryState::Close => "close",
        }
    }

    fn unexpected(&self, event: Event) -> Turn {
        Err(LocationSummaryError::Unexpected {
            state: self.state_name(),
            event: event.label().to_string(),
        })
    }

    fn call(&mut self, state: SummaryState, call: IoCall) -> Turn {
        self.state = state;
        Ok(Next::Call(call))
    }

    fn read(&mut self, state: SummaryState, space: &'static str, key: Vec<u8>) -> Turn {
        self.call(state, read_row(space, key))
    }

    fn read_realm(&mut self) -> Turn {
        let key = self.request.realm_id.as_bytes().to_vec();
        self.read(SummaryState::ReadRealm, REALM_CONFIG_KEYSPACE, key)
    }

    fn read_bucket(&mut self) -> Turn {
        let key = self.request.bucket.as_bytes().to_vec();
        self.read(SummaryState::ReadBucket, S3_BUCKET_KEYSPACE, key)
    }

    fn snapshot_child(&self) -> Self {
        Self {
            snapshot: true,
            bucket: self.bucket.clone(),
            authorized: self.authorized,
            permission_path: self.permission_path.clone(),
            policy_allowed: self.policy_allowed,
            ..Self::build(self.request.clone(), self.peer, self.local_node, None)
        }
    }

    fn read_policy(&mut self) -> Turn {
        let Some(bucket) = self.bucket.as_ref() else {
            return Err(LocationSummaryError::BucketNotFound);
        };
        let mut reads = vec![
            (
                S3_BUCKET_KEYSPACE,
                self.request.bucket.as_bytes().to_vec().into(),
            ),
            (
                REALM_CONFIG_KEYSPACE,
                self.request.realm_id.as_bytes().to_vec().into(),
            ),
            (AUTH_KEYSPACE, bucket.group_id.to_bytes().into()),
        ];
        // The caller's roles are read in this snapshot, after the three policy rows.
        let roles = self.read_check().map(|check| check.reads());
        let Some(Ok(roles)) = roles else {
            return Err(LocationSummaryError::Denied);
        };
        reads.extend(roles);
        self.call(SummaryState::ReadPolicy, IoCall::Read(reads))
    }

    fn read_check(&self) -> Option<CheckPermissionsConfig> {
        Some(CheckPermissionsConfig {
            auth_context: self.request.auth_context.clone(),
            path: self.permission_path.clone()?,
            required_permission: Permission::READ,
        })
    }

    fn read_head(&mut self) -> Turn {
        let key = BlobHeadKey::new(&self.request.bucket, &self.request.key).to_bytes()?;
        self.read(SummaryState::ReadHead, BLOB_HEAD_KEYSPACE, key)
    }

    fn read_version(&mut self) -> Turn {
        let Some(version_id) = self.version_id else {
            return self.finish_snapshot();
        };
        let key = VersionKey::new(&self.request.bucket, &self.request.key, version_id);
        let key = key.to_bytes()?;
        self.read(SummaryState::ReadVersion, BLOB_VERSIONS_KEYSPACE, key)
    }

    fn read_location(&mut self, key: BlobLocationKey) -> Turn {
        let key = key.to_bytes();
        self.read(SummaryState::ReadLocation, BLOB_LOCATIONS_KEYSPACE, key)
    }

    fn read_backend(&mut self, backend_id: Ulid) -> Turn {
        let key = backend_id.to_bytes().to_vec();
        self.read(SummaryState::ReadBackend, STORAGE_BACKEND_KEYSPACE, key)
    }

    /// The snapshot's outcome; the runner closes the snapshot with it.
    fn finish_snapshot(&mut self) -> Turn {
        self.summary.version_id = self.version_id;
        self.summary.group_id = self.bucket.as_ref().map(|bucket| bucket.group_id);
        Ok(Next::Done(LocalSummary {
            summary: self.summary.clone(),
            blake3: self.blake3,
            bucket: self.bucket.clone(),
            delete_marker: self.delete_marker,
        }))
    }

    fn send(&mut self, state: SummaryState, stream_id: Ulid, payload: Vec<u8>) -> Turn {
        let send = BlobEffect::SendMessage { stream_id, payload };
        self.call(state, Effect::blob(send).into())
    }

    fn close(&mut self, stream_id: Ulid) -> Turn {
        let close = BlobEffect::CloseConnection { stream_id };
        self.call(SummaryState::Close, Effect::blob(close).into())
    }

    fn accept_snapshot(&mut self, outcome: Result<LocalSummary, LocationSummaryError>) -> Turn {
        let local = match outcome {
            Ok(local) => local,
            Err(LocationSummaryError::Denied) => return self.deny(),
            Err(error) => return Err(error),
        };
        let Some(stream_id) = self.stream_id else {
            return Ok(Next::Done(local));
        };
        let mut summary = local.summary.clone();
        if self.version_id.is_none() && local.delete_marker {
            summary.version_id = None;
        }
        let payload = VersionReplicationMessage::LocationSummaryResponse(summary).to_bytes()?;
        self.answer = Some(local);
        self.send(SummaryState::SendSummary, stream_id, payload)
    }

    /// A refusal is answered rather than dropped: a caller must be able to tell
    /// a node that will not answer from one that cannot.
    fn deny(&mut self) -> Turn {
        self.refuse(VersionReplicationMessage::LocationSummaryDenied)
    }

    fn refuse(&mut self, answer: VersionReplicationMessage) -> Turn {
        let Some(stream_id) = self.stream_id else {
            return Err(LocationSummaryError::Denied);
        };
        self.send(SummaryState::SendDenial, stream_id, answer.to_bytes()?)
    }

    fn accept_sent(&mut self, event: Event) -> Turn {
        match event.into_blob() {
            Ok(BlobEvent::MessageSent { stream_id }) => self.close(stream_id),
            Ok(blob) => self.unexpected(Event::blob(blob)),
            Err(event) => self.unexpected(event),
        }
    }

    fn accept_closed(&mut self, event: Event) -> Turn {
        let stream_id = match event.into_blob() {
            Ok(BlobEvent::ConnectionClosed { stream_id }) => stream_id,
            Ok(blob) => return self.unexpected(Event::blob(blob)),
            Err(event) => return self.unexpected(event),
        };
        if Some(stream_id) != self.stream_id {
            return self.unexpected(Event::blob(BlobEvent::ConnectionClosed { stream_id }));
        }
        self.stream_id = None;
        match self.answer.take() {
            Some(local) => Ok(Next::Done(local)),
            None => Err(LocationSummaryError::Denied),
        }
    }

    fn accept_realm(&mut self, value: Option<Value>) -> Turn {
        let (Some(value), Some(peer)) = (value, self.peer) else {
            return Err(LocationSummaryError::PeerDenied);
        };
        let document = RealmConfigDocument::from_bytes(&value)?;
        if ensure_realm_peer(&document, peer, self.request.realm_id, true).is_err() {
            return Err(LocationSummaryError::PeerDenied);
        }
        self.read_bucket()
    }

    fn accept_bucket(&mut self, value: Option<Value>) -> Turn {
        let Some(value) = value else {
            return Err(LocationSummaryError::BucketNotFound);
        };
        let bucket = BucketInfo::from_bytes(&value)?;
        let Some(local_node) = self.local_node else {
            return Err(LocationSummaryError::PeerDenied);
        };
        let group_id = bucket.group_id;
        self.authorized = Some(bucket.identity());
        self.bucket = Some(bucket);
        let path = if self.request.key.is_empty() {
            bucket_permission_path(
                self.request.realm_id,
                group_id,
                local_node,
                &self.request.bucket,
            )
        } else {
            object_permission_path(
                self.request.realm_id,
                group_id,
                local_node,
                &self.request.bucket,
                &self.request.key,
            )
        };
        self.permission_path = Some(path);
        // Only a peer asks here for the version that is current everywhere.
        let current = self.peer.is_some() && self.version_id.is_none();
        let binding = self.bucket.as_ref().and_then(|it| it.distribution.as_ref());
        if let Some(binding) = binding.filter(|_| current) {
            let ask = IoCall::child(read_coordinator(binding, &self.request.key));
            return self.call(SummaryState::ReadCoordinator, ask);
        }
        self.open_snapshot()
    }

    fn open_snapshot(&mut self) -> Turn {
        let child = IoCall::child(self.snapshot_child());
        self.call(SummaryState::Snapshot, child)
    }

    fn accept_policy(&mut self, values: Vec<Option<Value>>) -> Turn {
        let denied = || Err(LocationSummaryError::Denied);
        let Some(Some(bucket_value)) = values.first() else {
            return denied();
        };
        let current = BucketInfo::from_bytes(bucket_value)?;
        if Some(current.identity()) != self.authorized {
            return denied();
        }
        let Some(Some(realm_value)) = values.get(1) else {
            return denied();
        };
        let realm = RealmConfigDocument::from_bytes(realm_value)?;
        if realm.realm_id != self.request.realm_id {
            return denied();
        }
        if let Some(peer) = self.peer
            && ensure_realm_peer(&realm, peer, self.request.realm_id, true).is_err()
        {
            return denied();
        }
        let Some(Some(group_value)) = values.get(2) else {
            return denied();
        };
        let group = GroupAuthorizationDocument::from_bytes(group_value)?;
        if group.group_id != current.group_id {
            return denied();
        }
        let Some(path) = self.permission_path.as_deref() else {
            return denied();
        };
        let request = policy_request_with(
            path,
            &Permission::READ,
            Some(&self.request.auth_context),
            PolicyRequestExtras::operation("s3.GetObject"),
        );
        let Ok(realm_set) = CompiledPolicySet::compile(&realm.request_policies) else {
            return denied();
        };
        let Ok(group_set) = CompiledPolicySet::compile(&group.policies) else {
            return denied();
        };
        self.policy_current = self.policy_allowed
            && matches!(realm_set.evaluate(&request), PolicyDecision::Allowed)
            && matches!(group_set.evaluate(&request), PolicyDecision::Allowed);
        let roles = values.iter().skip(3).cloned().collect();
        let allowed = self.read_check().map(|check| check.allowed(roles));
        match allowed {
            Some(Ok(true)) if self.policy_current => self.resolve_version(),
            _ => denied(),
        }
    }

    fn resolve_version(&mut self) -> Turn {
        match self.version_id {
            Some(_) => self.read_version(),
            None => self.read_head(),
        }
    }

    fn accept_head(&mut self, value: Option<Value>) -> Turn {
        let Some(value) = value else {
            return self.finish_snapshot();
        };
        let pointer = CurrentVersionPointer::from_bytes(&value)?;
        self.version_id = Some(pointer.version_id);
        self.read_version()
    }

    fn accept_version(&mut self, value: Option<Value>) -> Turn {
        // An unknown version is the caller's "not found": no copy, no id.
        let Some(value) = value else {
            self.version_id = None;
            return self.finish_snapshot();
        };
        let version = BlobVersion::from_bytes(&value)?;
        self.delete_marker = version.is_deleted();
        self.version_refs = version.placement_policies.clone();
        self.summary.origin_device = version.metadata.get(ORIGIN_DEVICE_TAG).cloned();
        match version.location_key() {
            Some(key) => {
                self.blake3 = Some(key.blake3_hash);
                self.summary.materialized = true;
                self.read_location(key)
            }
            None => self.finish_snapshot(),
        }
    }

    fn accept_location(&mut self, value: Option<Value>) -> Turn {
        let Some(value) = value else {
            return self.finish_snapshot();
        };
        let location = BackendLocation::from_bytes(&value)?;
        self.summary.blob_size = Some(location.blob_size);
        self.summary.hashes = location.hashes.clone().into_iter().collect();
        let Some(version_id) = self.version_id else {
            return self.finish_snapshot();
        };
        let key = ManagedCopyKey::new(
            VersionKey::new(
                self.request.bucket.clone(),
                self.request.key.clone(),
                version_id,
            ),
            location.backend.clone(),
        );
        // An ungoverned copy is advertised from its location record alone, as
        // before; its registration is read only to learn where it came from.
        let (effect, state) = match self.version_refs.is_empty() {
            true => (read_effect(&key, None)?, SummaryState::ReadCopyOrigin),
            false => (serve_reads(&key, None)?, SummaryState::CheckManagedCopy),
        };
        let reads = match effect {
            Effect::Storage(StorageEffect::Read { key_space, key, .. }) => vec![(key_space, key)],
            Effect::Storage(StorageEffect::BatchRead { reads, .. }) => reads,
            _ => {
                return Err(LocationSummaryError::Unexpected {
                    state: self.state_name(),
                    event: "a copy read of another form".to_string(),
                });
            }
        };
        self.pending_copy = Some((key, location));
        self.call(state, IoCall::Read(reads))
    }

    /// The registration matching exactly this copy, whatever its state.
    fn copy_request<'a>(&'a self, key: &'a ManagedCopyKey) -> CopyRequest<'a> {
        CopyRequest {
            key,
            node_id: self.local_node,
            blake3: self.blake3,
            refs: &self.version_refs,
            subject_generation: None,
        }
    }

    fn accept_copy_origin(&mut self, value: Option<Value>) -> Turn {
        let Some((key, location)) = self.pending_copy.take() else {
            return self.finish_snapshot();
        };
        if let Ok(record) = registration_for(value.as_deref(), &self.copy_request(&key)) {
            self.summary.origin = record.origin;
        }
        // No rule governs this version, so no rule can refuse the copy either.
        self.summary.compliance = CopyCompliance::Allowed;
        self.describe(location)
    }

    /// A governed copy the node is not serving is listed with its verdict rather
    /// than hidden: the caller already holds READ, and no rule is disclosed.
    fn accept_managed_copy(&mut self, values: Vec<Option<Value>>) -> Turn {
        let Some((key, location)) = self.pending_copy.take() else {
            return self.finish_snapshot();
        };
        let Ok([copy, subject]) = <[Option<Value>; 2]>::try_from(values) else {
            return self.finish_snapshot();
        };
        let Ok(record) = registration_for(copy.as_deref(), &self.copy_request(&key)) else {
            return self.finish_snapshot();
        };
        self.summary.origin = record.origin;
        // A subject row that is missing or unreadable leaves the copy held but
        // unserveable, which is a quarantine verdict rather than an omission.
        let subject = subject.and_then(|value| NodeSubjectRecord::from_bytes(&value).ok());
        self.summary.compliance = match subject {
            Some(subject)
                if record.state.is_serveable()
                    && record.subject_generation == subject.subject.generation
                    && !subject.serving_blocked =>
            {
                CopyCompliance::Allowed
            }
            _ => CopyCompliance::Quarantined,
        };
        self.describe(location)
    }

    fn describe(&mut self, location: BackendLocation) -> Turn {
        self.summary.held = true;
        match location.backend {
            BackendRef::Node(_) => {
                self.summary.storage = Some(LocationCopyStorage::NodeManaged {
                    storage_class: location.storage_class,
                });
                self.finish_snapshot()
            }
            BackendRef::Group(backend_id) => {
                self.summary.storage = Some(LocationCopyStorage::GroupBackend {
                    backend_id,
                    name: None,
                });
                self.read_backend(backend_id)
            }
        }
    }

    fn accept_backend(&mut self, value: Option<Value>) -> Turn {
        if let Some(value) = value
            && let Ok(record) = GroupStorage::from_bytes(&value)
            && let Some(LocationCopyStorage::GroupBackend { name, .. }) =
                self.summary.storage.as_mut()
        {
            *name = Some(record.name);
        }
        self.finish_snapshot()
    }
}

#[cfg(test)]
#[path = "local_tests.rs"]
mod pure_tests;
