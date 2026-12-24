//! Picks the versions of one replication scope, an object or a bucket prefix, and runs one
//! version replication for each of them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::authorization::SourceAuthorization;
use super::left_versions::{LeftVersion, MovePlaceOperation};
use super::sync::{SyncTransferContext, map_sync_key, target_key};
use super::{ITER_PAGE_SIZE, ReplicateObjectError, ReplicateObjectOperation};
use crate::replication::error::ReplicationError;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, NODE_STATE_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::replication_protocol::VersionReplicationRequest;
use aruna_core::rows::read_row;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::blob::{BlobHeadKey, BlobVersion, BucketInfo, VersionKey};
use aruna_core::structs::storage::distribution::delivery::Publication;
use aruna_core::structs::storage::encryption::BucketKeyRef;
use aruna_core::structs::storage::replication::{
    ArunaArn, ReplicationFailure, ReplicationItemError, ReplicationSuboperationResult,
};
use aruna_core::structs::storage::replication_queue::{
    BlobJobRecord, ReferenceAdvance, ReplicateScopeInput, ReplicateScopeTarget, ReplicationMode,
    SyncOrigin, blob_job_entry,
};
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::sync_relationship::{ReferenceHandling, SyncMode, SyncRelationship};
use aruna_core::types::{GroupId, Key, Value};
use aruna_ops_identity::placement::policy::gate::GateContext;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;
use tracing::debug;
use ulid::Ulid;

/// Versions one run examines before it saves its place and ends; a later run goes on.
pub(super) const MAX_SCOPE_VERSIONS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplicateScopeResult {
    pub replicated: u64,
    pub replicated_bytes: u64,
    pub skipped: u64,
    /// Linked files that this run and the earlier ones of its job left out unverified.
    pub unverified: u64,
    pub failed: u64,
    /// Human-readable reason of the last failed item, for the external boundary.
    pub last_error: Option<String>,
    /// Stable category of the last failed item, for retry/terminal policy.
    pub failure: Option<ReplicationFailure>,
    /// Source keys locked here that items wait for; they run again after an unlock.
    pub awaiting: Vec<BucketKeyRef>,
    /// The run stopped at its version budget after saving where the next run goes on. Versions
    /// that failed or wait before that place go on as jobs of their own.
    pub resumes: bool,
}

/// A queued scope job and the `NODE_STATE_KEYSPACE` row where its run saves its place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeResume {
    pub row: Key,
    pub job: BlobJobRecord,
}

#[derive(Debug, Error, PartialEq)]
pub enum ReplicateScopeError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    ReplicationError(#[from] ReplicationError),
    #[error(transparent)]
    ReplicateObjectError(#[from] ReplicateObjectError),
    #[error("Source bucket not found")]
    BucketNotFound,
    #[error("Source version not found")]
    VersionNotFound,
    #[error("replication scope exceeds {limit} versions")]
    ScopeLimit { limit: usize },
    #[error("operation did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state}: expected {expected}, got {received}")]
    InvalidStateEvent {
        state: &'static str,
        expected: &'static str,
        received: &'static str,
    },
}

impl ReplicateScopeError {
    /// The stable failure category of a scope-level error. Only a peer
    /// rejection carries one through; every other scope error is retryable.
    pub fn failure(&self) -> ReplicationFailure {
        match self {
            Self::ReplicateObjectError(error) => error.failure_category(),
            Self::ReplicationError(ReplicationError::ReplicationRejected(reason)) => {
                ReplicationItemError::from_peer_reason(reason).failure
            }
            Self::VersionNotFound => ReplicationFailure::SourceVersionMissing,
            _ => ReplicationFailure::Other,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum ReplicateScopeState {
    Init,
    ReadBucket,
    ResolveObjectTarget,
    ReadSingleVersion,
    IterateVersions,
    RunVersionReplication,
    ReadResume,
    SaveResume,
    MovePlace,
}

type ScopeTurn = Result<Next<ReplicateScopeResult>, ReplicateScopeError>;

#[derive(Debug, PartialEq)]
pub struct ReplicateScopeOperation {
    input: ReplicateScopeInput,
    pub(super) state: ReplicateScopeState,
    exact_object_exists: bool,
    iteration_prefix: Option<String>,
    next_start_after: Option<Key>,
    pub(super) source_group_id: Option<GroupId>,
    pub(super) sync: Option<SyncTransferContext>,
    pub(super) pending_versions: Vec<VersionReplicationRequest>,
    pub(super) pending_keys: BTreeSet<(String, String, Ulid)>,
    pub(super) examined_versions: usize,
    source_authorization: Option<SourceAuthorization>,
    writer_auth_context: Option<AuthContext>,
    pub(super) reference_advance: Option<ReferenceAdvance>,
    routing: NodeRouting,
    /// Destination details of this node, passed to every version sub-operation
    /// that may materialize reference bytes here.
    gate_context: Option<GateContext>,
    pub(super) result: ReplicateScopeResult,
    /// A holder's permitted plaintext request, checked by the caller before each run.
    plaintext: bool,
    resume: Option<ScopeResume>,
    now_ms: u64,
    ids: IdMint,
    /// The version whose replication runs.
    running: Option<(String, Ulid)>,
    /// The versions this run could not copy, for jobs of their own.
    pub(super) left: Vec<LeftVersion>,
    /// The latest item that needed the target could not connect to it.
    unreachable: bool,
    /// Items the target or the source refused, such as for a full quota.
    refused: usize,
}

impl From<IoError> for ReplicateScopeError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

impl Operation for ReplicateScopeOperation {
    type Output = ReplicateScopeResult;
    type Error = ReplicateScopeError;

    /// The place belongs to the job that runs, which it names.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> ScopeTurn {
        self.read_bucket()
    }

    fn next(&mut self, result: IoResult) -> ScopeTurn {
        match self.state {
            ReplicateScopeState::Init => self.read_bucket(),
            ReplicateScopeState::ReadBucket => self.accept_bucket(result.value()?),
            ReplicateScopeState::ResolveObjectTarget => self.accept_object(result.value()?),
            ReplicateScopeState::ReadSingleVersion => self.accept_single(result.value()?),
            ReplicateScopeState::IterateVersions => self.accept_page(result.page()?),
            ReplicateScopeState::RunVersionReplication => {
                let item = result.child::<ReplicationSuboperationResult, ReplicateObjectError>()?;
                match &item {
                    Err(ReplicateObjectError::Blob(BlobError::ConnectionFailed(_))) => {
                        self.unreachable = true;
                    }
                    Err(ReplicateObjectError::ReplicationError(
                        ReplicationError::ReplicationRejected(_),
                    )) => self.refused += 1,
                    Err(_) | Ok(ReplicationSuboperationResult::AwaitingKey(_)) => {}
                    Ok(_) => self.unreachable = false,
                }
                self.accept_item(item.map_err(|error| ReplicationItemError {
                    failure: error.failure_category(),
                    message: error.to_string(),
                }))
            }
            ReplicateScopeState::ReadResume => self.accept_resume(result.value()?),
            ReplicateScopeState::SaveResume => {
                result.done()?;
                Ok(Next::Done(self.result.clone()))
            }
            ReplicateScopeState::MovePlace => {
                let moved = result.child::<(), IoError>()?;
                let waits = self.result.failed == 0 && !self.result.awaiting.is_empty();
                // Behind another request, a copy that only waits for keys parks until they unlock.
                match moved {
                    Err(IoError::Unfinished) if waits => self.result.resumes = false,
                    moved => moved?,
                }
                Ok(Next::Done(self.result.clone()))
            }
        }
    }
}

impl ReplicateScopeOperation {
    fn accept_bucket(&mut self, value: Option<Value>) -> ScopeTurn {
        let Some(value) = value else {
            return self.fail(ReplicateScopeError::BucketNotFound);
        };
        let bucket_info = match BucketInfo::from_bytes(value.as_ref()) {
            Ok(bucket_info) => bucket_info,
            Err(err) => return self.fail(err.into()),
        };
        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            group_id = %bucket_info.group_id,
            mode = ?self.input.mode,
            "Loaded source bucket for replication"
        );
        self.source_group_id = Some(bucket_info.group_id);
        self.resolve_target()
    }

    fn accept_object(&mut self, value: Option<Value>) -> ScopeTurn {
        let ReplicateScopeTarget::Object { key } = &self.input.target else {
            return self.fail(ReplicateScopeError::NotFinished);
        };
        let key = key.clone();
        debug!(
            bucket = %self.input.bucket,
            key = %key,
            target_node = %self.input.target_node_id,
            current_version_exists = value.is_some(),
            "Resolved exact object replication target"
        );
        self.start_iteration(Some(key), true)
    }

    fn accept_single(&mut self, value: Option<Value>) -> ScopeTurn {
        let ReplicateScopeTarget::Version { key, version_id } = &self.input.target else {
            return self.fail(ReplicateScopeError::NotFinished);
        };
        let version_key = VersionKey::new(&self.input.bucket, key, *version_id);
        // A missing version that was requested on demand is not delivered.
        let standalone = self.input.mode == ReplicationMode::OnDemand && self.sync.is_none();
        if value.is_none() && standalone {
            return self.fail(ReplicateScopeError::VersionNotFound);
        }
        if let Some(value) = value {
            let version = match BlobVersion::from_bytes(value.as_ref()) {
                Ok(version) => version,
                Err(err) => return self.fail(err.into()),
            };
            debug!(
                bucket = %version_key.bucket,
                key = %version_key.key,
                version_id = %version_key.version_id,
                target_node = %self.input.target_node_id,
                is_materialized = version.is_materialized(),
                is_deleted = version.is_deleted(),
                has_source_binding = version.source_binding().is_some(),
                "Loaded single version for replication"
            );
            if self.should_enqueue_version(version.is_deleted()) {
                if let Err(error) = self.enqueue_version_request(version_key) {
                    return self.fail(error);
                }
            } else {
                debug!(
                    bucket = %version_key.bucket,
                    key = %version_key.key,
                    version_id = %version_key.version_id,
                    target_node = %self.input.target_node_id,
                    "Filtered single version from replication"
                );
            }
        }
        self.run_next_replication()
    }

    fn accept_page(&mut self, (values, next): (Vec<(Key, Value)>, Option<Key>)) -> ScopeTurn {
        let page_len = values.len();
        self.examined_versions = self.examined_versions.saturating_add(page_len);
        let pending_before = self.pending_versions.len();

        for (key, value) in values {
            let Ok(version_key) = VersionKey::from_bytes(key.as_ref()) else {
                continue;
            };
            let Ok(version) = BlobVersion::from_bytes(value.as_ref()) else {
                continue;
            };
            if version_key.bucket != self.input.bucket {
                continue;
            }

            if let Some(prefix) = self.iteration_prefix.as_ref() {
                let matches = if self.exact_object_exists {
                    version_key.key == *prefix
                } else {
                    version_key.key.starts_with(prefix)
                };
                if !matches {
                    continue;
                }
            }

            if !self.should_enqueue_version(version.is_deleted()) {
                continue;
            }

            if let Err(error) = self.enqueue_version_request(version_key) {
                return self.fail(error);
            }
        }

        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            page_len,
            enqueued_in_page = self.pending_versions.len().saturating_sub(pending_before),
            next_page = next.is_some(),
            "Processed replication iteration page"
        );

        // The page's versions run before the next page is read.
        self.next_start_after = next;
        self.run_next_replication()
    }

    /// Goes on after the place this job saved; another job's place is ignored.
    fn accept_resume(&mut self, value: Option<Value>) -> ScopeTurn {
        let job_id = self.resume.as_ref().map(|resume| resume.job.job_id);
        let saved = value.and_then(|value| postcard::from_bytes::<SavedPlace>(value.as_ref()).ok());
        if let Some(saved) = saved.filter(|saved| Some(saved.job_id) == job_id) {
            self.next_start_after = Some(saved.after.into());
            self.result.unverified = saved.unverified;
        }
        self.state = ReplicateScopeState::IterateVersions;
        self.request_iteration_page()
    }

    pub(super) fn accept_item(
        &mut self,
        result: Result<ReplicationSuboperationResult, ReplicationItemError>,
    ) -> ScopeTurn {
        let running = self.running.take();
        match &result {
            Ok(ReplicationSuboperationResult::Replicated) => self.result.replicated += 1,
            Ok(ReplicationSuboperationResult::Skipped) => self.result.skipped += 1,
            Ok(ReplicationSuboperationResult::Unverified) => {
                self.result.skipped += 1;
                self.result.unverified += 1;
            }
            Ok(ReplicationSuboperationResult::AwaitingKey(key)) => {
                if !self.result.awaiting.contains(key) {
                    self.result.awaiting.push(*key);
                }
                self.leave(running, None);
            }
            Ok(ReplicationSuboperationResult::ReplicatedBytes(bytes)) => {
                self.result.replicated = self.result.replicated.saturating_add(1);
                self.result.replicated_bytes = self.result.replicated_bytes.saturating_add(*bytes);
            }
            Err(error) => {
                self.result.failed += 1;
                // A retryable failure keeps the job queued over a missing source version.
                let missing = error.failure == ReplicationFailure::SourceVersionMissing;
                if !(missing && self.result.failure == Some(ReplicationFailure::Other)) {
                    self.result.failure = Some(error.failure);
                    self.result.last_error = Some(error.message.clone());
                }
                self.leave(running, Some(error.clone()));
            }
        }

        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            result = ?result,
            replicated = self.result.replicated,
            replicated_bytes = self.result.replicated_bytes,
            skipped = self.result.skipped,
            failed = self.result.failed,
            "Completed version replication suboperation"
        );

        self.run_next_replication()
    }
}

impl ReplicateScopeOperation {
    pub fn new(input: ReplicateScopeInput) -> Self {
        Self {
            input,
            state: ReplicateScopeState::Init,
            exact_object_exists: false,
            iteration_prefix: None,
            next_start_after: None,
            source_group_id: None,
            sync: None,
            pending_versions: Vec::new(),
            pending_keys: BTreeSet::new(),
            examined_versions: 0,
            source_authorization: None,
            writer_auth_context: None,
            reference_advance: None,
            routing: NodeRouting::default(),
            gate_context: None,
            result: ReplicateScopeResult {
                replicated: 0,
                replicated_bytes: 0,
                skipped: 0,
                unverified: 0,
                failed: 0,
                last_error: None,
                failure: None,
                awaiting: Vec::new(),
                resumes: false,
            },
            plaintext: false,
            resume: None,
            now_ms: 0,
            ids: IdMint::default(),
            running: None,
            left: Vec::new(),
            unreachable: false,
            refused: 0,
        }
    }

    /// Node-local routing, forwarded to every version sub-operation.
    pub fn with_routing(mut self, routing: NodeRouting) -> Self {
        self.routing = routing;
        self
    }

    /// The destination this node materializes reference bytes against. Omitting
    /// it fails every governed reference materialization closed.
    pub fn with_gate(mut self, context: GateContext) -> Self {
        self.gate_context = Some(context);
        self
    }

    pub fn with_source_authorization(mut self, authorization: SourceAuthorization) -> Self {
        self.source_authorization = Some(authorization);
        self
    }

    pub(in crate::replication) fn with_writer_auth(mut self, auth_context: AuthContext) -> Self {
        self.writer_auth_context = Some(auth_context);
        self
    }

    /// Saves the place of a run that reaches the version budget in `resume`, and starts after
    /// the place saved there for the same job.
    pub fn with_resume(mut self, resume: ScopeResume) -> Self {
        self.resume = Some(resume);
        self
    }

    pub fn with_reference_advance(mut self, advance: ReferenceAdvance) -> Self {
        self.reference_advance = Some(advance);
        self
    }

    /// Lets encrypted source items reach a plain target as plaintext. Only for a requester
    /// who is a current key holder of the source bucket.
    pub fn with_plaintext(mut self, plaintext: bool) -> Self {
        self.plaintext = plaintext;
        self
    }

    pub fn with_relationship(
        mut self,
        relationship: SyncRelationship,
        origin: Option<SyncOrigin>,
        mut upstream_sources: Vec<ArunaArn>,
        writer_auth_context: Option<AuthContext>,
    ) -> Self {
        self.writer_auth_context = writer_auth_context.clone();
        if !upstream_sources
            .iter()
            .any(|source| source == &relationship.source)
        {
            upstream_sources.push(relationship.source.clone());
        }
        self.sync = Some(SyncTransferContext {
            target_bucket: relationship.target.bucket().unwrap_or_default().to_string(),
            source_prefix: relationship.source.key_prefix().map(ToOwned::to_owned),
            target_prefix: relationship.target.key_prefix().map(ToOwned::to_owned),
            source_node_id: relationship.source.node_id,
            relationship_id: relationship.id,
            reference_intent: relationship.mode == SyncMode::Reference,
            reference_handling: relationship.reference_handling,
            origin: Some(origin.unwrap_or(SyncOrigin {
                relationship_id: relationship.id,
                hop_count: 0,
            })),
            upstream_sources,
            writer_auth_context,
            distribution: None,
        });
        self
    }

    /// Maps one exact source version to an unrelated node-local destination.
    pub fn with_destination(
        mut self,
        target_bucket: String,
        target_key: String,
        source_node_id: NodeId,
        writer_auth_context: AuthContext,
    ) -> Self {
        let (source_prefix, relationship_id) = match &self.input.target {
            ReplicateScopeTarget::Version { key, version_id } => (Some(key.clone()), *version_id),
            _ => (None, Ulid::nil()),
        };
        self.writer_auth_context = Some(writer_auth_context.clone());
        self.sync = Some(SyncTransferContext {
            target_bucket,
            source_prefix,
            target_prefix: Some(target_key),
            source_node_id,
            relationship_id,
            reference_intent: false,
            reference_handling: ReferenceHandling::Materialize,
            origin: None,
            upstream_sources: Vec::new(),
            writer_auth_context: Some(writer_auth_context),
            distribution: None,
        });
        self
    }

    /// Publishes the source version to one member of a distributed bucket under the same
    /// bucket name and key: bytes only for a `copy` replica, its record otherwise, delete
    /// markers always, and references with their own source.
    pub fn with_distribution(mut self, publication: Publication, local: NodeId) -> Self {
        self.input.replicate_delete_markers = true;
        self.sync = Some(SyncTransferContext {
            target_bucket: self.input.bucket.clone(),
            source_prefix: None,
            target_prefix: None,
            source_node_id: local,
            relationship_id: Ulid::nil(),
            reference_intent: !publication.bytes,
            reference_handling: ReferenceHandling::Preserve,
            origin: None,
            upstream_sources: Vec::new(),
            writer_auth_context: None,
            distribution: Some(publication),
        });
        self
    }

    fn state_name(&self) -> &'static str {
        match self.state {
            ReplicateScopeState::Init => "Init",
            ReplicateScopeState::ReadBucket => "ReadBucket",
            ReplicateScopeState::ResolveObjectTarget => "ResolveObjectTarget",
            ReplicateScopeState::ReadSingleVersion => "ReadSingleVersion",
            ReplicateScopeState::IterateVersions => "IterateVersions",
            ReplicateScopeState::RunVersionReplication => "RunVersionReplication",
            ReplicateScopeState::ReadResume => "ReadResume",
            ReplicateScopeState::SaveResume => "SaveResume",
            ReplicateScopeState::MovePlace => "MovePlace",
        }
    }

    fn fail(&self, err: ReplicateScopeError) -> ScopeTurn {
        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            state = %self.state_name(),
            error = %err,
            "Scope replication failed"
        );
        Err(err)
    }

    fn read_bucket(&mut self) -> ScopeTurn {
        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            mode = ?self.input.mode,
            "Entering ReadBucket state"
        );
        self.state = ReplicateScopeState::ReadBucket;
        let key = self.input.bucket.as_bytes().to_vec();
        Ok(Next::Call(read_row(S3_BUCKET_KEYSPACE, key)))
    }

    fn resolve_target(&mut self) -> ScopeTurn {
        match self.input.target.clone() {
            ReplicateScopeTarget::Bucket => self.start_iteration(None, false),
            ReplicateScopeTarget::Prefix(prefix) => self.start_iteration(Some(prefix), false),
            ReplicateScopeTarget::Object { key } => {
                self.state = ReplicateScopeState::ResolveObjectTarget;
                let lookup = match BlobHeadKey::new(&self.input.bucket, &key).to_bytes() {
                    Ok(lookup) => lookup,
                    Err(err) => return self.fail(err.into()),
                };
                Ok(Next::Call(read_row(BLOB_HEAD_KEYSPACE, lookup)))
            }
            ReplicateScopeTarget::Version { key, version_id } => {
                self.read_single_version(&key, version_id)
            }
        }
    }

    fn start_iteration(
        &mut self,
        prefix_filter: Option<String>,
        exact_object_exists: bool,
    ) -> ScopeTurn {
        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            prefix_filter = ?prefix_filter,
            exact_object_exists,
            mode = ?self.input.mode,
            "Starting scope iteration"
        );
        self.state = ReplicateScopeState::IterateVersions;
        self.iteration_prefix = prefix_filter;
        self.exact_object_exists = exact_object_exists;
        self.next_start_after = None;
        if let Some(resume) = &self.resume {
            self.state = ReplicateScopeState::ReadResume;
            return Ok(Next::Call(read_row(
                NODE_STATE_KEYSPACE,
                resume.row.clone(),
            )));
        }
        self.request_iteration_page()
    }

    fn request_iteration_page(&mut self) -> ScopeTurn {
        // An exact object reads only its own versions.
        let prefix = match self.iteration_prefix.as_deref() {
            Some(key) if self.exact_object_exists => {
                VersionKey::object_prefix(&self.input.bucket, key)
            }
            _ => VersionKey::bucket_prefix(&self.input.bucket),
        };
        let prefix = match prefix {
            Ok(prefix) => prefix,
            Err(err) => return self.fail(err.into()),
        };
        Ok(Next::Call(IoCall::Page {
            space: BLOB_VERSIONS_KEYSPACE,
            prefix: prefix.into(),
            after: self.next_start_after.clone(),
            limit: ITER_PAGE_SIZE,
        }))
    }

    fn read_single_version(&mut self, key: &str, version_id: Ulid) -> ScopeTurn {
        self.state = ReplicateScopeState::ReadSingleVersion;
        let version_key = match VersionKey::new(&self.input.bucket, key, version_id).to_bytes() {
            Ok(key) => key,
            Err(err) => return self.fail(err.into()),
        };
        Ok(Next::Call(read_row(BLOB_VERSIONS_KEYSPACE, version_key)))
    }

    pub(super) fn enqueue_version_request(
        &mut self,
        version_key: VersionKey,
    ) -> Result<(), ReplicateScopeError> {
        if self.sync.as_ref().is_some_and(|sync| {
            map_sync_key(
                &version_key.key,
                sync.source_prefix.as_deref(),
                sync.target_prefix.as_deref(),
            )
            .is_none()
        }) {
            return Ok(());
        }
        let identity = (
            version_key.bucket.clone(),
            version_key.key.clone(),
            version_key.version_id,
        );
        if self.pending_keys.contains(&identity) {
            debug!(
                bucket = %version_key.bucket,
                key = %version_key.key,
                version_id = %version_key.version_id,
                target_node = %self.input.target_node_id,
                "Skipping duplicate replication queue entry"
            );
            return Ok(());
        }

        if let Some(authorization) = self.source_authorization.as_ref()
            && let Err(error) = authorization.allows(&version_key.bucket, &version_key.key)
        {
            let error = ReplicationItemError {
                failure: ReplicationFailure::AccessDenied,
                message: error.to_string(),
            };
            self.result.failed = self.result.failed.saturating_add(1);
            self.result.failure = Some(error.failure);
            self.result.last_error = Some(error.message.clone());
            self.leave(Some((version_key.key, version_key.version_id)), Some(error));
            return Ok(());
        }

        if self.pending_versions.len() >= MAX_SCOPE_VERSIONS {
            return Err(ReplicateScopeError::ScopeLimit {
                limit: MAX_SCOPE_VERSIONS,
            });
        }

        self.pending_keys.insert(identity);
        debug!(
            bucket = %version_key.bucket,
            key = %version_key.key,
            version_id = %version_key.version_id,
            target_node = %self.input.target_node_id,
            mode = ?self.input.mode,
            "Enqueuing version for replication"
        );
        self.pending_versions.push(VersionReplicationRequest {
            bucket: version_key.bucket,
            key: version_key.key,
            version_id: version_key.version_id,
            source_group_id: self.source_group_id.unwrap_or_default(),
            target_node_id: self.input.target_node_id,
            auth_context: self.input.auth_context.clone(),
            mode: self.input.mode,
        });
        Ok(())
    }

    fn should_enqueue_version(&self, is_deleted: bool) -> bool {
        self.input.replicate_delete_markers || !is_deleted
    }

    pub(super) fn run_next_replication(&mut self) -> ScopeTurn {
        if self.reference_advance.is_some() && self.pending_versions.len() > 1 {
            return self.fail(ReplicateObjectError::InvalidReferenceAdvance.into());
        }
        let Some(request) = self.pending_versions.pop() else {
            return self.page_done();
        };

        debug!(
            bucket = %request.bucket,
            key = %request.key,
            version_id = %request.version_id,
            target_node = %request.target_node_id,
            remaining_pending = self.pending_versions.len(),
            mode = ?request.mode,
            "Starting version replication suboperation"
        );
        self.state = ReplicateScopeState::RunVersionReplication;
        self.running = Some((request.key.clone(), request.version_id));
        let writer_auth_context = self.writer_auth_context.clone();
        let operation = match self.sync.clone() {
            Some(mut sync) => {
                let Some(target_key) = target_key(&sync, &request.key) else {
                    self.result.failed = self.result.failed.saturating_add(1);
                    let error = ReplicationItemError {
                        failure: ReplicationFailure::Other,
                        message: "the version has no key in the target".to_string(),
                    };
                    let running = self.running.take();
                    self.leave(running, Some(error));
                    return self.run_next_replication();
                };
                sync.target_prefix = Some(target_key);
                ReplicateObjectOperation::new(request)
                    .with_routing(self.routing.clone())
                    .with_sync(sync)
            }
            None => ReplicateObjectOperation::new(request).with_routing(self.routing.clone()),
        };
        let operation = match self.gate_context.clone() {
            Some(context) => operation.with_gate(context),
            None => operation,
        };
        let operation = match writer_auth_context {
            Some(auth_context) => operation.with_writer_auth(auth_context),
            None => operation,
        };
        let operation = match self.reference_advance.take() {
            Some(advance) => operation.with_reference_advance(advance),
            None => operation,
        };
        let operation = operation.with_plaintext(self.plaintext);
        Ok(Next::Call(IoCall::child(operation)))
    }

    fn leave(&mut self, version: Option<(String, Ulid)>, error: Option<ReplicationItemError>) {
        self.left
            .extend(version.map(|(key, version_id)| LeftVersion {
                key,
                version_id,
                error,
            }));
    }

    /// Reads the next page within the version budget. At the budget the run saves its place and
    /// ends; versions that failed or wait go on as jobs of their own, so they hold up nothing.
    fn page_done(&mut self) -> ScopeTurn {
        let Some(after) = self.next_start_after.clone() else {
            return self.finish_scope();
        };
        if self.examined_versions < MAX_SCOPE_VERSIONS {
            self.state = ReplicateScopeState::IterateVersions;
            return self.request_iteration_page();
        }
        if self.scope_refused() {
            return self.finish_scope();
        }
        let Some(resume) = self.resume.clone() else {
            return self.fail(ReplicateScopeError::ScopeLimit {
                limit: MAX_SCOPE_VERSIONS,
            });
        };
        let saved = SavedPlace {
            job_id: resume.job.job_id,
            after: after.to_vec(),
            unverified: self.result.unverified,
        };
        let value = match postcard::to_allocvec(&saved) {
            Ok(value) => value,
            Err(error) => return self.fail(ConversionError::from(error).into()),
        };
        let row = (NODE_STATE_KEYSPACE, resume.row.clone(), value.into());
        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            examined = self.examined_versions,
            left = self.left.len(),
            "Scope replication saved its place at the version budget"
        );
        self.result.resumes = true;
        if self.left.is_empty() {
            self.state = ReplicateScopeState::SaveResume;
            return Ok(Next::Call(IoCall::Write(vec![row])));
        }
        self.state = ReplicateScopeState::MovePlace;
        let mut jobs = vec![blob_job_entry(&resume.job)?];
        for left in std::mem::take(&mut self.left) {
            let job = left.job(&resume.job, self.now_ms, self.ids.mint(self.now_ms));
            jobs.push(blob_job_entry(&job)?);
        }
        let place = MovePlaceOperation::new(row, jobs);
        Ok(Next::Call(IoCall::retry(place, &resume.row)))
    }

    /// Whether the failures concern the whole scope: the target is out of reach, or every version
    /// was refused, as by a denied caller or a full target. The run then keeps its place and its
    /// job ends or retries whole, instead of queueing one job for each version of the bucket.
    fn scope_refused(&self) -> bool {
        let denied = |left: &&LeftVersion| {
            (left.error.as_ref()).is_some_and(|error| error.failure.is_denied())
        };
        let left = self.left.len();
        self.unreachable
            || (self.result.replicated + self.result.skipped == 0
                && left > 0
                && (self.refused == left || self.left.iter().filter(denied).count() == left))
    }

    fn finish_scope(&self) -> ScopeTurn {
        debug!(
            bucket = %self.input.bucket,
            target = ?self.input.target,
            target_node = %self.input.target_node_id,
            replicated = self.result.replicated,
            replicated_bytes = self.result.replicated_bytes,
            skipped = self.result.skipped,
            failed = self.result.failed,
            "Scope replication finished"
        );
        let mut result = self.result.clone();
        // A failure that may pass keeps the job, or a version refused for good would end it too.
        let mut errors = self.left.iter().filter_map(|left| left.error.as_ref());
        if let Some(error) = errors.find(|error| error.failure == ReplicationFailure::Other) {
            result.failure = Some(error.failure);
            result.last_error = Some(error.message.clone());
        }
        Ok(Next::Done(result))
    }
}

/// The stored place of a scope run, used only by the job that saved it.
#[derive(Serialize, Deserialize)]
pub(super) struct SavedPlace {
    pub(super) job_id: Ulid,
    pub(super) after: Vec<u8>,
    pub(super) unverified: u64,
}
