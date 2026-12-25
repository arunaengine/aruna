//! Tests pushing object versions to target nodes and the replication scope.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

/// Answers an encryption settings read for a bucket without settings.
fn plain_settings() -> IoResult {
    row(None)
}

fn row(value: Option<Value>) -> IoResult {
    IoResult::Values(vec![value])
}

fn page(rows: Vec<(Key, Value)>, next: Option<Key>) -> IoResult {
    IoResult::Page { rows, next }
}

fn event_result(event: Event) -> IoResult {
    IoResult::Event(Box::new(event))
}

fn blob(event: BlobEvent) -> IoResult {
    event_result(Event::blob(event))
}

fn asked<T: std::fmt::Debug, E: std::fmt::Debug>(turn: &Result<Next<T>, E>) -> &Effect {
    match turn {
        Ok(Next::Call(IoCall::Effect(effect))) => effect,
        other => panic!("expected an effect call, got {other:?}"),
    }
}

use super::fingerprint::reference_fingerprint;
use super::left_versions::MovePlaceOperation;
use super::scope::{MAX_SCOPE_VERSIONS, ReplicateScopeState, SavedPlace, ScopeResume};
use super::sync::{SyncTransferContext, target_key};
use super::{
    NATIVE_RELATIONSHIP_ID, NATIVE_SET_ID, ObjectTurn, ReplicateObjectError,
    ReplicateObjectOperation, ReplicateObjectState, ReplicateScopeError, ReplicateScopeOperation,
    ReplicateScopeResult, ReplicationFailure, ReplicationVersion, SourceAuthorization,
};
use crate::replication::error::ReplicationError;
use crate::replication::plaintext::{consent_row, job_consent};
use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect, StagingSourceEffect, StorageEffect};
use aruna_core::errors::{BlobError, SourceResolutionError, StagingSourceError};
use aruna_core::events::{BlobEvent, Event, StagingSourceEvent, StorageEvent, SubOperationEvent};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BLOB_HEAD_KEYSPACE, GROUP_KEYSPACE, NODE_STATE_KEYSPACE,
    OBJECT_METADATA_KEYSPACE, PLAINTEXT_COPY_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::replication_protocol::{VersionReplicationMessage, VersionReplicationRequest};
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::source_access::{
    ObservationMatch, ResolvedSourceAccess, SourceMetadata,
};
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::execution::staging::{
    PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId,
};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobVersion, BucketInfo, CurrentVersionPointer, VersionKey,
};
use aruna_core::structs::storage::distribution::delivery::Publication;
use aruna_core::structs::storage::encryption::BucketKeyRef;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::multipart::{
    MultipartChecksumType, MultipartObjectKey, MultipartObjectPart, MultipartObjectSummary,
};
use aruna_core::structs::storage::replication::{
    ReplicationItemError, ReplicationItemKind, ReplicationNegotiationResult,
    ReplicationSuboperationResult,
};
use aruna_core::structs::storage::replication_queue::{
    BlobJobRecord, ReferenceAdvance, ReplicateScopeInput, ReplicateScopeTarget, ReplicationMode,
    SyncOrigin, blob_job_entry,
};
use aruna_core::structs::storage::routing::GroupRoutingInputs;
use aruna_core::structs::sync_relationship::ReferenceHandling;
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::memory::MemoryStorage;
use bytes::Bytes;
use futures_util::stream;
use std::collections::HashMap;
use std::time::SystemTime;
use tempfile::TempDir;
use ulid::Ulid;

/// Replays the routing loader and bucket-rules read the reference path adds.
fn load_routing(op: &mut ReplicateObjectOperation) -> ObjectTurn {
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::GroupRoutingLoaded {
            result: Box::new(Ok(GroupRoutingInputs::default())),
        },
    )))
    .unwrap();
    op.next(row(None))
}

#[test]
fn maps_sync_prefix() {
    assert_eq!(
        super::map_sync_key("photos/2026/a.jpg", Some("photos/"), Some("archive/")),
        Some("archive/2026/a.jpg".to_string())
    );
    assert_eq!(
        super::map_sync_key("photos/a.jpg", Some("photos/"), None),
        Some("a.jpg".to_string())
    );
    assert_eq!(
        super::map_sync_key("other/a.jpg", Some("photos/"), Some("archive/")),
        None
    );
}

#[test]
fn maps_exact_source() {
    // Without a slash the source is one object or one folder, never the start of other names.
    let map = |key: &str, source: &str| super::map_sync_key(key, Some(source), Some("in/x"));
    assert_eq!(map("reads.bam", "reads.bam").as_deref(), Some("in/x"));
    assert_eq!(map("reads.bam.bai", "reads.bam"), None);
    assert_eq!(map("raw/a.txt", "raw").as_deref(), Some("in/x/a.txt"));
    assert_eq!(map("raw-old/a.txt", "raw"), None);
}

fn test_realm_id() -> RealmId {
    RealmId::from_bytes([7u8; 32])
}

fn test_user_id() -> UserId {
    UserId::nil(test_realm_id())
}

fn bucket_info() -> BucketInfo {
    BucketInfo {
        group_id: Ulid::generate(),
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

fn auth_context() -> AuthContext {
    AuthContext {
        user_id: test_user_id(),
        realm_id: test_realm_id(),
        path_restrictions: None,
        session: None,
    }
}

fn scope_input(target: ReplicateScopeTarget) -> ReplicateScopeInput {
    ReplicateScopeInput {
        bucket: "bucket".to_string(),
        target,
        target_node_id: iroh::SecretKey::generate().public(),
        auth_context: auth_context(),
        replicate_delete_markers: true,
        mode: ReplicationMode::Live,
    }
}

async fn source_auth(input: &ReplicateScopeInput, allow: bool) -> (TempDir, SourceAuthorization) {
    let directory = tempfile::tempdir().unwrap();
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
    let realm_id = input.auth_context.realm_id;
    let group_id = Ulid::from_bytes([3u8; 16]);
    let actor = Actor {
        node_id: input.target_node_id,
        user_id: input.auth_context.user_id,
        realm_id,
    };
    let realm = RealmAuthorizationDocument {
        realm_id,
        roles: HashMap::new(),
        operation_restrictions: HashMap::new(),
    };
    let group = if allow {
        GroupAuthorizationDocument::default_group_doc(actor.user_id, realm_id, group_id)
    } else {
        GroupAuthorizationDocument {
            group_id,
            roles: HashMap::new(),
            policies: Vec::new(),
        }
    };
    let event = storage
        .send_storage_effect(StorageEffect::BatchWrite {
            writes: vec![
                // Policy loading fails closed without the realm config document.
                (
                    REALM_CONFIG_KEYSPACE,
                    realm_id.as_bytes().to_vec().into(),
                    RealmConfigDocument::default_for_realm(realm_id, Vec::new())
                        .to_bytes(&actor)
                        .unwrap()
                        .into(),
                ),
                (
                    AUTH_KEYSPACE,
                    realm_id.as_bytes().to_vec().into(),
                    realm.to_bytes(&actor).unwrap().into(),
                ),
                (
                    AUTH_KEYSPACE,
                    group_id.to_bytes().into(),
                    group.to_bytes(&actor).unwrap().into(),
                ),
                // Policy loading resolves the group record before group policies apply.
                (
                    GROUP_KEYSPACE,
                    group_id.to_bytes().into(),
                    Group {
                        display_name: "replication-group".to_string(),
                        group_id,
                        realm_id,
                        roles: group.roles.keys().copied().collect(),
                        owner: actor.user_id,
                    }
                    .to_bytes(&actor)
                    .unwrap()
                    .into(),
                ),
            ],
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
    let authorization = drive(
        crate::replication::source_rules::SourceAuthOperation::new(
            input.auth_context.clone(),
            group_id,
            input.target_node_id,
        ),
        &context,
    )
    .await
    .unwrap();
    (directory, authorization)
}

fn version_entry(
    key: &str,
    version_id: Ulid,
) -> (aruna_core::types::Key, aruna_core::types::Value) {
    let key_bytes = VersionKey::new("bucket", key, version_id)
        .to_bytes()
        .unwrap();
    let value_bytes = BlobVersion::deleted(SystemTime::now(), test_user_id())
        .to_bytes()
        .unwrap();
    (key_bytes.into(), value_bytes.into())
}

fn materialized_blob_version(
    location: &BackendLocation,
    source: Option<VersionSourceBinding>,
) -> BlobVersion {
    BlobVersion::materialized(
        location.get_blake3().unwrap().try_into().unwrap(),
        BackendRef::node_default(),
        EncodingClass::Raw,
        location.created_at,
        location.created_by,
        source,
    )
}

fn reference_source_binding() -> VersionSourceBinding {
    VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://example.org".to_string(),
            )]),
            source_path: "ref/file.txt".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_bytes([9u8; 16])),
        mirrors: Vec::new(),
    }
}

fn reference_cached_metadata() -> SourceMetadata {
    SourceMetadata {
        content_length: 42,
        content_type: Some("text/plain".to_string()),
        etag: Some("etag-1".to_string()),
        last_modified: Some(SystemTime::UNIX_EPOCH),
        source_version: None,
        digests: Default::default(),
    }
}

fn reference_blob_version() -> BlobVersion {
    BlobVersion::reference(
        reference_source_binding(),
        reference_cached_metadata(),
        SystemTime::now(),
        test_user_id(),
        SystemTime::now(),
    )
}

fn materialized_location() -> BackendLocation {
    let mut hashes = HashMap::new();
    hashes.insert("blake3".to_string(), vec![1u8; 32]);
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "blob-bucket".to_string(),
        backend_path: format!("bucket/key_{}", Ulid::generate()),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: 42,
        hashes,
    }
}

fn request_with_mode(version_id: Ulid, mode: ReplicationMode) -> VersionReplicationRequest {
    VersionReplicationRequest {
        bucket: "bucket".to_string(),
        key: "dir/file.txt".to_string(),
        version_id,
        source_group_id: Ulid::generate(),
        target_node_id: iroh::SecretKey::generate().public(),
        auth_context: auth_context(),
        mode,
    }
}

fn version_request(version_id: Ulid) -> VersionReplicationRequest {
    request_with_mode(version_id, ReplicationMode::Live)
}

fn reference_sync() -> SyncTransferContext {
    SyncTransferContext {
        target_bucket: "target-bucket".to_string(),
        source_prefix: None,
        target_prefix: Some("copied/file.txt".to_string()),
        source_node_id: iroh::SecretKey::generate().public(),
        relationship_id: Ulid::generate(),
        reference_intent: true,
        reference_handling: ReferenceHandling::Materialize,
        origin: None,
        upstream_sources: Vec::new(),
        writer_auth_context: None,
        distribution: None,
    }
}

#[test]
fn destination_maps_exact() {
    let version_id = Ulid::generate();
    let source_node_id = iroh::SecretKey::generate().public();
    let writer = auth_context();
    let operation = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Version {
        key: "stage-version".to_string(),
        version_id,
    }))
    .with_destination(
        "final-bucket".to_string(),
        "results/output.txt".to_string(),
        source_node_id,
        writer.clone(),
    );
    let sync = operation.sync.expect("destination mapping");

    assert_eq!(sync.target_bucket, "final-bucket");
    assert_eq!(sync.source_prefix.as_deref(), Some("stage-version"));
    assert_eq!(sync.target_prefix.as_deref(), Some("results/output.txt"));
    assert_eq!(sync.source_node_id, source_node_id);
    assert_eq!(sync.relationship_id, version_id);
    assert_eq!(sync.origin, None);
    assert_eq!(sync.writer_auth_context, Some(writer));
}

fn multipart_part_entry(
    version_id: Ulid,
    part_number: u16,
) -> (aruna_core::types::Key, aruna_core::types::Value) {
    let key = MultipartObjectKey::part(version_id, part_number)
        .to_bytes()
        .unwrap();
    let value = MultipartObjectPart {
        part_number,
        size: u64::from(part_number),
        hashes: HashMap::new(),
    }
    .to_bytes()
    .unwrap();
    (key.into(), value.into())
}

#[test]
fn exact_hit_iterates() {
    let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Object {
        key: "dir/file.txt".to_string(),
    }));

    op.first().unwrap();
    let effects = op.next(row(Some(bucket_info().to_bytes().unwrap().into())));
    assert!(matches!(effects, Ok(Next::Call(IoCall::Read(_)))));

    let effects = op.next(row(Some(vec![2u8].into())));
    let Ok(Next::Call(IoCall::Page { prefix, .. })) = &effects else {
        panic!("expected iteration after exact object lookup")
    };
    let own = VersionKey::object_prefix("bucket", "dir/file.txt").unwrap();
    assert_eq!(prefix.as_ref(), own.as_slice());

    let matching_version = Ulid::generate();
    let effects = op.next(page(
        vec![
            version_entry("dir/file.txt", matching_version),
            version_entry("dir/file.txt.bak", Ulid::generate()),
            version_entry("dir/sub/file.txt", Ulid::generate()),
        ],
        None,
    ));

    let Ok(Next::Call(IoCall::Child(_))) = &effects else {
        panic!("expected only matching object version to be enqueued")
    };
    assert_eq!(op.pending_versions.len(), 0);
}

#[test]
fn scope_dedups_versions() {
    let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket));
    op.state = ReplicateScopeState::IterateVersions;
    let version_id = Ulid::from_bytes([1u8; 16]);
    let cursor: aruna_core::types::Key = vec![9u8].into();

    let effects = op.next(page(
        vec![version_entry("dir/file.txt", version_id); 2],
        Some(cursor),
    ));

    assert!(matches!(effects, Ok(Next::Call(IoCall::Child(_)))));
    assert!(op.pending_versions.is_empty());
    assert_eq!(op.pending_keys.len(), 1);
}

fn scope_resume() -> ScopeResume {
    let input = scope_input(ReplicateScopeTarget::Bucket);
    ScopeResume {
        row: b"resume".to_vec().into(),
        job: BlobJobRecord::new(input, None, 0, Ulid::from_parts(5, 5)),
    }
}

/// Filtered delete markers: a page runs no item, so only the budget ends a run.
fn marker_page(range: std::ops::Range<u128>, next: Option<u8>) -> IoResult {
    let rows = range
        .map(|index| version_entry(&format!("key-{index}"), Ulid::from_parts(1, index)))
        .collect();
    page(rows, next.map(|cursor| vec![cursor].into()))
}

fn resumed_scope(target: ReplicateScopeTarget, resume: &ScopeResume) -> ReplicateScopeOperation {
    let mut input = scope_input(target);
    input.replicate_delete_markers = false;
    let mut op = ReplicateScopeOperation::new(input).with_resume(resume.clone());
    op.first().unwrap();
    op.next(row(Some(bucket_info().to_bytes().unwrap().into())))
        .unwrap();
    op
}

fn saved_place(job_id: Ulid, after: u8) -> IoResult {
    let place = SavedPlace {
        job_id,
        after: vec![after],
        unverified: 0,
    };
    row(Some(postcard::to_allocvec(&place).unwrap().into()))
}

#[test]
fn budget_saves_place() {
    // A run that reaches the budget saves the page cursor and reports that it goes on.
    let resume = scope_resume();
    let mut op = resumed_scope(ReplicateScopeTarget::Bucket, &resume);
    assert_eq!(op.state, ReplicateScopeState::ReadResume);
    let turn = op.next(row(None));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { after: None, .. }))
    ));

    let turn = op.next(marker_page(0..512, Some(1)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
    let Ok(Next::Call(IoCall::Write(rows))) = op.next(marker_page(512..1024, Some(2))) else {
        panic!("the budget saves the place");
    };
    let [(space, key, value)] = rows.as_slice() else {
        panic!("one saved place");
    };
    assert_eq!((*space, key), (NODE_STATE_KEYSPACE, &resume.row));
    let saved: SavedPlace = postcard::from_bytes(value.as_ref()).unwrap();
    assert_eq!((saved.job_id, saved.after), (resume.job.job_id, vec![2]));

    let Ok(Next::Done(result)) = op.next(IoResult::Done) else {
        panic!("the run ends after saving");
    };
    assert!(result.resumes);
    assert_eq!(op.examined_versions, MAX_SCOPE_VERSIONS);
}

#[test]
fn restart_uses_place() {
    // The next run starts after the saved cursor; retiring the job deletes the place.
    let resume = scope_resume();
    let mut op = resumed_scope(ReplicateScopeTarget::Bucket, &resume);
    let turn = op.next(saved_place(resume.job.job_id, 2));
    let Ok(Next::Call(IoCall::Page { after, .. })) = turn else {
        panic!("the run goes on from the saved place");
    };
    assert_eq!(after, Some(vec![2u8].into()));

    let Ok(Next::Done(result)) = op.next(marker_page(1024..1100, None)) else {
        panic!("the last page ends the run");
    };
    assert!(!result.resumes);

    // A place saved by an earlier job of the same key starts over.
    let mut fresh = resumed_scope(ReplicateScopeTarget::Bucket, &resume);
    let turn = fresh.next(saved_place(Ulid::from_parts(6, 6), 2));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { after: None, .. }))
    ));
}

/// A bucket scope whose window holds two versions and ends at the budget, once both ran and the
/// second ended with `last`.
fn ended_window(
    resume: &ScopeResume,
    last: Result<ReplicationSuboperationResult, ReplicateObjectError>,
) -> (
    ReplicateScopeOperation,
    Result<Next<ReplicateScopeResult>, ReplicateScopeError>,
) {
    ended_with(resume, Ok(ReplicationSuboperationResult::Replicated), last)
}

fn ended_with(
    resume: &ScopeResume,
    first: Result<ReplicationSuboperationResult, ReplicateObjectError>,
    last: Result<ReplicationSuboperationResult, ReplicateObjectError>,
) -> (
    ReplicateScopeOperation,
    Result<Next<ReplicateScopeResult>, ReplicateScopeError>,
) {
    let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket))
        .with_resume(resume.clone());
    op.stamp(1_000);
    op.first().unwrap();
    op.next(row(Some(bucket_info().to_bytes().unwrap().into())))
        .unwrap();
    op.next(row(None)).unwrap();
    op.examined_versions = MAX_SCOPE_VERSIONS - 2;
    let selected = (0..2)
        .map(|index| version_entry(&format!("key-{index}"), Ulid::from_parts(2, index)))
        .collect();
    let turn = op.next(page(selected, Some(vec![3u8].into())));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = op.next(IoResult::Child(ChildOutcome::new(first)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = op.next(IoResult::Child(ChildOutcome::new(last)));
    (op, turn)
}

#[test]
fn failed_versions_move() {
    // Selected items run before the place moves. A failed or waiting version goes on as a job of
    // its own, committed with the place, so it holds up nothing and is never lost.
    let resume = scope_resume();
    let delivered = Ok(ReplicationSuboperationResult::Replicated);
    let (mut op, turn) = ended_window(&resume, delivered);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
    let Ok(Next::Done(result)) = op.next(IoResult::Done) else {
        panic!("the run ends after saving");
    };
    assert!(result.resumes);
    assert_eq!(result.replicated, 2);

    let waiting = BucketKeyRef::new(Ulid::from_parts(70, 70), 2);
    let failed = ReplicateObjectError::SourceChanged;
    let message = failed.to_string();
    let outcomes = [
        (Err(failed), 1, 1_500, Some(message)),
        (
            Ok(ReplicationSuboperationResult::AwaitingKey(waiting)),
            0,
            1_000,
            None,
        ),
    ];
    for (last, attempts, due_at_ms, last_error) in outcomes {
        let (mut op, turn) = ended_window(&resume, last);
        let place = SavedPlace {
            job_id: resume.job.job_id,
            after: vec![3],
            unverified: 0,
        };
        let place = postcard::to_allocvec(&place).unwrap().into();
        // The versions of a page run last to first, so the second one is `key-0`.
        let own = BlobJobRecord {
            input: ReplicateScopeInput {
                target: ReplicateScopeTarget::Version {
                    key: "key-0".to_string(),
                    version_id: Ulid::from_parts(2, 0),
                },
                ..resume.job.input.clone()
            },
            due_at_ms,
            attempts,
            last_error,
            job_id: IdMint::default().mint(1_000),
            ..resume.job.clone()
        };
        let moved = MovePlaceOperation::new(
            (NODE_STATE_KEYSPACE, resume.row.clone(), place),
            [&resume.job, &own]
                .map(|job| blob_job_entry(job).unwrap())
                .to_vec(),
        );
        assert_eq!(turn, Ok(Next::Call(IoCall::retry(moved, &resume.row))));
        let stored = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(())));
        let Ok(Next::Done(result)) = op.next(stored) else {
            panic!("the run ends after its place moved");
        };
        assert!(result.resumes);
        assert_eq!(result.replicated, 1);
    }
}

#[test]
fn unverified_count_continues() {
    // A linked file that an earlier run of the job left out still counts when the last one ends.
    let resume = scope_resume();
    let (_, turn) = ended_window(&resume, Ok(ReplicationSuboperationResult::Unverified));
    let Ok(Next::Call(IoCall::Write(rows))) = turn else {
        panic!("the budget saves the place");
    };
    let mut op = resumed_scope(ReplicateScopeTarget::Bucket, &resume);
    op.next(row(Some(rows[0].2.clone()))).unwrap();
    let Ok(Next::Done(result)) = op.next(page(Vec::new(), None)) else {
        panic!("the last page ends the run");
    };
    assert_eq!((result.skipped, result.unverified), (0, 1));
}

/// Runs one call as the runner does.
#[derive(Debug, PartialEq)]
struct OneCall(Option<IoCall>);

impl Operation for OneCall {
    type Output = IoResult;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<IoResult>, IoError> {
        self.0.take().map(Next::Call).ok_or(IoError::Unfinished)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<IoResult>, IoError> {
        Ok(Next::Done(result))
    }
}

/// Ends a window that leaves `key-0` behind while storage holds `rows`. Answers whether the run
/// went on, and whether that version now has a job, a plaintext request, and the copy a place.
async fn leaves_version(
    resume: &ScopeResume,
    rows: Vec<(&'static str, Key, Value)>,
) -> (bool, [bool; 3]) {
    let context = aruna_runner::testing::memory_context();
    assert!(crate::tests::device::write_rows(&context, rows, None).await);
    let (mut op, turn) = ended_window(resume, Err(ReplicateObjectError::PlaintextRefused));
    let Ok(Next::Call(call)) = turn else {
        panic!("the version left behind is queued");
    };
    let answer = drive(OneCall(Some(call)), &context).await.unwrap();
    let goes_on = op.next(answer).is_ok();
    let (space, key, _) = blob_job_entry(&left_job(resume)).unwrap();
    let consent = job_consent(&key).into();
    let mut found = [false; 3];
    let reads = [
        (space, key),
        (PLAINTEXT_COPY_KEYSPACE, consent),
        (NODE_STATE_KEYSPACE, resume.row.clone()),
    ];
    for (found, (space, key)) in found.iter_mut().zip(reads) {
        let value = crate::tests::device::read_value(&context, space, key, None).await;
        *found = value.is_some();
    }
    (goes_on, found)
}

/// The job `key-0` gets under the request of `resume`.
fn left_job(resume: &ScopeResume) -> BlobJobRecord {
    let mut job = resume.job.clone();
    job.input.target = ReplicateScopeTarget::Version {
        key: "key-0".to_string(),
        version_id: Ulid::from_parts(2, 0),
    };
    job
}

fn plaintext_row(job: &BlobJobRecord) -> (&'static str, Key, Value) {
    let (_, key, _) = blob_job_entry(job).unwrap();
    consent_row(job_consent(&key), test_user_id()).unwrap()
}

// A version left behind is sent as plaintext only while its copy asks for that. A request an
// earlier copy left under the same key goes, and a copy asked for again leaves no job.
#[tokio::test]
async fn left_jobs_consent() {
    let resume = scope_resume();
    let queued = blob_job_entry(&resume.job).unwrap();
    let mut newer = resume.job.clone();
    newer.job_id = Ulid::from_parts(8, 8);
    let newer = blob_job_entry(&newer).unwrap();
    let cases = [
        (
            vec![queued.clone(), plaintext_row(&left_job(&resume))],
            [true, false, true],
        ),
        (vec![queued, plaintext_row(&resume.job)], [true, true, true]),
        (vec![newer], [false; 3]),
    ];
    for (rows, expected) in cases {
        assert_eq!(leaves_version(&resume, rows).await.1, expected);
    }
}

// The job of another requester or login may fail for good, and one that asks for plaintext differs
// from this copy, so the copy keeps its place and tries again. The same request goes on.
#[tokio::test]
async fn foreign_job_holds() {
    let resume = scope_resume();
    let mut foreign = left_job(&resume);
    foreign.input.auth_context.user_id = UserId::local(Ulid::from_bytes([9; 16]), test_realm_id());
    let mut login = left_job(&resume);
    login.input.auth_context.session = Some(aruna_core::structs::identity::auth::SessionRef {
        sid: "earlier".to_string(),
        kind: aruna_core::structs::identity::auth::SessionKind::Portal,
        name: None,
        via: None,
    });
    let same = left_job(&resume);
    let cases = [
        (foreign, false, false),
        (login, false, false),
        (same.clone(), true, false),
        (same, false, true),
    ];
    for (job, plaintext, goes_on) in cases {
        let mut rows = [&resume.job, &job]
            .map(|job| blob_job_entry(job).unwrap())
            .to_vec();
        rows.extend(plaintext.then(|| plaintext_row(&job)));
        let expected = (goes_on, [true, plaintext, goes_on]);
        assert_eq!(leaves_version(&resume, rows).await, expected);
    }
    // A consent another user gave for the version is not the one of this copy.
    let rows = [&resume.job, &left_job(&resume)].map(|job| blob_job_entry(job).unwrap());
    let other = UserId::local(Ulid::from_bytes([9; 16]), test_realm_id());
    let consent = consent_row(job_consent(&rows[1].1), other).unwrap();
    let rows = [rows.to_vec(), vec![plaintext_row(&resume.job), consent]].concat();
    assert_eq!(
        leaves_version(&resume, rows).await,
        (false, [true, true, false])
    );
}

// Behind a job of another request, a copy that only waits for a key parks for it.
#[test]
fn blocked_wait_parks() {
    let key = BucketKeyRef::new(Ulid::from_parts(70, 70), 2);
    let waiting = Ok(ReplicationSuboperationResult::AwaitingKey(key));
    let (mut op, _) = ended_window(&scope_resume(), waiting);
    let blocked = IoResult::Child(ChildOutcome::new(Err::<(), _>(IoError::Unfinished)));
    let Ok(Next::Done(result)) = op.next(blocked) else {
        panic!("the copy ends");
    };
    assert!(!result.resumes);
    assert_eq!(result.awaiting, vec![key]);
}

#[test]
fn unreachable_target_waits() {
    // A target that is out of reach fails every version, so the run keeps its place and its job
    // backs off whole; one job for each version of the bucket would only fill the queue.
    // A target that refuses every version, as with a full quota, is the same.
    let full = || {
        let refusal =
            crate::replication::error::ReplicationError::ReplicationRejected("quota".into());
        Err(ReplicateObjectError::ReplicationError(refusal))
    };
    let lost = ReplicateObjectError::Blob(BlobError::ConnectionFailed("down".to_string()));
    let windows = [
        (ended_window(&scope_resume(), Err(lost)), 1),
        (ended_with(&scope_resume(), full(), full()), 2),
    ];
    for ((op, turn), failed) in windows {
        assert_eq!(op.result.failed, failed);
        assert!(!op.result.resumes);
        assert_eq!(turn, Ok(Next::Done(op.result.clone())));
    }
    // One version it took means that only the refused one goes on as a job.
    let (op, _) = ended_window(&scope_resume(), full());
    assert!(op.result.resumes);
}

#[test]
fn queued_version_stays() {
    // The place and the jobs of the versions left before it are one write. A version that has a
    // job in the queue keeps it.
    let place = (
        NODE_STATE_KEYSPACE,
        Key::from(vec![1]),
        Value::from(vec![2]),
    );
    let job = |id: u8| ("jobs", Key::from(vec![id]), Value::from(vec![id]));
    let mut moved = MovePlaceOperation::new(place.clone(), vec![job(9), job(1), job(2)]);
    assert_eq!(moved.transaction(), TransactionMode::Write);
    let turn = moved.first();
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(rows))) if rows.len() == 6));
    let (scope, queued) = (Some(job(9).2), Some(Value::from(vec![7])));
    let turn = moved.next(IoResult::Values(vec![
        scope, None, queued, None, None, None,
    ]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Delete(rows))) if rows.len() == 1));
    assert_eq!(
        moved.next(IoResult::Done),
        Ok(Next::Call(IoCall::Write(vec![place, job(2)])))
    );
    assert_eq!(moved.next(IoResult::Done), Ok(Next::Done(())));
}

#[test]
fn long_history_resumes() {
    // One key with more versions than the budget also goes on across runs.
    let resume = scope_resume();
    let key = "dir/file.txt".to_string();
    let mut op = resumed_scope(ReplicateScopeTarget::Object { key: key.clone() }, &resume);
    op.next(row(Some(vec![2u8].into()))).unwrap();
    let turn = op.next(row(None));
    let Ok(Next::Call(IoCall::Page { prefix, .. })) = turn else {
        panic!("the object scan starts");
    };
    let own = VersionKey::object_prefix("bucket", &key).unwrap();
    assert_eq!(prefix.as_ref(), own.as_slice());
    let history = |range: std::ops::Range<u128>, next: u8| {
        let rows = range
            .map(|index| version_entry(&key, Ulid::from_parts(1, index)))
            .collect();
        page(rows, Some(vec![next].into()))
    };
    op.next(history(0..512, 1)).unwrap();
    let turn = op.next(history(512..1024, 2));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
}

#[test]
fn budget_needs_place() {
    // Without a place to save, a run at the budget fails instead of dropping the rest.
    let mut input = scope_input(ReplicateScopeTarget::Bucket);
    input.replicate_delete_markers = false;
    let mut op = ReplicateScopeOperation::new(input);
    op.state = ReplicateScopeState::IterateVersions;
    op.next(marker_page(0..512, Some(1))).unwrap();
    let turn = op.next(marker_page(512..1024, Some(2)));
    assert_eq!(
        turn,
        Err(ReplicateScopeError::ScopeLimit {
            limit: MAX_SCOPE_VERSIONS,
        })
    );
}

/// Scope results with fixed inputs and no runtime, storage or network.
mod scope_results {
    use super::*;

    // A failed push drops its local bytes and closes its stream.
    #[test]
    fn object_abort_cleans() {
        let mut op = ReplicateObjectOperation::new(version_request(Ulid::from_parts(12, 12)));
        assert!(op.abort().is_empty());
        let location = materialized_location();
        let stream_id = Ulid::from_parts(13, 13);
        op.cleanup_reference_blob = Some(location.clone());
        op.stream_id = Some(stream_id);
        let delete = Effect::blob(BlobEffect::Delete { location });
        let close = Effect::blob(BlobEffect::CloseConnection { stream_id });
        assert_eq!(op.abort(), vec![delete.into(), close.into()]);
    }

    #[test]
    fn scope_failure_recorded() {
        // A refused child is recorded and still ends in the scope result.
        let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket));
        op.state = ReplicateScopeState::RunVersionReplication;

        let turn = op.accept_item(Err(ReplicationItemError {
            failure: ReplicationFailure::AccessDenied,
            message: "denied".to_string(),
        }));

        assert_eq!(op.result.failed, 1);
        assert_eq!(op.result.failure, Some(ReplicationFailure::AccessDenied));
        assert_eq!(turn, Ok(Next::Done(op.result.clone())));
    }

    #[test]
    fn scope_reads_child() {
        // A child's failure counts as a failed item, with its stable category.
        let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket));
        op.state = ReplicateScopeState::RunVersionReplication;
        let failed =
            Err::<ReplicationSuboperationResult, _>(ReplicateObjectError::PlaintextRefused);
        let turn = op.next(IoResult::Child(ChildOutcome::new(failed)));
        assert_eq!(op.result.failed, 1);
        assert_eq!(
            op.result.failure,
            Some(ReplicationFailure::PlaintextRefused)
        );
        assert_eq!(turn, Ok(Next::Done(op.result.clone())));
    }

    #[test]
    fn retryable_failure_wins() {
        // A retryable item keeps the job queued even when another source version is missing.
        let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket));
        op.state = ReplicateScopeState::RunVersionReplication;
        for (failure, reason) in [
            (ReplicationFailure::Other, "retry"),
            (ReplicationFailure::SourceVersionMissing, "missing"),
        ] {
            let message = reason.to_string();
            op.accept_item(Err(ReplicationItemError { failure, message }))
                .unwrap();
        }
        assert_eq!(op.result.failed, 2);
        assert_eq!(op.result.failure, Some(ReplicationFailure::Other));
        assert_eq!(op.result.last_error.as_deref(), Some("retry"));
    }
}

#[test]
fn scope_paginates_cursor() {
    let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket));
    op.state = ReplicateScopeState::IterateVersions;
    let cursor: aruna_core::types::Key = vec![9u8].into();

    let effects = op.next(page(
        vec![version_entry("dir/first", Ulid::from_bytes([1u8; 16]))],
        Some(cursor.clone()),
    ));
    // The page's version runs before the next page is read.
    assert!(matches!(effects, Ok(Next::Call(IoCall::Child(_)))));
    let effects = op.accept_item(Ok(ReplicationSuboperationResult::Replicated));
    let Ok(Next::Call(IoCall::Page { after: start, .. })) = &effects else {
        panic!("expected next scope page")
    };
    assert_eq!(start, &Some(cursor));

    let effects = op.next(page(
        vec![version_entry("dir/second", Ulid::from_bytes([2u8; 16]))],
        None,
    ));
    assert!(matches!(effects, Ok(Next::Call(IoCall::Child(_)))));
    assert!(op.pending_versions.is_empty());
    let effects = op.accept_item(Ok(ReplicationSuboperationResult::Replicated));
    assert_eq!(effects, Ok(Next::Done(op.result.clone())));
}

#[tokio::test]
async fn scope_caps_denied() {
    // Authorization-denied pages consume the same budget, and the run keeps the earlier place.
    let input = scope_input(ReplicateScopeTarget::Bucket);
    let (_directory, authorization) = source_auth(&input, false).await;
    let resume = scope_resume();
    let mut op = ReplicateScopeOperation::new(input)
        .with_source_authorization(authorization)
        .with_resume(resume);
    op.state = ReplicateScopeState::IterateVersions;

    let first = (0..512)
        .map(|index| {
            version_entry(
                &format!("key-{index}"),
                Ulid::from_bytes((index as u128 + 1).to_be_bytes()),
            )
        })
        .collect();
    let cursor = vec![1u8].into();
    let effects = op.next(page(first, Some(cursor)));
    assert!(matches!(effects, Ok(Next::Call(IoCall::Page { .. }))));

    let second = (512..1024)
        .map(|index| {
            version_entry(
                &format!("key-{index}"),
                Ulid::from_bytes((index as u128 + 1).to_be_bytes()),
            )
        })
        .collect();
    let cursor = vec![2u8].into();
    let effects = op.next(page(second, Some(cursor)));
    assert_eq!(op.examined_versions, MAX_SCOPE_VERSIONS);
    assert!(op.pending_versions.is_empty());
    assert_eq!(op.result.failed, MAX_SCOPE_VERSIONS as u64);
    assert!(!op.result.resumes);
    assert_eq!(effects, Ok(Next::Done(op.result.clone())));
}

#[tokio::test]
async fn scope_admits_permitted() {
    // The source gate must admit a permitted read; a denying gate would stop
    // all replication. Roles bind to a real user, never the nil principal.
    let mut input = scope_input(ReplicateScopeTarget::Bucket);
    input.auth_context.user_id = UserId::local(Ulid::from_bytes([4u8; 16]), test_realm_id());
    let (_directory, authorization) = source_auth(&input, true).await;
    let mut op = ReplicateScopeOperation::new(input).with_source_authorization(authorization);
    op.state = ReplicateScopeState::IterateVersions;

    let effects = op.next(page(
        vec![version_entry("dir/file.txt", Ulid::from_bytes([1u8; 16]))],
        None,
    ));

    assert_eq!(op.result.last_error, None);
    assert_eq!(op.result.failed, 0);
    assert!(matches!(effects, Ok(Next::Call(IoCall::Child(_)))));
}

#[test]
fn object_miss_stops() {
    let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Object {
        key: "dir/file".to_string(),
    }));

    op.first().unwrap();
    op.next(row(Some(bucket_info().to_bytes().unwrap().into())))
        .unwrap();
    let effects = op.next(row(None));
    let Ok(Next::Call(IoCall::Page { .. })) = &effects else {
        panic!("expected exact iteration after object miss")
    };

    let effects = op.next(page(
        vec![
            version_entry("dir/file-a", Ulid::generate()),
            version_entry("dir/file/b", Ulid::generate()),
            version_entry("dir/other", Ulid::generate()),
        ],
        None,
    ));

    assert_eq!(op.pending_versions.len(), 0);
    assert_eq!(op.result.replicated, 0);
    assert_eq!(op.result.skipped, 0);
    assert_eq!(op.result.failed, 0);
    assert_eq!(effects, Ok(Next::Done(op.result.clone())));
}

#[test]
fn scope_counts_bytes() {
    let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket));
    op.state = ReplicateScopeState::RunVersionReplication;

    op.accept_item(Ok(ReplicationSuboperationResult::ReplicatedBytes(42)))
        .unwrap();

    assert_eq!(op.result.replicated, 1);
    assert_eq!(op.result.replicated_bytes, 42);
}

#[test]
fn advance_queue_cardinality() {
    let advance = ReferenceAdvance {
        generation: 2,
        predecessor: Ulid::generate(),
    };
    let mut denied = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket))
        .with_reference_advance(advance);
    denied.result.failed = 1;
    denied.result.failure = Some(ReplicationFailure::AccessDenied);
    denied.result.last_error = Some("source access denied".to_string());

    let effects = denied.run_next_replication();

    assert_eq!(denied.result.failed, 1);
    assert_eq!(
        denied.result.last_error.as_deref(),
        Some("source access denied")
    );
    assert_eq!(effects, Ok(Next::Done(denied.result.clone())));

    let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket))
        .with_reference_advance(advance);
    op.pending_versions = vec![
        version_request(Ulid::generate()),
        version_request(Ulid::generate()),
    ];

    let effects = op.run_next_replication();

    assert_eq!(
        effects,
        Err(ReplicateScopeError::ReplicateObjectError(
            ReplicateObjectError::InvalidReferenceAdvance,
        ))
    );
}

#[test]
fn multipart_metadata_paginates() {
    let version_id = Ulid::generate();
    let mut op = ReplicateObjectOperation::new(version_request(version_id));
    let location = materialized_location();

    let effects = op.first();
    assert!(matches!(effects, Ok(Next::Call(IoCall::Read(_)))));

    let effects = op.next(row(Some(
        materialized_blob_version(&location, None)
            .to_bytes()
            .unwrap()
            .into(),
    )));
    assert!(matches!(effects, Ok(Next::Call(IoCall::Read(_)))));

    let effects = op.next(row(Some(location.to_bytes().unwrap().into())));
    assert!(matches!(effects, Ok(Next::Call(IoCall::Read(_)))));

    let effects = op.next(row(Some(
        MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: 3,
            composite_hashes: Default::default(),
        }
        .to_bytes()
        .unwrap()
        .into(),
    )));
    let Ok(Next::Call(IoCall::Page { after: start, .. })) = &effects else {
        panic!("expected multipart iter request")
    };
    assert!(start.is_none());

    let next_cursor: aruna_core::types::Key = vec![9u8].into();
    let effects = op.next(page(
        vec![
            multipart_part_entry(version_id, 2),
            multipart_part_entry(version_id, 1),
        ],
        Some(next_cursor.clone()),
    ));
    let Ok(Next::Call(IoCall::Page { after: start, .. })) = &effects else {
        panic!("expected paginated multipart iter request")
    };
    assert_eq!(start, &Some(next_cursor.clone()));

    let effects = op.next(page(vec![multipart_part_entry(version_id, 3)], None));
    assert!(matches!(effects, Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(op.multipart_parts.len(), 3);
    assert_eq!(op.multipart_parts[0].part_number, 1);
    assert_eq!(op.multipart_parts[1].part_number, 2);
    assert_eq!(op.multipart_parts[2].part_number, 3);
}

#[test]
fn rejects_incomplete_parts() {
    let version_id = Ulid::generate();
    let mut op = ReplicateObjectOperation::new(version_request(version_id));
    let location = materialized_location();

    op.first().unwrap();
    op.next(row(Some(
        materialized_blob_version(&location, None)
            .to_bytes()
            .unwrap()
            .into(),
    )))
    .unwrap();
    op.next(row(Some(location.to_bytes().unwrap().into())))
        .unwrap();
    op.next(row(Some(
        MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: 2,
            composite_hashes: Default::default(),
        }
        .to_bytes()
        .unwrap()
        .into(),
    )))
    .unwrap();

    let effects = op.next(page(vec![multipart_part_entry(version_id, 1)], None));
    assert_eq!(
        effects,
        Err(ReplicateObjectError::PartCountMismatch {
            expected: 2,
            actual: 1,
        })
    );
}

#[test]
fn manifest_includes_generation() {
    let version_id = Ulid::generate();
    let generation = 42;
    let mut op = ReplicateObjectOperation::new(version_request(version_id));
    op.replication_version = Some(ReplicationVersion::Deleted {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        metadata: HashMap::new(),
    });

    op.build_manifest(Some(CurrentVersionPointer::new_with_generation(
        version_id, generation,
    )))
    .unwrap();

    let manifest = op.manifest.expect("manifest built");
    assert!(manifest.current_version);
    assert_eq!(manifest.current_version_generation, Some(generation));
}

#[test]
fn advance_scope_lineage() {
    // A later head must not relabel the durable successor obligation.
    let version_id = Ulid::generate();
    let advance = ReferenceAdvance {
        generation: 42,
        predecessor: Ulid::generate(),
    };
    let mut input = scope_input(ReplicateScopeTarget::Version {
        key: "dir/file.txt".to_string(),
        version_id,
    });
    input.auth_context.path_restrictions = Some(vec![PathRestriction {
        pattern: "/realm/g/group/bucket/dir/file.txt".to_string(),
        permission: Permission::READ,
    }]);
    let scoped_auth = input.auth_context.clone();
    let persisted = reference_cached_metadata();
    let mut scope = ReplicateScopeOperation::new(input).with_reference_advance(advance);
    scope.source_group_id = Some(Ulid::generate());
    let mut sync = reference_sync();
    sync.origin = Some(SyncOrigin {
        relationship_id: sync.relationship_id,
        hop_count: 0,
    });
    scope.sync = Some(sync);
    scope
        .enqueue_version_request(VersionKey::new("bucket", "dir/file.txt", version_id))
        .unwrap();

    let Ok(Next::Call(IoCall::Child(mut operation))) = scope.run_next_replication() else {
        panic!("expected version suboperation")
    };
    assert!(scope.reference_advance.is_none());

    // The child runs as the runner runs it, so it answers storage events.
    let read = |value: Vec<u8>| {
        Event::Storage(StorageEvent::BatchReadResult {
            values: vec![(vec![1u8].into(), Some(value.into()))],
        })
    };
    operation.start();
    let effects = operation.step(read(reference_blob_version().to_bytes().unwrap()));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::BatchRead { reads, .. })]
            if reads[0].0 == BLOB_HEAD_KEYSPACE
    ));
    let newer =
        CurrentVersionPointer::new_with_generation(Ulid::generate(), advance.generation + 1);
    let effects = operation.step(read(newer.to_bytes().unwrap()));
    assert!(matches!(
        effects.as_slice(),
        [effect] if matches!(effect.as_blob(), Some(BlobEffect::OpenConnection { .. }))
    ));

    let effects = operation.step(Event::blob(BlobEvent::ConnectionEstablished {
        stream_id: Ulid::generate(),
    }));
    let Some(BlobEffect::SendMessage { payload, .. }) = effects.first().and_then(Effect::as_blob)
    else {
        panic!("expected manifest message")
    };
    let VersionReplicationMessage::ReferenceAdvance {
        manifest,
        advance: wire_advance,
    } = VersionReplicationMessage::from_bytes(payload).unwrap()
    else {
        panic!("expected reference advance")
    };

    assert!(manifest.current_version);
    assert_eq!(
        manifest.current_version_generation,
        Some(advance.generation)
    );
    assert_eq!(manifest.auth_context, scoped_auth);
    assert_eq!(manifest.writer_auth_context, None);
    assert_eq!(manifest.reference_metadata, Some(persisted));
    assert_eq!(wire_advance, advance);
    assert_eq!(manifest.reference_advance, Some(advance));
}

// A version stored compact leaves with its root's settings: its root record is read first.
#[test]
fn compact_version_hydrated() {
    use aruna_core::keyspaces::ROOT_RECORD_KEYSPACE;
    use aruna_core::structs::storage::distribution::source_root::RootEntry;
    let full = reference_source_binding();
    let (compact, root) = RootEntry::compact(&full).unwrap().unwrap();
    let (now, user) = (SystemTime::now(), test_user_id());
    let stored = BlobVersion::reference(compact, reference_cached_metadata(), now, user, now);
    let mut op = ReplicateObjectOperation::new(version_request(Ulid::generate()))
        .with_sync(reference_sync());
    op.first().unwrap();

    let effects = op.next(row(Some(stored.to_bytes().unwrap().into())));
    let Effect::Storage(StorageEffect::Read { key_space, .. }) = asked(&effects) else {
        panic!("expected the root read, got {effects:?}");
    };
    assert_eq!(*key_space, ROOT_RECORD_KEYSPACE);
    op.next(event_result(Event::Storage(StorageEvent::ReadResult {
        key: vec![2u8].into(),
        value: Some(root.to_bytes().unwrap().into()),
    })))
    .unwrap();

    let Some(ReplicationVersion::Reference { source, .. }) = op.replication_version.as_ref() else {
        panic!("the reference must be kept for its manifest");
    };
    assert_eq!(source, &full);
}

// Normal reference replication carries the stored cap, so repair and snapshot
// transfers cannot hand the target a fresh advance budget.
#[test]
fn manifest_carries_count() {
    let mut op = ReplicateObjectOperation::new(version_request(Ulid::generate()))
        .with_sync(reference_sync());
    op.preserve_reference = true;
    op.replication_version = Some(ReplicationVersion::Reference {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        source: reference_source_binding(),
        cached_metadata: reference_cached_metadata(),
        last_refresh: SystemTime::now(),
        metadata: HashMap::new(),
        advance_count: 5,
    });

    op.build_manifest(None).unwrap();

    assert_eq!(op.manifest.unwrap().reference_advance_count, Some(5));
}

#[test]
fn advance_rejects_nonreference() {
    let advance = ReferenceAdvance {
        generation: 2,
        predecessor: Ulid::generate(),
    };
    let mut materialized = ReplicateObjectOperation::new(version_request(Ulid::generate()))
        .with_sync(reference_sync())
        .with_reference_advance(advance);
    materialized.preserve_reference = true;
    materialized.replication_version = Some(ReplicationVersion::Materialized {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        location: materialized_location(),
        source: None,
        metadata: HashMap::new(),
    });
    assert_eq!(
        materialized.build_manifest(None),
        Err(ReplicateObjectError::InvalidReferenceAdvance)
    );

    materialized.multipart_summary = Some(MultipartObjectSummary {
        checksum_type: MultipartChecksumType::Composite,
        part_count: 0,
        composite_hashes: HashMap::new(),
    });
    assert_eq!(
        materialized.build_manifest(None),
        Err(ReplicateObjectError::InvalidReferenceAdvance)
    );

    let mut deleted = ReplicateObjectOperation::new(version_request(Ulid::generate()))
        .with_sync(reference_sync())
        .with_reference_advance(advance);
    deleted.preserve_reference = true;
    deleted.replication_version = Some(ReplicationVersion::Deleted {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        metadata: HashMap::new(),
    });
    assert_eq!(
        deleted.build_manifest(None),
        Err(ReplicateObjectError::InvalidReferenceAdvance)
    );
}

#[test]
fn manifest_writer_auth() {
    let version_id = Ulid::generate();
    let writer = auth_context();
    let mut op =
        ReplicateObjectOperation::new(version_request(version_id)).with_writer_auth(writer.clone());
    op.replication_version = Some(ReplicationVersion::Deleted {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        metadata: HashMap::new(),
    });

    op.build_manifest(None).unwrap();

    assert_eq!(op.manifest.unwrap().writer_auth_context, Some(writer));
}

#[test]
fn manifest_includes_binding() {
    let version_id = Ulid::generate();
    let source = reference_source_binding();
    let metadata = HashMap::from([("mtime".to_string(), "1753272000.123456789".to_string())]);
    let mut op = ReplicateObjectOperation::new(version_request(version_id));
    op.replication_version = Some(ReplicationVersion::Materialized {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        location: materialized_location(),
        source: Some(source.clone()),
        metadata: metadata.clone(),
    });

    op.build_manifest(None).unwrap();

    let manifest = op.manifest.expect("manifest built");
    assert_eq!(
        manifest.kind,
        aruna_core::structs::storage::replication::ReplicationItemKind::Materialized
    );
    assert_eq!(manifest.source, Some(source));
    assert_eq!(manifest.metadata, metadata);
}

#[test]
fn builds_reference_manifest() {
    let version_id = Ulid::generate();
    let sync = reference_sync();
    let location = materialized_location();
    let source_node_id = sync.source_node_id;
    let relationship_id = sync.relationship_id;
    let created_at = SystemTime::now();
    let mut op = ReplicateObjectOperation::new(version_request(version_id)).with_sync(sync);
    op.replication_version = Some(ReplicationVersion::Materialized {
        created_at,
        created_by: test_user_id(),
        location: location.clone(),
        source: None,
        metadata: HashMap::new(),
    });

    op.build_manifest(None).unwrap();

    let manifest = op.manifest.expect("manifest built");
    assert!(manifest.reference_intent);
    assert!(manifest.blob.is_none());
    assert_eq!(manifest.bucket, "target-bucket");
    assert_eq!(manifest.key, "copied/file.txt");
    assert_eq!(
        manifest.reference_metadata,
        Some(SourceMetadata {
            content_length: location.blob_size,
            content_type: None,
            etag: None,
            last_modified: Some(created_at),
            source_version: None,
            digests: Default::default(),
        })
    );
    // A native version exported as a reference is a fresh binding at the target.
    assert_eq!(manifest.reference_advance_count, Some(0));
    let source = manifest.source.expect("reference binding");
    assert_eq!(source.strategy, StagingStrategy::Reference);
    assert_eq!(source.connector_id, None);
    assert_eq!(source.descriptor.kind, SourceConnectorKind::ArunaNative);
    assert_eq!(source.descriptor.origin_node_id, Some(source_node_id));
    assert_eq!(source.descriptor.source_path, "bucket/dir/file.txt");
    assert_eq!(
        source.descriptor.version_selector.as_deref(),
        Some(format!("version:{version_id}").as_str())
    );
    assert_eq!(
        source.descriptor.public_config.get("relationship_id"),
        Some(&relationship_id.to_string())
    );
}

// The target heads this native source on first read and compares fingerprints,
// so the replicated observation must be the version's, not the location row's.
#[test]
fn observation_matches_head() {
    let version_id = Ulid::generate();
    let location = materialized_location();
    let created_at = SystemTime::now();
    let mut op =
        ReplicateObjectOperation::new(version_request(version_id)).with_sync(reference_sync());
    op.replication_version = Some(ReplicationVersion::Materialized {
        created_at,
        created_by: test_user_id(),
        location: location.clone(),
        source: None,
        metadata: HashMap::new(),
    });

    op.build_manifest(None).unwrap();

    // What the origin's native head reports for a materialized version;
    // source_version is transient and excluded from the fingerprint.
    let head = SourceMetadata {
        content_length: location.blob_size,
        content_type: None,
        etag: None,
        last_modified: Some(created_at),
        source_version: Some(version_id.to_string()),
        digests: Default::default(),
    };
    let replicated = op
        .manifest
        .expect("manifest built")
        .reference_metadata
        .expect("reference observation");
    assert_eq!(
        replicated.observation_fingerprint(),
        head.observation_fingerprint()
    );
    assert_ne!(location.created_at, created_at);
}

#[test]
fn delete_omits_binding() {
    let version_id = Ulid::generate();
    let mut op = ReplicateObjectOperation::new(version_request(version_id));
    op.replication_version = Some(ReplicationVersion::Deleted {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        metadata: HashMap::new(),
    });

    op.build_manifest(None).unwrap();

    let manifest = op.manifest.expect("manifest built");
    assert_eq!(
        manifest.kind,
        aruna_core::structs::storage::replication::ReplicationItemKind::DeleteMarker
    );
    assert_eq!(manifest.source, None);
}

#[test]
fn keeps_reference_deletes() {
    let version_id = Ulid::generate();
    let mut op =
        ReplicateObjectOperation::new(version_request(version_id)).with_sync(reference_sync());
    op.replication_version = Some(ReplicationVersion::Deleted {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        metadata: HashMap::new(),
    });

    op.build_manifest(None).unwrap();

    let manifest = op.manifest.expect("manifest built");
    assert_eq!(manifest.kind, ReplicationItemKind::DeleteMarker);
    assert!(manifest.blob.is_none());
    assert!(manifest.source.is_none());
    assert!(manifest.reference_metadata.is_none());
}

#[test]
fn rejects_unresolved_reference() {
    let version_id = Ulid::generate();
    let source = reference_source_binding();
    let cached_metadata = reference_cached_metadata();
    let created_at = SystemTime::now();
    let created_by = test_user_id();
    let last_refresh = SystemTime::now();
    let mut op = ReplicateObjectOperation::new(version_request(version_id));
    op.replication_version = Some(ReplicationVersion::Reference {
        created_at,
        created_by,
        source,
        cached_metadata,
        last_refresh,
        metadata: HashMap::new(),
        advance_count: 0,
    });

    assert_eq!(
        op.build_manifest(None),
        Err(ReplicateObjectError::UnresolvedReferenceVersion)
    );
}

#[test]
fn preserves_reference_source() {
    let version_id = Ulid::generate();
    let cached_metadata = reference_cached_metadata();
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::OnDemand))
            .with_sync(reference_sync());

    op.first().unwrap();
    let effects = op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )));
    // A preserved reference carries the multipart summary and parts it shares.
    assert!(matches!(
        &effects,
        Ok(Next::Call(IoCall::Read(reads))) if reads[0].0 == OBJECT_METADATA_KEYSPACE
    ));
    let summary = MultipartObjectSummary {
        checksum_type: MultipartChecksumType::Composite,
        part_count: 1,
        composite_hashes: HashMap::new(),
    };
    op.next(row(Some(summary.to_bytes().unwrap().into())))
        .unwrap();
    let effects = op.next(page(vec![multipart_part_entry(version_id, 1)], None));
    assert!(matches!(
        &effects,
        Ok(Next::Call(IoCall::Read(reads))) if reads[0].0 == BLOB_HEAD_KEYSPACE
    ));
    let effects = op.next(row(None));
    assert!(matches!(
        (asked(&effects)).as_blob(),
        Some(BlobEffect::OpenConnection { .. })
    ));
    assert!(matches!(
        op.replication_version,
        Some(ReplicationVersion::Reference { .. })
    ));

    let manifest = op.manifest.expect("manifest built");
    assert!(manifest.blob.is_none());
    assert!(
        manifest
            .multipart
            .is_some_and(|multipart| multipart.parts.len() == 1)
    );
    assert_eq!(manifest.reference_metadata, Some(cached_metadata));
    assert_eq!(
        manifest.source.expect("reference binding").descriptor.kind,
        SourceConnectorKind::ArunaNative
    );
}

#[test]
fn publication_keeps_source() {
    // Members of a set read the external source themselves, never through the coordinator.
    let version_id = Ulid::generate();
    let publication = Publication {
        set_id: Ulid::from_bytes([4; 16]),
        range_id: Ulid::from_bytes([5; 16]),
        revision: 3,
        epoch: aruna_core::structs::storage::distribution::PublicationEpoch(2),
        member_id: Ulid::from_bytes([6; 16]),
        incarnation: 7,
        bytes: false,
    };
    let mut sync = reference_sync();
    sync.distribution = Some(publication.clone());
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::Live))
            .with_sync(sync);
    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();
    op.next(row(None)).unwrap();
    op.next(row(None)).unwrap();
    let manifest = op.manifest.expect("manifest built");
    assert_eq!(manifest.distribution, Some(publication));
    let source = manifest.source.expect("reference binding");
    let mut expected = reference_source_binding();
    expected.connector_id = None;
    assert_eq!(source, expected);
}

#[test]
fn page_matches_single() {
    // A reference page carries exactly the manifest a single delivery of the job sends.
    use crate::replication::page::build::reference_manifest;
    use aruna_core::structs::storage::distribution::OriginalEpoch;
    use aruna_core::structs::storage::replication_queue::BlobJobRecord;
    let version_id = Ulid::generate();
    let publication = Publication {
        set_id: Ulid::from_bytes([4; 16]),
        range_id: Ulid::from_bytes([5; 16]),
        revision: 3,
        epoch: aruna_core::structs::storage::distribution::PublicationEpoch(2),
        member_id: Ulid::from_bytes([6; 16]),
        incarnation: 7,
        bytes: true,
    };
    let request = request_with_mode(version_id, ReplicationMode::Live);
    let input = ReplicateScopeInput {
        bucket: request.bucket.clone(),
        target: ReplicateScopeTarget::Version {
            key: request.key.clone(),
            version_id,
        },
        target_node_id: request.target_node_id,
        auth_context: request.auth_context.clone(),
        replicate_delete_markers: true,
        mode: ReplicationMode::Live,
    };
    let local = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let scope =
        ReplicateScopeOperation::new(input.clone()).with_distribution(publication.clone(), local);
    let mut sync = scope.sync.clone().expect("a publication");
    sync.target_prefix = Some(request.key.clone());
    let version = reference_blob_version()
        .with_epoch(OriginalEpoch(2))
        .with_generation(4);
    let head =
        CurrentVersionPointer::new_with_generation(version_id, 4).with_epoch(OriginalEpoch(2));
    let group_id = request.source_group_id;
    let mut op = ReplicateObjectOperation::new(request).with_sync(sync);
    op.first().unwrap();
    op.next(row(Some(version.to_bytes().unwrap().into())))
        .unwrap();
    op.next(row(None)).unwrap();
    op.next(row(Some(head.to_bytes().unwrap().into()))).unwrap();
    let single = op.manifest.expect("manifest built");
    let job = BlobJobRecord::new(input, Some(false), 0, Ulid::generate());
    let paged = reference_manifest(&job, version, Some(&head), group_id, &publication);
    assert_eq!(paged, Some(single));
}

#[test]
fn publication_keeps_key() {
    let mut sync = reference_sync();
    sync.target_prefix = None;
    assert_eq!(target_key(&sync, "/a/b").as_deref(), Some("a/b"));
    sync.distribution = Some(Publication {
        set_id: Ulid::from_bytes([4; 16]),
        range_id: Ulid::from_bytes([5; 16]),
        revision: 3,
        epoch: aruna_core::structs::storage::distribution::PublicationEpoch(2),
        member_id: Ulid::from_bytes([6; 16]),
        incarnation: 7,
        bytes: true,
    });
    assert_eq!(target_key(&sync, "/a/b").as_deref(), Some("/a/b"));
}

#[test]
fn records_name_set() {
    // A record-only member learns which set's holders keep the bytes it may fetch later.
    let set_id = Ulid::from_bytes([4; 16]);
    let mut sync = reference_sync();
    sync.distribution = Some(Publication {
        set_id,
        range_id: Ulid::from_bytes([5; 16]),
        revision: 3,
        epoch: aruna_core::structs::storage::distribution::PublicationEpoch(2),
        member_id: Ulid::from_bytes([6; 16]),
        incarnation: 7,
        bytes: false,
    });
    let op = ReplicateObjectOperation::new(version_request(Ulid::generate())).with_sync(sync);
    let binding = op.reference_binding(op.sync.as_ref().unwrap());
    assert_eq!(
        binding.descriptor.public_config.get(NATIVE_SET_ID),
        Some(&set_id.to_string())
    );
    assert!(
        !binding
            .descriptor
            .public_config
            .contains_key(NATIVE_RELATIONSHIP_ID)
    );
}

#[test]
fn stale_reference_skips() {
    let version_id = Ulid::generate();
    let mut sync = reference_sync();
    sync.reference_intent = false;
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::OnDemand))
            .with_sync(sync);

    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::new(),
        path: "ref/file.txt".to_string(),
        version: None,
    };
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(access)),
        },
    )))
    .unwrap();
    op.next(plain_settings()).unwrap();
    let mut stale = reference_cached_metadata();
    stale.etag = Some("etag-2".to_string());
    let effects = op.next(event_result(Event::staging(
        StagingSourceEvent::HeadResult { metadata: stale },
    )));

    assert_eq!(
        effects,
        Ok(Next::Done(ReplicationSuboperationResult::Skipped))
    );
}

#[test]
fn read_drift_skips() {
    let version_id = Ulid::generate();
    let mut sync = reference_sync();
    sync.reference_intent = false;
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::OnDemand))
            .with_sync(sync);

    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::new(),
        path: "ref/file.txt".to_string(),
        version: None,
    };
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(access)),
        },
    )))
    .unwrap();
    op.next(plain_settings()).unwrap();
    let metadata = reference_cached_metadata();
    op.next(event_result(Event::staging(
        StagingSourceEvent::HeadResult {
            metadata: metadata.clone(),
        },
    )))
    .unwrap();
    op.next(row(None)).unwrap();
    load_routing(&mut op).unwrap();

    let mut stale = metadata;
    stale.etag = Some("etag-2".to_string());
    let effects = op.next(event_result(Event::staging(
        StagingSourceEvent::ReadResult {
            metadata: stale,
            stream: BackendStream::new(stream::empty::<Result<Bytes, std::io::Error>>()),
        },
    )));

    assert_eq!(
        effects,
        Ok(Next::Done(ReplicationSuboperationResult::Skipped))
    );
}

// A delivery row with an unchanged fingerprint ends live replication, while a backfill goes on
// to materialize the reference and ask the target, which may have lost its copy.
#[test]
fn backfill_asks_target() {
    let delivered = |mode| {
        let mut sync = reference_sync();
        sync.reference_intent = false;
        let request = request_with_mode(Ulid::generate(), mode);
        let mut op = ReplicateObjectOperation::new(request).with_sync(sync);
        op.first().unwrap();
        op.next(row(Some(
            reference_blob_version().to_bytes().unwrap().into(),
        )))
        .unwrap();
        let access = ResolvedSourceAccess::OpenDal {
            kind: SourceConnectorKind::Http,
            config: HashMap::new(),
            path: "ref/file.txt".to_string(),
            version: None,
        };
        op.next(event_result(Event::SubOperation(
            SubOperationEvent::VersionAccessResolved {
                result: Box::new(Ok(access)),
            },
        )))
        .unwrap();
        op.next(plain_settings()).unwrap();
        let metadata = reference_cached_metadata();
        let handling = ReferenceHandling::Materialize;
        let fingerprint = reference_fingerprint(&metadata, handling).unwrap();
        let state = op.next(event_result(Event::staging(
            StagingSourceEvent::HeadResult { metadata },
        )));
        assert!(matches!(&state, Ok(Next::Call(IoCall::Read(_)))));
        op.next(row(Some(fingerprint.to_vec().into())))
    };

    assert_eq!(
        delivered(ReplicationMode::Live),
        Ok(Next::Done(ReplicationSuboperationResult::Skipped))
    );
    // The routing load that leads to reading the source and negotiating with the target.
    assert!(matches!(
        delivered(ReplicationMode::OnDemand),
        Ok(Next::Call(IoCall::Child(_)))
    ));
}

// A source without validators is still materialized when recorded digests check the write.
#[test]
fn unknown_digest_matches() {
    use aruna_core::structs::checksum::ChecksumAlgorithm;
    use aruna_core::structs::execution::source_access::{DigestOrigin, DigestScope, SourceDigest};
    let mut cached = reference_cached_metadata();
    cached.etag = None;
    cached.last_modified = None;
    let mut op = ReplicateObjectOperation::new(version_request(Ulid::generate()));
    let reference = |cached_metadata: SourceMetadata| ReplicationVersion::Reference {
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        source: reference_source_binding(),
        cached_metadata,
        last_refresh: SystemTime::UNIX_EPOCH,
        metadata: HashMap::new(),
        advance_count: 0,
    };
    op.replication_version = Some(reference(cached.clone()));
    let unknown = Ok(ObservationMatch::Unknown);
    assert_eq!(op.reference_matches(&cached), unknown);

    cached.digests.insert(
        ChecksumAlgorithm::Sha256,
        SourceDigest {
            digest: vec![1; 32],
            scope: DigestScope::FullObject,
            origin: DigestOrigin::Manifest,
        },
    );
    op.replication_version = Some(reference(cached.clone()));
    assert_eq!(op.reference_matches(&cached), Ok(ObservationMatch::Same));
}

#[test]
fn reference_versions_skipped() {
    let version_id = Ulid::generate();
    let mut op = ReplicateObjectOperation::new(version_request(version_id));

    op.first().unwrap();
    let effects = op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )));

    assert_eq!(
        effects,
        Ok(Next::Done(ReplicationSuboperationResult::Skipped))
    );
}

#[test]
fn fails_unreadable_rules() {
    // An unreadable bucket record must fail the write, not reroute it to the node default.
    let mut op = ReplicateObjectOperation::new(request_with_mode(
        Ulid::generate(),
        ReplicationMode::OnDemand,
    ));
    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(ResolvedSourceAccess::OpenDal {
                kind: SourceConnectorKind::Http,
                config: HashMap::new(),
                path: "ref/file.txt".to_string(),
                version: None,
            })),
        },
    )))
    .unwrap();
    op.next(plain_settings()).unwrap();
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::GroupRoutingLoaded {
            result: Box::new(Ok(GroupRoutingInputs::default())),
        },
    )))
    .unwrap();

    let turn = op.next(row(Some(vec![0xff].into())));

    assert!(matches!(
        turn,
        Err(ReplicateObjectError::BucketRulesFailed(_))
    ));
}

#[test]
fn reference_materializes_first() {
    let version_id = Ulid::generate();
    let original_source = Some(reference_source_binding());
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::OnDemand));

    op.first().unwrap();
    let effects = op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )));
    assert!(matches!(effects, Ok(Next::Call(IoCall::Child(_)))));

    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::from([("endpoint".to_string(), "https://example.org".to_string())]),
        path: "ref/file.txt".to_string(),
        version: None,
    };
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(access.clone())),
        },
    )))
    .unwrap();
    let effects = op.next(plain_settings());
    assert!(matches!(effects, Ok(Next::Call(IoCall::Child(_)))));
    let effects = load_routing(&mut op);
    assert!(
        matches!((asked(&effects)).as_staging(), Some(StagingSourceEffect::Read { access: emitted, range, expected })
            if emitted == &access && range.is_none()
                && expected.as_ref() == Some(&reference_cached_metadata()))
    );

    let effects = op.next(event_result(Event::staging(
        StagingSourceEvent::ReadResult {
            metadata: reference_cached_metadata(),
            stream: BackendStream::new(stream::iter(vec![Ok::<Bytes, std::io::Error>(
                Bytes::from_static(b"abc"),
            )])),
        },
    )));
    assert!(
        matches!((asked(&effects)).as_blob(), Some(BlobEffect::Write { bucket, key, .. })
            if bucket == "bucket" && key == "dir/file.txt")
    );

    let effects = op.next(blob(BlobEvent::WriteFinished {
        location: materialized_location(),
    }));
    assert!(matches!(
        &effects,
        Ok(Next::Call(IoCall::Read(reads))) if reads[0].0 == OBJECT_METADATA_KEYSPACE
    ));
    assert!(matches!(
        op.replication_version.as_ref(),
        Some(ReplicationVersion::Materialized { .. })
    ));
    assert!(matches!(
        op.replication_version.as_ref(),
        Some(ReplicationVersion::Materialized { source, .. }) if source.as_ref() == original_source.as_ref()
    ));

    op.build_manifest(None).unwrap();
    assert_eq!(op.manifest.as_ref().unwrap().source, original_source);
}

#[test]
fn cleanup_deletes_blob() {
    // A materialization that fails after the backend wrote data must still
    // surrender that location, or the partial blob leaks.
    let mut op = ReplicateObjectOperation::new(request_with_mode(
        Ulid::generate(),
        ReplicationMode::OnDemand,
    ));

    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(ResolvedSourceAccess::OpenDal {
                kind: SourceConnectorKind::Http,
                config: HashMap::from([(
                    "endpoint".to_string(),
                    "https://example.org".to_string(),
                )]),
                path: "ref/file.txt".to_string(),
                version: None,
            })),
        },
    )))
    .unwrap();
    op.next(plain_settings()).unwrap();
    load_routing(&mut op).unwrap();
    op.next(event_result(Event::staging(
        StagingSourceEvent::ReadResult {
            metadata: reference_cached_metadata(),
            stream: BackendStream::new(stream::iter(vec![Ok::<Bytes, std::io::Error>(
                Bytes::from_static(b"abc"),
            )])),
        },
    )))
    .unwrap();

    let temp_location = materialized_location();
    let effects = op.next(blob(BlobEvent::Error(BlobError::WriteCleanup {
        location: temp_location.clone(),
        message: "backend writer failed".to_string(),
    })));

    assert!(effects.is_err());
    let delete = Effect::blob(BlobEffect::Delete {
        location: temp_location,
    });
    assert_eq!(op.abort(), vec![delete.into()]);
}

#[test]
fn encrypted_source_refused() {
    let version_id = Ulid::generate();
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::OnDemand));

    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();

    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::from([("endpoint".to_string(), "https://example.org".to_string())]),
        path: "ref/file.txt".to_string(),
        version: None,
    };
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(access)),
        },
    )))
    .unwrap();
    // The source bucket encrypts: nothing of the reference is read or written here.
    let settings = aruna_core::structs::storage::encryption::BucketEncryption {
        mode: aruna_core::structs::storage::encryption::EncryptionMode::VaultLocked,
        bucket_id: Some(Ulid::from_parts(77, 77)),
        key_generation: 1,
        ..Default::default()
    };
    let effects = op.next(row(Some(settings.to_bytes().unwrap().into())));
    assert_eq!(effects, Err(ReplicateObjectError::EncryptedVersion));
}

#[test]
fn reference_cleans_blob() {
    let version_id = Ulid::generate();
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::OnDemand));

    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();

    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::from([("endpoint".to_string(), "https://example.org".to_string())]),
        path: "ref/file.txt".to_string(),
        version: None,
    };
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(access)),
        },
    )))
    .unwrap();
    op.next(plain_settings()).unwrap();
    load_routing(&mut op).unwrap();
    op.next(event_result(Event::staging(
        StagingSourceEvent::ReadResult {
            metadata: reference_cached_metadata(),
            stream: BackendStream::new(stream::iter(vec![Ok::<Bytes, std::io::Error>(
                Bytes::from_static(b"abc"),
            )])),
        },
    )))
    .unwrap();

    let temp_location = materialized_location();
    op.next(blob(BlobEvent::WriteFinished {
        location: temp_location.clone(),
    }))
    .unwrap();
    op.next(row(None)).unwrap();
    op.next(row(None)).unwrap();
    op.next(blob(BlobEvent::ConnectionEstablished {
        stream_id: Ulid::generate(),
    }))
    .unwrap();
    op.next(blob(BlobEvent::MessageSent {
        stream_id: op.stream_id.expect("stream id available"),
    }))
    .unwrap();

    let negotiation = VersionReplicationMessage::VersionNegotiationResponse(
        ReplicationNegotiationResult::NeedBlobVersion,
    )
    .to_bytes()
    .unwrap();
    op.next(blob(BlobEvent::MessageReceived {
        stream_id: op.stream_id.expect("stream id available"),
        payload: negotiation.clone(),
    }))
    .unwrap();
    // The source bucket has no encryption settings, so the transfer goes ahead.
    let effects = op.next(row(None));
    assert!(matches!(
        (asked(&effects)).as_blob(),
        Some(BlobEffect::Replicate { .. })
    ));
    op.next(blob(BlobEvent::ReplicationFinished {
        location: temp_location.clone(),
    }))
    .unwrap();

    let apply_complete = VersionReplicationMessage::VersionApplyComplete
        .to_bytes()
        .unwrap();
    let effects = op.next(blob(BlobEvent::MessageReceived {
        stream_id: op.stream_id.expect("stream id available"),
        payload: apply_complete,
    }));

    assert_eq!(op.state, ReplicateObjectState::CleanupReferenceBlob);
    let delete = Effect::blob(BlobEffect::Delete {
        location: temp_location,
    });
    assert_eq!(asked(&effects), &delete);
    assert_eq!(
        op.result,
        ReplicationSuboperationResult::ReplicatedBytes(42)
    );
}

/// An on-demand reference waiting for its source read.
fn reading_reference(version_id: Ulid) -> ReplicateObjectOperation {
    let mut op =
        ReplicateObjectOperation::new(request_with_mode(version_id, ReplicationMode::OnDemand));
    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::new(),
        path: "ref/file.txt".to_string(),
        version: None,
    };
    op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Ok(access)),
        },
    )))
    .unwrap();
    op.next(plain_settings()).unwrap();
    load_routing(&mut op).unwrap();
    op
}

#[test]
fn read_error_retries() {
    let version_id = Ulid::generate();
    let mut failed = reading_reference(version_id);
    let error = StagingSourceError::NotFound;
    let effects = failed.next(event_result(Event::staging(StagingSourceEvent::Error {
        error,
    })));
    assert_eq!(effects, Err(ReplicationError::ReplicationFailed.into()));

    // The next attempt reads the restored source and writes its bytes.
    let mut restored = reading_reference(version_id);
    let effects = restored.next(event_result(Event::staging(
        StagingSourceEvent::ReadResult {
            metadata: reference_cached_metadata(),
            stream: BackendStream::new(stream::empty::<Result<Bytes, std::io::Error>>()),
        },
    )));
    assert!(matches!(
        (asked(&effects)).as_blob(),
        Some(BlobEffect::Write { .. })
    ));
}

#[test]
fn missing_validator_retries() {
    let mut op = reading_reference(Ulid::from_parts(5, 5));
    let mut metadata = reference_cached_metadata();
    metadata.etag = None;
    let read = StagingSourceEvent::ReadResult {
        metadata,
        stream: BackendStream::new(stream::empty::<Result<Bytes, std::io::Error>>()),
    };
    let result = op.next(event_result(Event::staging(read)));
    assert_eq!(result, Err(ReplicationError::ReplicationFailed.into()));
}

#[test]
fn changed_source_fails() {
    let mut op = reading_reference(Ulid::generate());
    let mut changed = reference_cached_metadata();
    changed.etag = Some("etag-2".to_string());
    let effects = op.next(event_result(Event::staging(
        StagingSourceEvent::ReadResult {
            metadata: changed,
            stream: BackendStream::new(stream::empty::<Result<Bytes, std::io::Error>>()),
        },
    )));

    assert_eq!(effects, Err(ReplicateObjectError::SourceChanged));
    let failure = ReplicateObjectError::SourceChanged.failure_category();
    assert_eq!(failure, ReplicationFailure::SourceVersionMissing);
}

#[test]
fn access_error_retries() {
    let mut op = ReplicateObjectOperation::new(request_with_mode(
        Ulid::generate(),
        ReplicationMode::OnDemand,
    ));
    op.first().unwrap();
    op.next(row(Some(
        reference_blob_version().to_bytes().unwrap().into(),
    )))
    .unwrap();
    let effects = op.next(event_result(Event::SubOperation(
        SubOperationEvent::VersionAccessResolved {
            result: Box::new(Err(SourceResolutionError::NotFound)),
        },
    )));
    assert_eq!(effects, Err(ReplicationError::ReplicationFailed.into()));
}

#[test]
fn missing_version_fails() {
    let target = ReplicateScopeTarget::Version {
        key: "dir/file.txt".to_string(),
        version_id: Ulid::generate(),
    };
    let missing = |mode| {
        let mut input = scope_input(target.clone());
        input.mode = mode;
        let mut op = ReplicateScopeOperation::new(input);
        op.first().unwrap();
        op.next(row(Some(bucket_info().to_bytes().unwrap().into())))
            .unwrap();
        op.next(row(None))
    };
    let error = ReplicateScopeError::VersionNotFound;
    assert_eq!(error.failure(), ReplicationFailure::SourceVersionMissing);
    assert_eq!(missing(ReplicationMode::OnDemand), Err(error));
    // A live job for a version that is gone still ends without work.
    assert!(matches!(
        missing(ReplicationMode::Live),
        Ok(Next::Done(result)) if result.failed == 0
    ));
}

#[test]
fn delivered_version_skips() {
    let mut op = ReplicateObjectOperation::new(request_with_mode(
        Ulid::generate(),
        ReplicationMode::OnDemand,
    ));
    let location = materialized_location();
    op.replication_version = Some(ReplicationVersion::Materialized {
        created_at: SystemTime::now(),
        created_by: test_user_id(),
        location: location.clone(),
        source: Some(reference_source_binding()),
        metadata: HashMap::new(),
    });
    op.build_manifest(None).unwrap();
    op.cleanup_reference_blob = Some(location.clone());
    let stream_id = Ulid::generate();
    op.stream_id = Some(stream_id);
    op.state = ReplicateObjectState::AwaitNegotiation;

    let payload = VersionReplicationMessage::VersionNegotiationResponse(
        ReplicationNegotiationResult::AlreadyReplicatedVersion,
    )
    .to_bytes()
    .unwrap();
    let effects = op.next(blob(BlobEvent::MessageReceived { stream_id, payload }));

    let delete = Effect::blob(BlobEffect::Delete { location });
    assert_eq!(asked(&effects), &delete);
    assert_eq!(op.result, ReplicationSuboperationResult::Skipped);
}

/// Encrypted copies: the source decides after the target's answer and its own settings.
mod sealed {
    use super::*;
    use aruna_core::errors::BlobError;
    use aruna_core::structs::storage::blob::ArchiveKey;
    use aruna_core::structs::storage::encryption::{
        BucketEncryption, BucketKeyError, BucketKeyRef, EncryptionMode, ReadLease, SealPlan,
    };
    use aruna_core::structs::storage::format::PithosLayout;
    use std::sync::Arc;

    fn source_key() -> BucketKeyRef {
        BucketKeyRef::new(Ulid::from_parts(70, 70), 2)
    }

    fn target_plan() -> SealPlan {
        SealPlan {
            key: BucketKeyRef::new(Ulid::from_parts(71, 71), 1),
            public_key: [5; 32],
            cipher: Default::default(),
            block_keys: Default::default(),
            storage_generation: 4,
        }
    }

    fn sealed_location() -> BackendLocation {
        let mut location = materialized_location();
        let layout = PithosLayout {
            stored_size: 99,
            metadata_digest: [3; 32],
            storage_generation: 1,
        };
        location.format = StoredFormat::pithos(layout, source_key());
        location
    }

    fn encrypting() -> IoResult {
        let settings = BucketEncryption {
            mode: EncryptionMode::VaultLocked,
            bucket_id: Some(source_key().bucket_id),
            key_generation: source_key().generation,
            ..Default::default()
        };
        row(Some(settings.to_bytes().unwrap().into()))
    }

    /// An operation that sent the manifest of `location` and waits for the target's answer.
    fn negotiating(location: BackendLocation, plaintext: bool) -> ReplicateObjectOperation {
        let version_id = Ulid::generate();
        let mut op =
            ReplicateObjectOperation::new(version_request(version_id)).with_plaintext(plaintext);
        op.replication_version = Some(ReplicationVersion::Materialized {
            created_at: SystemTime::now(),
            created_by: test_user_id(),
            location,
            source: None,
            metadata: HashMap::new(),
        });
        op.build_manifest(None).unwrap();
        op.stream_id = Some(Ulid::generate());
        op.state = ReplicateObjectState::AwaitNegotiation;
        op
    }

    fn answer(op: &mut ReplicateObjectOperation, result: ReplicationNegotiationResult) {
        let payload = VersionReplicationMessage::VersionNegotiationResponse(result)
            .to_bytes()
            .unwrap();
        let stream_id = op.stream_id.unwrap();
        let effects = op.next(blob(BlobEvent::MessageReceived { stream_id, payload }));
        assert!(matches!(
            &effects,
        Ok(Next::Call(IoCall::Read(reads))) if reads[0].0 == aruna_core::keyspaces::BUCKET_ENCRYPTION_KEYSPACE
        ));
    }

    fn admitted(key: BucketKeyRef, location: &BackendLocation) -> IoResult {
        let lease = ReadLease::new(key, ArchiveKey::of(location), Ulid::nil(), Arc::new(()));
        blob(BlobEvent::ReadAdmitted { lease })
    }

    #[test]
    fn plain_target_refused() {
        // Without a permitted plaintext request no byte of an encrypted source leaves.
        for result in [
            ReplicationNegotiationResult::NeedBlobVersion,
            ReplicationNegotiationResult::NeedVersionOnly,
        ] {
            let mut op = negotiating(sealed_location(), false);
            answer(&mut op, result);
            let error = op.next(encrypting()).unwrap_err();
            assert_eq!(error, ReplicateObjectError::PlaintextRefused);
            let stream_id = op.stream_id.unwrap();
            let close = Effect::blob(BlobEffect::CloseConnection { stream_id });
            assert_eq!(op.abort(), vec![close.into()]);
            assert_eq!(
                error.failure_category(),
                ReplicationFailure::PlaintextRefused
            );
        }
    }

    #[test]
    fn plaintext_copy_leased() {
        // A holder's plaintext request decrypts under a lease on today's path.
        let location = sealed_location();
        let mut op = negotiating(location.clone(), true);
        answer(&mut op, ReplicationNegotiationResult::NeedBlobVersion);
        let effects = op.next(encrypting());
        assert!(
            matches!((asked(&effects)).as_blob(), Some(BlobEffect::AdmitRead { key, .. }) if *key == source_key())
        );
        let effects = op.next(admitted(source_key(), &location));
        assert!(matches!(
            (asked(&effects)).as_blob(),
            Some(BlobEffect::ReplicateLeased { regrant: None, .. })
        ));
    }

    #[test]
    fn metadata_needs_admission() {
        let location = sealed_location();
        let mut op = negotiating(location.clone(), true);
        answer(&mut op, ReplicationNegotiationResult::NeedVersionOnly);
        let effects = op.next(encrypting());
        assert!(matches!(
            (asked(&effects)).as_blob(),
            Some(BlobEffect::AdmitRead { .. })
        ));
        let effects = op.next(admitted(source_key(), &location));
        let Some(BlobEffect::SendMessage { payload, .. }) = asked(&effects).as_blob() else {
            panic!("source approval missing");
        };
        assert_eq!(
            VersionReplicationMessage::from_bytes(payload).unwrap(),
            VersionReplicationMessage::VersionApplyApproved
        );
        let stream_id = op.stream_id.unwrap();
        let effects = op.next(blob(BlobEvent::MessageSent { stream_id }));
        assert!(matches!(
            (asked(&effects)).as_blob(),
            Some(BlobEffect::ReadMessage { .. })
        ));
    }

    #[test]
    fn sealed_target_regrants() {
        // An encrypting target gets the archive granted to its own key.
        let location = sealed_location();
        let mut op = negotiating(location.clone(), false);
        answer(
            &mut op,
            ReplicationNegotiationResult::NeedSealedBlob(target_plan()),
        );
        op.next(encrypting()).unwrap();
        let effects = op.next(admitted(source_key(), &location));
        assert!(
            matches!((asked(&effects)).as_blob(), Some(BlobEffect::ReplicateLeased { regrant: Some(plan), object: None, .. })
                if **plan == target_plan())
        );
    }

    #[test]
    fn object_key_regrants() {
        // The target's own object key is the only object recipient; the source key is not sent.
        let location = sealed_location();
        let mut op = negotiating(location.clone(), false);
        let result = ReplicationNegotiationResult::NeedAbeBlob(target_plan(), [8; 32]);
        answer(&mut op, result);
        op.next(encrypting()).unwrap();
        let effects = op.next(admitted(source_key(), &location));
        assert!(
            matches!((asked(&effects)).as_blob(), Some(BlobEffect::ReplicateLeased {
                regrant: Some(plan),
                object: Some([8, ..]),
                ..
            }) if **plan == target_plan())
        );
    }

    #[test]
    fn locked_source_waits() {
        // A locked source key ends the item without an error; its job parks.
        let location = sealed_location();
        let mut op = negotiating(location, false);
        answer(
            &mut op,
            ReplicationNegotiationResult::NeedSealedBlob(target_plan()),
        );
        op.next(encrypting()).unwrap();
        let locked = BlobError::BucketKey(BucketKeyError::Locked(source_key().bucket_id));
        let effects = op.next(blob(BlobEvent::Error(locked)));
        assert!(matches!(
            (asked(&effects)).as_blob(),
            Some(BlobEffect::CloseConnection { .. })
        ));
        let stream_id = op.stream_id.unwrap();
        assert_eq!(
            op.next(blob(BlobEvent::ConnectionClosed { stream_id })),
            Ok(Next::Done(ReplicationSuboperationResult::AwaitingKey(
                source_key()
            )))
        );
    }

    #[test]
    fn sealed_by_target() {
        // A plain bucket sends plaintext to an encrypting target, which seals it itself.
        let mut op = negotiating(materialized_location(), false);
        answer(
            &mut op,
            ReplicationNegotiationResult::NeedSealedBlob(target_plan()),
        );
        let effects = op.next(plain_settings());
        assert!(matches!(
            (asked(&effects)).as_blob(),
            Some(BlobEffect::Replicate { .. })
        ));
    }

    #[test]
    fn pending_source_waits() {
        // A pending source version waits for its key before any connection opens.
        let location = sealed_location();
        let archive = ArchiveKey::of(&location);
        let pending = BlobVersion::pending(archive, SystemTime::now(), test_user_id(), None);
        let mut op = ReplicateObjectOperation::new(version_request(Ulid::generate()));
        op.first().unwrap();
        let effects = op.next(row(Some(pending.to_bytes().unwrap().into())));
        assert!(matches!(
            &effects,
        Ok(Next::Call(IoCall::Read(reads))) if reads[0].0 == aruna_core::keyspaces::PENDING_LOCATION_KEYSPACE
        ));
        let effects = op.next(row(Some(location.to_bytes().unwrap().into())));
        assert!(matches!(
            (asked(&effects)).as_blob(),
            Some(BlobEffect::AdmitRead { .. })
        ));
        let locked = BlobError::BucketKey(BucketKeyError::Locked(source_key().bucket_id));
        assert_eq!(
            op.next(blob(BlobEvent::Error(locked))),
            Ok(Next::Done(ReplicationSuboperationResult::AwaitingKey(
                source_key()
            )))
        );
    }

    #[test]
    fn scope_collects_waits() {
        let mut op = ReplicateScopeOperation::new(scope_input(ReplicateScopeTarget::Bucket));
        op.state = ReplicateScopeState::RunVersionReplication;
        let result = Ok(ReplicationSuboperationResult::AwaitingKey(source_key()));
        op.accept_item(result).unwrap();
        assert_eq!(op.result.awaiting, vec![source_key()]);
        assert_eq!(op.result.failed, 0);
    }
}
