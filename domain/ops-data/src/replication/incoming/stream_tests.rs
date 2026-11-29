//! Tests peer admission and the request policy of inbound bao streams against a real store.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};

use aruna_core::document::DocumentTarget;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::execution::staging::{
    PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
};
use aruna_core::structs::identity::auth::PathRestriction;
use aruna_core::user::id::UserId;
use aruna_storage::storage::memory::MemoryStorage;
use tempfile::tempdir;

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::storage::replication_queue::ReferenceAdvance;
use aruna_runner::driver::{DriverContext, drive};

async fn bao_peer_admitted(
    context: &DriverContext,
    realm_id: RealmId,
    local: NodeId,
    peer: NodeId,
) -> Option<BaoAdmission> {
    let admission = BaoAdmissionOperation::new(realm_id, local, peer);
    drive(admission, context).await.unwrap()
}

async fn manifest_policy(
    context: &DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
    manifest: &VersionReplicationManifest,
) -> Result<ManifestPaths, StreamPolicyError> {
    drive(
        ManifestPolicyOperation::new(realm_id, node_id, manifest),
        context,
    )
    .await
}

async fn bao_policy(
    context: &DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
    request: &BaoReadRequest,
) -> Result<ReadPolicy, StreamPolicyError> {
    drive(
        ReadPolicyOperation::new(realm_id, node_id, request),
        context,
    )
    .await
}

fn peer_stream() -> BaoPeerStream {
    BaoPeerStream {
        realm_id: RealmId::from_bytes([1; 32]),
        local_node: iroh::SecretKey::from_bytes(&[2; 32]).public(),
        peer: iroh::SecretKey::from_bytes(&[3; 32]).public(),
        stream_id: Ulid::from_bytes([4; 16]),
    }
}

fn serve(admission: BaoAdmission, message: &VersionReplicationMessage) -> ServeBaoOperation {
    let payload = message.to_bytes().unwrap();
    let limits = RoCrateLimits::default();
    ServeBaoOperation::new(
        peer_stream(),
        admission,
        payload,
        NodeRouting::default(),
        &limits,
    )
}

fn key_request(realm_id: RealmId) -> VersionReplicationMessage {
    VersionReplicationMessage::VersionKeyRequest {
        realm_id,
        set_id: Ulid::from_bytes([5; 16]),
        version_id: Ulid::from_bytes([6; 16]),
    }
}

fn is_close(turn: &StreamTurn) -> bool {
    let Ok(Next::Call(IoCall::Effect(effect))) = turn else {
        return false;
    };
    matches!(
        effect.as_ref().as_blob(),
        Some(BlobEffect::CloseConnection { .. })
    )
}

fn connection_closed() -> IoResult {
    let stream_id = peer_stream().stream_id;
    let event = Event::blob(BlobEvent::ConnectionClosed { stream_id });
    IoResult::Event(Box::new(event))
}

#[test]
fn device_lookup_refused() {
    let message = key_request(peer_stream().realm_id);
    let mut op = serve(BaoAdmission::DeviceRead, &message);
    assert!(is_close(&op.first()));
    assert_eq!(op.next(connection_closed()), Ok(Next::Done(())));
}

#[test]
fn foreign_lookup_refused() {
    let message = key_request(RealmId::from_bytes([9; 32]));
    let mut op = serve(BaoAdmission::Infra, &message);
    assert!(is_close(&op.first()));
}

#[test]
fn unreadable_payload_refused() {
    let limits = RoCrateLimits::default();
    let mut op = ServeBaoOperation::new(
        peer_stream(),
        BaoAdmission::Infra,
        vec![0xff; 3],
        NodeRouting::default(),
        &limits,
    );
    assert!(is_close(&op.first()));
}

#[test]
fn failed_lookup_answers() {
    let lookup = SetLookup::Key {
        set_id: Ulid::from_bytes([5; 16]),
        version_id: Ulid::from_bytes([6; 16]),
    };
    let mut op = AnswerLookupOperation::new(peer_stream().stream_id, lookup);
    op.first().unwrap();
    let failed: Result<Option<String>, ResolveError> = Err(IoError::Unfinished.into());
    let sent = op.next(IoResult::Child(ChildOutcome::new(failed))).unwrap();
    let Next::Call(IoCall::Effect(effect)) = sent else {
        panic!("the lookup answers");
    };
    let Ok(BlobEffect::SendMessage { payload, .. }) = (*effect).into_blob() else {
        panic!("the lookup sends its answer");
    };
    assert_eq!(
        VersionReplicationMessage::from_bytes(&payload).unwrap(),
        VersionReplicationMessage::VersionKeyResponse(None)
    );
    let stream_id = peer_stream().stream_id;
    let event = Event::blob(BlobEvent::MessageSent { stream_id });
    assert!(is_close(&op.next(IoResult::Event(Box::new(event)))));
}

#[test]
fn failed_content_closes() {
    let lookup = SetLookup::Content {
        set_id: Ulid::from_bytes([5; 16]),
        identity: [7; 32],
    };
    let mut op = AnswerLookupOperation::new(peer_stream().stream_id, lookup);
    op.first().unwrap();
    let failed: Result<ContentPage, ResolveError> = Err(IoError::Unfinished.into());
    assert!(is_close(
        &op.next(IoResult::Child(ChildOutcome::new(failed)))
    ));
}

#[test]
fn failed_policy_closes() {
    let request = BaoReadRequest {
        auth_context: AuthContext::anonymous(peer_stream().realm_id),
        realm_id: peer_stream().realm_id,
        target: BaoReadTarget::Blake3([8; 32]),
        expected_blake3: None,
        metadata_only: false,
        destination: None,
        known_refs: Vec::new(),
        range: None,
        disallow_encrypted: false,
    };
    let mut op = AnswerReadOperation::new(peer_stream(), request);
    op.first().unwrap();
    let failed: Result<ReadPolicy, StreamPolicyError> = Err(policy_failed("unavailable"));
    assert!(is_close(
        &op.next(IoResult::Child(ChildOutcome::new(failed)))
    ));
}

#[test]
fn unreadable_config_refuses() {
    let stream = peer_stream();
    let mut op = BaoAdmissionOperation::new(stream.realm_id, stream.local_node, stream.peer);
    op.first().unwrap();
    let failed: Result<RealmConfigDocument, GetConfigError> = Err(IoError::Unfinished.into());
    let answer = op.next(IoResult::Child(ChildOutcome::new(failed)));
    assert_eq!(answer, Ok(Next::Done(None)));
}

#[tokio::test]
async fn rejects_foreign_peer() {
    // The blob replication plane must refuse peers that are unknown or not
    // sync-eligible before any manifest is read.
    let storage = MemoryStorage::open();
    let realm_id = aruna_core::structs::identity::realm::RealmId::from_bytes([3u8; 32]);
    let server = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let user = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let mut config = aruna_core::structs::identity::realm::RealmConfigDocument::default_for_realm(
        realm_id,
        Vec::new(),
    );
    config.ensure_node(
        server,
        aruna_core::structs::identity::realm::RealmNodeKind::Server,
    );
    config.ensure_node(
        user,
        aruna_core::structs::identity::realm::RealmNodeKind::User {
            owner: aruna_core::user::id::UserId::nil(realm_id),
        },
    );
    let actor = aruna_core::structs::identity::auth::Actor {
        node_id: server,
        user_id: aruna_core::user::id::UserId::nil(realm_id),
        realm_id,
    };
    let target = DocumentTarget::RealmConfig { realm_id };
    storage
        .send_storage_effect(aruna_core::effects::StorageEffect::Write {
            key_space: target.storage_keyspace().to_string(),
            key: target.storage_key(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;

    let context = DriverContext {
        storage_handle: storage,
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

    let unknown = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let foreign = aruna_core::structs::identity::realm::RealmId::from_bytes([4u8; 32]);
    // Devices read only through realm nodes and cannot source replication.
    assert_eq!(
        bao_peer_admitted(&context, realm_id, server, server).await,
        Some(BaoAdmission::Infra)
    );
    assert_eq!(
        bao_peer_admitted(&context, realm_id, server, user).await,
        Some(BaoAdmission::DeviceRead)
    );
    assert_eq!(
        bao_peer_admitted(&context, realm_id, user, user).await,
        None
    );
    assert_eq!(
        bao_peer_admitted(&context, realm_id, server, unknown).await,
        None
    );
    assert_eq!(
        bao_peer_admitted(&context, foreign, server, server).await,
        None
    );
}

#[tokio::test]
async fn checks_advance_policy() {
    let storage = MemoryStorage::open();
    let context = DriverContext {
        storage_handle: storage,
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
    let realm_id = RealmId::from_bytes([4u8; 32]);
    let foreign_realm = RealmId::from_bytes([5u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let path = object_permission_path(realm_id, group_id, node_id, "bucket", "key");
    let auth_context = AuthContext {
        user_id,
        realm_id,
        path_restrictions: Some(vec![PathRestriction {
            pattern: "/source/**".to_string(),
            permission: Permission::READ,
        }]),
        session: None,
    };
    let mut manifest = VersionReplicationManifest {
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        version_id: Ulid::generate(),
        group_id,
        kind: ReplicationItemKind::Materialized,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: user_id,
        current_version: true,
        current_version_generation: Some(2),
        auth_context,
        blob: None,
        source: Some(VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind: SourceConnectorKind::Http,
                public_config: HashMap::new(),
                source_path: "source".to_string(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: Some(Ulid::generate()),
            mirrors: Vec::new(),
        }),
        multipart: None,
        reference_intent: true,
        origin: None,
        upstream_sources: Vec::new(),
        writer_auth_context: None,
        reference_metadata: Some(SourceMetadata {
            content_length: 1,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        }),
        metadata: HashMap::new(),
        reference_advance: Some(ReferenceAdvance {
            generation: 2,
            predecessor: Ulid::generate(),
        }),
        reference_advance_count: Some(0),
        placement_policies: Vec::new(),
        original_epoch: Default::default(),
        version_generation: 0,
        logical_identity: None,
        distribution: None,
        version_origin: None,
        version_hop: None,
        sync_source: None,
    };

    assert_eq!(
        manifest_policy(&context, realm_id, node_id, &manifest)
            .await
            .unwrap(),
        (Some(path.clone()), None)
    );

    manifest.auth_context = AuthContext::anonymous(realm_id);
    assert_eq!(
        manifest_policy(&context, realm_id, node_id, &manifest)
            .await
            .unwrap(),
        (Some(path.clone()), None)
    );

    // A user of another realm signed in here is served like a local user.
    manifest.auth_context.user_id = UserId::local(Ulid::generate(), foreign_realm);
    assert_eq!(
        manifest_policy(&context, realm_id, node_id, &manifest)
            .await
            .unwrap(),
        (Some(path), None)
    );

    manifest.auth_context = AuthContext {
        user_id: UserId::nil(foreign_realm),
        realm_id,
        path_restrictions: None,
        session: None,
    };
    assert_eq!(
        manifest_policy(&context, realm_id, node_id, &manifest)
            .await
            .unwrap(),
        (None, None)
    );

    manifest.auth_context = AuthContext::anonymous(foreign_realm);
    assert_eq!(
        manifest_policy(&context, realm_id, node_id, &manifest)
            .await
            .unwrap(),
        (None, None)
    );

    manifest.reference_advance = None;
    manifest.auth_context = AuthContext::anonymous(realm_id);
    manifest.writer_auth_context = Some(manifest.auth_context.clone());
    assert_eq!(
        manifest_policy(&context, realm_id, node_id, &manifest)
            .await
            .unwrap(),
        (None, None)
    );
}

#[tokio::test]
async fn denies_offered_bucket() {
    use crate::staging::offer::run::offer_directory;
    use crate::staging::offered_directory::OfferDirectoryInput;
    use aruna_core::structs::synced_folder::folder_bucket;
    use aruna_runner::driver::drive;

    let fixture = aruna_test_harness::staging::setup_driver_context().await;
    let context = &fixture.driver_context;
    let root = tempdir().unwrap();
    std::fs::write(root.path().join("note.txt"), b"note").unwrap();
    let realm_id = RealmId::from_bytes([4u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let bucket = folder_bucket(Ulid::generate());
    let offer = OfferDirectoryInput {
        bucket: bucket.clone(),
        root: root.path().to_string_lossy().to_string(),
        group_id: Ulid::generate(),
        realm_id,
        node_id,
        user_id,
    };
    drive(offer_directory(offer), context).await.unwrap();
    let manifest = VersionReplicationManifest {
        bucket,
        key: "note.txt".to_string(),
        version_id: Ulid::generate(),
        group_id: Ulid::generate(),
        kind: ReplicationItemKind::DeleteMarker,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: user_id,
        current_version: true,
        current_version_generation: Some(2),
        auth_context: AuthContext::anonymous(realm_id),
        blob: None,
        source: None,
        multipart: None,
        reference_intent: false,
        origin: None,
        upstream_sources: Vec::new(),
        writer_auth_context: None,
        reference_metadata: None,
        metadata: HashMap::new(),
        reference_advance: Some(ReferenceAdvance {
            generation: 2,
            predecessor: Ulid::generate(),
        }),
        reference_advance_count: Some(0),
        placement_policies: Vec::new(),
        original_epoch: Default::default(),
        version_generation: 0,
        logical_identity: None,
        distribution: None,
        version_origin: None,
        version_hop: None,
        sync_source: None,
    };

    assert_eq!(
        manifest_policy(context, realm_id, node_id, &manifest)
            .await
            .unwrap(),
        (None, None)
    );
}

#[tokio::test]
async fn foreign_reads_denied() {
    let storage = MemoryStorage::open();
    let context = DriverContext {
        storage_handle: storage,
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
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let foreign_realm = RealmId::from_bytes([10u8; 32]);
    let local_node = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
    let other_node = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let target = |realm_id: RealmId, node_id: NodeId| {
        aruna_core::replication_protocol::BaoReadTarget::ExactVersion(
            aruna_core::structs::storage::replication::VersionedObjectArn {
                realm_id,
                node_id,
                bucket: "bucket".to_string(),
                key: "key".to_string(),
                version: Ulid::generate(),
            },
        )
    };
    let request = |realm_id: RealmId, auth_context: AuthContext, target| {
        aruna_core::replication_protocol::BaoReadRequest {
            auth_context,
            realm_id,
            target,
            expected_blake3: None,
            metadata_only: false,
            destination: None,
            known_refs: Vec::new(),
            range: None,
            disallow_encrypted: false,
        }
    };

    let foreign_request = request(
        foreign_realm,
        AuthContext::anonymous(realm_id),
        target(realm_id, local_node),
    );
    let foreign_identity = request(
        realm_id,
        AuthContext::anonymous(foreign_realm),
        target(realm_id, local_node),
    );
    let foreign_target = request(
        realm_id,
        AuthContext::anonymous(realm_id),
        target(realm_id, other_node),
    );
    for request in [foreign_request, foreign_identity, foreign_target] {
        assert_eq!(
            bao_policy(&context, realm_id, local_node, &request)
                .await
                .unwrap(),
            (HashSet::new(), Vec::new(), false)
        );
    }
}
