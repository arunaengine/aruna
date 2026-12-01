//! Same-bucket copies of sealed versions: shared archives, pending aliases and refusals.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{BLOB_LOCATIONS_KEYSPACE, COPY_OWNER_KEYSPACE};
use aruna_core::structs::checksum::HASH_MD5;
use aruna_core::structs::storage::backend_import::ObjectIfMatch;
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
use aruna_core::structs::storage::bucket_metadata::RELEASE_TAG;
use aruna_core::structs::storage::encryption::BucketKeyRef;
use aruna_core::structs::storage::format::{PithosLayout, StoredFormat};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::{self};
use tempfile::{TempDir, tempdir};

const SOURCE: &str = "sealed";

/// Storage only: no blob adapter exists, so any content read would fail the copy.
fn context() -> (TempDir, DriverContext) {
    let temp = tempdir().unwrap();
    let storage_handle = storage::memory::MemoryStorage::open();
    let context = DriverContext {
        storage_handle,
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
    (temp, context)
}

fn sealed_location() -> BackendLocation {
    let layout = PithosLayout {
        stored_size: 80,
        metadata_digest: [5u8; 32],
        storage_generation: 0,
    };
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "objects".to_string(),
        backend_path: SOURCE.to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::pithos(layout, BucketKeyRef::new(Ulid::generate(), 1)),
        created_by: UserId::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 50,
        hashes: HashMap::new(),
    }
}

async fn put(storage: &StorageHandle, key_space: &str, key: Vec<u8>, value: Vec<u8>) {
    storage
        .send_storage_effect(StorageEffect::Write {
            key_space: key_space.to_string(),
            key: key.into(),
            value: value.into(),
            txn_id: None,
        })
        .await;
}

async fn get(storage: &StorageHandle, key_space: &str, key: Vec<u8>) -> Option<Vec<u8>> {
    let event = storage
        .send_storage_effect(StorageEffect::Read {
            key_space: key_space.to_string(),
            key: key.into(),
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
        panic!("unexpected storage event: {event:?}");
    };
    value.map(|value| value.to_vec())
}

async fn seed(storage: &StorageHandle, version_id: Ulid, version: &BlobVersion) {
    let key = VersionKey::new("bucket", SOURCE, version_id);
    put(
        storage,
        BLOB_VERSIONS_KEYSPACE,
        key.to_bytes().unwrap(),
        version.to_bytes().unwrap(),
    )
    .await;
}

fn input(location: &BackendLocation, version_id: Ulid) -> SealedCopyInput {
    SealedCopyInput {
        bucket: "bucket".to_string(),
        source_key: SOURCE.to_string(),
        source_version_id: version_id,
        location: location.clone(),
        source_policies: Vec::new(),
        size: location.blob_size,
        dest_key: "copy".to_string(),
        metadata: None,
        user_id: UserId::default(),
        group_id: Ulid::from_bytes([2; 16]),
        realm_id: RealmId::from_bytes([3; 32]),
        node_id: iroh::SecretKey::from_bytes(&[4; 32]).public(),
        quota_ceiling: None,
        job_id: None,
    }
}

async fn copied(storage: &StorageHandle, version_id: Ulid) -> BlobVersion {
    let key = VersionKey::new("bucket", "copy", version_id)
        .to_bytes()
        .unwrap();
    let value = get(storage, BLOB_VERSIONS_KEYSPACE, key).await.unwrap();
    BlobVersion::from_bytes(&value).unwrap()
}

async fn owns(storage: &StorageHandle, archive: &ArchiveKey, version_id: Ulid) -> bool {
    let version = VersionKey::new("bucket", "copy", version_id);
    let key = CopyOwner::new(archive.clone(), version).key().unwrap();
    get(storage, COPY_OWNER_KEYSPACE, key).await.is_some()
}

#[tokio::test]
async fn pending_alias_shared() {
    // A pending source becomes a pending alias of the same archive, without any content read.
    let (_temp, context) = context();
    let location = sealed_location();
    let archive = ArchiveKey::of(&location);
    let source_id = Ulid::generate();
    let mut source = BlobVersion::pending(
        archive.clone(),
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    );
    source.metadata = HashMap::from([("color".to_string(), "blue".to_string())]);
    let mut tagged = source.clone();
    // A release tag stays behind: a copy of a release crate is no release.
    (tagged.metadata).insert(RELEASE_TAG.to_string(), "6.0".to_string());
    seed(&context.storage_handle, source_id, &tagged).await;

    let result = drive(
        SealedCopyOperation::new(input(&location, source_id)),
        &context,
    )
    .await
    .unwrap();

    let version = copied(&context.storage_handle, result.version_id).await;
    assert_eq!(version.state.pending_archive(), Some(&archive));
    assert_eq!(version.metadata, source.metadata);
    assert!(owns(&context.storage_handle, &archive, result.version_id).await);
    let head = BlobHeadKey::new("bucket", "copy").to_bytes().unwrap();
    let head = get(&context.storage_handle, BLOB_HEAD_KEYSPACE, head)
        .await
        .unwrap();
    let pointer = CurrentVersionPointer::from_bytes(&head).unwrap();
    assert_eq!(pointer.version_id, result.version_id);
    // The copy is a new version of the destination key, journaled with it.
    let rows = crate::tests::journal_events(&context, b'j', 10).await;
    assert_eq!(rows.len(), 1);
    let uploaded = &rows[0];
    assert_eq!(uploaded.revision, result.version_id.to_string());
    assert!(
        uploaded.resource.ends_with("/bucket/copy"),
        "{}",
        uploaded.resource
    );
}

#[tokio::test]
async fn copy_releases_observation() {
    // A copy over a head offered directory observation releases its bytes.
    use aruna_core::keyspaces::USAGE_STATS_KEYSPACE;
    use aruna_core::structs::execution::offered_directory::OFFERED_DIRECTORY_BUCKET;
    use aruna_core::structs::execution::source_access::SourceMetadata;
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::execution::staging::{
        PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
    };
    use aruna_core::structs::storage::usage::{UsageCounters, usage_group_key};

    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let location = sealed_location();
    let source_id = Ulid::generate();
    let now = SystemTime::UNIX_EPOCH;
    let source = BlobVersion::pending(ArchiveKey::of(&location), now, UserId::default(), None);
    seed(storage, source_id, &source).await;
    let request = input(&location, source_id);

    let binding = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::LocalDirectory,
            public_config: HashMap::from([(
                OFFERED_DIRECTORY_BUCKET.to_string(),
                request.bucket.clone(),
            )]),
            source_path: request.dest_key.clone(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: None,
        mirrors: Vec::new(),
    };
    let metadata = SourceMetadata {
        content_length: 7,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    };
    let observation = BlobVersion::reference(binding, metadata, now, UserId::default(), now);
    let head_id = Ulid::generate();
    let version = VersionKey::new(&request.bucket, &request.dest_key, head_id);
    let row = observation.to_bytes().unwrap();
    put(
        storage,
        BLOB_VERSIONS_KEYSPACE,
        version.to_bytes().unwrap(),
        row,
    )
    .await;
    let head = BlobHeadKey::new(&request.bucket, &request.dest_key);
    let pointer = CurrentVersionPointer::new(head_id).to_bytes().unwrap();
    put(
        storage,
        BLOB_HEAD_KEYSPACE,
        head.to_bytes().unwrap(),
        pointer,
    )
    .await;
    let charged = UsageCounters {
        objects: 1,
        referenced_bytes: 7,
        ..Default::default()
    };
    let group = usage_group_key(request.group_id);
    put(
        storage,
        USAGE_STATS_KEYSPACE,
        group.clone(),
        charged.to_bytes().unwrap(),
    )
    .await;

    drive(SealedCopyOperation::new(request), &context)
        .await
        .unwrap();

    let counters = get(storage, USAGE_STATS_KEYSPACE, group).await.unwrap();
    let counters = UsageCounters::from_bytes(&counters).unwrap();
    assert_eq!((counters.objects, counters.referenced_bytes), (1, 0));
}

#[tokio::test]
async fn known_archive_shared() {
    // A known-hash source keeps its hash and archive; replacement metadata is applied.
    let (_temp, context) = context();
    let mut location = sealed_location();
    location.hashes.insert("blake3".to_string(), vec![9; 32]);
    let archive = ArchiveKey::of(&location);
    let source_id = Ulid::generate();
    let source = BlobVersion::materialized(
        [9; 32],
        location.backend.clone(),
        location.format.encoding(),
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    );
    seed(&context.storage_handle, source_id, &source).await;
    let mut request = input(&location, source_id);
    request.metadata = Some(HashMap::from([("new".to_string(), "yes".to_string())]));

    let result = drive(SealedCopyOperation::new(request.clone()), &context)
        .await
        .unwrap();

    let version = copied(&context.storage_handle, result.version_id).await;
    assert_eq!(version.state.blob_hash(), Some(&[9; 32]));
    assert_eq!(Some(version.metadata), request.metadata);
    assert!(owns(&context.storage_handle, &archive, result.version_id).await);
}

#[tokio::test]
async fn changed_source_refused() {
    // A source version that no longer uses the described archive is never aliased.
    let (_temp, context) = context();
    let location = sealed_location();
    let other = ArchiveKey::new(Ulid::generate(), location.backend.clone());
    let source_id = Ulid::generate();
    let source = BlobVersion::pending(other, SystemTime::UNIX_EPOCH, UserId::default(), None);
    seed(&context.storage_handle, source_id, &source).await;

    let result = drive(
        SealedCopyOperation::new(input(&location, source_id)),
        &context,
    )
    .await;

    assert_eq!(result, Err(SealedCopyError::SourceChanged));
    let head = BlobHeadKey::new("bucket", "copy").to_bytes().unwrap();
    assert!(
        get(&context.storage_handle, BLOB_HEAD_KEYSPACE, head)
            .await
            .is_none()
    );
}

/// Seeds a live destination head whose stored location carries the MD5 `[1; 16]`.
async fn seed_destination(storage: &StorageHandle) {
    let version_id = Ulid::generate();
    let head = BlobVersion::materialized(
        [6u8; 32],
        BackendRef::node_default(),
        EncodingClass::Raw,
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    );
    let mut location = sealed_location();
    location.hashes.insert(HASH_MD5.to_string(), vec![1u8; 16]);
    let row = head.location_key().unwrap().to_bytes();
    put(
        storage,
        BLOB_LOCATIONS_KEYSPACE,
        row,
        location.to_bytes().unwrap(),
    )
    .await;
    let row = VersionKey::new("bucket", "copy", version_id)
        .to_bytes()
        .unwrap();
    put(
        storage,
        BLOB_VERSIONS_KEYSPACE,
        row,
        head.to_bytes().unwrap(),
    )
    .await;
    let row = BlobHeadKey::new("bucket", "copy").to_bytes().unwrap();
    let pointer = CurrentVersionPointer::new(version_id).to_bytes().unwrap();
    put(storage, BLOB_HEAD_KEYSPACE, row, pointer).await;
}

#[tokio::test]
async fn checks_destination_etag() {
    // `If-Match` copies only over a live destination whose stored ETag matches.
    let location = sealed_location();
    let archive = ArchiveKey::of(&location);
    let source = BlobVersion::pending(archive, SystemTime::UNIX_EPOCH, UserId::default(), None);
    for (seeded, condition, copies) in [
        (false, ObjectIfMatch::Any, false),
        (true, ObjectIfMatch::Weak, false),
        (true, ObjectIfMatch::Strong("other".to_string()), false),
        (true, ObjectIfMatch::Strong(hex::encode([1u8; 16])), true),
        (true, ObjectIfMatch::Any, true),
    ] {
        let (_temp, context) = context();
        let source_id = Ulid::generate();
        seed(&context.storage_handle, source_id, &source).await;
        if seeded {
            seed_destination(&context.storage_handle).await;
        }
        let condition = WritePrecondition {
            create_only: false,
            if_match: Some(condition),
        };
        let copy = SealedCopyOperation::new(input(&location, source_id)).with_condition(condition);

        let result = drive(copy, &context).await;

        match copies {
            true => assert!(result.is_ok(), "{result:?}"),
            false => assert_eq!(result.err(), Some(SealedCopyError::PreconditionFailed)),
        }
    }
}

#[tokio::test]
async fn materialized_archive_changed() {
    for changed_hash in [false, true] {
        let (_temp, context) = context();
        let mut captured = sealed_location();
        captured.hashes.insert("blake3".to_string(), vec![9; 32]);
        let mut current = captured.clone();
        current.ulid = Ulid::generate();
        if !changed_hash {
            let layout = PithosLayout {
                stored_size: 80,
                metadata_digest: [6; 32],
                storage_generation: 0,
            };
            current.format = StoredFormat::pithos(layout, current.format.bucket_key().unwrap());
        }
        let source_id = Ulid::generate();
        let source = BlobVersion::materialized(
            [if changed_hash { 8 } else { 9 }; 32],
            current.backend,
            current.format.encoding(),
            SystemTime::UNIX_EPOCH,
            UserId::default(),
            None,
        );
        seed(&context.storage_handle, source_id, &source).await;
        let operation = SealedCopyOperation::new(input(&captured, source_id));
        assert_eq!(
            drive(operation, &context).await,
            Err(SealedCopyError::SourceChanged)
        );
        // No owner row of the archive, the copy's included, was written.
        let prefix = CopyOwner::prefix(&ArchiveKey::of(&captured)).into();
        let storage = &context.storage_handle;
        let page = aruna_storage::scan::iter_prefix_page(
            storage,
            COPY_OWNER_KEYSPACE,
            Some(prefix),
            None,
            1,
            None,
        );
        assert!(page.await.unwrap().0.is_empty());
        let head = BlobHeadKey::new("bucket", "copy").to_bytes().unwrap();
        assert!(
            get(&context.storage_handle, BLOB_HEAD_KEYSPACE, head)
                .await
                .is_none()
        );
    }
}

#[test]
fn copy_skips_content() {
    // Every call is a storage call, so a locked bucket copies the same way.
    let location = sealed_location();
    let source_id = Ulid::generate();
    let mut operation = SealedCopyOperation::new(input(&location, source_id));
    let event = |event: StorageEvent| IoResult::Event(Box::new(Event::Storage(event)));
    let unset = StorageEvent::BatchReadResult {
        values: vec![(Vec::<u8>::new().into(), None); 2],
    };
    let source = BlobVersion::pending(
        ArchiveKey::of(&location),
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    );
    let mut calls = vec![operation.first().unwrap()];
    // An ungoverned bucket needs no gate; a source without envelope rows needs no key.
    for result in [
        IoResult::Values(vec![None]),
        IoResult::Values(vec![None; 4]),
        // No purge fence covers the key and the bucket is no table bucket.
        IoResult::Values(vec![None, None]),
        event(unset),
        IoResult::Values(vec![Some(source.to_bytes().unwrap().into()), None, None]),
    ] {
        calls.push(operation.next(result).unwrap());
    }
    let storage = |next: &Next<SealedCopyResult>| match next {
        Next::Call(IoCall::Effect(effect)) => matches!(**effect, Effect::Storage(_)),
        Next::Call(IoCall::Child(_) | IoCall::Read(_)) => true,
        _ => false,
    };
    assert!(calls.iter().all(storage));
    let Some(Next::Call(IoCall::Effect(effect))) = calls.last() else {
        panic!("expected the head write")
    };
    assert!(matches!(
        &**effect,
        Effect::Storage(StorageEffect::Write { key_space, .. }) if key_space == BLOB_HEAD_KEYSPACE
    ));
}

#[tokio::test]
async fn governed_copy_registered() {
    // A governed source copies like a plain write: gated, stored with the bucket default and
    // the source refs, and registered on this node.
    use crate::tests::policy::{seed_gate, subject};
    use crate::transfer::copy::test::admits;
    use aruna_core::keyspaces::MANAGED_COPY_KEYSPACE;
    use aruna_core::managed_copy::{CopyRequest, validate_registration};
    use aruna_core::structs::storage::blob::ManagedCopyKey;
    use aruna_ops_identity::placement::policy::gate::GateOperation;
    use aruna_runner::driver::drive;
    use aruna_runner::testing::seed_bucket;
    use aruna_test_harness::s3::full_context;

    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([3; 32]);
    let node_id = context.net_handle.as_ref().unwrap().node_id();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let (source_policy, bucket_policy) = (admits(node_id, 1), admits(node_id, 2));
    let (source_ref, bucket_ref) = (source_policy.policy_ref(), bucket_policy.policy_ref());
    let policies = [source_policy, bucket_policy];
    seed_gate(
        &context,
        realm_id,
        user_id,
        subject(node_id, "eu"),
        &policies,
    )
    .await;
    let mut request = input(&sealed_location(), Ulid::generate());
    request.realm_id = realm_id;
    request.node_id = node_id;
    request.source_policies = vec![source_ref];
    seed_bucket(
        &context,
        "bucket",
        request.group_id,
        user_id,
        vec![bucket_ref],
    )
    .await;
    let source = BlobVersion::pending(
        ArchiveKey::of(&request.location),
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    )
    .with_policies(vec![source_ref])
    .unwrap();
    seed(&context.storage_handle, request.source_version_id, &source).await;
    let gate = drive(GateOperation::new(realm_id, 1_000), &context)
        .await
        .unwrap()
        .unwrap();

    let operation = SealedCopyOperation::new(request.clone()).with_gate(gate.clone());
    let result = drive(operation, &context).await.unwrap();

    let version = copied(&context.storage_handle, result.version_id).await;
    let refs = PlacementPolicyRef::canonical_set(&[source_ref, bucket_ref]).unwrap();
    assert_eq!(version.placement_policies, refs);
    let key = ManagedCopyKey::new(
        VersionKey::new("bucket", "copy", result.version_id),
        request.location.backend.clone(),
    );
    let row = get(
        &context.storage_handle,
        MANAGED_COPY_KEYSPACE,
        key.to_bytes().unwrap(),
    )
    .await;
    let registered = validate_registration(
        row.as_deref(),
        &CopyRequest {
            key: &key,
            node_id: Some(node_id),
            blake3: None,
            refs: &refs,
            subject_generation: Some(gate.subject.generation),
        },
    );
    assert_eq!(registered.unwrap().location, request.location);

    // Without a destination gate a governed copy fails closed.
    let refused = drive(SealedCopyOperation::new(request), &context).await;
    assert!(matches!(refused, Err(SealedCopyError::PolicyGate(_))));
}

#[path = "abe_tests.rs"]
mod abe;

#[test]
fn copy_carries_hint() {
    use aruna_core::structs::storage::distribution::DistributionBinding;
    use aruna_core::structs::storage::distribution::hint::SetHint;
    use aruna_core::structs::storage::format::Compression;

    let mut operation = SealedCopyOperation::new(input(&sealed_location(), Ulid::generate()));
    operation.stamp(5_000);
    operation.seed(7);
    operation.first().unwrap();
    let minted = aruna_core::id_mint::IdMint::new(7).mint(5_000);
    let info = BucketInfo {
        group_id: Ulid::from_bytes([2; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: Some(DistributionBinding {
            set_id: Ulid::from_bytes([5u8; 16]),
            member_id: Ulid::from_bytes([6u8; 16]),
            incarnation: 1,
            revision: Default::default(),
        }),
    };
    let bucket = IoResult::Values(vec![Some(info.to_bytes().unwrap().into())]);
    operation.next(bucket).unwrap();
    let hint = SetHint::of_set(Ulid::from_bytes([5u8; 16]));
    assert_eq!(SetHint::of_version(operation.version_id), hint);
    assert_eq!(operation.version_id.timestamp_ms(), minted.timestamp_ms());
}
