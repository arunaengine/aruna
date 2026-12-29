//! Tests blob records: cleanup tags, version ordering, backend names and blob head keys.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    ArchiveKey, Backend, BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion,
    BucketCorsConfiguration, BucketCorsRule, BucketInfo, CopyOwner, CurrentVersionPointer,
    HashIndex, HiddenBlobKey, ManagedCopyKey, ManagedCopyQuarantine, ManagedCopyRecord,
    ManagedCopyState, TIME_COUNT, VersionKey, bucket_permission_path, group_permission_path,
    key_content_type, object_permission_path,
};
use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::structs::execution::source_access::SourceMetadata;
use crate::structs::execution::source_connector::SourceConnectorKind;
use crate::structs::execution::staging::{
    PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
};
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::policy::{
    MAX_POLICY_REFS, PlacementPolicyError, PlacementPolicyRef,
};
use crate::structs::storage::distribution::OriginalEpoch;
use crate::structs::storage::format::Compression;
use crate::structs::storage::format::EncodingClass;
use crate::structs::storage::format::StoredFormat;
use crate::user::id::UserId;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::SystemTime;

#[test]
fn keeps_cleanup_tags() {
    // Postcard writes the variant index first; stored rows keep their meaning only while
    // new kinds of work are appended.
    let dht = super::BlobCleanupWork::RegisterDht {
        blake3: [0; 32],
        realm_id: RealmId::from_bytes([0; 32]),
        ttl_ms: 0,
    };
    assert_eq!(dht.to_bytes().unwrap()[0], 1);
    let release = super::BlobCleanupWork::ReleaseRenamed {
        location: sample_location(BackendRef::node_default()),
        import_id: Ulid::nil(),
        version_id: Ulid::nil(),
        version: String::new(),
    };
    assert_eq!(release.to_bytes().unwrap()[0], 4);
}
use ulid::Ulid;

fn pointer(generation: u64, seed: u8) -> CurrentVersionPointer {
    CurrentVersionPointer::new_with_generation(Ulid::from_bytes([seed; 16]), generation)
}

#[test]
fn offered_size_narrow() {
    // A copy to another bucket or key, or a connector binding, is an ordinary reference.
    let observation = |kind, connector_id| {
        let source = VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor: PortableSourceDescriptor {
                kind,
                public_config: HashMap::from([(
                    super::OFFERED_DIRECTORY_BUCKET.to_string(),
                    "photos".to_string(),
                )]),
                source_path: "trip/one.jpg".to_string(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id,
            mirrors: Vec::new(),
        };
        let metadata = SourceMetadata {
            content_length: 42,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        };
        let now = SystemTime::UNIX_EPOCH;
        BlobVersion::reference(source, metadata, now, UserId::default(), now)
    };
    let offered = observation(SourceConnectorKind::LocalDirectory, None);
    assert_eq!(offered.offered_size("photos", "trip/one.jpg"), Some(42));
    assert_eq!(offered.offered_size("album", "trip/one.jpg"), None);
    assert_eq!(offered.offered_size("photos", "trip/copy.jpg"), None);
    let bound = observation(SourceConnectorKind::LocalDirectory, Some(Ulid::nil()));
    assert_eq!(bound.offered_size("photos", "trip/one.jpg"), None);
    let remote = observation(SourceConnectorKind::Http, None);
    assert_eq!(remote.offered_size("photos", "trip/one.jpg"), None);
}

#[test]
fn duplicate_delivery_holds() {
    // An identical pointer may be rewritten, so a replayed message is
    // idempotent instead of being refused.
    let head = pointer(5, 3);
    assert!(head.supersedes(Some(&head)));
    assert!(head.supersedes(None));
    assert!(!pointer(5, 4).supersedes(Some(&head)));
    assert!(pointer(6, 1).supersedes(Some(&head)));
}

#[test]
fn epoch_orders_first() {
    let head = pointer(5, 3).with_epoch(OriginalEpoch(2));
    assert!(
        pointer(1, 4)
            .with_epoch(OriginalEpoch(3))
            .supersedes(Some(&head))
    );
    assert!(
        !pointer(9, 4)
            .with_epoch(OriginalEpoch(1))
            .supersedes(Some(&head))
    );
    assert!(!pointer(9, 4).supersedes(Some(&head)));
    assert!(
        pointer(6, 4)
            .with_epoch(OriginalEpoch(2))
            .supersedes(Some(&head))
    );
    let next = CurrentVersionPointer::next_for(Some(&head), Ulid::from_bytes([5; 16])).unwrap();
    assert_eq!(next.order(), (OriginalEpoch(2), 6));
    assert!(next.supersedes(Some(&head)));
}

#[test]
fn local_advance_checked() {
    assert_eq!(
        CurrentVersionPointer::next_for(None, Ulid::from_bytes([1u8; 16]))
            .expect("first write starts at one")
            .generation,
        1
    );
    let exhausted = pointer(u64::MAX, 1);
    assert_eq!(
        CurrentVersionPointer::next_for(Some(&exhausted), Ulid::from_bytes([2u8; 16])),
        Err(ConversionError::HeadGenerationExhausted),
        "a wrapped generation would no longer be newer"
    );
}

#[test]
fn newest_commit_wins() {
    // New content counts from the time of its commit, not of its id; a step without any by one.
    let at = |ms: u64| Ulid::from_parts(1_700_000_000_000 + ms, 1);
    let inherit = CurrentVersionPointer::next_live_inherit;
    let old = pointer(3, 1);
    let upload = inherit(Some(&old), at(10), at(50)).unwrap();
    assert_eq!(upload.generation, at(50).timestamp_ms());
    let rules = CurrentVersionPointer::next_step(Some(&upload), at(60), Some(at(60))).unwrap();
    assert_eq!(rules.generation, upload.generation + 1);
    assert_eq!(rules.life_id, upload.life_id);

    // An upload that began first and commits last, after a removal for good, is the newest.
    let anew = inherit(None, at(5), at(70)).unwrap();
    assert!(anew.supersedes(Some(&rules)));
    // A clock that went back still counts on, and an old count only rises with new content.
    let marker = CurrentVersionPointer::next_deleted(Some(&anew), at(20)).unwrap();
    assert_eq!(marker.generation, anew.generation + 1);
    let step = CurrentVersionPointer::next_step(Some(&old), at(80), None).unwrap();
    assert_eq!((step.generation, step.life_id), (4, None));
}

#[test]
fn equal_times_agree() {
    // Two uploads of one millisecond: both nodes end with the higher id, whichever arrives.
    let (low, high) = (pointer(TIME_COUNT, 1), pointer(TIME_COUNT, 2));
    assert!(high.supersedes(Some(&low)));
    assert!(!low.supersedes(Some(&high)));
    // So do the heads of a bucket that left a distributed one, which keep their epoch.
    let left = |head: &CurrentVersionPointer| head.clone().with_epoch(OriginalEpoch(1));
    assert!(left(&high).supersedes(Some(&left(&low))));
    assert!(!left(&low).supersedes(Some(&left(&high))));
    // An old count says nothing about another node.
    assert!(!pointer(TIME_COUNT - 1, 2).supersedes(Some(&pointer(TIME_COUNT - 1, 1))));
}

#[test]
fn life_follows_liveness() {
    let (first, second) = (Ulid::from_bytes([8u8; 16]), Ulid::from_bytes([9u8; 16]));
    let live =
        CurrentVersionPointer::next_live_inherit(None, Ulid::from_bytes([1; 16]), first).unwrap();
    assert_eq!(live.life_id, Some(first));
    let update =
        CurrentVersionPointer::next_live_inherit(Some(&live), live.version_id, second).unwrap();
    assert_eq!(update.life_id, Some(first), "a live update keeps its life");
    let marker =
        CurrentVersionPointer::next_deleted(Some(&update), Ulid::from_bytes([2; 16])).unwrap();
    assert_eq!(marker.life_id, None);
    let revived =
        CurrentVersionPointer::next_live_inherit(Some(&marker), live.version_id, second).unwrap();
    assert_eq!(
        revived.life_id,
        Some(second),
        "a recreation starts a new life"
    );
    let moved =
        CurrentVersionPointer::next_live_fresh(Some(&update), update.version_id, second).unwrap();
    assert_eq!(moved.life_id, Some(second));
    assert_eq!(moved.generation, update.generation + 1);
}

#[test]
fn life_outside_equality() {
    // Replays and placement preconditions compare the replicated fields only.
    let head = pointer(4, 3);
    let local = head.clone().with_life(Some(Ulid::from_bytes([6u8; 16])));
    assert_eq!(head, local);
    assert!(local.supersedes(Some(&head)));
    let restored = CurrentVersionPointer::from_bytes(&local.to_bytes().unwrap()).unwrap();
    assert_eq!(restored.life_id, local.life_id);
}

#[test]
fn parses_backend_names() {
    // The backends file accepts these two spellings and nothing else.
    assert_eq!(Backend::from_str("s3").unwrap(), Backend::S3);
    assert_eq!(
        Backend::from_str("filesystem").unwrap(),
        Backend::FileSystem
    );
    assert_eq!(Backend::S3.to_string(), "s3");
    assert_eq!(Backend::FileSystem.to_string(), "filesystem");
    Backend::from_str("http").unwrap_err();
    Backend::from_str("postgres").unwrap_err();
}

// The S3 auth layer rejects revoked/expired credentials via these predicates.
#[test]
fn access_status_predicates() {
    use super::UserAccess;
    use std::time::Duration;

    let now = SystemTime::now();
    let base = UserAccess {
        access_key: "access".into(),
        user_identity: UserId::local(Ulid::generate(), RealmId::from_bytes([1u8; 32])),
        group_id: Ulid::generate(),
        secret: crate::credential_encryption::EncryptedS3Secret::empty(),
        expiry: now + Duration::from_secs(60),
        path_restrictions: None,
        issued_by: [0u8; 32],
        revoked_at: None,
        session: None,
    };
    assert!(!base.is_expired(now));
    assert!(!base.is_revoked());

    let mut expired = base.clone();
    expired.expiry = now - Duration::from_secs(1);
    assert!(expired.is_expired(now));

    let mut revoked = base.clone();
    revoked.revoked_at = Some(now);
    assert!(revoked.is_revoked());
}

// Encrypted credentials open only on the issuing node and only while unmoved.
#[test]
fn secret_binds_record() {
    use super::UserAccess;
    use crate::credential_encryption::{CredentialEncryptionKey, EncryptedS3Secret};
    use std::time::Duration;

    let issuer = *iroh::SecretKey::from_bytes(&[9u8; 32]).public().as_bytes();
    let key = CredentialEncryptionKey::derive(&[9u8; 32]);
    let mut access = UserAccess {
        access_key: "AKIA".into(),
        user_identity: UserId::local(Ulid::generate(), RealmId::from_bytes([1u8; 32])),
        group_id: Ulid::generate(),
        secret: EncryptedS3Secret::empty(),
        expiry: SystemTime::now() + Duration::from_secs(60),
        path_restrictions: None,
        issued_by: issuer,
        revoked_at: None,
        session: None,
    };
    access.encrypt_secret(&key, "the-secret", [3; 24]).unwrap();
    assert_eq!(access.open_secret(&key).unwrap(), "the-secret");

    let other = CredentialEncryptionKey::derive(&[1u8; 32]);
    assert!(access.open_secret(&other).is_err());

    let mut moved = access.clone();
    moved.group_id = Ulid::generate();
    assert!(moved.open_secret(&key).is_err());
}

// A credential of the earlier form is its row alone. It keeps those bytes and names no session.
#[test]
fn session_follows_row() {
    use super::UserAccess;
    use crate::structs::identity::auth::{SessionKind, SessionRef};

    let mut access = UserAccess {
        access_key: "AKIA".into(),
        user_identity: UserId::local(Ulid::from_bytes([2; 16]), RealmId::from_bytes([1; 32])),
        group_id: Ulid::from_bytes([3; 16]),
        secret: crate::credential_encryption::EncryptedS3Secret::empty(),
        expiry: SystemTime::UNIX_EPOCH,
        path_restrictions: None,
        issued_by: [4; 32],
        revoked_at: None,
        session: None,
    };
    let earlier = postcard::to_allocvec(&(
        (&access.access_key, access.user_identity, access.group_id),
        (&access.secret, access.expiry, &access.path_restrictions),
        (access.issued_by, access.revoked_at),
    ))
    .unwrap();
    assert_eq!(access.to_bytes().unwrap(), earlier);
    assert_eq!(UserAccess::from_bytes(&earlier).unwrap(), access);

    access.session = Some(SessionRef {
        sid: "assistant-session".to_string(),
        kind: SessionKind::Assistant,
        name: None,
        via: None,
    });
    let stored = access.to_bytes().unwrap();
    assert_eq!(UserAccess::from_bytes(&stored).unwrap(), access);
    // An earlier version reads the row and ignores what follows it.
    assert!(stored.starts_with(&earlier));
    // A cut off session is an error, never a credential without one.
    assert!(UserAccess::from_bytes(&stored[..stored.len() - 1]).is_err());
}

#[test]
fn current_version_fields() {
    let pointer = CurrentVersionPointer::new_with_generation(Ulid::from_bytes([7u8; 16]), 42);

    let restored = CurrentVersionPointer::from_bytes(&pointer.to_bytes().unwrap()).unwrap();

    assert_eq!(pointer, restored);
}

#[test]
fn blob_head_prefix() {
    let key = BlobHeadKey::new("bucket", "nested/path.txt");

    let restored = BlobHeadKey::from_bytes(&key.to_bytes().unwrap()).unwrap();
    let prefix = BlobHeadKey::bucket_prefix("bucket").unwrap();

    assert_eq!(key, restored);
    assert!(key.to_bytes().unwrap().starts_with(&prefix));
}

#[test]
fn blob_head_roundtrip() {
    let prefix = BlobHeadKey::object_prefix("bucket", "rare/").unwrap();
    let key = BlobHeadKey::new("bucket", "rare/").to_bytes().unwrap();
    assert_eq!(prefix, key);
}

#[test]
fn blob_head_bucket() {
    let key = BlobHeadKey::new("bucket_b", "docs/file.txt")
        .to_bytes()
        .unwrap();
    let prefix = BlobHeadKey::object_prefix("bucket_a", "docs/").unwrap();
    assert!(!key.starts_with(&prefix));
}

#[test]
fn blob_head_order() {
    let short = BlobHeadKey::new("bucket", "b").to_bytes().unwrap();
    let long = BlobHeadKey::new("bucket", "aa").to_bytes().unwrap();
    assert!(long < short);
}

#[test]
fn blob_head_contiguous() {
    let prefix = BlobHeadKey::object_prefix("bucket", "rare/").unwrap();
    let inside = BlobHeadKey::new("bucket", "rare/1").to_bytes().unwrap();
    let outside = BlobHeadKey::new("bucket", "rare0").to_bytes().unwrap();
    assert!(inside.starts_with(&prefix));
    assert!(!outside.starts_with(&prefix));
    assert!(outside > inside);
}

#[test]
fn key_separates_backends() {
    // One hash on two backends must produce two distinct, decodable keys.
    let node = BlobLocationKey::new([7u8; 32], EncodingClass::Raw, BackendRef::node_default());
    let group = BlobLocationKey::new(
        [7u8; 32],
        EncodingClass::Raw,
        BackendRef::Group(Ulid::from_bytes([4u8; 16])),
    );

    assert_ne!(node.to_bytes(), group.to_bytes());
    assert_eq!(BlobLocationKey::from_bytes(&node.to_bytes()).unwrap(), node);
    assert_eq!(
        BlobLocationKey::from_bytes(&group.to_bytes()).unwrap(),
        group
    );
    assert!(node.to_bytes().starts_with(&[7u8; 32]));
    assert!(group.to_bytes().starts_with(&[7u8; 32]));
    // Raw keys keep the hash-then-backend shape stored rows already use.
    assert_eq!(node.to_bytes(), [&[7u8; 32][..], b"n:default"].concat());
}

#[test]
fn key_rejects_garbage() {
    // A short or unknown-backend location key must never decode.
    assert!(BlobLocationKey::from_bytes(&[1u8; 20]).is_err());
    let mut unknown = [2u8; 32].to_vec();
    unknown.extend_from_slice(b"x:name");
    assert!(BlobLocationKey::from_bytes(&unknown).is_err());
}

#[test]
fn hash_path_prefix() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let node_id =
        NodeId::from_str("ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6")
            .unwrap();
    let key = HashIndex::new(
        [7u8; 32],
        Ulid::from_bytes([8u8; 16]),
        realm_id,
        group_id,
        node_id,
        "bucket",
        "nested/path.txt",
    );

    let restored = HashIndex::from_bytes(&key.to_bytes().unwrap()).unwrap();
    let prefix = HashIndex::hash_prefix(&[7u8; 32]).unwrap();

    assert_eq!(key, restored);
    assert_eq!(restored.version_id, Ulid::from_bytes([8u8; 16]));
    assert!(key.to_bytes().unwrap().starts_with(&prefix));
    assert_eq!(
        key.permission_path(),
        object_permission_path(realm_id, group_id, node_id, "bucket", "nested/path.txt")
    );
}

#[test]
fn blob_permission_format() {
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let node_id =
        NodeId::from_str("ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6")
            .unwrap();

    assert_eq!(
        group_permission_path(realm_id, group_id, node_id),
        format!("/{realm_id}/g/{group_id}/data/{node_id}")
    );
    assert_eq!(
        bucket_permission_path(realm_id, group_id, node_id, "bucket"),
        format!("/{realm_id}/g/{group_id}/data/{node_id}/bucket")
    );
    assert_eq!(
        object_permission_path(realm_id, group_id, node_id, "bucket", "nested/path.txt"),
        format!("/{realm_id}/g/{group_id}/data/{node_id}/bucket/nested/path.txt")
    );
}

#[test]
fn blob_version_states() {
    let created_at = SystemTime::UNIX_EPOCH;
    let created_by = UserId::default();
    let binding = VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::S3,
            public_config: HashMap::from([(
                "endpoint".to_string(),
                "https://s3.example.com".to_string(),
            )]),
            source_path: "dataset/run-1/file.txt".to_string(),
            version_selector: Some("v1".to_string()),
            capabilities: vec!["versioned".to_string()],
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_bytes([9u8; 16])),
        mirrors: Vec::new(),
    };
    let reference_metadata = SourceMetadata {
        content_length: 42,
        content_type: Some("text/plain".to_string()),
        etag: Some("etag".to_string()),
        last_modified: Some(SystemTime::UNIX_EPOCH),
        source_version: None,
        digests: Default::default(),
    };

    let versions = vec![
        BlobVersion::materialized(
            [1u8; 32],
            BackendRef::node_default(),
            EncodingClass::Raw,
            created_at,
            created_by,
            Some(binding.clone()),
        )
        .with_metadata(HashMap::from([(
            "mtime".to_string(),
            "1753272000.123456789".to_string(),
        )])),
        BlobVersion::reference(
            binding.clone(),
            reference_metadata,
            created_at,
            created_by,
            SystemTime::UNIX_EPOCH,
        ),
        BlobVersion::deleted(created_at, created_by),
    ];

    for version in versions {
        let restored = BlobVersion::from_bytes(&version.to_bytes().unwrap()).unwrap();
        assert_eq!(version, restored);
    }

    let materialized = BlobVersion::materialized(
        [1u8; 32],
        BackendRef::node_default(),
        EncodingClass::Raw,
        created_at,
        created_by,
        None,
    );
    assert_eq!(materialized.blob_hash(), Some(&[1u8; 32]));
    assert!(materialized.is_materialized());
    assert!(!materialized.is_deleted());

    let deleted = BlobVersion::deleted(created_at, created_by);
    assert!(deleted.blob_hash().is_none());
    assert!(!deleted.is_materialized());
    assert!(deleted.is_deleted());
}

#[test]
fn ensure_confined_matrix() {
    use super::ensure_confined_path;
    use crate::errors::ConversionError;
    use std::path::Path;

    for ok in [
        "bucket/object",
        "bucket/nested/object.bin",
        "bucket/./object",
    ] {
        assert!(ensure_confined_path(Path::new(ok)).is_ok());
    }
    for bad in [
        "../escape",
        "bucket/../../escape",
        "/absolute/path",
        "bucket/../../../etc/passwd",
    ] {
        assert!(matches!(
            ensure_confined_path(Path::new(bad)),
            Err(ConversionError::UnsafePath(_))
        ));
    }
}

#[test]
fn get_path_path() {
    use crate::errors::{BlobError, ConversionError};
    use crate::structs::storage::blob::BackendLocation;

    let mut location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "bucket".to_string(),
        backend_path: "object.bin".to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: UserId::default(),
        created_at: SystemTime::now(),
        staging: false,
        partial: false,
        blob_size: 0,
        hashes: HashMap::new(),
    };
    assert!(location.get_storage_path().is_ok());
    assert!(location.get_full_path().is_ok());

    location.backend_path = "../../etc/passwd".to_string();
    assert!(matches!(
        location.get_storage_path(),
        Err(BlobError::ConversionError(ConversionError::UnsafePath(_)))
    ));
    assert!(matches!(
        location.get_full_path(),
        Err(ConversionError::UnsafePath(_))
    ));
}

#[test]
fn location_keeps_stamp() {
    use crate::structs::storage::blob::BackendLocation;

    let location = BackendLocation {
        backend: BackendRef::Group(Ulid::from_bytes([6u8; 16])),
        storage_class: Some("cold".to_string()),
        root: "/data".to_string(),
        storage_bucket: "bucket".to_string(),
        backend_path: "object.bin".to_string(),
        ulid: Ulid::from_bytes([2u8; 16]),
        format: StoredFormat::default(),
        created_by: UserId::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 7,
        hashes: HashMap::new(),
    };

    let restored = BackendLocation::from_bytes(&location.to_bytes().unwrap()).unwrap();

    assert_eq!(location, restored);
}

#[test]
fn hidden_key_validates() {
    let namespace = Ulid::from_bytes([4u8; 16]);
    let key = HiddenBlobKey::new(
        BackendRef::node_default(),
        "/data".to_string(),
        "storage".to_string(),
        format!("_jobs/{namespace}/input_01"),
    )
    .unwrap();

    assert_eq!(key.namespace().unwrap(), namespace);
    assert_eq!(
        key.get_storage_path().unwrap(),
        format!("storage/_jobs/{namespace}/input_01")
    );
}

#[test]
fn hidden_key_rejects() {
    for path in [
        "bucket/object",
        "_jobs/not-a-ulid/input",
        "_jobs/01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "_jobs/01ARZ3NDEKTSV4RRFFQ69G5FAV/../escape",
    ] {
        assert!(
            HiddenBlobKey::new(
                BackendRef::node_default(),
                "/data".to_string(),
                "storage".to_string(),
                path.to_string(),
            )
            .is_err()
        );
    }
}

fn policy_ref(byte: u8) -> PlacementPolicyRef {
    PlacementPolicyRef {
        policy_id: Ulid::from_bytes([byte; 16]),
        digest: [byte; 32],
    }
}

fn sample_location(backend: BackendRef) -> BackendLocation {
    BackendLocation {
        backend,
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "storage".to_string(),
        backend_path: "object.bin".to_string(),
        ulid: Ulid::from_bytes([5u8; 16]),
        format: StoredFormat::default(),
        created_by: UserId::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 7,
        hashes: HashMap::new(),
    }
}

fn sample_copy(state: ManagedCopyState) -> ManagedCopyRecord {
    copy_with_refs(state, vec![policy_ref(3), policy_ref(2)]).unwrap()
}

fn copy_with_refs(
    state: ManagedCopyState,
    policies: Vec<PlacementPolicyRef>,
) -> Result<ManagedCopyRecord, PlacementPolicyError> {
    ManagedCopyRecord::new(
        VersionKey::new("bucket", "nested/object.bin", Ulid::from_bytes([1u8; 16])),
        NodeId::from_str("ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6")
            .unwrap(),
        sample_location(BackendRef::node_default()),
        policies,
        1_700_000_000_000,
        state,
    )
}

fn sample_bucket() -> BucketInfo {
    BucketInfo {
        group_id: Ulid::from_bytes([3u8; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 7,
        compression: Compression::Off,
        distribution: None,
    }
}

fn conflicting_refs() -> Vec<PlacementPolicyRef> {
    let mut refs = vec![policy_ref(1), policy_ref(1)];
    refs[1].digest = [2u8; 32];
    refs
}

#[test]
fn managed_copy_roundtrip() {
    for state in [
        ManagedCopyState::Registered,
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::Rejoin),
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::SubjectTransition),
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::PolicyViolation),
        ManagedCopyState::UnresolvedDeparted,
    ] {
        let record = sample_copy(state);
        let bytes = record.to_bytes().unwrap();
        let restored = ManagedCopyRecord::from_bytes(&bytes).unwrap();

        assert_eq!(record, restored);
        assert_eq!(restored.to_bytes().unwrap(), bytes);
        assert_eq!(state.is_serveable(), state == ManagedCopyState::Registered);
    }
}

#[test]
fn copy_refs_sorted() {
    // Two orderings of one ref set must produce the same stored bytes.
    let mut reversed = sample_copy(ManagedCopyState::Registered);
    reversed.policies = vec![policy_ref(2), policy_ref(3)];

    let record = sample_copy(ManagedCopyState::Registered);

    assert_eq!(record.policies, vec![policy_ref(2), policy_ref(3)]);
    assert_eq!(record.to_bytes().unwrap(), reversed.to_bytes().unwrap());
}

#[test]
fn copy_key_scans() {
    let version = VersionKey::new("bucket", "nested/object.bin", Ulid::from_bytes([1u8; 16]));
    let node = ManagedCopyKey::new(version.clone(), BackendRef::node_default());
    let group = ManagedCopyKey::new(
        version.clone(),
        BackendRef::Group(Ulid::from_bytes([4u8; 16])),
    );

    let node_bytes = node.to_bytes().unwrap();
    let group_bytes = group.to_bytes().unwrap();

    assert_ne!(node_bytes, group_bytes);
    assert_eq!(ManagedCopyKey::from_bytes(&node_bytes).unwrap(), node);
    assert_eq!(ManagedCopyKey::from_bytes(&group_bytes).unwrap(), group);
    let version_prefix = ManagedCopyKey::version_prefix(&version).unwrap();
    assert!(node_bytes.starts_with(&version_prefix));
    assert!(group_bytes.starts_with(&version_prefix));
    assert!(node_bytes.starts_with(&VersionKey::bucket_prefix("bucket").unwrap()));
    assert_eq!(sample_copy(ManagedCopyState::Registered).key(), node);
}

#[test]
fn version_policies_sorted() {
    // A version's stored ref set must not depend on the caller's order.
    let created_at = SystemTime::UNIX_EPOCH;
    let plain = BlobVersion::deleted(created_at, UserId::default());
    assert!(plain.placement_policies.is_empty());

    let version = BlobVersion::materialized(
        [1u8; 32],
        BackendRef::node_default(),
        EncodingClass::Raw,
        created_at,
        UserId::default(),
        None,
    )
    .with_policies(vec![policy_ref(9), policy_ref(4), policy_ref(9)])
    .unwrap();

    let bytes = version.to_bytes().unwrap();
    let restored = BlobVersion::from_bytes(&bytes).unwrap();

    assert_eq!(
        version.placement_policies,
        vec![policy_ref(4), policy_ref(9)]
    );
    assert_eq!(version, restored);
    assert_eq!(restored.to_bytes().unwrap(), bytes);
}

#[test]
fn owners_scan_exactly() {
    let archive = ArchiveKey::new(Ulid::from_bytes([0u8; 16]), BackendRef::Node("col".into()));
    let version = VersionKey::new("b", "k", Ulid::from_bytes([2u8; 16]));
    let owner = CopyOwner::new(archive.clone(), version);
    let key = owner.key().unwrap();
    assert_eq!(CopyOwner::from_key(&key).unwrap(), owner);
    assert!(key.starts_with(&CopyOwner::prefix(&archive)));
    // A backend whose name extends another never falls into its owner range.
    let longer = ArchiveKey::new(archive.archive_id, BackendRef::Node("cold".into()));
    let other = CopyOwner::new(longer.clone(), owner.version.clone());
    assert!(
        !other
            .key()
            .unwrap()
            .starts_with(&CopyOwner::prefix(&archive))
    );
    assert_eq!(
        CopyOwner::from_key(&other.key().unwrap()).unwrap().archive,
        longer
    );
}

#[test]
fn pending_versions_roundtrip() {
    let location = ArchiveKey::new(Ulid::from_bytes([4u8; 16]), BackendRef::node_default());
    assert_eq!(
        ArchiveKey::from_bytes(&location.to_bytes()).unwrap(),
        location
    );
    let grouped = ArchiveKey::new(
        location.archive_id,
        BackendRef::Group(Ulid::from_bytes([5u8; 16])),
    );
    assert_eq!(
        ArchiveKey::from_bytes(&grouped.to_bytes()).unwrap(),
        grouped
    );
    assert!(ArchiveKey::from_bytes(&[1u8; 8]).is_err());

    let version = BlobVersion::pending(
        location.clone(),
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    );
    let restored = BlobVersion::from_bytes(&version.to_bytes().unwrap()).unwrap();
    assert_eq!(restored, version);
    // A pending archive claims no content identity and no hash-keyed location.
    assert_eq!(restored.blob_hash(), None);
    assert_eq!(restored.location_key(), None);
    assert_eq!(restored.blob_backend(), None);
    assert!(!restored.is_materialized() && !restored.is_deleted());
    assert_eq!(restored.state.pending_archive(), Some(&location));
}

#[test]
fn bucket_defaults_roundtrip() {
    let info = sample_bucket()
        .with_policies(vec![policy_ref(6), policy_ref(1)])
        .unwrap();

    let bytes = info.to_bytes().unwrap();
    let restored = BucketInfo::from_bytes(&bytes).unwrap();

    assert_eq!(info.placement_policies, vec![policy_ref(1), policy_ref(6)]);
    assert_eq!(info, restored);
    assert_eq!(restored.to_bytes().unwrap(), bytes);
    // A default change is configuration, never bucket identity.
    assert_eq!(info.identity(), restored.identity());
}

#[test]
fn rejects_oversized_refs() {
    let refs = (0..=MAX_POLICY_REFS as u8)
        .map(policy_ref)
        .collect::<Vec<_>>();
    let version = BlobVersion::deleted(SystemTime::UNIX_EPOCH, UserId::default());

    assert_eq!(
        version.with_policies(refs.clone()),
        Err(PlacementPolicyError::RefCount)
    );
    assert_eq!(
        sample_bucket().with_policies(refs.clone()).err(),
        Some(PlacementPolicyError::RefCount)
    );
    assert_eq!(
        copy_with_refs(ManagedCopyState::Registered, refs).err(),
        Some(PlacementPolicyError::RefCount)
    );
}

#[test]
fn rejects_conflicting_refs() {
    // One policy id referenced with two digests contradicts immutability.
    let expected = PlacementPolicyError::ConflictingRefs {
        policy_id: Ulid::from_bytes([1u8; 16]),
    };
    let version = BlobVersion::deleted(SystemTime::UNIX_EPOCH, UserId::default());

    assert_eq!(version.with_policies(conflicting_refs()), Err(expected));
    assert!(sample_bucket().with_policies(conflicting_refs()).is_err());
    assert!(copy_with_refs(ManagedCopyState::Registered, conflicting_refs()).is_err());
}

#[test]
fn rejects_decoded_refs() {
    // Encoded elsewhere: decode must fail closed rather than repair the set.
    let mut version = BlobVersion::deleted(SystemTime::UNIX_EPOCH, UserId::default());
    version.placement_policies = (0..=MAX_POLICY_REFS as u8).map(policy_ref).collect();
    let bytes = postcard::to_allocvec(&version).unwrap();
    assert!(BlobVersion::from_bytes(&bytes).is_err());
    assert!(version.to_bytes().is_err());

    let mut record = sample_copy(ManagedCopyState::Registered);
    record.policies = conflicting_refs();
    let bytes = postcard::to_allocvec(&record).unwrap();
    assert!(ManagedCopyRecord::from_bytes(&bytes).is_err());
    assert!(record.to_bytes().is_err());

    let mut info = sample_bucket();
    info.placement_policies = vec![policy_ref(6), policy_ref(1)];
    let bytes = postcard::to_allocvec(&info).unwrap();
    assert!(BucketInfo::from_bytes(&bytes).is_err());
    assert!(info.to_bytes().is_err());
}

#[test]
fn bucket_cors_rules() {
    let config = BucketCorsConfiguration {
        rules: vec![BucketCorsRule {
            id: Some("rule-1".to_string()),
            allowed_origins: vec!["https://example.org".to_string()],
            allowed_methods: vec!["GET".to_string(), "PUT".to_string()],
            allowed_headers: vec!["authorization".to_string()],
            expose_headers: vec!["etag".to_string()],
            max_age_seconds: Some(600),
        }],
    };

    let restored = BucketCorsConfiguration::from_bytes(&config.to_bytes().unwrap()).unwrap();

    assert_eq!(config, restored);
}

#[test]
fn maps_key_extension() {
    assert_eq!(key_content_type("results/run/chart.PNG"), "image/png");
    assert_eq!(key_content_type("summary.json"), "application/json");
    assert_eq!(key_content_type("notes.md"), "text/markdown; charset=utf-8");
    // No extension, a dotfile, and an unknown suffix all stay opaque.
    assert_eq!(key_content_type("data/blob"), "application/octet-stream");
    assert_eq!(key_content_type(".bashrc"), "application/octet-stream");
    assert_eq!(key_content_type("a.unknown"), "application/octet-stream");
    assert_eq!(key_content_type("dir.png/file"), "application/octet-stream");
}
