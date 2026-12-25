//! Tests replication message round trips and the limits that reject malformed manifests and counts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::structs::storage::format::StoredFormat;
use std::time::Duration;

use super::{
    BaoReadRefusal, BaoReadRequest, BaoReadTarget, MAX_HASH_BYTES, MAX_REPLICATION_HASHES,
    MAX_REPLICATION_PARTS, MAX_REPLICATION_SOURCES, MAX_VALUE_BYTES, MaterializedBlobInfo,
    MultipartObjectMetadata, ReferenceAdvance, SyncOrigin, VersionReplicationManifest,
    VersionReplicationMessage,
};
use crate::errors::ConversionError;
use crate::structs::checksum::HASH_SHA256;
use crate::structs::checksum::Hasher;
use crate::structs::execution::source_access::SourceMetadata;
use crate::structs::execution::source_connector::SourceConnectorKind;
use crate::structs::execution::staging::{
    PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
};
use crate::structs::identity::auth::AuthContext;
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::policy::PlacementPolicyRef;
use crate::structs::storage::blob::{BackendLocation, BackendRef};
use crate::structs::storage::multipart::{
    MultipartChecksumType, MultipartObjectPart, MultipartObjectSummary,
};
use crate::structs::storage::replication::{ArunaArn, ReplicationItemKind};
use crate::testing::mutated;
use crate::user::id::UserId;
use std::collections::{BTreeMap, HashMap};
use std::time::SystemTime;
use ulid::Ulid;

fn test_realm_id() -> RealmId {
    RealmId::from_bytes([7u8; 32])
}

fn test_user_id() -> UserId {
    UserId::nil(test_realm_id())
}

fn make_manifest() -> VersionReplicationManifest {
    VersionReplicationManifest {
        bucket: "bucket".to_string(),
        key: "path/file.txt".to_string(),
        version_id: Ulid::from_parts(1, 1),
        group_id: Ulid::from_parts(2, 2),
        kind: ReplicationItemKind::DeleteMarker,
        created_at: SystemTime::UNIX_EPOCH + Duration::from_secs(1600000060),
        created_by: test_user_id(),
        current_version: true,
        current_version_generation: Some(1),
        auth_context: AuthContext {
            user_id: test_user_id(),
            realm_id: test_realm_id(),
            path_restrictions: None,
            session: None,
        },
        blob: None,
        source: None,
        multipart: None,
        reference_intent: false,
        origin: None,
        upstream_sources: Vec::new(),
        writer_auth_context: None,
        reference_metadata: None,
        metadata: HashMap::new(),
        reference_advance: None,
        reference_advance_count: None,
        placement_policies: Vec::new(),
        original_epoch: Default::default(),
        version_generation: 0,
        logical_identity: None,
        distribution: None,
        version_origin: None,
        version_hop: None,
        sync_source: None,
    }
}

fn make_advance() -> VersionReplicationManifest {
    let mut manifest = make_manifest();
    manifest.kind = ReplicationItemKind::Materialized;
    manifest.current_version_generation = Some(2);
    manifest.source = Some(VersionSourceBinding {
        strategy: StagingStrategy::Reference,
        descriptor: PortableSourceDescriptor {
            kind: SourceConnectorKind::Http,
            public_config: HashMap::new(),
            source_path: "path/file.txt".to_string(),
            version_selector: None,
            capabilities: Vec::new(),
            origin_node_id: None,
            namespace: None,
            root: None,
        },
        connector_id: Some(Ulid::from_parts(3, 3)),
        mirrors: Vec::new(),
    });
    manifest.reference_intent = true;
    manifest.reference_metadata = Some(SourceMetadata {
        content_length: 42,
        content_type: None,
        etag: None,
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    });
    manifest.origin = Some(SyncOrigin {
        relationship_id: Ulid::from_parts(4, 4),
        hop_count: 0,
    });
    manifest.reference_advance = Some(ReferenceAdvance {
        generation: 2,
        predecessor: Ulid::from(1u128),
    });
    manifest.reference_advance_count = Some(1);
    manifest
}

fn make_blob() -> MaterializedBlobInfo {
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "bucket".to_string(),
        backend_path: "path/file.txt".to_string(),
        ulid: Ulid::from_parts(5, 5),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::UNIX_EPOCH + Duration::from_secs(1600000120),
        staging: false,
        partial: false,
        blob_size: 42,
        hashes: HashMap::new(),
    };
    MaterializedBlobInfo {
        hash: [1u8; 32],
        size: 42,
        location,
    }
}

#[test]
fn bao_frames_roundtrip() {
    let request = VersionReplicationMessage::BaoReadRequest(BaoReadRequest {
        auth_context: AuthContext {
            user_id: test_user_id(),
            realm_id: test_realm_id(),
            path_restrictions: None,
            session: None,
        },
        realm_id: test_realm_id(),
        target: BaoReadTarget::Blake3([8u8; 32]),
        expected_blake3: Some([8u8; 32]),
        metadata_only: false,
        destination: None,
        known_refs: Vec::new(),
        range: None,
        disallow_encrypted: false,
    });
    let accepted = VersionReplicationMessage::BaoReadAccepted {
        size: 42,
        blake3: [8u8; 32],
        etag: Some("etag-1".to_string()),
        hashes: BTreeMap::from([(HASH_SHA256.to_string(), vec![9u8; 32])]),
        encrypted: true,
    };
    let refused = VersionReplicationMessage::BaoReadRefused(BaoReadRefusal::ReadDenied);

    for message in [request, accepted, refused] {
        assert_eq!(
            VersionReplicationMessage::from_bytes(&message.to_bytes().unwrap()).unwrap(),
            message
        );
    }
}

#[test]
fn message_roundtrips() {
    let mut manifest = make_manifest();
    manifest.origin = Some(SyncOrigin {
        relationship_id: Ulid::from(7u128),
        hop_count: 3,
    });
    manifest.upstream_sources.push(
        ArunaArn::s3_bucket(
            test_realm_id(),
            iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
            "source",
        )
        .unwrap(),
    );
    manifest.reference_metadata = Some(crate::structs::execution::source_access::SourceMetadata {
        content_length: 42,
        content_type: Some("text/plain".to_string()),
        etag: Some("etag-1".to_string()),
        last_modified: Some(SystemTime::UNIX_EPOCH),
        source_version: None,
        digests: Default::default(),
    });
    manifest
        .metadata
        .insert("mtime".to_string(), "1753272000.123456789".to_string());
    let message = VersionReplicationMessage::VersionManifest(manifest);
    let bytes = message.to_bytes().unwrap();

    assert_eq!(
        VersionReplicationMessage::from_bytes(&bytes).unwrap(),
        message
    );
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig {
        cases: 256,
        rng_seed: proptest::test_runner::RngSeed::Fixed(0x7e91_2026),
        failure_persistence: None,
        ..proptest::prelude::ProptestConfig::default()
    })]

    // An edited or arbitrary payload fails or decodes to a message whose encoding passes the
    // bounds again unchanged, so the normalization in `from_bytes` is stable.
    #[test]
    fn edited_messages_checked(
        sample in 0usize..3,
        edit in proptest::prelude::any::<(u8, usize, u8)>(),
        tail in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..64),
    ) {
        let advance = make_advance();
        let message = match sample {
            0 => VersionReplicationMessage::VersionManifest(make_manifest()),
            1 => VersionReplicationMessage::ReferenceAdvance {
                advance: advance.reference_advance.unwrap(),
                manifest: advance,
            },
            _ => VersionReplicationMessage::BaoReadAccepted {
                size: 42,
                blake3: [8u8; 32],
                etag: Some("etag-1".to_string()),
                hashes: BTreeMap::from([(HASH_SHA256.to_string(), vec![9u8; 32])]),
                encrypted: true,
            },
        };
        let bytes = message.to_bytes().unwrap();
        proptest::prop_assert_eq!(
            VersionReplicationMessage::from_bytes(&bytes).unwrap(),
            message
        );
        let edited = mutated(&bytes, edit.0, edit.1, edit.2);
        for input in [edited, [&bytes[..4], &tail[..]].concat()] {
            if let Ok(decoded) = VersionReplicationMessage::from_bytes(&input) {
                let encoded = decoded.to_bytes().unwrap();
                let again = VersionReplicationMessage::from_bytes(&encoded).unwrap();
                // Hash maps encode in any order, so the samples keep at most one entry per map.
                proptest::prop_assert_eq!(again.to_bytes().unwrap(), encoded);
            }
        }
    }
}

#[test]
fn invalid_prefix_rejected() {
    let message = VersionReplicationMessage::VersionManifest(make_manifest());
    let mut bytes = message.to_bytes().unwrap();
    bytes[0] = b'x';

    assert_eq!(
        VersionReplicationMessage::from_bytes(&bytes).unwrap_err(),
        ConversionError::FromStrError("invalid version replication message prefix".to_string())
    );
}

#[test]
fn rejects_noncanonical_refs() {
    // A governed manifest must carry the one canonical ref set or nothing.
    let mut manifest = make_manifest();
    manifest.placement_policies = vec![
        PlacementPolicyRef {
            policy_id: Ulid::from_bytes([6u8; 16]),
            digest: [6u8; 32],
        },
        PlacementPolicyRef {
            policy_id: Ulid::from_bytes([1u8; 16]),
            digest: [1u8; 32],
        },
    ];

    assert!(manifest.validate().is_err());
    manifest.placement_policies.reverse();
    assert!(manifest.validate().is_ok());
}

#[test]
fn rejects_truncated_manifest() {
    let mut bytes = VersionReplicationMessage::VersionManifest(make_manifest())
        .to_bytes()
        .unwrap();
    bytes.pop();

    assert!(VersionReplicationMessage::from_bytes(&bytes).is_err());
}

#[test]
fn accepted_hashes_bounded() {
    let hashes = (0..=MAX_REPLICATION_HASHES)
        .map(|index| (format!("hash-{index}"), vec![index as u8; 32]))
        .collect();
    let message = VersionReplicationMessage::BaoReadAccepted {
        size: 42,
        blake3: [8u8; 32],
        etag: None,
        hashes,
        encrypted: false,
    };

    assert!(VersionReplicationMessage::from_bytes(&message.to_bytes().unwrap()).is_err());
}

#[test]
fn accepted_truncation_rejected() {
    let mut bytes = VersionReplicationMessage::BaoReadAccepted {
        size: 42,
        blake3: [8u8; 32],
        etag: None,
        hashes: BTreeMap::from([(HASH_SHA256.to_string(), vec![9u8; 32])]),
        encrypted: false,
    }
    .to_bytes()
    .unwrap();
    bytes.pop();

    assert!(VersionReplicationMessage::from_bytes(&bytes).is_err());
}

#[test]
fn advance_roundtrip() {
    let manifest = make_advance();
    let message = VersionReplicationMessage::ReferenceAdvance {
        advance: manifest.reference_advance.unwrap(),
        manifest,
    };

    assert_eq!(
        VersionReplicationMessage::from_bytes(&message.to_bytes().unwrap()).unwrap(),
        message
    );
}

#[test]
fn rejects_invalid_advances() {
    let invalidators: [fn(&mut VersionReplicationManifest); 12] = [
        |manifest| manifest.current_version = false,
        |manifest| manifest.current_version_generation = None,
        |manifest| {
            manifest.current_version_generation = Some(0);
            manifest.reference_advance.as_mut().unwrap().generation = 0;
        },
        |manifest| {
            let version_id = manifest.version_id;
            manifest.reference_advance.as_mut().unwrap().predecessor = version_id;
        },
        |manifest| manifest.reference_intent = false,
        |manifest| manifest.kind = ReplicationItemKind::DeleteMarker,
        |manifest| manifest.blob = Some(make_blob()),
        |manifest| {
            manifest.multipart = Some(MultipartObjectMetadata {
                summary: MultipartObjectSummary {
                    checksum_type: MultipartChecksumType::Composite,
                    part_count: 0,
                    composite_hashes: HashMap::new(),
                },
                parts: Vec::new(),
                checksum_type: MultipartChecksumType::Composite,
            });
        },
        |manifest| manifest.source = None,
        |manifest| manifest.reference_metadata = None,
        |manifest| manifest.origin = None,
        |manifest| manifest.writer_auth_context = Some(manifest.auth_context.clone()),
    ];

    for invalidate in invalidators {
        let mut manifest = make_advance();
        invalidate(&mut manifest);
        let message = VersionReplicationMessage::ReferenceAdvance {
            advance: manifest.reference_advance.unwrap(),
            manifest,
        };
        assert_eq!(
            VersionReplicationMessage::from_bytes(&message.to_bytes().unwrap()).unwrap_err(),
            ConversionError::FromStrError(
                "replication manifest reference advance is invalid".to_string()
            )
        );
    }
}

// The cap only survives replication if every reference manifest carries a
// count in range and no other manifest carries one at all.
#[test]
fn rejects_invalid_counts() {
    let mut missing = make_advance();
    missing.reference_advance_count = None;
    let mut over_cap = make_advance();
    over_cap.reference_advance_count = Some(super::MAX_AUTO_ADVANCES + 1);
    let mut not_reference = make_manifest();
    not_reference.reference_advance_count = Some(0);

    for manifest in [missing, over_cap, not_reference] {
        let bytes = VersionReplicationMessage::VersionManifest(manifest)
            .to_bytes()
            .unwrap();
        assert_eq!(
            VersionReplicationMessage::from_bytes(&bytes).unwrap_err(),
            ConversionError::FromStrError(
                "replication manifest reference advance count is invalid".to_string()
            )
        );
    }
}

#[test]
fn rejects_source_count() {
    let source = ArunaArn::s3_bucket(
        test_realm_id(),
        iroh::SecretKey::from_bytes(&[3u8; 32]).public(),
        "source",
    )
    .unwrap();
    let mut manifest = make_manifest();
    manifest.upstream_sources = vec![source; MAX_REPLICATION_SOURCES + 1];
    let bytes = VersionReplicationMessage::VersionManifest(manifest)
        .to_bytes()
        .unwrap();

    assert!(VersionReplicationMessage::from_bytes(&bytes).is_err());
}

#[test]
fn accepts_five_sources() {
    // A five-step sync chain reaches hop_count 4 with five upstream sources.
    let mut manifest = make_manifest();
    manifest.origin = Some(SyncOrigin {
        relationship_id: Ulid::from(8u128),
        hop_count: 4,
    });
    manifest.upstream_sources = (1u8..=5)
        .map(|seed| {
            ArunaArn::s3_bucket(
                test_realm_id(),
                iroh::SecretKey::from_bytes(&[seed; 32]).public(),
                format!("source-{seed}"),
            )
            .unwrap()
        })
        .collect();
    let message = VersionReplicationMessage::VersionManifest(manifest);
    let bytes = message.to_bytes().unwrap();

    assert_eq!(
        VersionReplicationMessage::from_bytes(&bytes).unwrap(),
        message
    );
}

#[test]
fn rejects_metadata_size() {
    let mut manifest = make_manifest();
    manifest
        .metadata
        .insert("metadata".to_string(), "x".repeat(MAX_VALUE_BYTES + 1));
    let bytes = VersionReplicationMessage::VersionManifest(manifest)
        .to_bytes()
        .unwrap();

    assert!(VersionReplicationMessage::from_bytes(&bytes).is_err());
}

#[test]
fn rejects_part_count() {
    let part = MultipartObjectPart {
        part_number: 1,
        size: 5,
        hashes: HashMap::from([(HASH_SHA256.to_string(), vec![1u8; 32])]),
    };
    let mut manifest = make_manifest();
    manifest.multipart = Some(MultipartObjectMetadata {
        summary: MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: MAX_REPLICATION_PARTS + 1,
            composite_hashes: HashMap::new(),
        },
        parts: vec![part; MAX_REPLICATION_PARTS + 1],
        checksum_type: MultipartChecksumType::Composite,
    });
    let bytes = VersionReplicationMessage::VersionManifest(manifest)
        .to_bytes()
        .unwrap();

    assert!(VersionReplicationMessage::from_bytes(&bytes).is_err());
}

#[test]
fn rejects_hash_size() {
    let part = MultipartObjectPart {
        part_number: 1,
        size: 5,
        hashes: HashMap::from([(HASH_SHA256.to_string(), vec![1u8; MAX_HASH_BYTES + 1])]),
    };
    let mut manifest = make_manifest();
    manifest.multipart = Some(MultipartObjectMetadata {
        summary: MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: 1,
            composite_hashes: HashMap::new(),
        },
        parts: vec![part],
        checksum_type: MultipartChecksumType::Composite,
    });
    let bytes = VersionReplicationMessage::VersionManifest(manifest)
        .to_bytes()
        .unwrap();

    assert!(VersionReplicationMessage::from_bytes(&bytes).is_err());
}

#[test]
fn preserves_vrp1_hashes() {
    let part_digests = [vec![1u8; 32], vec![2u8; 32]];
    let parts = part_digests
        .iter()
        .enumerate()
        .map(|(index, digest)| MultipartObjectPart {
            part_number: u16::try_from(index + 1).unwrap(),
            size: 5,
            hashes: HashMap::from([(HASH_SHA256.to_string(), digest.clone())]),
        })
        .collect::<Vec<_>>();
    let combined = part_digests.concat();
    let composite_sha256 = Hasher::new_with_bytes(&combined).finalize().sha256.to_vec();
    let mut manifest = make_manifest();
    manifest.multipart = Some(MultipartObjectMetadata {
        summary: MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: parts.len(),
            composite_hashes: HashMap::from([(HASH_SHA256.to_string(), composite_sha256.clone())]),
        },
        parts,
        checksum_type: MultipartChecksumType::Composite,
    });

    let bytes = VersionReplicationMessage::VersionManifest(manifest)
        .to_bytes()
        .unwrap();
    let VersionReplicationMessage::VersionManifest(decoded) =
        VersionReplicationMessage::from_bytes(&bytes).unwrap()
    else {
        panic!("expected version manifest")
    };
    assert_eq!(
        decoded
            .multipart
            .unwrap()
            .summary
            .composite_hashes
            .get(HASH_SHA256),
        Some(&composite_sha256)
    );
    assert!(!decoded.reference_intent);
}
