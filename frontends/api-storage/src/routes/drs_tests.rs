//! Tests the DRS routes for object id parsing, access URLs, bulk limits and denied reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::download::{download_error, raw_id};
use super::objects::build_object_response;
use super::resolve::{owner_origin, parse_object_id, resolve_object};
use super::{
    DATA_PREFIX, DrsBulkBody, MAX_OBJECT_IDS, RequestedObjectId, ResolveOutcome, ResolvedObject,
    drs_denied_error, encode_component, get_authorizations, get_object, post_objects,
    routed_deadline,
};
use crate::server::state::ServerState;
use crate::tests::routes::{
    seed_group_docs, seed_realm_auth, seed_realm_config, test_state as build_state, test_storage,
};
use aruna_api::openapi::ApiDoc;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, S3_BUCKET_KEYSPACE};
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobLocationKey, BlobVersion, BucketInfo, VersionKey,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::object::get::GetObjectError;
use aruna_runner::testing::test_context;
use axum::Extension;
use axum::body::to_bytes;
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::SystemTime;
use tempfile::TempDir;
use ulid::Ulid;

fn materialized_location(blake3: [u8; 32]) -> BackendLocation {
    let mut hashes = HashMap::new();
    hashes.insert("blake3".to_string(), blake3.to_vec());
    hashes.insert("sha256".to_string(), vec![0xabu8; 32]);
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "objects".to_string(),
        backend_path: "blob.bin".to_string(),
        ulid: Ulid::from_bytes([2u8; 16]),
        format: StoredFormat::default(),
        created_by: UserId::nil(RealmId([3u8; 32])),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 42,
        hashes,
    }
}

fn test_realm_id() -> RealmId {
    RealmId::from_bytes(
        *ed25519_dalek::SigningKey::from_bytes(&[7u8; 32])
            .verifying_key()
            .as_bytes(),
    )
}

fn test_node_id() -> NodeId {
    NodeId::from_str("ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6").unwrap()
}

async fn test_state() -> (TempDir, Arc<ServerState>) {
    let (dir, storage) = test_storage();
    let state = build_state(
        Arc::new(test_context(storage)),
        test_realm_id(),
        test_node_id(),
        NodeCapabilities::user_node(test_realm_id()).expect("capabilities"),
    )
    .await;
    (dir, Arc::new(state))
}

async fn write_fixture(state: &ServerState, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    match state
        .get_ctx()
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key: key.into(),
            value: value.into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected fixture write event: {other:?}"),
    }
}

#[tokio::test]
async fn authorizations_shape() {
    let (_dir, state) = test_state().await;
    let response = get_authorizations(State(state), Path("object/id".to_string())).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({
            "drs_object_id": "object/id",
            "supported_types": ["BearerAuth"],
            "passport_auth_issuers": [],
            "bearer_auth_issuers": []
        })
    );
}

async fn seed_version(state: &ServerState) -> (AuthContext, AuthContext, VersionedObjectArn) {
    let realm_id = state.get_realm_id();
    let node_id = state.get_node_id();
    let group_id = Ulid::from_bytes([4u8; 16]);
    let owner = UserId::new(Ulid::from_bytes([5u8; 16]), realm_id);
    let denied = UserId::new(Ulid::from_bytes([6u8; 16]), realm_id);
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    // Request-policy loading fails closed without the realm config, the group
    // record, and the group auth document.
    seed_realm_config(&state.get_ctx(), realm_id, &actor).await;
    seed_group_docs(
        &state.get_ctx(),
        realm_id,
        &actor,
        group_id,
        "drs-group",
        owner,
    )
    .await;
    seed_realm_auth(&state.get_ctx(), realm_id, &actor).await;

    let bucket = "mybucket";
    let key = "path/file @ 1.txt";
    let version = Ulid::from_bytes([7u8; 16]);
    let hash = [0x33u8; 32];
    let location = materialized_location(hash);
    let bucket_info = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: owner,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    write_fixture(
        state,
        S3_BUCKET_KEYSPACE,
        bucket.as_bytes().to_vec(),
        bucket_info.to_bytes().expect("bucket serializes"),
    )
    .await;
    write_fixture(
        state,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new(bucket, key, version)
            .to_bytes()
            .expect("version key serializes"),
        BlobVersion::materialized(
            hash,
            BackendRef::node_default(),
            EncodingClass::Raw,
            SystemTime::UNIX_EPOCH,
            owner,
            None,
        )
        .to_bytes()
        .expect("version serializes"),
    )
    .await;
    write_fixture(
        state,
        BLOB_LOCATIONS_KEYSPACE,
        BlobLocationKey::new(hash, EncodingClass::Raw, location.backend.clone()).to_bytes(),
        location.to_bytes().expect("location serializes"),
    )
    .await;

    (
        AuthContext {
            user_id: owner,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        AuthContext {
            user_id: denied,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        VersionedObjectArn::new(realm_id, node_id, bucket, key, version).expect("versioned ARN"),
    )
}

#[test]
fn anonymous_denial_concealed() {
    let anonymous = drs_denied_error(true);
    assert_eq!(anonymous.status, axum::http::StatusCode::NOT_FOUND);
    assert_eq!(anonymous.message, "DRS object not found");

    let authenticated = drs_denied_error(false);
    assert_eq!(authenticated.status, axum::http::StatusCode::FORBIDDEN);
    assert_eq!(authenticated.message, "Forbidden");
}

#[test]
fn parses_w3id() {
    let expected_hash = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d,
        0x1e, 0x1f,
    ];
    let parsed = parse_object_id(
            "https://w3id.org/aruna/data/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .unwrap();

    match parsed {
        RequestedObjectId::CanonicalW3id(hash) => assert_eq!(hash, expected_hash),
        RequestedObjectId::ContentHashArn { .. } => panic!("expected canonical w3id id"),
        RequestedObjectId::VersionedObject(_) => panic!("expected canonical w3id id"),
        RequestedObjectId::GlobalVersion { .. } => panic!("expected canonical w3id id"),
    }
}

#[test]
fn parses_content_arn() {
    let realm_id = test_realm_id();
    let node_id = test_node_id();
    let arn = format!(
        "arn:aruna:{realm_id}:{node_id}:ch/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
    );

    let parsed = parse_object_id(&arn).unwrap();

    match parsed {
        RequestedObjectId::ContentHashArn {
            realm_id: parsed_realm_id,
            node_id: parsed_node_id,
            hash,
        } => {
            assert_eq!(parsed_realm_id, realm_id);
            assert_eq!(parsed_node_id, node_id);
            assert_eq!(
                hash,
                [
                    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c,
                    0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19,
                    0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
                ]
            );
        }
        RequestedObjectId::CanonicalW3id(_) => panic!("expected content-hash arn"),
        RequestedObjectId::VersionedObject(_) => panic!("expected content-hash arn"),
        RequestedObjectId::GlobalVersion { .. } => panic!("expected content-hash arn"),
    }
}

#[test]
fn rejects_malformed_version() {
    let realm_id = test_realm_id();
    let node_id = test_node_id();
    let bare = format!("arn:aruna:{realm_id}:{node_id}:s3/mybucket/path/file.txt@invalid");

    for object_id in [bare.clone(), format!("{DATA_PREFIX}{bare}")] {
        let error = parse_object_id(&object_id)
            .err()
            .expect("malformed version should be rejected");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(
            error
                .message
                .contains("versioned object ARN has an invalid ULID")
        );
    }
}

#[tokio::test]
async fn resolves_versioned_ids() {
    let (_dir, state) = test_state().await;
    let (auth, _, arn) = seed_version(state.as_ref()).await;

    for object_id in [arn.to_string(), arn.to_w3id()] {
        let outcome = resolve_object(state.as_ref(), &auth, &object_id, routed_deadline())
            .await
            .expect("version resolves");
        let ResolveOutcome::Found(resolved) = outcome else {
            panic!("expected resolved version");
        };
        assert_eq!(resolved.bucket, arn.bucket);
        assert_eq!(resolved.key, arn.key);
        assert_eq!(resolved.version_id, arn.version);
        assert_eq!(resolved.group_id, Ulid::from_bytes([4u8; 16]));
    }
}

#[tokio::test]
async fn names_standard_fields() {
    // Registries read the names of GA4GH service-info; the older name stays for its readers.
    let (_dir, state) = test_state().await;
    let peer = ConnectInfo("127.0.0.1:1".parse().unwrap());
    let (_, info) = super::get_service_info(State(state), peer, None, HeaderMap::new()).await;
    let info = serde_json::to_value(&info.0).unwrap();
    assert!(info["version"].is_string(), "{info}");
    assert_eq!(info["documentationUrl"], info["documentation_url"]);
    assert_eq!(info["maxBulkRequestLength"], MAX_OBJECT_IDS);
}

#[tokio::test]
async fn bulk_answers_alike() {
    // A request with the field name of GA4GH DRS is answered in the form of that standard.
    let (_dir, state) = test_state().await;
    let (auth, _, arn) = seed_version(state.as_ref()).await;
    let missing = format!("{DATA_PREFIX}{}", hex::encode([1u8; 32]));
    let ask = async |name: &str| {
        let body = serde_json::json!({ name: [arn.to_string(), &missing] });
        let response = post_objects(
            State(state.clone()),
            Extension(Some(auth.clone())),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            None,
            HeaderMap::new(),
            axum::Json(serde_json::from_value(body).unwrap()),
        )
        .await;
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
    };
    let older = ask("object_ids").await;
    assert_eq!(older["objects"][0]["object_id"], arn.to_string());
    assert_eq!(older["objects"][1]["result"]["status_code"], 404);
    let standard = ask("bulk_object_ids").await;
    let object = &older["objects"][0]["result"];
    let expected = serde_json::json!({
        "summary": { "requested": 2, "resolved": 1, "unresolved": 1 },
        "unresolved_drs_objects": [{ "error_code": 404, "object_ids": [missing] }],
        "resolved_drs_object": [object]
    });
    assert_eq!(standard, expected);
}

#[tokio::test]
async fn rejects_nonlocal_version() {
    let (_dir, state) = test_state().await;
    let auth = AuthContext {
        user_id: UserId::new(Ulid::from_bytes([5u8; 16]), state.get_realm_id()),
        realm_id: state.get_realm_id(),
        path_restrictions: None,
        session: None,
    };
    let other_node = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let other_realm = RealmId::from_bytes(
        *ed25519_dalek::SigningKey::from_bytes(&[9u8; 32])
            .verifying_key()
            .as_bytes(),
    );
    let version = Ulid::from_bytes([7u8; 16]);
    // A foreign realm is definitive absence; a foreign node is only unproven.
    let cases = [
        (
            VersionedObjectArn::new(
                other_realm,
                state.get_node_id(),
                "mybucket",
                "path/file.txt",
                version,
            )
            .unwrap(),
            StatusCode::NOT_FOUND,
        ),
        (
            VersionedObjectArn::new(
                state.get_realm_id(),
                other_node,
                "mybucket",
                "path/file.txt",
                version,
            )
            .unwrap(),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ];

    for (arn, expected) in cases {
        let response = get_object(
            State(state.clone()),
            Extension(Some(auth.clone())),
            Extension(None),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            None,
            HeaderMap::new(),
            Path(arn.to_string()),
        )
        .await;
        assert_eq!(response.status(), expected);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        let payload: serde_json::Value = serde_json::from_slice(&body).expect("typed error body");
        assert_eq!(payload["status_code"], expected.as_u16());
    }
}

#[tokio::test]
async fn enforces_version_auth() {
    let (_dir, state) = test_state().await;
    let (_, denied, arn) = seed_version(state.as_ref()).await;

    let outcome = resolve_object(state.as_ref(), &denied, &arn.to_string(), routed_deadline())
        .await
        .expect("authorization resolves");
    assert!(matches!(outcome, ResolveOutcome::Denied));
}

#[tokio::test]
async fn returns_missing_version() {
    let (_dir, state) = test_state().await;
    let (auth, _, arn) = seed_version(state.as_ref()).await;
    let missing = VersionedObjectArn::new(
        arn.realm_id,
        arn.node_id,
        arn.bucket,
        arn.key,
        Ulid::from_bytes([8u8; 16]),
    )
    .unwrap();

    let response = get_object(
        State(state),
        Extension(Some(auth)),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        HeaderMap::new(),
        Path(missing.to_string()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body");
    let payload: serde_json::Value = serde_json::from_slice(&body).expect("typed error body");
    assert_eq!(payload["status_code"], 404);
    assert_eq!(payload["msg"], "DRS object not found");
}

#[tokio::test]
async fn caps_bulk_ids() {
    // An uncapped list would let one anonymous request spend a routed probe
    // per identifier, so the cap is refused before anything is resolved.
    let (_dir, state) = test_state().await;
    let id = format!("{DATA_PREFIX}{}", hex::encode([1u8; 32]));
    let object_ids = std::iter::repeat_n(id, MAX_OBJECT_IDS + 1).collect();

    let response = post_objects(
        State(state),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        HeaderMap::new(),
        axum::Json(DrsBulkBody::Older { object_ids }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[test]
fn canonical_response_complete() {
    let blake3 = [0x11u8; 32];
    let canonical_w3id = format!("{DATA_PREFIX}{}", hex::encode(blake3));
    let resolved = ResolvedObject {
        bucket: "mybucket".to_string(),
        key: "path/file.txt".to_string(),
        group_id: Ulid::from_bytes([4u8; 16]),
        version_id: Ulid::from_bytes([5u8; 16]),
        canonical_w3id: canonical_w3id.clone(),
        requested_id: canonical_w3id.clone(),
        size: 42,
        hashes: materialized_location(blake3).hashes.into_iter().collect(),
        location: Some(materialized_location(blake3)),
        origin: None,
        holders: Vec::new(),
        pinned: None,
        answered_by: None,
        content_type: Some("application/octet-stream".to_string()),
    };

    let response = build_object_response("https://drs.example.test", &resolved);

    assert!(response.aliases.is_empty());
    assert_eq!(response.id, canonical_w3id);
    assert_eq!(response.checksums.len(), 2);
    assert!(
        response
            .checksums
            .iter()
            .any(|checksum| checksum.kind == "blake3" && checksum.checksum == hex::encode(blake3))
    );
    assert!(
        response
            .checksums
            .iter()
            .any(|checksum| checksum.kind == "sha256" && checksum.checksum == "ab".repeat(32))
    );
    assert_eq!(response.access_methods.len(), 1);
    assert_eq!(response.access_methods[0].kind, "https");
    let object = serde_json::to_value(&response).unwrap();
    let created = object["created_time"].as_str().unwrap_or_default();
    let created = chrono::DateTime::parse_from_rfc3339(created).unwrap();
    assert_eq!(created.timestamp_millis(), 0x0505_0505_0505);
    // No route answers an access id, so none may be promised.
    let method = serde_json::to_value(&response.access_methods[0]).unwrap();
    assert_eq!(method.get("access_id"), None);
    assert_eq!(
        response.access_methods[0].access_url.as_ref().unwrap().url,
        format!(
            "https://drs.example.test/api/v1/ga4gh/drs/v1/download?object_id={}",
            encode_component(&canonical_w3id)
        )
    );
}

#[test]
fn content_response_aliases() {
    let realm_id = test_realm_id();
    let node_id = test_node_id();
    let blake3 = [0x22u8; 32];
    let canonical_w3id = format!("{DATA_PREFIX}{}", hex::encode(blake3));
    let requested_id = format!("arn:aruna:{realm_id}:{node_id}:ch/{}", hex::encode(blake3));
    let resolved = ResolvedObject {
        bucket: "mybucket".to_string(),
        key: "path/file.txt".to_string(),
        group_id: Ulid::from_bytes([6u8; 16]),
        version_id: Ulid::from_bytes([7u8; 16]),
        canonical_w3id: canonical_w3id.clone(),
        requested_id: requested_id.clone(),
        size: 42,
        hashes: materialized_location(blake3).hashes.into_iter().collect(),
        location: Some(materialized_location(blake3)),
        origin: None,
        holders: Vec::new(),
        pinned: None,
        answered_by: None,
        content_type: Some("application/octet-stream".to_string()),
    };

    let response = build_object_response("https://drs.example.test", &resolved);

    assert_eq!(response.id, requested_id);
    assert_eq!(response.aliases, vec![canonical_w3id.clone()]);
    assert_eq!(response.checksums.len(), 2);
    assert_eq!(response.access_methods.len(), 1);
    assert_eq!(
        response.access_methods[0].access_url.as_ref().unwrap().url,
        format!(
            "https://drs.example.test/api/v1/ga4gh/drs/v1/download?object_id={}",
            encode_component(&requested_id)
        )
    );
}

#[test]
fn names_versioned_objects() {
    // All version ids of a realm start the same, so the end of the key names the object. One
    // asked for by its content hash is named after the hash, wherever the hash was found.
    let version_id = Ulid::from_bytes([5u8; 16]);
    let unnamed = format!("content-{version_id}");
    let hash = format!("{DATA_PREFIX}{}", hex::encode([9u8; 32]));
    for (asked, key, name) in [
        (None, "runs/a.csv", "a.csv"),
        (None, "runs/b 1.csv", "b_1.csv"),
        (None, "runs/", unnamed.as_str()),
        (None, "runs/..", unnamed.as_str()),
        (Some(hash), "runs/a.csv", "content-090909090909"),
    ] {
        let arn = VersionedObjectArn::new(test_realm_id(), test_node_id(), "data", key, version_id);
        let arn = arn.unwrap();
        let resolved = ResolvedObject {
            bucket: "data".to_string(),
            key: key.to_string(),
            group_id: Ulid::from_bytes([4u8; 16]),
            version_id,
            canonical_w3id: arn.to_w3id(),
            requested_id: asked.unwrap_or_else(|| arn.to_string()),
            size: 42,
            hashes: Default::default(),
            content_type: None,
            location: None,
            origin: None,
            holders: Vec::new(),
            pinned: None,
            answered_by: None,
        };
        let response = build_object_response("https://drs.example.test", &resolved);
        assert_eq!(response.name, name, "{key}");
    }
}

#[tokio::test]
async fn routed_uses_origin() {
    use aruna_core::keyspaces::NODE_INFO_KEYSPACE;
    use aruna_core::structs::storage::node_info::{
        AdvertisementEpoch, NodeInfoDocument, NodeUrls, NodeUtilization, node_info_key,
    };

    let (_dir, state) = test_state().await;
    let owner = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    assert_eq!(owner_origin(&state, owner).await.unwrap(), None);
    let document = NodeInfoDocument {
        node_id: owner,
        executors: Vec::new(),
        labels: Default::default(),
        urls: NodeUrls {
            api: Some("https://owner.example/".to_string()),
            s3: None,
        },
        utilization: NodeUtilization {
            storage_bytes_used: 0,
            documents_held: None,
            load_permille: None,
            heartbeat_at_ms: 1_700_000_000_000,
            download_slots: None,
            storage_capacity_bytes: None,
        },
        updated_at_ms: 1_700_000_000_500,
        epoch: AdvertisementEpoch {
            membership_generation: 1,
            publisher_generation: 1,
            observed_at_ms: 1_700_000_000_500,
        },
        compute_draining: false,
        leaving: false,
        demand: Default::default(),
        reservation: Default::default(),
    };
    write_fixture(
        &state,
        NODE_INFO_KEYSPACE,
        node_info_key(owner),
        document.to_bytes().unwrap(),
    )
    .await;
    let origin = owner_origin(&state, owner).await.unwrap();
    assert_eq!(origin.as_deref(), Some("https://owner.example"));

    let arn = VersionedObjectArn::new(
        state.get_realm_id(),
        owner,
        "mybucket",
        "path/file.txt",
        Ulid::from_bytes([5u8; 16]),
    )
    .unwrap();
    let resolved = ResolvedObject {
        bucket: "mybucket".to_string(),
        key: "path/file.txt".to_string(),
        group_id: Ulid::from_bytes([4u8; 16]),
        version_id: Ulid::from_bytes([5u8; 16]),
        canonical_w3id: arn.to_w3id(),
        requested_id: arn.to_string(),
        size: 42,
        hashes: Default::default(),
        content_type: None,
        location: None,
        origin,
        holders: Vec::new(),
        pinned: None,
        answered_by: None,
    };
    let response = build_object_response("https://local.example", &resolved);
    assert_eq!(response.access_methods.len(), 1);
    assert_eq!(
        response.access_methods[0].access_url.as_ref().unwrap().url,
        format!(
            "https://owner.example/api/v1/ga4gh/drs/v1/download?object_id={}",
            encode_component(&arn.to_string())
        )
    );
}

// A lost historical observation is not a server fault, drift is transient,
// and an exhausted binding needs a rebind: three distinct statuses.
#[test]
fn maps_reference_errors() {
    for (error, status) in [
        (
            GetObjectError::HistoricalReferenceUnavailable,
            StatusCode::NOT_FOUND,
        ),
        (
            GetObjectError::ReferenceSourceChanged,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            GetObjectError::ReferenceAdvanceExhausted,
            StatusCode::CONFLICT,
        ),
        (GetObjectError::FileChanged, StatusCode::PRECONDITION_FAILED),
        (
            GetObjectError::BackendMissing(BackendRef::node_default()),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (GetObjectError::NoSuchKey, StatusCode::NOT_FOUND),
        (
            GetObjectError::GetObjectFailed,
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ] {
        assert_eq!(download_error(error).status(), status);
    }
}

#[test]
fn parses_global_versions() {
    // The URL form and the short path form name the same version.
    let id = aruna_core::structs::storage::global_id::GlobalId::Version {
        realm_id: test_realm_id(),
        version_id: Ulid::from_bytes([5u8; 16]),
    };
    for form in [id.to_url(), id.to_string()] {
        match parse_object_id(&form).unwrap() {
            RequestedObjectId::GlobalVersion {
                realm_id,
                version_id,
            } => assert_eq!(
                (realm_id, version_id),
                (test_realm_id(), Ulid::from_bytes([5; 16]))
            ),
            _ => panic!("expected a global version id"),
        }
    }
    let bucket = format!("/{}/{}/", test_realm_id(), Ulid::from_bytes([6u8; 16]));
    let error = parse_object_id(&bucket).err().unwrap();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn pinned_holder_url() {
    // A chosen holder's access URL serves there and never chooses again.
    let resolved = ResolvedObject {
        bucket: "spire".to_string(),
        key: "a.fa".to_string(),
        group_id: Ulid::from_bytes([4u8; 16]),
        version_id: Ulid::from_bytes([5u8; 16]),
        canonical_w3id: "https://w3id.org/aruna/data/x".to_string(),
        requested_id: "/realm/version".to_string(),
        size: 42,
        hashes: Default::default(),
        content_type: None,
        location: None,
        origin: Some("https://answered.example".to_string()),
        holders: vec![test_node_id()],
        pinned: Some("https://holder.example".to_string()),
        answered_by: None,
    };
    let response = build_object_response("https://local.example", &resolved);
    assert_eq!(
        response.access_methods[0].access_url.as_ref().unwrap().url,
        format!(
            "https://holder.example/api/v1/ga4gh/drs/v1/download?object_id={}&here=true",
            encode_component("/realm/version")
        )
    );
}

#[test]
fn local_holder_pinned() {
    // A holder that chose itself pins its own URL, so the download never chooses again.
    let blake3 = [0x22u8; 32];
    let resolved = ResolvedObject {
        bucket: "spire".to_string(),
        key: "a.fa".to_string(),
        group_id: Ulid::from_bytes([4u8; 16]),
        version_id: Ulid::from_bytes([5u8; 16]),
        canonical_w3id: "https://w3id.org/aruna/data/x".to_string(),
        requested_id: "/realm/version".to_string(),
        size: 42,
        hashes: Default::default(),
        content_type: None,
        location: Some(materialized_location(blake3)),
        origin: None,
        holders: vec![test_node_id()],
        pinned: None,
        answered_by: None,
    };
    let response = build_object_response("https://local.example", &resolved);
    assert_eq!(
        response.access_methods[0].access_url.as_ref().unwrap().url,
        format!(
            "https://local.example/api/v1/ga4gh/drs/v1/download?object_id={}&here=true",
            encode_component("/realm/version")
        )
    );
}

// Operators reading the spec must see the reference statuses the route can
// actually return.
#[test]
fn download_declares_statuses() {
    let openapi = ApiDoc::openapi();
    let responses = &openapi
        .paths
        .paths
        .get("/ga4gh/drs/v1/download")
        .expect("download path")
        .get
        .as_ref()
        .expect("download operation")
        .responses
        .responses;
    for status in ["307", "404", "409", "503"] {
        assert!(responses.contains_key(status), "missing {status}");
    }
}

#[test]
fn openapi_has_drs() {
    let openapi = ApiDoc::openapi();
    assert!(
        openapi
            .paths
            .paths
            .contains_key("/ga4gh/drs/v1/service-info")
    );
    assert!(openapi.paths.paths.contains_key("/ga4gh/drs/v1/objects"));
    assert!(
        openapi
            .paths
            .paths
            .contains_key("/ga4gh/drs/v1/objects/{object_id}")
    );
    assert!(openapi.paths.paths.contains_key("/ga4gh/drs/v1/download"));
    let _ = DATA_PREFIX;
}

#[test]
fn keeps_encoded_keys() {
    let realm_id = RealmId::from_bytes([3; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let version = Ulid::from_bytes([7; 16]);
    let arn = VersionedObjectArn::new(realm_id, node_id, "b", "a b", version).unwrap();
    let w3id = arn.to_w3id();
    let id = w3id.strip_prefix(DATA_PREFIX).unwrap();
    // A decoded path would no longer be the canonical ARN and be refused.
    let uri: http::Uri = format!("/resolve/{id}").parse().unwrap();
    let raw = raw_id(&uri).unwrap();
    assert_eq!(raw, id);
    assert!(matches!(
        parse_object_id(&format!("{DATA_PREFIX}{raw}")),
        Ok(RequestedObjectId::VersionedObject(_))
    ));
}

#[test]
fn full_downloads_retry() {
    let full = super::drs_error(StatusCode::TOO_MANY_REQUESTS, "download capacity exhausted");
    assert!(full.headers().contains_key("retry-after"));
}

#[test]
fn hides_internal_error() {
    let error = super::DrsError::internal("secret path");
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(error.message, "internal server error");
}

mod global {
    use super::super::holders::issue_ticket;
    use super::super::*;
    use crate::auth::ValidatedBearer;
    use crate::lookup::bucket_info;
    use crate::routes::storage::writes::{WriteObjectInput, store_text};
    use crate::tests::distributed::{
        BUCKET, Node, PEER, distribute, mirror, node_id, node_state, peer_heartbeat, publish_api,
        unsigned_token,
    };
    use aruna_clock::unix_timestamp_millis;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::storage::global_id::GlobalId;
    use aruna_ops_data::distribution::ticket::TicketInput;
    use axum::body::to_bytes;
    use axum::extract::{ConnectInfo, Path, Query, State};
    use axum::http::HeaderMap;
    use axum::{Extension, Json};

    const PEER_API: &str = "https://peer.example";

    /// Stores `a.md` in the bucket and returns its global id.
    async fn stored(node: &Node) -> String {
        let info = bucket_info(&node.state, BUCKET).await.unwrap();
        let input = WriteObjectInput {
            node_id: None,
            bucket: BUCKET.to_string(),
            key: "a.md".to_string(),
            text: "bytes".to_string(),
            content_type: None,
        };
        let output = store_text(&node.state, &node.owner, &info, input, Default::default())
            .await
            .unwrap();
        let version_id = output.version_id.parse().unwrap();
        GlobalId::Version {
            realm_id: node.state.get_realm_id(),
            version_id,
        }
        .to_url()
    }

    async fn resolve(
        node: &Node,
        (auth, bearer): (Option<&AuthContext>, Option<&str>),
        id: &str,
        (here, ticket): (bool, Option<String>),
    ) -> Response {
        let path = id.strip_prefix(DATA_PREFIX).unwrap();
        resolve_data(
            State(node.state.clone()),
            Extension(auth.cloned()),
            Extension(bearer.map(ValidatedBearer::new_for_test)),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            HeaderMap::new(),
            format!("/api/v1/resolve/{path}").parse().unwrap(),
            Query(ResolveQuery { here, ticket }),
        )
        .await
    }

    async fn body(response: Response) -> String {
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    async fn object(node: &Node, id: &str) -> serde_json::Value {
        let response = get_object(
            State(node.state.clone()),
            Extension(Some(node.owner.clone())),
            Extension(None),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            None,
            HeaderMap::new(),
            Path(id.to_string()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_str(&body(response).await).unwrap()
    }

    #[tokio::test]
    async fn serves_global_version() {
        let node = node_state().await;
        distribute(&node.state, node.group_id, BUCKET).await;
        let id = stored(&node).await;
        let owner = Some(&node.owner);

        let served = resolve(&node, (owner, None), &id, (false, None)).await;
        assert_eq!(served.status(), StatusCode::OK);
        assert_eq!(served.headers()[http::header::CONTENT_LENGTH], "5");
        assert_eq!(body(served).await, "bytes");
        let found = object(&node, &id).await;
        assert_eq!(found["size"], 5);
        assert_eq!(found["mime_type"], "text/plain; charset=utf-8");

        let anonymous = resolve(&node, (None, None), &id, (false, None)).await;
        assert_eq!(anonymous.status(), StatusCode::NOT_FOUND);
        let stranger = resolve(&node, (Some(&node.stranger), None), &id, (false, None)).await;
        assert_eq!(stranger.status(), StatusCode::FORBIDDEN);
        let version_id = id.rsplit('/').next().unwrap().parse().unwrap();
        let foreign = GlobalId::Version {
            realm_id: RealmId([9; 32]),
            version_id,
        };
        let elsewhere = resolve(&node, (owner, None), &foreign.to_url(), (false, None)).await;
        assert_eq!(elsewhere.status(), StatusCode::NOT_FOUND);
        let unnamed = resolve_data(
            State(node.state.clone()),
            Extension(None),
            Extension(None),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            HeaderMap::new(),
            "/api/v1/objects".parse().unwrap(),
            Query(ResolveQuery {
                here: false,
                ticket: None,
            }),
        )
        .await;
        assert_eq!(unnamed.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn redirects_to_holder() {
        let node = node_state().await;
        mirror(&node.state, node.group_id, BUCKET).await;
        let id = stored(&node).await;
        publish_api(&node.state, node_id(PEER), PEER_API).await;
        peer_heartbeat(&node.state).await;
        let owner = Some(&node.owner);
        let token = unsigned_token(&node.owner);

        // A caller whose token a ticket can name is sent to the chosen holder.
        let redirect = resolve(&node, (owner, Some(&token)), &id, (false, None)).await;
        assert_eq!(redirect.status(), StatusCode::TEMPORARY_REDIRECT);
        let headers = redirect.headers();
        assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
        let location = headers[http::header::LOCATION].to_str().unwrap();
        let pinned = format!("{PEER_API}/api/v1/ga4gh/drs/v1/download?object_id=");
        assert!(location.starts_with(&pinned));
        assert!(location.contains("&here=true&ticket="));

        // A credential no ticket can carry is served here, where the bytes are.
        let opaque = resolve(&node, (owner, Some("opaque")), &id, (false, None)).await;
        assert_eq!(opaque.status(), StatusCode::OK);

        // A pinned url is served here.
        let here = resolve(&node, (owner, Some(&token)), &id, (true, None)).await;
        assert_eq!(here.status(), StatusCode::OK);

        let access = object(&node, &id).await["access_methods"][0]["access_url"]["url"].clone();
        assert!(access.as_str().unwrap().starts_with(PEER_API));
        let bulk = post_objects(
            State(node.state.clone()),
            Extension(Some(node.owner.clone())),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            None,
            HeaderMap::new(),
            Json(DrsBulkBody::Older {
                object_ids: vec![id.clone()],
            }),
        )
        .await;
        assert_eq!(bulk.status(), StatusCode::OK);
        assert!(body(bulk).await.contains(PEER_API));
    }

    #[tokio::test]
    async fn refuses_foreign_tickets() {
        let node = node_state().await;
        mirror(&node.state, node.group_id, BUCKET).await;
        let id = stored(&node).await;
        let garbage = resolve(
            &node,
            (None, None),
            &id,
            (false, Some("not-a-ticket".into())),
        );
        assert_eq!(garbage.await.status(), StatusCode::FORBIDDEN);

        // The ticket of a redirect names the peer; this node refuses to redeem it.
        publish_api(&node.state, node_id(PEER), PEER_API).await;
        peer_heartbeat(&node.state).await;
        let token = unsigned_token(&node.owner);
        let redirect = resolve(&node, (Some(&node.owner), Some(&token)), &id, (false, None)).await;
        let location = redirect.headers()[http::header::LOCATION]
            .to_str()
            .unwrap()
            .to_string();
        let ticket = location.split("&ticket=").nth(1).unwrap().to_string();
        let foreign = resolve(&node, (None, None), &id, (false, Some(ticket))).await;
        assert_eq!(foreign.status(), StatusCode::FORBIDDEN);
    }

    async fn download(
        node: &Node,
        auth: Option<&AuthContext>,
        id: &str,
        ticket: Option<String>,
    ) -> Response {
        download_object(
            State(node.state.clone()),
            Extension(auth.cloned()),
            Extension(None),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            HeaderMap::new(),
            Query(DownloadQuery {
                object_id: id.to_string(),
                here: false,
                ticket,
            }),
        )
        .await
    }

    async fn object_status(node: &Node, auth: &AuthContext, id: &str) -> StatusCode {
        get_object(
            State(node.state.clone()),
            Extension(Some(auth.clone())),
            Extension(None),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            None,
            HeaderMap::new(),
            Path(id.to_string()),
        )
        .await
        .status()
    }

    #[tokio::test]
    async fn downloads_by_query() {
        let node = node_state().await;
        distribute(&node.state, node.group_id, BUCKET).await;
        let id = stored(&node).await;
        let served = download(&node, Some(&node.owner), &id, None).await;
        assert_eq!(served.status(), StatusCode::OK);
        assert_eq!(body(served).await, "bytes");
        // A set id names no object.
        let set = GlobalId::Set {
            realm_id: node.state.get_realm_id(),
            set_id: ulid::Ulid::from_bytes([3; 16]),
            prefix: String::new(),
        };
        let named = download(&node, Some(&node.owner), &set.to_url(), None).await;
        assert_eq!(named.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn member_arns_resolve() {
        let node = node_state().await;
        distribute(&node.state, node.group_id, BUCKET).await;
        let id = stored(&node).await;
        let version_id = id.rsplit('/').next().unwrap().parse().unwrap();
        let arn = |version_id| {
            VersionedObjectArn::new(
                node.state.get_realm_id(),
                node.state.get_node_id(),
                BUCKET,
                "a.md",
                version_id,
            )
            .unwrap()
            .to_string()
        };
        // A member bucket's object answers under its global id.
        let found = get_object(
            State(node.state.clone()),
            Extension(Some(node.owner.clone())),
            Extension(None),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            None,
            HeaderMap::new(),
            Path(arn(version_id)),
        )
        .await;
        assert_eq!(found.status(), StatusCode::OK);
        let found: serde_json::Value = serde_json::from_str(&body(found).await).unwrap();
        assert_eq!(found["aliases"], serde_json::json!([id]));
        // A node ARN proves no absence in a distributed bucket.
        let missing = arn(ulid::Ulid::from_bytes([4; 16]));
        assert_eq!(
            object_status(&node, &node.owner, &missing).await,
            StatusCode::CONFLICT
        );
    }

    #[tokio::test]
    async fn content_hashes_searched() {
        let node = node_state().await;
        mirror(&node.state, node.group_id, BUCKET).await;
        stored(&node).await;
        // A hash nothing holds is searched in the distributed indexes and stays absent.
        let unknown = format!("{DATA_PREFIX}{}", hex::encode([7u8; 32]));
        assert_eq!(
            object_status(&node, &node.owner, &unknown).await,
            StatusCode::NOT_FOUND
        );
        // A caller who may not read the local copy is refused the distributed one too.
        let known = format!("{DATA_PREFIX}{}", blake3::hash(b"bytes").to_hex());
        let found = object(&node, &known).await;
        assert_eq!(found["mime_type"], "text/plain; charset=utf-8");
        assert_eq!(
            object_status(&node, &node.stranger, &known).await,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            object_status(&node, &node.owner, &known).await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn lost_bytes_unavailable() {
        use aruna_core::effects::StorageEffect;
        use aruna_core::keyspaces::BLOB_VERSIONS_KEYSPACE;
        use aruna_core::structs::storage::blob::VersionKey;
        let node = node_state().await;
        mirror(&node.state, node.group_id, BUCKET).await;
        let id = stored(&node).await;
        let version_id = id.rsplit('/').next().unwrap().parse().unwrap();
        let key = VersionKey::new(BUCKET, "a.md", version_id)
            .to_bytes()
            .unwrap();
        let delete = StorageEffect::Delete {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: key.into(),
            txn_id: None,
        };
        node.state
            .get_ctx()
            .storage_handle
            .send_storage_effect(delete)
            .await;
        // The index names the version, but no holder answered for the missing bytes.
        assert_eq!(
            object_status(&node, &node.owner, &id).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn redeems_own_tickets() {
        use aruna_ops_identity::auth::error::token_grant;
        let node = node_state().await;
        distribute(&node.state, node.group_id, BUCKET).await;
        let id = stored(&node).await;
        let input = TicketInput {
            target: node.state.get_node_id(),
            user_id: node.owner.user_id,
            grant: token_grant(&unsigned_token(&node.owner)).unwrap(),
            restrictions: None,
            session: None,
            object_id: id.clone(),
        };
        let now = unix_timestamp_millis() / 1000;
        let ticket = issue_ticket(&node.state.get_ctx(), input, now).unwrap();
        let ticket = ticket.encode().unwrap();
        let first = download(&node, None, &id, Some(ticket.clone())).await;
        assert_eq!(first.status(), StatusCode::OK);
        // A ticket is spent by its first download.
        let again = download(&node, None, &id, Some(ticket)).await;
        assert_eq!(again.status(), StatusCode::FORBIDDEN);
    }
}
