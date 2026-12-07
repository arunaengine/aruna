//! Tests the preview list of draft files an anonymous reader could not fetch once public.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_runner::driver::{DriverContext, drive};

async fn restricted_files(
    context: &DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
    auth: &AuthContext,
    rocrate: &JsonValue,
) -> Result<RestrictedFilesPreview, MetadataError> {
    let preview = RestrictedFilesOperation::new((realm_id, node_id), auth.clone(), rocrate);
    drive(preview, context).await
}

#[test]
fn foreign_entities_skipped() {
    // Entities without an Aruna identity need no reads beyond the realm config.
    let realm_id = RealmId::from_bytes([1; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let rocrate = json!({"@graph": [{"@id": "https://example.test/a", "@type": "File"}]});
    let auth = AuthContext::anonymous(realm_id);
    let mut preview = RestrictedFilesOperation::new((realm_id, node_id), auth, &rocrate);
    preview.stamp(1);
    assert!(matches!(preview.first(), Ok(Next::Call(IoCall::Child(_)))));
    let config = Err::<RealmConfigDocument, _>(GetConfigError::DocumentNotFound);
    let done = preview.next(IoResult::Child(ChildOutcome::new(config)));
    let expected = RestrictedFilesPreview {
        files: Vec::new(),
        complete: true,
    };
    assert_eq!(done, Ok(Next::Done(expected)));
}
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, GROUP_KEYSPACE, PATHS_INDEX_KEYSPACE, REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::structs::identity::auth::{Actor, Role};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
};
use aruna_core::structs::storage::blob::{BucketInfo, HashIndex};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::replication::ARUNA_DATA_PREFIX;
use aruna_core::user::id::UserId;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use ulid::Ulid;

const BUCKET: &str = "reads";
const KEY: &str = "raw/one.csv";

struct Fixture {
    context: DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
    owner: AuthContext,
    hash: [u8; 32],
    permission_path: String,
    _tempdir: tempfile::TempDir,
}

async fn fixture(anonymous_read: bool) -> Fixture {
    let staging = aruna_test_harness::staging::setup_driver_context().await;
    let context = staging.driver_context;
    let realm_id = RealmId::from_bytes([61; 32]);
    let owner = UserId::local(Ulid::from_bytes([62; 16]), realm_id);
    let group_id = Ulid::from_bytes([63; 16]);
    let version_id = Ulid::from_bytes([64; 16]);
    let node_id = iroh::SecretKey::from_bytes(&[65; 32]).public();
    let hash = [66; 32];
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node_id, RealmNodeKind::Server);
    let mut realm_auth = RealmAuthorizationDocument::default_realm_doc(realm_id);
    if anonymous_read {
        let role_id = Ulid::from_bytes([67; 16]);
        realm_auth.roles.insert(
            role_id,
            Role {
                role_id,
                name: "everyone".to_string(),
                permissions: HashMap::from([(
                    format!("/{realm_id}/g/{group_id}/**"),
                    Permission::READ,
                )]),
                assigned_users: HashSet::from([UserId::nil(realm_id)]),
            },
        );
    }
    let group_auth = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    let group = Group {
        display_name: "preview".to_string(),
        group_id,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner,
    };
    let bucket = BucketInfo {
        group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: owner,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let alias = HashIndex::new(hash, version_id, realm_id, group_id, node_id, BUCKET, KEY);
    let writes = vec![
        (
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec().into(),
            config.to_bytes(&actor).unwrap().into(),
        ),
        (
            AUTH_KEYSPACE,
            realm_id.as_bytes().to_vec().into(),
            realm_auth.to_bytes(&actor).unwrap().into(),
        ),
        (
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec().into(),
            group_auth.to_bytes(&actor).unwrap().into(),
        ),
        (
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec().into(),
            group.to_bytes(&actor).unwrap().into(),
        ),
        (
            S3_BUCKET_KEYSPACE,
            BUCKET.as_bytes().to_vec().into(),
            bucket.to_bytes().unwrap().into(),
        ),
        (
            PATHS_INDEX_KEYSPACE,
            alias.to_bytes().unwrap().into(),
            Vec::new().into(),
        ),
    ];
    assert!(matches!(
        context
            .storage_handle
            .send_storage_effect(StorageEffect::BatchWrite {
                writes,
                txn_id: None
            })
            .await,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
    Fixture {
        context,
        realm_id,
        node_id,
        owner: AuthContext {
            user_id: owner,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        hash,
        permission_path: object_permission_path(realm_id, group_id, node_id, BUCKET, KEY),
        _tempdir: staging._tempdir,
    }
}

fn draft(hash: [u8; 32]) -> JsonValue {
    json!({
        "@graph": [
            {"@id": "./", "@type": "Dataset", "name": "draft"},
            {
                "@id": format!("{ARUNA_DATA_PREFIX}{}", hex::encode(hash)),
                "@type": "File",
                "name": "one.csv",
                "contentUrl": format!("s3://{BUCKET}/{KEY}")
            }
        ]
    })
}

#[tokio::test]
async fn lists_private_object() {
    let fixture = fixture(false).await;

    let restricted = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &draft(fixture.hash),
    )
    .await
    .unwrap();

    assert_eq!(restricted.files.len(), 1);
    assert_eq!(restricted.files[0].bucket.as_deref(), Some(BUCKET));
    assert_eq!(restricted.files[0].key.as_deref(), Some(KEY));
    assert_eq!(
        restricted.files[0].permission_path.as_deref(),
        Some(fixture.permission_path.as_str())
    );
}

#[tokio::test]
async fn skips_public_object() {
    let fixture = fixture(true).await;

    let restricted = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &draft(fixture.hash),
    )
    .await
    .unwrap();

    assert!(restricted.files.is_empty());
}

#[tokio::test]
async fn hides_foreign_object() {
    let fixture = fixture(false).await;
    let stranger = AuthContext {
        user_id: UserId::local(Ulid::from_bytes([68; 16]), fixture.realm_id),
        realm_id: fixture.realm_id,
        path_restrictions: None,
        session: None,
    };

    let restricted = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &stranger,
        &draft(fixture.hash),
    )
    .await
    .unwrap();

    assert_eq!(restricted.files.len(), 1);
    assert!(restricted.files[0].permission_path.is_none());
    assert!(restricted.files[0].bucket.is_none());
    assert!(restricted.files[0].key.is_none());
}

#[tokio::test]
async fn ignores_unknown_object() {
    let fixture = fixture(false).await;

    let restricted = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &draft([99; 32]),
    )
    .await
    .unwrap();

    assert!(restricted.files.is_empty());
    assert!(!restricted.complete);
}

async fn add_alias(fixture: &Fixture, group_id: GroupId, key: &str) {
    let alias = HashIndex::new(
        fixture.hash,
        Ulid::generate(),
        fixture.realm_id,
        group_id,
        fixture.node_id,
        BUCKET,
        key,
    );
    let event = fixture
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: PATHS_INDEX_KEYSPACE,
            key: alias.to_bytes().unwrap().into(),
            value: Vec::<u8>::new().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

#[tokio::test]
async fn skips_foreign_alias() {
    let fixture = fixture(true).await;
    add_alias(&fixture, Ulid::from_bytes([1; 16]), "foreign.csv").await;
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &draft(fixture.hash),
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(preview.complete);
}

#[tokio::test]
async fn marks_unavailable_policy() {
    let fixture = fixture(false).await;
    let event = fixture
        .context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: GROUP_KEYSPACE,
            key: Ulid::from_bytes([63; 16]).to_bytes().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::DeleteResult { .. })
    ));
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &draft(fixture.hash),
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(!preview.complete);
}

#[tokio::test]
async fn marks_alias_limit() {
    let fixture = fixture(false).await;
    for index in 0..MAX_ENTITY_PATHS {
        add_alias(
            &fixture,
            Ulid::from_bytes([63; 16]),
            &format!("alias-{index}.csv"),
        )
        .await;
    }
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &draft(fixture.hash),
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(!preview.complete);
}

#[tokio::test]
async fn marks_file_limit() {
    let fixture = fixture(true).await;
    let file = draft(fixture.hash)["@graph"][1].clone();
    let document = json!({"@graph": vec![file; MAX_DRAFT_FILES + 1]});
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &document,
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(!preview.complete);
}

#[tokio::test]
async fn marks_remote_exact() {
    let fixture = fixture(true).await;
    let remote = iroh::SecretKey::from_bytes(&[99; 32]).public();
    let exact = aruna_core::structs::storage::replication::VersionedObjectArn::new(
        fixture.realm_id,
        remote,
        BUCKET.to_string(),
        KEY.to_string(),
        Ulid::generate(),
    )
    .unwrap();
    let document = json!({"@graph": [{"@id": exact.to_w3id(), "@type": "File"}]});
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &document,
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(!preview.complete);
}

#[tokio::test]
async fn checks_anonymous_first() {
    let fixture = fixture(true).await;
    let mut caller = fixture.owner.clone();
    caller.path_restrictions = Some(vec![aruna_core::structs::identity::auth::PathRestriction {
        pattern: format!("/{}/g/*/meta/**", fixture.realm_id),
        permission: Permission::READ,
    }]);
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &caller,
        &draft(fixture.hash),
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(preview.complete);
}

#[tokio::test]
async fn skips_external_files() {
    let fixture = fixture(false).await;
    let document = json!({"@graph": [{"@id": "https://example.org/file.csv", "@type": "File"}]});
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &document,
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(preview.complete);
}

#[tokio::test]
async fn marks_missing_version() {
    let fixture = fixture(false).await;
    let exact = aruna_core::structs::storage::replication::VersionedObjectArn::new(
        fixture.realm_id,
        fixture.node_id,
        BUCKET,
        KEY,
        Ulid::generate(),
    )
    .unwrap();
    let document = json!({"@graph": [{"@id": exact.to_w3id(), "@type": "File"}]});
    let preview = restricted_files(
        &fixture.context,
        fixture.realm_id,
        fixture.node_id,
        &fixture.owner,
        &document,
    )
    .await
    .unwrap();
    assert!(preview.files.is_empty());
    assert!(!preview.complete);
}

#[test]
fn selects_data_entities() {
    let document = json!({
        "@graph": [
            {"@id": "./", "@type": "Dataset", "name": "draft"},
            {"@id": "one", "@type": "File", "contentUrl": "s3://reads/one.csv"},
            {"@id": "two", "@type": ["MediaObject", "Thing"],
             "contentUrl": ["s3://reads/two.csv", {"@id": "s3://reads/dup.csv"}]},
            {"@id": "three", "@type": "CreativeWork"}
        ]
    });

    let files = draft_files(&document);

    assert_eq!(
        files,
        vec![
            ("one".to_string(), vec!["s3://reads/one.csv".to_string()]),
            (
                "two".to_string(),
                vec![
                    "s3://reads/two.csv".to_string(),
                    "s3://reads/dup.csv".to_string()
                ]
            ),
        ]
    );
}

#[test]
fn ignores_missing_graph() {
    assert!(draft_files(&json!({"@id": "./"})).is_empty());
}
