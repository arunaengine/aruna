//! A storage check finds current versions whose copy cannot be served and resumes from stored
//! progress; its cleanup deletes only versions still broken and unchanged since the check.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::UNIX_EPOCH;

use crate::blob_node::{
    BUCKET, TestContext, blob_files, put, read, realm_id, run, setup_context, version, write_value,
};
use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BACKEND_IMPORT_KEYSPACE, BACKEND_INDEX_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
    BLOB_VERSIONS_KEYSPACE, GROUP_KEYSPACE, IMPORTED_OBJECT_KEYSPACE, MANAGED_COPY_KEYSPACE,
    REALM_CONFIG_KEYSPACE, RENAMED_ROW_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::storage::backend_import::{ImportedObject, object_key};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, ManagedCopyRecord, ManagedCopyState, VersionKey,
};
use aruna_core::structs::storage::broken::BrokenReason;
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
use aruna_ops_data::blob::migration::broken::{ListBrokenOperation, ReadCheckOperation};
use aruna_ops_data::s3::bucket::compression::PutCompressionOperation;
use aruna_ops_data::s3::bucket::storage_check::StartCheckOperation;
use aruna_ops_data::s3::bucket::storage_move::StartMoveOperation;
use aruna_ops_data::s3::object::delete::DeleteObjectInput;
use aruna_ops_data::testing::import_rule;
use aruna_ops_data::transfer::broken::{CleanBrokenOperation, Cleaned};
use aruna_ops_identity::groups::backends::{backend_key, index_key};
use aruna_runner::driver::drive;
use ulid::Ulid;

/// Deletes the stored file of a version from the backend; returns its path and bytes.
async fn lose_blob(context: &TestContext, key: &str, version_id: Ulid) -> (PathBuf, Vec<u8>) {
    let version = version(context, key, version_id).await;
    let row = version.location_key().unwrap().to_bytes();
    let row = read(context, BLOB_LOCATIONS_KEYSPACE, row).await.unwrap();
    let location = BackendLocation::from_bytes(&row).unwrap();
    let files = blob_files(&context.temp_dir.path().join("blobstore"));
    let file = (files.into_iter())
        .find(|file| file.to_string_lossy().ends_with(&location.backend_path))
        .expect("the stored file");
    let bytes = std::fs::read(&file).unwrap();
    std::fs::remove_file(&file).unwrap();
    (file, bytes)
}

async fn start_check(context: &TestContext) {
    let operation = StartCheckOperation::new(BUCKET.to_string(), context.group_id, 1);
    drive(operation, &context.driver).await.unwrap();
}

/// Makes the bucket's creator the admin of its group, so a cleanup may delete; returns the
/// creator's auth.
async fn seed_owner(context: &TestContext) -> AuthContext {
    let storage = &context.driver.storage_handle;
    let actor = owner(context);
    seed_role(context, RealmNodeKind::Server).await;
    let (group_id, realm) = (context.group_id, actor.realm_id);
    let realm_doc = RealmAuthorizationDocument::default_realm_doc(realm);
    let rules = GroupAuthorizationDocument::default_group_doc(actor.user_id, realm, group_id);
    let group = Group {
        display_name: "lab".to_string(),
        group_id,
        realm_id: realm,
        roles: HashSet::new(),
        owner: actor.user_id,
    };
    let (realm_key, group_key) = (realm.as_bytes().to_vec(), group_id.to_bytes().to_vec());
    let rows = [
        (AUTH_KEYSPACE, realm_key, realm_doc.to_bytes(&actor)),
        (AUTH_KEYSPACE, group_key.clone(), rules.to_bytes(&actor)),
        (GROUP_KEYSPACE, group_key, group.to_bytes(&actor)),
    ];
    for (space, key, value) in rows {
        let value = value.unwrap();
        write_value(storage, space, key, value).await.unwrap();
    }
    AuthContext {
        user_id: context.user_id,
        realm_id: realm,
        path_restrictions: None,
        session: None,
    }
}

/// The bucket's creator, acting on the fixture's server node.
fn owner(context: &TestContext) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        user_id: context.user_id,
        realm_id: realm_id(),
    }
}

/// Records this node in the realm config as `kind`, beside the fixture's server node.
async fn seed_role(context: &TestContext, kind: RealmNodeKind) {
    let actor = owner(context);
    let node = context.driver.net_handle.as_ref().unwrap().node_id();
    let mut config = RealmConfigDocument::new(actor.realm_id, Vec::new(), 3);
    config.seed_default_placement();
    config.ensure_node(actor.node_id, RealmNodeKind::Server);
    config.ensure_node(node, kind);
    config.seed_job_control(actor.node_id, 0);
    let key = actor.realm_id.as_bytes().to_vec();
    let value = config.to_bytes(&actor).unwrap();
    let storage = &context.driver.storage_handle;
    write_value(storage, REALM_CONFIG_KEYSPACE, key, value)
        .await
        .unwrap();
}

/// Drops the location row of a version, as a device holds records without local bytes.
async fn drop_location(context: &TestContext, key: &str, version_id: Ulid) {
    let version = version(context, key, version_id).await;
    let delete = StorageEffect::Delete {
        key_space: BLOB_LOCATIONS_KEYSPACE,
        key: version.location_key().unwrap().to_bytes().into(),
        txn_id: None,
    };
    context
        .driver
        .storage_handle
        .send_storage_effect(delete)
        .await;
}

/// Records a linked file with the bytes of a version under an import rule whose group storage
/// is disabled, as an import does that found the file.
async fn register_link(context: &TestContext, key: &str, version_id: Ulid) {
    let backend_id = Ulid::from_bytes([9; 16]);
    let record = GroupStorage {
        backend_id,
        group_id: context.group_id,
        name: "lab".to_string(),
        kind: GroupBackendKind::S3,
        public_config: HashMap::new(),
        created_at: UNIX_EPOCH,
        updated_at: UNIX_EPOCH,
        created_by: context.user_id,
        disabled: true,
        cleanup: CleanupStrategy::Retain,
    };
    let mut rule = import_rule();
    (rule.group_id, rule.backend_id) = (context.group_id, backend_id);
    rule.bucket = BUCKET.to_string();
    let version = version(context, key, version_id).await;
    let row = version.location_key().unwrap().to_bytes();
    let row = read(context, BLOB_LOCATIONS_KEYSPACE, row).await.unwrap();
    let mut file = BackendLocation::from_bytes(&row).unwrap();
    file.backend = BackendRef::Group(backend_id);
    file.backend_path = format!("raw/{key}");
    let object = ImportedObject::written(version_id, key.to_string(), file.blob_size, None);
    let prefix = VersionKey::object_prefix(BUCKET, key).unwrap();
    let path = file.backend_path.as_bytes();
    let index = [&rule.import_id.to_bytes()[..], &prefix[..], path].concat();
    let record_key = backend_key(backend_id).to_vec();
    let link = index_key(context.group_id, backend_id).to_vec();
    let rule_key = rule.key().to_vec();
    let object_row = object_key(rule.import_id, &file.backend_path).to_vec();
    let rows = [
        (STORAGE_BACKEND_KEYSPACE, record_key, record.to_bytes()),
        (BACKEND_INDEX_KEYSPACE, link, record.to_bytes()),
        (BACKEND_IMPORT_KEYSPACE, rule_key, rule.to_bytes()),
        (RENAMED_ROW_KEYSPACE, index, file.to_bytes()),
        (IMPORTED_OBJECT_KEYSPACE, object_row, object.to_bytes()),
    ];
    let storage = &context.driver.storage_handle;
    for (space, row, value) in rows {
        let value = value.unwrap();
        write_value(storage, space, row, value).await.unwrap();
    }
}

/// Registers a copy of a version on another local backend, `archive`.
async fn register_copy(context: &TestContext, key: &str, version_id: Ulid) {
    let version = version(context, key, version_id).await;
    let row = version.location_key().unwrap().to_bytes();
    let row = read(context, BLOB_LOCATIONS_KEYSPACE, row).await.unwrap();
    let mut location = BackendLocation::from_bytes(&row).unwrap();
    location.backend = BackendRef::Node("archive".to_string());
    let version = VersionKey::new(BUCKET, key, version_id);
    let node = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let state = ManagedCopyState::Registered;
    let record = ManagedCopyRecord::new(version, node, location, Vec::new(), 1, state).unwrap();
    let row = record.key().to_bytes().unwrap();
    let value = record.to_bytes().unwrap();
    let storage = &context.driver.storage_handle;
    write_value(storage, MANAGED_COPY_KEYSPACE, row, value)
        .await
        .unwrap();
}

fn template(context: &TestContext) -> DeleteObjectInput {
    DeleteObjectInput {
        bucket: BUCKET.to_string(),
        key: String::new(),
        version_id: None,
        group_id: context.group_id,
        realm_id: RealmId::from_bytes([7u8; 32]),
        node_id: iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        deleted_by: context.user_id,
    }
}

#[tokio::test]
async fn cleans_broken_files() {
    let context = setup_context().await;
    let healthy = put(&context, "a.txt", b"healthy research data").await;
    let lost = put(&context, "genes/b.faa.gz", b"lost research data").await;
    let changed = put(&context, "genes/c.faa.gz", b"changed research data").await;
    // More versions than one page, so the check has to resume from stored progress.
    for index in 0..70 {
        let key = format!("small/{index:03}");
        put(&context, &key, key.as_bytes()).await;
    }
    lose_blob(&context, "genes/b.faa.gz", lost).await;
    lose_blob(&context, "genes/c.faa.gz", changed).await;

    start_check(&context).await;
    // Each run only reads the stored record, so a second run is what a restart sees.
    assert!(run(&context).await.is_some());
    let partial = drive(ReadCheckOperation::new(BUCKET), &context.driver)
        .await
        .unwrap()
        .unwrap();
    assert!(partial.cursor.is_some() && partial.finished_at_ms.is_none());
    assert!(run(&context).await.is_none());
    let done = drive(ReadCheckOperation::new(BUCKET), &context.driver)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((done.checked, done.broken, done.failed), (73, 2, 0));

    let (rows, next) = drive(ListBrokenOperation::new(BUCKET, None, 10), &context.driver)
        .await
        .unwrap();
    assert!(next.is_none());
    let found: Vec<_> = rows
        .iter()
        .map(|(key, row)| (key.key.as_str(), row.reason))
        .collect();
    let missing = BrokenReason::MissingBlob;
    assert_eq!(
        found,
        [("genes/b.faa.gz", missing), ("genes/c.faa.gz", missing)]
    );

    // A caller without WRITE on the objects deletes nothing.
    let auth = AuthContext {
        user_id: context.user_id,
        realm_id: RealmId::from_bytes([7u8; 32]),
        path_restrictions: None,
        session: None,
    };
    let cleaned = drive(
        CleanBrokenOperation::new(&template(&context), &auth, None, (10, 100)),
        &context.driver,
    )
    .await
    .unwrap();
    assert_eq!(
        (cleaned.deleted, cleaned.denied, cleaned.next),
        (0, 2, None)
    );
    let (rows, _) = drive(ListBrokenOperation::new(BUCKET, None, 10), &context.driver)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    // Denied rows never count toward the limit nor name the cursor.
    let paged = drive(
        CleanBrokenOperation::new(&template(&context), &auth, None, (1, 100)),
        &context.driver,
    )
    .await
    .unwrap();
    assert_eq!((paged.denied, paged.next), (2, None));
    for (key, id) in [
        ("genes/b.faa.gz", lost),
        ("genes/c.faa.gz", changed),
        ("a.txt", healthy),
    ] {
        let key = VersionKey::new(BUCKET, key, id).to_bytes().unwrap();
        assert!(read(&context, BLOB_VERSIONS_KEYSPACE, key).await.is_some());
    }
}

#[tokio::test]
async fn cleanup_rechecks_copies() {
    // A file restored after the check stays; a file still lost is deleted.
    let context = setup_context().await;
    let restored = put(&context, "genes/a.faa.gz", b"restored research data").await;
    let lost = put(&context, "genes/b.faa.gz", b"lost research data").await;
    let (file, bytes) = lose_blob(&context, "genes/a.faa.gz", restored).await;
    lose_blob(&context, "genes/b.faa.gz", lost).await;
    start_check(&context).await;
    assert!(run(&context).await.is_none());
    let (rows, _) = drive(ListBrokenOperation::new(BUCKET, None, 10), &context.driver)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    std::fs::write(&file, bytes).unwrap();
    let auth = seed_owner(&context).await;
    let cleaned = drive(
        CleanBrokenOperation::new(&template(&context), &auth, None, (10, 100)),
        &context.driver,
    )
    .await
    .unwrap();
    let expected = Cleaned {
        deleted: 1,
        healed: 1,
        ..Cleaned::default()
    };
    assert_eq!(cleaned, expected);
    let (rows, _) = drive(ListBrokenOperation::new(BUCKET, None, 10), &context.driver)
        .await
        .unwrap();
    assert!(rows.is_empty());
    let kept = VersionKey::new(BUCKET, "genes/a.faa.gz", restored);
    let kept = read(&context, BLOB_VERSIONS_KEYSPACE, kept.to_bytes().unwrap()).await;
    assert!(kept.is_some(), "the restored version stays");
    let gone = VersionKey::new(BUCKET, "genes/b.faa.gz", lost);
    let gone = read(&context, BLOB_VERSIONS_KEYSPACE, gone.to_bytes().unwrap()).await;
    assert!(gone.is_none(), "the lost version is deleted");
}

#[tokio::test]
async fn second_copy_kept() {
    // A lost file whose version has a copy registered on another backend keeps its version.
    let context = setup_context().await;
    let lost = put(&context, "genes/b.faa.gz", b"lost research data").await;
    lose_blob(&context, "genes/b.faa.gz", lost).await;
    register_copy(&context, "genes/b.faa.gz", lost).await;
    start_check(&context).await;
    assert!(run(&context).await.is_none());

    let auth = seed_owner(&context).await;
    let cleaned = drive(
        CleanBrokenOperation::new(&template(&context), &auth, None, (10, 100)),
        &context.driver,
    )
    .await
    .unwrap();
    let expected = Cleaned {
        kept: 1,
        ..Cleaned::default()
    };
    assert_eq!(cleaned, expected);
    let kept = VersionKey::new(BUCKET, "genes/b.faa.gz", lost);
    let kept = read(&context, BLOB_VERSIONS_KEYSPACE, kept.to_bytes().unwrap()).await;
    assert!(kept.is_some(), "the version stays for its second copy");
}

#[tokio::test]
async fn disabled_link_kept() {
    // The linked second file of a lost version stays readable on its disabled storage. The test
    // node holds no credentials for that storage, so the probe cannot tell and the version stays.
    let context = setup_context().await;
    let lost = put(&context, "genes/b.faa.gz", b"lost research data").await;
    lose_blob(&context, "genes/b.faa.gz", lost).await;
    register_link(&context, "genes/b.faa.gz", lost).await;
    start_check(&context).await;
    assert!(run(&context).await.is_none());

    let auth = seed_owner(&context).await;
    let cleaned = drive(
        CleanBrokenOperation::new(&template(&context), &auth, None, (10, 100)),
        &context.driver,
    )
    .await
    .unwrap();
    let expected = Cleaned {
        kept: 1,
        ..Cleaned::default()
    };
    assert_eq!(cleaned, expected);
    let kept = VersionKey::new(BUCKET, "genes/b.faa.gz", lost);
    let kept = read(&context, BLOB_VERSIONS_KEYSPACE, kept.to_bytes().unwrap()).await;
    assert!(kept.is_some(), "the version stays for its linked file");
}

#[tokio::test]
async fn device_keeps_versions() {
    // A device holds versions a realm holder may serve; its cleanup deletes none of them.
    let context = setup_context().await;
    let remote = put(&context, "genes/a.faa.gz", b"held by a holder").await;
    let lost = put(&context, "genes/b.faa.gz", b"lost local copy").await;
    drop_location(&context, "genes/a.faa.gz", remote).await;
    lose_blob(&context, "genes/b.faa.gz", lost).await;
    // The check ran before this node was recorded as a device, so it found both.
    start_check(&context).await;
    assert!(run(&context).await.is_none());
    let (rows, _) = drive(ListBrokenOperation::new(BUCKET, None, 10), &context.driver)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    let auth = seed_owner(&context).await;
    let device = RealmNodeKind::User {
        owner: context.user_id,
    };
    seed_role(&context, device).await;
    let cleaned = drive(
        CleanBrokenOperation::new(&template(&context), &auth, None, (10, 100)),
        &context.driver,
    )
    .await
    .unwrap();
    let expected = Cleaned {
        kept: 1,
        ..Cleaned::default()
    };
    assert_eq!(cleaned, expected);
    for (key, id) in [("genes/a.faa.gz", remote), ("genes/b.faa.gz", lost)] {
        let row = VersionKey::new(BUCKET, key, id).to_bytes().unwrap();
        assert!(read(&context, BLOB_VERSIONS_KEYSPACE, row).await.is_some());
    }
    // A device's version without local bytes is no finding; the lost local file stays listed.
    let (rows, _) = drive(ListBrokenOperation::new(BUCKET, None, 10), &context.driver)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn move_records_broken() {
    // A move records a copy it cannot read as broken instead of failing every retry pass.
    let context = setup_context().await;
    let lost = put(
        &context,
        "genes/b.faa.gz",
        &b"lost research data ".repeat(1_000),
    )
    .await;
    lose_blob(&context, "genes/b.faa.gz", lost).await;
    let zstd = Compression::Zstd { level: 3 };
    let operation = PutCompressionOperation::new(BUCKET.to_string(), context.group_id, zstd, 1);
    drive(operation, &context.driver).await.unwrap();
    let operation = StartMoveOperation::new(BUCKET.to_string(), context.group_id, String::new(), 2);
    drive(operation, &context.driver).await.unwrap();

    assert!(run(&context).await.is_none());

    let (rows, _) = drive(ListBrokenOperation::new(BUCKET, None, 10), &context.driver)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.reason, BrokenReason::MissingBlob);
}
