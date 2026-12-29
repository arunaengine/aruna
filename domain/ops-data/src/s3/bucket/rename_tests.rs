//! Tests folder renames of bucket keys: selection, conflicts, access and guards.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0
use super::*;
use crate::tests::calls::record_node as node;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::BUCKET_RELEASE_KEYSPACE;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::backend_import::{ExternalObject, object_key};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, ManagedCopyKey, ManagedCopyState, TIME_COUNT,
};
use aruna_core::structs::storage::format::Compression;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::test_context;
use aruna_test_harness::s3::test_storage;
use std::time::SystemTime;

pub(crate) const BUCKET: &str = "bucket";

pub(crate) fn group() -> GroupId {
    Ulid::from_parts(1, 1)
}

pub(crate) fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

pub(crate) fn rule() -> BackendImport {
    crate::testing::import_rule()
}

pub(crate) fn input(from: &str, to: &str, keys: Option<Vec<&str>>, apply: bool) -> RenameInput {
    RenameInput {
        realm_id: realm(),
        node_id: node(4),
        group_id: group(),
        bucket: BUCKET.to_string(),
        from: from.to_string(),
        to: to.to_string(),
        keys: keys.map(|keys| keys.into_iter().map(str::to_string).collect()),
        apply,
        pairs: Vec::new(),
        cutoff_ms: None,
        job: None,
    }
}

pub(crate) fn version(hash: u8) -> BlobVersion {
    let backend = BackendRef::Group(rule().backend_id);
    let at = SystemTime::UNIX_EPOCH;
    BlobVersion::materialized(
        [hash; 32],
        backend,
        EncodingClass::Raw,
        at,
        Default::default(),
        None,
    )
}

pub(crate) async fn put(
    context: &DriverContext,
    space: &'static str,
    key: Vec<u8>,
    value: Vec<u8>,
) {
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: space,
            key: key.into(),
            value: value.into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

pub(crate) async fn get(
    context: &DriverContext,
    space: &'static str,
    key: Vec<u8>,
) -> Option<Value> {
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: space,
            key: key.into(),
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
        panic!("read failed: {event:?}")
    };
    value
}

pub(crate) fn head_key(key: &str) -> Vec<u8> {
    BlobHeadKey::new(BUCKET, key).to_bytes().unwrap()
}

pub(crate) fn version_key(key: &str, id: Ulid) -> Vec<u8> {
    VersionKey::new(BUCKET, key, id).to_bytes().unwrap()
}

fn index_row(key: &str, hash: u8, id: Ulid) -> HashIndex {
    HashIndex::new([hash; 32], id, realm(), group(), node(4), BUCKET, key)
}

/// Stores `key` with the versions `ids`, the last one current; `deleted` makes it a marker.
pub(crate) async fn object(context: &DriverContext, key: &str, ids: &[Ulid], deleted: bool) {
    for (at, id) in ids.iter().enumerate() {
        let last = at + 1 == ids.len();
        let value = match deleted && last {
            true => BlobVersion::deleted(SystemTime::UNIX_EPOCH, Default::default()),
            false => version(at as u8 + 1),
        };
        put(
            context,
            BLOB_VERSIONS_KEYSPACE,
            version_key(key, *id),
            value.to_bytes().unwrap(),
        )
        .await;
    }
    let head = CurrentVersionPointer::new(*ids.last().unwrap());
    put(
        context,
        BLOB_HEAD_KEYSPACE,
        head_key(key),
        head.to_bytes().unwrap(),
    )
    .await;
}

/// Records that the raw copy with `hash` is the linked file at `path`.
pub(crate) async fn link(context: &DriverContext, hash: u8, path: &str) {
    let location = BackendLocation {
        backend: BackendRef::Group(rule().backend_id),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: path.to_string(),
        ulid: Ulid::from_parts(30, u128::from(hash)),
        format: Default::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 4,
        hashes: [(
            aruna_core::structs::checksum::HASH_BLAKE3.to_string(),
            vec![hash; 32],
        )]
        .into(),
    };
    let key = location.location_key().unwrap().to_bytes();
    put(
        context,
        BLOB_LOCATIONS_KEYSPACE,
        key,
        location.to_bytes().unwrap(),
    )
    .await;
}

pub(crate) async fn setup() -> (tempfile::TempDir, DriverContext) {
    let (directory, storage) = test_storage();
    let context = test_context(storage);
    let bucket = BucketInfo {
        group_id: group(),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let name = BUCKET.as_bytes().to_vec();
    put(
        &context,
        S3_BUCKET_KEYSPACE,
        name,
        bucket.to_bytes().unwrap(),
    )
    .await;
    let rule = rule();
    put(
        &context,
        BACKEND_IMPORT_KEYSPACE,
        rule.key().to_vec(),
        rule.to_bytes().unwrap(),
    )
    .await;
    (directory, context)
}

async fn row(context: &DriverContext, path: &str) -> ImportedObject {
    let value = get(
        context,
        IMPORTED_OBJECT_KEYSPACE,
        object_key(rule().import_id, path).to_vec(),
    );
    ImportedObject::from_bytes(&value.await.unwrap()).unwrap()
}

#[tokio::test]
async fn renames_into_folder() {
    let (_directory, context) = setup().await;
    let (v1, v2, v3) = (
        Ulid::from_parts(10, 1),
        Ulid::from_parts(11, 1),
        Ulid::from_parts(12, 1),
    );
    object(&context, "x", &[v1, v2], true).await;
    object(&context, "sub/y", &[v3], false).await;
    let other = version(3).to_bytes().unwrap();
    put(
        &context,
        BLOB_VERSIONS_KEYSPACE,
        version_key("sub/y", v3),
        other,
    )
    .await;
    // The rule's rows are found through the files the versions read.
    link(&context, 1, "raw/x").await;
    link(&context, 3, "raw/other").await;
    // The provider file `raw/x` maps by the rule's folders, `raw/other` by its recorded key.
    let plain = ImportedObject::new(
        v1,
        &ExternalObject {
            key: "raw/x".to_string(),
            size: 4,
            etag: Some("e".to_string()),
            modified_ms: None,
        },
    );
    let recorded = ImportedObject::written(v3, "sub/y".to_string(), 4, None);
    for (path, value) in [("raw/x", &plain), ("raw/other", &recorded)] {
        let key = object_key(rule().import_id, path).to_vec();
        put(
            &context,
            IMPORTED_OBJECT_KEYSPACE,
            key,
            value.to_bytes().unwrap(),
        )
        .await;
    }
    let index = index_row("x", 1, v1);
    put(
        &context,
        PATHS_INDEX_KEYSPACE,
        index.to_bytes().unwrap(),
        Vec::new(),
    )
    .await;
    let location = BackendLocation {
        backend: BackendRef::Group(rule().backend_id),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: "raw/other".to_string(),
        ulid: Ulid::from_parts(20, 1),
        format: Default::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 4,
        hashes: Default::default(),
    };
    let copy = ManagedCopyRecord::new(
        VersionKey::new(BUCKET, "sub/y", v3),
        node(4),
        location,
        Vec::new(),
        0,
        ManagedCopyState::Registered,
    )
    .unwrap();
    let copy_key = copy.key().to_bytes().unwrap();
    put(
        &context,
        MANAGED_COPY_KEYSPACE,
        copy_key.clone(),
        copy.to_bytes().unwrap(),
    )
    .await;

    let preview = drive(
        RenameKeysOperation::new(input("", "archive/", None, false)),
        &context,
    )
    .await
    .unwrap();
    let pairs: Vec<_> = preview
        .items
        .iter()
        .map(|item| (item.from.as_str(), item.to.as_str(), item.conflict.clone()))
        .collect();
    assert_eq!(
        pairs,
        [("sub/y", "archive/sub/y", None), ("x", "archive/x", None)]
    );
    let x = &preview.items[1];
    assert_eq!(
        (x.versions.clone(), x.current, x.deleted),
        (vec![v1, v2], Some(v2), true)
    );
    assert_eq!(preview.items[0].files, ["raw/other"]);
    assert_eq!(x.files, ["raw/x"]);
    // A preview changes nothing.
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("x"))
            .await
            .is_some()
    );

    let keys = Some(vec!["sub/y", "x"]);
    let plan = drive(
        RenameKeysOperation::new(input("", "archive/", keys.clone(), true)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(plan.items, preview.items);
    for key in ["x", "sub/y"] {
        assert!(
            get(&context, BLOB_HEAD_KEYSPACE, head_key(key))
                .await
                .is_none()
        );
    }
    let head = get(&context, BLOB_HEAD_KEYSPACE, head_key("archive/x"))
        .await
        .unwrap();
    let head = CurrentVersionPointer::from_bytes(&head).unwrap();
    assert_eq!(head.version_id, v2);
    // The rename is the newest step, for the shown version in the history too.
    let count = async |id| {
        let row = get(
            &context,
            BLOB_VERSIONS_KEYSPACE,
            version_key("archive/x", id),
        )
        .await;
        BlobVersion::from_bytes(&row.unwrap()).unwrap().generation
    };
    assert!(head.generation >= TIME_COUNT);
    assert_eq!(count(v2).await, head.generation);
    assert!(count(v1).await < head.generation);
    for (key, id) in [("archive/x", v1), ("archive/x", v2), ("archive/sub/y", v3)] {
        assert!(
            get(&context, BLOB_VERSIONS_KEYSPACE, version_key(key, id))
                .await
                .is_some()
        );
    }
    assert!(
        get(&context, BLOB_VERSIONS_KEYSPACE, version_key("x", v1))
            .await
            .is_none()
    );
    // Reverse records keep the files where they are under the new keys.
    assert_eq!(
        row(&context, "raw/x").await.key.as_deref(),
        Some("archive/x")
    );
    assert_eq!(
        row(&context, "raw/other").await.key.as_deref(),
        Some("archive/sub/y")
    );
    assert_eq!(row(&context, "raw/x").await.version_id, v1);
    let moved = index_row("archive/x", 1, v1).to_bytes().unwrap();
    assert!(get(&context, PATHS_INDEX_KEYSPACE, moved).await.is_some());
    assert!(
        get(&context, PATHS_INDEX_KEYSPACE, index.to_bytes().unwrap())
            .await
            .is_none()
    );
    assert!(
        get(&context, MANAGED_COPY_KEYSPACE, copy_key)
            .await
            .is_none()
    );
    let moved = ManagedCopyKey::new(
        VersionKey::new(BUCKET, "archive/sub/y", v3),
        copy.location.backend.clone(),
    );
    let record = get(&context, MANAGED_COPY_KEYSPACE, moved.to_bytes().unwrap())
        .await
        .unwrap();
    assert_eq!(
        ManagedCopyRecord::from_bytes(&record).unwrap().version.key,
        "archive/sub/y"
    );

    // Repeating the same rename changes nothing and never nests the folder twice.
    let again = drive(
        RenameKeysOperation::new(input("", "archive/", keys, true)),
        &context,
    )
    .await;
    assert!(matches!(again, Err(RenameError::Conflict(_))));
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("archive/archive/x"))
            .await
            .is_none()
    );
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("archive/x"))
            .await
            .is_some()
    );
}

// A renamed version takes its multipart owner row to the new key.
#[tokio::test]
async fn moves_multipart_owner() {
    let (_directory, context) = setup().await;
    let id = Ulid::from_parts(10, 1);
    object(&context, "x", &[id], false).await;
    let space = OBJECT_METADATA_KEYSPACE;
    let owner = |key: &str| {
        let version = VersionKey::new(BUCKET, key, id);
        MultipartObjectKey::owner(version).to_bytes().unwrap()
    };
    put(&context, space, owner("x"), Vec::new()).await;

    let rename = RenameKeysOperation::new(input("", "archive/", Some(vec!["x"]), true));
    drive(rename, &context).await.unwrap();
    let old = get(&context, space, owner("x")).await;
    let new = get(&context, space, owner("archive/x")).await;
    assert!(
        old.is_none() && new.is_some(),
        "the owner row moves with its version"
    );
}

#[tokio::test]
async fn refuses_collisions() {
    let (_directory, context) = setup().await;
    let (v1, v2, v3) = (
        Ulid::from_parts(10, 1),
        Ulid::from_parts(11, 1),
        Ulid::from_parts(12, 1),
    );
    object(&context, "a/x", &[v1], false).await;
    object(&context, "b/x", &[v2], false).await;
    object(&context, "a/b/x", &[v3], false).await;

    // An existing key and a key that is itself renamed are conflicts in the preview.
    let preview = drive(
        RenameKeysOperation::new(input("a/", "b/", None, false)),
        &context,
    )
    .await
    .unwrap();
    let conflicts: Vec<_> = preview
        .items
        .iter()
        .map(|item| item.conflict.is_some())
        .collect();
    assert_eq!(conflicts, [false, true]);
    let nested = drive(
        RenameKeysOperation::new(input("a/", "a/b/", None, false)),
        &context,
    )
    .await
    .unwrap();
    let reasons: Vec<_> = nested
        .items
        .iter()
        .map(|item| item.conflict.clone())
        .collect();
    assert_eq!(
        reasons,
        [None, Some("the key `a/b/x` already exists".to_string())]
    );

    // Any conflict leaves every key as it was.
    let keys = Some(vec!["a/b/x", "a/x"]);
    let result = drive(
        RenameKeysOperation::new(input("a/", "b/", keys, true)),
        &context,
    )
    .await;
    assert!(matches!(result, Err(RenameError::Conflict(_))));
    for key in ["a/x", "a/b/x", "b/x"] {
        assert!(
            get(&context, BLOB_HEAD_KEYSPACE, head_key(key))
                .await
                .is_some()
        );
    }
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("b/b/x"))
            .await
            .is_none()
    );
}

#[test]
fn checks_input() {
    let cases = [
        input("a", "b/", Some(vec!["a/x"]), true),
        input("a/", "a/", Some(vec!["a/x"]), true),
        input("a/", "b/", None, true),
        input("a/", "b/", Some(Vec::new()), true),
        input("a/", "b/", Some(vec!["c/x"]), true),
        input("a/", "b/", Some(vec!["a/x", "a/x"]), true),
        input("a/", "../", Some(vec!["a/x"]), true),
        input("a/", "", Some(vec!["a/"]), true),
    ];
    for case in cases {
        let mut operation = RenameKeysOperation::new(case.clone());
        let refused = operation.first();
        assert!(matches!(refused, Err(RenameError::Invalid(_))), "{case:?}");
    }
    assert_eq!(
        renamed_key("", "archive/", "x/y"),
        Some("archive/x/y".to_string())
    );
    assert_eq!(renamed_key("a/", "", "a/x"), Some("x".to_string()));
    assert_eq!(renamed_key("a/", "b/", "ab/x"), None);
}

/// The owner may write everywhere except below `secret/`.
pub(crate) async fn access(context: &DriverContext) -> AuthContext {
    let secret = aruna_core::structs::storage::blob::object_permission_path(
        realm(),
        group(),
        node(4),
        BUCKET,
        "secret/**",
    );
    aruna_runner::testing::seed_access(context, (realm(), group(), node(4)), &secret).await
}

#[tokio::test]
async fn refuses_nested_parts() {
    let (_directory, context) = setup().await;
    let head = CurrentVersionPointer::new(Ulid::from_parts(10, 1))
        .to_bytes()
        .unwrap();
    let writes = (0..=MAX_RENAME_KEYS)
        .flat_map(|index| [format!("k{index:04}"), format!("a/k{index:04}")])
        .map(|key| {
            let value = head.clone().into();
            (BLOB_HEAD_KEYSPACE, head_key(&key).into(), value)
        })
        .collect();
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));

    // A second part of `` to `archive/` would select `archive/*` again.
    let nested = RenameKeysOperation::new(input("", "archive/", None, false));
    let nested = drive(nested, &context).await;
    assert!(matches!(nested, Err(RenameError::Conflict(_))));
    let apart = RenameKeysOperation::new(input("a/", "b/", None, false));
    let apart = drive(apart, &context).await.unwrap();
    assert!(apart.truncated);
    assert_eq!(apart.items.len(), MAX_RENAME_KEYS);
}

async fn preview(context: &DriverContext) -> Result<RenamePlan, RenameError> {
    drive(
        RenameKeysOperation::new(input("a/", "b/", None, false)),
        context,
    )
    .await
}

#[tokio::test]
async fn waits_for_migrations() {
    let (_directory, context) = setup().await;
    object(&context, "a/x", &[Ulid::from_parts(10, 1)], false).await;
    let mut record = CompressionMigration::new(Compression::Zstd { level: 3 }, 1);
    let name = BUCKET.as_bytes().to_vec();
    let space = COMPRESSION_MIGRATION_KEYSPACE;
    put(&context, space, name.clone(), record.to_bytes().unwrap()).await;
    assert!(matches!(
        preview(&context).await,
        Err(RenameError::Conflict(_))
    ));
    record.finished_at_ms = Some(2);
    put(&context, space, name, record.to_bytes().unwrap()).await;
    assert_eq!(preview(&context).await.unwrap().items.len(), 1);
}

#[tokio::test]
async fn refuses_distributed_buckets() {
    use aruna_core::structs::storage::distribution::DistributionBinding;

    let (_directory, context) = setup().await;
    object(&context, "a/x", &[Ulid::from_parts(10, 1)], false).await;
    let name = BUCKET.as_bytes().to_vec();
    let stored = get(&context, S3_BUCKET_KEYSPACE, name.clone())
        .await
        .unwrap();
    let mut bucket = BucketInfo::from_bytes(&stored).unwrap();
    bucket.distribution = Some(DistributionBinding {
        set_id: Ulid::from_bytes([5; 16]),
        member_id: Ulid::from_bytes([6; 16]),
        incarnation: 1,
        revision: Default::default(),
    });
    put(
        &context,
        S3_BUCKET_KEYSPACE,
        name,
        bucket.to_bytes().unwrap(),
    )
    .await;
    assert!(matches!(
        preview(&context).await,
        Err(RenameError::Conflict(_))
    ));
}

#[tokio::test]
async fn waits_for_copies() {
    let (_directory, context) = setup().await;
    object(&context, "a/x", &[Ulid::from_parts(10, 1)], false).await;
    let [_, (space, prefix), _] = queued_prefixes(BUCKET).unwrap();
    let job = [prefix, b"job".to_vec()].concat();
    put(&context, space, job, Vec::new()).await;
    assert!(matches!(
        preview(&context).await,
        Err(RenameError::Conflict(_))
    ));
}

#[tokio::test]
async fn waits_for_uploads() {
    use aruna_core::structs::storage::multipart::{MultipartUpload, MultipartUploadStatus};
    let (_directory, context) = setup().await;
    object(&context, "a/x", &[Ulid::from_parts(10, 1)], false).await;
    object(&context, "a/y", &[Ulid::from_parts(11, 1)], false).await;
    let upload = MultipartUpload {
        upload_id: Ulid::from_parts(30, 1),
        backend: BackendRef::Group(rule().backend_id),
        storage_class: None,
        bucket: BUCKET.to_string(),
        key: "a/x".to_string(),
        group_id: group(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        status: MultipartUploadStatus::Open,
        checksum_hint: None,
        metadata: Default::default(),
        placement_policies: Vec::new(),
        subject_generation: 0,
        completing_since_ms: None,
        backend_upload: None,
        encryption: None,
    };
    let key = upload.upload_id.to_bytes().to_vec();
    put(&context, UPLOAD_KEYSPACE, key, upload.to_bytes().unwrap()).await;
    let reasons: Vec<_> = preview(&context)
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|item| item.conflict)
        .collect();
    let open = Some("a multipart upload to the key is open".to_string());
    assert_eq!(reasons, [open, None]);
}

#[tokio::test]
async fn hides_error_names() {
    let (_directory, context) = setup().await;
    object(&context, "secret/x", &[Ulid::from_parts(10, 1)], false).await;
    let long = format!("{}/", "a".repeat(MAX_KEY_LEN));
    let result = drive(
        RenameKeysOperation::new(input("secret/", &long, None, false)),
        &context,
    )
    .await;
    let Err(RenameError::Invalid(message)) = result else {
        panic!("expected an invalid rename, got {result:?}")
    };
    assert_eq!(message, "a key under `from` cannot get a name under `to`");
}

/// Stores a running job of the bucket with `task` that started at `started_ms`, run as the
/// caller of `access`.
pub(crate) async fn store_job(
    context: &DriverContext,
    task: aruna_core::structs::storage::linked_job::LinkedTask,
    started_ms: u64,
) -> aruna_core::structs::storage::linked_job::LinkedJob {
    use aruna_core::structs::storage::backend_import::TokenGrant;
    use aruna_core::structs::storage::linked_job::{LinkedJob, LinkedState};
    let job = LinkedJob {
        id: Ulid::generate(),
        task,
        group_id: group(),
        auth: access(context).await,
        node_id: node(4),
        grant: TokenGrant {
            token_hash: "token".to_string(),
            issuer: realm(),
            issued_at_secs: 1,
            expires_at_secs: u64::MAX,
            via: None,
        },
        state: LinkedState::Running,
        cursor: None,
        total: 0,
        counted: true,
        done: 0,
        skipped: 0,
        failed: 0,
        waiting: None,
        started_at_ms: started_ms,
        updated_at_ms: 0,
        finished_at_ms: None,
    };
    let key = BUCKET.as_bytes().to_vec();
    put(context, LINKED_JOB_KEYSPACE, key, job.to_bytes().unwrap()).await;
    job
}

#[tokio::test]
async fn renames_shared_imports() {
    // Identical imports share the first file's location; the second keeps its own row.
    let (_directory, context) = setup().await;
    let (v1, v2) = (Ulid::from_parts(10, 1), Ulid::from_parts(11, 1));
    object(&context, "x", &[v1], false).await;
    object(&context, "y", &[v2], false).await;
    link(&context, 1, "raw/x").await;
    for (path, id) in [("raw/x", v1), ("raw/y", v2)] {
        let external = ExternalObject {
            key: path.to_string(),
            size: 4,
            etag: Some("e".to_string()),
            modified_ms: None,
        };
        let row = ImportedObject::new(id, &external);
        let key = object_key(rule().import_id, path).to_vec();
        put(
            &context,
            IMPORTED_OBJECT_KEYSPACE,
            key,
            row.to_bytes().unwrap(),
        )
        .await;
    }
    let keys = Some(vec!["y"]);
    let plan = drive(
        RenameKeysOperation::new(input("", "archive/", keys, true)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(plan.items[0].files, ["raw/y"]);
    assert_eq!(
        row(&context, "raw/y").await.key.as_deref(),
        Some("archive/y")
    );
    assert_eq!(row(&context, "raw/x").await.key, None);
    // A second rename finds the row by its recorded move, not by its path.
    let keys = Some(vec!["archive/y"]);
    let plan = drive(
        RenameKeysOperation::new(input("archive/", "done/", keys, true)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(plan.items[0].files, ["raw/y"]);
    assert_eq!(row(&context, "raw/y").await.key.as_deref(), Some("done/y"));
}

#[tokio::test]
async fn renames_job_pairs() {
    // A job renames named pairs under its fence and stops at keys written after it started.
    let (_directory, context) = setup().await;
    let (v1, v2) = (Ulid::from_parts(10, 1), Ulid::from_parts(5_000, 1));
    object(&context, "x", &[v1], false).await;
    object(&context, "y", &[v2], false).await;
    let job = store_job(
        &context,
        aruna_core::structs::storage::linked_job::LinkedTask::Unify {
            prefix: String::new(),
        },
        1,
    )
    .await;
    let stored = Value::from(job.to_bytes().unwrap());
    let next = aruna_core::structs::storage::linked_job::LinkedJob { done: 1, ..job };
    let next = Value::from(next.to_bytes().unwrap());
    let paired = |pairs: &[(&str, &str)], job: Option<(Value, Value)>, apply: bool| RenameInput {
        pairs: pairs
            .iter()
            .map(|(from, to)| (from.to_string(), to.to_string()))
            .collect(),
        cutoff_ms: Some(1_000),
        job,
        ..input("", "", None, apply)
    };
    let run = |input| drive(RenameKeysOperation::new(input), &context);

    let mut both = paired(&[("x", "p/x")], None, true);
    both.keys = Some(vec!["x".to_string()]);
    assert!(matches!(run(both).await, Err(RenameError::Invalid(_))));
    let repeated = paired(&[("x", "p/x"), ("y", "p/x")], None, true);
    assert!(matches!(run(repeated).await, Err(RenameError::Invalid(_))));
    // A key written after the job started keeps its name.
    let preview = run(paired(&[("y", "p/y")], None, false)).await.unwrap();
    assert_eq!(
        preview.items[0].conflict.as_deref(),
        Some("the key changed after the job started")
    );
    // A job record that changed since the page was read stops the rename.
    let fence = Some((next.clone(), next.clone()));
    let changed = run(paired(&[("x", "p/x")], fence, true)).await;
    assert!(matches!(changed, Err(RenameError::Conflict(reason)) if reason == JOB_CHANGED));
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("x"))
            .await
            .is_some()
    );

    let fence = Some((stored, next.clone()));
    let plan = run(paired(&[("x", "p/x")], fence, true)).await.unwrap();
    assert_eq!(plan.items[0].to, "p/x");
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("p/x"))
            .await
            .is_some()
    );
    // The job's progress is written with the rename.
    let job_row = get(&context, LINKED_JOB_KEYSPACE, BUCKET.as_bytes().to_vec()).await;
    assert_eq!(job_row, Some(next));
}

fn plain_bucket(group_id: GroupId) -> Value {
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    info.to_bytes().unwrap().into()
}

fn bucket_rows(bucket: Option<Value>, job: Option<Value>) -> IoResult {
    IoResult::Values(vec![bucket, None, None, None, None, job])
}

fn guarded(result: Result<(), BucketGuardError>) -> IoResult {
    IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
}

fn started(input: RenameInput) -> RenameKeysOperation {
    let mut operation = RenameKeysOperation::new(input);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let read = operation.next(guarded(Ok(())));
    assert!(matches!(read, Ok(Next::Call(IoCall::Read(_)))));
    operation
}

#[test]
fn table_buckets_refused() {
    // A table bucket refuses the rename before any row is read; a guard outage is an error.
    let mut operation = RenameKeysOperation::new(input("a/", "b/", Some(vec!["a/x"]), true));
    operation.first().unwrap();
    let refused = operation.next(guarded(Err(BucketGuardError::TableBucket("b".into()))));
    assert!(
        matches!(refused, Err(RenameError::Conflict(_))),
        "{refused:?}"
    );
    let mut operation = RenameKeysOperation::new(input("a/", "b/", Some(vec!["a/x"]), true));
    operation.first().unwrap();
    let outage = guarded(Err(BucketGuardError::Storage(StorageError::ReadError(
        "down".into(),
    ))));
    let failed = operation.next(outage);
    assert!(matches!(failed, Err(RenameError::Storage(_))), "{failed:?}");
}

#[test]
fn preview_only_reads() {
    let preview = RenameKeysOperation::new(input("a/", "b/", None, false));
    assert_eq!(preview.transaction(), TransactionMode::ReadSnapshot);
    let rename = RenameKeysOperation::new(input("a/", "b/", Some(vec!["a/x"]), true));
    assert_eq!(rename.transaction(), TransactionMode::Write);
}

#[test]
fn changed_job_refused() {
    let mut job = input("a/", "b/", Some(vec!["a/x"]), true);
    job.job = Some((Value::from(vec![1]), Value::from(vec![2])));
    let turn = started(job).next(bucket_rows(
        Some(plain_bucket(group())),
        Some(vec![9].into()),
    ));
    assert_eq!(turn, Err(RenameError::Conflict(JOB_CHANGED.to_string())));
}

#[test]
fn foreign_bucket_hidden() {
    let other = Ulid::from_bytes([9; 16]);
    let rename = input("a/", "b/", Some(vec!["a/x"]), true);
    let turn = started(rename).next(bucket_rows(Some(plain_bucket(other)), None));
    assert_eq!(turn, Err(RenameError::NotFound));
    let rename = input("a/", "b/", Some(vec!["a/x"]), true);
    assert_eq!(
        started(rename).next(bucket_rows(None, None)),
        Err(RenameError::NotFound)
    );
}

#[test]
fn replicating_bucket_refused() {
    let rename = input("a/", "b/", Some(vec!["a/x"]), true);
    let mut operation = started(rename);
    let turn = operation.next(bucket_rows(Some(plain_bucket(group())), None));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { limit: 1, .. }))
    ));
    let related = IoResult::Page {
        rows: vec![(Key::from(vec![1]), Value::from(vec![1]))],
        next: None,
    };
    assert!(matches!(
        operation.next(related),
        Err(RenameError::Conflict(_))
    ));
}

/// Steps the rename of `a/x` with `versions`, the last one current, up to its release read or move.
fn to_releases(
    versions: &[Ulid],
    fence: Option<RenameReleaseFence>,
) -> (RenameKeysOperation, RenameTurn) {
    let op = RenameKeysOperation::new(input("a/", "b/", Some(vec!["a/x"]), true));
    let mut operation = match fence {
        Some(fence) => op.with_release_fence(fence),
        None => op,
    };
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        operation.next(guarded(Ok(()))),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    let mut turn = operation.next(bucket_rows(Some(plain_bucket(group())), None));
    let head = CurrentVersionPointer::new(*versions.last().unwrap());
    let head = Value::from(head.to_bytes().unwrap());
    loop {
        if operation.state == RenameState::Releases
            || matches!(turn, Ok(Next::Call(IoCall::Delete(_))) | Err(_))
        {
            return (operation, turn);
        }
        let scanned = operation.scan.as_ref().map(|scan| scan.kind);
        let result = match turn {
            Ok(Next::Call(IoCall::Page { .. })) if scanned == Some(ScanKind::Versions(0)) => {
                let rows = (versions.iter())
                    .map(|id| {
                        let row = version(1).to_bytes().unwrap();
                        (Key::from(version_key("a/x", *id)), Value::from(row))
                    })
                    .collect();
                IoResult::Page { rows, next: None }
            }
            Ok(Next::Call(IoCall::Page { .. })) => IoResult::Page {
                rows: Vec::new(),
                next: None,
            },
            Ok(Next::Call(IoCall::Read(_))) if operation.state == RenameState::Heads => {
                IoResult::Values(vec![Some(head.clone()), None, None, None])
            }
            Ok(Next::Call(IoCall::Read(reads))) => IoResult::Values(vec![None; reads.len()]),
            other => panic!("unexpected turn before the release check: {other:?}"),
        };
        turn = operation.next(result);
    }
}

#[test]
fn release_fence_checked() {
    let (old, current) = (Ulid::from_parts(10, 1), Ulid::from_parts(11, 1));
    let marker: Key = release_marker(BUCKET).into();

    // Unfenced rename checks the bucket release marker row and stops when present.
    let (mut op, turn) = to_releases(&[old, current], None);
    let Ok(Next::Call(IoCall::Read(reads))) = turn else {
        panic!("expected release marker read: {turn:?}");
    };
    assert_eq!(reads, vec![(BUCKET_RELEASE_KEYSPACE, marker.clone())]);
    assert!(matches!(
        op.next(IoResult::Values(vec![Some(Value::from(vec![1]))])),
        Err(RenameError::Conflict(_))
    ));
    let (mut op, _) = to_releases(&[old, current], None);
    assert!(matches!(
        op.next(IoResult::Values(vec![None])),
        Ok(Next::Call(IoCall::Delete(_)))
    ));

    // Fenced rename proceeds when guards match and every moved version was checked.
    let checked = BTreeSet::from([("a/x".to_string(), old), ("a/x".to_string(), current)]);
    let guard = (BUCKET_RELEASE_KEYSPACE, marker.clone(), None);
    let fence = RenameReleaseFence {
        guards: vec![guard],
        checked: checked.clone(),
    };
    let (mut op, turn) = to_releases(&[old, current], Some(fence.clone()));
    let Ok(Next::Call(IoCall::Read(reads))) = turn else {
        panic!("expected guarded release read: {turn:?}");
    };
    assert_eq!(reads, vec![(BUCKET_RELEASE_KEYSPACE, marker)]);
    assert!(matches!(
        op.next(IoResult::Values(vec![None])),
        Ok(Next::Call(IoCall::Delete(_)))
    ));

    // A release published since the check changed the marker: nothing moves.
    let (mut op, _) = to_releases(&[old, current], Some(fence.clone()));
    assert!(matches!(
        op.next(IoResult::Values(vec![Some(Value::from(vec![1]))])),
        Err(RenameError::Conflict(_))
    ));

    // A moved version absent from the fence stops before deleting anything.
    let partial = RenameReleaseFence {
        guards: fence.guards,
        checked: BTreeSet::from([("a/x".to_string(), current)]),
    };
    let (_, turn) = to_releases(&[old, current], Some(partial));
    assert!(matches!(turn, Err(RenameError::Conflict(_))));
}

#[tokio::test]
async fn renames_decrypted_bucket() {
    use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
    use aruna_core::structs::storage::transition::{
        EncryptionTransition, TransitionKind, TransitionTarget,
    };

    let (_directory, context) = setup().await;
    object(&context, "a/x", &[Ulid::from_parts(10, 1)], false).await;
    let off = BucketEncryption {
        mode: EncryptionMode::Off,
        bucket_id: Some(Ulid::from_bytes([7; 16])),
        key_generation: 1,
        storage_generation: 2,
        ..BucketEncryption::default()
    };
    let name = BUCKET.as_bytes().to_vec();
    put(
        &context,
        BUCKET_ENCRYPTION_KEYSPACE,
        name.clone(),
        off.to_bytes().unwrap(),
    )
    .await;
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let mut decrypt = EncryptionTransition::new(TransitionKind::Decrypt, None, target, 2, 1);
    put(
        &context,
        TRANSITION_KEYSPACE,
        name.clone(),
        decrypt.to_bytes().unwrap(),
    )
    .await;
    // While decryption still runs, renaming stays refused.
    assert!(matches!(
        preview(&context).await,
        Err(RenameError::Conflict(_))
    ));

    decrypt.finished_at_ms = Some(2);
    put(
        &context,
        TRANSITION_KEYSPACE,
        name.clone(),
        decrypt.to_bytes().unwrap(),
    )
    .await;
    let plan = preview(&context).await.unwrap();
    assert_eq!(plan.items.len(), 1);
    assert_eq!(plan.items[0].to, "b/x");

    let active = BucketEncryption {
        mode: EncryptionMode::NodeManaged,
        ..off
    };
    put(
        &context,
        BUCKET_ENCRYPTION_KEYSPACE,
        name,
        active.to_bytes().unwrap(),
    )
    .await;
    assert!(matches!(
        preview(&context).await,
        Err(RenameError::Conflict(_))
    ));
}

// The expiry of a query result finds it by its key, so the expiry moves along; only a result that
// is being removed keeps its key.
#[tokio::test]
async fn expiring_result_follows() {
    use aruna_core::keyspaces::RESULT_EXPIRY_KEYSPACE;
    use aruna_core::query::{IntentState, ResultIntent};

    let (_directory, context) = setup().await;
    let space = RESULT_EXPIRY_KEYSPACE;
    let version_id = Ulid::from_parts(10, 1);
    object(&context, "a/x", &[version_id], false).await;
    let mut intent = ResultIntent {
        state: IntentState::Open,
        group_id: group(),
        bucket: BUCKET.to_string(),
        key: "a/x".to_string(),
        query_id: Ulid::from_parts(5, 1),
    };
    let row = ResultIntent::key(100, intent.query_id);
    let published = ResultIntent::published_key(&row);
    put(&context, space, row.clone(), intent.to_bytes().unwrap()).await;
    put(&context, space, published, version_id.to_bytes().to_vec()).await;
    // A result that is not published yet has a row of its own and stays as it is.
    let waiting = ResultIntent::key(90, Ulid::from_parts(5, 2));
    put(&context, space, waiting.clone(), intent.to_bytes().unwrap()).await;

    let rename = |from: &str, to: &str| {
        let name = format!("{from}x");
        RenameKeysOperation::new(input(from, to, Some(vec![name.as_str()]), true))
    };
    drive(rename("a/", "b/"), &context).await.unwrap();
    let kept = get(&context, space, waiting).await.unwrap();
    assert_eq!(ResultIntent::from_bytes(&kept).unwrap(), intent);
    intent.key = "b/x".to_string();
    let moved = get(&context, space, row.clone()).await.unwrap();
    assert_eq!(ResultIntent::from_bytes(&moved).unwrap(), intent);

    intent.state = IntentState::Closing {
        version_id: Some(version_id),
    };
    put(&context, space, row, intent.to_bytes().unwrap()).await;
    let refused = drive(rename("b/", "c/"), &context).await;
    assert!(
        matches!(refused, Err(RenameError::Conflict(_))),
        "{refused:?}"
    );
}
