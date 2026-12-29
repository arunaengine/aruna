//! Tests version listing: snapshot scans, ordering, delete markers, delimiters and scan caps.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_runner::driver::drive;

fn limited_rounds(mut operation: ListVersionsOperation, rounds: usize) -> ListVersionsOperation {
    operation.max_scan_rounds = rounds;
    operation
}

fn limited_scan(mut operation: ListVersionsOperation, rows: usize) -> ListVersionsOperation {
    operation.version_scan_limit = rows;
    operation
}

#[test]
fn scans_in_snapshot() {
    // No key is read for an empty page; any other listing scans heads in one snapshot.
    let input = |max_keys| ListVersionsInput {
        bucket: "bucket".to_string(),
        prefix: None,
        delimiter: None,
        key_marker: None,
        version_id_marker: None,
        max_keys: Some(max_keys),
    };
    let mut empty = ListVersionsOperation::new(input(0));
    assert!(matches!(empty.first(), Ok(Next::Done(_))));
    let mut listing = ListVersionsOperation::new(input(1));
    assert_eq!(listing.transaction(), TransactionMode::ReadSnapshot);
    assert!(matches!(listing.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let stray = IoResult::Event(Box::new(Event::Delayed));
    assert!(matches!(
        listing.next(stray),
        Err(ListVersionsError::UnexpectedEvent(_))
    ));
}

use aruna_core::effects::StorageEffect;
use aruna_core::structs::checksum::HASH_MD5;
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::execution::staging::{
    PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::user::id::UserId;
use aruna_runner::testing::test_context;
use aruna_storage::storage;
use std::collections::HashMap;
use std::time::{Duration, UNIX_EPOCH};

fn created_by() -> UserId {
    UserId::local(Ulid::generate(), RealmId::from_bytes([1u8; 32]))
}

fn ordered_ulids(count: usize) -> Vec<Ulid> {
    let mut ulids: Vec<Ulid> = (0..count).map(|_| Ulid::generate()).collect();
    ulids.sort();
    ulids
}

fn location(hash: [u8; 32]) -> BackendLocation {
    let mut hashes = HashMap::new();
    hashes.insert(HASH_MD5.to_string(), hash[..16].to_vec());
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "objects".to_string(),
        backend_path: "path".to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: created_by(),
        created_at: UNIX_EPOCH + Duration::from_secs(5),
        staging: false,
        partial: false,
        blob_size: 42,
        hashes,
    }
}

async fn seed_head(storage_handle: &storage::handle::StorageHandle, key: &str, version_id: Ulid) {
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_HEAD_KEYSPACE,
            key: BlobHeadKey::new("bucket", key).to_bytes().unwrap().into(),
            value: CurrentVersionPointer::new(version_id)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await;
}

async fn seed_version(
    storage_handle: &storage::handle::StorageHandle,
    key: &str,
    version_id: Ulid,
    version: BlobVersion,
) {
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new("bucket", key, version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: version.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
}

async fn seed_materialized(
    storage_handle: &storage::handle::StorageHandle,
    key: &str,
    version_id: Ulid,
    hash: [u8; 32],
) {
    seed_version(
        storage_handle,
        key,
        version_id,
        BlobVersion::materialized(
            hash,
            BackendRef::node_default(),
            EncodingClass::Raw,
            UNIX_EPOCH + Duration::from_secs(5),
            created_by(),
            None,
        ),
    )
    .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_LOCATIONS_KEYSPACE,
            key: BlobLocationKey::new(hash, EncodingClass::Raw, BackendRef::node_default())
                .to_bytes()
                .into(),
            value: location(hash).to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
}

fn input(max_keys: usize) -> ListVersionsInput {
    ListVersionsInput {
        bucket: "bucket".to_string(),
        prefix: None,
        delimiter: None,
        key_marker: None,
        version_id_marker: None,
        max_keys: Some(max_keys),
    }
}

#[tokio::test]
async fn newest_first_returned() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let versions = ordered_ulids(2);
    let (older, newer) = (versions[0], versions[1]);
    seed_materialized(&storage_handle, "obj", older, [1u8; 32]).await;
    seed_materialized(&storage_handle, "obj", newer, [2u8; 32]).await;
    seed_head(&storage_handle, "obj", newer).await;

    let result = drive(
        ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.items.len(), 2);
    match &result.items[0] {
        ListVersionsItem::Version {
            version_id,
            is_latest,
            location,
            ..
        } => {
            assert_eq!(*version_id, newer);
            assert!(*is_latest);
            assert!(location.is_some());
        }
        other => panic!("expected version, got {other:?}"),
    }
    match &result.items[1] {
        ListVersionsItem::Version {
            version_id,
            is_latest,
            ..
        } => {
            assert_eq!(*version_id, older);
            assert!(!*is_latest);
        }
        other => panic!("expected version, got {other:?}"),
    }
    assert!(!result.is_truncated);
}

#[tokio::test]
async fn head_breaks_tie() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let versions = ordered_ulids(2);
    let (newer_head, older_larger_ulid) = (versions[0], versions[1]);
    seed_materialized(&storage_handle, "obj", older_larger_ulid, [1u8; 32]).await;
    seed_materialized(&storage_handle, "obj", newer_head, [2u8; 32]).await;
    seed_head(&storage_handle, "obj", newer_head).await;

    let result = drive(
        ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.items.len(), 2);
    assert!(matches!(
        &result.items[0],
        ListVersionsItem::Version {
            version_id,
            is_latest: true,
            ..
        } if *version_id == newer_head
    ));
    assert!(matches!(
        &result.items[1],
        ListVersionsItem::Version {
            version_id,
            is_latest: false,
            ..
        } if *version_id == older_larger_ulid
    ));
}

// The current version leads and commits follow newest first, whatever ids and dates say;
// versions without a recorded commit order keep their order by date behind them.
#[tokio::test]
async fn follows_commit_order() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());
    let ids = ordered_ulids(5);
    // Each version's id, date and generation; the head was minted first and committed last.
    let rows = [
        (ids[0], 1, 4),
        (ids[2], 3, 3),
        (ids[1], 2, 2),
        (ids[4], 9, 0),
        (ids[3], 8, 0),
    ];
    for (version_id, seconds, generation) in rows {
        let created_at = UNIX_EPOCH + Duration::from_secs(seconds);
        let version = BlobVersion::deleted(created_at, created_by());
        let version = version.with_generation(generation);
        seed_version(&storage_handle, "obj", version_id, version).await;
    }
    seed_head(&storage_handle, "obj", ids[0]).await;

    let listed = |items: &[ListVersionsItem]| -> Vec<(Ulid, bool)> {
        let entry = |item: &ListVersionsItem| match item {
            ListVersionsItem::DeleteMarker {
                version_id,
                is_latest,
                ..
            } => (*version_id, *is_latest),
            other => panic!("expected a marker, got {other:?}"),
        };
        items.iter().map(entry).collect()
    };
    let expected: Vec<_> = (rows.iter()).map(|row| (row.0, row.0 == ids[0])).collect();
    let list = ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS));
    let result = drive(list, &driver_ctx).await.unwrap();
    assert_eq!(listed(&result.items), expected);

    // A page that starts after a version goes on in the same order.
    let mut page = input(2);
    page.key_marker = Some("obj".to_string());
    page.version_id_marker = Some(ids[2]);
    let result = drive(ListVersionsOperation::new(page), &driver_ctx)
        .await
        .unwrap();
    assert_eq!(listed(&result.items), expected[2..4]);
}

// The own versions of a bucket that left a distributed bucket stand before those of the set.
#[tokio::test]
async fn lists_left_set() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());
    let ids = ordered_ulids(4);
    let rows = [
        (ids[3], 0, 19),
        (ids[2], 0, 18),
        (ids[1], 2, 17),
        (ids[0], 1, 30),
    ];
    for (version_id, epoch, generation) in rows {
        let version = BlobVersion::deleted(UNIX_EPOCH, created_by());
        let version = version.with_epoch(
            aruna_core::structs::storage::distribution::OriginalEpoch(epoch),
        );
        let version = version.with_generation(generation);
        seed_version(&storage_handle, "obj", version_id, version).await;
    }
    seed_head(&storage_handle, "obj", ids[3]).await;
    let list = ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS));
    let result = drive(list, &driver_ctx).await.unwrap();
    let listed = result.items.iter().map(|item| match item {
        ListVersionsItem::DeleteMarker { version_id, .. } => *version_id,
        other => panic!("expected a marker, got {other:?}"),
    });
    assert_eq!(listed.collect::<Vec<_>>(), rows.map(|row| row.0));
}

#[tokio::test]
async fn delete_markers_included() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let versions = ordered_ulids(2);
    let (older, newer) = (versions[0], versions[1]);
    seed_materialized(&storage_handle, "obj", older, [3u8; 32]).await;
    seed_version(
        &storage_handle,
        "obj",
        newer,
        BlobVersion::deleted(UNIX_EPOCH + Duration::from_secs(9), created_by()),
    )
    .await;
    seed_head(&storage_handle, "obj", newer).await;

    let result = drive(
        ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.items.len(), 2);
    assert!(matches!(
        &result.items[0],
        ListVersionsItem::DeleteMarker {
            version_id,
            is_latest: true,
            ..
        } if *version_id == newer
    ));
    assert!(matches!(
        &result.items[1],
        ListVersionsItem::Version {
            version_id,
            is_latest: false,
            ..
        } if *version_id == older
    ));
}

#[tokio::test]
async fn markers_resume() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    // Two keys, "a" with two versions and "b" with one version.
    let a_versions = ordered_ulids(2);
    seed_materialized(&storage_handle, "a", a_versions[0], [10u8; 32]).await;
    seed_materialized(&storage_handle, "a", a_versions[1], [11u8; 32]).await;
    seed_head(&storage_handle, "a", a_versions[1]).await;
    let b_version = Ulid::generate();
    seed_materialized(&storage_handle, "b", b_version, [12u8; 32]).await;
    seed_head(&storage_handle, "b", b_version).await;

    let mut key_marker = None;
    let mut version_id_marker = None;
    let mut collected = Vec::new();
    loop {
        let result = drive(
            ListVersionsOperation::new(ListVersionsInput {
                bucket: "bucket".to_string(),
                prefix: None,
                delimiter: None,
                key_marker: key_marker.clone(),
                version_id_marker,
                max_keys: Some(1),
            }),
            &driver_ctx,
        )
        .await
        .unwrap();

        for item in &result.items {
            if let ListVersionsItem::Version {
                key, version_id, ..
            } = item
            {
                collected.push((key.clone(), *version_id));
            }
        }

        if result.is_truncated {
            key_marker = result.next_key_marker.clone();
            version_id_marker = result.next_version_marker;
            assert!(key_marker.is_some());
        } else {
            break;
        }
    }

    assert_eq!(
        collected,
        vec![
            ("a".to_string(), a_versions[1]),
            ("a".to_string(), a_versions[0]),
            ("b".to_string(), b_version),
        ]
    );
}

// A client that empties a bucket deletes a page, its marker included, before it asks for the
// next one: the older versions still follow, and a kept newer one is not listed again.
#[tokio::test]
async fn deleted_marker_resumes() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());
    let versions = ordered_ulids(4);
    for (index, version_id) in versions.iter().enumerate() {
        seed_materialized(&storage_handle, "a", *version_id, [index as u8 + 30; 32]).await;
    }
    seed_head(&storage_handle, "a", versions[3]).await;
    let page = drive(ListVersionsOperation::new(input(2)), &driver_ctx)
        .await
        .unwrap();
    assert_eq!(page.next_version_marker, Some(versions[2]));

    for (deleted, head) in [(versions[2], versions[3]), (versions[3], versions[1])] {
        let row = VersionKey::new("bucket", "a", deleted).to_bytes().unwrap();
        let _ = storage_handle
            .send_storage_effect(StorageEffect::Delete {
                key_space: BLOB_VERSIONS_KEYSPACE,
                key: row.into(),
                txn_id: None,
            })
            .await;
        seed_head(&storage_handle, "a", head).await;
        let next = ListVersionsInput {
            key_marker: page.next_key_marker.clone(),
            version_id_marker: page.next_version_marker,
            ..input(2)
        };
        let rest = drive(ListVersionsOperation::new(next), &driver_ctx)
            .await
            .unwrap();
        let listed: Vec<Ulid> = (rest.items.iter())
            .filter_map(|item| match item {
                ListVersionsItem::Version { version_id, .. } => Some(*version_id),
                ListVersionsItem::DeleteMarker { .. } => None,
            })
            .collect();
        assert_eq!(listed, [versions[1], versions[0]]);
    }
}

// The deleted version was made first and stored last, so its id does not tell which ones follow.
#[tokio::test]
async fn unordered_versions_follow() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());
    let ids = ordered_ulids(3);
    for (version_id, generation) in [(ids[1], 2), (ids[2], 1)] {
        let version = BlobVersion::deleted(UNIX_EPOCH, created_by()).with_generation(generation);
        seed_version(&storage_handle, "obj", version_id, version).await;
    }
    seed_head(&storage_handle, "obj", ids[1]).await;
    let next = ListVersionsInput {
        key_marker: Some("obj".to_string()),
        version_id_marker: Some(ids[0]),
        ..input(1)
    };
    let page = drive(ListVersionsOperation::new(next), &driver_ctx)
        .await
        .unwrap();
    assert_eq!(page.next_version_marker, Some(ids[1]));
}

// A page that only met versions without a stored location names the last key it passed.
#[tokio::test]
async fn skipped_keys_advance() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());
    for (index, key) in ["a", "b", "c"].iter().enumerate() {
        let version_id = Ulid::generate();
        seed_materialized(&storage_handle, key, version_id, [index as u8 / 2; 32]).await;
        seed_head(&storage_handle, key, version_id).await;
    }
    let lost = BlobLocationKey::new([0; 32], EncodingClass::Raw, BackendRef::node_default());
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: BLOB_LOCATIONS_KEYSPACE,
            key: lost.to_bytes().into(),
            txn_id: None,
        })
        .await;
    let list = |marker| {
        let input = ListVersionsInput {
            key_marker: marker,
            ..input(1)
        };
        drive(
            limited_rounds(ListVersionsOperation::new(input), 1),
            &driver_ctx,
        )
    };
    let page = list(None).await.unwrap();
    assert!(page.items.is_empty() && page.is_truncated);
    assert_eq!(page.next_key_marker.as_deref(), Some("b"));
    let page = list(page.next_key_marker).await.unwrap();
    assert!(matches!(&page.items[..], [ListVersionsItem::Version { key, .. }] if key == "c"));
}

#[tokio::test]
async fn delimiter_groups() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    for (index, key) in ["a.txt", "dir/1", "dir/2", "z.txt"].iter().enumerate() {
        let version_id = Ulid::generate();
        seed_materialized(&storage_handle, key, version_id, [index as u8 + 20; 32]).await;
        seed_head(&storage_handle, key, version_id).await;
    }

    let result = drive(
        ListVersionsOperation::new(ListVersionsInput {
            bucket: "bucket".to_string(),
            prefix: None,
            delimiter: Some("/".to_string()),
            key_marker: None,
            version_id_marker: None,
            max_keys: Some(ListVersionsOperation::DEFAULT_MAX_KEYS),
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    let keys: Vec<&str> = result
        .items
        .iter()
        .map(|item| match item {
            ListVersionsItem::Version { key, .. } | ListVersionsItem::DeleteMarker { key, .. } => {
                key.as_str()
            }
        })
        .collect();
    assert_eq!(keys, vec!["a.txt", "z.txt"]);
    assert_eq!(result.common_prefixes, vec!["dir/"]);
    assert!(!result.is_truncated);
}

#[tokio::test]
async fn reference_metadata_returned() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let version_id = Ulid::generate();
    let source_metadata = SourceMetadata {
        content_length: 42,
        content_type: Some("text/plain".to_string()),
        etag: Some("ref-etag".to_string()),
        last_modified: Some(UNIX_EPOCH + Duration::from_secs(10)),
        source_version: None,
        digests: Default::default(),
    };
    seed_version(
        &storage_handle,
        "ref",
        version_id,
        BlobVersion::reference(
            VersionSourceBinding {
                strategy: StagingStrategy::Reference,
                descriptor: PortableSourceDescriptor {
                    kind: SourceConnectorKind::Http,
                    public_config: HashMap::new(),
                    source_path: "source/path".to_string(),
                    version_selector: None,
                    capabilities: Vec::new(),
                    origin_node_id: None,
                    namespace: None,
                    root: None,
                },
                connector_id: None,
                mirrors: Vec::new(),
            },
            source_metadata.clone(),
            UNIX_EPOCH + Duration::from_secs(5),
            created_by(),
            UNIX_EPOCH + Duration::from_secs(20),
        ),
    )
    .await;
    seed_head(&storage_handle, "ref", version_id).await;

    let result = drive(
        ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.items.len(), 1);
    match &result.items[0] {
        ListVersionsItem::Version {
            location,
            source_metadata: metadata,
            is_latest,
            ..
        } => {
            assert!(location.is_none());
            assert_eq!(metadata.as_ref(), Some(&source_metadata));
            assert!(*is_latest);
        }
        other => panic!("expected version, got {other:?}"),
    }
}

#[tokio::test]
async fn keys_sort() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    for (index, key) in ["b", "aa", "a/1"].iter().enumerate() {
        let version_id = Ulid::generate();
        seed_materialized(&storage_handle, key, version_id, [index as u8 + 40; 32]).await;
        seed_head(&storage_handle, key, version_id).await;
    }

    let result = drive(
        ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    let keys: Vec<&str> = result
        .items
        .iter()
        .map(|item| match item {
            ListVersionsItem::Version { key, .. } | ListVersionsItem::DeleteMarker { key, .. } => {
                key.as_str()
            }
        })
        .collect();
    assert_eq!(keys, vec!["a/1", "aa", "b"]);
}

#[tokio::test]
async fn scan_cap_truncates() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    // Three delimiter groups; each head round makes bounded progress so the
    // low scan-round cap trips before the "c/" group is reached.
    for (group, count) in [("a/", 4usize), ("b/", 3), ("c/", 1)] {
        for index in 0..count {
            let key = format!("{group}{index}");
            let version_id = Ulid::generate();
            seed_materialized(&storage_handle, &key, version_id, [index as u8 + 60; 32]).await;
            seed_head(&storage_handle, &key, version_id).await;
        }
    }

    let first = drive(
        limited_rounds(
            ListVersionsOperation::new(ListVersionsInput {
                bucket: "bucket".to_string(),
                prefix: None,
                delimiter: Some("/".to_string()),
                key_marker: None,
                version_id_marker: None,
                max_keys: Some(3),
            }),
            2,
        ),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert!(first.is_truncated);
    assert_eq!(first.common_prefixes, vec!["a/", "b/"]);
    assert_eq!(first.next_key_marker.as_deref(), Some("b/"));

    let second = drive(
        limited_rounds(
            ListVersionsOperation::new(ListVersionsInput {
                bucket: "bucket".to_string(),
                prefix: None,
                delimiter: Some("/".to_string()),
                key_marker: first.next_key_marker.clone(),
                version_id_marker: first.next_version_marker,
                max_keys: Some(3),
            }),
            2,
        ),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert!(!second.is_truncated);
    assert_eq!(second.common_prefixes, vec!["c/"]);
}

#[tokio::test]
async fn keeps_all_versions() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    // Seed more versions than the scan limit; every storage page must
    // remain available for response pagination.
    let versions = ordered_ulids(5);
    for (index, version_id) in versions.iter().enumerate() {
        seed_materialized(&storage_handle, "obj", *version_id, [index as u8 + 80; 32]).await;
    }
    seed_head(&storage_handle, "obj", versions[4]).await;

    let result = drive(
        limited_scan(
            ListVersionsOperation::new(input(ListVersionsOperation::DEFAULT_MAX_KEYS)),
            3,
        ),
        &driver_ctx,
    )
    .await
    .unwrap();

    let observed: Vec<(Ulid, bool)> = result
        .items
        .iter()
        .map(|item| match item {
            ListVersionsItem::Version {
                version_id,
                is_latest,
                ..
            }
            | ListVersionsItem::DeleteMarker {
                version_id,
                is_latest,
                ..
            } => (*version_id, *is_latest),
        })
        .collect();
    assert_eq!(
        observed,
        vec![
            (versions[4], true),
            (versions[3], false),
            (versions[2], false),
            (versions[1], false),
            (versions[0], false),
        ]
    );
}
