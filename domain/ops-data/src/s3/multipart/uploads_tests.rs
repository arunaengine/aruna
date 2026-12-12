//! Tests multipart upload listing: bucket filters, full scans, ordering, markers and prefixes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::user::id::UserId;
use aruna_runner::driver::drive;
use aruna_runner::testing::test_context;
use aruna_storage::storage;
use aruna_test_harness::s3::seed_upload;
use std::time::{Duration, SystemTime};

impl ListUploadsOperation {
    fn with_scan_limit(mut self, scan_round_limit: usize) -> Self {
        self.scan_round_limit = scan_round_limit;
        self
    }
}

fn upload_record(upload_id: Ulid, bucket: &str, key: &str) -> MultipartUpload {
    upload_record_at(upload_id, bucket, key, SystemTime::UNIX_EPOCH)
}

fn upload_record_at(
    upload_id: Ulid,
    bucket: &str,
    key: &str,
    created_at: SystemTime,
) -> MultipartUpload {
    MultipartUpload {
        backend: BackendRef::node_default(),
        storage_class: None,
        upload_id,
        bucket: bucket.to_string(),
        key: key.to_string(),
        group_id: Ulid::generate(),
        created_by: UserId::local(Ulid::generate(), RealmId::from_bytes([1u8; 32])),
        created_at,
        status: MultipartUploadStatus::Open,
        checksum_hint: None,
        metadata: Default::default(),
        placement_policies: Vec::new(),
        subject_generation: 0,
        completing_since_ms: None,
        backend_upload: None,
        encryption: None,
    }
}

fn input(bucket: &str, max_uploads: usize) -> ListUploadsInput {
    ListUploadsInput {
        bucket: bucket.to_string(),
        prefix: None,
        delimiter: None,
        key_marker: None,
        upload_id_marker: None,
        max_uploads,
    }
}

#[tokio::test]
async fn bucket_filters() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    seed_upload(
        &storage_handle,
        &upload_record(Ulid::generate(), "bucket", "a"),
    )
    .await;
    seed_upload(
        &storage_handle,
        &upload_record(Ulid::generate(), "other", "b"),
    )
    .await;
    seed_upload(
        &storage_handle,
        &upload_record(Ulid::generate(), "bucket", "c"),
    )
    .await;

    let result = drive(
        ListUploadsOperation::new(input("bucket", ListUploadsOperation::DEFAULT_MAX_UPLOADS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    let keys: Vec<&str> = result
        .uploads
        .iter()
        .map(|upload| upload.key.as_str())
        .collect();
    assert_eq!(keys, vec!["a", "c"]);
    assert!(!result.is_truncated);
}

#[tokio::test]
async fn scans_foreign_rounds() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    seed_upload(
        &storage_handle,
        &upload_record(Ulid::from_bytes([1; 16]), "other", "a"),
    )
    .await;
    seed_upload(
        &storage_handle,
        &upload_record(Ulid::from_bytes([2; 16]), "other", "b"),
    )
    .await;
    seed_upload(
        &storage_handle,
        &upload_record(Ulid::from_bytes([3; 16]), "bucket", "target"),
    )
    .await;

    let result = drive(
        ListUploadsOperation::new(input("bucket", 1)).with_scan_limit(1),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.uploads.len(), 1);
    assert_eq!(result.uploads[0].key, "target");
    assert!(!result.is_truncated);
}

#[tokio::test]
async fn foreign_rows_paginate() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let rows = [
        ("bucket", "z/1"),
        ("other", "a"),
        ("bucket", "dir/3"),
        ("other", "b"),
        ("bucket", "a.txt"),
        ("other", "c"),
        ("bucket", "dir/1"),
        ("other", "d"),
        ("bucket", "m.txt"),
        ("other", "e"),
        ("bucket", "dir/2"),
    ];
    for (index, (bucket, key)) in rows.into_iter().enumerate() {
        seed_upload(
            &storage_handle,
            &upload_record(Ulid::from_bytes([(index + 1) as u8; 16]), bucket, key),
        )
        .await;
    }

    let page = |key_marker: Option<String>, upload_id_marker: Option<Ulid>| {
        ListUploadsOperation::new(ListUploadsInput {
            bucket: "bucket".to_string(),
            prefix: None,
            delimiter: Some("/".to_string()),
            key_marker,
            upload_id_marker,
            max_uploads: 2,
        })
        .with_scan_limit(2)
    };
    let first = drive(page(None, None), &driver_ctx).await.unwrap();
    assert_eq!(first.uploads.len(), 1);
    assert_eq!(first.uploads[0].key, "a.txt");
    assert_eq!(first.common_prefixes, vec!["dir/"]);
    assert!(first.is_truncated);
    assert_eq!(first.next_key_marker.as_deref(), Some("dir/3"));
    assert_eq!(first.next_upload_marker, Some(Ulid::from_bytes([3; 16])));

    let second = drive(
        page(first.next_key_marker, first.next_upload_marker),
        &driver_ctx,
    )
    .await
    .unwrap();
    assert_eq!(second.uploads.len(), 1);
    assert_eq!(second.uploads[0].key, "m.txt");
    assert_eq!(second.common_prefixes, vec!["z/"]);
    assert!(!second.is_truncated);
    assert_eq!(second.next_key_marker, None);
}

#[test]
fn retains_one_page() {
    let mut operation = ListUploadsOperation::new(input("bucket", 2));
    for index in (1..=20u8).rev() {
        operation.retain(upload_record(
            Ulid::from_bytes([index; 16]),
            "bucket",
            &format!("key-{index:02}"),
        ));
        assert!(operation.candidates.len() <= 3);
    }

    let Next::Done(result) = operation.finish() else {
        panic!("finish returns a page");
    };
    let keys: Vec<&str> = result
        .uploads
        .iter()
        .map(|upload| upload.key.as_str())
        .collect();
    assert_eq!(keys, vec!["key-01", "key-02"]);
    assert!(result.is_truncated);
    assert_eq!(result.next_key_marker.as_deref(), Some("key-02"));
}

#[tokio::test]
async fn sorts_before_cutoff() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    seed_upload(
        &storage_handle,
        &upload_record(Ulid::from_bytes([1; 16]), "bucket", "z"),
    )
    .await;
    seed_upload(
        &storage_handle,
        &upload_record(Ulid::from_bytes([2; 16]), "bucket", "y"),
    )
    .await;
    seed_upload(
        &storage_handle,
        &upload_record(Ulid::from_bytes([3; 16]), "bucket", "a"),
    )
    .await;

    let result = drive(
        ListUploadsOperation::new(input("bucket", 1)).with_scan_limit(2),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result.uploads.len(), 1);
    assert_eq!(result.uploads[0].key, "a");
    assert!(result.is_truncated);
}

#[tokio::test]
async fn zero_limit_empty() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    seed_upload(
        &storage_handle,
        &upload_record(Ulid::generate(), "bucket", "a"),
    )
    .await;

    let result = drive(ListUploadsOperation::new(input("bucket", 0)), &driver_ctx)
        .await
        .unwrap();

    assert!(result.uploads.is_empty());
    assert!(!result.is_truncated);
    assert_eq!(result.next_key_marker, None);
    assert_eq!(result.next_upload_marker, None);
}

#[tokio::test]
async fn key_order_stable() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let first = Ulid::generate();
    let second = Ulid::generate();
    let (low, high) = if first < second {
        (first, second)
    } else {
        (second, first)
    };
    // "b" comes after "aa" lexicographically; two uploads share key "aa".
    seed_upload(&storage_handle, &upload_record(high, "bucket", "aa")).await;
    seed_upload(&storage_handle, &upload_record(low, "bucket", "aa")).await;
    seed_upload(
        &storage_handle,
        &upload_record(Ulid::generate(), "bucket", "b"),
    )
    .await;

    let result = drive(
        ListUploadsOperation::new(input("bucket", ListUploadsOperation::DEFAULT_MAX_UPLOADS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    let ordered: Vec<(&str, Ulid)> = result
        .uploads
        .iter()
        .map(|upload| (upload.key.as_str(), upload.upload_id))
        .collect();
    assert_eq!(
        ordered,
        vec![
            ("aa", low),
            ("aa", high),
            ("b", result.uploads[2].upload_id)
        ]
    );
}

#[tokio::test]
async fn orders_same_key() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let versions = {
        let first = Ulid::generate();
        let second = Ulid::generate();
        if first < second {
            (first, second)
        } else {
            (second, first)
        }
    };
    let newer_lower_ulid = versions.0;
    let older_higher_ulid = versions.1;
    seed_upload(
        &storage_handle,
        &upload_record_at(
            newer_lower_ulid,
            "bucket",
            "same-key",
            SystemTime::UNIX_EPOCH + Duration::from_secs(2),
        ),
    )
    .await;
    seed_upload(
        &storage_handle,
        &upload_record_at(
            older_higher_ulid,
            "bucket",
            "same-key",
            SystemTime::UNIX_EPOCH + Duration::from_secs(1),
        ),
    )
    .await;

    let result = drive(
        ListUploadsOperation::new(input("bucket", ListUploadsOperation::DEFAULT_MAX_UPLOADS)),
        &driver_ctx,
    )
    .await
    .unwrap();

    let ordered: Vec<Ulid> = result
        .uploads
        .iter()
        .map(|upload| upload.upload_id)
        .collect();
    assert_eq!(ordered, vec![newer_lower_ulid, older_higher_ulid]);
}

#[tokio::test]
async fn markers_paginate() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    for key in ["a", "b", "c", "d"] {
        seed_upload(
            &storage_handle,
            &upload_record(Ulid::generate(), "bucket", key),
        )
        .await;
    }

    let mut key_marker = None;
    let mut upload_id_marker = None;
    let mut collected = Vec::new();
    loop {
        let result = drive(
            ListUploadsOperation::new(ListUploadsInput {
                bucket: "bucket".to_string(),
                prefix: None,
                delimiter: None,
                key_marker: key_marker.clone(),
                upload_id_marker,
                max_uploads: 2,
            }),
            &driver_ctx,
        )
        .await
        .unwrap();

        collected.extend(result.uploads.iter().map(|upload| upload.key.clone()));
        if result.is_truncated {
            key_marker = result.next_key_marker.clone();
            upload_id_marker = result.next_upload_marker;
            assert!(key_marker.is_some());
        } else {
            break;
        }
    }

    assert_eq!(collected, vec!["a", "b", "c", "d"]);
}

#[tokio::test]
async fn resumes_same_key() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let ids = [
        Ulid::from_bytes([1; 16]),
        Ulid::from_bytes([2; 16]),
        Ulid::from_bytes([3; 16]),
    ];
    for (index, upload_id) in ids.iter().enumerate() {
        seed_upload(
            &storage_handle,
            &upload_record_at(
                *upload_id,
                "bucket",
                "same-key",
                SystemTime::UNIX_EPOCH + Duration::from_secs((ids.len() - index) as u64),
            ),
        )
        .await;
    }

    let first = drive(
        ListUploadsOperation::new(ListUploadsInput {
            bucket: "bucket".to_string(),
            prefix: None,
            delimiter: None,
            key_marker: None,
            upload_id_marker: None,
            max_uploads: 2,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();
    assert!(first.is_truncated);
    assert_eq!(
        first
            .uploads
            .iter()
            .map(|upload| upload.upload_id)
            .collect::<Vec<_>>(),
        ids[..2]
    );

    let second = drive(
        ListUploadsOperation::new(ListUploadsInput {
            bucket: "bucket".to_string(),
            prefix: None,
            delimiter: None,
            key_marker: first.next_key_marker.clone(),
            upload_id_marker: first.next_upload_marker,
            max_uploads: 2,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(second.uploads.len(), 1);
    assert_eq!(second.uploads[0].upload_id, ids[2]);
    assert!(!second.is_truncated);
}

#[tokio::test]
async fn resumes_missing_marker() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    let lower = Ulid::from_bytes([1; 16]);
    let marker = Ulid::from_bytes([2; 16]);
    let higher = Ulid::from_bytes([3; 16]);
    seed_upload(&storage_handle, &upload_record(lower, "bucket", "same-key")).await;
    seed_upload(
        &storage_handle,
        &upload_record(higher, "bucket", "same-key"),
    )
    .await;

    let result = drive(
        ListUploadsOperation::new(ListUploadsInput {
            bucket: "bucket".to_string(),
            prefix: None,
            delimiter: None,
            key_marker: Some("same-key".to_string()),
            upload_id_marker: Some(marker),
            max_uploads: 2,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(
        result
            .uploads
            .iter()
            .map(|upload| upload.upload_id)
            .collect::<Vec<_>>(),
        vec![higher]
    );
    assert!(!result.is_truncated);
}

#[tokio::test]
async fn prefix_filters() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    for key in ["docs/1", "docs/2", "images/1", "readme"] {
        seed_upload(
            &storage_handle,
            &upload_record(Ulid::generate(), "bucket", key),
        )
        .await;
    }

    let result = drive(
        ListUploadsOperation::new(ListUploadsInput {
            bucket: "bucket".to_string(),
            prefix: Some("docs/".to_string()),
            delimiter: None,
            key_marker: None,
            upload_id_marker: None,
            max_uploads: ListUploadsOperation::DEFAULT_MAX_UPLOADS,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    let keys: Vec<&str> = result
        .uploads
        .iter()
        .map(|upload| upload.key.as_str())
        .collect();
    assert_eq!(keys, vec!["docs/1", "docs/2"]);
}

#[tokio::test]
async fn delimiter_groups() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = test_context(storage_handle.clone());

    for key in ["a.txt", "dir/1", "dir/2", "z.txt"] {
        seed_upload(
            &storage_handle,
            &upload_record(Ulid::generate(), "bucket", key),
        )
        .await;
    }

    let result = drive(
        ListUploadsOperation::new(ListUploadsInput {
            bucket: "bucket".to_string(),
            prefix: None,
            delimiter: Some("/".to_string()),
            key_marker: None,
            upload_id_marker: None,
            max_uploads: ListUploadsOperation::DEFAULT_MAX_UPLOADS,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    let keys: Vec<&str> = result
        .uploads
        .iter()
        .map(|upload| upload.key.as_str())
        .collect();
    assert_eq!(keys, vec!["a.txt", "z.txt"]);
    assert_eq!(result.common_prefixes, vec!["dir/"]);
    assert!(!result.is_truncated);
}
