//! Tests bucket creation, duplicate rejection and bucket incarnations.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::structs::storage::format::Compression;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage;
use std::time::SystemTime;
use ulid::Ulid;

#[tokio::test]
async fn test_create_bucket() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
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

    let bucket_info = BucketInfo {
        group_id: Ulid::generate(),
        created_at: SystemTime::now(),
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };

    let result = drive(
        CreateBucketOperation::new("bucket-a".to_string(), bucket_info.clone()),
        &driver_ctx,
    )
    .await
    .unwrap();

    assert_eq!(result, bucket_info);
}

#[tokio::test]
async fn duplicate_bucket_rejected() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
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

    let bucket_info = BucketInfo {
        group_id: Ulid::generate(),
        created_at: SystemTime::now(),
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };

    drive(
        CreateBucketOperation::new("bucket-a".to_string(), bucket_info.clone()),
        &driver_ctx,
    )
    .await
    .unwrap();

    let result = drive(
        CreateBucketOperation::new("bucket-a".to_string(), bucket_info),
        &driver_ctx,
    )
    .await;

    assert!(matches!(
        result,
        Err(CreateBucketError::BucketAlreadyExists)
    ));
}

#[tokio::test]
async fn recreation_gets_incarnation() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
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
    // A replicated recreation carries the same record, creation time included.
    let bucket_info = BucketInfo {
        group_id: Ulid::generate(),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let storage = &driver_ctx.storage_handle;
    let mut seen = Vec::new();
    for _ in 0..2 {
        let create = CreateBucketOperation::new("bucket-a".to_string(), bucket_info.clone());
        drive(create, &driver_ctx).await.unwrap();
        let read = StorageEffect::Read {
            key_space: BUCKET_CREATION_KEYSPACE,
            key: b"bucket-a".to_vec().into(),
            txn_id: None,
        };
        let Event::Storage(StorageEvent::ReadResult { value, .. }) =
            storage.send_storage_effect(read).await
        else {
            panic!("expected the creation row")
        };
        let value = value.expect("creation row written");
        seen.push(aruna_core::structs::storage::blob::incarnation(Some(
            &value,
        )));
        let delete = StorageEffect::Delete {
            key_space: S3_BUCKET_KEYSPACE,
            key: b"bucket-a".to_vec().into(),
            txn_id: None,
        };
        storage.send_storage_effect(delete).await;
    }
    assert_ne!(seen[0], seen[1]);
    assert_ne!(seen[0], 0);
}

#[tokio::test]
async fn member_binds_incarnation() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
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
    let binding = aruna_core::structs::storage::distribution::DistributionBinding {
        set_id: Ulid::generate(),
        member_id: Ulid::generate(),
        incarnation: 0,
        revision: Default::default(),
    };
    let bucket_info = BucketInfo {
        group_id: Ulid::generate(),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: Some(binding),
    };
    let create = CreateBucketOperation::new("bucket-a".to_string(), bucket_info);
    let created = drive(create, &driver_ctx).await.unwrap();
    let read = StorageEffect::Read {
        key_space: BUCKET_CREATION_KEYSPACE,
        key: b"bucket-a".to_vec().into(),
        txn_id: None,
    };
    let Event::Storage(StorageEvent::ReadResult { value, .. }) =
        driver_ctx.storage_handle.send_storage_effect(read).await
    else {
        panic!("expected the creation row")
    };
    let local = aruna_core::structs::storage::blob::incarnation(value.as_deref());
    let bound = created.distribution.expect("binding kept").incarnation;
    assert_eq!(bound, local);
    assert_ne!(bound, 0);
}
