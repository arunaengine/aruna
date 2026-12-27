//! Tests bucket deletion: inventory checks, removed settings and rows, and non-empty refusals.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::bucket::create::CreateBucketOperation;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, MIRROR_REPAIR_KEYSPACE, RELATIONSHIP_IN_KEYSPACE,
    RELATIONSHIP_OUT_KEYSPACE,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BlobVersion, CurrentVersionPointer};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::structs::storage::usage::BucketCounters;
use aruna_core::structs::sync_relationship::{
    SyncMode, SyncState, SyncStatusSnapshot, sync_relationship_key,
};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage;
use std::time::SystemTime;
use ulid::Ulid;

#[tokio::test]
async fn test_delete_bucket() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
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

    let bucket = "bucket-a".to_string();
    drive(
        CreateBucketOperation::new(
            bucket.clone(),
            BucketInfo {
                group_id: Ulid::generate(),
                created_at: SystemTime::now(),
                created_by: Default::default(),
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            },
        ),
        &driver_ctx,
    )
    .await
    .unwrap();
    let counter = || {
        storage_handle.send_storage_effect(StorageEffect::Read {
            key_space: USAGE_STATS_KEYSPACE,
            key: usage_bucket_key(&bucket).into(),
            txn_id: None,
        })
    };
    // A new bucket starts with an empty counter row, and its delete removes the row.
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = counter().await else {
        panic!("missing read result");
    };
    let row = BucketCounters::from_bytes(&value.expect("the bucket counter row")).unwrap();
    assert_eq!(row, BucketCounters::default());

    drive(DeleteBucketOperation::new(bucket.clone()), &driver_ctx)
        .await
        .unwrap();

    let Event::Storage(StorageEvent::ReadResult { value, .. }) = counter().await else {
        panic!("missing read result");
    };
    assert!(value.is_none());
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: S3_BUCKET_KEYSPACE,
            key: bucket.clone().into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing read result");
    };
    assert!(value.is_none());
    // A bucket created again under the name gets its own creation id.
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BUCKET_CREATION_KEYSPACE,
            key: bucket.into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing read result");
    };
    assert!(value.is_none());
}

#[test]
fn member_checks_inventory() {
    // A member bucket looks for open uploads in its set's inventory, not every upload here.
    let binding = DistributionBinding {
        set_id: Ulid::from_bytes([3; 16]),
        member_id: Ulid::from_bytes([4; 16]),
        incarnation: 5,
        revision: Default::default(),
    };
    let info = BucketInfo {
        group_id: Ulid::from_bytes([6; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: Some(binding.clone()),
    };
    let mut operation = DeleteBucketOperation::new("spire".to_string()).bound_to(binding);
    operation.first().unwrap();
    let read = IoResult::Values(vec![Some(info.to_bytes().unwrap().into()), None]);
    operation.next(read).unwrap();
    let empty = || IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    operation.next(empty()).unwrap();
    let turn = operation.next(empty());
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { space, limit: 1, .. }))
            if space == UPLOAD_INVENTORY_KEYSPACE
    ));
    let rows = vec![(vec![3; 20].into(), Vec::new().into())];
    let turn = operation.next(IoResult::Page { rows, next: None });
    assert_eq!(turn.err(), Some(DeleteBucketError::NotEmpty));
}

#[tokio::test]
async fn removes_encryption_settings() {
    use aruna_core::structs::storage::encryption::{BucketKeyRef, EncryptionMode};
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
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
    let bucket = "bucket-a".to_string();
    let info = BucketInfo {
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
        CreateBucketOperation::new(bucket.clone(), info),
        &driver_ctx,
    )
    .await
    .unwrap();
    let (bucket_id, other_id, vault_id) = (Ulid::generate(), Ulid::generate(), Ulid::generate());
    let settings = BucketEncryption {
        mode: EncryptionMode::NodeManaged,
        bucket_id: Some(bucket_id),
        key_generation: 1,
        ..Default::default()
    };
    let mut record = BucketKeyRecord::new(BucketKeyRef::new(bucket_id, 1), vault_id, [5; 32], 1);
    record.vault_entry = Some(vault_id);
    let other = BucketKeyRecord::new(BucketKeyRef::new(other_id, 1), vault_id, [5; 32], 1);
    let vault_key = VaultEntry::new(VaultPurpose::BucketKey, vault_id).key();
    let suffixed = |id: Ulid| [&id.to_bytes()[..], b"row"].concat();
    let rows = [
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            bucket.as_bytes().to_vec(),
            settings.to_bytes().unwrap(),
        ),
        (
            BUCKET_KEY_KEYSPACE,
            record.key.key(),
            record.to_bytes().unwrap(),
        ),
        (
            BUCKET_KEY_KEYSPACE,
            other.key.key(),
            other.to_bytes().unwrap(),
        ),
        (BUCKET_HOLDER_KEYSPACE, suffixed(bucket_id), vec![1]),
        (KEY_COPY_KEYSPACE, suffixed(bucket_id), vec![1]),
        (NODE_VAULT_KEYSPACE, vault_key.clone(), vec![1]),
        (ABE_DUE_KEYSPACE, bucket_id.to_bytes().to_vec(), vec![1]),
        (ABE_REISSUE_KEYSPACE, bucket_id.to_bytes().to_vec(), vec![1]),
        (ABE_REKEY_KEYSPACE, bucket_id.to_bytes().to_vec(), vec![1]),
    ];
    for (key_space, key, value) in rows.clone() {
        storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
    }

    drive(DeleteBucketOperation::new(bucket.clone()), &driver_ctx)
        .await
        .unwrap();

    // Every row of the bucket goes; the keys of another bucket stay.
    for (index, (key_space, key, _)) in rows.into_iter().enumerate() {
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space,
                key: key.into(),
                txn_id: None,
            })
            .await
        else {
            panic!("missing read result");
        };
        assert_eq!(value.is_some(), index == 2, "row {index} of {key_space}");
    }
}

// A bucket created again under the name goes on with no change, move or check of this one.
#[tokio::test]
async fn removes_bucket_jobs() {
    use aruna_runner::testing::write_value;

    let context = aruna_runner::testing::test_context(storage::memory::MemoryStorage::open());
    let info = BucketInfo {
        group_id: Ulid::from_bytes([6; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let create = CreateBucketOperation::new("bucket-a".to_string(), info);
    drive(create, &context).await.unwrap();
    let spaces = [
        TRANSITION_KEYSPACE,
        TRANSITION_QUEUE_KEYSPACE,
        COMPRESSION_MIGRATION_KEYSPACE,
        COMPRESSION_QUEUE_KEYSPACE,
        STORAGE_CHECK_KEYSPACE,
        CHECK_QUEUE_KEYSPACE,
    ];
    let storage = &context.storage_handle;
    for name in ["bucket-a", "bucket-b"] {
        for space in spaces {
            write_value(storage, space, name.as_bytes().to_vec(), vec![1]).await;
        }
    }
    let delete = DeleteBucketOperation::new("bucket-a".to_string());
    drive(delete, &context).await.unwrap();
    for space in spaces {
        let read = StorageEffect::Iter {
            key_space: space,
            prefix: None,
            start: None,
            limit: 10,
            txn_id: None,
        };
        let Event::Storage(StorageEvent::IterResult { values, .. }) =
            storage.send_storage_effect(read).await
        else {
            panic!("missing rows of {space}");
        };
        let left: Vec<&[u8]> = values.iter().map(|(key, _)| key.as_ref()).collect();
        assert_eq!(left, [b"bucket-b"], "{space}");
    }
}

#[tokio::test]
async fn removes_table_rows() {
    // A table bucket's namespace markers and retirement rows go with it; another bucket whose
    // name extends this one keeps its own.
    use aruna_core::structs::storage::table_bucket::{namespace_marker, retirement_key};
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext::storage_only(storage_handle.clone());
    let info = BucketInfo {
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
    let create = CreateBucketOperation::new("lake".to_string(), info.clone()).as_table();
    drive(create, &driver_ctx).await.unwrap();
    let index = aruna_core::structs::storage::table_bucket::group_key(info.group_id, "lake");
    let rows = [
        (TABLE_MARKER_KEYSPACE, namespace_marker("lake", "ns")),
        (
            TABLE_RETIREMENT_KEYSPACE,
            retirement_key(("lake", "ns", "t"), 1, [1; 16]),
        ),
        (TABLE_GROUP_KEYSPACE, index),
        (TABLE_MARKER_KEYSPACE, namespace_marker("lake2", "ns")),
        (
            TABLE_RETIREMENT_KEYSPACE,
            retirement_key(("lake2", "ns", "t"), 1, [1; 16]),
        ),
    ];
    for (key_space, key) in rows.clone() {
        storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: key.into(),
                value: vec![1].into(),
                txn_id: None,
            })
            .await;
    }

    drive(DeleteBucketOperation::new("lake".to_string()), &driver_ctx)
        .await
        .unwrap();

    for (index, (key_space, key)) in rows.into_iter().enumerate() {
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space,
                key: key.into(),
                txn_id: None,
            })
            .await
        else {
            panic!("missing read result");
        };
        assert_eq!(value.is_some(), index >= 3, "row {index} of {key_space}");
    }
}

#[test]
fn commit_locks_keys() {
    let mut operation = DeleteBucketOperation::new("bucket".to_string());
    let bucket_id = Ulid::generate();
    operation.bucket_id = Some(bucket_id);
    let Ok(Next::Then { calls, .. }) = operation.deleted() else {
        panic!("expected the end of the delete");
    };
    let lock = IoCall::from(Effect::blob(BlobEffect::LockKey {
        bucket_id,
        session: None,
    }));
    assert!(calls.contains(&lock), "{calls:?}");
}

#[tokio::test]
async fn removes_replication_config() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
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

    let bucket = "bucket-a".to_string();
    drive(
        CreateBucketOperation::new(
            bucket.clone(),
            BucketInfo {
                group_id: Ulid::generate(),
                created_at: SystemTime::now(),
                created_by: aruna_core::user::id::UserId::nil(RealmId::from_bytes([0u8; 32])),
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            },
        ),
        &driver_ctx,
    )
    .await
    .unwrap();

    drive(DeleteBucketOperation::new(bucket.clone()), &driver_ctx)
        .await
        .unwrap();

    let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: S3_BUCKET_KEYSPACE,
            key: bucket.clone().into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing bucket read result");
    };
    assert!(value.is_none());
}

#[tokio::test]
async fn deletes_sync_records() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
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
    let bucket = "ws-temporary".to_string();
    drive(
        CreateBucketOperation::new(
            bucket.clone(),
            BucketInfo {
                group_id: Ulid::generate(),
                created_at: SystemTime::now(),
                created_by: Default::default(),
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            },
        ),
        &driver_ctx,
    )
    .await
    .unwrap();
    let realm_id = RealmId::from_bytes([7; 32]);
    let local_node = iroh::SecretKey::from_bytes(&[8; 32]).public();
    let remote_node = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let creator = aruna_core::user::id::UserId::nil(realm_id);
    let relationships = [
        SyncRelationship {
            id: Ulid::from(1u128),
            source: ArunaArn::s3_bucket(realm_id, local_node, &bucket).unwrap(),
            target: ArunaArn::s3_bucket(realm_id, remote_node, "target").unwrap(),
            mode: SyncMode::Continuous,
            reference_handling: Default::default(),
            reference_serving: false,
            replicate_deletes: true,
            created_by: creator,
            created_at: SystemTime::UNIX_EPOCH,
            state: SyncState::Enabled,
            status: SyncStatusSnapshot::default(),
        },
        SyncRelationship {
            id: Ulid::from(2u128),
            source: ArunaArn::s3_bucket(realm_id, remote_node, "source").unwrap(),
            target: ArunaArn::s3_bucket(realm_id, local_node, &bucket).unwrap(),
            mode: SyncMode::Continuous,
            reference_handling: Default::default(),
            reference_serving: false,
            replicate_deletes: true,
            created_by: creator,
            created_at: SystemTime::UNIX_EPOCH,
            state: SyncState::Enabled,
            status: SyncStatusSnapshot::default(),
        },
    ];
    let keys = [
        (
            RELATIONSHIP_OUT_KEYSPACE,
            sync_relationship_key(&bucket, relationships[0].id),
            relationships[0].to_bytes().unwrap(),
        ),
        (
            RELATIONSHIP_IN_KEYSPACE,
            sync_relationship_key(&bucket, relationships[1].id),
            relationships[1].to_bytes().unwrap(),
        ),
    ];
    for (key_space, key, value) in &keys {
        storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: key.clone().into(),
                value: value.clone().into(),
                txn_id: None,
            })
            .await;
    }

    drive(DeleteBucketOperation::new(bucket), &driver_ctx)
        .await
        .unwrap();

    for (key_space, key, _) in keys {
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space,
                key: key.into(),
                txn_id: None,
            })
            .await
        else {
            panic!("missing sync relationship read result");
        };
        assert!(value.is_none());
    }
    for relationship in relationships {
        let Event::Storage(StorageEvent::ReadResult { value, .. }) = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space: MIRROR_REPAIR_KEYSPACE,
                key: relationship.id.to_bytes().to_vec().into(),
                txn_id: None,
            })
            .await
        else {
            panic!("missing sync mirror repair read result");
        };
        assert!(value.is_some());
    }
}

#[tokio::test]
async fn nonempty_bucket_rejected() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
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

    let bucket = "bucket-a".to_string();
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: bucket.clone().into(),
            value: BucketInfo {
                group_id: Ulid::generate(),
                created_at: SystemTime::now(),
                created_by: Default::default(),
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            }
            .to_bytes()
            .unwrap()
            .into(),
            txn_id: None,
        })
        .await;

    let version_id = Ulid::generate();
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_HEAD_KEYSPACE,
            key: BlobHeadKey::new(&bucket, "key").to_bytes().unwrap().into(),
            value: CurrentVersionPointer::new(version_id)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new(&bucket, "key", version_id)
                .to_bytes()
                .unwrap()
                .into(),
            value: BlobVersion::deleted(SystemTime::now(), Default::default())
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await;

    let result = drive(DeleteBucketOperation::new(bucket), &driver_ctx).await;
    assert_eq!(result.unwrap_err(), DeleteBucketError::NotEmpty);
}

#[tokio::test]
async fn versioned_bucket_rejected() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let driver_ctx = DriverContext {
        storage_handle: storage_handle.clone(),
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

    let bucket = "bucket-a".to_string();
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: bucket.clone().into(),
            value: BucketInfo {
                group_id: Ulid::generate(),
                created_at: SystemTime::now(),
                created_by: Default::default(),
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            }
            .to_bytes()
            .unwrap()
            .into(),
            txn_id: None,
        })
        .await;
    let _ = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new(&bucket, "deleted-key", Ulid::generate())
                .to_bytes()
                .unwrap()
                .into(),
            value: BlobVersion::deleted(SystemTime::now(), Default::default())
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await;

    let result = drive(DeleteBucketOperation::new(bucket), &driver_ctx).await;
    assert_eq!(result.unwrap_err(), DeleteBucketError::NotEmpty);
}
