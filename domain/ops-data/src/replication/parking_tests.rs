//! Tests parking replication jobs on locked source keys and waking them on unlock.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::blob::unlocked::KeyUnlockedOperation;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::test_context;
use aruna_storage::storage::handle::StorageHandle;

async fn next_blob_timer(storage: &StorageHandle) -> Result<Option<Duration>, BlobQueueError> {
    let context = test_context(storage.clone());
    drive(NextTimerOperation::new(), &context).await
}

async fn process_transitions(
    context: &aruna_runner::driver::DriverContext,
) -> Result<Option<Duration>, String> {
    let process =
        crate::blob::migration::queue::ProcessTransitionsOperation::new(context.node_and_realm());
    aruna_runner::driver::drive(process, context)
        .await
        .map_err(|error| error.to_string())
}

/// Parks through the operation at the current time, as the drain does.
async fn park_job(
    context: &DriverContext,
    job_key: Vec<u8>,
    job: &BlobJobRecord,
    keys: &[BucketKeyRef],
) -> Result<Option<u64>, BlobQueueError> {
    let now_ms = aruna_core::time::unix_timestamp_millis();
    let park = ParkJobOperation::new(job_key, job.clone(), keys.to_vec(), now_ms);
    drive(park, context).await
}

/// Sends one storage effect and keeps only its error.
async fn run(storage: &StorageHandle, effect: StorageEffect) -> Result<(), StorageError> {
    match storage.send_storage_effect(effect).await {
        Event::Storage(StorageEvent::Error { error }) => Err(error),
        _ => Ok(()),
    }
}
use crate::replication::drain::NextTimerOperation;
use aruna_core::compute::{SecretBytes, SharedSecret};
use aruna_core::effects::{BlobEffect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{BlobEvent, StorageEvent};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::encryption::{EncryptionMode, public_key_of};
use aruna_core::structs::storage::format::{PithosLayout, StoredFormat};
use aruna_core::structs::storage::replication_queue::ReplicationMode;
use aruna_core::structs::storage::replication_queue::blob_job_key;
use aruna_core::structs::storage::replication_queue::{ReplicateScopeInput, ReplicateScopeTarget};
use aruna_core::types::TxnId;
use aruna_core::user::id::UserId;
use aruna_storage::scan::iter_prefix_page;
use std::time::SystemTime;
use tempfile::TempDir;

/// A node with a blob adapter, so key states are real.
async fn keyed_context() -> (TempDir, DriverContext) {
    use aruna_core::structs::storage::blob::{Backend, BackendConfig};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let blob_root = format!("{root}/blobstore");
    std::fs::create_dir_all(&blob_root).unwrap();
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let net = aruna_p2p::NetHandle::new(aruna_runner::testing::local_net(), storage.clone())
        .await
        .unwrap();
    let config = BackendConfig {
        backend_type: Backend::FileSystem,
        bucket_prefix: Some("aruna_".to_string()),
        max_bucket_size: Some(100_000),
        multipart_bucket: Some("multipart".to_string()),
        root: blob_root,
        service_config: std::collections::HashMap::new(),
        timeouts: Default::default(),
    };
    let blob = aruna_blob::blob::BlobHandler::new(config, storage.clone(), net.clone())
        .await
        .unwrap();
    let mut context = test_context(storage);
    context.net_handle = Some(net);
    context.blob_handle = Some(blob);
    (dir, context)
}

async fn unlock(context: &DriverContext, key: BucketKeyRef) {
    let private = [9u8; 32];
    let public_key = public_key_of(&SecretBytes::new(private.to_vec())).unwrap();
    let blob = context.blob_handle.as_ref().unwrap();
    let prepare = BlobEffect::PrepareKey {
        key,
        public_key,
        private_key: SharedSecret::new(SecretBytes::new(private.to_vec())),
        duration: None,
        max: None,
    };
    let Ok(BlobEvent::KeyPrepared { ticket }) = blob.send_blob_effect(prepare).await.into_blob()
    else {
        panic!("the key is prepared")
    };
    let activated = blob
        .send_blob_effect(BlobEffect::ActivateKey { ticket })
        .await;
    assert!(matches!(
        activated.as_blob(),
        Some(BlobEvent::KeyActivated { .. })
    ));
}

fn job(relationship_id: Ulid) -> BlobJobRecord {
    let realm_id = RealmId::from_bytes([2; 32]);
    let input = ReplicateScopeInput {
        bucket: "source".to_string(),
        target: ReplicateScopeTarget::Bucket,
        target_node_id: iroh::SecretKey::from_bytes(&[3; 32]).public(),
        auth_context: AuthContext {
            user_id: UserId::nil(realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        },
        replicate_delete_markers: false,
        mode: ReplicationMode::OnDemand,
    };
    BlobJobRecord::new_relationship(input, None, relationship_id, 1_000, Ulid::generate())
}

async fn store(storage: &StorageHandle, job: &BlobJobRecord) -> Vec<u8> {
    let key = blob_job_key(job).unwrap().to_vec();
    let write = StorageEffect::Write {
        key_space: REPLICATION_JOB_KEYSPACE,
        key: key.clone().into(),
        value: job.to_bytes().unwrap().into(),
        txn_id: None,
    };
    run(storage, write).await.unwrap();
    key
}

async fn source(context: &DriverContext, key: BucketKeyRef) -> BackendLocation {
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(key.bucket_id),
        key_generation: key.generation,
        ..Default::default()
    };
    let record = BucketKeyRecord::new(key, Ulid::from_parts(1, key.generation.into()), [9; 32], 0);
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tmp".to_string(),
        storage_bucket: "source".to_string(),
        backend_path: "object".to_string(),
        ulid: Ulid::from_parts(2, key.generation.into()),
        format: StoredFormat::pithos(
            PithosLayout {
                stored_size: 99,
                metadata_digest: [key.generation as u8; 32],
                storage_generation: key.generation,
            },
            key,
        ),
        created_by: job(Ulid::nil()).input.auth_context.user_id,
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 42,
        hashes: std::collections::HashMap::from([("blake3".to_string(), vec![4; 32])]),
    };
    let version = BlobVersion::materialized(
        [4; 32],
        location.backend.clone(),
        location.format.encoding(),
        location.created_at,
        location.created_by,
        None,
    );
    for (space, row, value) in [
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            b"source".to_vec(),
            settings.to_bytes().unwrap(),
        ),
        (
            BUCKET_KEY_KEYSPACE,
            key.key().to_vec(),
            record.to_bytes().unwrap(),
        ),
        (
            BLOB_LOCATIONS_KEYSPACE,
            location.location_key().unwrap().to_bytes(),
            location.to_bytes().unwrap(),
        ),
        (
            BLOB_VERSIONS_KEYSPACE,
            VersionKey::new("source", "object", Ulid::from_parts(3, 3))
                .to_bytes()
                .unwrap(),
            version.to_bytes().unwrap(),
        ),
    ] {
        run(
            &context.storage_handle,
            StorageEffect::Write {
                key_space: space,
                key: row.into(),
                value: value.into(),
                txn_id: None,
            },
        )
        .await
        .unwrap();
    }
    location
}

#[tokio::test]
async fn rotated_copy_retries() {
    for state in [KeyState::Retiring, KeyState::Retired] {
        let (_dir, context) = keyed_context().await;
        let storage = &context.storage_handle;
        let old = BucketKeyRef::new(Ulid::from_parts(9, 9), 1);
        let location = source(&context, old).await;
        let Event::Storage(StorageEvent::ReadResult {
            value: Some(captured),
            ..
        }) = storage
            .send_storage_effect(StorageEffect::Read {
                key_space: BLOB_LOCATIONS_KEYSPACE,
                key: location.location_key().unwrap().to_bytes().into(),
                txn_id: None,
            })
            .await
        else {
            panic!("source location not read");
        };
        let captured = BackendLocation::from_bytes(&captured).unwrap();
        source(&context, BucketKeyRef::new(old.bucket_id, 2)).await;
        let mut old_record = BucketKeyRecord::new(old, Ulid::from_parts(1, 1), [9; 32], 0);
        old_record.state = state;
        run(
            storage,
            StorageEffect::Write {
                key_space: BUCKET_KEY_KEYSPACE,
                key: old.key().into(),
                value: old_record.to_bytes().unwrap().into(),
                txn_id: None,
            },
        )
        .await
        .unwrap();
        let admission = context
            .blob_handle
            .as_ref()
            .unwrap()
            .send_blob_effect(BlobEffect::AdmitRead {
                key: old,
                archive: aruna_core::structs::storage::blob::ArchiveKey::of(&captured),
            })
            .await;
        assert!(matches!(
            admission.as_blob(),
            Some(BlobEvent::Error(aruna_core::errors::BlobError::BucketKey(
                aruna_core::structs::storage::encryption::BucketKeyError::Locked(_)
            )))
        ));
        let mut record = job(Ulid::from_parts(10, 10));
        record.input.target = ReplicateScopeTarget::Version {
            key: "object".to_string(),
            version_id: Ulid::from_parts(3, 3),
        };
        record.attempts = 2;
        let row = store(storage, &record).await;
        let due = park_job(&context, row.clone(), &record, &[old])
            .await
            .unwrap();
        let stored = read_job(storage, &row, None).await.unwrap().unwrap();
        assert_eq!(due, Some(stored.due_at_ms));
        assert_ne!(stored.due_at_ms, PARKED_DUE);
        assert_eq!(stored.attempts, record.attempts);
        assert_eq!(stored.last_error, record.last_error);
        assert_eq!(
            drive(
                AwaitingJobsOperation::new(Ulid::from_parts(10, 10)),
                &context
            )
            .await
            .unwrap(),
            0
        );
        assert!(next_blob_timer(storage).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn parking_fences_rotation() {
    let (_dir, storage) = aruna_test_harness::s3::test_storage();
    let context = test_context(storage.clone());
    let old = BucketKeyRef::new(Ulid::from_parts(11, 11), 1);
    source(&context, old).await;
    let record = job(Ulid::from_parts(12, 12));
    let row = store(&storage, &record).await;
    let started = StorageEffect::StartTransaction { read: false };
    let Event::Storage(StorageEvent::TransactionStarted { txn_id }) =
        storage.send_storage_effect(started).await
    else {
        panic!("the transaction starts")
    };
    // The parking reads of the key rows join the transaction, so a rotation conflicts.
    let reads = vec![
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            record.input.bucket.as_bytes().into(),
        ),
        (BUCKET_KEY_KEYSPACE, old.key().into()),
    ];
    let read = StorageEffect::BatchRead {
        reads,
        txn_id: Some(txn_id),
    };
    assert!(matches!(
        storage.send_storage_effect(read).await,
        Event::Storage(StorageEvent::BatchReadResult { .. })
    ));
    source(&context, BucketKeyRef::new(old.bucket_id, 2)).await;
    let mut parked = record;
    parked.due_at_ms = PARKED_DUE;
    run(
        &storage,
        StorageEffect::Write {
            key_space: REPLICATION_JOB_KEYSPACE,
            key: row.clone().into(),
            value: parked.to_bytes().unwrap().into(),
            txn_id: Some(txn_id),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        run(&storage, StorageEffect::CommitTransaction { txn_id }).await,
        Err(StorageError::TransactionConflict)
    );
    assert_ne!(
        read_job(&storage, &row, None)
            .await
            .unwrap()
            .unwrap()
            .due_at_ms,
        PARKED_DUE
    );
}

#[tokio::test]
async fn parked_job_wakes() {
    // A locked source parks the job without an attempt; the unlock makes it due again.
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let context = test_context(storage.clone());
    let relationship = Ulid::from_parts(5, 5);
    let mut record = job(relationship);
    record.attempts = 2;
    let key = store(&storage, &record).await;
    let locked = BucketKeyRef::new(Ulid::from_parts(6, 6), 1);
    source(&context, locked).await;

    let due = park_job(&context, key.clone(), &record, &[locked])
        .await
        .unwrap();
    assert_eq!(due, None);
    let parked = read_job(&storage, &key, None).await.unwrap().unwrap();
    assert_eq!(parked.due_at_ms, PARKED_DUE);
    assert_eq!(parked.attempts, 2);
    assert_eq!(parked.last_error, None);
    assert_eq!(parked.job_id, record.job_id);
    assert_eq!(
        drive(AwaitingJobsOperation::new(relationship), &context)
            .await
            .unwrap(),
        1
    );
    // The drain neither runs a parked job nor times a wake for it.
    assert_eq!(next_blob_timer(&storage).await.unwrap(), None);

    // Another key's unlock leaves it parked.
    let other = BucketKeyRef::new(locked.bucket_id, 2);
    assert_eq!(
        drive(WakeParkedOperation::new(other, 5_000), &context)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        drive(WakeParkedOperation::new(locked, 5_000), &context)
            .await
            .unwrap(),
        1
    );
    let woken = read_job(&storage, &key, None).await.unwrap().unwrap();
    assert_eq!(woken.due_at_ms, 5_000);
    assert_eq!((woken.attempts, woken.job_id), (2, record.job_id));
    assert_eq!(
        drive(AwaitingJobsOperation::new(relationship), &context)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        drive(WakeParkedOperation::new(locked, 6_000), &context)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn newer_job_stays() {
    // The job was asked for again, or removed, while it ran: parking must not undo either.
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let context = test_context(storage.clone());
    let ran = job(Ulid::from_parts(5, 5));
    let key = store(&storage, &ran).await;
    let locked = BucketKeyRef::new(Ulid::from_parts(6, 6), 1);
    source(&context, locked).await;
    let mut newer = ran.clone();
    newer.due_at_ms += 7;
    store(&storage, &newer).await;

    let due = park_job(&context, key.clone(), &ran, &[locked]).await;
    assert!(due.unwrap().is_some());
    let kept = read_job(&storage, &key, None).await.unwrap();
    assert_eq!(kept, Some(newer));

    let remove = StorageEffect::Delete {
        key_space: REPLICATION_JOB_KEYSPACE,
        key: key.clone().into(),
        txn_id: None,
    };
    run(&storage, remove).await.unwrap();
    let due = park_job(&context, key.clone(), &ran, &[locked]).await;
    assert!(due.unwrap().is_some());
    assert_eq!(read_job(&storage, &key, None).await.unwrap(), None);
}

#[tokio::test]
async fn plain_archive_waits() {
    let (_dir, storage) = aruna_test_harness::s3::test_storage();
    let context = test_context(storage.clone());
    let key = BucketKeyRef::new(Ulid::from_parts(13, 13), 1);
    let mut location = source(&context, key).await;
    location.format = StoredFormat::default();
    let version = BlobVersion::materialized(
        [4; 32],
        location.backend.clone(),
        location.format.encoding(),
        location.created_at,
        location.created_by,
        None,
    );
    for (space, row, value) in [
        (
            BLOB_LOCATIONS_KEYSPACE,
            location.location_key().unwrap().to_bytes(),
            location.to_bytes().unwrap(),
        ),
        (
            BLOB_VERSIONS_KEYSPACE,
            VersionKey::new("source", "object", Ulid::from_parts(3, 3))
                .to_bytes()
                .unwrap(),
            version.to_bytes().unwrap(),
        ),
    ] {
        run(
            &storage,
            StorageEffect::Write {
                key_space: space,
                key: row.into(),
                value: value.into(),
                txn_id: None,
            },
        )
        .await
        .unwrap();
    }
    let record = job(Ulid::from_parts(14, 14));
    let row = store(&storage, &record).await;
    assert_eq!(
        park_job(&context, row.clone(), &record, &[key])
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        read_job(&storage, &row, None)
            .await
            .unwrap()
            .unwrap()
            .due_at_ms,
        PARKED_DUE
    );
}

#[tokio::test]
async fn unlock_before_park() {
    // The unlock ran before the wait row existed: the recheck after parking wakes the job.
    let (_dir, context) = keyed_context().await;
    let storage = context.storage_handle.clone();
    let record = job(Ulid::from_parts(7, 7));
    let key = store(&storage, &record).await;
    let unlocked = BucketKeyRef::new(Ulid::from_parts(8, 8), 1);
    source(&context, unlocked).await;
    unlock(&context, unlocked).await;
    assert_eq!(
        drive(WakeParkedOperation::new(unlocked, 1), &context)
            .await
            .unwrap(),
        0
    );

    let due = park_job(&context, key.clone(), &record, &[unlocked])
        .await
        .unwrap();

    let woken = read_job(&storage, &key, None).await.unwrap().unwrap();
    assert_eq!(due, Some(woken.due_at_ms));
    assert_ne!(woken.due_at_ms, PARKED_DUE);
    assert_eq!(
        drive(AwaitingJobsOperation::new(Ulid::from_parts(7, 7)), &context)
            .await
            .unwrap(),
        0
    );
}

async fn retiring_wait(mode: EncryptionMode) {
    let (_dir, context) = keyed_context().await;
    let storage = &context.storage_handle;
    let old = BucketKeyRef::new(Ulid::from_parts(15, 15), 1);
    let location = source(&context, old).await;
    let settings = BucketEncryption {
        mode,
        bucket_id: Some(old.bucket_id),
        key_generation: 2,
        ..Default::default()
    };
    let mut retiring = BucketKeyRecord::new(old, Ulid::from_parts(1, 1), [9; 32], 0);
    retiring.state = KeyState::Retiring;
    run(
        storage,
        StorageEffect::BatchWrite {
            writes: vec![
                (
                    BUCKET_ENCRYPTION_KEYSPACE,
                    b"source".to_vec().into(),
                    settings.to_bytes().unwrap().into(),
                ),
                (
                    BUCKET_KEY_KEYSPACE,
                    old.key().into(),
                    retiring.to_bytes().unwrap().into(),
                ),
            ],
            txn_id: None,
        },
    )
    .await
    .unwrap();
    let admission = context
        .blob_handle
        .as_ref()
        .unwrap()
        .send_blob_effect(BlobEffect::AdmitRead {
            key: old,
            archive: aruna_core::structs::storage::blob::ArchiveKey::of(&location),
        })
        .await;
    assert!(matches!(
        admission.as_blob(),
        Some(BlobEvent::Error(aruna_core::errors::BlobError::BucketKey(
            aruna_core::structs::storage::encryption::BucketKeyError::Locked(_)
        )))
    ));
    let mut record = job(Ulid::from_parts(16, 16));
    record.input.target = ReplicateScopeTarget::Version {
        key: "object".to_string(),
        version_id: Ulid::from_parts(3, 3),
    };
    record.attempts = 2;
    record.last_error = Some("previous copy failure".to_string());
    let row = store(storage, &record).await;
    assert_eq!(
        park_job(&context, row.clone(), &record, &[old])
            .await
            .unwrap(),
        None
    );
    let parked = read_job(storage, &row, None).await.unwrap().unwrap();
    assert_eq!(parked.due_at_ms, PARKED_DUE);
    assert_eq!(parked.attempts, record.attempts);
    assert_eq!(parked.last_error, record.last_error);
    let wait = storage
        .send_storage_effect(StorageEffect::Read {
            key_space: COPY_WAIT_KEYSPACE,
            key: wait_row(old, &row).into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        wait,
        Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
    ));
    assert_eq!(
        drive(
            AwaitingJobsOperation::new(record.relationship_id.unwrap()),
            &context
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(next_blob_timer(storage).await.unwrap(), None);
    assert_eq!(
        drive(
            WakeParkedOperation::new(BucketKeyRef::new(old.bucket_id, 2), 5_000),
            &context
        )
        .await
        .unwrap(),
        0
    );
    unlock(&context, old).await;
    assert_eq!(
        drive(WakeParkedOperation::new(old, 5_000), &context)
            .await
            .unwrap(),
        1
    );
    let woken = read_job(storage, &row, None).await.unwrap().unwrap();
    assert_eq!(woken.due_at_ms, 5_000);
    assert_eq!(woken.attempts, record.attempts);
    assert_eq!(woken.last_error, record.last_error);
    assert_eq!(
        drive(
            AwaitingJobsOperation::new(record.relationship_id.unwrap()),
            &context
        )
        .await
        .unwrap(),
        0
    );
    assert!(next_blob_timer(storage).await.unwrap().is_some());
}

#[tokio::test]
async fn rotation_key_waits() {
    retiring_wait(EncryptionMode::VaultLocked).await;
}

#[tokio::test]
async fn decrypt_key_waits() {
    retiring_wait(EncryptionMode::Off).await;
}

#[tokio::test]
async fn retirement_wakes_copy() {
    use aruna_core::keyspaces::{TRANSITION_KEYSPACE, TRANSITION_QUEUE_KEYSPACE};
    use aruna_core::structs::storage::encryption::SealPlan;
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::transition::{
        EncryptionTransition, TransitionKind, TransitionState, TransitionTarget,
    };

    let (_dir, context) = keyed_context().await;
    let storage = &context.storage_handle;
    let old = BucketKeyRef::new(Ulid::from_parts(17, 17), 1);
    source(&context, old).await;
    unlock(&context, old).await;
    assert_eq!(
        drive(WakeParkedOperation::new(old, 1), &context)
            .await
            .unwrap(),
        0
    );
    let record = job(Ulid::from_parts(18, 18));
    let row = store(storage, &record).await;
    let (proxy, receivers) = StorageHandle::new();
    let (read_tx, read_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let direct = storage.clone();
    let actor = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut read_tx = Some(read_tx);
        while let Ok((effect, response, _span, _queued, _in_flight)) = receivers.foreground.recv() {
            // The recheck reads the location rows of a page in one batch, outside the
            // transaction.
            let gated = read_tx.is_some()
                && matches!(&effect, StorageEffect::BatchRead { reads, txn_id: None }
                    if reads.iter().any(|(space, _)| *space == BLOB_LOCATIONS_KEYSPACE));
            let Event::Storage(event) = runtime.block_on(direct.send_storage_effect(effect)) else {
                panic!("expected a storage event");
            };
            if gated {
                assert!(matches!(
                    &event,
                    StorageEvent::BatchReadResult { values }
                        if values.iter().any(|(_, value)| value.is_some())
                ));
                read_tx.take().unwrap().send(()).unwrap();
                release_rx.recv().unwrap();
            }
            assert!(response.send(event));
        }
    });
    let mut parking = context.clone();
    parking.storage_handle = proxy;
    let parked_row = row.clone();
    let parked_record = record.clone();
    let task =
        tokio::spawn(async move { park_job(&parking, parked_row, &parked_record, &[old]).await });
    read_rx.await.unwrap();
    assert_eq!(
        read_job(storage, &row, None)
            .await
            .unwrap()
            .unwrap()
            .due_at_ms,
        PARKED_DUE
    );

    // The source read saw generation 1; retirement finishes before the registry recheck.
    let new = BucketKeyRef::new(old.bucket_id, 2);
    source(&context, new).await;
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: Some(SealPlan {
            key: new,
            public_key: [9; 32],
            cipher: Default::default(),
            block_keys: Default::default(),
            storage_generation: 2,
        }),
    };
    let mut transition = EncryptionTransition::new(TransitionKind::Rotate, Some(old), target, 2, 1);
    transition.state = TransitionState::Cleanup;
    run(
        storage,
        StorageEffect::BatchWrite {
            writes: vec![
                (
                    TRANSITION_KEYSPACE,
                    b"source".to_vec().into(),
                    transition.to_bytes().unwrap().into(),
                ),
                (
                    TRANSITION_QUEUE_KEYSPACE,
                    b"source".to_vec().into(),
                    Vec::new().into(),
                ),
            ],
            txn_id: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(process_transitions(&context).await.unwrap(), None);
    assert!(
        !drive(KeyUnlockedOperation::new(old), &context)
            .await
            .unwrap()
    );
    release_tx.send(()).unwrap();
    assert_eq!(task.await.unwrap().unwrap(), None);
    actor.join().unwrap();
    let woken = read_job(storage, &row, None).await.unwrap().unwrap();
    assert_ne!(woken.due_at_ms, PARKED_DUE);
    assert_eq!(woken.attempts, record.attempts);
    assert_eq!(woken.last_error, record.last_error);
    assert_eq!(
        drive(
            AwaitingJobsOperation::new(record.relationship_id.unwrap()),
            &context
        )
        .await
        .unwrap(),
        0
    );
    assert!(next_blob_timer(storage).await.unwrap().is_some());
}

#[tokio::test]
async fn retirement_wake_recovers() {
    use aruna_core::keyspaces::{TRANSITION_KEYSPACE, TRANSITION_QUEUE_KEYSPACE};
    use aruna_core::structs::storage::encryption::SealPlan;
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::transition::{
        EncryptionTransition, TransitionKind, TransitionState, TransitionTarget,
    };
    use aruna_core::task::TaskKey;

    struct DrainObserver(tokio::sync::mpsc::UnboundedSender<TaskKey>);

    #[async_trait::async_trait]
    impl aruna_scheduler::InboundTaskHandler for DrainObserver {
        async fn handle_timer(&self, key: TaskKey) {
            self.0.send(key).unwrap();
        }
    }

    for (failed_page, job_count) in [(1, WAIT_PAGE + 1), (2, WAIT_PAGE + 1), (2, WAIT_PAGE)] {
        let mut context = test_context(aruna_storage::storage::memory::MemoryStorage::open());
        let tasks = aruna_scheduler::TaskHandle::new();
        let (scheduled, mut drains) = tokio::sync::mpsc::unbounded_channel();
        tasks
            .set_inbound_handler(std::sync::Arc::new(DrainObserver(scheduled)))
            .await;
        context.task_handle = Some(tasks.clone());
        let storage = &context.storage_handle;
        let old = BucketKeyRef::new(Ulid::from_parts(19, 19), 1);
        source(&context, old).await;
        let mut jobs = Vec::new();
        let mut writes = Vec::new();
        for index in 0..job_count {
            let mut record = job(Ulid::from_parts(20, index as u128));
            record.due_at_ms = PARKED_DUE;
            record.attempts = 2;
            record.last_error = Some("previous copy failure".to_string());
            let row = blob_job_key(&record).unwrap().to_vec();
            writes.push((
                REPLICATION_JOB_KEYSPACE,
                row.clone().into(),
                record.to_bytes().unwrap().into(),
            ));
            writes.push((
                COPY_WAIT_KEYSPACE,
                wait_row(old, &row).into(),
                postcard::to_allocvec(&record.relationship_id)
                    .unwrap()
                    .into(),
            ));
            jobs.push((row, record));
        }
        let new = BucketKeyRef::new(old.bucket_id, 2);
        source(&context, new).await;
        let target = TransitionTarget {
            compression: Compression::Off,
            plan: Some(SealPlan {
                key: new,
                public_key: [9; 32],
                cipher: Default::default(),
                block_keys: Default::default(),
                storage_generation: 2,
            }),
        };
        let mut transition =
            EncryptionTransition::new(TransitionKind::Rotate, Some(old), target, 2, 1);
        transition.state = TransitionState::Cleanup;
        writes.extend([
            (
                TRANSITION_KEYSPACE,
                b"source".to_vec().into(),
                transition.to_bytes().unwrap().into(),
            ),
            (
                TRANSITION_QUEUE_KEYSPACE,
                b"source".to_vec().into(),
                Vec::new().into(),
            ),
        ]);
        run(
            storage,
            StorageEffect::BatchWrite {
                writes,
                txn_id: None,
            },
        )
        .await
        .unwrap();

        let (proxy, receivers) = StorageHandle::new();
        let direct = storage.clone();
        let actor = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut page = 0;
            while let Ok((effect, response, _span, _queued, _in_flight)) =
                receivers.foreground.recv()
            {
                if let StorageEffect::Write {
                    key_space, value, ..
                } = &effect
                    && *key_space == TRANSITION_KEYSPACE
                    && EncryptionTransition::from_bytes(value)
                        .unwrap()
                        .finished_at_ms
                        .is_some()
                {
                    let drain = runtime.block_on(async {
                        tokio::time::timeout(std::time::Duration::from_secs(300), drains.recv())
                            .await
                            .unwrap()
                    });
                    assert_eq!(drain, Some(TaskKey::DrainReplicationQueue));
                }
                let wake_scan = matches!(&effect, StorageEffect::Iter { key_space, .. }
                    if *key_space == COPY_WAIT_KEYSPACE);
                if wake_scan {
                    page += 1;
                }
                let event = if wake_scan && page == failed_page {
                    StorageEvent::Error {
                        error: StorageError::ReadError("injected retirement wake".to_string()),
                    }
                } else {
                    let Event::Storage(event) =
                        runtime.block_on(direct.send_storage_effect(effect))
                    else {
                        panic!("expected a storage event")
                    };
                    event
                };
                assert!(response.send(event));
            }
        });
        let mut interrupted = context.clone();
        interrupted.storage_handle = proxy;
        let error = process_transitions(&interrupted).await.unwrap_err();
        assert!(error.contains("injected retirement wake"));

        let mut parked = 0;
        for (row, original) in &jobs {
            let record = read_job(storage, row, None).await.unwrap().unwrap();
            parked += usize::from(record.due_at_ms == PARKED_DUE);
            assert_eq!(record.attempts, original.attempts);
            assert_eq!(record.last_error, original.last_error);
        }
        assert_eq!(parked, job_count - (failed_page - 1) * WAIT_PAGE);
        let Event::Storage(StorageEvent::ReadResult {
            value: Some(value), ..
        }) = storage
            .send_storage_effect(StorageEffect::Read {
                key_space: BUCKET_KEY_KEYSPACE,
                key: old.key().into(),
                txn_id: None,
            })
            .await
        else {
            panic!("source key missing")
        };
        assert_eq!(
            BucketKeyRecord::from_bytes(&value).unwrap().state,
            KeyState::Retired
        );
        let Event::Storage(StorageEvent::ReadResult {
            value: Some(value), ..
        }) = storage
            .send_storage_effect(StorageEffect::Read {
                key_space: TRANSITION_KEYSPACE,
                key: b"source".to_vec().into(),
                txn_id: None,
            })
            .await
        else {
            panic!("transition missing")
        };
        let pending = EncryptionTransition::from_bytes(&value).unwrap();
        assert_eq!(pending.state, TransitionState::Finished);
        assert_eq!(pending.finished_at_ms, None);
        let queued = storage
            .send_storage_effect(StorageEffect::Read {
                key_space: TRANSITION_QUEUE_KEYSPACE,
                key: b"source".to_vec().into(),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            queued,
            Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
        ));
        assert!(
            !drive(KeyUnlockedOperation::new(old), &context)
                .await
                .unwrap()
        );

        let mut unavailable = interrupted.clone();
        unavailable.task_handle = Some(aruna_scheduler::TaskHandle::inactive());
        let error = process_transitions(&unavailable).await.unwrap_err();
        assert!(error.contains("task scheduler unavailable"));
        drop(unavailable);
        for (space, expected) in [
            (TRANSITION_KEYSPACE, pending.to_bytes().unwrap()),
            (TRANSITION_QUEUE_KEYSPACE, Vec::new()),
        ] {
            let event = storage
                .send_storage_effect(StorageEffect::Read {
                    key_space: space,
                    key: b"source".to_vec().into(),
                    txn_id: None,
                })
                .await;
            assert!(matches!(
                event,
                Event::Storage(StorageEvent::ReadResult { value: Some(value), .. })
                    if value.as_ref() == expected.as_slice()
            ));
        }
        assert_eq!(process_transitions(&interrupted).await.unwrap(), None);
        drop(interrupted);
        actor.join().unwrap();
        for (row, original) in &jobs {
            let record = read_job(storage, row, None).await.unwrap().unwrap();
            assert_ne!(record.due_at_ms, PARKED_DUE);
            assert_eq!(record.attempts, original.attempts);
            assert_eq!(record.last_error, original.last_error);
        }
        let (waits, _) = iter_prefix_page(
            storage,
            COPY_WAIT_KEYSPACE,
            Some(old.key().into()),
            None,
            WAIT_PAGE,
            None,
        )
        .await
        .unwrap();
        assert!(waits.is_empty());
        let queued = storage
            .send_storage_effect(StorageEffect::Read {
                key_space: TRANSITION_QUEUE_KEYSPACE,
                key: b"source".to_vec().into(),
                txn_id: None,
            })
            .await;
        assert!(matches!(
            queued,
            Event::Storage(StorageEvent::ReadResult { value: None, .. })
        ));
        let Event::Storage(StorageEvent::ReadResult {
            value: Some(value), ..
        }) = storage
            .send_storage_effect(StorageEffect::Read {
                key_space: TRANSITION_KEYSPACE,
                key: b"source".to_vec().into(),
                txn_id: None,
            })
            .await
        else {
            panic!("transition missing")
        };
        assert!(
            EncryptionTransition::from_bytes(&value)
                .unwrap()
                .finished_at_ms
                .is_some()
        );
        assert!(next_blob_timer(storage).await.unwrap().is_some());
    }
}

async fn read_job(
    storage: &StorageHandle,
    job_key: &[u8],
    txn_id: Option<TxnId>,
) -> Result<Option<BlobJobRecord>, BlobQueueError> {
    let read = StorageEffect::Read {
        key_space: REPLICATION_JOB_KEYSPACE,
        key: job_key.to_vec().into(),
        txn_id,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value
            .map(|value| BlobJobRecord::from_bytes(&value))
            .transpose()
            .map_err(Into::into),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(BlobQueueError::UnexpectedEvent(other.label().to_string())),
    }
}

mod transitions {
    use super::*;
    use aruna_core::calls::{ChildOutcome, IoError};

    fn key() -> BucketKeyRef {
        BucketKeyRef::new(Ulid::from_parts(3, 3), 1)
    }

    fn wait() -> Vec<u8> {
        wait_row(key(), b"job")
    }

    fn parked() -> BlobJobRecord {
        let mut record = job(Ulid::from_parts(1, 1));
        record.due_at_ms = PARKED_DUE;
        record
    }

    fn job_value(record: Option<&BlobJobRecord>) -> IoResult {
        IoResult::Values(vec![record.map(|record| record.to_bytes().unwrap().into())])
    }

    fn delete_wait() -> Result<Next<bool>, BlobQueueError> {
        let row = (COPY_WAIT_KEYSPACE, wait().into());
        Ok(Next::Call(IoCall::Delete(vec![row])))
    }

    #[test]
    fn wakes_parked_job() {
        let mut operation = WakeJobOperation::new(wait(), 7);
        assert_eq!(operation.transaction(), TransactionMode::Write);
        let parked = parked();
        let mut woken = parked.clone();
        woken.due_at_ms = 7;
        let read = IoCall::Read(vec![(REPLICATION_JOB_KEYSPACE, b"job".to_vec().into())]);
        assert_eq!(operation.first(), Ok(Next::Call(read)));
        let write = IoCall::Write(vec![(
            REPLICATION_JOB_KEYSPACE,
            b"job".to_vec().into(),
            woken.to_bytes().unwrap().into(),
        )]);
        assert_eq!(
            operation.next(job_value(Some(&parked))),
            Ok(Next::Call(write))
        );
        assert_eq!(operation.next(IoResult::Done), delete_wait());
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(true)));
    }

    #[test]
    fn stale_job_skipped() {
        let mut due = parked();
        due.due_at_ms = 3;
        for record in [None, Some(&due)] {
            let mut operation = WakeJobOperation::new(wait(), 7);
            let _ = operation.first();
            assert_eq!(operation.next(job_value(record)), delete_wait());
            assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(false)));
        }
        // A row too short to name a job is done without storage.
        let mut short = WakeJobOperation::new(vec![1, 2], 7);
        assert_eq!(short.first(), Ok(Next::Done(false)));
    }

    #[test]
    fn unreadable_job_kept() {
        // A job that does not decode keeps both rows and ends this wake without an error.
        let mut operation = WakeJobOperation::new(wait(), 7);
        let _ = operation.first();
        let unreadable = IoResult::Values(vec![Some(vec![0xff].into())]);
        assert_eq!(operation.next(unreadable), Ok(Next::Done(false)));
    }

    #[test]
    fn conflicts_retry_bounded() {
        // A wake that lost its commit race runs again, at most `WAKE_ATTEMPTS` times.
        let conflict = || {
            let lost: Result<bool, BlobQueueError> = Err(IoError::Conflict.into());
            IoResult::Child(ChildOutcome::new(lost))
        };
        let mut wake = WakeTry::new(wait(), 7);
        for _ in 1..WAKE_ATTEMPTS {
            assert!(matches!(wake.answer(conflict()), Ok(WakeAnswer::Again(_))));
        }
        let lost = BlobQueueError::from(IoError::Conflict).to_string();
        assert!(matches!(
            wake.answer(conflict()),
            Err(BlobQueueError::Wake(reason)) if reason == lost
        ));
    }

    fn waits(rows: usize) -> IoResult {
        IoResult::Page {
            rows: (0..rows)
                .map(|index| (wait_row(key(), &[index as u8; 4]).into(), Vec::new().into()))
                .collect(),
            next: None,
        }
    }

    fn woken(result: Result<bool, BlobQueueError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn wakes_job(step: &Result<Next<usize>, BlobQueueError>) -> bool {
        matches!(step, Ok(Next::Call(IoCall::Child(_))))
    }

    #[test]
    fn wakes_then_schedules() {
        let mut operation = WakeParkedOperation::new(key(), 5);
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Page { .. }))
        ));
        assert!(wakes_job(&operation.next(waits(2))));
        assert!(wakes_job(&operation.next(woken(Ok(true)))));
        let drain = IoCall::Effect(Box::new(schedule_blob_drain()));
        assert_eq!(
            operation.next(woken(Ok(false))),
            Ok(Next::Then {
                output: 1,
                calls: vec![drain],
            })
        );
        // Nothing woken schedules nothing.
        let mut quiet = WakeParkedOperation::new(key(), 5);
        let _ = quiet.first();
        assert_eq!(quiet.next(waits(0)), Ok(Next::Done(0)));
    }

    #[test]
    fn full_page_continues() {
        let mut operation = WakeParkedOperation::new(key(), 5);
        let _ = operation.first();
        let _ = operation.next(waits(WAIT_PAGE));
        for _ in 1..WAIT_PAGE {
            let _ = operation.next(woken(Ok(false)));
        }
        let next = operation.next(woken(Ok(false)));
        assert!(matches!(
            next,
            Ok(Next::Call(IoCall::Page { after: Some(_), .. }))
        ));
    }

    #[test]
    fn parked_contract() {
        let mut failed = WakeParkedOperation::new(key(), 5);
        let _ = failed.first();
        let _ = failed.next(waits(1));
        let busy = BlobQueueError::Wake("busy".to_string());
        let reason = busy.to_string();
        assert_eq!(
            failed.next(woken(Err(busy))),
            Err(BlobQueueError::Wake(reason))
        );
        let mut reading = WakeParkedOperation::new(key(), 5);
        let _ = reading.first();
        assert!(matches!(
            reading.next(IoResult::Done),
            Err(BlobQueueError::Io(_))
        ));
    }

    #[test]
    fn counts_parked_batched() {
        let relationship = Ulid::from_parts(1, 1);
        let owner = postcard::to_allocvec(&Some(relationship)).unwrap();
        let other = postcard::to_allocvec(&Some(Ulid::from_parts(2, 2))).unwrap();
        let mut operation = AwaitingJobsOperation::new(relationship);
        let _ = operation.first();
        let page = IoResult::Page {
            rows: vec![
                (wait_row(key(), b"one").into(), owner.clone().into()),
                (wait_row(key(), b"two").into(), owner.into()),
                (wait_row(key(), b"three").into(), other.into()),
            ],
            next: None,
        };
        let batch = IoCall::Read(vec![
            (REPLICATION_JOB_KEYSPACE, b"one".to_vec().into()),
            (REPLICATION_JOB_KEYSPACE, b"two".to_vec().into()),
        ]);
        assert_eq!(operation.next(page), Ok(Next::Call(batch)));
        let jobs = IoResult::Values(vec![Some(parked().to_bytes().unwrap().into()), None]);
        assert_eq!(operation.next(jobs), Ok(Next::Done(1)));
    }

    #[test]
    fn awaiting_contract() {
        let mut reading = AwaitingJobsOperation::new(Ulid::from_parts(1, 1));
        let _ = reading.first();
        assert!(matches!(
            reading.next(IoResult::Done),
            Err(BlobQueueError::Io(_))
        ));
        let mut empty = AwaitingJobsOperation::new(Ulid::from_parts(1, 1));
        let _ = empty.first();
        assert_eq!(empty.next(waits(0)), Ok(Next::Done(0)));
    }

    fn park(keys: Vec<BucketKeyRef>) -> ParkJobOperation {
        ParkJobOperation::new(b"job".to_vec(), job(Ulid::from_parts(1, 1)), keys, 100)
    }

    fn records_read(settings: &BucketEncryption, record: Option<BucketKeyRecord>) -> IoResult {
        IoResult::Values(vec![
            Some(settings.to_bytes().unwrap().into()),
            record.map(|record| record.to_bytes().unwrap().into()),
        ])
    }

    fn rows(keys: Vec<BucketKeyRef>) -> ParkRowsOperation {
        let job = job(Ulid::from_parts(1, 1));
        ParkRowsOperation {
            job_key: b"job".to_vec(),
            check: WaitCheck::new(&job, &keys),
            job,
            keys,
            now_ms: 100,
            step: RowsStep::Check,
        }
    }

    fn rows_answer(result: Result<(bool, u64), BlobQueueError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    #[test]
    fn stale_key_polls() {
        // A key that is no longer the bucket's key leaves the job due after the poll delay.
        let mut operation = rows(vec![key()]);
        assert_eq!(operation.transaction(), TransactionMode::Write);
        assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
        let checked = operation.next(records_read(&BucketEncryption::default(), None));
        assert!(matches!(checked, Ok(Next::Call(IoCall::Read(_)))));
        let stored = job_value(Some(&operation.job));
        let written = operation.next(stored);
        let Ok(Next::Call(IoCall::Write(writes))) = &written else {
            panic!("expected the job write, got {written:?}");
        };
        assert_eq!(writes.len(), 1, "no wait row for a stale key");
        let due = 100 + REPLICATION_POLL_AFTER.as_millis() as u64;
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Done((false, due))));
        // The parent ends with that due time, without a recheck.
        let mut park = park(vec![key()]);
        assert!(matches!(park.first(), Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(
            park.next(rows_answer(Ok((false, due)))),
            Ok(Next::Done(Some(due)))
        );
    }

    #[test]
    fn park_errors_fail() {
        let mut park = park(vec![key()]);
        let _ = park.first();
        let timeout = BlobQueueError::Storage(StorageError::Timeout);
        assert_eq!(
            park.next(rows_answer(Err(timeout))),
            Err(BlobQueueError::Storage(StorageError::Timeout))
        );
        // A waiting job is checked again after its commit.
        let mut waiting = self::park(vec![key()]);
        let _ = waiting.first();
        let recheck = waiting.next(rows_answer(Ok((true, PARKED_DUE))));
        assert!(matches!(recheck, Ok(Next::Call(IoCall::Read(_)))));
    }

    #[test]
    fn locked_keys_stay() {
        // After the commit each key's status is read; no unlocked key leaves the job parked.
        let blob = |event| IoResult::Event(Box::new(Event::blob(event)));
        let mut operation = park(vec![key()]);
        operation.state = ParkState::KeyStatus { index: 0 };
        let locked = BlobEvent::KeyStatus {
            generations: Vec::new(),
        };
        assert_eq!(operation.next(blob(locked)), Ok(Next::Done(None)));
        let mut unlocked = park(vec![key()]);
        unlocked.state = ParkState::KeyStatus { index: 0 };
        let missing = BlobEvent::Error(aruna_core::errors::BlobError::HandleMissing);
        assert_eq!(unlocked.next(blob(missing)), Ok(Next::Done(None)));
    }
}
