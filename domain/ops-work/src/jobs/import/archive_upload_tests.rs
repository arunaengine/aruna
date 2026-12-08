//! Tests RO-Crate archive uploads: deadlines, spool cleanup, expiry and claims.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::structs::execution::job::input::RoCrateMediaType;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
use aruna_core::structs::storage::format::StoredFormat;
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::HashMap;
use std::time::SystemTime;

fn upload_operation() -> (CreateRoCrateOperation, BackendLocation) {
    upload_operation_with(None)
}

fn upload_operation_with(deadline: Option<Instant>) -> (CreateRoCrateOperation, BackendLocation) {
    let owner = UserId::nil(RealmId::from_bytes([1u8; 32]));
    let upload_id = Ulid::from_bytes([2u8; 16]);
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "storage".to_string(),
        backend_path: format!("_jobs/{upload_id}/input"),
        ulid: Ulid::from_bytes([3u8; 16]),
        format: StoredFormat::default(),
        created_by: owner,
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 7,
        hashes: HashMap::new(),
    };
    let operation = CreateRoCrateOperation::new(CreateRoCrateConfig {
        upload_id,
        owner,
        media_type: RoCrateMediaType::Zip,
        expires_at_ms: 20,
        max_bytes: 10,
        deadline,
        blob: BackendStream::new(futures_util::stream::empty::<Result<Bytes, std::io::Error>>()),
    });
    (operation, location)
}

fn spooled(location: BackendLocation) -> IoResult {
    IoResult::Event(Box::new(Event::blob(BlobEvent::HiddenSpooled {
        location,
        blake3: [4u8; 32],
        size: 7,
    })))
}

#[test]
fn carries_deadline() {
    let deadline = Instant::now();
    let (mut operation, _) = upload_operation_with(Some(deadline));
    let Ok(Next::Call(IoCall::Effect(effect))) = operation.first() else {
        panic!("expected hidden spool call")
    };
    let Ok(BlobEffect::SpoolHidden {
        deadline: actual, ..
    }) = (*effect).into_blob()
    else {
        panic!("expected hidden spool effect")
    };
    assert_eq!(actual, Some(deadline));
}

#[test]
fn creates_upload() {
    let (mut operation, location) = upload_operation();
    operation.first().expect("spool call");
    let Ok(Next::Call(IoCall::Write(rows))) = operation.next(spooled(location)) else {
        panic!("expected upload record write")
    };
    let record: RoCrateUploadRecord = postcard::from_bytes(rows[0].2.as_ref()).unwrap();
    assert_eq!(rows[0].0, ROCRATE_UPLOAD_KEYSPACE);
    assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(record)));
    // A written record keeps its blob, so nothing is cleaned up afterwards.
    assert!(operation.abort().is_empty());
}

// A run that fails before the spool finished has no blob to clean up.
#[test]
fn spool_failure_clean() {
    let (mut operation, _) = upload_operation();
    operation.first().expect("spool call");
    let failed = IoResult::Event(Box::new(Event::blob(BlobEvent::Error(
        BlobError::ChannelClosed,
    ))));
    assert_eq!(
        operation.next(failed),
        Err(CreateRoCrateError::Blob(BlobError::ChannelClosed))
    );
    assert!(operation.abort().is_empty());
}

// A run that fails after the spool removes the record and the blob, and leaves a cleanup
// row and a sweep for whatever of that does not land.
#[test]
fn abort_cleans_spool() {
    let (mut operation, location) = upload_operation();
    operation.first().expect("spool call");
    operation.next(spooled(location)).expect("record write");
    let calls = operation.abort();
    assert!(matches!(
        &calls[..],
        [
            IoCall::Delete(records),
            IoCall::Write(cleanups),
            IoCall::Effect(blob),
            IoCall::Effect(timer),
        ] if records[0].0 == ROCRATE_UPLOAD_KEYSPACE
            && cleanups[0].0 == UPLOAD_CLEANUP_KEYSPACE
            && matches!((**blob).as_blob(), Some(BlobEffect::DeleteHidden { .. }))
            && matches!(
                **timer,
                Effect::Task(TaskEffect::ShortenTimer {
                    key: TaskKey::SweepHiddenBlobs,
                    ..
                })
            )
    ));
    assert!(operation.abort().is_empty());
}

#[tokio::test]
async fn reclaims_expired_upload() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let owner = UserId::nil(realm_id);
    let upload_id = Ulid::from_bytes([2u8; 16]);
    let job_id = JobId::from_bytes([3u8; 16]);
    let record = RoCrateUploadRecord {
        upload_id,
        owner,
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "storage".to_string(),
            backend_path: "_jobs/input".to_string(),
            ulid: Ulid::from_bytes([4u8; 16]),
            format: StoredFormat::default(),
            created_by: owner,
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 1,
            hashes: HashMap::new(),
        },
        blake3: [5u8; 32],
        size: 1,
        media_type: RoCrateMediaType::Zip,
        expires_at_ms: 10,
        claimed_by: None,
    };
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::WriteUploadOperation::new(record.clone()),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    aruna_runner::driver::drive_retry(
        || crate::jobs::import::upload::ClaimUploadOperation::new(upload_id, owner, job_id, 9),
        &context,
        &upload_id.to_bytes(),
    )
    .await
    .unwrap();

    let reclaimed = aruna_runner::driver::drive_retry(
        || crate::jobs::import::upload::ClaimUploadOperation::new(upload_id, owner, job_id, 11),
        &context,
        &upload_id.to_bytes(),
    )
    .await
    .unwrap();

    assert_eq!(reclaimed.claimed_by, Some(job_id));
    assert!(matches!(
        aruna_runner::driver::drive_retry(
            || crate::jobs::import::upload::ClaimUploadOperation::new(
                upload_id,
                owner,
                JobId::from_bytes([6u8; 16]),
                11
            ),
            &context,
            &upload_id.to_bytes()
        )
        .await,
        Err(UploadClaimError::AlreadyClaimed)
    ));
}

pub(crate) fn upload_record(
    owner: UserId,
    upload_id: Ulid,
    expires_at_ms: u64,
) -> RoCrateUploadRecord {
    RoCrateUploadRecord {
        upload_id,
        owner,
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "storage".to_string(),
            backend_path: "_jobs/input".to_string(),
            ulid: Ulid::from_bytes([4u8; 16]),
            format: StoredFormat::default(),
            created_by: owner,
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 1,
            hashes: HashMap::new(),
        },
        blake3: [5u8; 32],
        size: 1,
        media_type: RoCrateMediaType::Zip,
        expires_at_ms,
        claimed_by: None,
    }
}

#[tokio::test]
async fn reads_missing_upload() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let upload_id = Ulid::from_bytes([2u8; 16]);
    assert!(
        aruna_runner::driver::drive(
            crate::jobs::import::upload_store::ReadUploadOperation::new(upload_id),
            &context
        )
        .await
        .map_err(|error| error.0)
        .unwrap()
        .is_none()
    );
    let owner = UserId::nil(RealmId::from_bytes([1u8; 32]));
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::WriteUploadOperation::new(
            upload_record(owner, upload_id, 10).clone(),
        ),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    assert_eq!(
        aruna_runner::driver::drive(
            crate::jobs::import::upload_store::ReadUploadOperation::new(upload_id),
            &context
        )
        .await
        .map_err(|error| error.0)
        .unwrap()
        .unwrap()
        .owner,
        owner
    );
}

#[tokio::test]
async fn claim_rejects_owner() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let owner = UserId::nil(realm_id);
    let upload_id = Ulid::from_bytes([2u8; 16]);
    let job_id = JobId::from_bytes([3u8; 16]);
    assert!(matches!(
        aruna_runner::driver::drive_retry(
            || crate::jobs::import::upload::ClaimUploadOperation::new(upload_id, owner, job_id, 5),
            &context,
            &upload_id.to_bytes()
        )
        .await,
        Err(UploadClaimError::NotFound)
    ));
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::WriteUploadOperation::new(
            upload_record(owner, upload_id, 100).clone(),
        ),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    let intruder = UserId::new(Ulid::from_bytes([7u8; 16]), realm_id);
    assert!(matches!(
        aruna_runner::driver::drive_retry(
            || crate::jobs::import::upload::ClaimUploadOperation::new(
                upload_id, intruder, job_id, 5
            ),
            &context,
            &upload_id.to_bytes()
        )
        .await,
        Err(UploadClaimError::WrongOwner)
    ));
}

#[tokio::test]
async fn claim_rejects_expired() {
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let owner = UserId::nil(RealmId::from_bytes([1u8; 32]));
    let upload_id = Ulid::from_bytes([2u8; 16]);
    let job_id = JobId::from_bytes([3u8; 16]);
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::WriteUploadOperation::new(
            upload_record(owner, upload_id, 10).clone(),
        ),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    assert!(matches!(
        aruna_runner::driver::drive_retry(
            || crate::jobs::import::upload::ClaimUploadOperation::new(upload_id, owner, job_id, 10),
            &context,
            &upload_id.to_bytes()
        )
        .await,
        Err(UploadClaimError::Expired)
    ));
}

#[tokio::test]
async fn deletes_claimed_upload() {
    // Cleanup deletes only when the claiming job matches; an absent upload is a no-op.
    let storage = MemoryStorage::open();
    let context = aruna_runner::testing::test_context(storage.clone());
    let owner = UserId::nil(RealmId::from_bytes([1u8; 32]));
    let upload_id = Ulid::from_bytes([2u8; 16]);
    let job_id = JobId::from_bytes([3u8; 16]);
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::DeleteUploadOperation::new(upload_id, job_id),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::WriteUploadOperation::new(
            upload_record(owner, upload_id, 100).clone(),
        ),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    aruna_runner::driver::drive_retry(
        || crate::jobs::import::upload::ClaimUploadOperation::new(upload_id, owner, job_id, 5),
        &context,
        &upload_id.to_bytes(),
    )
    .await
    .unwrap();
    let intruder = JobId::from_bytes([8u8; 16]);
    assert!(
        aruna_runner::driver::drive(
            crate::jobs::import::upload_store::DeleteUploadOperation::new(upload_id, intruder),
            &context
        )
        .await
        .map_err(|error| error.0)
        .is_err()
    );
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::DeleteUploadOperation::new(upload_id, job_id),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    assert!(
        aruna_runner::driver::drive(
            crate::jobs::import::upload_store::ReadUploadOperation::new(upload_id),
            &context
        )
        .await
        .map_err(|error| error.0)
        .unwrap()
        .is_none()
    );
}

// A claim writes the job into an unclaimed upload once; a repeat changes nothing.
#[test]
fn claim_writes_once() {
    use crate::jobs::store::mutation::{Rows, run_in_memory};
    let owner = UserId::new(Ulid::from_bytes([2u8; 16]), RealmId([1u8; 32]));
    let upload_id = Ulid::from_bytes([3u8; 16]);
    let job_id = JobId::from_bytes([4u8; 16]);
    let missing = ClaimUploadOperation::new(upload_id, owner, job_id, 5);
    assert_eq!(missing.transaction(), TransactionMode::Write);
    let mut rows = Rows::new();
    assert_eq!(
        run_in_memory(missing, &mut rows),
        Err(UploadClaimError::NotFound)
    );

    let record = upload_record(owner, upload_id, 10);
    let key = (ROCRATE_UPLOAD_KEYSPACE, upload_key(upload_id).to_vec());
    rows.insert(key.clone(), postcard::to_allocvec(&record).unwrap());
    let claim = ClaimUploadOperation::new(upload_id, owner, job_id, 5);
    let claimed = run_in_memory(claim, &mut rows).expect("claimed");
    assert_eq!(claimed.claimed_by, Some(job_id));
    let stored: RoCrateUploadRecord = postcard::from_bytes(&rows[&key]).unwrap();
    assert_eq!(stored, claimed);

    let again = ClaimUploadOperation::new(upload_id, owner, job_id, 11);
    assert_eq!(run_in_memory(again, &mut rows), Ok(claimed));
    let other = ClaimUploadOperation::new(upload_id, owner, JobId::from_bytes([6u8; 16]), 5);
    assert_eq!(
        run_in_memory(other, &mut rows),
        Err(UploadClaimError::AlreadyClaimed)
    );
}
