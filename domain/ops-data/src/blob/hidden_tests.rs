//! Tests the hidden blob sweep: orphan selection, upload liveness guards and phase advance.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::input::{
    ArtifactRef, ExportRoCrateResult, ExportRoCrateSpec, JobPayload, RoCrateCheckpointRefs,
    RoCrateLimits, RoCrateMediaType,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BackendLocation;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use byteview::ByteView;
use serde::Serialize;
use std::collections::HashMap;

fn upload_record(
    upload_id: Ulid,
    expires_at_ms: u64,
    claimed_by: Option<JobId>,
) -> RoCrateUploadRecord {
    RoCrateUploadRecord {
        upload_id,
        owner: UserId::nil(RealmId::from_bytes([1u8; 32])),
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "storage".to_string(),
            backend_path: format!("_jobs/{upload_id}/input_01"),
            ulid: Ulid::from_bytes([2u8; 16]),
            format: StoredFormat::default(),
            created_by: UserId::nil(RealmId::from_bytes([1u8; 32])),
            created_at: UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 1,
            hashes: HashMap::new(),
        },
        blake3: [3u8; 32],
        size: 1,
        media_type: RoCrateMediaType::Zip,
        expires_at_ms,
        claimed_by,
    }
}

#[test]
fn upload_liveness() {
    let upload_id = Ulid::from_bytes([4u8; 16]);
    let job_id = JobId::from_bytes([5u8; 16]);

    assert!(upload_is_live(
        &upload_record(upload_id, 11, None),
        false,
        10
    ));
    assert!(!upload_is_live(
        &upload_record(upload_id, 10, None),
        false,
        10
    ));
    assert!(upload_is_live(
        &upload_record(upload_id, 0, Some(job_id)),
        true,
        10
    ));
    assert!(!upload_is_live(
        &upload_record(upload_id, 0, Some(job_id)),
        false,
        10
    ));
}

#[test]
fn orphan_selection() {
    let namespace = Ulid::from_bytes([7u8; 16]);
    let key = HiddenBlobKey::new(
        BackendRef::node_default(),
        "/data".to_string(),
        "storage".to_string(),
        format!("_jobs/{namespace}/artifact_01"),
    )
    .unwrap();
    let entry = HiddenBlobEntry {
        key,
        modified_at: Some(UNIX_EPOCH),
    };

    assert!(hidden_is_old(&entry, 0));
    assert!(!hidden_is_old(
        &HiddenBlobEntry {
            key: entry.key.clone(),
            modified_at: Some(UNIX_EPOCH + Duration::from_millis(1)),
        },
        0
    ));
    assert!(!hidden_is_old(
        &HiddenBlobEntry {
            key: entry.key,
            modified_at: None,
        },
        0
    ));
}

#[test]
fn checkpoint_prefix_decodes() {
    #[derive(Serialize)]
    struct Checkpoint {
        refs: RoCrateCheckpointRefs,
        phase: u8,
    }

    let location = upload_record(Ulid::from_bytes([8u8; 16]), 10, None).location;
    let encoded = postcard::to_allocvec(&Checkpoint {
        refs: RoCrateCheckpointRefs {
            hidden_locations: vec![location.clone()],
        },
        phase: 3,
    })
    .unwrap();
    let (refs, remainder) = postcard::take_from_bytes::<RoCrateCheckpointRefs>(&encoded).unwrap();

    assert_eq!(refs.hidden_locations, vec![location]);
    assert!(!remainder.is_empty());
}

fn temp_context() -> (tempfile::TempDir, DriverContext) {
    aruna_runner::testing::temp_context()
}

async fn is_protected(
    context: &DriverContext,
    key: &HiddenBlobKey,
    now_ms: u64,
) -> Result<bool, MigrationError> {
    drive(IsProtectedOperation::new(key.clone(), now_ms), context).await
}

async fn delete_unclaimed(
    context: &DriverContext,
    upload_id: Ulid,
    now_ms: u64,
) -> Result<RecordCleanup, MigrationError> {
    drive(DeleteUnclaimedOperation::new(upload_id, now_ms), context).await
}

async fn sweep_uploads(
    context: &DriverContext,
    now_ms: u64,
) -> Result<(usize, bool, bool), MigrationError> {
    let scope = PageScope {
        after: None,
        now_ms,
        started_ms: aruna_core::time::unix_timestamp_millis(),
    };
    let pass = drive(UploadsPageOperation::new(scope), context).await?;
    Ok((pass.deleted, pass.next.is_some(), pass.pending))
}

async fn sweep_at(context: &DriverContext, now_ms: u64) -> Result<HiddenSweepOutcome, String> {
    drive(ProcessHiddenOperation::new(now_ms), context)
        .await
        .map_err(|error| error.to_string())
}

async fn load_cursor(context: &DriverContext) -> SweepCursor {
    let read = StorageEffect::Read {
        key_space: NODE_STATE_KEYSPACE,
        key: HIDDEN_CURSOR_KEY.to_vec().into(),
        txn_id: None,
    };
    match context.storage_handle.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            decode_cursor(value).expect("cursor decodes")
        }
        other => panic!("unexpected cursor read: {}", other.label()),
    }
}

#[test]
fn missing_handle_named() {
    let mut delete = DeleteHiddenOperation::of_key(
        HiddenBlobKey::new(
            aruna_core::structs::storage::blob::BackendRef::node_default(),
            "/data".to_string(),
            "storage".to_string(),
            format!("_jobs/{}/artifact_01", Ulid::from_bytes([7u8; 16])),
        )
        .unwrap(),
    );
    assert!(matches!(delete.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let missing = Event::blob(BlobEvent::Error(BlobError::HandleMissing));
    let answer = delete.next(IoResult::Event(Box::new(missing)));
    assert_eq!(answer, Err(no_blob_handle()));
}

#[test]
fn missing_upload_unclaimed() {
    let mut claim = DeleteUnclaimedOperation::new(Ulid::from_bytes([1; 16]), 5);
    assert!(matches!(claim.first(), Ok(Next::Call(IoCall::Read(_)))));
    let answer = claim.next(IoResult::Values(vec![None]));
    assert_eq!(answer, Ok(Next::Done(RecordCleanup::Missing)));
}

#[test]
fn expired_budget_stops() {
    let budget = SWEEP_BUDGET.as_millis() as u64;
    assert!(within_budget(1_000, 1_000 + budget).is_err());
    assert!(within_budget(1_000, 999 + budget).is_ok());
}

fn hidden_location(namespace: Ulid, name: &str) -> BackendLocation {
    let mut location = upload_record(namespace, 0, None).location;
    location.backend_path = format!("_jobs/{namespace}/{name}");
    location
}

fn job_record(job_id: JobId, state: JobState) -> JobRecord {
    let realm = RealmId::from_bytes([1u8; 32]);
    let mut record = JobRecord::new(
        job_id,
        JobPayload::ExportRoCrate(ExportRoCrateSpec {
            selection: None,
            destination: None,
            auth_context: AuthContext {
                user_id: UserId::nil(realm),
                realm_id: realm,
                path_restrictions: None,
                session: None,
            },
            document_id: Ulid::from_bytes([2u8; 16]),
            limits: RoCrateLimits::default(),
        }),
        UserId::nil(realm),
        iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        0,
        0,
        None,
    );
    record.state = state;
    record
}

fn export_result(location: BackendLocation) -> JobResultPayload {
    JobResultPayload::ExportRoCrate(ExportRoCrateResult {
        repository: None,
        artifact: Some(ArtifactRef {
            location,
            blake3: [0u8; 32],
            size: 1,
            expires_at_ms: 0,
        }),
        included: 0,
        omitted: Default::default(),
        report_digest: [0u8; 32],
    })
}

async fn write_row(storage: &StorageHandle, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    assert!(matches!(
        storage
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: ByteView::from(key),
                value: ByteView::from(value),
                txn_id: None,
            })
            .await,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn stored_upload(storage: &StorageHandle, upload_id: Ulid) -> bool {
    let read = StorageEffect::Read {
        key_space: ROCRATE_UPLOAD_KEYSPACE,
        key: upload_id.to_bytes().to_vec().into(),
        txn_id: None,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.is_some(),
        other => panic!("unexpected upload read: {}", other.label()),
    }
}

// A kept copy is protected only while its attachment or cache entry names exactly it.
#[tokio::test]
async fn kept_copies_guarded() {
    let (_dir, context) = temp_context();
    let (set, version) = (Ulid::from_bytes([6u8; 16]), Ulid::from_bytes([7u8; 16]));
    let name = format!("{set}-{version}");
    let attached = hidden_location(ATTACHMENT_NAMESPACE, &format!("{name}_{}", Ulid::nil()));
    let row = Attachment {
        blake3: [1u8; 32],
        location: attached.clone(),
    };
    write_row(
        &context.storage_handle,
        ATTACHMENT_KEYSPACE,
        attachment_key(set, version),
        row.to_bytes().expect("encode attachment"),
    )
    .await;
    let key = HiddenBlobKey::try_from(&attached).expect("hidden key");
    let leftover = hidden_location(ATTACHMENT_NAMESPACE, &format!("{name}_{set}"));
    let leftover = HiddenBlobKey::try_from(&leftover).expect("hidden key");
    let cached = hidden_location(
        CACHE_NAMESPACE,
        &format!("{}_{}", hex::encode([2u8; 32]), set),
    );
    let cached = HiddenBlobKey::try_from(&cached).expect("hidden key");

    assert!(is_protected(&context, &key, 0).await.unwrap());
    assert!(!is_protected(&context, &leftover, 0).await.unwrap());
    assert!(!is_protected(&context, &cached, 0).await.unwrap());
}

#[tokio::test]
async fn upload_guards_liveness() {
    // Only the clock moves between the protected and the sweepable case.
    let (_dir, context) = temp_context();
    let upload_id = Ulid::from_bytes([4u8; 16]);
    let record = upload_record(upload_id, 10, None);
    let key = HiddenBlobKey::try_from(&record.location).expect("hidden key");
    write_row(
        &context.storage_handle,
        ROCRATE_UPLOAD_KEYSPACE,
        upload_id.to_bytes().to_vec(),
        postcard::to_allocvec(&record).expect("encode upload"),
    )
    .await;

    assert!(is_protected(&context, &key, 9).await.expect("live upload"));
    assert!(
        !is_protected(&context, &key, 10)
            .await
            .expect("expired upload")
    );
}

#[tokio::test]
async fn upload_guards_key() {
    // A live record protects the blob it points at, not its whole namespace.
    let (_dir, context) = temp_context();
    let upload_id = Ulid::from_bytes([5u8; 16]);
    let record = upload_record(upload_id, 10, None);
    let key = HiddenBlobKey::try_from(&record.location).expect("hidden key");
    let sibling = HiddenBlobKey::try_from(&hidden_location(upload_id, "input_02"))
        .expect("sibling hidden key");
    write_row(
        &context.storage_handle,
        ROCRATE_UPLOAD_KEYSPACE,
        upload_id.to_bytes().to_vec(),
        postcard::to_allocvec(&record).expect("encode upload"),
    )
    .await;

    assert!(
        is_protected(&context, &key, 9)
            .await
            .expect("recorded blob")
    );
    assert!(
        !is_protected(&context, &sibling, 9)
            .await
            .expect("unrecorded blob")
    );
}

#[tokio::test]
async fn job_guards_hidden() {
    // A running export owns its namespace; once terminal it keeps only the
    // artifact it published.
    let (_dir, context) = temp_context();
    let job_id = JobId::from_bytes([5u8; 16]);
    let namespace = Ulid::from_bytes(job_id.to_bytes());
    let artifact = hidden_location(namespace, "artifact_01");
    let key = HiddenBlobKey::try_from(&artifact).expect("hidden key");
    let scratch = HiddenBlobKey::try_from(&hidden_location(namespace, "artifact_02"))
        .expect("scratch hidden key");
    let running = job_record(job_id, JobState::Running);
    write_row(
        &context.storage_handle,
        JOB_KEYSPACE,
        job_record_key(job_id).to_vec(),
        running.to_bytes().expect("encode job"),
    )
    .await;

    assert!(
        is_protected(&context, &scratch, 0)
            .await
            .expect("running job")
    );

    let mut finished = job_record(job_id, JobState::Succeeded);
    finished.result = Some(export_result(artifact));
    write_row(
        &context.storage_handle,
        JOB_KEYSPACE,
        job_record_key(job_id).to_vec(),
        finished.to_bytes().expect("encode job"),
    )
    .await;

    assert!(
        is_protected(&context, &key, 0)
            .await
            .expect("published artifact")
    );
    assert!(
        !is_protected(&context, &scratch, 0)
            .await
            .expect("finished scratch blob")
    );
}

#[tokio::test]
async fn cleanup_keeps_live() {
    // The claim only removes a record that is no longer live.
    let (_dir, context) = temp_context();
    let upload_id = Ulid::from_bytes([6u8; 16]);
    write_row(
        &context.storage_handle,
        ROCRATE_UPLOAD_KEYSPACE,
        upload_id.to_bytes().to_vec(),
        postcard::to_allocvec(&upload_record(upload_id, 10, None)).expect("encode upload"),
    )
    .await;

    assert_eq!(
        delete_unclaimed(&context, upload_id, 9)
            .await
            .expect("live record"),
        RecordCleanup::Protected
    );
    assert!(stored_upload(&context.storage_handle, upload_id).await);
    assert_eq!(
        delete_unclaimed(&context, upload_id, 10)
            .await
            .expect("expired record"),
        RecordCleanup::Deleted
    );
    assert!(!stored_upload(&context.storage_handle, upload_id).await);
    assert_eq!(
        delete_unclaimed(&context, upload_id, 10)
            .await
            .expect("absent record"),
        RecordCleanup::Missing
    );
}

#[tokio::test]
async fn cleanup_checks_claim() {
    // An expired record claimed by a job lives exactly as long as that job.
    let (_dir, context) = temp_context();
    let job_id = JobId::from_bytes([5u8; 16]);
    let upload_id = Ulid::from_bytes([7u8; 16]);
    write_row(
        &context.storage_handle,
        ROCRATE_UPLOAD_KEYSPACE,
        upload_id.to_bytes().to_vec(),
        postcard::to_allocvec(&upload_record(upload_id, 0, Some(job_id))).expect("encode upload"),
    )
    .await;
    write_row(
        &context.storage_handle,
        JOB_KEYSPACE,
        job_record_key(job_id).to_vec(),
        job_record(job_id, JobState::Running)
            .to_bytes()
            .expect("encode job"),
    )
    .await;

    assert_eq!(
        delete_unclaimed(&context, upload_id, 10)
            .await
            .expect("claimed by a running job"),
        RecordCleanup::Protected
    );
    write_row(
        &context.storage_handle,
        JOB_KEYSPACE,
        job_record_key(job_id).to_vec(),
        job_record(job_id, JobState::Failed)
            .to_bytes()
            .expect("encode job"),
    )
    .await;
    assert_eq!(
        delete_unclaimed(&context, upload_id, 10)
            .await
            .expect("claimed by a finished job"),
        RecordCleanup::Deleted
    );
}

#[tokio::test]
async fn upload_key_mismatch() {
    // A row filed under a foreign key must not drive cleanup of the upload id
    // it names. Blob deletion is unreachable here, so both passes stay pending.
    let (_dir, mismatched) = temp_context();
    let victim = Ulid::from_bytes([8u8; 16]);
    let record = postcard::to_allocvec(&upload_record(victim, 0, None)).expect("encode upload");
    write_row(
        &mismatched.storage_handle,
        ROCRATE_UPLOAD_KEYSPACE,
        Ulid::from_bytes([9u8; 16]).to_bytes().to_vec(),
        record.clone(),
    )
    .await;

    let outcome = sweep_uploads(&mismatched, 10)
        .await
        .expect("scan completes");
    assert_eq!(outcome, (0, false, true));
    assert!(
        stored_upload(&mismatched.storage_handle, Ulid::from_bytes([9u8; 16])).await,
        "the mismatched row is retained"
    );

    let (_other_dir, keyed) = temp_context();
    write_row(
        &keyed.storage_handle,
        ROCRATE_UPLOAD_KEYSPACE,
        victim.to_bytes().to_vec(),
        record,
    )
    .await;
    assert!(sweep_uploads(&keyed, 10).await.expect("scan completes").2);
    assert!(
        !stored_upload(&keyed.storage_handle, victim).await,
        "a correctly keyed stale row is claimed"
    );
}

#[tokio::test]
async fn sweep_advances_phase() {
    // The sweep persists its phase and keeps asking for another pass until a
    // cycle completes; a phase that fails is retried, not skipped.
    let (_dir, context) = temp_context();
    let first = sweep_at(&context, 0).await.expect("cleanup phase");
    assert!(first.cleanup_pending, "the cycle is unfinished");
    assert!(matches!(
        load_cursor(&context).await.phase,
        SweepPhase::Uploads
    ));

    let second = sweep_at(&context, 0).await.expect("uploads phase");
    assert_eq!(second.uploads_deleted, 0);
    assert!(second.cleanup_pending);
    assert!(matches!(
        load_cursor(&context).await.phase,
        SweepPhase::Hidden
    ));

    let error = sweep_at(&context, 0)
        .await
        .expect_err("the hidden phase needs a blob adapter");
    assert!(error.contains("blob handle"), "{error}");
    assert!(matches!(
        load_cursor(&context).await.phase,
        SweepPhase::Hidden
    ));
}
