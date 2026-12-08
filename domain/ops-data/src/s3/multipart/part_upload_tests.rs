//! Tests part uploads: backend pins, sealed offsets, provider ETags, write errors and rollbacks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::multipart::{BackendUpload, MultipartUploadStatus};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage;

fn test_user_id() -> UserId {
    UserId::local(Ulid::from_bytes([8u8; 16]), RealmId::from_bytes([1u8; 32]))
}

fn body() -> Option<BackendStream<Result<Bytes, StreamError>>> {
    Some(BackendStream::new(tokio_util::io::ReaderStream::new(
        &b"part"[..],
    )))
}

fn blob(event: BlobEvent) -> IoResult {
    IoResult::Event(Box::new(Event::blob(event)))
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn effect_of(turn: &PartTurn) -> &Effect {
    match turn {
        Ok(Next::Call(IoCall::Effect(effect))) => effect,
        other => panic!("expected an effect call, got {other:?}"),
    }
}

fn part_op() -> UploadPartOperation {
    UploadPartOperation::new(UploadPartInput {
        bucket: "mybucket".to_string(),
        key: "object.txt".to_string(),
        upload_id: Ulid::generate(),
        part_number: 1,
        content_length: None,
        body: None,
        created_by: test_user_id(),
        expected_checksums: Vec::new(),
    })
}

fn part_location(backend_id: Ulid) -> BackendLocation {
    BackendLocation {
        backend: BackendRef::Group(backend_id),
        storage_class: None,
        root: "root".to_string(),
        storage_bucket: "storage".to_string(),
        backend_path: "mybucket/object.txt".to_string(),
        ulid: Ulid::from_bytes([6u8; 16]),
        format: StoredFormat::default(),
        created_by: test_user_id(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 4,
        hashes: std::collections::HashMap::new(),
    }
}

const BACKEND: Ulid = Ulid::from_bytes([5u8; 16]);

/// An operation whose bytes are written and whose record transaction runs.
fn publishing() -> UploadPartOperation {
    let mut op = part_op();
    op.written_location = Some(part_location(BACKEND));
    op.step = PartStep::Publish;
    op
}

fn upload_record(op: &UploadPartOperation) -> MultipartUpload {
    MultipartUpload {
        upload_id: op.input.upload_id,
        backend: BackendRef::Node("cold".to_string()),
        storage_class: Some("cold".to_string()),
        bucket: "mybucket".to_string(),
        key: "object.txt".to_string(),
        group_id: Ulid::generate(),
        created_by: test_user_id(),
        created_at: SystemTime::UNIX_EPOCH,
        status: MultipartUploadStatus::Open,
        checksum_hint: None,
        metadata: std::collections::HashMap::new(),
        placement_policies: Vec::new(),
        subject_generation: 0,
        completing_since_ms: None,
        backend_upload: None,
        encryption: None,
    }
}

/// Answers the first read; `acknowledged` is the part record already stored, if any.
fn read_record(record: &MultipartUpload, acknowledged: Option<Vec<u8>>) -> IoResult {
    IoResult::Values(vec![
        Some(record.to_bytes().unwrap().into()),
        None,
        acknowledged.map(Into::into),
        None,
    ])
}

/// An operation about to read the record of an in-place upload, with that record.
fn in_place_op(content_length: Option<u64>) -> (UploadPartOperation, MultipartUpload) {
    let mut op = part_op();
    op.input.content_length = content_length;
    op.input.body = body();
    op.step = PartStep::ReadUpload;
    let mut record = upload_record(&op);
    let location = part_location(BACKEND);
    record.backend = location.backend.clone();
    record.storage_class = None;
    record.backend_upload = Some(BackendUpload {
        location,
        upload_id: "provider-upload".to_string(),
        record_id: Ulid::from_bytes([9u8; 16]),
    });
    (op, record)
}

fn record_write(op: &UploadPartOperation) -> PartRecordWrite {
    PartRecordWrite {
        bucket: op.input.bucket.clone(),
        key: op.input.key.clone(),
        upload_id: op.input.upload_id,
        part_number: op.input.part_number,
        location: op.written_location.clone().unwrap(),
        backend_etag: op.backend_etag.clone(),
        piece: op.piece.clone(),
        step: RecordStep::Existing,
        now_ms: 0,
        ids: IdMint::default(),
    }
}

fn written_rows(turn: RecordTurn) -> Vec<(&'static str, Key, Value)> {
    match turn {
        Ok(Next::Call(IoCall::Write(writes))) => writes,
        other => panic!("expected the part rows, got {other:?}"),
    }
}

fn cleanup_work(row: &(&'static str, Key, Value)) -> BlobCleanupWork {
    assert_eq!(row.0, BLOB_CLEANUP_KEYSPACE);
    BlobCleanupWork::from_bytes(row.2.as_ref()).unwrap()
}

#[test]
fn part_follows_pin() {
    // The pinned backend on the upload record reaches the part write unchanged.
    let mut op = part_op();
    op.input.body = body();
    op.step = PartStep::ReadUpload;
    let record = upload_record(&op);
    let turn = op.next(read_record(&record, None));
    let Some(BlobEffect::WritePart { resolved, .. }) = effect_of(&turn).as_blob() else {
        panic!("expected one part write, got {turn:?}")
    };
    assert_eq!(resolved.backend, record.backend);
    assert_eq!(resolved.storage_class, record.storage_class);
}

fn saved_part(upload_id: Ulid, part_number: u16, blob_size: u64) -> (Key, Value) {
    let mut location = part_location(BACKEND);
    location.blob_size = blob_size;
    let part = MultipartPart {
        part_number,
        location,
        created_at: SystemTime::UNIX_EPOCH,
        backend_etag: None,
        piece: None,
    };
    let key = part_key(upload_id, part_number).unwrap();
    (key, part.to_bytes().unwrap().into())
}

#[test]
fn sealed_part_offset() {
    // A sealed part takes its tree offset from the saved parts and keeps its piece record.
    use aruna_core::structs::storage::encryption::{BucketKeyRef, SealPlan};
    use aruna_core::structs::storage::multipart::UploadEncryption;
    const MIB: u64 = 1 << 20;
    let (mut op, mut record) = in_place_op(Some(5 * MIB));
    op.input.part_number = 3;
    let upload_id = op.input.upload_id;
    let plan = SealPlan {
        key: BucketKeyRef::new(Ulid::from_bytes([7u8; 16]), 1),
        public_key: [3; 32],
        cipher: Default::default(),
        block_keys: Default::default(),
        storage_generation: 1,
    };
    record.backend_upload = None;
    record.encryption = Some(UploadEncryption {
        plan,
        compression: aruna_core::structs::storage::format::Compression::Off,
    });
    let turn = op.next(read_record(&record, None));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { space, .. })) if space == UPLOAD_PART_KEYSPACE
    ));
    let turn = op.next(IoResult::Page {
        rows: vec![
            saved_part(upload_id, 1, 8 * MIB),
            saved_part(upload_id, 2, 8 * MIB),
            saved_part(upload_id, 3, 2 * MIB),
        ],
        next: None,
    });
    let Some(BlobEffect::WritePiece {
        resolved,
        content_offset,
        part_number: 3,
        ..
    }) = effect_of(&turn).as_blob()
    else {
        panic!("expected one piece write, got {turn:?}")
    };
    assert_eq!(*content_offset, Some(16 * MIB));
    assert_eq!(resolved.encryption, Some(plan));

    let mut location = part_location(BACKEND);
    location.blob_size = 5 * MIB;
    let piece = PartPiece {
        record: vec![1, 2, 3],
        stored_len: 5 * MIB + 64,
        content_offset: Some(16 * MIB),
    };
    let written = BlobEvent::PieceWritten {
        location,
        piece: piece.clone(),
    };
    assert!(matches!(
        op.next(blob(written)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let writes = written_rows(record_write(&op).existing_read(None));
    let stored = MultipartPart::from_bytes(writes[0].2.as_ref()).unwrap();
    assert_eq!(stored.piece, Some(piece));
}

#[test]
fn replacement_waits_staged() {
    // A replaced part must not touch the acknowledged provider part before completion.
    let (mut op, record) = in_place_op(Some(4));
    let turn = op.next(read_record(&record, Some(b"acknowledged".to_vec())));
    let Some(BlobEffect::WritePart { backend_upload, .. }) = effect_of(&turn).as_blob() else {
        panic!("expected one part write, got {turn:?}")
    };
    assert!(backend_upload.is_none());
}

#[test]
fn provider_needs_length() {
    let (mut op, record) = in_place_op(None);
    assert_eq!(
        op.next(read_record(&record, None)),
        Err(UploadPartError::MissingContentLength)
    );
}

#[test]
fn keeps_provider_etag() {
    // A part streamed into the provider upload records the ETag completion must name.
    let (mut op, record) = in_place_op(Some(4));
    let upload = record.backend_upload.clone().unwrap();
    let turn = op.next(read_record(&record, None));
    let Some(BlobEffect::WritePart {
        backend_upload,
        size,
        ..
    }) = effect_of(&turn).as_blob()
    else {
        panic!("expected one part write, got {turn:?}")
    };
    assert_eq!(backend_upload.as_deref(), Some(&upload));
    assert_eq!(*size, Some(4));

    let mut written = upload.location.clone();
    written.partial = true;
    let turn = op.next(blob(BlobEvent::PartWritten {
        location: written,
        backend_etag: "\"etag\"".to_string(),
    }));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let writes = written_rows(record_write(&op).existing_read(None));
    let part = MultipartPart::from_bytes(writes[0].2.as_ref()).unwrap();
    assert_eq!(part.backend_etag.as_deref(), Some("\"etag\""));
    assert!(part.location.partial);
}

fn writing() -> UploadPartOperation {
    let mut op = part_op();
    op.step = PartStep::WritePart;
    op
}

#[test]
fn rejects_write_error() {
    // A rejected body stream (a trailer checksum mismatch) stays a client error.
    let failed = BlobError::StreamFailed("checksum mismatch".to_string());
    assert!(matches!(
        writing().next(blob(BlobEvent::Error(failed))),
        Err(UploadPartError::WriteFailed(_))
    ));
}

#[test]
fn rejects_server_write() {
    // A full or flapping disk must never be reported as a client bad digest.
    let failed = BlobError::WriteError("No space left on device".to_string());
    assert!(matches!(
        writing().next(blob(BlobEvent::Error(failed))),
        Err(UploadPartError::BlobWriteFailed(_))
    ));
}

#[test]
fn short_body_rollback() {
    let mut op = writing();
    op.input.content_length = Some(9);
    let written = BlobEvent::WriteFinished {
        location: part_location(BACKEND),
    };
    assert_eq!(op.next(blob(written)), Err(UploadPartError::IncompleteBody));
    assert!(matches!(op.abort().as_slice(), [IoCall::Child(_)]));
}

#[test]
fn preserves_write_cleanup() {
    // Bytes the failed write left behind are rolled back when the run ends.
    let mut op = writing();
    let failed = BlobError::WriteCleanup {
        location: part_location(BACKEND),
        message: "cleanup failed".to_string(),
    };
    assert!(op.next(blob(BlobEvent::Error(failed))).is_err());
    assert_eq!(op.written_location, Some(part_location(BACKEND)));
    assert!(matches!(op.abort().as_slice(), [IoCall::Child(_)]));
}

fn disabled_record(backend_id: Ulid) -> Value {
    let record = GroupStorage {
        backend_id,
        group_id: Ulid::from_bytes([7u8; 16]),
        name: "tenant".to_string(),
        kind: aruna_core::structs::storage::group_backend::GroupBackendKind::S3,
        public_config: std::collections::HashMap::new(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: true,
        cleanup: aruna_core::structs::storage::cleanup::CleanupStrategy::Retain,
    };
    record.to_bytes().unwrap().into()
}

#[test]
fn refuses_disabled_backend() {
    // The pin predates the disable, so only the commit fence can catch it.
    let mut record = record_write(&publishing());
    record.step = RecordStep::Fence;
    assert_eq!(record.transaction(), TransactionMode::Write);
    let turn = record.next(IoResult::Values(vec![None]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(record.step, RecordStep::Backend);
    let turn = record.next(IoResult::Values(vec![Some(disabled_record(BACKEND))]));
    assert_eq!(
        turn,
        Err(UploadPartError::BackendFenceError(
            BackendFenceError::Unavailable
        ))
    );
}

#[test]
fn queues_part_row() {
    // Part reconciliation commits with the record, so no commit can be ambiguous about it.
    let op = publishing();
    let location = op.written_location.clone().unwrap();
    let writes = written_rows(record_write(&op).existing_read(None));
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[1].1.as_ref(), location.ulid.to_bytes());
    assert_eq!(
        cleanup_work(&writes[1]),
        reconcile_work(location, op.input.upload_id, 1)
    );
}

#[test]
fn writes_old_cleanup() {
    // A replaced part's bytes go through the cleanup queue in the same transaction.
    let old = BackendLocation {
        backend_path: "mybucket/old-part".to_string(),
        ..part_location(BACKEND)
    };
    let replaced = MultipartPart {
        part_number: 1,
        location: old.clone(),
        created_at: SystemTime::UNIX_EPOCH,
        backend_etag: None,
        piece: None,
    };
    let value = replaced.to_bytes().unwrap().into();
    let mut record = record_write(&publishing());
    let writes = written_rows(record.existing_read(Some(value)));
    assert_eq!(
        cleanup_work(&writes[2]),
        BlobCleanupWork::DeleteBlob { location: old }
    );
    assert_eq!(record.next(IoResult::Done), Ok(Next::Done(())));
}

fn failed(error: StorageError) -> IoResult {
    child(Err::<(), _>(UploadPartError::StorageError(error)))
}

#[test]
fn unknown_keeps_part() {
    // Only a proven refusal rolls the part back; any other commit failure may already
    // own the record, so the copy goes to reconciliation.
    for error in [
        StorageError::CommitFailed,
        StorageError::PersistError("journal".to_string()),
        StorageError::Timeout,
    ] {
        let mut op = publishing();
        let location = op.written_location.clone().unwrap();
        assert_eq!(
            op.next(failed(error.clone())),
            Err(UploadPartError::StorageError(error))
        );
        let calls = op.abort();
        let [IoCall::Write(writes), IoCall::Effect(release)] = calls.as_slice() else {
            panic!("expected reconciliation and release, got {calls:?}")
        };
        assert_eq!(
            cleanup_work(&writes[0]),
            reconcile_work(location.clone(), op.input.upload_id, 1)
        );
        let expected = BlobEffect::ReleaseReservation { id: location.ulid };
        assert_eq!(release.as_ref(), &Effect::blob(expected));
    }
}

#[test]
fn cut_commit_reconciles() {
    // A run cut off during the record transaction may have committed it.
    let mut op = publishing();
    assert!(matches!(
        op.abort().as_slice(),
        [IoCall::Write(_), IoCall::Effect(_)]
    ));
}

#[test]
fn retries_commit_conflict() {
    // The part bytes stay staged; only the record transaction runs again.
    let mut op = publishing();
    let location = op.written_location.clone();
    let turn = op.next(failed(StorageError::TransactionConflict));
    assert!(
        matches!(turn, Ok(Next::Call(IoCall::Delay(_)))),
        "backs off first"
    );
    let turn = op.next(IoResult::Woke);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(op.written_location, location);
    assert_eq!(op.conflicts, 1);
}

#[test]
fn conflict_exhausts_retries() {
    let mut op = publishing();
    op.conflicts = CONFLICT_RETRIES;
    assert_eq!(
        op.next(failed(StorageError::TransactionConflict)),
        Err(UploadPartError::StorageError(
            StorageError::TransactionConflict
        ))
    );
    // A proven refusal owns nothing, so the bytes are rolled back.
    assert!(matches!(op.abort().as_slice(), [IoCall::Child(_)]));
}

#[test]
fn release_failure_succeeds() {
    // A refused release runs after the part is committed, so it must not report failure;
    // the reconciliation row clears the reservation.
    let mut op = publishing();
    let location = op.written_location.clone().unwrap();
    let turn = op.next(child(Ok::<_, UploadPartError>(())));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(op.step, PartStep::Release);
    assert_eq!(op.abort(), Vec::new());
    let refused = child(Err::<(), _>(StorageError::Timeout));
    assert_eq!(
        op.next(refused),
        Ok(Next::Done(UploadPartResult { location }))
    );
}

#[test]
fn stale_fence_stops() {
    let mut op = part_op();
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Read(_)))));
    let invalid = IoResult::Values(vec![Some(Value::from(vec![0xFF]))]);
    assert_eq!(
        op.next(invalid),
        Err(UploadPartError::PurgeFence(PurgeFenceError::Invalid))
    );
}

#[tokio::test]
async fn missing_upload_rejected() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let context = DriverContext {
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

    let result = drive(
        UploadPartOperation::new(UploadPartInput {
            bucket: "mybucket".to_string(),
            key: "object.txt".to_string(),
            upload_id: Ulid::generate(),
            part_number: 1,
            content_length: None,
            body: None,
            created_by: test_user_id(),
            expected_checksums: Vec::new(),
        }),
        &context,
    )
    .await;

    assert!(matches!(result, Err(UploadPartError::NoSuchUpload)));
}
