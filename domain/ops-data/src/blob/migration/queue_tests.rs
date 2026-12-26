//! Tests encryption transition passes: retries, kept copies, retired sources and reclaims.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::encryption::SealPlan;
use aruna_core::structs::storage::format::{Compression, EncodingClass};
use aruna_core::structs::storage::format::{PithosLayout, StoredFormat};
use aruna_core::structs::storage::transition::{TransitionKind, TransitionTarget};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::handle::StorageHandle;
use std::time::SystemTime;
use ulid::Ulid;

fn pending(key: Option<BucketKeyRef>) -> BackendLocation {
    let layout = PithosLayout {
        stored_size: 9,
        metadata_digest: [1; 32],
        storage_generation: 0,
    };
    let format = key.map_or_else(StoredFormat::default, |key| {
        StoredFormat::pithos(layout, key)
    });
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: String::new(),
        ulid: Ulid::from_bytes([2; 16]),
        format,
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 9,
        hashes: Default::default(),
    }
}

#[test]
fn pending_keeps_source() {
    let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
    let newer = BucketKeyRef::new(source.bucket_id, 2);
    let other = BucketKeyRef::new(Ulid::from_bytes([4; 16]), 1);
    let locations = [
        pending(Some(source)),
        pending(Some(newer)),
        pending(Some(other)),
        pending(None),
        pending(Some(source)),
    ];
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let record = EncryptionTransition::new(TransitionKind::Decrypt, Some(source), target, 2, 1);
    assert_eq!(uses_key(&locations, source, &record), 2);
    assert_eq!(uses_key(&locations[1..4], source, &record), 0);
}

async fn settle(
    context: &DriverContext,
    bucket: &str,
    record: EncryptionTransition,
) -> Result<Option<Duration>, MigrationError> {
    drive(SettleTransitionOperation::new(bucket, record), context).await
}

async fn read_record(
    storage: &StorageHandle,
    bucket: &str,
) -> Result<Option<EncryptionTransition>, String> {
    let read = StorageEffect::Read {
        key_space: TRANSITION_KEYSPACE,
        key: bucket.as_bytes().to_vec().into(),
        txn_id: None,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            decode_transition(value).map_err(|error| error.to_string())
        }
        other => Err(other.label().to_string()),
    }
}

async fn exists(
    storage: &StorageHandle,
    key_space: &'static str,
    key: Vec<u8>,
    txn_id: Option<aruna_core::types::TxnId>,
) -> Result<bool, String> {
    let read = StorageEffect::Read {
        key_space,
        key: key.into(),
        txn_id,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => Ok(value.is_some()),
        other => Err(other.label().to_string()),
    }
}

/// Runs a [`SourceScan`] alone, in a snapshot of its own.
#[derive(Debug, PartialEq)]
struct ScanOperation(SourceScan);

impl Operation for ScanOperation {
    type Output = u64;
    type Error = MigrationError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::ReadSnapshot
    }

    fn first(&mut self) -> Turn<u64> {
        Ok(Next::Call(self.0.start()))
    }

    fn next(&mut self, result: IoResult) -> Turn<u64> {
        match self.0.step(result)? {
            Some(call) => Ok(Next::Call(call)),
            None => Ok(Next::Done(self.0.pending)),
        }
    }
}

fn transition() -> EncryptionTransition {
    let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    EncryptionTransition::new(TransitionKind::Decrypt, Some(source), target, 2, 1)
}

fn stored_child(record: EncryptionTransition) -> IoResult {
    let stored = StoredTransition {
        stored: true,
        record,
    };
    let outcome: Result<StoredTransition, MigrationError> = Ok(stored);
    IoResult::Child(ChildOutcome::new(outcome))
}

#[test]
fn empty_queue_ends() {
    let mut process = ProcessTransitionsOperation::new(None);
    assert!(matches!(
        process.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let page = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert_eq!(process.next(page), Ok(Next::Done(None)));
}

#[test]
fn waiting_transition_skipped() {
    let mut process = ProcessTransitionsOperation::new(None);
    process.stamp(1_000);
    process.first().unwrap();
    let row = (Key::from(b"b".to_vec()), Value::from(Vec::new()));
    let page = IoResult::Page {
        rows: vec![row],
        next: None,
    };
    assert!(matches!(
        process.next(page),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    let mut record = transition();
    record.retry_at_ms = Some(3_000);
    let value = Value::from(record.to_bytes().unwrap());
    let wait = Duration::from_secs(2);
    let answer = IoResult::Values(vec![Some(value)]);
    assert_eq!(process.next(answer), Ok(Next::Done(Some(wait))));
}

#[test]
fn empty_pass_settles() {
    let mut advance = AdvanceTransitionOperation::new("b".to_string(), transition(), None);
    assert!(matches!(
        advance.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let page = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    let turn = advance.next(page);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(advance.record.state, TransitionState::Cleanup);
}

#[test]
fn failed_pass_retries() {
    let mut advance = AdvanceTransitionOperation::new("b".to_string(), transition(), None);
    advance.stamp(5);
    advance.first().unwrap();
    advance.record.failed = 1;
    let page = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert!(matches!(
        advance.next(page),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(advance.record.retries, 1);
    let wait = RECHECK.saturating_mul(2);
    let answer = stored_child(advance.record.clone());
    assert_eq!(advance.next(answer), Ok(Next::Done(Some(wait))));
}

#[test]
fn replaced_record_kept() {
    let mut store = StoreTransitionOperation::new("b", transition());
    store.first().unwrap();
    let answer = IoResult::Values(vec![None]);
    let Ok(Next::Done(stored)) = store.next(answer) else {
        panic!("a missing record ends the store");
    };
    assert!(!stored.stored);
}

// An old copy is waited for while reclaim has it queued. One that reclaim keeps, for another
// version or because its storage keeps all, no longer holds the change open.
#[test]
fn queued_copy_awaited() {
    let copy = BlobLocationKey::new([7; 32], EncodingClass::Raw, BackendRef::node_default());
    let key = Key::from([&[0][..], &copy.to_bytes()].concat());
    let row = || Some(Value::from(vec![1]));
    for (rows, left) in [
        (vec![row(), row()], 1),
        (vec![row(), None], 0),
        (vec![None, None], 0),
    ] {
        let mut forget = ForgetRemovedOperation::new(1, vec![key.clone()]);
        forget.first().unwrap();
        let page = IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        assert!(matches!(forget.next(page), Ok(Next::Call(IoCall::Read(_)))));
        let turn = forget.next(IoResult::Values(rows));
        if left > 0 {
            assert_eq!(turn, Ok(Next::Done(left)));
            continue;
        }
        let gone = vec![(TRANSITION_CLEANUP_KEYSPACE, key.clone())];
        assert_eq!(turn, Ok(Next::Call(IoCall::Delete(gone))));
        assert_eq!(forget.next(IoResult::Done), Ok(Next::Done(left)));
    }
}

// A version that lost the record of its copy leaves its own bucket open and no other one waiting.
#[tokio::test]
async fn lost_record_blocks() {
    let context = context();
    let mut record = transition();
    record.state = TransitionState::Cleanup;
    let row = record.to_bytes().unwrap();
    put(&context, TRANSITION_KEYSPACE, b"b".to_vec(), row).await;
    put(
        &context,
        TRANSITION_QUEUE_KEYSPACE,
        b"b".to_vec(),
        Vec::new(),
    )
    .await;
    let version = BlobVersion::materialized(
        [7; 32],
        BackendRef::node_default(),
        EncodingClass::Raw,
        std::time::UNIX_EPOCH,
        Default::default(),
        None,
    );
    let key = VersionKey::new("b", "k", Ulid::from_bytes([2; 16]));
    let (key, row) = (key.to_bytes().unwrap(), version.to_bytes().unwrap());
    put(&context, BLOB_VERSIONS_KEYSPACE, key, row).await;
    let wait = settle(&context, "b", record).await;
    assert_eq!(wait, Ok(Some(RECHECK)));
    let stored = read_record(&context.storage_handle, "b").await;
    let stored = stored.unwrap().unwrap();
    assert_eq!(
        (stored.state, stored.finished_at_ms),
        (TransitionState::Blocked, None)
    );

    let mut queue = ProcessTransitionsOperation::new(None);
    queue.step = QueueStep::Advance;
    let failed = Err::<Option<Duration>, _>(MigrationError::Failed("one bucket".to_string()));
    let turn = queue.next(IoResult::Child(ChildOutcome::new(failed)));
    assert!(
        matches!(turn, Ok(Next::Call(IoCall::Page { .. }))),
        "{turn:?}"
    );
}

#[test]
fn unretired_reclaims_none() {
    let mut record = transition();
    record.source = None;
    let mut reclaim = ReclaimUploadsOperation::new(&record);
    assert_eq!(reclaim.first(), Ok(Next::Done(0)));
}

fn context() -> DriverContext {
    aruna_runner::testing::memory_context()
}

async fn put(context: &DriverContext, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    let write = StorageEffect::Write {
        key_space,
        key: key.into(),
        value: value.into(),
        txn_id: None,
    };
    let event = context.storage_handle.send_storage_effect(write).await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

#[tokio::test]
async fn pending_target_settles() {
    use aruna_core::structs::storage::format::StoredLayout;
    for generation in [1, 2] {
        let context = context();
        let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
        let plan = SealPlan {
            key: source,
            public_key: [4; 32],
            cipher: Default::default(),
            block_keys: Default::default(),
            storage_generation: 2,
        };
        let target = TransitionTarget {
            compression: Compression::Off,
            plan: Some(plan),
        };
        let mut record =
            EncryptionTransition::new(TransitionKind::Reencode, Some(source), target, 2, 1);
        record.state = TransitionState::Cleanup;
        put(
            &context,
            TRANSITION_KEYSPACE,
            b"b".to_vec(),
            record.to_bytes().unwrap(),
        )
        .await;
        put(
            &context,
            TRANSITION_QUEUE_KEYSPACE,
            b"b".to_vec(),
            Vec::new(),
        )
        .await;
        let mut location = pending(Some(source));
        let StoredLayout::Pithos(layout) = &mut location.format.layout else {
            panic!("expected Pithos")
        };
        layout.storage_generation = generation;
        let archive = aruna_core::structs::storage::blob::ArchiveKey::of(&location);
        put(
            &context,
            PENDING_LOCATION_KEYSPACE,
            archive.to_bytes(),
            location.to_bytes().unwrap(),
        )
        .await;
        let wait = settle(&context, "b", record).await.unwrap();
        let stored = read_record(&context.storage_handle, "b")
            .await
            .unwrap()
            .unwrap();
        if generation == 2 {
            assert_eq!(wait, None);
            assert_eq!(stored.reported_state(), TransitionState::Finished);
            assert!(stored.finished_at_ms.is_some());
        } else {
            assert_eq!(wait, Some(RECHECK));
            assert_eq!(
                (stored.state, stored.remaining, stored.finished_at_ms),
                (TransitionState::Blocked, 1, None)
            );
        }
    }
}

#[tokio::test]
async fn delete_failure_retained() {
    let context = context();
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let mut record = EncryptionTransition::new(TransitionKind::Decrypt, None, target, 2, 1);
    record.state = TransitionState::Cleanup;
    put(
        &context,
        TRANSITION_KEYSPACE,
        b"b".to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;
    let mut old = pending(None);
    let hash = aruna_core::structs::checksum::HASH_BLAKE3.to_string();
    old.hashes.insert(hash, vec![7; 32]);
    let old_key = old.location_key().unwrap().to_bytes();
    let cleanup = aruna_core::structs::storage::transition::cleanup_key("b", &old_key);
    put(&context, TRANSITION_CLEANUP_KEYSPACE, cleanup, Vec::new()).await;
    // Reclaim removed the location row, but the backend delete is still queued or failed.
    let work = BlobCleanupWork::DeleteBlob { location: old }
        .to_bytes()
        .unwrap();
    let work_key = Ulid::generate().to_bytes().to_vec();
    put(&context, BLOB_CLEANUP_KEYSPACE, work_key.clone(), work).await;

    let wait = settle(&context, "b", record.clone()).await.unwrap();

    assert_eq!(wait, Some(RECHECK));
    let stored = read_record(&context.storage_handle, "b")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.cleanup_remaining, 1);
    assert_eq!(stored.finished_at_ms, None);

    // Only a finished delete removes the work row; then the transition may finish.
    let delete = StorageEffect::Delete {
        key_space: BLOB_CLEANUP_KEYSPACE,
        key: work_key.into(),
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(delete).await;
    assert_eq!(settle(&context, "b", stored).await.unwrap(), None);
    let stored = read_record(&context.storage_handle, "b")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.reported_state(), TransitionState::Finished);
}

#[tokio::test]
async fn promoted_source_retried() {
    let context = context();
    let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
    let mut key = BucketKeyRecord::new(source, Ulid::nil(), [4; 32], 0);
    key.state = KeyState::Retiring;
    put(
        &context,
        BUCKET_KEY_KEYSPACE,
        source.key(),
        key.to_bytes().unwrap(),
    )
    .await;
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let mut record = EncryptionTransition::new(TransitionKind::Decrypt, Some(source), target, 2, 1);
    record.state = TransitionState::Cleanup;
    put(
        &context,
        TRANSITION_KEYSPACE,
        b"b".to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;
    put(
        &context,
        TRANSITION_QUEUE_KEYSPACE,
        b"b".to_vec(),
        Vec::new(),
    )
    .await;
    let mut location = pending(Some(source));
    location.hashes.insert("blake3".to_string(), vec![7; 32]);
    let version = BlobVersion::materialized(
        [7; 32],
        location.backend.clone(),
        location.format.encoding(),
        SystemTime::UNIX_EPOCH,
        Default::default(),
        None,
    );
    let version_key = VersionKey::new("b", "promoted", Ulid::generate())
        .to_bytes()
        .unwrap();
    put(
        &context,
        BLOB_VERSIONS_KEYSPACE,
        version_key.clone(),
        version.to_bytes().unwrap(),
    )
    .await;
    put(
        &context,
        BLOB_LOCATIONS_KEYSPACE,
        location.location_key().unwrap().to_bytes(),
        location.to_bytes().unwrap(),
    )
    .await;
    assert_eq!(settle(&context, "b", record).await.unwrap(), Some(RECHECK));
    let stored = read_record(&context.storage_handle, "b")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (stored.state, stored.remaining, stored.finished_at_ms),
        (TransitionState::Running, 1, None)
    );
    assert!(
        exists(
            &context.storage_handle,
            TRANSITION_QUEUE_KEYSPACE,
            b"b".to_vec(),
            None
        )
        .await
        .unwrap()
    );
    let read = StorageEffect::Read {
        key_space: BUCKET_KEY_KEYSPACE,
        key: source.key().into(),
        txn_id: None,
    };
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(value), ..
    }) = context.storage_handle.send_storage_effect(read).await
    else {
        panic!("source key missing")
    };
    assert_eq!(
        BucketKeyRecord::from_bytes(&value).unwrap().state,
        KeyState::Retiring
    );
    context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: version_key.into(),
            txn_id: None,
        })
        .await;
    assert_eq!(settle(&context, "b", stored).await.unwrap(), None);
}

#[tokio::test]
async fn promoted_reencode_retried() {
    use aruna_core::calls::{IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::structs::storage::blob::ArchiveKey;
    use aruna_core::structs::storage::format::StoredLayout;
    for kind in [
        TransitionKind::Reencode,
        TransitionKind::Encrypt,
        TransitionKind::Rotate,
        TransitionKind::Decrypt,
    ] {
        let context = context();
        let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
        let plan = SealPlan {
            key: if kind == TransitionKind::Rotate {
                BucketKeyRef::new(source.bucket_id, 2)
            } else {
                source
            },
            public_key: [4; 32],
            cipher: Default::default(),
            block_keys: Default::default(),
            storage_generation: 2,
        };
        let target = TransitionTarget {
            compression: Compression::Off,
            plan: (kind != TransitionKind::Decrypt).then_some(plan),
        };
        let mut record = EncryptionTransition::new(
            kind,
            (kind != TransitionKind::Encrypt).then_some(source),
            target,
            2,
            1,
        );
        let mut location = pending(Some(source));
        let version_key = VersionKey::new("b", "promoted", Ulid::generate());
        let version = BlobVersion::pending(
            ArchiveKey::of(&location),
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
        );
        let mut rewrite = RewriteVersionOperation::new(
            version_key.clone(),
            record.clone(),
            SystemTime::UNIX_EPOCH,
        );
        rewrite.first().unwrap();
        let read = IoResult::Values(vec![Some(version.to_bytes().unwrap().into())]);
        let step = rewrite.next(read);
        assert!(matches!(
            step,
            Ok(Next::Then {
                output: RewriteOutcome::Skipped,
                ..
            })
        ));
        let pending_key = ArchiveKey::of(&location).to_bytes();
        put(
            &context,
            PENDING_LOCATION_KEYSPACE,
            pending_key.clone(),
            location.to_bytes().unwrap(),
        )
        .await;
        record.state = TransitionState::Cleanup;
        put(
            &context,
            TRANSITION_KEYSPACE,
            b"b".to_vec(),
            record.to_bytes().unwrap(),
        )
        .await;
        put(
            &context,
            TRANSITION_QUEUE_KEYSPACE,
            b"b".to_vec(),
            Vec::new(),
        )
        .await;
        location.hashes.insert("blake3".to_string(), vec![7; 32]);
        let version = BlobVersion::materialized(
            [7; 32],
            location.backend.clone(),
            location.format.encoding(),
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
        );
        put(
            &context,
            BLOB_VERSIONS_KEYSPACE,
            version_key.to_bytes().unwrap(),
            version.to_bytes().unwrap(),
        )
        .await;
        put(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            location.location_key().unwrap().to_bytes(),
            location.to_bytes().unwrap(),
        )
        .await;
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Delete {
                key_space: PENDING_LOCATION_KEYSPACE,
                key: pending_key.into(),
                txn_id: None,
            })
            .await;
        assert_eq!(settle(&context, "b", record).await.unwrap(), Some(RECHECK));
        let stored = read_record(&context.storage_handle, "b")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (stored.state, stored.remaining, stored.finished_at_ms),
            (TransitionState::Running, 1, None)
        );
        assert!(
            exists(
                &context.storage_handle,
                TRANSITION_QUEUE_KEYSPACE,
                b"b".to_vec(),
                None
            )
            .await
            .unwrap()
        );
        if kind == TransitionKind::Decrypt {
            location.format = StoredFormat::default();
        } else {
            let StoredLayout::Pithos(layout) = &mut location.format.layout else {
                panic!("expected Pithos")
            };
            layout.storage_generation = 2;
            location.format.encryption =
                aruna_core::structs::storage::format::StoredEncryption::Pithos(Box::new(plan.key));
        }
        put(
            &context,
            BLOB_LOCATIONS_KEYSPACE,
            location.location_key().unwrap().to_bytes(),
            location.to_bytes().unwrap(),
        )
        .await;
        let version = BlobVersion::materialized(
            [7; 32],
            location.backend.clone(),
            location.format.encoding(),
            SystemTime::UNIX_EPOCH,
            Default::default(),
            None,
        );
        put(
            &context,
            BLOB_VERSIONS_KEYSPACE,
            version_key.to_bytes().unwrap(),
            version.to_bytes().unwrap(),
        )
        .await;
        assert_eq!(settle(&context, "b", stored).await.unwrap(), None);
    }
}

#[test]
fn retired_sessions_only() {
    let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
    let newer = BucketKeyRef::new(source.bucket_id, 2);
    let status = |key, seed| UnlockStatus {
        key,
        session_id: Ulid::from_bytes([seed; 16]),
        sequence: ulid::Ulid::from_parts(1, 1),
        deadline_ms: None,
        active: true,
        unlocked_at: SystemTime::UNIX_EPOCH,
        remaining: None,
        max_remaining: None,
    };
    let generations = [status(source, 5), status(newer, 6)];
    let plan = |key| SealPlan {
        key,
        public_key: [2; 32],
        cipher: Default::default(),
        block_keys: Default::default(),
        storage_generation: 3,
    };
    let rotate = TransitionTarget {
        compression: Compression::Off,
        plan: Some(plan(newer)),
    };
    let kind = TransitionKind::Rotate;
    let rotation = EncryptionTransition::new(kind, Some(source), rotate, 3, 1);
    let retired = retired_sessions(&generations, &rotation);
    assert_eq!(retired.len(), 1);
    assert_eq!(retired[0].key, source);

    // A re-encode keeps its key, so nothing retires.
    let same = TransitionTarget {
        compression: Compression::Off,
        plan: Some(plan(source)),
    };
    let kind = TransitionKind::Reencode;
    let reencode = EncryptionTransition::new(kind, Some(source), same, 3, 1);
    assert!(retired_sessions(&generations, &reencode).is_empty());
}

#[tokio::test]
async fn reclaim_between_reads() {
    // A reclaim commits after the cleanup check began: the check must still see the copy.
    let context = context();
    let storage = &context.storage_handle;
    let mut old = pending(None);
    let hash = aruna_core::structs::checksum::HASH_BLAKE3.to_string();
    old.hashes.insert(hash, vec![7; 32]);
    let old_key = old.location_key().unwrap().to_bytes();
    let cleanup = aruna_core::structs::storage::transition::cleanup_key("b", &old_key);
    put(
        &context,
        TRANSITION_CLEANUP_KEYSPACE,
        cleanup.clone(),
        Vec::new(),
    )
    .await;
    let row = old.to_bytes().unwrap();
    put(&context, BLOB_LOCATIONS_KEYSPACE, old_key.clone(), row).await;
    let delete = StorageEffect::Delete {
        key_space: BLOB_LOCATIONS_KEYSPACE,
        key: old_key.into(),
        txn_id: None,
    };
    storage.send_storage_effect(delete).await;
    let work = BlobCleanupWork::DeleteBlob { location: old }
        .to_bytes()
        .unwrap();
    put(
        &context,
        BLOB_CLEANUP_KEYSPACE,
        Ulid::generate().to_bytes().to_vec(),
        work,
    )
    .await;
    let prefix = aruna_core::structs::storage::transition::cleanup_prefix("b").len();
    assert!(
        exists(storage, TRANSITION_CLEANUP_KEYSPACE, cleanup.clone(), None)
            .await
            .unwrap()
    );
    // A later check sees the queued delete instead and still keeps the copy.
    let forget = ForgetRemovedOperation::new(prefix, vec![cleanup.into()]);
    let left = drive(forget, &context).await;
    assert_eq!(left, Ok(1));
}

fn source_envelope(source: BucketKeyRef) -> ObjectEnvelope {
    use aruna_core::compute::SecretBytes;
    use aruna_core::structs::storage::abe::{EnvelopePlan, create_envelope, create_parameters};
    let private = SecretBytes::new(vec![9; 32]);
    let realm = RealmId::from_bytes([3; 32]);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let parameters = create_parameters(&private, realm, node, source);
    let plan = EnvelopePlan {
        parameters: parameters.unwrap(),
        epoch: 1,
        write_id: Ulid::generate(),
        object_key: "k".to_string(),
        bucket_public: [4; 32],
    };
    create_envelope(plan, &mut aruna_core::key_seal::SeedRng::new(&[7; 32]))
        .unwrap()
        .0
}

#[tokio::test]
async fn retirement_pages_rows() {
    let context = context();
    let storage = &context.storage_handle;
    let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let record = EncryptionTransition::new(TransitionKind::Decrypt, Some(source), target, 2, 1);
    let envelope = source_envelope(source).to_bytes().unwrap();
    let id = Ulid::generate().to_bytes().to_vec();
    put(
        &context,
        ABE_ENVELOPE_KEYSPACE,
        id.clone(),
        envelope.clone(),
    )
    .await;
    let rows = 2 * PAGE + 1;
    for _ in 0..rows {
        let version = VersionKey::new("b", "k", Ulid::generate())
            .to_bytes()
            .unwrap();
        put(&context, ABE_VERSION_KEYSPACE, version, id.clone()).await;
        let upload = Ulid::generate().to_bytes().to_vec();
        put(&context, ABE_PENDING_KEYSPACE, upload, envelope.clone()).await;
    }
    let scan = SourceScan::new("b", &record).unwrap();
    let counted = drive(ScanOperation(scan), &context).await;
    let reclaimed = drive(ReclaimUploadsOperation::new(&record), &context).await;
    let (left, _) = aruna_storage::scan::iter_prefix_page(
        storage,
        ABE_PENDING_KEYSPACE,
        None,
        None,
        PAGE,
        None,
    )
    .await
    .unwrap();

    // Both walks cross two page boundaries; reclaim deletes one page per batch.
    assert_eq!(counted, Ok(rows as u64));
    assert_eq!(reclaimed, Ok(rows as u64));
    assert!(left.is_empty());
}

#[tokio::test]
async fn retirement_waits_envelopes() {
    let context = context();
    let source = BucketKeyRef::new(Ulid::from_bytes([3; 16]), 1);
    let mut key = BucketKeyRecord::new(source, Ulid::nil(), [4; 32], 0);
    key.state = KeyState::Retiring;
    let key_row = key.to_bytes().unwrap();
    put(&context, BUCKET_KEY_KEYSPACE, source.key(), key_row).await;
    let plan = SealPlan {
        key: BucketKeyRef::new(source.bucket_id, 2),
        public_key: [4; 32],
        cipher: Default::default(),
        block_keys: Default::default(),
        storage_generation: 2,
    };
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: Some(plan),
    };
    let mut record = EncryptionTransition::new(TransitionKind::Rotate, Some(source), target, 2, 1);
    record.state = TransitionState::Cleanup;
    let row = record.to_bytes().unwrap();
    put(&context, TRANSITION_KEYSPACE, b"b".to_vec(), row).await;
    put(
        &context,
        TRANSITION_QUEUE_KEYSPACE,
        b"b".to_vec(),
        Vec::new(),
    )
    .await;
    let envelope = source_envelope(source);
    // An unfinished upload that captured the source never completes and never blocks.
    let upload = Ulid::generate().to_bytes().to_vec();
    let upload_row = envelope.to_bytes().unwrap();
    put(&context, ABE_PENDING_KEYSPACE, upload.clone(), upload_row).await;
    // A pending copy still needs the source key's recovery wrap.
    let copy = PendingCopy {
        source: envelope,
        archive: aruna_core::structs::storage::blob::ArchiveKey::of(&pending(Some(source))),
    };
    let version = VersionKey::new("b", "copy", Ulid::generate());
    let copy_row = crate::s3::abe_copies::copy_row(source.bucket_id, &version).unwrap();
    let value = copy.to_bytes().unwrap();
    put(&context, ABE_COPY_KEYSPACE, copy_row.clone(), value).await;
    let storage = &context.storage_handle;

    assert_eq!(settle(&context, "b", record).await.unwrap(), Some(RECHECK));
    let stored = read_record(storage, "b").await.unwrap().unwrap();
    assert_eq!(
        (stored.state, stored.remaining),
        (TransitionState::Blocked, 1)
    );

    let delete = StorageEffect::Delete {
        key_space: ABE_COPY_KEYSPACE,
        key: copy_row.into(),
        txn_id: None,
    };
    storage.send_storage_effect(delete).await;
    assert_eq!(settle(&context, "b", stored).await.unwrap(), None);
    let stored = read_record(storage, "b").await.unwrap().unwrap();
    assert_eq!(stored.reported_state(), TransitionState::Finished);
    let read = StorageEffect::Read {
        key_space: BUCKET_KEY_KEYSPACE,
        key: source.key().into(),
        txn_id: None,
    };
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(row), ..
    }) = storage.send_storage_effect(read).await
    else {
        panic!("source key missing")
    };
    assert_eq!(
        BucketKeyRecord::from_bytes(&row).unwrap().state,
        KeyState::Retired
    );
    assert!(
        !exists(storage, ABE_PENDING_KEYSPACE, upload, None)
            .await
            .unwrap()
    );
}
