//! Tests import rule removal: kept links and storage, row cleanup and provider bucket settling.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::bucket::rename::tests::rule;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;

fn page(rows: usize) -> IoResult {
    IoResult::Page {
        rows: (0..rows)
            .map(|row| (Key::from(vec![row as u8]), Value::from(Vec::new())))
            .collect(),
        next: None,
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

/// Answers scans until no space is left, checks the queued claims and returns the next turn.
fn drain(operation: &mut RemoveImportOperation) -> RemoveTurn {
    loop {
        match operation.next(page(0)) {
            Ok(Next::Call(IoCall::Page { space, .. })) => {
                assert!([IMPORT_INTENT_KEYSPACE, IMPORT_PATTERN_KEYSPACE].contains(&space));
            }
            Ok(Next::Call(IoCall::Write(writes))) => {
                let works: Vec<_> = (writes.iter())
                    .map(|(_, _, value)| BlobCleanupWork::from_bytes(value).unwrap())
                    .collect();
                assert!(matches!(
                    works.as_slice(),
                    [
                        BlobCleanupWork::DropClaims { .. },
                        BlobCleanupWork::DropRows { .. }
                    ]
                ));
                return operation.next(IoResult::Done);
            }
            other => return other,
        }
    }
}

fn unmarked(operation: &mut RemoveImportOperation, turn: RemoveTurn) {
    let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
        panic!("expected the mark delete, got {turn:?}")
    };
    assert_eq!(deletes[0].0, IMPORT_REMOVAL_KEYSPACE);
    assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(())));
}

fn dropping() -> DropRule {
    let mut drop = DropRule::new(Ulid::from_parts(1, 1), Ulid::from_parts(2, 2));
    assert_eq!(drop.transaction(), TransactionMode::Write);
    assert!(matches!(drop.first(), Ok(Next::Call(IoCall::Read(_)))));
    drop
}

fn rule_rows(rule: &BackendImport) -> IoResult {
    IoResult::Values(vec![Some(rule.to_bytes().unwrap().into()), None])
}

#[test]
fn missing_rule_refused() {
    let turn = dropping().next(IoResult::Values(vec![None, None]));
    assert_eq!(turn, Err(ImportRuleError::NotFound));
}

#[test]
fn keeps_filled_link() {
    let mut drop = dropping();
    let turn = drop.next(rule_rows(&rule()));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { limit: 1, .. }))
    ));
    assert_eq!(
        drop.next(page(1)),
        Err(ImportRuleError::Conflict(LINKED_FILES.to_string()))
    );
}

/// A 1:1 link of `bucket` and its storage, which has no shared bucket.
fn mapped() -> (BackendImport, GroupStorage) {
    let mut rule = rule();
    rule.backend_prefix = "lab/".to_string();
    rule.write_pattern = aruna_core::structs::storage::backend_import::PLAIN_PATTERN.to_string();
    assert!(rule.mapped_bucket().is_some());
    let record = GroupStorage {
        backend_id: rule.backend_id,
        group_id: rule.group_id,
        name: "lab".to_string(),
        kind: aruna_core::structs::storage::group_backend::GroupBackendKind::S3,
        public_config: Default::default(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup: Default::default(),
    };
    (rule, record)
}

#[test]
fn keeps_only_storage() {
    // A 1:1 link on a storage without a shared bucket is all the bucket has.
    let (rule, record) = mapped();
    let mut drop = dropping();
    drop.next(rule_rows(&rule)).unwrap();
    let read = IoResult::Values(vec![
        Some(record.to_bytes().unwrap().into()),
        Some(Value::from(vec![1])),
        None,
    ]);
    assert_eq!(
        drop.next(read),
        Err(ImportRuleError::Conflict(ONLY_STORAGE.to_string()))
    );
}

/// Drops the link of a bucket with an overflow row up to the page of the group's rules.
fn limited() -> (DropRule, BackendImport) {
    let (rule, mut record) = mapped();
    let shared = ("default_bucket".to_string(), "lab-shared".to_string());
    record.public_config.extend([shared]);
    let mut drop = dropping();
    assert_eq!(drop.import_id, rule.import_id);
    drop.next(rule_rows(&rule)).unwrap();
    let turn = drop.next(IoResult::Values(vec![
        Some(record.to_bytes().unwrap().into()),
        Some(Value::from(vec![1])),
        Some(Value::from(vec![1])),
    ]));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { space, .. })) if space == BACKEND_IMPORT_KEYSPACE
    ));
    (drop, rule)
}

fn rule_page(rules: &[&BackendImport]) -> IoResult {
    let rows = rules.iter();
    IoResult::Page {
        rows: rows
            .map(|rule| (rule.key(), rule.to_bytes().unwrap().into()))
            .collect(),
        next: None,
    }
}

#[test]
fn keeps_several_links() {
    // One of several provider buckets never ends alone, whether it takes new files or not.
    let (mut drop, rule) = limited();
    let mut second = rule.clone();
    second.import_id = Ulid::from_parts(5, 5);
    second.backend_prefix = "lab-2/".to_string();
    assert_eq!(
        drop.next(rule_page(&[&rule, &second])),
        Err(ImportRuleError::Conflict(SEVERAL_BUCKETS.to_string()))
    );
}

#[test]
fn last_link_clears() {
    // The only link takes the limits and the count of its files with it.
    let (mut drop, rule) = limited();
    let mut other = rule.clone();
    (other.import_id, other.bucket) = (Ulid::from_parts(5, 5), "other".to_string());
    drop.next(rule_page(&[&rule, &other])).unwrap();
    let Ok(Next::Call(IoCall::Delete(deletes))) = drop.next(page(0)) else {
        panic!("expected the rule delete");
    };
    let limits = overflow_key(rule.group_id, &rule.bucket);
    assert!(deletes.contains(&(BUCKET_OVERFLOW_KEYSPACE, limits)));
    let count = count_key(rule.import_id);
    assert!(deletes.contains(&(IMPORT_COUNT_KEYSPACE, count)));
}

#[test]
fn marks_removed_rule() {
    let mut drop = dropping();
    let turn = drop.next(rule_rows(&rule()));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { space, limit: 1, .. })) if space == BLOB_VERSIONS_KEYSPACE
    ));
    let Ok(Next::Call(IoCall::Delete(deletes))) = drop.next(page(0)) else {
        panic!("expected the rule delete");
    };
    let spaces: Vec<_> = deletes.iter().map(|(space, _)| *space).collect();
    assert_eq!(spaces, [BACKEND_IMPORT_KEYSPACE, IMPORT_DISCOVERY_KEYSPACE]);
    // The mark commits with the rule deletion, before any row goes.
    let Ok(Next::Call(IoCall::Write(writes))) = drop.next(IoResult::Done) else {
        panic!("expected the removal mark");
    };
    assert_eq!(writes[0].0, IMPORT_REMOVAL_KEYSPACE);
    assert_eq!(writes[0].1, mark_key(Ulid::from_parts(2, 2)));
    assert_eq!(drop.next(IoResult::Done), Ok(Next::Done(rule().bucket)));
}

#[test]
fn rows_follow_rule() {
    let mut operation = RemoveImportOperation::new(Ulid::from_parts(1, 1), Ulid::from_parts(2, 2));
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let dropped = child(Ok::<_, ImportRuleError>("bucket".to_string()));
    let queue = operation.next(dropped);
    assert!(
        matches!(queue, Ok(Next::Call(IoCall::Page { space, .. })) if space == BLOB_CLEANUP_KEYSPACE)
    );
    assert!(matches!(
        operation.next(page(0)),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    assert!(matches!(
        operation.next(page(2)),
        Ok(Next::Call(IoCall::Delete(_)))
    ));
    operation.next(IoResult::Done).unwrap();
    let turn = drain(&mut operation);
    unmarked(&mut operation, turn);
}

/// A resumed removal after the read of its removal mark, answered with `value`, and of a
/// cleanup queue without releases.
fn resumed(value: Option<Vec<u8>>) -> (RemoveImportOperation, RemoveTurn) {
    let mut operation = RemoveImportOperation::resume(Ulid::from_parts(2, 2));
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    let queue = operation.next(IoResult::Values(vec![value.map(Into::into)]));
    assert!(matches!(
        queue,
        Ok(Next::Call(IoCall::Page {
            space: BLOB_CLEANUP_KEYSPACE,
            ..
        }))
    ));
    let turn = operation.next(page(0));
    (operation, turn)
}

/// The planned release of a purged file of rule `import_id`.
fn planned(import_id: Ulid) -> IoResult {
    use aruna_core::structs::storage::blob::BackendLocation;
    let location = BackendLocation {
        backend: BackendRef::Group(cleanup().backend_id),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: "team-a-x/a.csv".to_string(),
        ulid: Ulid::from_parts(5, 5),
        format: Default::default(),
        created_by: Default::default(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 3,
        hashes: Default::default(),
    };
    let work = BlobCleanupWork::ReleasePlanned {
        job_id: Ulid::from_parts(6, 6),
        location,
        import_id,
        version_id: Ulid::from_parts(7, 7),
        version: String::new(),
    };
    IoResult::Page {
        rows: vec![(Key::from(vec![1]), work.to_bytes().unwrap().into())],
        next: None,
    }
}

#[test]
fn waits_for_releases() {
    // The release deletes an unversioned file only by the ETag in the rule's row, so the rows stay
    // until it was tried. One that the provider refused is tried again without them.
    let own = Ulid::from_parts(2, 2);
    let resume = |import_id| {
        let mut operation = RemoveImportOperation::resume(own);
        operation.first().unwrap();
        let mark: Value = marked(Some(cleanup())).into();
        operation.next(IoResult::Values(vec![Some(mark)])).unwrap();
        let turn = operation.next(planned(import_id));
        (operation, turn)
    };
    let scans = |turn: &RemoveTurn| matches!(turn, Ok(Next::Call(IoCall::Page { space, .. })) if *space == IMPORTED_OBJECT_KEYSPACE);
    assert!(scans(&resume(Ulid::from_parts(8, 8)).1));
    for (claim, waits) in [(None, true), (Some(Value::from(vec![1])), false)] {
        let (mut operation, turn) = resume(own);
        assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
        let turn = operation.next(IoResult::Values(vec![claim]));
        assert_eq!((turn.is_err(), scans(&turn)), (waits, !waits));
    }

    // A person who removes the link is not kept waiting: the schedule goes on.
    let mut removal = RemoveImportOperation::new(Ulid::from_parts(1, 1), own);
    removal.first().unwrap();
    let dropped = child(Ok::<_, ImportRuleError>("bucket".to_string()));
    removal.next(dropped).unwrap();
    removal.next(planned(own)).unwrap();
    let turn = removal.next(IoResult::Values(vec![None]));
    assert!(matches!(turn, Ok(Next::Then { calls, .. }) if calls.len() == 1));
}

fn marked(cleanup: Option<ProviderCleanup>) -> Vec<u8> {
    let bucket = "bucket".to_string();
    RemovalMark { bucket, cleanup }.to_bytes().unwrap()
}

fn cleanup() -> ProviderCleanup {
    ProviderCleanup {
        backend_id: Ulid::from_parts(4, 4),
        bucket: "team-a-x".to_string(),
    }
}

fn deleting() -> GroupStorage {
    use aruna_core::structs::storage::cleanup::CleanupStrategy;
    use aruna_core::structs::storage::group_backend::GroupBackendKind;
    GroupStorage {
        backend_id: cleanup().backend_id,
        group_id: Ulid::from_parts(1, 1),
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: [("bucket:team-a-x", "deleting"), ("bucket:other", "found")]
            .into_iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    }
}

/// Settles a provider bucket and answers the record written with the mark's removal.
fn settled(deleted: bool) -> GroupStorage {
    let mut settle = SettleProvider {
        import_id: Ulid::from_parts(2, 2),
        cleanup: cleanup(),
        deleted,
        step: SettleStep::Record,
    };
    assert_eq!(settle.transaction(), TransactionMode::Write);
    settle.first().unwrap();
    let record = IoResult::Values(vec![Some(deleting().to_bytes().unwrap().into())]);
    let Ok(Next::Call(IoCall::Write(writes))) = settle.next(record) else {
        panic!("expected the record");
    };
    let record = GroupStorage::from_bytes(&writes[0].2).unwrap();
    // The mark goes in the same transaction as the record.
    let Ok(Next::Call(IoCall::Delete(deletes))) = settle.next(IoResult::Done) else {
        panic!("expected the mark delete");
    };
    assert_eq!(deletes[0].0, IMPORT_REMOVAL_KEYSPACE);
    assert_eq!(settle.next(IoResult::Done), Ok(Next::Done(())));
    record
}

#[test]
fn settles_provider_bucket() {
    let deleted = settled(true);
    assert_eq!(deleted.bucket_state("team-a-x"), None);
    assert_eq!(deleted.bucket_state("other"), Some("found"));
    // A bucket with objects stays, and Aruna still knows it created it.
    assert_eq!(settled(false).bucket_state("team-a-x"), Some("created"));
}

#[test]
fn provider_drop_settles() {
    let (mut operation, _) = resumed(Some(marked(Some(cleanup()))));
    let expected = Effect::blob(BlobEffect::DeleteEmptyBucket {
        backend: BackendRef::Group(cleanup().backend_id),
        bucket: "team-a-x".to_string(),
    });
    assert_eq!(drain(&mut operation), Ok(Next::Call(expected.into())));
    let dropped = Event::blob(BlobEvent::BucketDeleted { deleted: true });
    let turn = operation.next(IoResult::Event(Box::new(dropped)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let settled = child(Ok::<_, ImportRuleError>(()));
    assert_eq!(operation.next(settled), Ok(Next::Done(())));
}

#[test]
fn failed_cleanup_retries() {
    // Nothing is written, so the mark and the `deleting` fence stay for the next run.
    let (mut operation, _) = resumed(Some(marked(Some(cleanup()))));
    drain(&mut operation).unwrap();
    let failure = aruna_core::errors::BlobError::WriteError("unreachable".to_string());
    let failed = Event::blob(BlobEvent::Error(failure));
    assert!(operation.next(IoResult::Event(Box::new(failed))).is_err());
}

#[tokio::test]
async fn keeps_mark_stored() {
    use aruna_core::handle::Handle as _;
    use aruna_runner::driver::{DriverContext, drive};
    let storage_handle = aruna_storage::storage::memory::MemoryStorage::open();
    let context = DriverContext {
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
    let import_id = Ulid::from_parts(2, 2);
    let mut writes = record_writes(&deleting()).unwrap();
    let mark_key: Key = import_id.to_bytes().to_vec().into();
    let mark_value: Value = marked(Some(cleanup())).into();
    writes.push((IMPORT_REMOVAL_KEYSPACE, mark_key.clone(), mark_value));
    let write = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    storage_handle.send_effect(Effect::Storage(write)).await;
    // Without a reachable storage the bucket stays; the next run finds mark and fence.
    let result = drive(RemoveImportOperation::resume(import_id), &context).await;
    assert!(result.is_err());
    let read = |key_space: &'static str, key: Key| {
        let effect = StorageEffect::Read {
            key_space,
            key,
            txn_id: None,
        };
        storage_handle.send_effect(Effect::Storage(effect))
    };
    let Event::Storage(StorageEvent::ReadResult { value, .. }) =
        read(IMPORT_REMOVAL_KEYSPACE, mark_key).await
    else {
        panic!("mark read failed")
    };
    let cleanup = RemovalMark::from_bytes(&value.unwrap()).unwrap().cleanup;
    assert_eq!(
        cleanup.map(|cleanup| cleanup.bucket).as_deref(),
        Some("team-a-x")
    );
    let key = backend_key(deleting().backend_id);
    let Event::Storage(StorageEvent::ReadResult { value, .. }) =
        read(STORAGE_BACKEND_KEYSPACE, key).await
    else {
        panic!("record read failed")
    };
    let record = GroupStorage::from_bytes(&value.unwrap()).unwrap();
    assert_eq!(record.bucket_state("team-a-x"), Some(BUCKET_DELETING));
}

#[tokio::test]
async fn settles_move_intents() {
    // A removed rule's move intents are queued for settlement, with their data, before
    // they go; an upload's intent just goes.
    use aruna_core::handle::Handle as _;
    use aruna_core::structs::storage::backend_import::intent_key;
    use aruna_runner::driver::{DriverContext, drive};
    let storage_handle = aruna_storage::storage::memory::MemoryStorage::open();
    let context = DriverContext {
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
    let import_id = Ulid::from_parts(2, 2);
    let intent = |mover| WriteIntent {
        key: "a.csv".to_string(),
        version_id: Ulid::from_parts(3, 3),
        backend: BackendRef::node_default(),
        created_by: Default::default(),
        written: None,
        mover,
        condition: Default::default(),
        refused: false,
    };
    let (moved, uploaded) = (intent(Some(7)), intent(None));
    let moved_key = intent_key(import_id, "raw/a.csv~X", moved.version_id);
    let uploaded_key = intent_key(import_id, "raw/a.csv", uploaded.version_id);
    let writes = vec![
        (
            IMPORT_REMOVAL_KEYSPACE,
            import_id.to_bytes().to_vec().into(),
            marked(None).into(),
        ),
        (
            IMPORT_INTENT_KEYSPACE,
            moved_key.clone(),
            moved.to_bytes().unwrap().into(),
        ),
        (
            IMPORT_INTENT_KEYSPACE,
            uploaded_key.clone(),
            uploaded.to_bytes().unwrap().into(),
        ),
    ];
    let write = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    storage_handle.send_effect(Effect::Storage(write)).await;
    drive(RemoveImportOperation::resume(import_id), &context)
        .await
        .unwrap();
    let read = |key_space: &'static str, key: Key| {
        let effect = StorageEffect::Read {
            key_space,
            key,
            txn_id: None,
        };
        storage_handle.send_effect(Effect::Storage(effect))
    };
    for key in [moved_key.clone(), uploaded_key.clone()] {
        let Event::Storage(StorageEvent::ReadResult { value, .. }) =
            read(IMPORT_INTENT_KEYSPACE, key).await
        else {
            panic!("intent read failed")
        };
        assert!(value.is_none());
    }
    let Event::Storage(StorageEvent::ReadResult { value, .. }) =
        read(BLOB_CLEANUP_KEYSPACE, moved_key.clone()).await
    else {
        panic!("work read failed")
    };
    let work = BlobCleanupWork::from_bytes(&value.unwrap()).unwrap();
    let expected = BlobCleanupWork::SettleMove {
        version: VersionKey::new("bucket", "a.csv", moved.version_id),
        intents: vec![(moved_key.to_vec(), moved)],
    };
    assert_eq!(work, expected);
    let Event::Storage(StorageEvent::ReadResult { value, .. }) =
        read(BLOB_CLEANUP_KEYSPACE, uploaded_key).await
    else {
        panic!("work read failed")
    };
    assert!(value.is_none());
}

#[test]
fn resumes_row_removal() {
    let (mut operation, turn) = resumed(Some(marked(None)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
    let turn = drain(&mut operation);
    unmarked(&mut operation, turn);

    // A resumed removal without a mark still clears the rows left behind.
    let (_, turn) = resumed(None);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
}
