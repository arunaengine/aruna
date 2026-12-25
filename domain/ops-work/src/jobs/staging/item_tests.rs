//! Tests of the calls and results of staging one item.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::jobs::staging::pure_tests::{child_answer, test_bucket, test_run};
use aruna_core::bucket_read::GetBucketError;
use aruna_core::errors::{StagingSourceError, StorageError};
use aruna_core::events::Event;
use aruna_core::jobs::{JobEvent, JobStops};
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef, ensure_confined_path};
use aruna_core::structs::storage::distribution::route::RouteError;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::user::id::UserId;
use aruna_ops_data::distribution::guard::GuardError;

fn paths() -> (String, String) {
    ("src/a".to_string(), "copy/a".to_string())
}

fn bucket_answer() -> IoResult {
    let run = test_run();
    child_answer(Ok::<_, GetBucketError>(test_bucket(&run.spec)))
}

fn item() -> StagingJobItem {
    StagingJobItem {
        source_path: "src/a".to_string(),
        target_key: "copy/a".to_string(),
    }
}

fn item_run() -> RunItemOperation {
    let run = test_run();
    let checkpoint = aruna_core::staging_checkpoint::initial_checkpoint(&run.spec);
    RunItemOperation::new(run, item(), checkpoint)
}

// The submitter's rules decide before anything is written: no rule, no access.
#[test]
fn stage_checks_access() {
    let mut stage = StageItemOperation::new(test_run(), paths(), Vec::new(), 0);
    assert!(matches!(stage.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert!(matches!(
        stage.next(bucket_answer()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let rules = child_answer(Ok::<_, AuthorizationError>(PermissionRules::default()));
    assert_eq!(
        stage.next(rules),
        Err(ItemFailure::Denied("permission denied".to_string()))
    );
}

// A destination replaced since the submission ends the job, not only the item.
#[test]
fn replaced_bucket_lasts() {
    let run = test_run();
    let mut bucket = test_bucket(&run.spec);
    bucket.group_id = ulid::Ulid::from_bytes([9; 16]);
    let mut stage = StageItemOperation::new(run, paths(), Vec::new(), 0);
    stage.first().unwrap();
    let answer = child_answer(Ok::<_, GetBucketError>(bucket));
    assert!(matches!(stage.next(answer), Err(ItemFailure::Lasting(_))));
}

// A version without its replication seed is no success, whatever the write did.
#[test]
fn seed_failure_fails() {
    let mut stage = StageItemOperation::new(test_run(), paths(), Vec::new(), 0);
    stage.step = StageStep::Replicate(4);
    let failed = child_answer(Err::<bool, _>(IoError::Codec("full".to_string())));
    assert!(matches!(stage.next(failed), Err(ItemFailure::Stage(_))));
}

// An ordinary bucket has one writer, so nothing is imported elsewhere.
#[test]
fn ordinary_bucket_here() {
    let mut elsewhere = ElsewhereOperation::new(test_run(), "copy/a".to_string());
    elsewhere.first().unwrap();
    assert_eq!(elsewhere.next(bucket_answer()), Ok(Next::Done(false)));
}

// An item another coordinator imports counts as done and fails nothing.
#[test]
fn item_elsewhere_skipped() {
    let mut run = item_run();
    run.first().unwrap();
    let Ok(Next::Done(checkpoint)) = run.next(child_answer(Ok::<_, ItemFailure>(true))) else {
        panic!("the item is skipped");
    };
    assert_eq!(checkpoint.items_done, 1);
    assert_eq!(checkpoint.items_current, 0);
}

// A failed item is recorded unless its key moved to another coordinator meanwhile.
#[test]
fn failed_item_recorded() {
    let failed = || child_answer(Err::<u64, _>(ItemFailure::Stage("no".to_string())));
    let mut run = item_run();
    run.step = RunStep::Stage;
    assert!(matches!(
        run.next(failed()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let Ok(Next::Done(checkpoint)) = run.next(child_answer(Ok::<_, ItemFailure>(false))) else {
        panic!("the item ends");
    };
    assert_eq!((checkpoint.items_done, checkpoint.items_failed), (1, 1));

    let mut moved = item_run();
    moved.step = RunStep::Stage;
    moved.next(failed()).unwrap();
    let Ok(Next::Done(checkpoint)) = moved.next(child_answer(Ok::<_, ItemFailure>(true))) else {
        panic!("the item ends");
    };
    assert_eq!((checkpoint.items_done, checkpoint.items_failed), (1, 0));
}

// A system failure retries the job, a lasting one ends it.
#[test]
fn item_failures_map() {
    let mut run = item_run();
    run.step = RunStep::Stage;
    let system = child_answer(Err::<u64, _>(ItemFailure::System("busy".to_string())));
    assert_eq!(
        run.next(system),
        Err(PageFailure::Retry("busy".to_string()))
    );
    let mut run = item_run();
    run.step = RunStep::Stage;
    let lasting = child_answer(Err::<u64, _>(ItemFailure::Lasting("gone".to_string())));
    assert_eq!(
        run.next(lasting),
        Err(PageFailure::Permanent("gone".to_string()))
    );
}

fn written(strategy: StagingStrategy, answer: IoResult, stopped: bool) -> ItemFailure {
    let mut run = test_run();
    std::sync::Arc::make_mut(&mut run.spec).strategy = strategy;
    let mut stage = StageItemOperation::new(run, paths(), Vec::new(), 0);
    stage.step = StageStep::Write;
    let asked = match stage.next(answer) {
        Ok(asked) => asked,
        Err(failure) => return failure,
    };
    let stops = Effect::Job(JobEffect::Stops);
    assert_eq!(asked, Next::Call(IoCall::Effect(Box::new(stops))));
    let stops = JobStops {
        cancelled: stopped,
        shutdown: false,
    };
    let stops = Event::Job(JobEvent::Stops(stops));
    let failed = stage.next(IoResult::Event(Box::new(stops)));
    failed.expect_err("the write failed")
}

// A copy the job's stop ended is no failure of its file: the item stays open for a later run.
#[test]
fn stopped_copy_open() {
    let ended = || {
        let ended = PutObjectError::WriteFailed("the job was cancelled".to_string());
        let ended = MaterializeSnapshotError::Write(ended);
        child_answer(Err::<MaterializeSnapshotResult, _>(ended))
    };
    let stopped = written(StagingStrategy::Snapshot, ended(), true);
    assert!(matches!(stopped, ItemFailure::Stopped(_)));

    let mut run = item_run();
    run.step = RunStep::Stage;
    let open = run.checkpoint.clone();
    let answer = child_answer(Err::<u64, _>(stopped));
    assert_eq!(run.next(answer), Ok(Next::Done(open)));
}

// An outage of the source or the storage replays the page; what stays wrong with the file
// itself fails the file, so it never keeps the files after it from their import.
#[test]
fn copy_failures_map() {
    use MaterializeSnapshotError as Copy;
    let retried = |error: Copy| {
        let answer = child_answer(Err::<MaterializeSnapshotResult, _>(error));
        matches!(
            written(StagingStrategy::Snapshot, answer, false),
            ItemFailure::System(_)
        )
    };
    let source = |error: StagingSourceError| Copy::Read(error.into());
    let reset = || "connection reset".to_string();
    let unconfirmed = |backend| {
        let location = BackendLocation {
            backend,
            storage_class: None,
            root: "/tmp".to_string(),
            storage_bucket: String::new(),
            backend_path: "folder/data".to_string(),
            ulid: ulid::Ulid::from_bytes([7; 16]),
            format: StoredFormat::default(),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 4,
            hashes: Default::default(),
        };
        let message = reset();
        Copy::Write(PutObjectError::BlobWriteFailed(BlobError::WriteCleanup {
            location,
            message,
        }))
    };
    let passing = [
        source(StagingSourceError::StatError(reset())),
        Copy::Storage(StorageError::Timeout),
        Copy::Write(PutObjectError::WriteFailed(reset())),
        Copy::Write(PutObjectError::BlobWriteFailed(BlobError::WriteError(
            reset(),
        ))),
        unconfirmed(BackendRef::node_default()),
    ];
    let lasting = [
        // These can leave the file in a linked folder, where a retry would add a second one.
        unconfirmed(BackendRef::Group(ulid::Ulid::from_bytes([8; 16]))),
        Copy::Write(PutObjectError::UsageRebuilding),
        Copy::Write(StorageError::TransactionConflict.into()),
        source(StagingSourceError::AccessDenied),
        source(StagingSourceError::NotFound),
        Copy::Write(PutObjectError::QuotaExceeded { limit: 1, usage: 2 }),
        Copy::Write(PutObjectError::ChecksumMismatch("SHA256")),
        Copy::Write(PutObjectError::IncompleteBody),
        Copy::Write(PutObjectError::BlobWriteFailed(BlobError::KeyTooLong)),
        // Every storage refuses a name with a control character, such as `Icon\r`.
        Copy::Write(PutObjectError::BlobWriteFailed(
            ensure_confined_path("Icon\r".as_ref()).unwrap_err().into(),
        )),
    ];
    assert_eq!(passing.map(&retried), [true; 5]);
    assert_eq!(lasting.map(&retried), [false; 10]);
}

#[test]
fn link_failures_map() {
    use MaterializeReferenceError as Link;
    let retried = |error: Link| {
        let answer = child_answer(Err::<MaterializeReferenceResult, _>(error));
        matches!(
            written(StagingStrategy::Reference, answer, false),
            ItemFailure::System(_)
        )
    };
    let source = |error: StagingSourceError| Link::Head(error.into());
    let passing = [
        source(StagingSourceError::StatError("reset".to_string())),
        Link::Storage(StorageError::TransactionConflict),
        Link::Purge(PurgeFenceError::Suspended),
    ];
    let lasting = [
        source(StagingSourceError::AccessDenied),
        Link::Purge(PurgeFenceError::Invalid),
        Link::PreconditionFailed,
        // A key whose range moved is left to its new coordinator, which the item asks for.
        Link::Distribution(GuardError::Route(RouteError::Moving(ulid::Ulid::nil()))),
    ];
    assert_eq!(passing.map(&retried), [true; 3]);
    assert_eq!(lasting.map(&retried), [false; 4]);
}
