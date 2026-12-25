//! Tests the table job finish step by step: a receipt or a lost claim ends it, a revoked token
//! or a vault lock refuses it, and a busy worker or a lost race stays retryable.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::local::JobRecord;
use aruna_core::structs::storage::routing::NodeRouting;
use aruna_core::structs::storage::table_job::TableFinish;
use aruna_core::types::Value;

use super::super::super::fixtures::{
    bucket_info, child, claimed, job, node, realm, receipt_row, table_spec, token,
};
use super::*;

fn finish() -> TableFinish {
    TableFinish {
        job_id: job(),
        token: token(),
        attempt: 1,
        created_by: claimed().created_by,
        job: table_spec().table_job.unwrap(),
        outputs: Default::default(),
    }
}

fn operation() -> FinishTableOperation {
    let mut finish = FinishTableOperation::new(finish(), (realm(), node()), NodeRouting::default());
    finish.stamp(7);
    assert!(matches!(finish.first(), Ok(Next::Call(IoCall::Child(_)))));
    finish
}

fn rows(job: Option<JobRecord>, receipt: bool) -> IoResult {
    let rows = ReceiptRows {
        job: job.map(|job| Value::from(job.to_bytes().unwrap())),
        receipt: receipt.then(receipt_row),
    };
    child(Ok::<_, FinishError>(rows))
}

/// A finish past its caller checks, at the registration read.
fn admitted() -> FinishTableOperation {
    let mut finish = operation();
    finish.next(rows(Some(claimed()), false)).unwrap();
    finish
        .next(child(Ok::<_, ArunaBearerError>(false)))
        .unwrap();
    finish
        .next(child(Ok::<Option<u64>, ArunaBearerError>(None)))
        .unwrap();
    assert_eq!(finish.step, Step::Registration);
    finish
}

#[test]
fn receipts_end_finishes() {
    // A committed job never commits again; a claim another attempt took ends the finish.
    assert_eq!(operation().next(rows(None, true)), Ok(Next::Done(())));
    assert_eq!(
        operation().next(rows(None, false)),
        Err(FinishError::ClaimLost)
    );
    let mut other = claimed();
    other.claim.as_mut().unwrap().claim_token = Ulid::from_parts(9, 9);
    assert_eq!(
        operation().next(rows(Some(other), false)),
        Err(FinishError::ClaimLost)
    );
    // A receipt row that does not decode is a fault to retry, never taken for a commit.
    let broken = ReceiptRows {
        job: None,
        receipt: Some(Value::from(vec![1])),
    };
    let turn = operation().next(child(Ok::<_, FinishError>(broken)));
    assert!(matches!(turn, Err(FinishError::Retry(_))), "{turn:?}");
}

#[test]
fn revoked_tokens_refused() {
    // A cutoff after the admitting token refuses the job; its lifetime alone never does.
    let mut finish = operation();
    finish.next(rows(Some(claimed()), false)).unwrap();
    // Many sign-outs move the cutoff of the sessions, so only the cutoff of all access is asked.
    let asked = finish.next(child(Ok::<_, ArunaBearerError>(false)));
    let asked = format!("{:?}", asked.unwrap());
    assert!(asked.contains("sessions: false"), "{asked}");
    let issued = finish.finish.job.grant.issued_at_secs;
    let cut = child(Ok::<_, ArunaBearerError>(Some(issued + 1)));
    assert!(matches!(finish.next(cut), Err(FinishError::Refused(_))));
    let mut deactivated = operation();
    deactivated.next(rows(Some(claimed()), false)).unwrap();
    let turn = deactivated.next(child(Ok::<_, ArunaBearerError>(true)));
    assert!(matches!(turn, Err(FinishError::Refused(_))));
}

#[test]
fn locked_buckets_refused() {
    let mut finish = admitted();
    let row = TableBucket {
        incarnation: finish.finish.job.incarnation,
        created_at_ms: 0,
        created_by: claimed().created_by,
    };
    finish
        .next(child(Ok::<_, ReadTableError>(Some(row))))
        .unwrap();
    let locked = child(Ok::<_, ModeReadError>(EncryptionMode::VaultLocked));
    assert!(matches!(finish.next(locked), Err(FinishError::Refused(_))));
    let mut gone = admitted();
    let turn = gone.next(child(Ok::<Option<TableBucket>, ReadTableError>(None)));
    assert!(matches!(turn, Err(FinishError::Refused(_))));
}

#[test]
fn busy_workers_retry() {
    // Worker capacity and deadlines say nothing about the files; a lost base refuses for good.
    let mut finish = admitted();
    finish.built = Some(Built {
        head: Ulid::nil(),
        current: TablePointer {
            table_uuid: finish.finish.job.table_uuid.clone(),
            format_version: 2,
            sequence_number: 1,
            metadata_location: String::new(),
            updated_at_ms: 0,
        },
        before: String::new(),
        location: String::new(),
        json: String::new(),
        snapshot_id: 0,
        files: Default::default(),
    });
    assert!(matches!(
        finish.built(Err(QueryError::Busy)),
        Err(FinishError::Retry(_))
    ));
    let lost = QueryError::Conflict("gone".into());
    assert!(matches!(
        finish.built(Err(lost)),
        Err(FinishError::Refused(_))
    ));
}

#[test]
fn lost_races_rebuild() {
    // A conflicting pointer move builds again on fresh metadata, a bounded number of times.
    let mut finish = admitted();
    finish.scope = Some(FinishScope {
        ids: (realm(), node()),
        auth: finish.finish.job.auth.clone(),
        table: bucket_info(),
        bucket: finish.finish.job.bucket.clone(),
        incarnation: finish.finish.job.incarnation,
    });
    finish.step = Step::Commit;
    let lost = child(Err::<PutObjectResult, _>(CommitTableError::Conflict));
    assert!(matches!(
        finish.next(lost),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!((finish.step == Step::Pointer, finish.tries), (true, 1));
    finish.tries = COMMIT_TRIES;
    finish.step = Step::Commit;
    let lost = child(Err::<PutObjectResult, _>(CommitTableError::Conflict));
    assert!(matches!(finish.next(lost), Err(FinishError::Retry(_))));
}

#[test]
fn moved_pointers_recorded() {
    // A moved pointer is recorded like any write; a failed record still finishes the job.
    let mut finish = admitted();
    let job = finish.finish.job.clone();
    finish.scope = Some(FinishScope {
        ids: (realm(), node()),
        auth: job.auth.clone(),
        table: bucket_info(),
        bucket: job.bucket.clone(),
        incarnation: job.incarnation,
    });
    finish.step = Step::Commit;
    let location = aruna_core::structs::storage::blob::BackendLocation {
        backend: aruna_core::structs::storage::blob::BackendRef::node_default(),
        storage_class: None,
        root: "/tables".to_string(),
        storage_bucket: job.bucket.clone(),
        backend_path: pointer_key(&job.namespace, &job.table),
        ulid: Ulid::from_bytes([8; 16]),
        format: Default::default(),
        created_by: job.auth.user_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 90,
        hashes: Default::default(),
    };
    let stored = PutObjectResult {
        location,
        version_id: Ulid::from_bytes([8; 16]),
        replayed: false,
    };
    let moved = finish.next(child(Ok::<_, CommitTableError>(stored)));
    assert!(matches!(moved, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(finish.step, Step::Recorded);
    let unrecorded = aruna_core::calls::IoError::Storage(
        aruna_core::errors::StorageError::WriteError("down".into()),
    );
    let done = finish.next(child(Err::<(), _>(unrecorded)));
    assert_eq!(done, Ok(Next::Done(())));
}
