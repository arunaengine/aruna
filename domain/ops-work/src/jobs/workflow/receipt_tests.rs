//! Tests receipt settlement step by step: only a lost table job with a receipt is settled, and
//! every failed read or write is an error that recovery retries, never an absence.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::types::Value;

use super::super::fixtures::{
    child, claimed, control, node, realm, receipt_row, table_spec, token,
};
use super::*;

fn table_record() -> JobRecord {
    let mut record = claimed();
    record.payload = JobPayload::Execution(table_spec());
    record
}

fn found() -> IoResult {
    IoResult::Values(vec![Some(receipt_row())])
}

/// A settlement that found the receipt and now waits for its adoption.
fn adopting(record: &JobRecord) -> SettleReceiptOperation {
    let mut settle = SettleReceiptOperation::new(record.clone(), node(), Some((node(), realm())));
    settle.stamp(7);
    settle.first().unwrap();
    assert!(matches!(
        settle.next(found()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    settle
}

fn adopted(record: &JobRecord, output: Option<[u8; 32]>) -> IoResult {
    let mut stored = control();
    stored.output_record = output;
    let outcome = AdoptOutcome::Adopted(record.clone(), stored);
    child(Ok::<_, JobMutationError>(outcome))
}

fn failed(result: ReceiptNext) -> bool {
    matches!(result, Err(IoError::Storage(StorageError::WriteError(_))))
}

#[test]
fn settled_jobs_announced() {
    // A job settled from its receipt is announced, so its family and reservation settle.
    let record = table_record();
    let mut settle = adopting(&record);
    let completed = settle.next(adopted(&record, Some([5; 32])));
    assert!(matches!(completed, Ok(Next::Call(IoCall::Child(_)))));
    let scope = SettleScope {
        serving: Some((node(), realm())),
        now_ms: 7,
    };
    let announce = AnnounceTerminalOperation::new(record.clone(), scope);
    let completed = child(Ok::<_, JobMutationError>(record));
    assert_eq!(
        settle.next(completed),
        Ok(Next::Call(IoCall::child(announce)))
    );
    let announced = child(Ok::<(), IoError>(()));
    assert_eq!(
        settle.next(announced),
        Ok(Next::Done(ReceiptSettlement::Settled))
    );
}

#[test]
fn other_jobs_absent() {
    // A job without a table commit, or one already terminal, reads no receipt.
    let mut plain = SettleReceiptOperation::new(claimed(), node(), None);
    assert_eq!(plain.first(), Ok(Next::Done(ReceiptSettlement::Absent)));
    let mut record = table_record();
    record.state = JobState::Succeeded;
    let mut ended = SettleReceiptOperation::new(record, node(), None);
    assert_eq!(ended.first(), Ok(Next::Done(ReceiptSettlement::Absent)));
}

#[test]
fn missing_receipts_absent() {
    // No receipt sends recovery on to the backend; a failed read is an error.
    let record = table_record();
    let mut settle = SettleReceiptOperation::new(record.clone(), node(), None);
    let read = receipt_call(record.job_id);
    assert_eq!(settle.first(), Ok(Next::Call(read)));
    let absent = settle.next(IoResult::Values(vec![None]));
    assert_eq!(absent, Ok(Next::Done(ReceiptSettlement::Absent)));
    let mut settle = SettleReceiptOperation::new(record, node(), None);
    settle.first().unwrap();
    assert!(settle.next(IoResult::Done).is_err());
}

#[test]
fn odd_receipts_fail() {
    // A read with no slot or a receipt row that does not decode is an error, never a commit.
    let record = table_record();
    for read in [vec![], vec![Some(Value::from(vec![1u8; 20]))]] {
        let mut settle = SettleReceiptOperation::new(record.clone(), node(), None);
        settle.first().unwrap();
        assert!(settle.next(IoResult::Values(read)).is_err());
    }
}

#[test]
fn adoption_outcomes_kept() {
    // A job held elsewhere is left alone; a failed adoption is an error, never an absence.
    let record = table_record();
    let skipped = child(Ok::<_, JobMutationError>(AdoptOutcome::Skipped));
    let mut settle = adopting(&record);
    assert_eq!(
        settle.next(skipped),
        Ok(Next::Done(ReceiptSettlement::Settled))
    );
    let mut settle = adopting(&record);
    let refused = child(Err::<AdoptOutcome, _>(JobMutationError::TokenMismatch));
    assert!(failed(settle.next(refused)));
}

#[test]
fn incomplete_adoptions_fail() {
    // A committed job always has a claim token and an output record; without one it fails.
    let record = table_record();
    let mut settle = adopting(&record);
    assert!(failed(settle.next(adopted(&record, None))));
    let mut unclaimed = record.clone();
    unclaimed.claim = None;
    let mut settle = adopting(&record);
    assert!(failed(settle.next(adopted(&unclaimed, Some([5; 32])))));
}

#[test]
fn failed_completions_retry() {
    // A failed completion is an error, and so is a failed announcement: the family and the
    // reservation of an unannounced job stay open.
    let record = table_record();
    let mut settle = adopting(&record);
    settle.next(adopted(&record, Some([5; 32]))).unwrap();
    let refused = child(Err::<JobRecord, _>(JobMutationError::NotFound));
    assert!(failed(settle.next(refused)));

    let mut settle = adopting(&record);
    settle.next(adopted(&record, Some([5; 32]))).unwrap();
    settle
        .next(child(Ok::<_, JobMutationError>(record.clone())))
        .unwrap();
    let unannounced = child(Err::<(), _>(IoError::Storage(StorageError::WriteError(
        "down".into(),
    ))));
    assert!(failed(settle.next(unannounced)));
}

#[test]
fn unexpected_answers_fail() {
    // An answer of the wrong kind at any step is an error.
    let record = table_record();
    let mut settle = adopting(&record);
    assert!(settle.next(IoResult::Done).is_err());
    let mut settle = adopting(&record);
    settle.next(adopted(&record, Some([5; 32]))).unwrap();
    assert!(settle.next(IoResult::Done).is_err());
}

#[test]
fn rows_read_together() {
    // The job row and the receipt row are read in one call and kept as stored.
    let record = claimed();
    let mut rows = ReceiptRowsOperation::new(record.job_id);
    let key = job_record_key(record.job_id);
    let call = IoCall::Read(vec![
        (JOB_KEYSPACE.to_string(), key.clone()),
        (JOB_COMMIT_KEYSPACE.to_string(), key),
    ]);
    assert_eq!(rows.first(), Ok(Next::Call(call)));
    let job = Some(Value::from(record.to_bytes().unwrap()));
    let read = rows.next(IoResult::Values(vec![job.clone(), None]));
    let expected = ReceiptRows { job, receipt: None };
    assert_eq!(read, Ok(Next::Done(expected)));
    let mut short = ReceiptRowsOperation::new(record.job_id);
    short.first().unwrap();
    assert!(short.next(IoResult::Values(vec![None])).is_err());
}

#[test]
fn fences_need_claims() {
    // Only the attempt holding the claim fences the commit; a cancel or a lost claim refuses.
    let record = claimed();
    let rows = |record: &JobRecord| ReceiptRows {
        job: Some(Value::from(record.to_bytes().unwrap())),
        receipt: None,
    };
    let row = rows(&record).job.unwrap();
    assert_eq!(rows(&record).fenced(token()), Ok(row));
    assert_eq!(
        rows(&record).fenced(Ulid::from_bytes([9; 16])),
        Err(FinishError::ClaimLost)
    );
    let mut cancelled = record.clone();
    cancelled.cancel_requested = true;
    assert_eq!(
        rows(&cancelled).fenced(token()),
        Err(FinishError::Cancelled)
    );
    let mut ended = record;
    ended.state = JobState::Failed;
    assert_eq!(rows(&ended).fenced(token()), Err(FinishError::ClaimLost));
    let gone = ReceiptRows {
        job: None,
        receipt: None,
    };
    assert_eq!(gone.fenced(token()), Err(FinishError::ClaimLost));
}
