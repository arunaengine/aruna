//! Tests the pointer move's checks step by step: worker outages stay retryable, files outside
//! the table or not stored refuse the commit, and the move guards each added file's head.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobClaim, JobRecord};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structs::storage::table_bucket::RetiredKind;
use aruna_core::user::id::UserId;

use super::*;
use crate::s3::object::put::{PutObjectConfig, PutObjectInput};

const ROOT: &str = "_tables/lab/runs/0198a5b2-7c1e-7000-8000-000000000001/";

pub(crate) fn scope() -> TableScope {
    let realm = RealmId::from_bytes([1; 32]);
    let auth = AuthContext::new(UserId::local(Ulid(5), realm), realm);
    TableScope {
        bucket: "tables".to_string(),
        info: BucketInfo {
            group_id: Ulid(3),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: auth.user_id,
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: aruna_core::structs::storage::format::Compression::Off,
            distribution: None,
        },
        incarnation: 9,
        auth,
        owner: GrantOwner::Node,
    }
}

fn pointer(location: &str) -> TablePointer {
    TablePointer {
        table_uuid: "0198a5b2-7c1e-7000-8000-000000000001".to_string(),
        format_version: 2,
        sequence_number: 1,
        metadata_location: location.to_string(),
        updated_at_ms: 1,
    }
}

fn operation() -> CommitTableOperation {
    let realm = RealmId::from_bytes([1; 32]);
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let put = PutObjectOperation::new(PutObjectConfig {
        user_id: UserId::local(Ulid(5), realm),
        group_id: Ulid(3),
        realm_id: realm,
        node_id: node,
        request: PutObjectInput {
            bucket: "tables".to_string(),
            key: "_tables/lab/runs/pointer.json".to_string(),
            content_length: None,
            body: None,
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: true,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(Ulid(3)),
    });
    let retired = RetirementEntry {
        kind: RetiredKind::ReplacedMetadata,
        namespace: "lab".to_string(),
        table: "runs".to_string(),
        table_uuid: pointer("").table_uuid,
        metadata_location: format!("s3://tables/{ROOT}metadata/1.json"),
        removed_manifest_lists: Vec::new(),
        retired_at_ms: 1,
    };
    let commit = CommitTable {
        head: Ulid(7),
        before: format!("s3://tables/{ROOT}metadata/1.json"),
        next_pointer: pointer(&format!("s3://tables/{ROOT}metadata/2.json")),
        retired,
        receipt: None,
        guards: Vec::new(),
        claim: None,
    };
    CommitTableOperation::new((scope(), ROOT.to_string()), commit, put)
}

fn answered(answer: Result<QueryOutput, QueryError>) -> IoResult {
    IoResult::Event(Box::new(Event::Query(Box::new(answer))))
}

fn files(keys: &[&str]) -> IoResult {
    let files = keys.iter().map(|key| format!("s3://tables/{key}"));
    answered(Ok(QueryOutput::Files {
        files: files.collect(),
    }))
}

#[test]
fn busy_workers_retry() {
    // A full worker pool or a deadline says nothing about the files: the commit may run later.
    for error in [QueryError::Busy, QueryError::Deadline] {
        let mut commit = operation();
        assert!(matches!(commit.first(), Ok(Next::Call(IoCall::Effect(_)))));
        let turn = commit.next(answered(Err(error)));
        assert!(matches!(turn, Err(CommitTableError::Retry(_))), "{turn:?}");
    }
    let mut commit = operation();
    commit.first().unwrap();
    let refused = commit.next(answered(Err(QueryError::Failed("bad manifest".into()))));
    assert!(matches!(refused, Err(CommitTableError::Invalid(_))));
}

#[test]
fn outside_files_refused() {
    let mut commit = operation();
    commit.first().unwrap();
    commit.next(files(&[])).unwrap();
    let turn = commit.next(files(&["_tables/lab/other/x.parquet"]));
    assert!(
        matches!(turn, Err(CommitTableError::Invalid(_))),
        "{turn:?}"
    );
}

#[test]
fn added_files_guarded() {
    // Only files the next metadata adds are checked; an unstored one refuses the commit, a live
    // one is guarded on its head row as read.
    let kept = format!("{ROOT}data/a.parquet");
    let added = format!("{ROOT}data/b.parquet");
    let mut commit = operation();
    commit.first().unwrap();
    commit.next(files(&[&kept])).unwrap();
    let turn = commit.next(files(&[&kept, &added]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(commit.step, Step::Row(added.clone()));
    let row = Some(Value::from(vec![1]));
    let turn = commit.next(IoResult::Child(ChildOutcome::new(Ok::<_, ReadTableError>(
        row,
    ))));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let gone = Err::<HeadObjectResult, _>(HeadObjectError::DeleteMarker);
    let turn = commit.next(IoResult::Child(ChildOutcome::new(gone)));
    assert!(
        matches!(turn, Err(CommitTableError::Invalid(_))),
        "{turn:?}"
    );

    let mut missing = operation();
    missing.first().unwrap();
    missing.next(files(&[])).unwrap();
    missing.next(files(&[&added])).unwrap();
    let none = Ok::<Option<Value>, ReadTableError>(None);
    let turn = missing.next(IoResult::Child(ChildOutcome::new(none)));
    assert!(
        matches!(turn, Err(CommitTableError::Invalid(_))),
        "{turn:?}"
    );
}

/// The stored row of a job claimed by the attempt holding `token`.
fn job_row(token: Ulid, cancelled: bool) -> Value {
    let realm = RealmId::from_bytes([1; 32]);
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let payload = JobPayload::Probe {
        steps: 1,
        step_sleep_ms: 0,
        fail_at: None,
        panic_at: None,
        cleanup_marker: None,
    };
    let user = UserId::local(Ulid(5), realm);
    let mut record = JobRecord::new(JobId::from_bytes([4; 16]), payload, user, node, 1, 1, None);
    record.claim = Some(JobClaim {
        holder_node_id: node,
        claim_token: token,
        lease_expires_ms: 1,
    });
    record.cancel_requested = cancelled;
    Value::from(record.to_bytes().unwrap())
}

/// A commit of a job past its file checks, at the read of its job row.
fn claiming() -> CommitTableOperation {
    let mut commit = operation();
    commit.commit.claim = Some(ClaimFence {
        key: Key::from(vec![4; 16]),
        token: Ulid(8),
    });
    commit.first().unwrap();
    commit.next(files(&[])).unwrap();
    let read = IoCall::Read(vec![(JOB_KEYSPACE.to_string(), Key::from(vec![4; 16]))]);
    assert_eq!(commit.next(files(&[])), Ok(Next::Call(read)));
    commit
}

#[test]
fn claims_read_last() {
    // The job row is read after every file check, so a lease renewal during them is no
    // conflict; the move is fenced on that row, and a lost claim or a cancel stops it.
    let mut commit = claiming();
    let row = job_row(Ulid(8), false);
    let turn = commit.next(IoResult::Values(vec![Some(row)]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(commit.step, Step::Move);
    let taken = claiming().next(IoResult::Values(vec![Some(job_row(Ulid(9), false))]));
    assert_eq!(
        taken,
        Err(CommitTableError::Released(FinishError::ClaimLost))
    );
    let cancelled = claiming().next(IoResult::Values(vec![Some(job_row(Ulid(8), true))]));
    assert_eq!(
        cancelled,
        Err(CommitTableError::Released(FinishError::Cancelled))
    );
    let short = claiming().next(IoResult::Values(Vec::new()));
    assert!(
        matches!(short, Err(CommitTableError::Retry(_))),
        "{short:?}"
    );
}
