//! Tests the table job copy step by step: a source the attempt did not store or a file of an
//! unexpected kind refuses the commit, and a read outage stays retryable.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
use aruna_core::structs::storage::table_job::TableFinish;
use aruna_ops_data::s3::object::put::PutObjectError;
use aruna_ops_identity::auth::error::PolicyEnforcementError;

use super::super::super::fixtures::{
    bucket_info, child, claimed, job, node, realm, table_spec, token,
};
use super::*;

fn scope() -> FinishScope {
    let job = table_spec().table_job.unwrap();
    FinishScope {
        ids: (realm(), node()),
        auth: job.auth.clone(),
        table: bucket_info(),
        bucket: job.bucket.clone(),
        incarnation: job.incarnation,
    }
}

fn copy(outputs: BTreeMap<String, Ulid>) -> CopyFilesOperation {
    let finish = TableFinish {
        job_id: job(),
        token: token(),
        attempt: 1,
        created_by: claimed().created_by,
        job: table_spec().table_job.unwrap(),
        outputs,
    };
    let mut copy = CopyFilesOperation::new(scope(), &finish, NodeRouting::default());
    assert!(matches!(copy.first(), Ok(Next::Call(IoCall::Child(_)))));
    copy.next(child(Ok::<_, GetBucketError>(bucket_info())))
        .unwrap();
    copy
}

#[test]
fn outages_are_retried() {
    // A missing file refuses the commit; an outage of every holder only delays it.
    let object = ("scratch", "_query_jobs/a/part-0.parquet");
    let gone = read_failure(GetObjectError::NoSuchKey, object);
    assert!(matches!(gone, FinishError::Refused(_)), "{gone:?}");
    let outage = read_failure(GetObjectError::HoldersUnavailable, object);
    assert!(matches!(outage, FinishError::Retry(_)), "{outage:?}");
    let denied = authorize_error(AuthorizeError::PermissionDenied);
    assert!(matches!(denied, FinishError::Refused(_)), "{denied:?}");
}

#[test]
fn unstored_specs_refused() {
    // The commit spec is read only at the version the attempt stored, and only once allowed.
    let mut unstored = copy(BTreeMap::new());
    let allowed = child(Ok::<(), AuthorizeError>(()));
    assert!(matches!(
        unstored.next(allowed),
        Err(FinishError::Refused(_))
    ));
    let mut denied = copy(BTreeMap::new());
    let refused = child(Err::<(), _>(AuthorizeError::PermissionDenied));
    assert!(matches!(denied.next(refused), Err(FinishError::Refused(_))));
}

#[test]
fn odd_files_refused() {
    // Only Parquet files of the job's spec enter the table.
    let mut copy = copy(BTreeMap::new());
    copy.pending = VecDeque::from([WrittenFile {
        path: "out/notes.txt".to_string(),
        bytes: 3,
    }]);
    copy.plan = Some(PutPlan {
        quota: None,
        routing: RoutingSnapshot::single(Ulid::nil()),
        gate: None,
    });
    assert!(matches!(copy.next_file(), Err(FinishError::Refused(_))));
}

#[test]
fn reads_wait_allowance() {
    // No spec or file read goes out before the authorization child answered allowed.
    let mut odd = copy(BTreeMap::new());
    assert!(odd.next(IoResult::Done).is_err());
    let copying = || Copying {
        source: "_query_jobs/a/part-0.parquet".to_string(),
        target: "_tables/lab/runs/x/data/a.parquet".to_string(),
        bytes: 3,
    };
    let mut file = copy(BTreeMap::new());
    (file.step, file.current) = (CopyStep::Allow, Some(copying()));
    assert!(file.next(IoResult::Done).is_err());
    let mut denied = copy(BTreeMap::new());
    (denied.step, denied.current) = (CopyStep::Allow, Some(copying()));
    let refused = child(Err::<(), _>(AuthorizeError::PermissionDenied));
    assert!(matches!(denied.next(refused), Err(FinishError::Refused(_))));
}

#[test]
fn policy_outages_retry() {
    // Unreadable policy state may clear; only a policy that denies refuses the job.
    let down = AuthorizeError::Policy(PolicyEnforcementError::Unavailable("down".into()));
    assert!(matches!(authorize_error(down), FinishError::Retry(_)));
    let denied = AuthorizeError::Policy(PolicyEnforcementError::Denied {
        name: "no-tables".into(),
        reason: "closed".into(),
    });
    assert!(matches!(authorize_error(denied), FinishError::Refused(_)));
}

#[test]
fn replays_record_nothing() {
    // A store that finds its bytes stored before answers that version and records no write.
    let plan = PutPlan {
        quota: None,
        routing: RoutingSnapshot::single(Ulid::nil()),
        gate: None,
    };
    let key = "_tables/lab/runs/x/data/a.parquet";
    let mut store = StoreObjectOperation::bytes(&scope(), &plan, key, vec![1]);
    assert!(matches!(store.first(), Ok(Next::Call(IoCall::Child(_)))));
    let job = table_spec().table_job.unwrap();
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/tables".to_string(),
        storage_bucket: job.bucket.clone(),
        backend_path: key.to_string(),
        ulid: Ulid::from_bytes([8; 16]),
        format: Default::default(),
        created_by: job.auth.user_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 1,
        hashes: Default::default(),
    };
    let stored = PutObjectResult {
        location,
        version_id: Ulid::from_bytes([8; 16]),
        replayed: true,
    };
    let same = PutObjectError::SameObject(Box::new(stored.clone()));
    let replayed = store.next(child(Err::<PutObjectResult, _>(same)));
    assert_eq!(replayed, Ok(Next::Done(stored)));
}
