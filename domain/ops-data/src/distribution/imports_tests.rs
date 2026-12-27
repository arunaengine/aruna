//! Tests handing a range's open imports to its new coordinator.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;

use super::*;
use crate::distribution::test_record::{member, record, secret};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{assert_serial, write_entries};

fn node(seed: u8) -> NodeId {
    secret(seed).public()
}

fn transfer() -> Ulid {
    Ulid::from_bytes([7; 16])
}

fn job(seed: u8) -> JobId {
    JobId::from_bytes([seed; 16])
}

fn child<T>(value: T) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(Ok::<T, ImportError>(value)))
}

fn row(bytes: Vec<u8>) -> IoResult {
    IoResult::Values(vec![Some(Value::from(bytes))])
}

fn none() -> IoResult {
    IoResult::Values(vec![None])
}

fn no_open() -> IoResult {
    child(Vec::<(JobId, StagingJobSpec)>::new())
}

// Without open imports only the empty job list is kept.
#[test]
fn keeps_empty_list() {
    let mut keep = KeepResumeOperation::new("spire", transfer());
    assert!(matches!(keep.first(), Ok(Next::Call(IoCall::Child(_)))));
    let empty = postcard::to_allocvec(&Vec::<JobId>::new()).unwrap();
    let written = state_row(jobs_key(transfer()), empty);
    assert_eq!(keep.next(no_open()), Ok(Next::Call(written)));
    assert_eq!(keep.next(IoResult::Done), Ok(Next::Done(true)));
}

// More open jobs than fit in the transfer cursor wait without writing or fencing.
#[test]
fn waits_above_limit() {
    use aruna_core::structs::placement::record::FIRST_GRANTABLE_HANDLE;
    use aruna_core::structured_id::{BucketId, PlacementHandle};
    use aruna_test_harness::staging::test_spec;

    let handle = PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap();
    let make = |count: u64| {
        (0..count)
            .map(|nonce| {
                let id = JobId::from_parts(1, handle, BucketId::new(0).unwrap(), nonce).unwrap();
                (id, test_spec())
            })
            .collect::<Vec<_>>()
    };

    let mut over = KeepResumeOperation::new("spire", transfer());
    over.first().unwrap();
    assert_eq!(over.next(child(make(152))), Ok(Next::Done(false)));

    let mut fits = KeepResumeOperation::new("spire", transfer());
    fits.first().unwrap();
    assert!(matches!(
        fits.next(child(make(151))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
}

// The jobs kept before the fence stay listed, finished or not.
#[test]
fn lists_kept_jobs() {
    let mut fenced = FencedImportsOperation::new("spire", transfer());
    let read = state_read(jobs_key(transfer()));
    assert_eq!(fenced.first(), Ok(Next::Call(read)));
    let kept = postcard::to_allocvec(&vec![job(1)]).unwrap();
    assert!(matches!(
        fenced.next(row(kept)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(fenced.next(no_open()), Ok(Next::Done(vec![job(1)])));
}

// A kept job list that does not decode fails with the decoding error.
#[test]
fn keeps_decoding_error() {
    let mut fenced = FencedImportsOperation::new("spire", transfer());
    fenced.first().unwrap();
    assert!(matches!(
        fenced.next(row(vec![0xff])),
        Err(ImportError::Encoding(_))
    ));
}

// A job the former coordinator no longer knows is not served by anything else.
#[test]
fn unknown_job_missing() {
    let mut spec = StagingSpecOperation::new(node(2), (transfer(), job(1)));
    let read = state_read(resume_key(transfer(), job(1)));
    assert_eq!(spec.first(), Ok(Next::Call(read)));
    assert_eq!(spec.next(none()), Err(MetadataReadError::NotFound));
}

fn fetch(jobs: Vec<JobId>) -> FetchImportsOperation {
    let range = (
        Ulid::from_bytes([1; 16]),
        Ulid::from_bytes([2; 16]),
        transfer(),
    );
    FetchImportsOperation::new(range, node(1), node(2), jobs)
}

// Nothing to fetch finishes at once, with the kept row written.
#[test]
fn fetch_without_jobs() {
    let mut fetch = fetch(Vec::new());
    fetch.first().unwrap();
    assert!(matches!(
        fetch.next(none()),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    assert_eq!(fetch.next(IoResult::Done), Ok(Next::Done(true)));
}

// A peer that does not answer leaves the job pending for the next pass.
#[test]
fn unanswered_job_waits() {
    use aruna_core::events::{Event, MetadataAnswer, NetEvent, PeerRequestError};
    let mut fetch = fetch(vec![job(1)]);
    fetch.first().unwrap();
    assert!(matches!(
        fetch.next(none()),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let answer = MetadataAnswer {
        peer: node(2),
        elapsed: std::time::Duration::ZERO,
        result: Err(PeerRequestError::TimedOut),
    };
    let event = Event::Net(NetEvent::MetadataAnswer(Box::new(answer)));
    let write = fetch.next(IoResult::Event(Box::new(event)));
    assert!(matches!(write, Ok(Next::Call(IoCall::Write(_)))));
    assert_eq!(fetch.next(IoResult::Done), Ok(Next::Done(false)));
}

fn handover_row(set_id: Ulid, range_id: Ulid) -> IoResult {
    let kept = Kept {
        from: node(2),
        pending: Vec::new(),
        ready: Vec::new(),
    };
    let key = Key::from(handover_key(set_id, range_id));
    let value = Value::from(postcard::to_allocvec(&kept).unwrap());
    IoResult::Page {
        rows: vec![(key, value)],
        next: None,
    }
}

/// Drops the handover row while it and the set `record` it was decided from are as they were read.
fn dropped_row((set_id, range_id): (Ulid, Ulid), record: Option<Value>) -> IoCall {
    let IoResult::Page { rows, .. } = handover_row(set_id, range_id) else {
        panic!("a page of one row");
    };
    let (key, value) = rows[0].clone();
    let set = Key::from(set_id.to_bytes().to_vec());
    let change = HeldChange {
        held: vec![
            (NODE_STATE_KEYSPACE, key.clone(), Some(value)),
            (DISTRIBUTION_KEYSPACE, set, record),
        ],
        deletes: vec![(NODE_STATE_KEYSPACE, key)],
        ..HeldChange::default()
    };
    change.into_call()
}

// A row whose set is gone is dropped; one of a range coordinated here starts its jobs.
#[test]
fn continues_coordinated_ranges() {
    let (snapshot, bytes) = record(true);
    let set_id = snapshot.set_id();
    let range_id = snapshot.config.ranges[0].range_id;
    assert_eq!(snapshot.config.ranges[0].coordinator, member(1));

    let mut gone = ContinueImportsOperation::new(node(1));
    gone.first().unwrap();
    assert_eq!(
        gone.next(handover_row(set_id, range_id)),
        Ok(Next::Call(record_read(set_id)))
    );
    let delete = dropped_row((set_id, range_id), None);
    assert_eq!(gone.next(none()), Ok(Next::Call(delete)));
    let dropped = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)));
    assert_eq!(gone.next(dropped), Ok(Next::Done(Vec::new())));

    let mut here = ContinueImportsOperation::new(node(1));
    here.first().unwrap();
    here.next(handover_row(set_id, range_id)).unwrap();
    assert!(matches!(
        here.next(row(bytes)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
}

// Imports kept for a new transfer while an old row is dropped stay.
#[tokio::test]
async fn new_transfer_stays() {
    let (snapshot, bytes) = record(true);
    let key = handover_key(snapshot.set_id(), snapshot.config.ranges[0].range_id);
    let kept = |from| {
        let kept = Kept {
            from: node(from),
            pending: Vec::new(),
            ready: Vec::new(),
        };
        let value = Value::from(postcard::to_allocvec(&kept).unwrap());
        (NODE_STATE_KEYSPACE, Key::from(key.clone()), value)
    };
    let set = Key::from(snapshot.set_id().to_bytes().to_vec());
    let resume = async |context: DriverContext| {
        // The bucket of the set is missing here, which ends the run after the decision.
        let _ = drive(ContinueImportsOperation::new(node(1)), &context).await;
    };
    let transfer = async |context: DriverContext| {
        let rows = vec![
            (DISTRIBUTION_KEYSPACE, set.clone(), bytes.clone().into()),
            kept(3),
        ];
        write_entries(&context.storage_handle, rows).await;
    };
    assert_serial(&[kept(2)], resume, transfer).await;
}

// Handover keys name their set and range; other keys name nothing.
#[test]
fn parses_handover_keys() {
    let (set_id, range_id) = (Ulid::from_bytes([1; 16]), Ulid::from_bytes([2; 16]));
    let key = handover_key(set_id, range_id);
    assert_eq!(handover_parts(&key), Some((set_id, range_id)));
    assert_eq!(handover_parts(b"other"), None);
}

// A range that arrived and was split before its jobs started keeps them.
#[test]
fn split_keeps_imports() {
    let (before, _) = record(true);
    let (_, bytes) = crate::distribution::test_record::split_lower(0, "b");
    let range = before.config.ranges[0].range_id;
    let mut op = ContinueImportsOperation::new(node(1));
    op.first().unwrap();
    op.next(handover_row(before.set_id(), range)).unwrap();
    let kept = op.next(row(bytes));
    assert!(matches!(kept, Ok(Next::Call(IoCall::Child(_)))), "{kept:?}");
}

// Only a bucket that is surely gone ends the handover of a job.
#[test]
fn bucket_timeout_retries() {
    use aruna_core::errors::StorageError;

    let mut spec = StagingSpecOperation::new(node(2), (transfer(), job(1)));
    spec.step = SpecStep::Bucket;
    let failed: Result<BucketInfo, GetBucketError> =
        Err(GetBucketError::StorageError(StorageError::Timeout));
    assert_eq!(
        spec.next(IoResult::Child(ChildOutcome::new(failed))),
        Err(MetadataReadError::Unavailable)
    );
}

// Of two connectors with the same settings the one that the job names is taken.
#[test]
fn keeps_connector_id() {
    use aruna_test_harness::staging::{sample_connector, test_spec};

    let mut spec = test_spec();
    let expected = sample_connector();
    (spec.group_id, spec.connector_id) = (expected.group_id, expected.connector_id);
    let mut other = expected.clone();
    other.connector_id = Ulid::from_bytes([1; 16]);
    let root = SourceRoot {
        kind: expected.kind,
        public_config: expected.source_config().into_iter().collect(),
        namespace: expected.namespace.clone(),
    };
    let mut op = fetch(vec![job(1)]);
    op.first().unwrap();
    op.next(none()).unwrap();
    op.handed = Some(HandedImport {
        spec,
        root,
        resume: None,
        shared: Some(expected.clone()),
    });
    op.listed(vec![other, expected.clone()]).unwrap();
    let kept = op.kept().unwrap();
    assert_eq!(kept.ready[0].0.connector_id, expected.connector_id);
}

#[test]
fn continues_handover_pages() {
    let (snapshot, _) = record(true);
    let range = snapshot.config.ranges[0].range_id;
    let mut op = ContinueImportsOperation::new(node(1));
    op.first().unwrap();
    let IoResult::Page { rows, .. } = handover_row(snapshot.set_id(), range) else {
        unreachable!()
    };
    let marker = rows[0].0.clone();
    let next = Some(marker.clone());
    op.next(IoResult::Page { rows, next }).unwrap();
    op.next(none()).unwrap();
    let dropped = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)));
    let page = op.next(dropped);
    assert!(matches!(
        page,
        Ok(Next::Call(IoCall::Page { after: Some(after), .. })) if after == marker
    ));
}

fn test_bucket(
    created_secs: u64,
    distribution: Option<aruna_core::structs::storage::distribution::DistributionBinding>,
) -> BucketInfo {
    BucketInfo {
        group_id: Ulid::from_bytes([10; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH
            + std::time::Duration::from_secs(created_secs),
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution,
    }
}

// An open staging job from an earlier bucket of the same name is neither handed over nor served.
#[test]
fn skips_other_bucket() {
    use aruna_test_harness::staging::test_spec;

    let current = test_bucket(2, None);
    let mut old_spec = test_spec();
    old_spec.bucket = "spire".to_string();
    old_spec.bucket_identity = test_bucket(1, None).identity();
    let mut cur_spec = test_spec();
    cur_spec.bucket = "spire".to_string();
    cur_spec.bucket_identity = current.identity();
    let old_row = JobRecord::new(
        job(1),
        JobPayload::Staging(old_spec.clone()),
        Default::default(),
        node(1),
        1,
        1,
        None,
    )
    .to_bytes()
    .unwrap();
    let cur_row = JobRecord::new(
        job(2),
        JobPayload::Staging(cur_spec),
        Default::default(),
        node(1),
        2,
        2,
        None,
    )
    .to_bytes()
    .unwrap();

    let mut open = OpenImportsOperation::new("spire");
    assert!(matches!(open.first(), Ok(Next::Call(IoCall::Child(_)))));
    let info = Ok::<BucketInfo, GetBucketError>(current.clone());
    assert!(matches!(
        open.next(IoResult::Child(ChildOutcome::new(info))),
        Ok(Next::Call(IoCall::Page { space, .. })) if space == JOB_KEYSPACE
    ));
    let page = IoResult::Page {
        rows: vec![
            (Key::from(b"1".to_vec()), Value::from(old_row)),
            (Key::from(b"2".to_vec()), Value::from(cur_row)),
        ],
        next: None,
    };
    let Ok(Next::Done(found)) = open.next(page) else {
        panic!("expected filtered open imports");
    };
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].0, job(2));

    // A kept job from an earlier bucket of the same name is no longer served.
    let mut spec_op = StagingSpecOperation::new(node(2), (transfer(), job(1)));
    spec_op.job = Some(FencedJob {
        spec: old_spec,
        at: None,
    });
    spec_op.step = SpecStep::Bucket;
    let info = Ok::<BucketInfo, GetBucketError>(current);
    assert_eq!(
        spec_op.next(IoResult::Child(ChildOutcome::new(info))),
        Err(MetadataReadError::NotFound)
    );
}

// Handed-over imports start only into the bucket still bound to their set and incarnation.
#[test]
fn drops_rebound_bucket() {
    use crate::distribution::test_record::binding;

    let (snapshot, bytes) = record(true);
    let set_id = snapshot.set_id();
    let range = snapshot.config.ranges[0].range_id;
    let delete = || dropped_row((set_id, range), Some(bytes.clone().into()));

    let matched = binding(&snapshot, 1, 5);
    let other = aruna_core::structs::storage::distribution::DistributionBinding {
        incarnation: 6,
        ..matched.clone()
    };
    for candidate in [
        Ok(test_bucket(1, None)),
        Ok(test_bucket(1, Some(other))),
        Err(GetBucketError::NotFound),
    ] {
        let mut op = ContinueImportsOperation::new(node(1));
        op.first().unwrap();
        op.next(handover_row(set_id, range)).unwrap();
        op.next(row(bytes.clone())).unwrap();
        assert_eq!(
            op.next(IoResult::Child(ChildOutcome::new(candidate))),
            Ok(Next::Call(delete()))
        );
        let dropped = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)));
        assert_eq!(op.next(dropped), Ok(Next::Done(Vec::new())));
    }

    let mut op = ContinueImportsOperation::new(node(1));
    op.first().unwrap();
    op.next(handover_row(set_id, range)).unwrap();
    op.next(row(bytes)).unwrap();
    let info = Ok::<BucketInfo, GetBucketError>(test_bucket(1, Some(matched)));
    let Ok(Next::Done(starts)) = op.next(IoResult::Child(ChildOutcome::new(info))) else {
        panic!("expected a started handover");
    };
    assert_eq!(starts.len(), 1);
}
