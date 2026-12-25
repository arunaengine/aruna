//! Tests the steps of offering and withdrawing a directory.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;
use aruna_core::id::NodeId;
use aruna_core::row_plan::PlanOperation;
use aruna_core::structs::execution::source_access::SourceEntryKind;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use byteview::ByteView;

use super::*;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{assert_serial, read_value, test_context};
use aruna_storage::storage::handle::StorageHandle;

/// The row of an offer of `group`.
fn offered(group: u8) -> (&'static str, Key, Value) {
    let record = OfferedDirectory {
        bucket: "offer".to_string(),
        group_id: Ulid::from_bytes([group; 16]),
        root: "/data".to_string(),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: input().user_id,
    };
    let value = Value::from(record.to_bytes().unwrap());
    (OFFERED_DIRECTORY_KEYSPACE, offer_key("offer"), value)
}

fn input() -> OfferDirectoryInput {
    let realm_id = RealmId::from_bytes([7; 32]);
    OfferDirectoryInput {
        bucket: "offer".to_string(),
        root: "/data".to_string(),
        group_id: Ulid::from_bytes([2; 16]),
        realm_id,
        node_id: NodeId::from_bytes(&[3; 32]).unwrap(),
        user_id: UserId::new(Ulid::from_bytes([4; 16]), realm_id),
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn source(event: StagingSourceEvent) -> IoResult {
    IoResult::Event(Box::new(Event::staging(event)))
}

fn entry(path: &str) -> SourceEntry {
    SourceEntry {
        name: path.to_string(),
        path: path.to_string(),
        kind: SourceEntryKind::File,
        size: Some(1),
        modified: None,
        etag: None,
        stat: None,
    }
}

fn walking() -> OfferDirectoryOperation {
    let mut offer = offer_directory(input());
    offer.first().unwrap();
    offer.next(child(Ok::<_, OfferError>(()))).unwrap();
    offer
}

// The cap refuses a directory only once it is exceeded.
#[test]
fn refuses_over_cap() {
    assert!(!over_cap(MAX_OFFERED_FILES - 1, 1));
    assert!(over_cap(MAX_OFFERED_FILES, 1));
}

// A node without local directory access says so.
#[test]
fn missing_handle_named() {
    let mut check = check_root("/data");
    check.first().unwrap();
    let error = StagingSourceError::HandleMissing;
    let answer = check.next(source(StagingSourceEvent::Error { error }));
    assert_eq!(answer, Err(OfferError::HandleMissing));
}

// The walk follows the cursor and registers the bucket only after the last page.
#[test]
fn walks_all_pages() {
    let mut offer = walking();
    let cursor = ListCursor::After("next".to_string());
    let first = StagingSourceEvent::ListResult {
        entries: vec![entry("a")],
        next_cursor: Some(cursor),
    };
    offer.next(source(first)).unwrap();
    assert_eq!(offer.step, OfferStep::Walk);
    let last = StagingSourceEvent::ListResult {
        entries: vec![entry("b")],
        next_cursor: None,
    };
    offer.next(source(last)).unwrap();
    assert_eq!(offer.step, OfferStep::Register);
    assert_eq!(offer.entries.len(), 2);
}

// A synced folder is judged between its walk and the first write, so a refused walk leaves
// every offered version as it is.
#[test]
fn guards_before_register() {
    use super::super::root_guard::RootGuard;
    let mut offer = offer_directory(input());
    offer.guard = Some(RootGuard {
        folder_id: Ulid::from_bytes([9; 16]),
    });
    offer.first().unwrap();
    offer.next(child(Ok::<_, OfferError>(()))).unwrap();
    assert_eq!(offer.step, OfferStep::Identify);
    offer
        .next(source(StagingSourceEvent::RootId {
            file_id: 5,
            mounts: BTreeSet::new(),
        }))
        .unwrap();
    let nothing = StagingSourceEvent::ListResult {
        entries: Vec::new(),
        next_cursor: None,
    };
    offer.next(source(nothing)).unwrap();
    assert_eq!(offer.step, OfferStep::Guard);
    let refused = offer.next(child(Err::<(), _>(OfferError::RootReplaced)));
    assert_eq!(refused, Err(OfferError::RootReplaced));
}

// Every file is recorded in walk order before the sweep starts.
#[test]
fn records_then_sweeps() {
    let mut offer = walking();
    let listed = StagingSourceEvent::ListResult {
        entries: vec![entry("a")],
        next_cursor: None,
    };
    offer.next(source(listed)).unwrap();
    offer.next(child(Ok::<_, OfferError>(()))).unwrap();
    assert_eq!(offer.step, OfferStep::Observe);
    let version = Ulid::from_bytes([5; 16]);
    offer.next(child(Ok::<_, OfferError>(version))).unwrap();
    assert_eq!(offer.step, OfferStep::Sweep);
    let Ok(Next::Done(result)) = offer.next(child(Ok::<_, OfferError>(0usize))) else {
        panic!("the offer ends after the sweep");
    };
    assert_eq!(result.files, 1);
    assert_eq!(result.observed[0].version_id, version);
}

// An ordinary bucket of that name is never claimed.
#[test]
fn refuses_taken_bucket() {
    let mut register = RegisterBucketOperation::new(input());
    register.first().unwrap();
    let info = BucketInfo {
        group_id: input().group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: input().user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let bucket = ByteView::from(info.to_bytes().unwrap());
    let answer = register.next(IoResult::Values(vec![None, Some(bucket)]));
    assert_eq!(answer, Err(OfferError::BucketTaken("offer".to_string())));
}

// The sweep leaves files the walk saw and marks the others.
#[test]
fn sweep_skips_offered() {
    let offered = BTreeSet::from(["a".to_string()]);
    let mut sweep = SweepOperation::new(input().scope(), offered);
    sweep.first().unwrap();
    let row = |key: &str| {
        let head = BlobHeadKey::new("offer", key).to_bytes().unwrap();
        (Key::from(head), Value::from(Vec::new()))
    };
    let rows = vec![row("a"), row("b")];
    let answer = sweep.next(IoResult::Page { rows, next: None });
    assert!(matches!(answer, Ok(Next::Call(IoCall::Child(_)))));
    assert!(sweep.queue.is_empty());
    assert_eq!(
        sweep.next(child(Ok::<_, OfferError>(true))),
        Ok(Next::Done(1))
    );
}

// Withdrawing a bucket that is not offered is refused.
#[test]
fn withdraw_needs_offer() {
    let offer = input();
    let mut withdraw = withdraw_offer(WithdrawOfferInput {
        bucket: offer.bucket,
        realm_id: offer.realm_id,
        node_id: offer.node_id,
        user_id: offer.user_id,
    });
    withdraw.first().unwrap();
    let answer = withdraw.next(IoResult::Values(vec![None]));
    assert_eq!(answer, Err(OfferError::NotOffered("offer".to_string())));
}

// An offer withdrawn while it is registered again does not come back under its old terms.
#[tokio::test]
async fn withdrawn_offer_gone() {
    let register = async |context: DriverContext| {
        // Without its offer the bucket is an ordinary one, which refuses the registration.
        let _ = drive(RegisterBucketOperation::new(input()), &context).await;
    };
    let info = BucketInfo {
        group_id: input().group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: input().user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let bucket = info.to_bytes().unwrap().into();
    let rows = [offered(9), (S3_BUCKET_KEYSPACE, offer_key("offer"), bucket)];
    let withdraw = async |context: DriverContext| {
        let change = HeldChange {
            deletes: vec![(OFFERED_DIRECTORY_KEYSPACE, offer_key("offer"))],
            ..HeldChange::default()
        };
        drive(PlanOperation::new(change), &context).await.unwrap();
    };
    assert_serial(&rows, register, withdraw).await;
}

// A withdrawal that lost its offer row to another offer reads the group of the new one.
#[test]
fn replaced_offer_reread() {
    let offer = input();
    let mut withdraw = withdraw_offer(WithdrawOfferInput {
        bucket: offer.bucket,
        realm_id: offer.realm_id,
        node_id: offer.node_id,
        user_id: offer.user_id,
    });
    let read = withdraw.first().unwrap();
    let deleted = withdraw.next(IoResult::Values(vec![Some(offered(9).2)]));
    assert!(matches!(deleted, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(withdraw.next(child(Ok::<_, IoError>(false))), Ok(read));
    withdraw
        .next(IoResult::Values(vec![Some(offered(8).2)]))
        .unwrap();
    withdraw.next(child(Ok::<_, IoError>(true))).unwrap();
    assert_eq!(withdraw.group_id, Some(Ulid::from_bytes([8; 16])));
}

/// Claims the bucket of an offer.
struct Register;

impl Scenario for Register {
    async fn context(&self, storage: StorageHandle, _files: &std::path::Path) -> DriverContext {
        test_context(storage)
    }

    async fn seed(&self, _context: &DriverContext) {}

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let registered = drive(RegisterBucketOperation::new(input()), context).await;
        registered.map_err(|error| error.to_string())
    }

    async fn recover(&self, _context: &DriverContext) {}

    async fn check(
        &self,
        context: &DriverContext,
        _files: &std::path::Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let stored = async |space| {
            let key = offer_key("offer").to_vec();
            read_value(&context.storage_handle, space, key)
                .await
                .is_some()
        };
        let bucket = stored(S3_BUCKET_KEYSPACE).await;
        let offer = stored(OFFERED_DIRECTORY_KEYSPACE).await;
        let mut problems = Vec::new();
        if bucket != offer || (acknowledged && !offer) {
            problems.push(format!("bucket stored: {bucket}, its offer: {offer}"));
        }
        if let Err(error) = self.act(context).await {
            problems.push(format!("the next offer is refused: {error}"));
        }
        problems
    }
}

// The bucket and its offer are stored together, so a broken off offer can be made again.
#[tokio::test]
async fn registering_survives_faults() {
    assert_sound(&Register).await;
}
