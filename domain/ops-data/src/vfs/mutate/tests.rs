//! Committed renames and removals in one put transaction: the moved handle, stage and receipt
//! rows, the steps that lead to the joint write, and the settled outcome.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::handles_tests::{
    asked, child, context, denied, granted, head, id, instance, no_open, scope, user, vfs,
};
use super::super::policy::{VfsAccess, VfsRequest, authorize_call};
use super::super::recovery::ReceiptOutcome;
use super::super::{VfsError, head_key, state_key, vfs_call};
use super::*;
use crate::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectResult};
use aruna_core::calls::{ChildOutcome, Next};
use aruna_core::effects::{BlobEffect, Effect, StorageEffect};
use aruna_core::errors::BlobError;
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::storage::backend_import::{BackendImport, PLAIN_PATTERN};
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::structs::storage::routing::{
    BackendCatalog, GroupRoutingInputs, RoutingSnapshot, RoutingTarget,
};
use aruna_core::structs::storage::vfs::{
    NfsStageRecord, StageDisposition, StageOwner, StageScope, VfsRecord, encode_handle_id,
    encode_token,
};
use aruna_core::vfs_effects::VfsEffect;
use std::collections::HashMap;

/// A prepared write of `key` in the test bucket.
pub(in crate::vfs) fn prepared(key: &str) -> PutObjectConfig {
    PutObjectConfig {
        user_id: user(),
        group_id: id(3),
        realm_id: context().realm_id,
        node_id: context().node_id,
        request: PutObjectInput {
            bucket: "bucket".to_string(),
            key: key.to_string(),
            content_length: Some(0),
            body: None,
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(id(3)),
    }
}

/// A prepared write of five bytes to `key`.
pub(in crate::vfs) fn sized(key: &str) -> PutObjectConfig {
    let mut put = prepared(key);
    put.request.content_length = Some(5);
    put.request.body = Some(BackendStream::empty());
    put
}

/// Answers the calls that store the bytes of a [`sized`] write, the first of them in `turn`.
pub(in crate::vfs) fn store_bytes<T: std::fmt::Debug>(
    mut turn: Result<Next<T>, VfsError>,
    mut next: impl FnMut(IoResult) -> Result<Next<T>, VfsError>,
) -> Result<Next<T>, VfsError> {
    // The planned version, the bucket, its purge fence and its encryption settings are absent.
    for _ in 0..4 {
        assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))), "{turn:?}");
        turn = next(IoResult::Values(vec![None]));
    }
    assert!(
        matches!(turn, Ok(Next::Call(IoCall::Effect(_)))),
        "{turn:?}"
    );
    let mut location = stored().location;
    location.blob_size = 5;
    let event = Event::blob(BlobEvent::WriteFinished { location });
    next(IoResult::Event(Box::new(event)))
}

fn identity(kind: HandleKind) -> HandleIdentity {
    match kind {
        HandleKind::File => HandleIdentity::File(FileIdentity::Committed { life_id: id(4) }),
        HandleKind::Directory => {
            HandleIdentity::Directory(DirectoryWitness::Marker { life_id: id(4) })
        }
    }
}

fn moving(kind: HandleKind) -> RenameInput {
    RenameInput {
        context: context(),
        from: "p/a".to_string(),
        to: "q/b".to_string(),
        kind,
        identity: identity(kind),
        handle_id: Some(4),
        instance_id: Some(1),
        replace: false,
        attempt_id: id(20),
        stage: None,
        source_version: None,
    }
}

fn handle_row(kind: HandleKind) -> Value {
    let live = LiveHandle {
        key: "p/a".to_string(),
        identity: identity(kind),
        mode: 0o644,
        attribute_change: 1,
        cookie_id: 9,
        detached: None,
        exclusive_create: None,
    };
    Value::from(VfsHandleRow::Live(live).to_bytes().unwrap())
}

/// The rows a move reads: a live source, a free destination named by handle 5, both reverse
/// rows and the source handle.
fn rows(kind: HandleKind) -> Vec<Option<Value>> {
    let name = |handle_id| Some(Value::from(encode_handle_id(handle_id).to_vec()));
    vec![
        Some(head(2, Some(4))),
        None,
        None,
        None,
        None,
        None,
        name(4),
        name(5),
        Some(handle_row(kind)),
    ]
}

pub(in crate::vfs) fn dirty_stage() -> NfsStageRecord {
    NfsStageRecord {
        stage_id: id(12),
        handle_id: 4,
        owner: StageOwner {
            user: user(),
            access_key: "KEY1".to_string(),
            mount_id: id(13),
            scope: StageScope::User,
        },
        key: "p/a".to_string(),
        generation: 2,
        checkpoint: "c-2".to_string(),
        logical_size: 5,
        base: StageBase::Committed {
            version_id: id(2),
            life_id: id(4),
        },
        source_copies: Vec::new(),
        source_policies: Vec::new(),
        destination_copies: Vec::new(),
        destination_policies: Vec::new(),
        disposition: StageDisposition::Live,
        quota_retry: None,
        foreign_life: None,
        updated_at_ms: 1,
    }
}

fn written(plan: &MovePlan, key: &VfsKey) -> Option<Value> {
    let key = state_key(key).unwrap();
    let row = plan.writes.iter().find(|(_, row, _)| *row == key);
    row.map(|row| row.2.clone())
}

pub(in crate::vfs) fn stored() -> PutObjectResult {
    PutObjectResult {
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/tmp".to_string(),
            storage_bucket: "bucket".to_string(),
            backend_path: "path".to_string(),
            ulid: id(40),
            format: StoredFormat::default(),
            created_by: user(),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 0,
            hashes: HashMap::new(),
        },
        version_id: id(20),
        replayed: false,
    }
}

pub(in crate::vfs) fn put_done(result: Result<PutObjectResult, PutObjectError>) -> IoResult {
    IoResult::Child(ChildOutcome::new(result))
}

#[test]
fn committed_file_plan() {
    // The moved handle, its reverse rows, the dirty stage and the receipt name the new life.
    let mut input = moving(HandleKind::File);
    input.stage = Some(dirty_stage());
    let moved = committed_move(
        &input,
        &scope(),
        &rows(HandleKind::File),
        (id(30), id(31)),
        70,
    );
    let moved = moved.unwrap();
    assert_eq!(moved.displaced, Some(5));
    let plan = &moved.rows;
    let handle = written(plan, &VfsKey::Handle(scope(), 4)).unwrap();
    let VfsHandleRow::Live(handle) = VfsHandleRow::from_bytes(&handle).unwrap() else {
        panic!("the moved handle stays live");
    };
    let life = HandleIdentity::File(FileIdentity::Committed { life_id: id(31) });
    assert_eq!((handle.key.as_str(), handle.identity), ("q/b", life));
    let name = written(plan, &VfsKey::Name(scope(), "q/b".to_string()));
    assert_eq!(name, Some(Value::from(encode_handle_id(4).to_vec())));
    let source = state_key(&VfsKey::Name(scope(), "p/a".to_string())).unwrap();
    assert!(plan.deletes.iter().any(|(_, key)| *key == source));
    let stage = written(plan, &VfsKey::LiveStage(scope(), 4)).unwrap();
    let stage = NfsStageRecord::from_bytes(&stage).unwrap();
    let base = StageBase::Committed {
        version_id: id(30),
        life_id: id(31),
    };
    assert_eq!(
        (stage.key.as_str(), stage.base, stage.generation),
        ("q/b", base, 2)
    );
    let receipt = written(plan, &VfsKey::Receipt(id(20))).unwrap();
    let receipt = VfsReceipt::from_bytes(&receipt).unwrap();
    assert_eq!(
        receipt.change,
        ReceiptChange::FilePublish {
            key: "q/b".to_string(),
            version_id: id(30),
            life_id: id(31),
            handle_id: Some(4),
            stage_id: Some(id(12)),
        }
    );
    // The stage generation and both reverse rows are guarded as read.
    let guarded = |key: &VfsKey| {
        let key = state_key(key).unwrap();
        plan.guards.iter().any(|(_, row, _)| *row == key)
    };
    assert!(guarded(&VfsKey::LiveStage(scope(), 4)));
    assert!(guarded(&VfsKey::Name(scope(), "q/b".to_string())));
}

#[test]
fn marker_directory_plan() {
    // An empty marker directory moves its handle under the destination marker's life.
    let input = moving(HandleKind::Directory);
    let moved = committed_move(
        &input,
        &scope(),
        &rows(HandleKind::Directory),
        (id(30), id(31)),
        70,
    );
    let plan = moved.unwrap().rows;
    let handle = written(&plan, &VfsKey::Handle(scope(), 4)).unwrap();
    let VfsHandleRow::Live(handle) = VfsHandleRow::from_bytes(&handle).unwrap() else {
        panic!("the moved handle stays live");
    };
    let marker = DirectoryWitness::Marker { life_id: id(31) };
    assert_eq!(handle.identity, HandleIdentity::Directory(marker));
    let receipt = written(&plan, &VfsKey::Receipt(id(20))).unwrap();
    let receipt = VfsReceipt::from_bytes(&receipt).unwrap();
    assert!(matches!(
        receipt.change,
        ReceiptChange::DirectoryRename { .. }
    ));
}

/// Runs a committed move up to its rows read, through the parent marker admission.
fn admitted(kind: HandleKind) -> VfsRenameOperation {
    admitted_as(moving(kind))
}

fn admitted_as(input: RenameInput) -> VfsRenameOperation {
    let target = match input.kind {
        HandleKind::File => "q/b".to_string(),
        HandleKind::Directory => "q/b/".to_string(),
    };
    let mut operation = VfsRenameOperation::new(input)
        .with_destination_put(prepared(&target))
        .with_parent_marker(prepared("p/"));
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation.next(granted()).unwrap();
    // The marker write is admitted on its own before the permit.
    let turn = operation.next(granted());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(granted());
    assert!(matches!(asked(&turn), VfsEffect::AcquirePermit { .. }));
    let turn = operation.next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }));
    shared(&mut operation, turn);
    operation
}

/// Answers both share lookups of a move under its permit with no open; the rows come next.
fn shared(operation: &mut VfsRenameOperation, turn: Result<Next<()>, VfsError>) {
    assert!(matches!(asked(&turn), VfsEffect::LookupInstance { key, .. } if key == "p/a"));
    let turn = operation.next(no_open());
    assert!(matches!(asked(&turn), VfsEffect::LookupInstance { key, .. } if key == "q/b"));
    let turn = operation.next(no_open());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
}

fn staged_none() -> IoResult {
    vfs(VfsEvent::StagedList {
        entries: Vec::new(),
        sequence: 1,
        truncated: false,
    })
}

#[test]
fn committed_file_moves() {
    // A committed file moves as one put; the settled move detaches the displaced instance.
    let mut operation = admitted(HandleKind::File);
    let turn = operation.next(IoResult::Values(rows(HandleKind::File)));
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { prefix, .. } if prefix == "q/b/"));
    let turn = operation.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(
        operation.next(put_done(Ok(stored()))),
        Ok(Next::Call(IoCall::Sync))
    );
    let turn = operation.next(IoResult::Done);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let settled = ReceiptOutcome::Applied {
        life_id: Some(id(31)),
        version_id: None,
    };
    let Ok(Next::Then { calls, .. }) = operation.next(child(settled)) else {
        panic!("the move settles with its releases");
    };
    let detach = vfs_call(VfsEffect::DetachInstance {
        scope: scope(),
        handle_id: 5,
        instance_id: None,
        reason: DetachReason::Displaced,
    });
    assert_eq!(calls.first(), Some(&detach));
}

/// Admits a move and takes the permit for it.
fn permit_taken(operation: &mut VfsRenameOperation) -> Result<Next<()>, VfsError> {
    for _ in 0..3 {
        operation.next(granted()).unwrap();
    }
    operation.next(permitted())
}

/// A move of a file with bytes, `found` open at its name, up to the rows it reads again after
/// the copy.
fn copied(input: RenameInput, read: Vec<Option<Value>>, found: IoResult) -> VfsRenameOperation {
    let replaces = read[2].is_some();
    let guarded = matches!(
        input.identity,
        HandleIdentity::File(FileIdentity::Unpublished { .. })
    ) && input.instance_id.is_some();
    let mut operation = VfsRenameOperation::new(input).with_destination_put(sized("q/b"));
    operation.first().unwrap();
    let turn = permit_taken(&mut operation);
    shared(&mut operation, turn);
    operation.next(IoResult::Values(read)).unwrap();
    if replaces {
        operation.next(granted()).unwrap();
    }
    // Every check passed, so the permit goes before the bytes are copied.
    let turn = operation.next(staged_none());
    assert_eq!(asked(&turn), VfsEffect::ReleasePermit { permit_id: id(9) });
    let mut turn = operation.next(vfs(VfsEvent::Done));
    if guarded {
        assert_eq!(
            asked(&turn),
            VfsEffect::AcquireGuards {
                scope: scope(),
                instances: vec![1],
            }
        );
        let lookup = operation.next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }));
        assert_eq!(
            asked(&lookup),
            VfsEffect::LookupById {
                scope: scope(),
                instance_id: 1,
            }
        );
        let open = InstanceSummary {
            identity: unpublished(),
            ..instance()
        };
        turn = operation.next(vfs(VfsEvent::Instance(Some(open))));
    }
    let turn = store_bytes(turn, |result| operation.next(result));
    // The rights are checked again, then everything under the permit.
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = permit_taken(&mut operation);
    assert!(matches!(asked(&turn), VfsEffect::LookupInstance { key, .. } if key == "p/a"));
    operation.next(found).unwrap();
    operation
}

/// The rollback of the copied bytes is the only child among `calls`.
fn rolls_back(calls: &[IoCall]) -> bool {
    let children = calls.iter().filter(|call| matches!(call, IoCall::Child(_)));
    children.count() == 1
}

#[test]
fn copied_file_moves() {
    // The checks pass again after the copy, then the move commits as one put.
    let mut operation = copied(
        moving(HandleKind::File),
        rows(HandleKind::File),
        vfs(VfsEvent::Instance(Some(instance()))),
    );
    operation.next(no_open()).unwrap();
    let read = IoResult::Values(rows(HandleKind::File));
    operation.next(read).unwrap();
    let turn = operation.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert!(!rolls_back(&operation.abort()), "the put owns the bytes");
}

#[test]
fn copy_renews_time() {
    // A key that expires during a long copy is refused, since the second check asks as of now.
    let mut operation =
        VfsRenameOperation::new(moving(HandleKind::File)).with_destination_put(sized("q/b"));
    operation.first().unwrap();
    let turn = permit_taken(&mut operation);
    shared(&mut operation, turn);
    let read = IoResult::Values(rows(HandleKind::File));
    operation.next(read).unwrap();
    operation.next(staged_none()).unwrap();
    let turn = operation.next(vfs(VfsEvent::Done));
    operation.stamp(90);
    let turn = store_bytes(turn, |result| operation.next(result));
    let later = VfsAccessContext {
        now_ms: 90,
        ..context()
    };
    let request = VfsRequest::new(VfsAccess::Delete, "bucket", Some("p/a"));
    assert_eq!(turn, Ok(Next::Call(authorize_call(&later, request))));
}

#[test]
fn stale_copy_removed() {
    // A source removed during the copy refuses the move, and the copied bytes go.
    let mut operation = copied(moving(HandleKind::File), rows(HandleKind::File), no_open());
    operation.next(no_open()).unwrap();
    let gone = vec![None; rows(HandleKind::File).len()];
    let turn = operation.next(IoResult::Values(gone));
    assert_eq!(turn, Err(VfsError::StaleHandle));
    let calls = operation.abort();
    let release = vfs_call(VfsEffect::ReleasePermit { permit_id: id(9) });
    assert_eq!(calls[0], release);
    assert!(rolls_back(&calls));
}

#[test]
fn unneeded_copy_removed() {
    // A replaced destination that is gone after the copy takes the staged file as it is.
    let mut operation = copied(replacing(), replaced_rows(token_row()), no_open());
    operation.next(no_open()).unwrap();
    let mut free = replaced_rows(token_row());
    free[2] = None;
    operation.next(IoResult::Values(free)).unwrap();
    let turn = operation.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert!(!operation.committed);
    operation.next(child(())).unwrap();
    operation.next(IoResult::Done).unwrap();
    let settled = ReceiptOutcome::Applied {
        life_id: None,
        version_id: None,
    };
    let Ok(Next::Then { calls, .. }) = operation.next(child(settled)) else {
        panic!("the move settles with its releases");
    };
    assert!(rolls_back(&calls));
}

#[test]
fn later_open_moves() {
    // An open that came during the copy moves with the file, and so does its handle.
    let mut input = moving(HandleKind::File);
    (input.handle_id, input.instance_id) = (None, None);
    let mut read = rows(HandleKind::File);
    read.pop();
    let found = vfs(VfsEvent::Instance(Some(instance())));
    let mut operation = copied(input, read, found);
    let Ok(Next::Call(IoCall::Read(reads))) = operation.next(no_open()) else {
        panic!("the move reads its rows");
    };
    let handle = state_key(&VfsKey::Handle(scope(), 4)).unwrap();
    assert!(reads.iter().any(|(_, key)| *key == handle));
}

#[test]
fn foreign_open_stays() {
    // An open of an earlier file with this name keeps its own bytes and does not move along.
    let mut input = moving(HandleKind::File);
    (input.handle_id, input.instance_id) = (None, None);
    let mut operation = VfsRenameOperation::new(input).with_destination_put(prepared("q/b"));
    operation.first().unwrap();
    permit_taken(&mut operation).unwrap();
    let foreign = InstanceSummary {
        identity: HandleIdentity::File(FileIdentity::Committed { life_id: id(7) }),
        ..instance()
    };
    let found = vfs(VfsEvent::Instance(Some(foreign)));
    operation.next(found).unwrap();
    let Ok(Next::Call(IoCall::Read(reads))) = operation.next(no_open()) else {
        panic!("the move reads its rows");
    };
    let handle = state_key(&VfsKey::Handle(scope(), 4)).unwrap();
    assert!(!reads.iter().any(|(_, key)| *key == handle));
}

#[test]
fn moved_source_refused() {
    // A changed source or destination refuses the whole move; nothing waits on a receipt.
    let mut operation = admitted(HandleKind::File);
    operation
        .next(IoResult::Values(rows(HandleKind::File)))
        .unwrap();
    operation.next(staged_none()).unwrap();
    let turn = operation.next(put_done(Err(PutObjectError::HeadChanged)));
    assert_eq!(turn, Err(VfsError::Conflict));
    let mut operation = admitted(HandleKind::File);
    operation
        .next(IoResult::Values(rows(HandleKind::File)))
        .unwrap();
    operation.next(staged_none()).unwrap();
    let turn = operation.next(put_done(Err(PutObjectError::ObjectExists)));
    assert_eq!(turn, Err(VfsError::Exists));
}

#[test]
fn marker_directory_moves() {
    // An empty marker directory is checked for staged and live children, then moves as one put.
    let mut operation = admitted(HandleKind::Directory);
    let turn = operation.next(IoResult::Values(rows(HandleKind::Directory)));
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { prefix, .. } if prefix == "q/b/"));
    let turn = operation.next(staged_none());
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { prefix, .. } if prefix == "p/a/"));
    let turn = operation.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
    let own = head_key("bucket", "p/a/").unwrap();
    let page = IoResult::Page {
        rows: vec![(own, head(2, Some(4)))],
        next: None,
    };
    let turn = operation.next(page);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
}

#[test]
fn nonempty_directory_stays() {
    // A live hidden S3 child keeps a directory in place.
    let mut operation = admitted(HandleKind::Directory);
    operation
        .next(IoResult::Values(rows(HandleKind::Directory)))
        .unwrap();
    operation.next(staged_none()).unwrap();
    operation.next(staged_none()).unwrap();
    let child_key = head_key("bucket", "p/a/x").unwrap();
    let page = IoResult::Page {
        rows: vec![(child_key, head(6, Some(7)))],
        next: None,
    };
    assert_eq!(operation.next(page), Err(VfsError::NotEmpty));
}

#[test]
fn denied_marker_skipped() {
    // A parent marker the caller may not write is left out; the move goes on.
    let mut operation = VfsRenameOperation::new(moving(HandleKind::File))
        .with_destination_put(prepared("q/b"))
        .with_parent_marker(prepared("p/"));
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation.next(granted()).unwrap();
    operation.next(granted()).unwrap();
    let denied = IoResult::Child(ChildOutcome::new(Err::<
        super::super::policy::VfsGrant,
        VfsError,
    >(VfsError::Denied)));
    let turn = operation.next(denied);
    assert!(matches!(asked(&turn), VfsEffect::AcquirePermit { .. }));
    assert_eq!(operation.marker, None);
    // The parent already has a live marker, so the move needs none.
    let turn = operation.next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }));
    operation.next(no_open()).unwrap();
    assert!(turn.is_ok());
    let turn = operation.next(no_open());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(ref reads))) if reads.len() == 1));
    let turn = operation.next(IoResult::Values(vec![Some(head(1, Some(3)))]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(ref reads))) if reads.len() > 1));
}

/// An empty write of `key`, whose bucket stores its files as they are at a provider.
fn linked(key: &str) -> PutObjectConfig {
    let rule = BackendImport {
        import_id: id(50),
        group_id: id(3),
        backend_id: id(51),
        backend_prefix: "in/".to_string(),
        bucket: "bucket".to_string(),
        key_prefix: String::new(),
        schedule: None,
        created_by: user(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: Some(id(52)),
        write_prefix: Some("raw/".to_string()),
        write_pattern: PLAIN_PATTERN.to_string(),
    };
    let inputs = GroupRoutingInputs {
        default_target: Some(RoutingTarget::Backend(BackendRef::Group(id(52)))),
        backend_ids: [id(51), id(52)].into(),
        imports: vec![rule],
        ..GroupRoutingInputs::default()
    };
    let mut put = prepared(key);
    put.request.body = Some(BackendStream::empty());
    put.routing = RoutingSnapshot::new(id(3), BackendCatalog::new("default"));
    put.routing = put.routing.with_group_inputs(inputs);
    put
}

/// The first effect on a backend that a child asks for, while every row it reads is absent.
fn first_blob(turn: Result<Next<()>, VfsError>) -> BlobEffect {
    let Ok(Next::Call(IoCall::Child(mut child))) = turn else {
        panic!("expected a child, got {turn:?}");
    };
    let mut effects = child.start();
    loop {
        match effects.pop() {
            Some(Effect::Storage(StorageEffect::BatchRead { reads, .. })) => {
                let values = reads.into_iter().map(|(_, key)| (key, None)).collect();
                let event = StorageEvent::BatchReadResult { values };
                effects = child.step(Event::Storage(event));
            }
            Some(Effect::Blob(effect)) => return *effect,
            other => panic!("expected a backend effect, got {other:?}"),
        }
    }
}

/// A move out of a linked folder, whose old parent has the head `parent`, up to its write.
fn left_folder(parent: Option<Value>) -> (VfsRenameOperation, Result<Next<()>, VfsError>) {
    let mut operation = admitted(HandleKind::File).with_destination_put(linked("q/b"));
    operation.marker = Some(linked("p/"));
    let turn = reread(&mut operation, parent);
    (operation, turn)
}

/// Answers the rows of a move with `parent` as the head of the old folder's marker.
fn reread(operation: &mut VfsRenameOperation, parent: Option<Value>) -> Result<Next<()>, VfsError> {
    let mut read = rows(HandleKind::File);
    read.push(parent);
    operation.next(IoResult::Values(read)).unwrap();
    operation.next(staged_none())
}

fn plain_path(effect: BlobEffect) -> String {
    match effect {
        BlobEffect::WritePlain { plain, .. } => plain.path,
        BlobEffect::StatPlain { path, .. } => path,
        other => panic!("expected a linked file, got {other:?}"),
    }
}

#[test]
fn linked_marker_first() {
    // The marker of a linked folder is an ordinary linked file, written before the move.
    let (mut operation, turn) = left_folder(None);
    assert_eq!(plain_path(first_blob(turn)), "raw/p/");
    let turn = operation.next(put_done(Ok(stored())));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))), "{turn:?}");
    // The move then finds the marker and commits without one of its own.
    let turn = reread(&mut operation, Some(head(6, Some(7))));
    assert_eq!(operation.marker, None);
    assert_eq!(plain_path(first_blob(turn)), "raw/q/b");
    // A folder that has its marker already gets no other file.
    let (operation, turn) = left_folder(Some(head(6, Some(7))));
    assert_eq!(operation.marker, None);
    assert_eq!(plain_path(first_blob(turn)), "raw/q/b");
}

#[test]
fn marker_precedes_copy() {
    // The marker of a linked folder is written before any byte of the file is copied, and the
    // folder is looked at again after the copy.
    let mut operation = admitted(HandleKind::File).with_destination_put(sized("q/b"));
    operation.marker = Some(linked("p/"));
    let turn = reread(&mut operation, None);
    assert_eq!(plain_path(first_blob(turn)), "raw/p/");
    operation.next(put_done(Ok(stored()))).unwrap();
    let turn = reread(&mut operation, Some(head(6, Some(7))));
    assert_eq!(asked(&turn), VfsEffect::ReleasePermit { permit_id: id(9) });
    let turn = operation.next(vfs(VfsEvent::Done));
    let turn = store_bytes(turn, |result| operation.next(result));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))), "{turn:?}");
    operation.next(granted()).unwrap();
    let turn = permit_taken(&mut operation);
    shared(&mut operation, turn);
    // Somebody deleted the marker during the copy, so the folder gets it again.
    let turn = reread(&mut operation, None);
    assert_eq!(plain_path(first_blob(turn)), "raw/p/");
}

#[test]
fn failed_marker_stays() {
    // Without its marker the folder keeps the file: no move was asked for.
    let (mut operation, _) = left_folder(None);
    let full = PutObjectError::BlobWriteFailed(BlobError::WriteError("refused".to_string()));
    let turn = operation.next(put_done(Err(full)));
    assert!(matches!(turn, Err(VfsError::Storage(_))), "{turn:?}");
    let release = vfs_call(VfsEffect::ReleasePermit { permit_id: id(9) });
    assert_eq!(operation.abort(), vec![release]);
}

#[test]
fn last_child_removed() {
    // Removing a committed file with an admitted parent marker is one put of the marker.
    let input = RemoveInput {
        context: context(),
        key: "p/a".to_string(),
        kind: HandleKind::File,
        handle_id: None,
        identity: identity(HandleKind::File),
        instance_id: None,
        attempt_id: id(21),
    };
    let mut operation = VfsRemoveOperation::new(input).with_parent_marker(prepared("p/"));
    operation.first().unwrap();
    let turn = operation.next(granted());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(granted());
    assert!(matches!(asked(&turn), VfsEffect::AcquirePermit { .. }));
    let turn = operation.next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }));
    assert!(matches!(asked(&turn), VfsEffect::LookupInstance { .. }));
    let turn = operation.next(no_open());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    let turn = operation.next(IoResult::Values(vec![
        None,
        Some(head(2, Some(4))),
        None,
        None,
    ]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert!(operation.joint);
    let turn = operation.next(put_done(Err(PutObjectError::FenceTaken)));
    assert_eq!(turn, Err(VfsError::Conflict));
}

#[test]
fn live_marker_kept() {
    // When the parent marker is already live, remove deletes the child without rewriting it.
    let input = RemoveInput {
        context: context(),
        key: "p/a".to_string(),
        kind: HandleKind::File,
        handle_id: None,
        identity: identity(HandleKind::File),
        instance_id: None,
        attempt_id: id(22),
    };
    let mut operation = VfsRemoveOperation::new(input).with_parent_marker(prepared("p/"));
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation.next(granted()).unwrap();
    operation
        .next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }))
        .unwrap();
    operation.next(no_open()).unwrap();
    let turn = operation.next(IoResult::Values(vec![
        None,
        Some(head(2, Some(4))),
        None,
        Some(head(1, Some(3))),
    ]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert!(!operation.joint);
}

fn unpublished() -> HandleIdentity {
    HandleIdentity::File(FileIdentity::Unpublished {
        token: id(6),
        predecessor: None,
    })
}

/// An unpublished file with its live stage that replaces the live destination.
fn replacing() -> RenameInput {
    let mut stage = dirty_stage();
    stage.base = StageBase::Unpublished {
        token: id(6),
        predecessor: None,
    };
    RenameInput {
        identity: unpublished(),
        replace: true,
        stage: Some(stage),
        ..moving(HandleKind::File)
    }
}

/// The rows of [`replacing`]: the source token, a live destination named by handle 5, both
/// reverse rows and the source handle, as `token` reads.
fn replaced_rows(token: Option<Value>) -> Vec<Option<Value>> {
    let name = |handle_id| Some(Value::from(encode_handle_id(handle_id).to_vec()));
    let live = LiveHandle {
        key: "p/a".to_string(),
        identity: unpublished(),
        mode: 0o644,
        attribute_change: 1,
        cookie_id: 9,
        detached: None,
        exclusive_create: None,
    };
    let handle = Value::from(VfsHandleRow::Live(live).to_bytes().unwrap());
    vec![
        None,
        token,
        Some(head(3, Some(5))),
        None,
        None,
        None,
        name(4),
        name(5),
        Some(handle),
    ]
}

fn token_row() -> Option<Value> {
    Some(Value::from(encode_token(id(6)).to_vec()))
}

#[test]
fn unpublished_publish_plan() {
    // The stage publishes at the destination: the source token and stage go with the put, and
    // the handle takes the destination's new life.
    let rows = replaced_rows(token_row());
    let moved = committed_move(&replacing(), &scope(), &rows, (id(30), id(31)), 70).unwrap();
    assert_eq!(moved.displaced, Some(5));
    let plan = &moved.rows;
    let source_head = head_key("bucket", "p/a").unwrap();
    let source_watch = super::super::watch_key("bucket", "p/a").unwrap();
    let stage = state_key(&VfsKey::LiveStage(scope(), 4)).unwrap();
    let guard = |key: &Key| plan.guards.iter().find(|(_, row, _)| row == key);
    assert_eq!(guard(&source_head).map(|row| row.2.clone()), Some(None));
    assert_eq!(
        guard(&source_watch).map(|row| row.2.clone()),
        Some(token_row())
    );
    assert!(guard(&stage).is_some_and(|row| row.2.is_some()));
    let deleted = |key: &Key| plan.deletes.iter().any(|(_, row)| row == key);
    assert!(deleted(&source_watch) && deleted(&stage));
    assert!(!deleted(&source_head));
    assert_eq!(written(plan, &VfsKey::LiveStage(scope(), 4)), None);
    let handle = written(plan, &VfsKey::Handle(scope(), 4)).unwrap();
    let VfsHandleRow::Live(handle) = VfsHandleRow::from_bytes(&handle).unwrap() else {
        panic!("the moved handle stays live");
    };
    let life = HandleIdentity::File(FileIdentity::Committed { life_id: id(31) });
    assert_eq!((handle.key.as_str(), handle.identity), ("q/b", life));
    let receipt = written(plan, &VfsKey::Receipt(id(20))).unwrap();
    assert_eq!(
        VfsReceipt::from_bytes(&receipt).unwrap().change,
        ReceiptChange::FilePublish {
            key: "q/b".to_string(),
            version_id: id(30),
            life_id: id(31),
            handle_id: Some(4),
            stage_id: Some(id(12)),
        }
    );
}

/// Runs [`replacing`] through admission and the permit up to its rows read.
fn replace_admitted() -> VfsRenameOperation {
    let mut operation = VfsRenameOperation::new(replacing()).with_destination_put(prepared("q/b"));
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation.next(granted()).unwrap();
    let turn = operation.next(granted());
    assert!(matches!(asked(&turn), VfsEffect::AcquirePermit { .. }));
    let turn = operation.next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }));
    shared(&mut operation, turn);
    operation
}

#[test]
fn unpublished_replaces_live() {
    // An unpublished file over a live destination is one put that settles like a publication.
    let mut operation = replace_admitted();
    let turn = operation.next(IoResult::Values(replaced_rows(token_row())));
    // The replaced destination is admitted for deletion first.
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(granted());
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { prefix, .. } if prefix == "q/b/"));
    let turn = operation.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert!(operation.committed);
    assert_eq!(
        operation.next(put_done(Ok(stored()))),
        Ok(Next::Call(IoCall::Sync))
    );
    let turn = operation.next(IoResult::Done);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let settled = ReceiptOutcome::Applied {
        life_id: Some(id(31)),
        version_id: None,
    };
    let Ok(Next::Then { output: (), calls }) = operation.next(child(settled)) else {
        panic!("the move settles with its releases");
    };
    let detach = vfs_call(VfsEffect::DetachInstance {
        scope: scope(),
        handle_id: 5,
        instance_id: None,
        reason: DetachReason::Displaced,
    });
    assert_eq!(calls.first(), Some(&detach));
}

#[test]
fn replaced_token_refused() {
    // A token gone before the read is a stale handle; one taken before the commit conflicts.
    let mut operation = replace_admitted();
    let turn = operation.next(IoResult::Values(replaced_rows(None)));
    assert_eq!(turn, Err(VfsError::StaleHandle));
    let mut operation = replace_admitted();
    operation
        .next(IoResult::Values(replaced_rows(token_row())))
        .unwrap();
    operation.next(granted()).unwrap();
    operation.next(staged_none()).unwrap();
    let turn = operation.next(put_done(Err(PutObjectError::FenceTaken)));
    assert_eq!(turn, Err(VfsError::Conflict));
}

fn removing(kind: HandleKind) -> RemoveInput {
    RemoveInput {
        context: context(),
        key: "p/a".to_string(),
        kind,
        handle_id: None,
        identity: identity(kind),
        instance_id: None,
        attempt_id: id(21),
    }
}

fn permitted() -> IoResult {
    vfs(VfsEvent::PermitAcquired { permit_id: id(9) })
}

#[test]
fn stale_source_refused() {
    // A same-life S3 overwrite after the copy refuses the move instead of deleting newer bytes.
    let mut input = moving(HandleKind::File);
    input.source_version = Some(id(8));
    let mut operation = admitted_as(input);
    operation
        .next(IoResult::Values(rows(HandleKind::File)))
        .unwrap();
    assert_eq!(operation.next(staged_none()), Err(VfsError::Conflict));
    let mut input = moving(HandleKind::File);
    input.source_version = Some(id(2));
    let mut operation = admitted_as(input);
    operation
        .next(IoResult::Values(rows(HandleKind::File)))
        .unwrap();
    let turn = operation.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
}

#[test]
fn destination_delete_needed() {
    // Replacing a live destination needs delete rights on it, checked under the permit.
    let mut input = moving(HandleKind::File);
    input.replace = true;
    let mut operation = admitted_as(input);
    let mut rows = rows(HandleKind::File);
    rows[2] = Some(head(3, Some(5)));
    let turn = operation.next(IoResult::Values(rows));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.next(denied()), Err(VfsError::Denied));
}

#[test]
fn share_delete_refused() {
    // An open that does not share delete access blocks both a move and a removal.
    let locked = || {
        let summary = aruna_core::vfs_effects::InstanceSummary {
            allows_delete: false,
            ..instance()
        };
        vfs(VfsEvent::Instance(Some(summary)))
    };
    let mut operation =
        VfsRenameOperation::new(moving(HandleKind::File)).with_destination_put(prepared("q/b"));
    operation.first().unwrap();
    for _ in 0..3 {
        operation.next(granted()).unwrap();
    }
    operation.next(permitted()).unwrap();
    operation.next(no_open()).unwrap();
    assert_eq!(operation.next(locked()), Err(VfsError::ShareViolation));
    let mut remove = VfsRemoveOperation::new(removing(HandleKind::File));
    remove.first().unwrap();
    remove.next(granted()).unwrap();
    remove.next(permitted()).unwrap();
    assert_eq!(remove.next(locked()), Err(VfsError::ShareViolation));
}

#[test]
fn saving_file_stays() {
    // A file that is being saved is neither moved, replaced nor removed; the caller comes back.
    let saving = || {
        let summary = InstanceSummary {
            saving: true,
            ..instance()
        };
        vfs(VfsEvent::Instance(Some(summary)))
    };
    let admitted = || {
        let mut operation = VfsRenameOperation::new(moving(HandleKind::File));
        operation.first().unwrap();
        permit_taken(&mut operation).unwrap();
        operation
    };
    assert_eq!(admitted().next(saving()), Err(VfsError::Conflict));
    let mut operation = admitted();
    operation.next(no_open()).unwrap();
    assert_eq!(operation.next(saving()), Err(VfsError::Conflict));
    let mut remove = VfsRemoveOperation::new(removing(HandleKind::File));
    remove.first().unwrap();
    remove.next(granted()).unwrap();
    remove.next(permitted()).unwrap();
    let turn = remove.next(saving());
    assert!(matches!(turn, Err(VfsError::Unavailable(_))));
}

/// An NFS directory move onto the live marker `q/b/`, up to the probe of its destination.
fn replacing_directory() -> VfsRenameOperation {
    let mut input = moving(HandleKind::Directory);
    input.replace = true;
    let mut operation = admitted_as(input);
    let mut rows = rows(HandleKind::Directory);
    rows[4] = Some(head(7, Some(8)));
    let turn = operation.next(IoResult::Values(rows));
    // The replaced directory is admitted for deletion first.
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(granted());
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { prefix, .. } if prefix == "q/b/"));
    let turn = operation.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
    operation
}

#[test]
fn nfs_replaces_empty() {
    // NFS moves a directory onto an empty one; the destination's own marker is no child.
    let mut operation = replacing_directory();
    let own = head_key("bucket", "q/b/").unwrap();
    let page = IoResult::Page {
        rows: vec![(own, head(7, Some(8)))],
        next: None,
    };
    let turn = operation.next(page);
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { prefix, .. } if prefix == "p/a/"));
    operation.next(staged_none()).unwrap();
    let own = head_key("bucket", "p/a/").unwrap();
    let page = IoResult::Page {
        rows: vec![(own, head(2, Some(4)))],
        next: None,
    };
    assert!(matches!(
        operation.next(page),
        Ok(Next::Call(IoCall::Child(_)))
    ));
}

#[test]
fn nfs_keeps_nonempty() {
    // A destination directory with a live child is not replaced.
    let mut operation = replacing_directory();
    let child_key = head_key("bucket", "q/b/x").unwrap();
    let page = IoResult::Page {
        rows: vec![(child_key, head(6, Some(7)))],
        next: None,
    };
    assert_eq!(operation.next(page), Err(VfsError::NotEmpty));
}

#[test]
fn tombstones_page_on() {
    // A full page of delete markers decides nothing; the probe reads on until a live child.
    let mut operation = VfsRemoveOperation::new(removing(HandleKind::Directory));
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation.next(permitted()).unwrap();
    let turn = operation.next(no_open());
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { prefix, .. } if prefix == "p/a/"));
    let turn = operation.next(staged_none());
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { after: None, .. }))
    ));
    let rows: Vec<_> = (0..STATE_PAGE)
        .map(|index| {
            let key = head_key("bucket", &format!("p/a/{index:03}")).unwrap();
            (key, head(2, None))
        })
        .collect();
    let last = rows.last().map(|row| row.0.clone());
    let turn = operation.next(IoResult::Page {
        rows,
        next: last.clone(),
    });
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { ref after, .. })) if *after == last));
    let live = vec![(head_key("bucket", "p/a/zz").unwrap(), head(6, Some(7)))];
    let page = IoResult::Page {
        rows: live,
        next: None,
    };
    assert_eq!(operation.next(page), Err(VfsError::NotEmpty));
}

#[test]
fn refused_marker_denies() {
    // Without the right to write the parent marker, the last route to an implicit parent is
    // not removed; a parent with a live marker needs no write.
    let run = |parent: Option<Value>| {
        let mut operation =
            VfsRemoveOperation::new(removing(HandleKind::File)).with_parent_marker(prepared("p/"));
        operation.first().unwrap();
        operation.next(granted()).unwrap();
        operation.next(denied()).unwrap();
        operation.next(permitted()).unwrap();
        operation.next(no_open()).unwrap();
        let rows = vec![None, Some(head(2, Some(4))), None, parent];
        operation.next(IoResult::Values(rows))
    };
    assert_eq!(run(None), Err(VfsError::Denied));
    let kept = run(Some(head(1, Some(3))));
    assert!(matches!(kept, Ok(Next::Call(IoCall::Child(_)))));
}

#[test]
fn unprepared_parent_refused() {
    // The last child of an implicit parent is not removed without a prepared parent marker;
    // a parent with a live marker needs none and is guarded instead.
    let run = |parent: Option<Value>| {
        let mut operation = VfsRemoveOperation::new(removing(HandleKind::File));
        operation.first().unwrap();
        operation.next(granted()).unwrap();
        operation.next(permitted()).unwrap();
        let turn = operation.next(no_open());
        let Ok(Next::Call(IoCall::Read(reads))) = turn else {
            panic!("expected the rows, got {turn:?}");
        };
        assert_eq!(reads.len(), 4);
        let rows = vec![None, Some(head(2, Some(4))), None, parent];
        operation.next(IoResult::Values(rows))
    };
    assert_eq!(run(None), Err(VfsError::Conflict));
    let kept = run(Some(head(1, Some(3))));
    assert!(matches!(kept, Ok(Next::Call(IoCall::Child(_)))));
}

#[test]
fn unpublished_copy_guarded() {
    // An unpublished file replacing a live name takes its file guard before copying so writers
    // wait; an edit that landed before the guard refuses the move and releases the guard.
    let run_to_guard = |edit, size| {
        let mut operation = VfsRenameOperation::new(replacing())
            .with_destination_put(sized("q/b"))
            .with_source_edit(edit, size);
        operation.first().unwrap();
        let turn = permit_taken(&mut operation);
        shared(&mut operation, turn);
        operation
            .next(IoResult::Values(replaced_rows(token_row())))
            .unwrap();
        operation.next(granted()).unwrap();
        let turn = operation.next(staged_none());
        assert_eq!(asked(&turn), VfsEffect::ReleasePermit { permit_id: id(9) });
        let turn = operation.next(vfs(VfsEvent::Done));
        assert_eq!(
            asked(&turn),
            VfsEffect::AcquireGuards {
                scope: scope(),
                instances: vec![1],
            }
        );
        let turn = operation.next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }));
        assert_eq!(
            asked(&turn),
            VfsEffect::LookupById {
                scope: scope(),
                instance_id: 1,
            }
        );
        operation
    };

    let mut changed = run_to_guard(1, 5);
    let edited = InstanceSummary {
        identity: unpublished(),
        edit_generation: 2,
        logical_size: 5,
        ..instance()
    };
    assert_eq!(
        changed.next(vfs(VfsEvent::Instance(Some(edited)))),
        Err(VfsError::Conflict)
    );
    assert_eq!(
        changed.abort(),
        vec![vfs_call(VfsEffect::ReleaseGuard { guard_id: id(10) })]
    );

    let mut fixed = run_to_guard(1, 5);
    let steady = InstanceSummary {
        identity: unpublished(),
        edit_generation: 1,
        logical_size: 5,
        ..instance()
    };
    let turn = fixed.next(vfs(VfsEvent::Instance(Some(steady.clone()))));
    let turn = store_bytes(turn, |result| fixed.next(result));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = permit_taken(&mut fixed);
    assert!(matches!(asked(&turn), VfsEffect::LookupInstance { key, .. } if key == "p/a"));
    fixed.next(vfs(VfsEvent::Instance(Some(steady)))).unwrap();
    fixed.next(no_open()).unwrap();
    fixed
        .next(IoResult::Values(replaced_rows(token_row())))
        .unwrap();
    fixed.next(granted()).unwrap();
    let turn = fixed.next(staged_none());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    fixed.next(put_done(Ok(stored()))).unwrap();
    fixed.next(IoResult::Done).unwrap();
    let settled = ReceiptOutcome::Applied {
        life_id: Some(id(31)),
        version_id: Some(id(20)),
    };
    let Ok(Next::Then { calls, .. }) = fixed.next(child(settled)) else {
        panic!("expected settled rename with releases");
    };
    assert!(calls.contains(&vfs_call(VfsEffect::ReleaseGuard { guard_id: id(10) })));
    assert!(calls.contains(&vfs_call(VfsEffect::ReleasePermit { permit_id: id(9) })));
}
