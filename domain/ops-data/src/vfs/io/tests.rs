//! Guarded NFS checkpoints with fresh write admission and owned aborts, empty writes that stage
//! nothing, and directory opens that page past delete markers to a child the caller may see.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::STATE_PAGE;
use super::super::handles::HandleAllocation;
use super::super::handles_tests::{
    asked, context, denied, granted, head, id, instance, scope, vfs,
};
use super::super::mutate::tests::dirty_stage;
use super::super::policy::{VfsAccess, VfsRequest, authorize_call};
use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::storage::vfs::{
    DirectoryWitness, FileIdentity, HandleIdentity, HandleKind, NfsStageRecord, StageBase,
    StageScope, VfsRecord,
};
use aruna_core::types::Value;
use aruna_core::vfs_effects::{ReadLockCheck, StageSlice, VfsFailure};

fn release() -> IoCall {
    vfs_call(VfsEffect::ReleaseGuard { guard_id: id(10) })
}

/// A commit of handle 4 run up to its guarded instance lookup.
fn committing() -> VfsCommitOperation {
    let mut operation = VfsCommitOperation::new(CommitInput {
        context: context(),
        instance_id: 1,
        record: dirty_stage(),
        previous: None,
    });
    let turn = operation.first();
    assert!(matches!(asked(&turn), VfsEffect::AcquireGuards { .. }));
    let turn = operation.next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }));
    assert!(matches!(
        asked(&turn),
        VfsEffect::LookupHandle { handle_id: 4, .. }
    ));
    operation
}

/// A dirty commit run up to its claim, with the live row at generation 5.
fn begun() -> VfsCommitOperation {
    let mut operation = committing();
    operation
        .next(vfs(VfsEvent::Instance(Some(instance()))))
        .unwrap();
    let turn = operation.next(granted());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    let live = NfsStageRecord {
        generation: 5,
        ..dirty_stage()
    };
    let row = Value::from(live.to_bytes().unwrap());
    // The generation follows the row read under the guard, not the caller's guess.
    let turn = operation.next(IoResult::Values(vec![Some(row)]));
    assert!(matches!(
        asked(&turn),
        VfsEffect::BeginCheckpoint { generation: 6, .. }
    ));
    operation
}

#[test]
fn recovery_seals_refused() {
    // For recovery the staged bytes are sealed although their writer lost its rights; a part of
    // the published file that the stage does not hold is still read with those rights only.
    for (missing, reads) in [(0, false), (4, true)] {
        let mut operation = committing().with_recovery();
        let mut found = instance();
        let life_id = id(4);
        found.identity = HandleIdentity::File(FileIdentity::Committed { life_id });
        found.base_version = Some(id(2));
        operation
            .next(vfs(VfsEvent::Instance(Some(found))))
            .unwrap();
        operation.next(denied()).unwrap();
        let row = Value::from(dirty_stage().to_bytes().unwrap());
        let turn = operation.next(IoResult::Values(vec![Some(row)]));
        assert!(matches!(asked(&turn), VfsEffect::BeginCheckpoint { .. }));
        let missing_base = vec![ByteRange {
            offset: 0,
            length: missing,
        }];
        let turn = operation.next(vfs(VfsEvent::CheckpointPlan {
            missing_base: missing_base.into_iter().filter(|_| reads).collect(),
            logical_size: 5,
        }));
        match reads {
            true => assert_eq!(operation.next(denied()), Err(VfsError::Denied)),
            false => assert!(matches!(asked(&turn), VfsEffect::SealCheckpoint { .. })),
        }
    }
}

// A read from a backend the node lost names it and fails for good, so NFS hints no retry.
#[test]
fn missing_backend_fails() {
    let backend = aruna_core::structs::storage::blob::BackendRef::node_default();
    let error = read_error(GetObjectError::BackendMissing(backend));
    let VfsError::Storage(text) = error else {
        panic!("expected a storage failure, got {error:?}");
    };
    assert!(text.contains("node:default"), "{text}");
}

// A linked file with other bytes than the version fails for good, so NFS hints no retry.
#[test]
fn changed_file_fails() {
    let error = read_error(GetObjectError::FileChanged);
    assert!(matches!(error, VfsError::Storage(_)), "{error:?}");
    // Also when the change shows only while the stream is collected.
    let bytes = Err(aruna_core::errors::BlobError::FileChanged.to_string());
    let answer = Box::new(aruna_core::events::Event::blob(
        BlobEvent::StreamCollected { bytes },
    ));
    let error = collected(IoResult::Event(answer)).unwrap_err();
    assert!(matches!(error, VfsError::Storage(_)), "{error:?}");
}

#[test]
fn clean_commit_skips() {
    // A clean instance is still admitted to write at its guarded size, then makes no checkpoint.
    let mut operation = committing();
    let clean = InstanceSummary {
        dirty: false,
        ..instance()
    };
    let turn = operation.next(vfs(VfsEvent::Instance(Some(clean))));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(granted());
    assert_eq!(asked(&turn), VfsEffect::WriteVerifier);
    let turn = operation.next(vfs(VfsEvent::Verifier { verifier: [7; 8] }));
    let Ok(Next::Then { output, calls }) = turn else {
        panic!("expected the verifier with the guard release");
    };
    assert_eq!((output, calls), ([7; 8], vec![release()]));
}

#[test]
fn empty_write_unchanged() {
    // An empty write past the end is checked and answered with the current size and verifier;
    // it stages nothing and makes no checkpoint, at either stable level.
    for stable in [WriteStable::Unstable, WriteStable::FileSync] {
        let mut operation = VfsWriteOperation::new(WriteInput {
            context: context(),
            key: "p/a".to_string(),
            instance_id: 1,
            owner_id: 1,
            change: StageChange::Write {
                offset: 9,
                data: Vec::new(),
                append: false,
            },
            stable,
            anonymous: false,
            checkpoint: Some(CommitInput {
                context: context(),
                instance_id: 1,
                record: dirty_stage(),
                previous: None,
            }),
        });
        let turn = operation.first();
        assert!(matches!(asked(&turn), VfsEffect::AcquireGuards { .. }));
        let turn = operation.next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }));
        assert!(matches!(asked(&turn), VfsEffect::LookupById { .. }));
        let turn = operation.next(vfs(VfsEvent::Instance(Some(instance()))));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
        let turn = operation.next(granted());
        assert_eq!(turn, Ok(Next::Call(release())));
        let turn = operation.next(vfs(VfsEvent::Done));
        assert_eq!(asked(&turn), VfsEffect::WriteVerifier);
        let turn = operation.next(vfs(VfsEvent::Verifier { verifier: [7; 8] }));
        let written = WriteResult {
            written: 0,
            new_size: 5,
            change: 0,
            verifier: [7; 8],
            committed: true,
            publish: false,
        };
        assert_eq!(turn, Ok(Next::Done(written)));
    }
}

#[test]
fn commit_needs_put() {
    // A writer that lost write access cannot make its bytes durable, even with read access.
    let mut operation = committing();
    operation
        .next(vfs(VfsEvent::Instance(Some(instance()))))
        .unwrap();
    assert_eq!(operation.next(denied()), Err(VfsError::Denied));
    assert_eq!(operation.abort(), vec![release()]);
}

#[test]
fn lost_claim_untouched() {
    // A request whose claim was refused never drops the generation another request owns.
    let mut operation = begun();
    let conflict = vfs(VfsEvent::Failed(VfsFailure::Conflict));
    assert_eq!(operation.next(conflict), Err(VfsError::Conflict));
    assert_eq!(operation.abort(), vec![release()]);
}

#[test]
fn abort_drops_own() {
    // An accepted claim is aborted as that claim, never removed as a plain file; base ranges
    // to copy need an exact-version read admission first.
    let mut operation = begun();
    let plan = VfsEvent::CheckpointPlan {
        missing_base: vec![ByteRange {
            offset: 5,
            length: 3,
        }],
        logical_size: 8,
    };
    let turn = operation.next(vfs(plan));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let abort = VfsEffect::AbortCheckpoint {
        scope: scope(),
        instance_id: 1,
        stage_id: id(12),
        generation: 6,
    };
    assert_eq!(operation.abort(), vec![vfs_call(abort), release()]);
}

#[test]
fn uncertain_row_read() {
    // A row write with an unknown outcome is read back after a sync before anything is undone.
    let mut operation = begun();
    let plan = VfsEvent::CheckpointPlan {
        missing_base: Vec::new(),
        logical_size: 5,
    };
    let turn = operation.next(vfs(plan));
    assert!(matches!(
        asked(&turn),
        VfsEffect::SealCheckpoint { generation: 6, .. }
    ));
    let sealed = VfsEvent::CheckpointWritten {
        filename: "c-6".to_string(),
        size: 5,
    };
    let turn = operation.next(vfs(sealed));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let lost = IoResult::Child(ChildOutcome::new(Err::<(), VfsError>(VfsError::Storage(
        "lost reply".to_string(),
    ))));
    assert_eq!(operation.next(lost), Ok(Next::Call(IoCall::Sync)));
    let turn = operation.next(IoResult::Done);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    let written = NfsStageRecord {
        generation: 6,
        checkpoint: "c-6".to_string(),
        ..dirty_stage()
    };
    let row = Value::from(written.to_bytes().unwrap());
    let turn = operation.next(IoResult::Values(vec![Some(row), None]));
    assert!(matches!(
        asked(&turn),
        VfsEffect::PromoteCheckpoint {
            generation: 6,
            old_generation: Some(5),
            ..
        }
    ));
}

#[test]
fn hidden_child_missing() {
    // An implicit directory pages past a full page of delete markers to its live child, and
    // shows only when the caller may see that child.
    let mut operation = VfsOpenOperation::new(OpenInput {
        context: context(),
        key: "d".to_string(),
        kind: HandleKind::Directory,
        create: false,
        exclusive: false,
        write: false,
        share: ShareMode::default(),
        delete_on_close: false,
        open_id: id(20),
        stable: false,
        mode: 0,
        mount_id: Ulid::nil(),
        stage_scope: StageScope::User,
    });
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    let turn = operation.next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    let turn = operation.next(IoResult::Values(vec![None, None, None]));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { after: None, .. }))
    ));
    let rows: Vec<_> = (0..STATE_PAGE)
        .map(|index| {
            let key = super::super::head_key("bucket", &format!("d/{index:03}")).unwrap();
            (key, head(2, None))
        })
        .collect();
    let last = rows.last().map(|row| row.0.clone());
    let turn = operation.next(IoResult::Page {
        rows,
        next: last.clone(),
    });
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { ref after, .. })) if *after == last));
    let live = vec![(
        super::super::head_key("bucket", "d/zz").unwrap(),
        head(6, Some(7)),
    )];
    let turn = operation.next(IoResult::Page {
        rows: live,
        next: None,
    });
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { .. }));
    let staged = VfsEvent::StagedList {
        entries: Vec::new(),
        sequence: 1,
        truncated: false,
    };
    let turn = operation.next(vfs(staged));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.next(denied()), Err(VfsError::NotFound));
}

#[test]
fn open_binds_handle() {
    // A stable open binds its freshly claimed handle onto the live instance before returning.
    let mut operation = VfsOpenOperation::new(OpenInput {
        context: context(),
        key: "p/new".to_string(),
        kind: HandleKind::File,
        create: true,
        exclusive: false,
        write: true,
        share: ShareMode::default(),
        delete_on_close: false,
        open_id: id(21),
        stable: true,
        mode: 0o600,
        mount_id: id(13),
        stage_scope: StageScope::User,
    });
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation
        .next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }))
        .unwrap();
    operation
        .next(IoResult::Values(vec![None, None, None]))
        .unwrap();
    operation
        .next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        })
        .unwrap();
    operation
        .next(vfs(VfsEvent::StagedList {
            entries: Vec::new(),
            sequence: 1,
            truncated: false,
        }))
        .unwrap();
    operation
        .next(IoResult::Child(ChildOutcome::new(Ok::<(), VfsError>(()))))
        .unwrap();
    let opened = VfsEvent::Opened {
        instance_id: 1,
        created: true,
        size: 0,
        change: 3,
    };
    operation.next(vfs(opened)).unwrap();
    let claimed = HandleAllocation {
        handle_id: 44,
        cookie_id: 45,
        created: true,
        exclusive_create: None,
    };
    let turn = operation.next(IoResult::Child(ChildOutcome::new(Ok::<
        HandleAllocation,
        VfsError,
    >(claimed))));
    assert_eq!(turn, Ok(Next::Call(IoCall::Sync)));
    let turn = operation.next(IoResult::Done);
    let VfsEffect::RebindInstance(request) = asked(&turn) else {
        panic!("expected handle rebind before permit release");
    };
    assert_eq!(request.handle_id, Some(44));
    assert_eq!(request.base_version, None);
    let bound = InstanceSummary {
        handle_id: Some(44),
        change: 4,
        ..instance()
    };
    let Ok(Next::Then { output, calls }) = operation.next(vfs(VfsEvent::Instance(Some(bound))))
    else {
        panic!("expected open completion with permit release");
    };
    assert_eq!(output.handle, Some(claimed));
    assert_eq!(output.change, 4);
    assert_eq!(
        calls,
        vec![vfs_call(VfsEffect::ReleasePermit { permit_id: id(9) })]
    );
}

#[test]
fn initial_create_commits() {
    // A brand-new unpublished file without a stage yet still creates its initial checkpoint.
    let mut record = dirty_stage();
    record.base = StageBase::Unpublished {
        token: id(30),
        predecessor: None,
    };
    let mut operation = VfsCommitOperation::new(CommitInput {
        context: context(),
        instance_id: 1,
        record,
        previous: None,
    });
    operation.first().unwrap();
    operation
        .next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }))
        .unwrap();
    let clean = InstanceSummary {
        dirty: false,
        stage_id: None,
        logical_size: 0,
        identity: HandleIdentity::File(FileIdentity::Unpublished {
            token: id(30),
            predecessor: None,
        }),
        base_version: None,
        ..instance()
    };
    operation
        .next(vfs(VfsEvent::Instance(Some(clean))))
        .unwrap();
    let turn = operation.next(granted());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
}

#[test]
fn commit_follows_instance() {
    // A flush and rename through the other protocol before the guard moved the base and the
    // key; the commit copies from the new exact version and admits the new name.
    let mut operation = committing();
    let moved = InstanceSummary {
        key: "p/b".to_string(),
        base_version: Some(id(9)),
        ..instance()
    };
    let turn = operation.next(vfs(VfsEvent::Instance(Some(moved))));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.input.record.key, "p/b");
    let base = StageBase::Committed {
        version_id: id(9),
        life_id: id(4),
    };
    assert_eq!(operation.input.record.base, base);
    let mut detached = committing();
    let gone = InstanceSummary {
        detached: Some(aruna_core::structs::storage::vfs::DetachReason::Unlinked),
        ..instance()
    };
    let turn = detached.next(vfs(VfsEvent::Instance(Some(gone))));
    assert_eq!(turn, Err(VfsError::StaleHandle));
}

/// A commit whose row write lost its reply, up to the settling sync.
fn uncertain() -> VfsCommitOperation {
    let mut operation = begun();
    let plan = VfsEvent::CheckpointPlan {
        missing_base: Vec::new(),
        logical_size: 5,
    };
    operation.next(vfs(plan)).unwrap();
    let sealed = VfsEvent::CheckpointWritten {
        filename: "c-6".to_string(),
        size: 5,
    };
    operation.next(vfs(sealed)).unwrap();
    let lost = IoResult::Child(ChildOutcome::new(Err::<(), VfsError>(VfsError::Storage(
        "lost reply".to_string(),
    ))));
    assert_eq!(operation.next(lost), Ok(Next::Call(IoCall::Sync)));
    operation
}

#[test]
fn uncertain_file_kept() {
    // A sealed file a row may name stays when the sync or the read back fails; only a row
    // read back without it lets the abort drop the claim.
    let mut settle = uncertain();
    assert!(settle.next(IoResult::Woke).is_err());
    assert_eq!(settle.abort(), vec![release()]);
    let mut check = uncertain();
    assert!(matches!(
        check.next(IoResult::Done),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    assert!(check.next(IoResult::Done).is_err());
    assert_eq!(check.abort(), vec![release()]);
    let mut absent = uncertain();
    absent.next(IoResult::Done).unwrap();
    let turn = absent.next(IoResult::Values(vec![None, None]));
    assert_eq!(turn, Err(VfsError::Storage("lost reply".to_string())));
    let abort = VfsEffect::AbortCheckpoint {
        scope: scope(),
        instance_id: 1,
        stage_id: id(12),
        generation: 6,
    };
    assert_eq!(absent.abort(), vec![vfs_call(abort), release()]);
}

#[test]
fn stable_dir_witness() {
    // An implicit directory whose first child is hidden still opens through a visible one, and
    // keeps the directory's own first child as its witness, the same for every caller.
    let mut operation = VfsOpenOperation::new(OpenInput {
        context: context(),
        key: "d".to_string(),
        kind: HandleKind::Directory,
        create: false,
        exclusive: false,
        write: false,
        share: ShareMode::default(),
        delete_on_close: false,
        open_id: id(20),
        stable: false,
        mode: 0,
        mount_id: Ulid::nil(),
        stage_scope: StageScope::User,
    });
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation
        .next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }))
        .unwrap();
    operation
        .next(IoResult::Values(vec![None, None, None]))
        .unwrap();
    let rows = vec![
        (
            super::super::head_key("bucket", "d/a").unwrap(),
            head(6, Some(7)),
        ),
        (
            super::super::head_key("bucket", "d/b").unwrap(),
            head(8, Some(9)),
        ),
    ];
    let turn = operation.next(IoResult::Page { rows, next: None });
    assert!(matches!(asked(&turn), VfsEffect::ListStaged { .. }));
    let staged = VfsEvent::StagedList {
        entries: Vec::new(),
        sequence: 1,
        truncated: false,
    };
    let turn = operation.next(vfs(staged));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(denied());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(granted());
    let VfsEffect::OpenInstance(request) = asked(&turn) else {
        panic!("expected the open through the second child");
    };
    let witness = DirectoryWitness::Descendant {
        key: "d/a".to_string(),
        life_id: id(7),
    };
    assert_eq!(request.identity, HandleIdentity::Directory(witness));
}

#[test]
fn staged_read_version() {
    // A staged read passes its lock check on and reports the version its base names.
    let mut operation = VfsReadOperation::new(ReadInput {
        context: context(),
        key: "p/a".to_string(),
        instance_id: Some(1),
        version_id: Some(id(2)),
        offset: 0,
        length: 3,
        lock_check: ReadLockCheck::Owner(5),
    });
    operation.first().unwrap();
    let turn = operation.next(granted());
    let VfsEffect::ReadStage { lock_check, .. } = asked(&turn) else {
        panic!("expected the staged read");
    };
    assert_eq!(lock_check, ReadLockCheck::Owner(5));
    let read = VfsEvent::StageRead {
        key: "p/a".to_string(),
        slices: vec![StageSlice::Written {
            offset: 0,
            data: vec![1, 2, 3],
        }],
        logical_size: 3,
        base_limit: 3,
        base_version: Some(id(2)),
    };
    let Ok(Next::Done(output)) = operation.next(vfs(read)) else {
        panic!("expected the read");
    };
    assert_eq!(output.version_id, Some(id(2)));
    assert!(output.base_ranges.is_empty());
    assert!(output.eof);
}

/// A served exact-version read of `version`, whose bytes the collect step answers.
fn served_version(version: Ulid) -> IoResult {
    let info = aruna_core::structs::storage::object_read::ObjectInfo {
        size: 5,
        version_created_at: None,
        etag: None,
        checksum_type: aruna_core::structs::storage::multipart::MultipartChecksumType::FullObject,
        hashes: Default::default(),
        composite_hashes: Default::default(),
        part_count: None,
    };
    let empty = futures_util::stream::empty::<Result<bytes::Bytes, std::io::Error>>();
    let read = GetObjectResult {
        blob: aruna_core::stream::BackendStream::new(empty),
        location: None,
        metadata: Default::default(),
        info,
        source_metadata: None,
        source_binding: None,
        last_refresh: None,
        version_id: Some(version),
        resolved_version_id: Some(version),
        resolved_range: None,
        source_policies: Vec::new(),
        served_source: None,
        reference_bound: true,
        holder_encrypted: false,
    };
    IoResult::Child(ChildOutcome::new(Ok::<GetObjectResult, GetObjectError>(
        read,
    )))
}

/// A served exact-version read of version 2, whose bytes the collect step answers.
fn served_base() -> IoResult {
    served_version(id(2))
}

#[test]
fn base_ranges_read() {
    // A read over a staged write and the base reports the base bytes it served, as read: a
    // short read at the end of the base reports only the bytes that came back.
    let mut operation = VfsReadOperation::new(ReadInput {
        context: context(),
        key: "p/a".to_string(),
        instance_id: Some(1),
        version_id: Some(id(2)),
        offset: 0,
        length: 8,
        lock_check: ReadLockCheck::Owner(5),
    });
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    let read = VfsEvent::StageRead {
        key: "p/a".to_string(),
        slices: vec![
            StageSlice::Written {
                offset: 0,
                data: vec![1, 2],
            },
            StageSlice::Base {
                offset: 2,
                length: 6,
            },
        ],
        logical_size: 8,
        base_limit: 8,
        base_version: Some(id(2)),
    };
    let turn = operation.next(vfs(read));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(served_base());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
    let bytes = BlobEvent::StreamCollected {
        bytes: Ok(vec![3, 4, 5]),
    };
    let collected = IoResult::Event(Box::new(aruna_core::events::Event::blob(bytes)));
    let Ok(Next::Done(output)) = operation.next(collected) else {
        panic!("expected the read");
    };
    assert_eq!(output.data, vec![1, 2, 3, 4, 5]);
    let served = ByteRange {
        offset: 2,
        length: 3,
    };
    assert_eq!(output.base_ranges, vec![served]);
}

#[test]
fn delete_close_owner() {
    // A read-only open with delete-on-close records its disposition owner for final delete.
    let mut operation = VfsOpenOperation::new(OpenInput {
        context: context(),
        key: "p/only".to_string(),
        kind: HandleKind::File,
        create: false,
        exclusive: false,
        write: false,
        share: ShareMode {
            delete_access: true,
            ..ShareMode::default()
        },
        delete_on_close: true,
        open_id: id(22),
        stable: false,
        mode: 0,
        mount_id: Ulid::nil(),
        stage_scope: StageScope::User,
    });
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    operation
        .next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }))
        .unwrap();
    operation
        .next(IoResult::Values(vec![Some(head(2, Some(4))), None, None]))
        .unwrap();
    operation
        .next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        })
        .unwrap();
    operation
        .next(vfs(VfsEvent::StagedList {
            entries: Vec::new(),
            sequence: 1,
            truncated: false,
        }))
        .unwrap();
    let existing = InstanceSummary {
        key: "p/only".to_string(),
        ..instance()
    };
    let turn = operation.next(vfs(VfsEvent::Instance(Some(existing))));
    let VfsEffect::OpenInstance(request) = asked(&turn) else {
        panic!("expected instance open");
    };
    assert!(request.delete_on_close);
    assert_eq!(
        request.owner.map(|owner| owner.access_key),
        Some("KEY1".to_string())
    );
}

#[test]
fn retained_readback_keeps() {
    // An uncertain row write that committed and moved to retained before the read back keeps
    // its sealed file: the claim is only released, never aborted.
    let mut operation = uncertain();
    let turn = operation.next(IoResult::Done);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(ref reads))) if reads.len() == 2));
    let moved = NfsStageRecord {
        generation: 6,
        checkpoint: "c-6".to_string(),
        disposition: aruna_core::structs::storage::vfs::StageDisposition::Retained {
            reason: DetachReason::LostLife,
        },
        ..dirty_stage()
    };
    let moved = Value::from(moved.to_bytes().unwrap());
    let turn = operation.next(IoResult::Values(vec![None, Some(moved)]));
    let release_draft = VfsEffect::ReleaseDraft {
        scope: scope(),
        instance_id: 1,
        stage_id: id(12),
        generation: 6,
    };
    assert_eq!(asked(&turn), release_draft);
    let turn = operation.next(vfs(VfsEvent::Done));
    assert_eq!(turn, Err(VfsError::Storage("lost reply".to_string())));
    assert_eq!(operation.abort(), vec![release()]);
}

#[test]
fn stale_draft_reconciles() {
    // A claim an earlier request left behind is settled against the synced live and retained
    // rows before a new generation starts: promoted when the live row names it, else aborted.
    let drafted = InstanceSummary {
        stage_id: Some(id(12)),
        generation: 5,
        draft: Some((id(12), 6)),
        ..instance()
    };
    let mut live = committing();
    let turn = live.next(vfs(VfsEvent::Instance(Some(drafted.clone()))));
    assert_eq!(turn, Ok(Next::Call(IoCall::Sync)));
    let turn = live.next(IoResult::Done);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(ref reads))) if reads.len() == 2));
    let row = |generation| {
        let record = NfsStageRecord {
            generation,
            ..dirty_stage()
        };
        Some(Value::from(record.to_bytes().unwrap()))
    };
    let turn = live.next(IoResult::Values(vec![row(6), None]));
    let promote = VfsEffect::PromoteCheckpoint {
        scope: scope(),
        instance_id: 1,
        stage_id: id(12),
        generation: 6,
        old_generation: Some(5),
    };
    assert_eq!(asked(&turn), promote);
    let turn = live.next(vfs(VfsEvent::Done));
    assert!(matches!(
        asked(&turn),
        VfsEffect::LookupHandle { handle_id: 4, .. }
    ));
    // The new commit goes on from the settled instance.
    let settled = InstanceSummary {
        generation: 6,
        draft: None,
        ..drafted.clone()
    };
    let turn = live.next(vfs(VfsEvent::Instance(Some(settled))));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));

    let mut absent = committing();
    absent
        .next(vfs(VfsEvent::Instance(Some(drafted.clone()))))
        .unwrap();
    absent.next(IoResult::Done).unwrap();
    let turn = absent.next(IoResult::Values(vec![row(5), None]));
    let abort = VfsEffect::AbortCheckpoint {
        scope: scope(),
        instance_id: 1,
        stage_id: id(12),
        generation: 6,
    };
    assert_eq!(asked(&turn), abort);
    absent.next(vfs(VfsEvent::Done)).unwrap();
    // A settled claim that shows again is a conflict, and the abort touches nothing more.
    let turn = absent.next(vfs(VfsEvent::Instance(Some(drafted))));
    assert_eq!(turn, Err(VfsError::Conflict));
    assert_eq!(absent.abort(), vec![release()]);
}

#[test]
fn reconcile_sync_fails() {
    // A failed sync before the reconcile read fails closed and settles nothing.
    let drafted = InstanceSummary {
        stage_id: Some(id(12)),
        generation: 5,
        draft: Some((id(12), 6)),
        ..instance()
    };
    let mut operation = committing();
    let turn = operation.next(vfs(VfsEvent::Instance(Some(drafted))));
    assert_eq!(turn, Ok(Next::Call(IoCall::Sync)));
    assert!(operation.next(IoResult::Woke).is_err());
    assert_eq!(operation.abort(), vec![release()]);
}

#[test]
fn handed_off_readback() {
    // A live row a writer handoff rewrote still names this generation, so it is promoted and
    // the sealed file stays.
    let mut operation = uncertain();
    operation.next(IoResult::Done).unwrap();
    let handed = NfsStageRecord {
        generation: 6,
        checkpoint: "c-6".to_string(),
        owner: aruna_core::structs::storage::vfs::StageOwner {
            access_key: "KEY2".to_string(),
            ..dirty_stage().owner
        },
        updated_at_ms: 99,
        ..dirty_stage()
    };
    let row = Value::from(handed.to_bytes().unwrap());
    let turn = operation.next(IoResult::Values(vec![Some(row), None]));
    assert!(matches!(
        asked(&turn),
        VfsEffect::PromoteCheckpoint { generation: 6, .. }
    ));
    // The abort only releases the guard: no checkpoint is dropped.
    assert_eq!(operation.abort(), vec![release()]);
}

#[test]
fn detach_missing_none() {
    // Detaching a handle no instance holds answers no summary instead of an error.
    let mut operation = DetachInstanceOperation::new(scope(), 4, None, DetachReason::Unlinked);
    let turn = operation.first();
    assert!(matches!(
        asked(&turn),
        VfsEffect::DetachInstance { handle_id: 4, .. }
    ));
    let missing = vfs(VfsEvent::Failed(VfsFailure::NotFound));
    assert_eq!(operation.next(missing), Ok(Next::Done(None)));
}

#[test]
fn append_offset_guarded() {
    // An append-only write at or past the guarded EOF checks the full end length and writes at
    // that offset; an offset below the guarded EOF is refused and releases the file guard.
    let mut past = VfsWriteOperation::new(WriteInput {
        context: context(),
        key: "p/a".to_string(),
        instance_id: 1,
        owner_id: 1,
        change: StageChange::Append {
            offset: 10,
            data: b"abc".to_vec(),
        },
        stable: WriteStable::Unstable,
        anonymous: false,
        checkpoint: None,
    });
    assert!(matches!(
        asked(&past.first()),
        VfsEffect::AcquireGuards { .. }
    ));
    past.next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }))
        .unwrap();
    let turn = past.next(vfs(VfsEvent::Instance(Some(instance()))));
    let mut expected = VfsRequest::new(VfsAccess::Put, "bucket", Some("p/a"));
    expected.length = Some(13);
    assert_eq!(turn, Ok(Next::Call(authorize_call(&context(), expected))));
    let turn = past.next(granted());
    assert!(matches!(
        asked(&turn),
        VfsEffect::WriteStage {
            offset: 10,
            append: false,
            ..
        }
    ));

    let mut below = VfsWriteOperation::new(WriteInput {
        context: context(),
        key: "p/a".to_string(),
        instance_id: 1,
        owner_id: 1,
        change: StageChange::Append {
            offset: 4,
            data: b"abc".to_vec(),
        },
        stable: WriteStable::Unstable,
        anonymous: false,
        checkpoint: None,
    });
    below.first().unwrap();
    below
        .next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }))
        .unwrap();
    assert_eq!(
        below.next(vfs(VfsEvent::Instance(Some(instance())))),
        Err(VfsError::Denied)
    );
    assert_eq!(below.abort(), vec![release()]);
}

#[test]
fn dir_open_admitted() {
    // Read-only directory opens admit via List on `d/` and check the marker or a child;
    // directory delete-pending admits Delete on `d/`.
    let open_dir = || {
        let mut op = VfsOpenOperation::new(OpenInput {
            context: context(),
            key: "d".to_string(),
            kind: HandleKind::Directory,
            create: false,
            exclusive: false,
            write: false,
            share: ShareMode::default(),
            delete_on_close: false,
            open_id: id(20),
            stable: false,
            mode: 0,
            mount_id: Ulid::nil(),
            stage_scope: StageScope::User,
        });
        let mut list = VfsRequest::new(VfsAccess::List, "bucket", None);
        list.prefix = Some("d/".to_string());
        assert_eq!(op.first(), Ok(Next::Call(authorize_call(&context(), list))));
        op.next(granted()).unwrap();
        op.next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }))
            .unwrap();
        op.next(IoResult::Values(vec![None, None, Some(head(2, Some(4)))]))
            .unwrap();
        let rows = vec![(
            super::super::head_key("bucket", "d/a").unwrap(),
            head(6, Some(7)),
        )];
        op.next(IoResult::Page { rows, next: None }).unwrap();
        let staged = VfsEvent::StagedList {
            entries: Vec::new(),
            sequence: 1,
            truncated: false,
        };
        let turn = op.next(vfs(staged));
        let marker = VfsRequest::new(VfsAccess::Head, "bucket", Some("d/"));
        assert_eq!(turn, Ok(Next::Call(authorize_call(&context(), marker))));
        op
    };
    let expected = HandleIdentity::Directory(DirectoryWitness::Marker { life_id: id(4) });
    let mut allowed = open_dir();
    let turn = allowed.next(granted());
    let VfsEffect::OpenInstance(request) = asked(&turn) else {
        panic!("expected directory open");
    };
    assert_eq!(request.identity, expected);

    // Opposite case: a denied marker with only denied children stays hidden.
    let mut hidden = open_dir();
    assert!(matches!(
        hidden.next(denied()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(hidden.next(denied()), Err(VfsError::NotFound));

    // Directory disposition admits Delete on the marker key `d/`.
    let mut dispose = VfsDispositionOperation::new(DispositionInput {
        context: context(),
        key: "d".to_string(),
        kind: HandleKind::Directory,
        instance_id: 1,
        open_id: id(20),
        pending: true,
        owner: None,
    });
    let delete = VfsRequest::new(VfsAccess::Delete, "bucket", Some("d/"));
    assert_eq!(
        dispose.first(),
        Ok(Next::Call(authorize_call(&context(), delete)))
    );
}

#[test]
fn nfs_read_owner() {
    // A read-only NFS file open on a writable mount keeps its stage owner for an in-place
    // upgrade; read-only mounts and SMB read opens leave no owner.
    let open = |ctx, mount_id| {
        let mut operation = VfsOpenOperation::new(OpenInput {
            context: ctx,
            key: "p/only".to_string(),
            kind: HandleKind::File,
            create: false,
            exclusive: false,
            write: false,
            share: ShareMode::default(),
            delete_on_close: false,
            open_id: id(22),
            stable: false,
            mode: 0,
            mount_id,
            stage_scope: StageScope::User,
        });
        operation.first().unwrap();
        operation.next(granted()).unwrap();
        operation
            .next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }))
            .unwrap();
        operation
            .next(IoResult::Values(vec![Some(head(2, Some(4))), None, None]))
            .unwrap();
        operation
            .next(IoResult::Page {
                rows: Vec::new(),
                next: None,
            })
            .unwrap();
        operation
            .next(vfs(VfsEvent::StagedList {
                entries: Vec::new(),
                sequence: 1,
                truncated: false,
            }))
            .unwrap();
        let existing = InstanceSummary {
            key: "p/only".to_string(),
            ..instance()
        };
        let turn = operation.next(vfs(VfsEvent::Instance(Some(existing))));
        let VfsEffect::OpenInstance(request) = asked(&turn) else {
            panic!("expected instance open");
        };
        request.owner
    };

    let owner = open(context(), id(13)).expect("writable NFS read open keeps its owner");
    assert_eq!(
        (owner.access_key.as_str(), owner.mount_id),
        ("KEY1", id(13))
    );

    let mut read_only = context();
    read_only.read_only = true;
    assert_eq!(open(read_only, id(13)), None);

    let mut smb = context();
    smb.protocol = aruna_core::vfs_effects::VfsProtocol::Smb;
    assert_eq!(open(smb, Ulid::nil()), None);
}

#[test]
fn long_key_refused() {
    // Creating a file whose full key exceeds the storage limit fails before watch installation.
    let prefix = format!(
        "{}/{}/{}/{}",
        "a".repeat(250),
        "b".repeat(250),
        "c".repeat(250),
        "d".repeat(250)
    );
    let create = |key: String| {
        let mut op = VfsOpenOperation::new(OpenInput {
            context: context(),
            key,
            kind: HandleKind::File,
            create: true,
            exclusive: false,
            write: true,
            share: ShareMode::default(),
            delete_on_close: false,
            open_id: id(23),
            stable: false,
            mode: 0,
            mount_id: id(13),
            stage_scope: StageScope::User,
        });
        op.first().unwrap();
        op.next(granted()).unwrap();
        op.next(vfs(VfsEvent::PermitAcquired { permit_id: id(9) }))
            .unwrap();
        op.next(IoResult::Values(vec![None, None, None])).unwrap();
        op.next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        })
        .unwrap();
        let turn = op.next(vfs(VfsEvent::StagedList {
            entries: Vec::new(),
            sequence: 1,
            truncated: false,
        }));
        (turn, op.abort().len())
    };
    let too_long = format!("{prefix}/{}", "e".repeat(21));
    assert_eq!(too_long.len(), 1025);
    let (turn, released) = create(too_long);
    assert_eq!(turn, Err(VfsError::NameTooLong));
    assert_eq!(released, 1);

    let at_limit = format!("{prefix}/{}", "e".repeat(20));
    assert_eq!(at_limit.len(), 1024);
    let (turn, _) = create(at_limit);
    assert!(matches!(turn, Ok(Next::Call(_))));
}

#[test]
fn read_follows_save() {
    // When a save clears the stage and advances the base version, a concurrent reader
    // re-authorizes and reads the saved version instead of old bytes from its stale base.
    let mut operation = VfsReadOperation::new(ReadInput {
        context: context(),
        key: "p/a".to_string(),
        instance_id: Some(1),
        version_id: Some(id(2)),
        offset: 0,
        length: 3,
        lock_check: ReadLockCheck::Owner(5),
    });
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    let read = VfsEvent::StageRead {
        key: "p/a".to_string(),
        slices: vec![StageSlice::Base {
            offset: 0,
            length: 3,
        }],
        logical_size: 3,
        base_limit: 3,
        base_version: Some(id(9)),
    };
    let turn = operation.next(vfs(read));
    let mut expected = VfsRequest::new(VfsAccess::Get, "bucket", Some("p/a"));
    expected.version_id = Some(id(9));
    expected.range = Some((0, 2));
    assert_eq!(turn, Ok(Next::Call(authorize_call(&context(), expected))));
    let turn = operation.next(granted());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let turn = operation.next(served_version(id(9)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
    let bytes = BlobEvent::StreamCollected {
        bytes: Ok(b"new".to_vec()),
    };
    let collected = IoResult::Event(Box::new(aruna_core::events::Event::blob(bytes)));
    let Ok(Next::Done(output)) = operation.next(collected) else {
        panic!("expected the read");
    };
    assert_eq!(output.data, b"new");
    assert_eq!(output.version_id, Some(id(9)));

    // Opposite case: when all bytes come from staged slices, no re-authorization runs.
    let mut staged = VfsReadOperation::new(ReadInput {
        context: context(),
        key: "p/a".to_string(),
        instance_id: Some(1),
        version_id: Some(id(2)),
        offset: 0,
        length: 3,
        lock_check: ReadLockCheck::Owner(5),
    });
    staged.first().unwrap();
    staged.next(granted()).unwrap();
    let written = VfsEvent::StageRead {
        key: "p/a".to_string(),
        slices: vec![StageSlice::Written {
            offset: 0,
            data: b"cur".to_vec(),
        }],
        logical_size: 3,
        base_limit: 3,
        base_version: Some(id(9)),
    };
    let Ok(Next::Done(output)) = staged.next(vfs(written)) else {
        panic!("expected staged bytes without base read");
    };
    assert_eq!(output.data, b"cur");
}

#[test]
fn write_follows_rename() {
    // A write that waited for a rename goes on under the new name with the right for that name;
    // a file that lost its name takes no write.
    let write = |found: InstanceSummary| {
        let mut operation = VfsWriteOperation::new(WriteInput {
            context: context(),
            key: "p/a".to_string(),
            instance_id: 1,
            owner_id: 1,
            change: StageChange::Write {
                offset: 0,
                data: b"later".to_vec(),
                append: false,
            },
            stable: WriteStable::Unstable,
            anonymous: false,
            checkpoint: None,
        });
        operation.first().unwrap();
        operation
            .next(vfs(VfsEvent::GuardAcquired { guard_id: id(10) }))
            .unwrap();
        operation.next(vfs(VfsEvent::Instance(Some(found))))
    };
    let renamed = InstanceSummary {
        key: "p/b".to_string(),
        ..instance()
    };
    let mut expected = VfsRequest::new(VfsAccess::Put, "bucket", Some("p/b"));
    expected.length = Some(5);
    let allowed = authorize_call(&context(), expected);
    assert_eq!(write(renamed), Ok(Next::Call(allowed)));
    let lost = InstanceSummary {
        detached: Some(DetachReason::LostLife),
        ..instance()
    };
    assert_eq!(write(lost), Err(VfsError::StaleHandle));
}

#[test]
fn read_follows_rename() {
    // A file is renamed after a reader looked its name up: the right for the new name is checked,
    // the bytes come from the new name, and the answer names it for a replay.
    let mut operation = VfsReadOperation::new(ReadInput {
        context: context(),
        key: "p/a".to_string(),
        instance_id: Some(1),
        version_id: Some(id(2)),
        offset: 0,
        length: 3,
        lock_check: ReadLockCheck::Owner(5),
    });
    operation.first().unwrap();
    operation.next(granted()).unwrap();
    let read = VfsEvent::StageRead {
        key: "p/b".to_string(),
        slices: vec![StageSlice::Written {
            offset: 0,
            data: b"new".to_vec(),
        }],
        logical_size: 3,
        base_limit: 3,
        base_version: Some(id(9)),
    };
    let turn = operation.next(vfs(read));
    let mut expected = VfsRequest::new(VfsAccess::Get, "bucket", Some("p/b"));
    expected.version_id = Some(id(9));
    expected.range = Some((0, 2));
    assert_eq!(turn, Ok(Next::Call(authorize_call(&context(), expected))));
    let Ok(Next::Done(output)) = operation.next(granted()) else {
        panic!("expected the read");
    };
    assert_eq!(
        (output.key.as_str(), &output.data[..]),
        ("p/b", &b"new"[..])
    );
    assert_eq!(output.version_id, Some(id(9)));
}
