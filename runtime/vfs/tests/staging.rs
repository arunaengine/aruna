//! Sparse stages, checkpoint generations, scratch budgets, cold-start restore and the
//! boot-fenced change counter of the file server adapter.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::vfs::{BucketScope, DetachReason, FileIdentity, HandleIdentity};
use aruna_core::vfs_effects::{
    ByteRange, CloseSummary, DiskStage, InstanceSummary, OpenRequest, ReadLockCheck, RebindRequest,
    RestoreRequest, ShareMode, StageSlice, VfsEffect, VfsEvent, VfsFailure, VfsProtocol,
};
use aruna_vfs::{VfsConfig, VfsHandle};
use std::path::Path;
use ulid::Ulid;

const MIB: u64 = 1 << 20;

fn group() -> Ulid {
    Ulid::from_parts(1, 1)
}

fn scope() -> BucketScope {
    BucketScope::new("bucket", 7)
}

fn handle_at(folder: &Path, node_stage_bytes: u64) -> VfsHandle {
    VfsHandle::open(VfsConfig {
        stage_dir: folder.join("stage"),
        node_stage_bytes,
        group_stage_bytes: node_stage_bytes,
    })
    .unwrap()
}

async fn booted(node_stage_bytes: u64) -> (tempfile::TempDir, VfsHandle) {
    let folder = tempfile::tempdir().unwrap();
    let handle = handle_at(folder.path(), node_stage_bytes);
    configure(&handle, 1).await;
    (folder, handle)
}

async fn configure(handle: &VfsHandle, boot_generation: u64) -> VfsEvent {
    let boot = VfsEffect::ConfigureBoot {
        boot_generation,
        verifier: [0, 0, 0, 0, 0, 0, 0, 9],
    };
    handle.execute(boot).await
}

fn unpublished() -> HandleIdentity {
    HandleIdentity::File(FileIdentity::Unpublished {
        token: Ulid::from_parts(4, 4),
        predecessor: None,
    })
}

fn committed() -> HandleIdentity {
    HandleIdentity::File(FileIdentity::Committed {
        life_id: Ulid::from_parts(2, 2),
    })
}

async fn opened(handle: &VfsHandle, key: &str, identity: HandleIdentity, base_size: u64) -> u64 {
    open_request(handle, key, identity, base_size).await.0
}

/// Opens `key` for reading and writing and returns the instance and the open id.
async fn open_request(
    handle: &VfsHandle,
    key: &str,
    identity: HandleIdentity,
    base_size: u64,
) -> (u64, Ulid) {
    let request = request(key, identity, base_size);
    let open_id = request.open_id;
    match handle.execute(VfsEffect::OpenInstance(request)).await {
        VfsEvent::Opened { instance_id, .. } => (instance_id, open_id),
        other => panic!("unexpected answer {other:?}"),
    }
}

/// A read and write open request for `key` with a fresh open id.
fn request(key: &str, identity: HandleIdentity, base_size: u64) -> OpenRequest {
    OpenRequest {
        scope: scope(),
        key: key.to_string(),
        kind: identity.kind(),
        handle_id: Some(11),
        identity,
        open_id: Ulid::generate(),
        protocol: VfsProtocol::Nfs,
        share: ShareMode {
            read_access: true,
            write_access: true,
            share_read: true,
            share_write: true,
            share_delete: true,
            ..ShareMode::default()
        },
        delete_on_close: false,
        owner: None,
        base_size,
        group_id: group(),
        base_version: None,
    }
}

async fn by_id(handle: &VfsHandle, instance_id: u64) -> Option<InstanceSummary> {
    let lookup = VfsEffect::LookupById {
        scope: scope(),
        instance_id,
    };
    match handle.execute(lookup).await {
        VfsEvent::Instance(summary) => summary,
        other => panic!("unexpected answer {other:?}"),
    }
}

async fn close(handle: &VfsHandle, open_id: Ulid) {
    let close = VfsEffect::CloseOpen {
        scope: scope(),
        open_id,
        detach_unstable: false,
    };
    let answer = handle.execute(close).await;
    assert!(matches!(answer, VfsEvent::Closed(_)), "{answer:?}");
}

/// Closes an open whose binding was revoked, so an unstable last write leaves its name.
async fn revoked_close(handle: &VfsHandle, open_id: Ulid) -> CloseSummary {
    let close = VfsEffect::CloseOpen {
        scope: scope(),
        open_id,
        detach_unstable: true,
    };
    match handle.execute(close).await {
        VfsEvent::Closed(summary) => summary,
        other => panic!("unexpected answer {other:?}"),
    }
}

async fn write(handle: &VfsHandle, instance_id: u64, offset: u64, data: &[u8]) -> VfsEvent {
    let effect = VfsEffect::WriteStage {
        scope: scope(),
        instance_id,
        owner_id: 1,
        offset,
        data: data.to_vec(),
        append: false,
        group_id: group(),
    };
    handle.execute(effect).await
}

async fn append(handle: &VfsHandle, instance_id: u64, data: &[u8]) -> VfsEvent {
    let effect = VfsEffect::WriteStage {
        scope: scope(),
        instance_id,
        owner_id: 1,
        offset: 0,
        data: data.to_vec(),
        append: true,
        group_id: group(),
    };
    handle.execute(effect).await
}

async fn truncate(handle: &VfsHandle, instance_id: u64, new_size: u64) -> VfsEvent {
    let effect = VfsEffect::TruncateStage {
        scope: scope(),
        instance_id,
        owner_id: 1,
        new_size,
        group_id: group(),
    };
    handle.execute(effect).await
}

async fn read(handle: &VfsHandle, instance_id: u64, offset: u64, length: u32) -> Vec<StageSlice> {
    let effect = VfsEffect::ReadStage {
        scope: scope(),
        instance_id,
        offset,
        length,
        lock_check: ReadLockCheck::Bypass,
    };
    match handle.execute(effect).await {
        VfsEvent::StageRead { slices, .. } => slices,
        other => panic!("unexpected answer {other:?}"),
    }
}

async fn begin(handle: &VfsHandle, instance_id: u64, stage_id: Ulid, generation: u64) -> VfsEvent {
    let effect = VfsEffect::BeginCheckpoint {
        scope: scope(),
        instance_id,
        stage_id,
        generation,
        group_id: group(),
    };
    handle.execute(effect).await
}

/// Begins, seals and promotes one generation of a stage with no base bytes.
async fn checkpoint(handle: &VfsHandle, instance_id: u64, stage_id: Ulid, generation: u64) {
    let plan = begin(handle, instance_id, stage_id, generation).await;
    assert!(
        matches!(plan, VfsEvent::CheckpointPlan { ref missing_base, .. } if missing_base.is_empty())
    );
    let seal = VfsEffect::SealCheckpoint {
        scope: scope(),
        instance_id,
        stage_id,
        generation,
    };
    let sealed = handle.execute(seal).await;
    assert!(matches!(sealed, VfsEvent::CheckpointWritten { .. }));
    let promote = VfsEffect::PromoteCheckpoint {
        scope: scope(),
        instance_id,
        stage_id,
        generation,
        old_generation: generation.checked_sub(1).filter(|old| *old > 0),
    };
    assert_eq!(handle.execute(promote).await, VfsEvent::Done);
}

async fn read_sealed(handle: &VfsHandle, stage_id: Ulid, generation: u64) -> VfsEvent {
    let effect = VfsEffect::ReadCheckpoint {
        stage_id,
        generation,
        offset: 0,
        length: 64,
    };
    handle.execute(effect).await
}

fn written(offset: u64, data: &[u8]) -> StageSlice {
    StageSlice::Written {
        offset,
        data: data.to_vec(),
    }
}

#[tokio::test]
async fn shrink_extend_zeros() {
    let (_folder, handle) = booted(MIB).await;
    let instance_id = opened(&handle, "a.txt", committed(), 100).await;
    let answer = write(&handle, instance_id, 10, b"abc").await;
    assert!(matches!(
        answer,
        VfsEvent::StageWritten {
            offset: 10,
            written: 3,
            new_size: 100,
            ..
        }
    ));
    truncate(&handle, instance_id, 5).await;
    truncate(&handle, instance_id, 50).await;
    let slices = read(&handle, instance_id, 0, 64).await;
    assert_eq!(
        slices,
        vec![
            StageSlice::Base {
                offset: 0,
                length: 5
            },
            StageSlice::Zero {
                offset: 5,
                length: 45
            },
        ]
    );
    write(&handle, instance_id, 48, b"xy").await;
    let slices = read(&handle, instance_id, 40, 64).await;
    assert_eq!(
        slices,
        vec![
            StageSlice::Zero {
                offset: 40,
                length: 8
            },
            written(48, b"xy"),
        ]
    );
}

#[tokio::test]
async fn append_and_overflow() {
    let (_folder, handle) = booted(MIB).await;
    let instance_id = opened(&handle, "b.txt", unpublished(), 0).await;
    let first = append(&handle, instance_id, b"one").await;
    assert!(matches!(
        first,
        VfsEvent::StageWritten {
            offset: 0,
            new_size: 3,
            ..
        }
    ));
    let second = append(&handle, instance_id, b"two").await;
    assert!(matches!(
        second,
        VfsEvent::StageWritten {
            offset: 3,
            new_size: 6,
            ..
        }
    ));
    assert_eq!(
        read(&handle, instance_id, 0, 64).await,
        vec![written(0, b"onetwo")]
    );
    let wrapped = write(&handle, instance_id, u64::MAX - 1, b"abc").await;
    assert_eq!(wrapped, VfsEvent::Failed(VfsFailure::Overflow));
    let beyond = write(&handle, instance_id, i64::MAX as u64, b"a").await;
    assert_eq!(beyond, VfsEvent::Failed(VfsFailure::Overflow));
    let huge = truncate(&handle, instance_id, u64::MAX).await;
    assert_eq!(huge, VfsEvent::Failed(VfsFailure::Overflow));
}

#[tokio::test]
async fn checkpoint_plan_ranges() {
    let (_folder, handle) = booted(64 * MIB).await;
    let instance_id = opened(&handle, "big.bin", committed(), 20 * MIB).await;
    let data: Vec<u8> = std::iter::repeat_n(7, MIB as usize).collect();
    write(&handle, instance_id, 8 * MIB, &data).await;
    let plan = begin(&handle, instance_id, Ulid::generate(), 1).await;
    assert_eq!(
        plan,
        VfsEvent::CheckpointPlan {
            missing_base: vec![
                ByteRange {
                    offset: 0,
                    length: 8 * MIB
                },
                ByteRange {
                    offset: 9 * MIB,
                    length: 11 * MIB
                },
            ],
            logical_size: 20 * MIB,
        }
    );
}

#[tokio::test]
async fn overwrite_keeps_checkpoint() {
    let (_folder, handle) = booted(MIB).await;
    let stage_id = Ulid::generate();
    let instance_id = opened(&handle, "c.txt", unpublished(), 0).await;
    write(&handle, instance_id, 0, b"hello").await;
    checkpoint(&handle, instance_id, stage_id, 1).await;
    assert_eq!(
        read(&handle, instance_id, 0, 16).await,
        vec![written(0, b"hello")]
    );
    write(&handle, instance_id, 0, b"J").await;
    let first = read_sealed(&handle, stage_id, 1).await;
    assert_eq!(
        first,
        VfsEvent::CheckpointData {
            data: b"hello".to_vec(),
            eof: true
        }
    );
    let slices = read(&handle, instance_id, 0, 16).await;
    assert_eq!(slices, vec![written(0, b"J"), written(1, b"ello")]);
    checkpoint(&handle, instance_id, stage_id, 2).await;
    let gone = read_sealed(&handle, stage_id, 1).await;
    assert_eq!(gone, VfsEvent::Failed(VfsFailure::NotFound));
    let second = read_sealed(&handle, stage_id, 2).await;
    assert_eq!(
        second,
        VfsEvent::CheckpointData {
            data: b"Jello".to_vec(),
            eof: true
        }
    );
    truncate(&handle, instance_id, 2).await;
    truncate(&handle, instance_id, 4).await;
    let slices = read(&handle, instance_id, 0, 16).await;
    assert_eq!(
        slices,
        vec![
            written(0, b"Je"),
            StageSlice::Zero {
                offset: 2,
                length: 2
            }
        ]
    );
}

#[tokio::test]
async fn nospace_keeps_generation() {
    let (_folder, handle) = booted(16).await;
    let stage_id = Ulid::generate();
    let instance_id = opened(&handle, "d.txt", unpublished(), 0).await;
    write(&handle, instance_id, 0, b"abcdef").await;
    checkpoint(&handle, instance_id, stage_id, 1).await;
    let filled = write(&handle, instance_id, 6, b"0123456789").await;
    assert!(matches!(
        filled,
        VfsEvent::StageWritten { new_size: 16, .. }
    ));
    let refused = begin(&handle, instance_id, stage_id, 2).await;
    assert_eq!(refused, VfsEvent::Failed(VfsFailure::NoSpace));
    let refused = write(&handle, instance_id, 16, b"z").await;
    assert_eq!(refused, VfsEvent::Failed(VfsFailure::NoSpace));
    let kept = read_sealed(&handle, stage_id, 1).await;
    assert_eq!(
        kept,
        VfsEvent::CheckpointData {
            data: b"abcdef".to_vec(),
            eof: true
        }
    );
    let slices = read(&handle, instance_id, 0, 32).await;
    assert_eq!(
        slices,
        vec![written(0, b"abcdef"), written(6, b"0123456789")]
    );
}

#[tokio::test]
async fn restore_after_restart() {
    let folder = tempfile::tempdir().unwrap();
    let stage_id = Ulid::generate();
    {
        let handle = handle_at(folder.path(), MIB);
        configure(&handle, 1).await;
        let instance_id = opened(&handle, "e.txt", unpublished(), 0).await;
        write(&handle, instance_id, 0, b"hello").await;
        checkpoint(&handle, instance_id, stage_id, 1).await;
        write(&handle, instance_id, 5, b" lost").await;
    }
    let handle = handle_at(folder.path(), MIB);
    configure(&handle, 2).await;
    let inventory = handle.execute(VfsEffect::ScanStages).await;
    assert_eq!(
        inventory,
        VfsEvent::StageInventory {
            files: vec![DiskStage {
                stage_id,
                generation: 1,
                bytes: 5,
                corrupt: false
            }]
        }
    );
    let fence = handle
        .execute(VfsEffect::FenceVault { scope: scope() })
        .await;
    assert!(matches!(
        fence,
        VfsEvent::Failed(VfsFailure::VaultFenced(_))
    ));
    let check = |expected_size| VfsEffect::CheckStage {
        stage_id,
        generation: 1,
        expected_size,
    };
    let valid = handle.execute(check(5)).await;
    assert_eq!(
        valid,
        VfsEvent::StageChecked {
            valid: true,
            size: 5
        }
    );
    let invalid = handle.execute(check(6)).await;
    assert_eq!(
        invalid,
        VfsEvent::StageChecked {
            valid: false,
            size: 5
        }
    );
    let restore = VfsEffect::RestoreStage(RestoreRequest {
        scope: scope(),
        handle_id: 11,
        key: "e.txt".to_string(),
        stage_id,
        generation: 1,
        logical_size: 5,
        group_id: group(),
        identity: unpublished(),
        detached: None,
        owner: None,
        base_version: None,
    });
    let VfsEvent::Opened { instance_id, .. } = handle.execute(restore).await else {
        panic!("the stage was not restored");
    };
    assert_eq!(
        read(&handle, instance_id, 0, 16).await,
        vec![written(0, b"hello")]
    );
}

#[tokio::test]
async fn checkpoint_claims_exclusive() {
    let (_folder, handle) = booted(MIB).await;
    let stage_id = Ulid::generate();
    let first = opened(&handle, "f.txt", unpublished(), 0).await;
    let second = opened(&handle, "g.txt", unpublished(), 0).await;
    write(&handle, first, 0, b"first").await;
    write(&handle, second, 0, b"second").await;
    let plan = begin(&handle, first, stage_id, 1).await;
    assert!(matches!(plan, VfsEvent::CheckpointPlan { .. }));
    let collision = begin(&handle, second, stage_id, 1).await;
    assert_eq!(collision, VfsEvent::Failed(VfsFailure::Conflict));
    let overlapping = begin(&handle, first, stage_id, 2).await;
    assert_eq!(overlapping, VfsEvent::Failed(VfsFailure::Conflict));
    let abort = |instance_id, generation| VfsEffect::AbortCheckpoint {
        scope: scope(),
        instance_id,
        stage_id,
        generation,
    };
    let foreign = handle.execute(abort(second, 1)).await;
    assert_eq!(foreign, VfsEvent::Failed(VfsFailure::NotFound));
    assert_eq!(handle.execute(abort(first, 1)).await, VfsEvent::Done);
    checkpoint(&handle, first, stage_id, 1).await;
    let promoted = handle.execute(abort(first, 1)).await;
    assert_eq!(promoted, VfsEvent::Failed(VfsFailure::NotFound));
    let kept = read_sealed(&handle, stage_id, 1).await;
    assert_eq!(
        kept,
        VfsEvent::CheckpointData {
            data: b"first".to_vec(),
            eof: true
        }
    );
    let remove = VfsEffect::RemoveCheckpoint {
        stage_id,
        generation: 1,
    };
    let in_use = handle.execute(remove).await;
    assert_eq!(in_use, VfsEvent::Failed(VfsFailure::Conflict));
}

#[tokio::test]
async fn rebind_keeps_edits() {
    let (_folder, handle) = booted(MIB).await;
    let instance_id = opened(&handle, "h.txt", committed(), 0).await;
    write(&handle, instance_id, 0, b"abc").await;
    let lookup = VfsEffect::LookupInstance {
        scope: scope(),
        key: "h.txt".to_string(),
    };
    let VfsEvent::Instance(Some(captured)) = handle.execute(lookup).await else {
        panic!("the instance is missing");
    };
    write(&handle, instance_id, 3, b"d").await;
    let version = Ulid::generate();
    let rebind = |expected_edit| {
        VfsEffect::RebindInstance(RebindRequest {
            scope: scope(),
            instance_id,
            key: "h.txt".to_string(),
            handle_id: Some(11),
            identity: committed(),
            base_size: Some(3),
            clear_dirty: true,
            stage_id: None,
            generation: None,
            base_version: Some(version),
            expected_edit: Some(expected_edit),
        })
    };
    let answer = handle.execute(rebind(captured.edit_generation)).await;
    let VfsEvent::Instance(Some(stale)) = answer else {
        panic!("unexpected answer {answer:?}");
    };
    assert!(stale.dirty, "a newer edit must keep the overlay");
    assert_eq!(stale.base_version, Some(version));
    assert_eq!(stale.edit_generation, captured.edit_generation + 1);
    let slices = read(&handle, instance_id, 0, 8).await;
    assert_eq!(slices, vec![written(0, b"abcd")]);
    let answer = handle.execute(rebind(stale.edit_generation)).await;
    let VfsEvent::Instance(Some(current)) = answer else {
        panic!("unexpected answer {answer:?}");
    };
    assert!(!current.dirty);
    assert_eq!(current.edit_generation, stale.edit_generation);
    let base = StageSlice::Base {
        offset: 0,
        length: 3,
    };
    let effect = VfsEffect::ReadStage {
        scope: scope(),
        instance_id,
        offset: 0,
        length: 8,
        lock_check: ReadLockCheck::Bypass,
    };
    assert_eq!(
        handle.execute(effect).await,
        VfsEvent::StageRead {
            key: "h.txt".to_string(),
            slices: vec![base],
            logical_size: 3,
            base_limit: 3,
            base_version: Some(version),
        }
    );
}

// A saved file that nobody has open leaves neither its state nor its working file behind, also
// when it was cut to zero bytes before the save.
#[tokio::test]
async fn saved_file_reclaimed() {
    for size in [0, 3] {
        let (folder, handle) = booted(MIB).await;
        let (instance_id, open_id) = open_request(&handle, "s.txt", unpublished(), 0).await;
        write(&handle, instance_id, 0, b"abc").await;
        truncate(&handle, instance_id, size).await;
        close(&handle, open_id).await;
        let volatile = (folder.path().join("stage")).join(format!("vol-{instance_id}.tmp"));
        assert!(volatile.exists(), "the write has no file");
        let rebind = VfsEffect::RebindInstance(RebindRequest {
            scope: scope(),
            instance_id,
            key: "s.txt".to_string(),
            handle_id: None,
            identity: committed(),
            base_size: Some(size),
            clear_dirty: true,
            stage_id: None,
            generation: None,
            base_version: Some(Ulid::generate()),
            expected_edit: None,
        });
        let saved = handle.execute(rebind).await;
        assert!(matches!(saved, VfsEvent::Instance(Some(_))), "{saved:?}");
        assert_eq!(by_id(&handle, instance_id).await, None, "size {size}");
        assert!(!volatile.exists(), "size {size}: the working file was kept");
    }
}

#[tokio::test]
async fn sealed_edit_stays() {
    let (_folder, handle) = booted(MIB).await;
    let stage_id = Ulid::generate();
    let instance_id = opened(&handle, "e.txt", unpublished(), 0).await;
    write(&handle, instance_id, 0, b"abc").await;
    let before = by_id(&handle, instance_id).await.unwrap();
    assert_eq!(before.sealed_edit, None);
    checkpoint(&handle, instance_id, stage_id, 1).await;
    let sealed = by_id(&handle, instance_id).await.unwrap();
    assert_eq!(sealed.sealed_edit, Some(sealed.edit_generation));
    write(&handle, instance_id, 3, b"d").await;
    let later = by_id(&handle, instance_id).await.unwrap();
    assert_eq!(later.edit_generation, sealed.edit_generation + 1);
    assert_eq!(later.sealed_edit, sealed.sealed_edit);
}

/// Opens a staged file, checkpoints it once and returns the instance and its open id.
async fn retained_stage(handle: &VfsHandle, stage_id: Ulid) -> (u64, Ulid) {
    let (instance_id, open_id) = open_request(handle, "k.txt", unpublished(), 0).await;
    write(handle, instance_id, 0, b"hello").await;
    checkpoint(handle, instance_id, stage_id, 1).await;
    (instance_id, open_id)
}

fn retain(instance_id: u64, stage_id: Ulid) -> VfsEffect {
    VfsEffect::RetainInstance {
        scope: scope(),
        instance_id,
        stage_id,
        generation: 1,
        reason: DetachReason::Unlinked,
    }
}

fn lookup_key() -> VfsEffect {
    VfsEffect::LookupInstance {
        scope: scope(),
        key: "k.txt".to_string(),
    }
}

#[tokio::test]
async fn retain_reclaims_idle() {
    let (_folder, handle) = booted(MIB).await;
    let stage_id = Ulid::generate();
    let (instance_id, open_id) = retained_stage(&handle, stage_id).await;
    close(&handle, open_id).await;
    let remove = VfsEffect::RemoveCheckpoint {
        stage_id,
        generation: 1,
    };
    let held = handle.execute(remove.clone()).await;
    assert_eq!(held, VfsEvent::Failed(VfsFailure::Conflict));
    let other = Ulid::generate();
    assert_eq!(
        handle.execute(retain(instance_id, other)).await,
        VfsEvent::Done
    );
    assert!(
        by_id(&handle, instance_id).await.is_some(),
        "a stale retain detached it"
    );
    assert_eq!(
        handle.execute(retain(instance_id, stage_id)).await,
        VfsEvent::Done
    );
    assert_eq!(handle.execute(lookup_key()).await, VfsEvent::Instance(None));
    assert_eq!(by_id(&handle, instance_id).await, None);
    assert_eq!(handle.execute(remove).await, VfsEvent::Done);
}

#[tokio::test]
async fn retain_waits_reader() {
    let (_folder, handle) = booted(MIB).await;
    let stage_id = Ulid::generate();
    let (instance_id, writer) = retained_stage(&handle, stage_id).await;
    let (joined, holder) = open_request(&handle, "k.txt", unpublished(), 0).await;
    assert_eq!(joined, instance_id);
    close(&handle, writer).await;
    assert_eq!(
        handle.execute(retain(instance_id, stage_id)).await,
        VfsEvent::Done
    );
    assert_eq!(handle.execute(lookup_key()).await, VfsEvent::Instance(None));
    let summary = by_id(&handle, instance_id).await.unwrap();
    assert_eq!(summary.detached, Some(DetachReason::Unlinked));
    assert_eq!(
        read(&handle, instance_id, 0, 16).await,
        vec![written(0, b"hello")]
    );
    let remove = VfsEffect::RemoveCheckpoint {
        stage_id,
        generation: 1,
    };
    let held = handle.execute(remove.clone()).await;
    assert_eq!(held, VfsEvent::Failed(VfsFailure::Conflict));
    close(&handle, holder).await;
    assert_eq!(by_id(&handle, instance_id).await, None);
    assert_eq!(handle.execute(remove).await, VfsEvent::Done);
}

#[tokio::test]
async fn clear_disposition_staged() {
    let (folder, handle) = booted(MIB).await;
    let stage_id = Ulid::generate();
    let (instance_id, open_id) = retained_stage(&handle, stage_id).await;
    write(&handle, instance_id, 5, b"!").await;
    let pending = VfsEffect::SetDisposition {
        scope: scope(),
        instance_id,
        open_id,
        pending: true,
        owner: None,
    };
    let marked = handle.execute(pending).await;
    assert!(matches!(marked, VfsEvent::Instance(Some(_))), "{marked:?}");
    close(&handle, open_id).await;
    let clear = VfsEffect::ClearDisposition {
        scope: scope(),
        instance_id,
    };
    let refused = handle.execute(clear).await;
    assert_eq!(refused, VfsEvent::Failed(VfsFailure::Conflict));
    let retry = VfsEffect::OpenInstance(request("k.txt", unpublished(), 0));
    let blocked = handle.execute(retry.clone()).await;
    assert_eq!(blocked, VfsEvent::Failed(VfsFailure::DeletePending));
    let stage = folder.path().join("stage");
    let volatile = stage.join(format!("vol-{instance_id}.tmp"));
    assert!(volatile.exists(), "the unstable write has no file");
    assert_eq!(
        handle.execute(retain(instance_id, stage_id)).await,
        VfsEvent::Done
    );
    assert_eq!(by_id(&handle, instance_id).await, None);
    assert!(!volatile.exists(), "the volatile file was kept");
    let sealed = stage.join(format!("chk-{stage_id}-1.bin"));
    assert!(sealed.exists(), "the sealed file was removed");
    let reopened = handle.execute(retry).await;
    assert!(
        matches!(reopened, VfsEvent::Opened { created: true, .. }),
        "{reopened:?}"
    );
}

#[tokio::test]
async fn detached_restore_collects() {
    let folder = tempfile::tempdir().unwrap();
    let stage_id = Ulid::generate();
    {
        let handle = handle_at(folder.path(), MIB);
        configure(&handle, 1).await;
        let instance_id = opened(&handle, "r.txt", unpublished(), 0).await;
        write(&handle, instance_id, 0, b"kept!").await;
        checkpoint(&handle, instance_id, stage_id, 1).await;
    }
    let handle = handle_at(folder.path(), 8);
    configure(&handle, 2).await;
    let restore = VfsEffect::RestoreStage(RestoreRequest {
        scope: scope(),
        handle_id: 11,
        key: "r.txt".to_string(),
        stage_id,
        generation: 1,
        logical_size: 5,
        group_id: group(),
        identity: unpublished(),
        detached: Some(DetachReason::Unlinked),
        owner: None,
        base_version: None,
    });
    assert_eq!(handle.execute(restore).await, VfsEvent::Done);
    let lookup = VfsEffect::LookupHandle {
        scope: scope(),
        handle_id: 11,
    };
    assert_eq!(handle.execute(lookup).await, VfsEvent::Instance(None));
    let other = opened(&handle, "s.txt", unpublished(), 0).await;
    let charged = write(&handle, other, 0, b"fives").await;
    assert_eq!(charged, VfsEvent::Failed(VfsFailure::NoSpace));
    let remove = VfsEffect::RemoveCheckpoint {
        stage_id,
        generation: 1,
    };
    assert_eq!(handle.execute(remove).await, VfsEvent::Done);
    let inventory = handle.execute(VfsEffect::ScanStages).await;
    assert_eq!(inventory, VfsEvent::StageInventory { files: Vec::new() });
    let refunded = write(&handle, other, 0, b"fives").await;
    assert!(matches!(refunded, VfsEvent::StageWritten { .. }));
}

#[tokio::test]
async fn staged_list_pages() {
    let (_folder, handle) = booted(MIB).await;
    for key in ["d/a", "d/b", "d/c", "e/x"] {
        opened(&handle, key, unpublished(), 0).await;
    }
    opened(&handle, "d/z", committed(), 4).await;
    let list = |after: Option<&str>, limit| VfsEffect::ListStaged {
        scope: scope(),
        prefix: "d/".to_string(),
        after: after.map(String::from),
        limit: Some(limit),
    };
    let page = |event: VfsEvent| match event {
        VfsEvent::StagedList {
            entries, truncated, ..
        } => {
            let keys: Vec<String> = entries.into_iter().map(|entry| entry.key).collect();
            (keys, truncated)
        }
        other => panic!("unexpected answer {other:?}"),
    };
    let first = page(handle.execute(list(None, 2)).await);
    assert_eq!(first, (vec!["d/a".to_string(), "d/b".to_string()], true));
    let last = page(handle.execute(list(Some("d/b"), 2)).await);
    assert_eq!(last, (vec!["d/c".to_string()], false));
    let before = page(handle.execute(list(Some("a"), 1)).await);
    assert_eq!(before, (vec!["d/a".to_string()], true));
}

#[tokio::test]
async fn nested_prefix_invalidation() {
    let (_folder, handle) = booted(MIB).await;
    let keys: Vec<String> = ["", "a/", "a/b/", "a/b/c", "x/"].map(String::from).to_vec();
    let sample = || VfsEffect::ReadChange {
        scope: scope(),
        keys: keys.clone(),
    };
    let VfsEvent::ChangeSnapshot { sequence, values } = handle.execute(sample()).await else {
        panic!("no change snapshot");
    };
    assert_eq!(sequence, 0);
    handle
        .execute(VfsEffect::ObserveHeads {
            bucket: "bucket".to_string(),
            keys: vec!["a/b/c".to_string()],
        })
        .await;
    let VfsEvent::ChangeSnapshot {
        sequence: after,
        values: changed,
    } = handle.execute(sample()).await
    else {
        panic!("no change snapshot");
    };
    assert_eq!(after, 1);
    assert!((0..4).all(|index| changed[index] > values[index]));
    assert_eq!(changed[4], values[4]);
    let again = handle.execute(sample()).await;
    assert_eq!(
        again,
        VfsEvent::ChangeSnapshot {
            sequence: 1,
            values: changed
        }
    );
}

#[tokio::test]
async fn evicted_key_refreshes() {
    let (_folder, handle) = booted(MIB).await;
    let sample = || VfsEffect::ReadChange {
        scope: scope(),
        keys: vec!["k".to_string()],
    };
    let VfsEvent::ChangeSnapshot { values: before, .. } = handle.execute(sample()).await else {
        panic!("no change snapshot");
    };
    let batch: Vec<String> = (0..=65_536).map(|index| format!("n{index}")).collect();
    handle
        .execute(VfsEffect::ObserveHeads {
            bucket: "bucket".to_string(),
            keys: batch,
        })
        .await;
    let VfsEvent::ChangeSnapshot { values: after, .. } = handle.execute(sample()).await else {
        panic!("no change snapshot");
    };
    assert!(after[0] > before[0]);
    let VfsEvent::ChangeSnapshot { values: kept, .. } = handle.execute(sample()).await else {
        panic!("no change snapshot");
    };
    assert_eq!(kept, after);
}

#[tokio::test]
async fn boot_counter_monotonic() {
    let folder = tempfile::tempdir().unwrap();
    let handle = handle_at(folder.path(), MIB);
    let next = || VfsEffect::NextChange {
        scope: scope(),
        key: Some("a".to_string()),
    };
    let unset = handle.execute(next()).await;
    assert_eq!(unset, VfsEvent::Failed(VfsFailure::Unconfigured));
    let value = |event: VfsEvent| match event {
        VfsEvent::ChangeValue { value } => value,
        other => panic!("unexpected answer {other:?}"),
    };
    assert_eq!(configure(&handle, 1).await, VfsEvent::Done);
    let first = value(handle.execute(next()).await);
    assert_eq!(first >> 40, 1);
    let verifier = handle.execute(VfsEffect::WriteVerifier).await;
    let advanced = handle.execute(VfsEffect::AdvanceVerifier).await;
    assert_ne!(verifier, advanced);
    assert_eq!(configure(&handle, 2).await, VfsEvent::Done);
    let second = value(handle.execute(next()).await);
    assert!(second > first);
    assert_eq!(second >> 40, 2);
    let older = configure(&handle, 1).await;
    assert_eq!(older, VfsEvent::Failed(VfsFailure::CounterExhausted));
    let advanced = handle.execute(VfsEffect::AdvanceVerifier).await;
    assert_eq!(configure(&handle, 2).await, VfsEvent::Done);
    assert_eq!(handle.execute(VfsEffect::WriteVerifier).await, advanced);
    assert!(value(handle.execute(next()).await) > second);
    let exhausted = configure(&handle, (1 << 24) - 1).await;
    assert_eq!(exhausted, VfsEvent::Failed(VfsFailure::CounterExhausted));
}

/// Opens `d.txt`, writes to it and seals a first draft generation that is never promoted.
async fn sealed_draft(handle: &VfsHandle, stage_id: Ulid) -> (u64, Ulid) {
    let (instance_id, open_id) = open_request(handle, "d.txt", unpublished(), 0).await;
    write(handle, instance_id, 0, b"draft").await;
    let plan = begin(handle, instance_id, stage_id, 1).await;
    assert!(matches!(plan, VfsEvent::CheckpointPlan { .. }));
    let seal = VfsEffect::SealCheckpoint {
        scope: scope(),
        instance_id,
        stage_id,
        generation: 1,
    };
    let sealed = handle.execute(seal).await;
    assert!(matches!(sealed, VfsEvent::CheckpointWritten { .. }));
    assert_eq!(
        by_id(handle, instance_id).await.unwrap().draft,
        Some((stage_id, 1))
    );
    (instance_id, open_id)
}

fn release(instance_id: u64, stage_id: Ulid) -> VfsEffect {
    VfsEffect::ReleaseDraft {
        scope: scope(),
        instance_id,
        stage_id,
        generation: 1,
    }
}

fn lookup_draft() -> VfsEffect {
    VfsEffect::LookupInstance {
        scope: scope(),
        key: "d.txt".to_string(),
    }
}

/// Checks that the sealed draft file, its inventory entry and its checkpoint entry survive.
async fn assert_sealed(handle: &VfsHandle, folder: &Path, stage_id: Ulid) {
    let file = folder.join("stage").join(format!("chk-{stage_id}-1.bin"));
    assert!(file.exists(), "the sealed file was removed");
    let inventory = handle.execute(VfsEffect::ScanStages).await;
    let files = vec![DiskStage {
        stage_id,
        generation: 1,
        bytes: 5,
        corrupt: false,
    }];
    assert_eq!(inventory, VfsEvent::StageInventory { files });
    let instance_id = opened(handle, "e.txt", unpublished(), 0).await;
    let reused = begin(handle, instance_id, stage_id, 1).await;
    assert_eq!(reused, VfsEvent::Failed(VfsFailure::Conflict));
}

#[tokio::test]
async fn release_draft_keeps() {
    let (folder, handle) = booted(MIB).await;
    let stage_id = Ulid::generate();
    let (instance_id, open_id) = sealed_draft(&handle, stage_id).await;
    let release = release(instance_id, stage_id);
    assert_eq!(handle.execute(release.clone()).await, VfsEvent::Done);
    assert_eq!(handle.execute(release).await, VfsEvent::Done);
    let summary = by_id(&handle, instance_id).await.unwrap();
    assert_eq!(summary.draft, None);
    assert_eq!(summary.detached, Some(DetachReason::LostLife));
    assert_eq!(
        handle.execute(lookup_draft()).await,
        VfsEvent::Instance(None)
    );
    let (joined, _) = open_request(&handle, "d.txt", unpublished(), 0).await;
    assert_ne!(joined, instance_id, "a new open joined the dirty instance");
    assert_eq!(
        read(&handle, instance_id, 0, 16).await,
        vec![written(0, b"draft")]
    );
    let volatile = (folder.path().join("stage")).join(format!("vol-{instance_id}.tmp"));
    close(&handle, open_id).await;
    assert_eq!(by_id(&handle, instance_id).await, None);
    assert!(!volatile.exists(), "the volatile file was kept");
    assert_sealed(&handle, folder.path(), stage_id).await;
}

#[tokio::test]
async fn release_draft_reclaims() {
    let (folder, handle) = booted(12).await;
    let stage_id = Ulid::generate();
    let (instance_id, open_id) = sealed_draft(&handle, stage_id).await;
    close(&handle, open_id).await;
    let volatile = (folder.path().join("stage")).join(format!("vol-{instance_id}.tmp"));
    assert!(volatile.exists(), "the unstable write has no file");
    let answer = handle.execute(release(instance_id, stage_id)).await;
    assert_eq!(answer, VfsEvent::Done);
    assert_eq!(
        handle.execute(lookup_draft()).await,
        VfsEvent::Instance(None)
    );
    assert_eq!(by_id(&handle, instance_id).await, None);
    assert!(!volatile.exists(), "the volatile file was kept");
    assert_sealed(&handle, folder.path(), stage_id).await;
    let other = opened(&handle, "f.txt", unpublished(), 0).await;
    let refused = write(&handle, other, 0, &[1; 8]).await;
    assert_eq!(refused, VfsEvent::Failed(VfsFailure::NoSpace));
    let fits = write(&handle, other, 0, &[1; 7]).await;
    assert!(matches!(fits, VfsEvent::StageWritten { .. }), "{fits:?}");
}

#[tokio::test]
async fn detach_reclaims_idle() {
    let (folder, handle) = booted(MIB).await;
    let (instance_id, open_id) = open_request(&handle, "k.txt", committed(), 0).await;
    write(&handle, instance_id, 0, b"dirty").await;
    close(&handle, open_id).await;
    let kept = by_id(&handle, instance_id).await.unwrap();
    assert!(kept.dirty && kept.stage_id.is_none() && kept.open_count == 0);
    let volatile = folder
        .path()
        .join("stage")
        .join(format!("vol-{instance_id}.tmp"));
    assert!(volatile.exists(), "the unstable write has no file");
    let detach = VfsEffect::DetachInstance {
        scope: scope(),
        handle_id: 11,
        instance_id: Some(instance_id),
        reason: DetachReason::LostLife,
    };
    let answer = handle.execute(detach).await;
    let VfsEvent::Instance(Some(summary)) = answer else {
        panic!("unexpected answer {answer:?}");
    };
    assert_eq!(summary.detached, Some(DetachReason::LostLife));
    assert_eq!(handle.execute(lookup_key()).await, VfsEvent::Instance(None));
    assert_eq!(by_id(&handle, instance_id).await, None);
    assert!(!volatile.exists(), "the volatile file was kept");
    let fence = handle
        .execute(VfsEffect::FenceVault { scope: scope() })
        .await;
    assert!(matches!(fence, VfsEvent::VaultFenced { .. }), "{fence:?}");
}

#[tokio::test]
async fn revoked_close_detaches() {
    let (folder, handle) = booted(MIB).await;
    let (instance_id, open_id) = open_request(&handle, "k.txt", committed(), 0).await;
    write(&handle, instance_id, 0, b"dirty").await;
    let volatile = (folder.path().join("stage")).join(format!("vol-{instance_id}.tmp"));
    assert!(volatile.exists(), "the unstable write has no file");
    let summary = revoked_close(&handle, open_id).await;
    assert_eq!(summary.detached, Some(DetachReason::LostLife));
    assert_eq!(handle.execute(lookup_key()).await, VfsEvent::Instance(None));
    assert_eq!(by_id(&handle, instance_id).await, None);
    assert!(!volatile.exists(), "the volatile file was kept");
    let fence = handle
        .execute(VfsEffect::FenceVault { scope: scope() })
        .await;
    assert!(matches!(fence, VfsEvent::VaultFenced { .. }), "{fence:?}");
}

#[tokio::test]
async fn revoked_close_shared() {
    let (_folder, handle) = booted(MIB).await;
    let (instance_id, first) = open_request(&handle, "k.txt", committed(), 0).await;
    let (joined, _second) = open_request(&handle, "k.txt", committed(), 0).await;
    assert_eq!(joined, instance_id);
    write(&handle, instance_id, 0, b"dirty").await;
    let summary = revoked_close(&handle, first).await;
    assert_eq!(summary.detached, None);
    assert_eq!(summary.remaining_writers, 1);
    let answer = handle.execute(lookup_key()).await;
    let VfsEvent::Instance(Some(named)) = answer else {
        panic!("unexpected answer {answer:?}");
    };
    assert_eq!(named.instance_id, instance_id);
    assert!(named.dirty && named.detached.is_none());
}

/// Promotes generation 1 of `s.txt` with 5 bytes, then seals generation 2 with 7 bytes.
async fn two_generations(handle: &VfsHandle, stage_id: Ulid) -> (u64, Ulid) {
    let (instance_id, open_id) = open_request(handle, "s.txt", unpublished(), 0).await;
    write(handle, instance_id, 0, b"hello").await;
    checkpoint(handle, instance_id, stage_id, 1).await;
    write(handle, instance_id, 5, b"!!").await;
    let plan = begin(handle, instance_id, stage_id, 2).await;
    assert!(matches!(plan, VfsEvent::CheckpointPlan { .. }), "{plan:?}");
    let seal = VfsEffect::SealCheckpoint {
        scope: scope(),
        instance_id,
        stage_id,
        generation: 2,
    };
    let sealed = handle.execute(seal).await;
    assert!(
        matches!(sealed, VfsEvent::CheckpointWritten { size: 7, .. }),
        "{sealed:?}"
    );
    (instance_id, open_id)
}

/// Checks that only generation 2 and its 7-byte charge remain of the 14-byte budget.
async fn assert_superseded(handle: &VfsHandle, folder: &Path, stage_id: Ulid) {
    let stage = folder.join("stage");
    let first = stage.join(format!("chk-{stage_id}-1.bin"));
    assert!(!first.exists(), "the superseded generation was kept");
    let second = stage.join(format!("chk-{stage_id}-2.bin"));
    assert!(second.exists(), "the retained generation was removed");
    let files = vec![DiskStage {
        stage_id,
        generation: 2,
        bytes: 7,
        corrupt: false,
    }];
    let inventory = handle.execute(VfsEffect::ScanStages).await;
    assert_eq!(inventory, VfsEvent::StageInventory { files });
    let other = opened(handle, "t.txt", unpublished(), 0).await;
    let refused = write(handle, other, 0, &[1; 8]).await;
    assert_eq!(refused, VfsEvent::Failed(VfsFailure::NoSpace));
    let fits = write(handle, other, 0, &[1; 7]).await;
    assert!(matches!(fits, VfsEvent::StageWritten { .. }), "{fits:?}");
}

#[tokio::test]
async fn release_draft_supersedes() {
    for held in [true, false] {
        // Generation 1 (5), the overlay (2) and generation 2 (7) fill the budget exactly.
        let (folder, handle) = booted(14).await;
        let stage_id = Ulid::generate();
        let (instance_id, open_id) = two_generations(&handle, stage_id).await;
        if !held {
            close(&handle, open_id).await;
        }
        let release = VfsEffect::ReleaseDraft {
            scope: scope(),
            instance_id,
            stage_id,
            generation: 2,
        };
        assert_eq!(handle.execute(release).await, VfsEvent::Done);
        if held {
            assert_eq!(
                read(&handle, instance_id, 0, 5).await,
                vec![written(0, b"hello")]
            );
            let first = (folder.path().join("stage")).join(format!("chk-{stage_id}-1.bin"));
            assert!(first.exists(), "the holder lost its generation");
            close(&handle, open_id).await;
        }
        assert_eq!(by_id(&handle, instance_id).await, None);
        assert_superseded(&handle, folder.path(), stage_id).await;
    }
}
