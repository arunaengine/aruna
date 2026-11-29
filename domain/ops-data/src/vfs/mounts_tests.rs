//! Unit tests for NFS mount binding operations: creation, deletion, revocation and reuse.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::storage::vfs::{
    EnrolledHostRecord, NfsMountBinding, NfsMountTarget, VfsKey, VfsRecord,
};
use aruna_core::types::Key;
use aruna_core::user::id::UserId;

use super::*;
use crate::vfs::handles_tests::{context, granted, id, user};
use crate::vfs::hosts::tests::{host, row, stranger};
use crate::vfs::state_key;

fn binding(owner: UserId, mount: u8) -> NfsMountBinding {
    NfsMountBinding {
        mount_id: id(mount),
        host_id: id(30),
        owner,
        access_key: "KEY1".to_string(),
        group_id: id(3),
        target: NfsMountTarget::for_folder("bucket", 7, "team").unwrap(),
        read_only: false,
        allowed_networks: Vec::new(),
        display_uid: 1000,
        display_gid: 1000,
        mode: 0o750,
        created_at_ms: 1,
        revoked_at_ms: None,
    }
}

fn mounting(pool: bool) -> CreateMountOperation {
    let input = MountInput {
        context: context(),
        caller: user(),
        host_id: id(30),
        group_id: id(3),
        bucket: "bucket".to_string(),
        prefix: None,
        job_id: None,
        read_only: false,
        allowed_networks: Vec::new(),
        display_uid: 1000,
        display_gid: 1000,
        mode: 0o750,
    };
    let mut operation = CreateMountOperation::new(input);
    if pool {
        operation = operation.for_worker_pool();
    }
    operation.first().unwrap();
    let turn = operation.next(granted());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    operation
}

fn fixed_mount() -> CreateMountOperation {
    let input = MountInput {
        context: context(),
        caller: user(),
        host_id: id(30),
        group_id: id(3),
        bucket: "bucket".to_string(),
        prefix: None,
        job_id: None,
        read_only: false,
        allowed_networks: Vec::new(),
        display_uid: 1000,
        display_gid: 1000,
        mode: 0o750,
    };
    let mut operation = CreateMountOperation::new(input).with_mount_id(id(60));
    operation.first().unwrap();
    let turn = operation.next(granted());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(ref reads))) if reads.len() == 2));
    operation
}

#[test]
fn mount_delete_revokes() {
    let mut foreign = MountRowOperation::delete(id(50), stranger());
    foreign.first().unwrap();
    let turn = foreign.next(IoResult::Values(vec![row(&binding(user(), 50))]));
    assert_eq!(turn, Err(VfsError::NotFound));

    let mut operation = MountRowOperation::delete(id(50), user());
    assert_eq!(operation.transaction(), TransactionMode::Write);
    operation.first().unwrap();
    let turn = operation.next(IoResult::Values(vec![row(&binding(user(), 50))]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
        panic!("expected the revocation of the mount's state");
    };
    assert_eq!(output.mount_id, id(50));
    assert_eq!(calls.len(), 1);
}

#[test]
fn revoked_mount_stays() {
    let mut delete = MountRowOperation::delete(id(60), user());
    delete.stamp(42);
    delete.first().unwrap();
    let live = NfsMountBinding {
        target: NfsMountTarget::for_bucket("bucket", 7).unwrap(),
        ..binding(user(), 60)
    };
    let turn = delete.next(IoResult::Values(vec![row(&live)]));
    let Ok(Next::Call(IoCall::Write(writes))) = turn else {
        panic!("expected the tombstone write");
    };
    let revoked = NfsMountBinding::from_bytes(&writes[0].2).unwrap();
    assert_eq!(revoked.revoked_at_ms, Some(42));
    let Ok(Next::Then { output, calls }) = delete.next(IoResult::Done) else {
        panic!("expected the revocation of the mount's state");
    };
    assert_eq!((output.revoked_at_ms, calls.len()), (Some(42), 1));

    let mut get = MountRowOperation::get(id(60), user());
    get.first().unwrap();
    let turn = get.next(IoResult::Values(vec![row(&revoked)]));
    assert_eq!(turn, Err(VfsError::NotFound));
    let mut lookup = LookupMountOperation::new(id(60));
    lookup.first().unwrap();
    let turn = lookup.next(IoResult::Values(vec![row(&revoked)]));
    assert_eq!(turn, Ok(Next::Done(None)));
    let key = Key::from([&[2u8][..], &id(60).to_bytes()].concat());
    let rows = vec![(key, row(&revoked).unwrap())];
    let mut list = ListMountsOperation::new(user(), None, None, 10);
    list.first().unwrap();
    let Ok(Next::Done(page)) = list.next(IoResult::Page { rows, next: None }) else {
        panic!("expected one page");
    };
    assert!(page.items.is_empty());

    let rows = vec![row(&host(user())), row(&revoked)];
    let turn = fixed_mount().next(IoResult::Values(rows));
    assert_eq!(turn, Err(VfsError::Denied));
}

#[test]
fn listing_filters_owner() {
    let key = |mount| Key::from([&[2u8][..], &id(mount).to_bytes()].concat());
    let rows = vec![
        (key(50), row(&binding(user(), 50)).unwrap()),
        (key(51), row(&binding(stranger(), 51)).unwrap()),
        (key(52), row(&binding(user(), 52)).unwrap()),
    ];
    let mut operation = ListMountsOperation::new(user(), None, None, 10);
    operation.first().unwrap();
    let Ok(Next::Done(page)) = operation.next(IoResult::Page { rows, next: None }) else {
        panic!("expected one page");
    };
    let mounts: Vec<_> = page.items.iter().map(|mount| mount.mount_id).collect();
    assert_eq!(mounts, vec![id(50), id(52)]);
    assert_eq!(page.next, None);
}

#[test]
fn worker_pool_mounts() {
    let pool = EnrolledHostRecord {
        worker_pool: true,
        ..host(stranger())
    };
    let turn = mounting(true).next(IoResult::Values(vec![row(&pool)]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_)))));
    let plain = host(user());
    let turn = mounting(true).next(IoResult::Values(vec![row(&plain)]));
    assert_eq!(turn, Err(VfsError::Denied));
    let revoked = EnrolledHostRecord {
        revoked_at_ms: Some(9),
        ..pool.clone()
    };
    let turn = mounting(true).next(IoResult::Values(vec![row(&revoked)]));
    assert_eq!(turn, Err(VfsError::Denied));
    let turn = mounting(true).next(IoResult::Values(vec![None]));
    assert_eq!(turn, Err(VfsError::NotFound));
    let turn = mounting(false).next(IoResult::Values(vec![row(&pool)]));
    assert_eq!(turn, Err(VfsError::Denied));
}

#[test]
fn revoked_key_unmounts() {
    let key = |mount| Key::from([&[2u8][..], &id(mount).to_bytes()].concat());
    let other = NfsMountBinding {
        access_key: "KEY2".to_string(),
        ..binding(user(), 51)
    };
    let rows = vec![
        (key(50), row(&binding(user(), 50)).unwrap()),
        (key(51), row(&other).unwrap()),
        (key(52), row(&binding(stranger(), 52)).unwrap()),
    ];
    let mut operation = RevokeMountsOperation::new("KEY1".to_string());
    operation.stamp(42);
    assert_eq!(operation.transaction(), TransactionMode::Write);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let turn = operation.next(IoResult::Page { rows, next: None });
    let Ok(Next::Call(IoCall::Write(writes))) = turn else {
        panic!("expected the mount tombstones");
    };
    let revoked: Vec<_> = writes.iter().map(|(_, key, _)| key.clone()).collect();
    let state = |mount| state_key(&VfsKey::Mount(id(mount))).unwrap();
    assert_eq!(revoked, vec![state(50), state(52)]);
    assert!(writes.iter().all(|(_, _, value)| {
        let binding = NfsMountBinding::from_bytes(value).unwrap();
        binding.revoked_at_ms == Some(42)
    }));
    let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
        panic!("expected the count with the revocations");
    };
    assert_eq!((output, calls.len()), (2, 2));
    let mut none = RevokeMountsOperation::new("KEY9".to_string());
    none.first().unwrap();
    let empty = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert_eq!(none.next(empty), Ok(Next::Done(0)));
}

#[test]
fn mount_id_reuses() {
    let existing = NfsMountBinding {
        target: NfsMountTarget::for_bucket("bucket", 7).unwrap(),
        ..binding(user(), 60)
    };
    let rows = vec![row(&host(user())), row(&existing)];
    let turn = fixed_mount().next(IoResult::Values(rows));
    assert_eq!(turn, Ok(Next::Done(existing.clone())));
    let other = NfsMountBinding {
        read_only: true,
        ..existing
    };
    let rows = vec![row(&host(user())), row(&other)];
    assert_eq!(
        fixed_mount().next(IoResult::Values(rows)),
        Err(VfsError::Conflict)
    );
    let rows = vec![row(&host(user())), None];
    let Ok(Next::Call(IoCall::Write(writes))) = fixed_mount().next(IoResult::Values(rows)) else {
        panic!("expected the binding write");
    };
    let stored = NfsMountBinding::from_bytes(&writes[0].2).unwrap();
    assert_eq!(stored.mount_id, id(60));
}
