//! Tests split accounting against real storage: the charged total before the handoff, child
//! rebuilds, the handoff itself, the ownership guard and refused splits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::distribution::inventory::InventoryUpdate;
use crate::distribution::rebuild::{RebuildConfig, RebuildOperation, RebuildOutcome};
use crate::distribution::test_store::{
    account, apply, begin, commit, context, counters, exact, get, install, open, purge, range,
    stage, write, write_change,
};
use aruna_core::structs::storage::distribution::OriginalEpoch;
use aruna_core::structs::storage::distribution::accounting::RangeCounters;
use aruna_runner::driver::drive;
use aruna_storage::storage::handle::StorageHandle;

fn set() -> Ulid {
    Ulid::from_bytes([5; 16])
}

fn id(seed: u8) -> Ulid {
    Ulid::from_bytes([seed; 16])
}

fn split_at(key: &str) -> SplitOperation {
    SplitOperation::new(SplitConfig {
        set_id: set(),
        range_id: id(1),
        split_key: key.to_string(),
        left: id(2),
        right: id(3),
    })
}

async fn rebuild(handle: &StorageHandle, range_id: Ulid) -> RebuildOutcome {
    let config = RebuildConfig {
        set_id: set(),
        range_id,
        page_rows: 2,
        page_bytes: 1 << 20,
        max_pages: 100,
        group_id: None,
    };
    drive(RebuildOperation::new(config), &context(handle))
        .await
        .expect("rebuild runs")
}

/// The sum of every row a range's charge names.
async fn charged(handle: &StorageHandle, range_id: Ulid) -> RangeCounters {
    let account = account(handle, set(), range_id)
        .await
        .expect("account exists");
    let mut total = RangeCounters::default();
    for row in charged_rows(set(), range_id, &account) {
        total = total.merge(counters(handle, row).await).unwrap();
    }
    total
}

#[tokio::test]
async fn charge_awaits_handoff() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    for (key, seed, size) in [("a", 1, 1), ("c", 2, 2), ("x", 3, 4)] {
        assert!(apply(&handle, write(set(), key, seed, size)).await.unwrap());
    }
    drive(split_at("m"), &context(&handle)).await.unwrap();

    assert!(apply(&handle, write(set(), "b", 4, 8)).await.unwrap());
    assert!(apply(&handle, write(set(), "y", 5, 16)).await.unwrap());
    assert!(apply(&handle, purge(set(), "a", &[1])).await.unwrap());
    assert_eq!(
        charged(&handle, id(1)).await,
        exact(4, 30),
        "snapshot plus pending rows"
    );
    let left = account(&handle, set(), id(2)).await.unwrap();
    assert!(
        !left.is_complete(),
        "child counters stay incomplete until the handoff"
    );

    assert_eq!(rebuild(&handle, id(2)).await, RebuildOutcome::Waiting);
    assert!(
        apply(&handle, write(set(), "d", 6, 32)).await.unwrap(),
        "after the left walk ended"
    );
    assert_eq!(charged(&handle, id(1)).await, exact(5, 62));
    assert_eq!(rebuild(&handle, id(3)).await, RebuildOutcome::Done);

    assert!(
        account(&handle, set(), id(1)).await.is_none(),
        "the parent is retired"
    );
    for (child, total) in [(id(2), exact(3, 42)), (id(3), exact(2, 20))] {
        let account = account(&handle, set(), child).await.unwrap();
        assert!(account.is_complete());
        assert_eq!(charged(&handle, child).await, total);
        assert!(counters(&handle, pending_key(set(), child)).await.is_zero());
    }
    assert!(
        counters(&handle, generation_key(set(), id(1), 1))
            .await
            .is_zero()
    );
}

#[tokio::test]
async fn divides_sample() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    assert!(apply(&handle, write(set(), "c", 1, 1)).await.unwrap());
    assert!(apply(&handle, write(set(), "x", 2, 1)).await.unwrap());
    drive(split_at("m"), &context(&handle)).await.unwrap();
    for (key, owner) in [("c", id(2)), ("x", id(3))] {
        let entry = SampleEntry::of_key(key);
        let moved = get(&handle, KEY_SAMPLE_KEYSPACE, entry.row_key(set(), owner)).await;
        assert!(moved.is_some());
        let old = get(&handle, KEY_SAMPLE_KEYSPACE, entry.row_key(set(), id(1))).await;
        assert!(old.is_none());
        let count = counters(&handle, sample_count_key(set(), owner)).await;
        assert_eq!(count.sampled, 1, "each child counts its share");
    }
}

/// A write that started before the split conflicts, and its retry reaches the child.
#[tokio::test]
async fn split_conflicts_writer() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    let writer = begin(&handle).await;
    stage(&handle, writer, &mut write(set(), "b", 1, 3))
        .await
        .unwrap();
    drive(split_at("m"), &context(&handle)).await.unwrap();
    assert!(!commit(&handle, writer).await);
    assert!(
        counters(&handle, generation_key(set(), id(1), 1))
            .await
            .is_zero()
    );
    assert!(apply(&handle, write(set(), "b", 1, 3)).await.unwrap());
    assert_eq!(
        counters(&handle, pending_key(set(), id(2))).await,
        exact(1, 3)
    );
}

#[tokio::test]
async fn refuses_bad_splits() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "b", Some("q"))]).await;
    let result = drive(split_at("b"), &context(&handle)).await;
    assert!(
        matches!(result, Err(SplitError::Refused(..))),
        "an empty left child"
    );
    let result = drive(split_at("r"), &context(&handle)).await;
    assert!(
        matches!(result, Err(SplitError::Refused(..))),
        "a key outside the range"
    );

    let config = RebuildConfig {
        set_id: set(),
        range_id: id(1),
        page_rows: 2,
        page_bytes: 1 << 20,
        max_pages: 0,
        group_id: None,
    };
    let paused = drive(RebuildOperation::new(config), &context(&handle)).await;
    assert_eq!(paused, Ok(RebuildOutcome::Paused));
    let result = drive(split_at("m"), &context(&handle)).await;
    assert!(
        matches!(result, Err(SplitError::Refused(..))),
        "a rebuild is running"
    );
}

/// Both children keep the parent's epoch maximum through the handoff.
#[tokio::test]
async fn children_keep_epoch() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    let mut change = write_change(set(), "a", 1, 1);
    change.added[0].epoch = OriginalEpoch(7);
    assert!(apply(&handle, InventoryUpdate::new(change)).await.unwrap());
    assert!(apply(&handle, purge(set(), "a", &[1])).await.unwrap());
    drive(split_at("m"), &context(&handle)).await.unwrap();
    assert_eq!(rebuild(&handle, id(2)).await, RebuildOutcome::Waiting);
    assert_eq!(rebuild(&handle, id(3)).await, RebuildOutcome::Done);
    for child in [id(2), id(3)] {
        assert_eq!(charged(&handle, child).await.max_epoch, OriginalEpoch(7));
    }
}

/// A child whose sibling account a purge took activates on its own counters, and the parent's
/// charge goes with it; nothing waits for a sibling that never comes back.
#[tokio::test]
async fn lone_child_activates() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    for (key, seed, size) in [("a", 1, 1), ("c", 2, 2), ("x", 3, 4)] {
        assert!(apply(&handle, write(set(), key, seed, size)).await.unwrap());
    }
    drive(split_at("m"), &context(&handle)).await.unwrap();
    assert!(apply(&handle, write(set(), "y", 4, 8)).await.unwrap());
    remove(&handle, RANGE_ACCOUNT_KEYSPACE, account_key(set(), id(2))).await;

    assert_eq!(rebuild(&handle, id(3)).await, RebuildOutcome::Done);
    let upper = account(&handle, set(), id(3)).await.unwrap();
    assert!(upper.is_complete());
    assert_eq!(charged(&handle, id(3)).await, exact(2, 12));
    assert!(
        account(&handle, set(), id(1)).await.is_none(),
        "the parent goes"
    );
    for row in [
        generation_key(set(), id(1), 1),
        pending_key(set(), id(2)),
        pending_key(set(), id(3)),
    ] {
        assert!(counters(&handle, row).await.is_zero());
    }
}

/// A child that lost its rebuild walks again into a cleared row, then hands off with its
/// sibling at exact counts.
#[tokio::test]
async fn lost_rebuild_restarts() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    for (key, seed, size) in [("a", 1, 1), ("c", 2, 2), ("x", 3, 4)] {
        assert!(apply(&handle, write(set(), key, seed, size)).await.unwrap());
    }
    drive(split_at("m"), &context(&handle)).await.unwrap();
    let mut lower = account(&handle, set(), id(2)).await.unwrap();
    lower.rebuild = None;
    let row = account_key(set(), id(2));
    put(
        &handle,
        RANGE_ACCOUNT_KEYSPACE,
        row,
        lower.to_bytes().unwrap(),
    )
    .await;
    let stale = RangeCounters {
        versions: 9,
        ..RangeCounters::default()
    };
    let key = generation_key(set(), id(2), 1);
    put(
        &handle,
        RANGE_COUNTER_KEYSPACE,
        key,
        stale.to_bytes().unwrap(),
    )
    .await;

    assert_eq!(rebuild(&handle, id(2)).await, RebuildOutcome::Waiting);
    assert_eq!(rebuild(&handle, id(3)).await, RebuildOutcome::Done);
    assert_eq!(charged(&handle, id(2)).await, exact(2, 3));
    assert_eq!(charged(&handle, id(3)).await, exact(1, 4));
}

/// A parent whose children a purge took both is no longer charged; one with a waiting child
/// stays for that child's handoff.
#[tokio::test]
async fn leftover_parent_cleared() {
    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    assert!(apply(&handle, write(set(), "a", 1, 1)).await.unwrap());
    drive(split_at("m"), &context(&handle)).await.unwrap();
    let retired = account(&handle, set(), id(1)).await.unwrap();
    let clear = || ClearRetiredOperation::new(set(), id(1), retired.clone());
    remove(&handle, RANGE_ACCOUNT_KEYSPACE, account_key(set(), id(3))).await;
    assert_eq!(drive(clear(), &context(&handle)).await, Ok(false));
    assert!(
        account(&handle, set(), id(1)).await.is_some(),
        "a child still waits"
    );
    remove(&handle, RANGE_ACCOUNT_KEYSPACE, account_key(set(), id(2))).await;
    assert_eq!(drive(clear(), &context(&handle)).await, Ok(true));
    assert!(account(&handle, set(), id(1)).await.is_none());
    assert!(
        counters(&handle, generation_key(set(), id(1), 1))
            .await
            .is_zero()
    );
}

async fn put(handle: &StorageHandle, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    use aruna_core::effects::{Effect, StorageEffect};
    let write = StorageEffect::Write {
        key_space,
        key: key.into(),
        value: value.into(),
        txn_id: None,
    };
    crate::distribution::test_store::send(handle, Effect::Storage(write)).await;
}

async fn remove(handle: &StorageHandle, key_space: &'static str, key: Vec<u8>) {
    use aruna_core::effects::{Effect, StorageEffect};
    let delete = StorageEffect::Delete {
        key_space,
        key: key.into(),
        txn_id: None,
    };
    crate::distribution::test_store::send(handle, Effect::Storage(delete)).await;
}

/// A sample larger than one read is refused, so no entry stays behind under the parent.
#[tokio::test]
async fn refuses_crowded_sample() {
    use crate::distribution::test_store::crowd_sample;

    let (_dir, handle) = open();
    install(&handle, set(), &[range(1, "", None)]).await;
    crowd_sample(&handle, set(), 1, u64::from(SAMPLE_SIZE) * 2 + 1).await;
    let result = drive(split_at("m"), &context(&handle)).await;
    assert!(matches!(result, Err(SplitError::Refused(..))));
}
