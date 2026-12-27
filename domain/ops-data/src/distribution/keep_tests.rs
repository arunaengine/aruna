//! Tests kept copies against real storage: fill claims, attachments, cache admission with
//! eviction of the oldest entries, duplicates and entries larger than the cache.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::distribution::test_store::{context, get, open};
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::distribution::on_use::{
    CLAIM_TTL_MS, CacheTotals, attachment_key, claim_key,
};
use aruna_core::structs::storage::format::StoredFormat;
use aruna_runner::driver::drive;
use aruna_storage::storage::handle::StorageHandle;
use std::collections::HashMap;
use std::time::SystemTime;

fn id(seed: u8) -> Ulid {
    Ulid::from_bytes([seed; 16])
}

fn location(seed: u8, size: u64) -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "hidden".to_string(),
        backend_path: format!("_jobs/{}/kept_{}", id(seed), id(seed)),
        ulid: id(seed),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: size,
        hashes: HashMap::new(),
    }
}

/// The claim the fill with id 9 took under `key`.
fn held(key: Vec<u8>) -> HeldClaim {
    HeldClaim {
        key,
        claim_id: id(9),
    }
}

fn cached(seed: u8, size: u64, capacity: u64) -> KeptCopy {
    KeptCopy {
        kind: KeptKind::Cache,
        set_id: id(1),
        version_id: id(seed),
        identity: [seed; 32],
        blake3: [seed; 32],
        size,
        location: location(seed, size),
        claim: held(claim_key(KeptKind::Cache, id(1), id(seed), [seed; 32])),
        capacity,
        order: id(seed),
        member_id: id(1),
    }
}

/// An attachment of member `seed` of the stored two-shard record.
async fn attached(handle: &StorageHandle, seed: u8) -> KeptCopy {
    use crate::distribution::test_record::{member, record};
    let (snapshot, bytes) = record(true);
    aruna_runner::testing::write_value(
        handle,
        aruna_core::keyspaces::DISTRIBUTION_KEYSPACE,
        snapshot.set_id().to_bytes().to_vec(),
        bytes,
    )
    .await;
    KeptCopy {
        kind: KeptKind::Attachment,
        set_id: snapshot.set_id(),
        claim: held(claim_key(
            KeptKind::Attachment,
            snapshot.set_id(),
            id(3),
            [3; 32],
        )),
        member_id: member(seed),
        ..cached(3, 10, 0)
    }
}

async fn publish(handle: &StorageHandle, copy: KeptCopy) -> Published {
    drive(PublishKeptOperation::new(copy), &context(handle))
        .await
        .unwrap()
}

async fn claim(handle: &StorageHandle, claim_id: u8, now_ms: u64) -> Claimed {
    let claim = FillClaim {
        claim_id: id(claim_id),
        claimed_at_ms: now_ms,
    };
    drive(
        ClaimFillOperation::new(b"fill".to_vec(), claim),
        &context(handle),
    )
    .await
    .unwrap()
}

async fn totals(handle: &StorageHandle) -> CacheTotals {
    get(handle, CACHE_ENTRY_KEYSPACE, CACHE_TOTALS_KEY.to_vec())
        .await
        .map(|value| CacheTotals::from_bytes(&value).unwrap())
        .unwrap_or_default()
}

// A second fill of the same copy waits for the first, until the first claim goes stale.
#[tokio::test]
async fn claims_fill_once() {
    let (_dir, handle) = open();
    assert_eq!(claim(&handle, 1, 1_000).await, Claimed::Claimed);
    assert_eq!(
        claim(&handle, 1, 1_001).await,
        Claimed::Claimed,
        "the holder renews"
    );
    assert_eq!(claim(&handle, 2, 2_000).await, Claimed::Busy);
    assert_eq!(
        claim(&handle, 2, 1_001 + CLAIM_TTL_MS).await,
        Claimed::Claimed
    );
}

// The claim row is read and written in one transaction; a fresh foreign claim writes nothing.
#[test]
fn claim_calls() {
    let claim = |claim_id: u8, claimed_at_ms: u64| FillClaim {
        claim_id: id(claim_id),
        claimed_at_ms,
    };
    let mut operation = ClaimFillOperation::new(b"fill".to_vec(), claim(1, 1_000));
    assert_eq!(
        operation.transaction(),
        aruna_core::operation::TransactionMode::Write
    );
    let read = read_row(FILL_CLAIM_KEYSPACE, b"fill".to_vec());
    assert_eq!(operation.first(), Ok(Next::Call(read)));
    let row = (
        FILL_CLAIM_KEYSPACE,
        b"fill".to_vec().into(),
        claim(1, 1_000).to_bytes().unwrap().into(),
    );
    let absent = IoResult::Values(vec![None]);
    assert_eq!(
        operation.next(absent),
        Ok(Next::Call(IoCall::Write(vec![row])))
    );
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Done(Claimed::Claimed))
    );

    let mut operation = ClaimFillOperation::new(b"fill".to_vec(), claim(2, 1_001));
    operation.first().unwrap();
    let held = IoResult::Values(vec![Some(claim(1, 1_000).to_bytes().unwrap().into())]);
    assert_eq!(operation.next(held), Ok(Next::Done(Claimed::Busy)));
}

// An attachment row names the verified copy and publishing releases the claim.
#[tokio::test]
async fn publishes_attachment() {
    let (_dir, handle) = open();
    let copy = attached(&handle, 1).await;
    let claim = copy.claim.key.clone();
    let claimed = FillClaim {
        claim_id: id(9),
        claimed_at_ms: 1,
    };
    drive(
        ClaimFillOperation::new(claim.clone(), claimed),
        &context(&handle),
    )
    .await
    .unwrap();

    let published = publish(&handle, copy.clone()).await;

    assert_eq!(published, Published::Kept { evicted: vec![] });
    let row = get(
        &handle,
        ATTACHMENT_KEYSPACE,
        attachment_key(copy.set_id, id(3)),
    )
    .await
    .unwrap();
    assert_eq!(
        Attachment::from_bytes(&row).unwrap().location,
        copy.location
    );
    assert_eq!(get(&handle, FILL_CLAIM_KEYSPACE, claim).await, None);
}

// A fill that outlived its claim still keeps its copy, and leaves the claim of the next fill alone.
#[tokio::test]
async fn overtaken_claim_stays() {
    let (_dir, handle) = open();
    let slow = held(b"fill".to_vec());
    let copy = KeptCopy {
        claim: slow.clone(),
        ..attached(&handle, 1).await
    };
    assert_eq!(claim(&handle, 9, 1_000).await, Claimed::Claimed);
    let later = 1_000 + CLAIM_TTL_MS;
    assert_eq!(claim(&handle, 2, later).await, Claimed::Claimed);

    let published = publish(&handle, copy).await;
    assert_eq!(published, Published::Kept { evicted: vec![] });
    assert_eq!(claim(&handle, 3, later).await, Claimed::Busy);
    let node = context(&handle);
    let free = |claim: HeldClaim| drive(FreeClaimOperation::new(claim), &node);
    free(slow.clone()).await.unwrap();
    assert_eq!(claim(&handle, 3, later).await, Claimed::Busy);

    let next = HeldClaim {
        claim_id: id(2),
        ..slow
    };
    free(next).await.unwrap();
    assert_eq!(claim(&handle, 3, later).await, Claimed::Claimed);
}

// A full cache evicts its oldest entries until the new one fits, and keeps its totals exact.
#[tokio::test]
async fn evicts_oldest_entries() {
    let (_dir, handle) = open();
    for seed in [1, 2, 3] {
        let published = publish(&handle, cached(seed, 4, 12)).await;
        assert_eq!(published, Published::Kept { evicted: vec![] });
    }
    assert_eq!(
        totals(&handle).await,
        CacheTotals {
            bytes: 12,
            entries: 3
        }
    );

    let published = publish(&handle, cached(4, 6, 12)).await;

    assert_eq!(
        published,
        Published::Kept {
            evicted: vec![location(1, 4), location(2, 4)]
        }
    );
    assert_eq!(
        totals(&handle).await,
        CacheTotals {
            bytes: 10,
            entries: 2
        }
    );
    assert_eq!(get(&handle, CACHE_ENTRY_KEYSPACE, vec![1; 32]).await, None);
    assert_eq!(
        get(&handle, CACHE_ORDER_KEYSPACE, id(2).to_bytes().to_vec()).await,
        None
    );
    assert!(
        get(&handle, CACHE_ENTRY_KEYSPACE, vec![3; 32])
            .await
            .is_some()
    );
}

// Bytes the cache keeps already, or more bytes than it can ever hold, are not kept again.
#[tokio::test]
async fn refuses_unkeepable() {
    let (_dir, handle) = open();
    publish(&handle, cached(1, 4, 12)).await;
    let again = KeptCopy {
        order: id(7),
        location: location(7, 4),
        ..cached(1, 4, 12)
    };
    assert_eq!(publish(&handle, again).await, Published::Unkept);
    assert_eq!(publish(&handle, cached(2, 13, 12)).await, Published::Unkept);
    assert_eq!(
        totals(&handle).await,
        CacheTotals {
            bytes: 4,
            entries: 1
        }
    );
}

// A member fenced for a deletion keeps no new copy, so its purge leaves nothing behind.
#[tokio::test]
async fn fenced_keeps_nothing() {
    let (_dir, handle) = open();
    let fence = LocalFence {
        deletion: Some([4; 32]),
        closed: true,
        ..LocalFence::default()
    };
    let write = Effect::Storage(StorageEffect::Write {
        key_space: DISTRIBUTION_FENCE_KEYSPACE,
        key: LocalFence::key(id(1)).into(),
        value: fence.to_bytes().unwrap().into(),
        txn_id: None,
    });
    crate::distribution::test_store::send(&handle, write).await;
    let copy = KeptCopy {
        kind: KeptKind::Attachment,
        ..cached(3, 10, 0)
    };
    assert_eq!(publish(&handle, copy).await, Published::Unkept);
    let row = get(&handle, ATTACHMENT_KEYSPACE, attachment_key(id(1), id(3))).await;
    assert_eq!(row, None);
}

// A fill that outlives its member's departure keeps nothing once the record drops the member.
#[tokio::test]
async fn departed_keeps_nothing() {
    let (_dir, handle) = open();
    let copy = attached(&handle, 9).await;
    let set_id = copy.set_id;
    assert_eq!(publish(&handle, copy).await, Published::Unkept);
    let row = get(&handle, ATTACHMENT_KEYSPACE, attachment_key(set_id, id(3))).await;
    assert_eq!(row, None);
}

// A slow copy that ends after its member began to leave is not kept.
#[tokio::test]
async fn leaving_rejects_attachment() {
    use crate::distribution::test_record::{member, realm, record, secret};
    use aruna_core::structs::storage::distribution::snapshot::SignedSnapshot;

    let (_dir, handle) = open();
    let copy = attached(&handle, 2).await;
    let (mut snapshot, _) = record(true);
    snapshot.config.ranges[1].coordinator = member(1);
    snapshot.config.members[1].state = MemberState::Leaving;
    let view = DistributionView {
        head: SignedSnapshot::sign(snapshot, realm(), &secret(1)).unwrap(),
        conflict: None,
    };
    let key = copy.set_id.to_bytes().to_vec();
    let row = view.to_bytes().unwrap();
    aruna_runner::testing::write_value(&handle, DISTRIBUTION_KEYSPACE, key, row).await;
    assert_eq!(publish(&handle, copy).await, Published::Unkept);
}
