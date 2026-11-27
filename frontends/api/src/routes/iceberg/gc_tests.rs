//! Tests which table file versions a collection takes: only unkept versions past the grace,
//! never the current pointer head, even when it is a delete marker.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::{Duration, SystemTime};

use aruna_core::structs::storage::listing::ListVersionsItem;
use aruna_core::structs::storage::table_bucket::{RetiredKind, RetirementEntry};
use aruna_core::types::Key;
use ulid::Ulid;

use super::*;

const POINTER: &str = "_tables/ns/t/pointer.json";
const ROOT: &str = "_tables/ns/t/0198a5b2-7c1e-7000-8000-000000000001/";
const HOUR: u64 = 60 * 60 * 1000;

fn version(key: &str, id: u8, latest: bool, age_ms: u64, now: u64) -> ListVersionsItem {
    ListVersionsItem::Version {
        key: key.to_string(),
        version_id: Ulid::from_bytes([id; 16]),
        is_latest: latest,
        location: None,
        source_metadata: None,
        created_at: SystemTime::UNIX_EPOCH + Duration::from_millis(now - age_ms),
        link: None,
    }
}

fn marker(key: &str, id: u8, age_ms: u64, now: u64) -> ListVersionsItem {
    ListVersionsItem::DeleteMarker {
        key: key.to_string(),
        version_id: Ulid::from_bytes([id; 16]),
        is_latest: true,
        created_at: SystemTime::UNIX_EPOCH + Duration::from_millis(now - age_ms),
    }
}

fn keys(candidates: &[MembershipQuery]) -> Vec<&str> {
    candidates.iter().map(|query| query.key.as_str()).collect()
}

#[test]
fn takes_old_orphans() {
    // Old unreferenced files go; the live metadata stays however old, young files stay, and
    // so does everything below a dropped root still in grace.
    let now = 1_000 * HOUR;
    let live = format!("{ROOT}metadata/00001-a.metadata.json");
    let orphan = format!("{ROOT}data/orphan.parquet");
    let fresh = format!("{ROOT}data/fresh.parquet");
    let old_root = "_tables/ns/t/0198a5b2-7c1e-7000-8000-000000000002/";
    let dropped = format!("{old_root}data/a.parquet");
    let protected = BTreeSet::from([live.clone()]);
    let roots = vec![old_root.to_string()];
    let kept = Kept {
        pointer: POINTER,
        protected: &protected,
        roots: &roots,
    };
    let items = vec![
        version(&live, 1, true, 500 * HOUR, now),
        version(&orphan, 2, true, 100 * HOUR, now),
        version(&fresh, 3, true, HOUR, now),
        version(&dropped, 4, true, 100 * HOUR, now),
    ];
    let (candidates, retained) = select(items, &kept, (72 * HOUR, now));
    assert_eq!(keys(&candidates), [orphan.as_str()]);
    assert_eq!(retained, 3);
}

#[test]
fn keeps_pointer_head() {
    // A dropped table's delete marker stays while older pointer versions go, so an older
    // pointer a release pins is never promoted back to the head.
    let now = 1_000 * HOUR;
    let protected = BTreeSet::new();
    let kept = Kept {
        pointer: POINTER,
        protected: &protected,
        roots: &[],
    };
    let items = vec![
        marker(POINTER, 9, 200 * HOUR, now),
        version(POINTER, 8, false, 300 * HOUR, now),
        version(POINTER, 7, false, HOUR, now),
    ];
    let (candidates, retained) = select(items, &kept, (72 * HOUR, now));
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].version_id, Ulid::from_bytes([8; 16]));
    assert_eq!(retained, 2);
}

fn entry(
    kind: RetiredKind,
    table: &str,
    retired_at_ms: u64,
    purge: bool,
) -> (Key, aruna_core::types::Value) {
    let entry = RetirementEntry {
        kind,
        namespace: "ns".to_string(),
        table: table.to_string(),
        table_uuid: "0198a5b2-7c1e-7000-8000-000000000002".to_string(),
        metadata_location: format!("s3://lake/{ROOT}metadata/00000-old.metadata.json"),
        removed_manifest_lists: vec![format!("s3://lake/{ROOT}metadata/snap-1.avro")],
        purge_requested: purge,
        retired_at_ms,
    };
    let key = entry.key("lake", [retired_at_ms as u8; 16]);
    let row = [entry.to_bytes().unwrap(), vec![0; 16]].concat();
    (key.into(), row.into())
}

#[test]
fn grace_from_retirement() {
    // An idle table's metadata uploaded long ago and replaced an hour ago stays for the whole
    // grace from its replacement; its version's age alone would have let it go at once.
    let now = 1_000 * HOUR;
    let rows = vec![entry(RetiredKind::ReplacedMetadata, "t", now - HOUR, false)];
    let ledger = ledger(rows, ("ns", "t"), (72 * HOUR, now));
    let old = format!("s3://lake/{ROOT}metadata/00000-old.metadata.json");
    assert_eq!(ledger.metadata, [old]);
    assert_eq!(ledger.lists.len(), 1);
    assert!(ledger.matured.is_empty());
    let key = format!("{ROOT}metadata/00000-old.metadata.json");
    let protected = BTreeSet::from([key.clone()]);
    let kept = Kept {
        pointer: POINTER,
        protected: &protected,
        roots: &[],
    };
    let (candidates, retained) = select(
        vec![version(&key, 1, true, 500 * HOUR, now)],
        &kept,
        (72 * HOUR, now),
    );
    assert!(candidates.is_empty());
    assert_eq!(retained, 1);
}

#[test]
fn drops_wait_grace() {
    // A drop keeps its whole incarnation for the grace, also with a requested purge; matured
    // entries are handed back for removal, and other tables' entries are left alone.
    let now = 1_000 * HOUR;
    let rows = vec![
        entry(RetiredKind::DroppedTable, "t", now - HOUR, true),
        entry(RetiredKind::DroppedTable, "t", now - 100 * HOUR, true),
        entry(RetiredKind::ReplacedMetadata, "t", now - 100 * HOUR, false),
        entry(RetiredKind::DroppedTable, "other", now - HOUR, false),
        (
            Key::from(b"unreadable".to_vec()),
            aruna_core::types::Value::from(vec![0xFF; 3]),
        ),
    ];
    let ledger = ledger(rows, ("ns", "t"), (72 * HOUR, now));
    assert_eq!(
        ledger.roots,
        ["_tables/ns/t/0198a5b2-7c1e-7000-8000-000000000002/"]
    );
    assert_eq!(ledger.matured.len(), 2);
    assert!(ledger.metadata.is_empty());
}
