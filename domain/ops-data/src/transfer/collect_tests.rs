//! Tests which table file versions a collection takes: only unkept versions past the grace,
//! never the current pointer head, even when it is a delete marker.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::time::{Duration, SystemTime};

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
    let Selection {
        candidates,
        retained,
    } = select(
        items,
        &kept,
        Grace {
            grace_ms: 72 * HOUR,
            now_ms: now,
        },
    );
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
    let Selection {
        candidates,
        retained,
    } = select(
        items,
        &kept,
        Grace {
            grace_ms: 72 * HOUR,
            now_ms: now,
        },
    );
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].version_id, Ulid::from_bytes([8; 16]));
    assert_eq!(retained, 2);
}

fn entry(kind: RetiredKind, table: &str, retired_at_ms: u64) -> (Key, RetirementEntry) {
    let entry = RetirementEntry {
        kind,
        namespace: "ns".to_string(),
        table: table.to_string(),
        table_uuid: "0198a5b2-7c1e-7000-8000-000000000002".to_string(),
        metadata_location: format!("s3://lake/{ROOT}metadata/00000-old.metadata.json"),
        removed_manifest_lists: vec![format!("s3://lake/{ROOT}metadata/snap-1.avro")],
        retired_at_ms,
    };
    (entry.key("lake", [retired_at_ms as u8; 16]).into(), entry)
}

#[test]
fn grace_from_retirement() {
    // An idle table's metadata uploaded long ago and replaced an hour ago stays for the whole
    // grace from its replacement; its version's age alone would have let it go at once.
    let now = 1_000 * HOUR;
    let mut ledger = Ledger::default();
    ledger.add(
        vec![entry(RetiredKind::ReplacedMetadata, "t", now - HOUR)],
        Grace {
            grace_ms: 72 * HOUR,
            now_ms: now,
        },
    );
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
    let Selection {
        candidates,
        retained,
    } = select(
        vec![version(&key, 1, true, 500 * HOUR, now)],
        &kept,
        Grace {
            grace_ms: 72 * HOUR,
            now_ms: now,
        },
    );
    assert!(candidates.is_empty());
    assert_eq!(retained, 1);
}

#[test]
fn drops_wait_grace() {
    // A drop keeps its whole incarnation for the grace; matured entries are handed back for
    // removal.
    let now = 1_000 * HOUR;
    let rows = vec![
        entry(RetiredKind::DroppedTable, "t", now - HOUR),
        entry(RetiredKind::DroppedTable, "t", now - 100 * HOUR),
        entry(RetiredKind::ReplacedMetadata, "t", now - 100 * HOUR),
    ];
    let mut ledger = Ledger::default();
    ledger.add(
        rows,
        Grace {
            grace_ms: 72 * HOUR,
            now_ms: now,
        },
    );
    assert_eq!(
        ledger.roots,
        ["_tables/ns/t/0198a5b2-7c1e-7000-8000-000000000002/"]
    );
    assert_eq!(ledger.matured.len(), 2);
    assert!(ledger.metadata.is_empty());
}

#[test]
fn unreadable_rows_fail() {
    // A ledger row that does not decode fails the page instead of being skipped, so a
    // collection never removes an entry it could not read.
    let mut page = RetirementsOperation::new(("lake", "ns", "t"), None);
    page.first().unwrap();
    let rows = vec![(
        Key::from(b"lake\0ns\0t\0x".to_vec()),
        Value::from(vec![0xFF; 3]),
    )];
    let turn = page.next(IoResult::Page { rows, next: None });
    assert!(
        matches!(turn, Err(ReadTableError::Conversion(_))),
        "{turn:?}"
    );
}

fn answer<T, E>(result: Result<T, E>) -> IoResult
where
    T: std::fmt::Debug + PartialEq + Send + 'static,
    E: std::fmt::Debug + PartialEq + Send + 'static,
{
    IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
}

fn collection() -> CollectTableOperation {
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let collect = CollectTable {
        namespace: "ns".into(),
        table: "t".into(),
        grace_ms: 0,
        ids: (RealmId::from_bytes([1; 32]), node),
    };
    let scope = crate::s3::bucket::commit::tests::scope();
    let mut operation = CollectTableOperation::new(scope, collect);
    operation.stamp(10 * HOUR);
    operation
}

/// Steps a collection of a dropped table past its gone pointer and empty ledger.
fn listing(operation: &mut CollectTableOperation) {
    let child = |turn: &Turn| matches!(turn, Ok(Next::Call(IoCall::Child(_))));
    assert!(child(&operation.first()));
    let head = operation.next(answer::<Option<Value>, ReadTableError>(Ok(None)));
    assert!(child(&head));
    let gone = answer::<GetObjectResult, _>(Err(GetObjectError::NoSuchKey));
    assert!(child(&operation.next(gone)));
    let ledger = answer::<LedgerPage, ReadTableError>(Ok((Vec::new(), None)));
    assert!(child(&operation.next(ledger)));
}

fn listed(items: Vec<ListVersionsItem>) -> IoResult {
    answer::<_, ListVersionsError>(Ok(ListVersionsResult {
        items,
        common_prefixes: Vec::new(),
        is_truncated: false,
        next_key_marker: None,
        next_version_marker: None,
    }))
}

fn purged(outcome: PurgeOutcome) -> IoResult {
    let query = MembershipQuery {
        key: "_tables/ns/t/data/a.parquet".into(),
        version_id: Ulid::from_bytes([1; 16]),
    };
    answer::<_, PurgeVersionsError>(Ok(vec![(query, outcome)]))
}

fn files() -> Vec<ListVersionsItem> {
    let now = 10 * HOUR;
    vec![
        version("_tables/ns/t/data/a.parquet", 1, true, 5 * HOUR, now),
        version("_tables/ns/t/data/b.parquet", 2, true, 0, now),
    ]
}

#[test]
fn dropped_tables_purged() {
    // A dropped table loses its old files, keeps its young ones and then drops matured rows.
    let mut operation = collection();
    listing(&mut operation);
    let purge = operation.next(listed(files()));
    assert!(matches!(purge, Ok(Next::Call(IoCall::Child(_)))));
    let drop = operation.next(purged(PurgeOutcome::Purged));
    assert!(matches!(drop, Ok(Next::Call(IoCall::Child(_)))));
    let report = CollectReport {
        purged: 1,
        pinned: 0,
        retained: 1,
    };
    let done = operation.next(answer::<(), ReadTableError>(Ok(())));
    assert_eq!(done, Ok(Next::Done(report)));
}

#[test]
fn raced_purges_fail() {
    // A commit that moved the pointer head after the plan fails the pass, so it runs again.
    let mut operation = collection();
    listing(&mut operation);
    operation.next(listed(files())).unwrap();
    let raced = purged(PurgeOutcome::Failed(DeleteObjectError::FenceTaken));
    assert_eq!(operation.next(raced), Err(CollectError::Raced));
}

#[test]
fn pointer_outages_retry() {
    // A failed pointer read is retryable and never taken for a dropped table.
    let mut operation = collection();
    operation.first().unwrap();
    operation
        .next(answer::<Option<Value>, ReadTableError>(Ok(None)))
        .unwrap();
    let down =
        GetObjectError::StorageError(aruna_core::errors::StorageError::ReadError("down".into()));
    let failed = operation.next(answer::<GetObjectResult, _>(Err(down)));
    assert!(matches!(failed, Err(CollectError::Retry(_))), "{failed:?}");
}

fn page(items: Vec<ListVersionsItem>, after: Option<(&str, u8)>) -> IoResult {
    answer::<_, ListVersionsError>(Ok(ListVersionsResult {
        items,
        common_prefixes: Vec::new(),
        is_truncated: after.is_some(),
        next_key_marker: after.map(|(key, _)| key.to_string()),
        next_version_marker: after.map(|(_, id)| Ulid::from_bytes([id; 16])),
    }))
}

#[test]
fn boundary_versions_wait() {
    // The page that ends on an old version lists the next page before it purges, so that
    // version still marks where the listing goes on.
    let now = 10 * HOUR;
    let key = "_tables/ns/t/data/a.parquet";
    let mut operation = collection();
    listing(&mut operation);
    let first = vec![version(key, 2, false, 5 * HOUR, now)];
    let listed = operation.next(page(first, Some((key, 2))));
    assert!(matches!(listed, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.step, Step::Versions);
    let second = vec![version(key, 1, false, 5 * HOUR, now)];
    operation.next(page(second, None)).unwrap();
    assert_eq!(operation.step, Step::Purge);
    assert_eq!(keys(&operation.held), [key]);
    operation.next(purged(PurgeOutcome::Purged)).unwrap();
    assert_eq!(operation.step, Step::Purge);
    operation.next(purged(PurgeOutcome::Purged)).unwrap();
    assert_eq!(operation.step, Step::Drop);
}

#[test]
fn failed_deletes_stop() {
    // A delete that failed ends the pass at once, before the matured ledger rows go, and is
    // never counted as a version that stays; no delete of the page runs after it.
    let mut operation = collection();
    listing(&mut operation);
    let purge = operation.next(listed(files()));
    assert!(format!("{purge:?}").contains("stops: true"), "{purge:?}");
    let failed = purged(PurgeOutcome::Failed(
        DeleteObjectError::InvalidOperationState,
    ));
    assert!(matches!(
        operation.next(failed),
        Err(CollectError::Retry(_))
    ));
    assert_eq!(operation.report.retained, 1);
}

#[test]
fn endless_grace_keeps() {
    // A grace as long as time keeps every file instead of wrapping to a past deadline.
    let now = 10 * HOUR;
    let protected = BTreeSet::new();
    let kept = Kept {
        pointer: POINTER,
        protected: &protected,
        roots: &[],
    };
    let items = vec![version(
        "_tables/ns/t/data/a.parquet",
        1,
        false,
        5 * HOUR,
        now,
    )];
    let grace = Grace {
        grace_ms: u64::MAX,
        now_ms: now,
    };
    let selection = select(items, &kept, grace);
    assert!(selection.candidates.is_empty());
    assert_eq!(selection.retained, 1);
}
