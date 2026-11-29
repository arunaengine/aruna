//! Tests the table registration reads step by step: listings, ledger pages, the live namespace
//! check and the rows a purge or a catalog change guards on.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::storage::table_bucket::{RetiredKind, group_key, retirement_key};

fn registration() -> TableBucket {
    TableBucket {
        incarnation: 9,
        created_at_ms: 1,
        created_by: aruna_core::user::id::UserId::default(),
    }
}

fn row(table: &TableBucket) -> Option<Value> {
    Some(table.to_bytes().unwrap().into())
}

fn page(rows: Vec<(Vec<u8>, Vec<u8>)>, next: Option<Vec<u8>>) -> IoResult {
    let rows = rows.into_iter().map(|(k, v)| (k.into(), v.into()));
    IoResult::Page {
        rows: rows.collect(),
        next: next.map(Key::from),
    }
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: std::fmt::Debug + PartialEq + Send + 'static,
    E: std::fmt::Debug + PartialEq + Send + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn entry() -> RetirementEntry {
    RetirementEntry {
        kind: RetiredKind::ReplacedMetadata,
        namespace: "ns".into(),
        table: "t".into(),
        table_uuid: "u".into(),
        metadata_location: "m".into(),
        removed_manifest_lists: vec!["l".into()],
        retired_at_ms: 5,
    }
}

#[test]
fn ledger_names_tables() {
    // Every ledger row key names its table; one that does not fails the page.
    let key = retirement_key(("lake", "ns", "t"), 1, [1; 16]);
    let mut page = LedgerTablesOperation::new("lake", None);
    page.first().unwrap();
    let rows = vec![(Key::from(key), Value::from(Vec::new()))];
    let named = page.next(IoResult::Page { rows, next: None });
    assert_eq!(
        named,
        Ok(Next::Done((vec![("ns".into(), "t".into())], None)))
    );
    let rows = vec![(Key::from(b"lake\0broken".to_vec()), Value::from(Vec::new()))];
    let broken = page.next(IoResult::Page { rows, next: None });
    assert!(
        matches!(broken, Err(ReadTableError::Unreadable(_))),
        "{broken:?}"
    );
}

#[test]
fn cursors_stay_inside() {
    // A cursor that is no hex, or that points into another group's rows, is refused.
    let group = ulid::Ulid(7);
    let inside = hex::encode(group_key(group, "a"));
    assert!(ListTablesOperation::new(Some(group), Some(&inside)).is_ok());
    let other = hex::encode(group_key(ulid::Ulid(8), "a"));
    let refused = |cursor: &str| ListTablesOperation::new(Some(group), Some(cursor)).err();
    assert_eq!(refused(&other), Some(ReadTableError::BadCursor));
    assert_eq!(refused("zz"), Some(ReadTableError::BadCursor));
    assert_eq!(refused("abc"), Some(ReadTableError::BadCursor));
}

#[test]
fn registration_decodes() {
    // The registration row decodes; no row is an ordinary bucket and a bad row fails.
    let mut read = ReadTableOperation::new("lake");
    let call = IoCall::Read(vec![(
        TABLE_BUCKET_KEYSPACE.into(),
        b"lake".to_vec().into(),
    )]);
    assert_eq!(read.first(), Ok(Next::Call(call)));
    let found = read.next(IoResult::Values(vec![row(&registration())]));
    assert_eq!(found, Ok(Next::Done(Some(registration()))));
    assert_eq!(
        read.next(IoResult::Values(vec![None])),
        Ok(Next::Done(None))
    );
    let broken = read.next(IoResult::Values(vec![Some(vec![0xff].into())]));
    assert!(
        matches!(broken, Err(ReadTableError::Conversion(_))),
        "{broken:?}"
    );
}

#[test]
fn group_index_pages() {
    // A group page reads the registrations its index names, skips one deleted meanwhile and
    // keeps only a cursor of the same group.
    let group = ulid::Ulid(7);
    let mut list = ListTablesOperation::new(Some(group), None).unwrap();
    let Ok(Next::Call(IoCall::Page { space, .. })) = list.first() else {
        panic!("a page call")
    };
    assert_eq!(space, TABLE_GROUP_KEYSPACE);
    let index = vec![
        (group_key(group, "a"), vec![]),
        (group_key(group, "b"), vec![]),
    ];
    let next = group_key(group, "b");
    let Ok(Next::Call(IoCall::Read(reads))) = list.next(page(index, Some(next.clone()))) else {
        panic!("a registration read")
    };
    assert_eq!(reads.len(), 2);
    let done = list.next(IoResult::Values(vec![row(&registration()), None]));
    let expected = (vec![("a".into(), registration())], Some(hex::encode(next)));
    assert_eq!(done, Ok(Next::Done(expected)));

    let mut list = ListTablesOperation::new(Some(group), None).unwrap();
    list.first().unwrap();
    let outside = group_key(ulid::Ulid(8), "c");
    let index = vec![(group_key(group, "a"), vec![])];
    list.next(page(index, Some(outside))).unwrap();
    let done = list.next(IoResult::Values(vec![row(&registration())]));
    assert_eq!(
        done,
        Ok(Next::Done((vec![("a".into(), registration())], None)))
    );
}

#[test]
fn empty_pages_end() {
    // An empty index page ends with no rows and no read.
    let mut list = ListTablesOperation::new(Some(ulid::Ulid(7)), None).unwrap();
    list.first().unwrap();
    assert_eq!(
        list.next(page(vec![], None)),
        Ok(Next::Done((vec![], None)))
    );
}

#[test]
fn broken_rows_fail() {
    // A node page fails on a name that is no UTF-8 or a registration that does not decode.
    let mut list = ListTablesOperation::new(None, None).unwrap();
    let Ok(Next::Call(IoCall::Page { space, .. })) = list.first() else {
        panic!("a page call")
    };
    assert_eq!(space, TABLE_BUCKET_KEYSPACE);
    let bytes = registration().to_bytes().unwrap();
    let named = list.next(page(
        vec![(b"a".to_vec(), bytes.clone())],
        Some(b"a".to_vec()),
    ));
    let expected = (vec![("a".into(), registration())], Some(hex::encode(b"a")));
    assert_eq!(named, Ok(Next::Done(expected)));
    let unnamed = list.next(page(vec![(vec![0xff], bytes)], None));
    assert!(
        matches!(unnamed, Err(ReadTableError::Conversion(_))),
        "{unnamed:?}"
    );
    let broken = list.next(page(vec![(b"a".to_vec(), vec![0xff])], None));
    assert!(
        matches!(broken, Err(ReadTableError::Conversion(_))),
        "{broken:?}"
    );
}

#[test]
fn single_rows_read() {
    // The marker and the head row read their one key and answer the row as stored.
    let mut marker = ReadMarkerOperation::new("lake", "ns");
    let key = Key::from(namespace_marker("lake", "ns"));
    let call = IoCall::Read(vec![(TABLE_MARKER_KEYSPACE.into(), key)]);
    assert_eq!(marker.first(), Ok(Next::Call(call)));
    let value = Some(Value::from(vec![1]));
    let answer = marker.next(IoResult::Values(vec![value.clone()]));
    assert_eq!(answer, Ok(Next::Done(value.clone())));

    let mut head = HeadRowOperation::new("lake", "a/b").unwrap();
    let key = Key::from(BlobHeadKey::new("lake", "a/b").to_bytes().unwrap());
    let call = IoCall::Read(vec![(BLOB_HEAD_KEYSPACE.into(), key)]);
    assert_eq!(head.first(), Ok(Next::Call(call)));
    assert_eq!(
        head.next(IoResult::Values(vec![None])),
        Ok(Next::Done(None))
    );
}

fn listed(prefixes: &[&str]) -> IoResult {
    child::<_, ListBucketError>(Ok(ListBucketResult {
        objects: Vec::new(),
        common_prefixes: prefixes.iter().map(|p| p.to_string()).collect(),
        continuation_token: None,
    }))
}

#[test]
fn live_namespaces_found() {
    // An ordinary bucket has no live tables; a table bucket is live once one namespace file is.
    let mut live = LiveTablesOperation::new("lake", ulid::Ulid(7));
    live.first().unwrap();
    assert_eq!(
        live.next(IoResult::Values(vec![None])),
        Ok(Next::Done(false))
    );

    let mut live = LiveTablesOperation::new("lake", ulid::Ulid(7));
    live.first().unwrap();
    let listing = live.next(IoResult::Values(vec![row(&registration())]));
    assert!(matches!(listing, Ok(Next::Call(IoCall::Child(_)))));
    let head = live.next(listed(&["_tables/a/", "_tables/b/"]));
    assert!(matches!(head, Ok(Next::Call(IoCall::Child(_)))));
    let gone = child::<FoundVersion, _>(Err(VersionLookupError::DeleteMarker));
    assert!(matches!(live.next(gone), Ok(Next::Call(_))));
    let found = live.next(child::<_, VersionLookupError>(Ok(FoundVersion::default())));
    assert_eq!(found, Ok(Next::Done(true)));
}

#[test]
fn dead_namespaces_end() {
    // Namespaces whose files are gone leave the bucket without live tables; a lookup fault fails.
    let mut live = LiveTablesOperation::new("lake", ulid::Ulid(7));
    live.first().unwrap();
    live.next(IoResult::Values(vec![row(&registration())]))
        .unwrap();
    live.next(listed(&["_tables/a/"])).unwrap();
    let gone = child::<FoundVersion, _>(Err(VersionLookupError::NoSuchKey));
    assert_eq!(live.next(gone), Ok(Next::Done(false)));

    let mut live = LiveTablesOperation::new("lake", ulid::Ulid(7));
    live.first().unwrap();
    live.next(IoResult::Values(vec![row(&registration())]))
        .unwrap();
    live.next(listed(&["_tables/a/"])).unwrap();
    let fault = child::<FoundVersion, _>(Err(VersionLookupError::Storage(
        StorageError::ReadError("down".into()),
    )));
    let failed = live.next(fault);
    assert!(
        matches!(failed, Err(ReadTableError::Unreadable(_))),
        "{failed:?}"
    );
}

#[test]
fn ledger_pages_decode() {
    // One table's ledger page decodes each row and hands on the next cursor; a short row fails.
    let after = Some(Key::from(vec![1]));
    let mut ledger = RetirementsOperation::new(("lake", "ns", "t"), after.clone());
    let call = IoCall::Page {
        space: TABLE_RETIREMENT_KEYSPACE.into(),
        prefix: table_prefix("lake", "ns", "t").into(),
        after,
        limit: PAGE_ROWS,
    };
    assert_eq!(ledger.first(), Ok(Next::Call(call)));
    let mut stored = entry().to_bytes().unwrap();
    stored.extend_from_slice(&[0; 16]);
    let key = entry().key("lake", [2; 16]);
    let read = ledger.next(page(vec![(key.clone(), stored)], Some(key.clone())));
    let expected = (
        vec![(Key::from(key.clone()), entry())],
        Some(Key::from(key)),
    );
    assert_eq!(read, Ok(Next::Done(expected)));
    let short = ledger.next(page(vec![(vec![1], vec![0; 4])], None));
    assert!(
        matches!(short, Err(ReadTableError::Conversion(_))),
        "{short:?}"
    );
}

#[test]
fn retirements_dropped() {
    // Dropping ledger rows deletes exactly their keys in a write transaction.
    let keys = vec![Key::from(vec![1]), Key::from(vec![2])];
    let mut drop = DropRetirementsOperation::new(keys.clone());
    assert_eq!(drop.transaction(), TransactionMode::Write);
    let space = TABLE_RETIREMENT_KEYSPACE.to_string();
    let rows = keys.into_iter().map(|key| (space.clone(), key)).collect();
    assert_eq!(drop.first(), Ok(Next::Call(IoCall::Delete(rows))));
    assert_eq!(drop.next(IoResult::Done), Ok(Next::Done(())));
}

#[test]
fn listings_read_snapshots() {
    // A listing reads in one snapshot and refuses a registration read of another shape.
    let group = ulid::Ulid(7);
    let mut list = ListTablesOperation::new(Some(group), None).unwrap();
    assert_eq!(list.transaction(), TransactionMode::ReadSnapshot);
    list.first().unwrap();
    let index = vec![
        (group_key(group, "a"), vec![]),
        (group_key(group, "b"), vec![]),
    ];
    list.next(page(index, None)).unwrap();
    assert_eq!(list.step, ListStep::Registrations);
    let short = list.next(IoResult::Values(vec![row(&registration())]));
    assert!(
        matches!(short, Err(ReadTableError::Unreadable(_))),
        "{short:?}"
    );
}
