//! Tests the table catalog changes step by step: a create needs a live namespace and its
//! marker, a drop retires its table, and a namespace drop refuses while a table lives.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;
use aruna_core::errors::StorageError;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::structs::storage::table_bucket::RetiredKind;
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::*;
use crate::s3::object::delete::DeleteObjectInput;
use crate::s3::object::put::{PutObjectConfig, PutObjectInput};

fn ids() -> (RealmId, aruna_core::id::NodeId) {
    let realm = RealmId::from_bytes([1; 32]);
    (realm, iroh::SecretKey::from_bytes(&[2; 32]).public())
}

fn put() -> PutObjectOperation {
    let (realm, node) = ids();
    PutObjectOperation::new(PutObjectConfig {
        user_id: UserId::local(Ulid(5), realm),
        group_id: Ulid(3),
        realm_id: realm,
        node_id: node,
        request: PutObjectInput {
            bucket: "lake".to_string(),
            key: pointer_key("ns", "t"),
            content_length: None,
            body: None,
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: true,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(Ulid(3)),
    })
}

fn delete(key: String) -> DeleteObjectOperation {
    let (realm, node) = ids();
    DeleteObjectOperation::new(DeleteObjectInput {
        bucket: "lake".to_string(),
        key,
        version_id: None,
        group_id: Ulid(3),
        realm_id: realm,
        node_id: node,
        deleted_by: UserId::local(Ulid(5), realm),
    })
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: std::fmt::Debug + PartialEq + Send + 'static,
    E: std::fmt::Debug + PartialEq + Send + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn marker(row: Option<Value>) -> IoResult {
    child(Ok::<_, ReadTableError>(row))
}

fn found(live: bool) -> IoResult {
    match live {
        true => child(Ok::<_, VersionLookupError>(FoundVersion::default())),
        false => child(Err::<FoundVersion, _>(VersionLookupError::NoSuchKey)),
    }
}

fn put_failed(error: PutObjectError) -> IoResult {
    child(Err::<PutObjectResult, _>(error))
}

fn delete_failed(error: DeleteObjectError) -> IoResult {
    child(Err::<DeleteObjectResult, _>(error))
}

fn storage() -> StorageError {
    StorageError::ReadError("down".into())
}

/// A table create past its marker read of `row` and its live namespace check.
fn creating(row: Option<Value>) -> CreateTableOperation {
    let mut create = CreateTableOperation::new(("lake", "ns", "t"), put());
    let read = IoCall::child(ReadMarkerOperation::new("lake", "ns"));
    assert_eq!(create.first(), Ok(Next::Call(read)));
    let lookup = lookup("lake", namespace_key("ns"));
    assert_eq!(create.next(marker(row)), Ok(Next::Call(lookup)));
    assert!(matches!(create.next(found(true)), Ok(Next::Call(_))));
    assert_eq!(create.step, CreateStep::Put);
    create
}

#[test]
fn creates_need_namespaces() {
    // A table goes only into a live namespace; a failed read is no answer of absence.
    let mut create = CreateTableOperation::new(("lake", "ns", "t"), put());
    create.first().unwrap();
    create.next(marker(None)).unwrap();
    assert_eq!(
        create.next(found(false)),
        Err(CatalogError::NoNamespace("ns".into()))
    );
    let mut failed = CreateTableOperation::new(("lake", "ns", "t"), put());
    failed.first().unwrap();
    failed.next(marker(None)).unwrap();
    let down = child(Err::<FoundVersion, _>(VersionLookupError::Storage(
        storage(),
    )));
    assert!(matches!(
        failed.next(down),
        Err(CatalogError::Unreadable(_))
    ));
    let mut unread = CreateTableOperation::new(("lake", "ns", "t"), put());
    unread.first().unwrap();
    let down = child(Err::<Option<Value>, _>(ReadTableError::Unreadable(
        "x".into(),
    )));
    assert!(matches!(
        unread.next(down),
        Err(CatalogError::Unreadable(_))
    ));
}

#[test]
fn creates_fence_markers() {
    // The put is guarded on the marker as read; a taken name or a moved marker refuses it.
    let row = Some(Value::from(vec![7]));
    let mut create = creating(row.clone());
    let fence = marker_fence("lake", "ns", row);
    assert_eq!(fence.guards[0].2, Some(Value::from(vec![7])));
    assert_eq!(
        create.next(put_failed(PutObjectError::ObjectExists)),
        Err(CatalogError::Exists("ns.t".into()))
    );
    for raced in [PutObjectError::FenceTaken, PutObjectError::HeadChanged] {
        assert_eq!(
            creating(None).next(put_failed(raced)),
            Err(CatalogError::Raced)
        );
    }
    let failed = creating(None).next(put_failed(PutObjectError::Unmapped));
    assert_eq!(failed, Err(CatalogError::Put(PutObjectError::Unmapped)));
    assert!(creating(None).next(IoResult::Done).is_err());
    // A namespace create needs no namespace before it.
    let mut namespace = CreateTableOperation::namespace(("lake", "ns"), put());
    namespace.first().unwrap();
    assert!(matches!(namespace.next(marker(None)), Ok(Next::Call(_))));
    assert_eq!(namespace.step, CreateStep::Put);
    assert_eq!(
        namespace.next(put_failed(PutObjectError::ObjectExists)),
        Err(CatalogError::Exists("namespace ns".into()))
    );
}

fn entry() -> RetirementEntry {
    RetirementEntry {
        kind: RetiredKind::DroppedTable,
        namespace: "ns".into(),
        table: "t".into(),
        table_uuid: "u".into(),
        metadata_location: "m".into(),
        removed_manifest_lists: Vec::new(),
        retired_at_ms: 5,
    }
}

#[test]
fn drops_retire_tables() {
    // The pointer is covered with the retirement row; a moved pointer races, a fault stays.
    let dropping = || {
        let mut drop = DropTableOperation::new("lake", entry(), delete(pointer_key("ns", "t")));
        drop.stamp(9);
        assert!(matches!(drop.first(), Ok(Next::Call(IoCall::Child(_)))));
        drop
    };
    let done = DeleteObjectResult {
        version_id: Ulid(4),
        delete_marker: true,
    };
    let answered = child(Ok::<_, DeleteObjectError>(done.clone()));
    assert_eq!(dropping().next(answered), Ok(Next::Done(done)));
    for raced in [
        DeleteObjectError::FenceTaken,
        DeleteObjectError::VersionChanged,
    ] {
        assert_eq!(
            dropping().next(delete_failed(raced)),
            Err(CatalogError::Raced)
        );
    }
    let failed = dropping().next(delete_failed(DeleteObjectError::InvalidOperationState));
    assert!(matches!(failed, Err(CatalogError::Delete(_))));
    let mut twice = dropping();
    assert!(matches!(twice.first(), Err(CatalogError::Unreadable(_))));
}

fn listed(prefixes: &[&str], more: bool) -> IoResult {
    let token = more.then(|| ListContinuationToken {
        last_key: vec![1],
        last_common_prefix: None,
    });
    child(Ok::<_, ListBucketError>(ListBucketResult {
        objects: Vec::new(),
        common_prefixes: prefixes.iter().map(|prefix| prefix.to_string()).collect(),
        continuation_token: token,
    }))
}

/// A namespace drop past its marker read, at its first listing.
fn dropping() -> DropNamespaceOperation {
    let delete = delete(namespace_key("ns"));
    let mut drop = DropNamespaceOperation::new(("lake", Ulid(3)), "ns", delete);
    drop.first().unwrap();
    assert!(matches!(drop.next(marker(None)), Ok(Next::Call(_))));
    assert_eq!(drop.step, DropStep::List);
    drop
}

#[test]
fn namespace_drops_wait() {
    // Every listed page is read, only valid table names are checked, and a live table
    // refuses the drop.
    let mut drop = dropping();
    assert!(matches!(drop.next(listed(&["_tables/ns/a/"], true)), Ok(_)));
    assert_eq!(drop.step, DropStep::List);
    let pointer = lookup("lake", pointer_key("ns", "b"));
    let page = listed(&["_tables/ns/b/", "_tables/ns/Bad/"], false);
    assert_eq!(drop.next(page), Ok(Next::Call(pointer)));
    assert!(matches!(drop.next(found(false)), Ok(Next::Call(_))));
    assert_eq!(drop.step, DropStep::Pointer("a".into()));
    assert_eq!(
        drop.next(found(true)),
        Err(CatalogError::NotEmpty {
            namespace: "ns".into(),
            table: "a".into(),
        })
    );
}

#[test]
fn namespace_drops_fence() {
    // An empty namespace is deleted under its marker; a table created meanwhile races it.
    let mut drop = dropping();
    assert!(matches!(drop.next(listed(&[], false)), Ok(Next::Call(_))));
    assert_eq!(drop.step, DropStep::Delete);
    let raced = drop.next(delete_failed(DeleteObjectError::FenceTaken));
    assert_eq!(raced, Err(CatalogError::Raced));
    let mut failed = dropping();
    let down = child(Err::<ListBucketResult, _>(
        ListBucketError::ListObjectsFailed,
    ));
    assert!(matches!(
        failed.next(down),
        Err(CatalogError::Unreadable(_))
    ));
}
