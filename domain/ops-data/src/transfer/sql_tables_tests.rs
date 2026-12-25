//! Tests the table admission of a statement step by step: Iceberg tables pass through, a key
//! or a listed prefix is authorized file by file, and odd sources refuse before any worker.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::structs::storage::distribution::{DistributionBinding, DistributionRevision};
use aruna_core::user::id::UserId;
use ulid::Ulid;

use super::super::readable::tests::{child, info};
use super::*;
use crate::s3::object::list::ListedObject;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn operation(tables: Vec<(&str, TableInput)>) -> AdmitTablesOperation {
    let auth = AuthContext::new(UserId::local(Ulid(5), realm()), realm());
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let tables = tables
        .into_iter()
        .map(|(alias, input)| (alias.to_string(), input));
    let mut admit = AdmitTablesOperation::new(&auth, (realm(), node), "data", tables.collect());
    let read = IoCall::child(ReadableBucketOperation::new("data"));
    assert_eq!(admit.first(), Ok(Next::Call(read)));
    admit
}

fn bucket() -> IoResult {
    child(Ok::<_, ReadableError>((info(), 9u128)))
}

fn allowed() -> IoResult {
    child(Ok::<(), AuthorizeError>(()))
}

fn object(key: &str) -> ListedObject {
    ListedObject {
        head: BlobHeadKey {
            bucket: "data".to_string(),
            key: key.to_string(),
        },
        version_id: Ulid(4),
        location: None,
        source_metadata: None,
        referenced: false,
        kind: None,
        source_path: None,
        connector_id: None,
        origin_node_id: None,
        last_refresh: None,
        version_created_at: None,
        link: None,
    }
}

fn page(keys: &[&str], more: bool) -> IoResult {
    let token = more.then(|| ListContinuationToken {
        last_key: vec![1],
        last_common_prefix: None,
    });
    child(Ok::<_, ListBucketError>(ListBucketResult {
        objects: keys.iter().map(|key| object(key)).collect(),
        common_prefixes: Vec::new(),
        continuation_token: token,
    }))
}

fn key(key: &str) -> TableInput {
    TableInput::Key {
        key: key.to_string(),
        version_id: None,
    }
}

fn prefix(prefix: &str) -> TableInput {
    TableInput::Prefix {
        prefix: prefix.to_string(),
        format: FileFormat::Csv,
    }
}

#[test]
fn tables_keep_order() {
    // An Iceberg table reaches its root, a key reaches itself once the caller may read it.
    let iceberg = TableInput::Iceberg {
        input: IcebergInput {
            bucket: "data".to_string(),
            metadata_location: "s3://data/m.json".to_string(),
            snapshot_id: None,
        },
        root: "_tables/ns/t/u/".to_string(),
    };
    let mut admit = operation(vec![("a", iceberg), ("b", key("runs/b.csv.gz"))]);
    assert!(matches!(
        admit.next(bucket()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(admit.step, Step::Allow);
    let Ok(Next::Done(admitted)) = admit.next(allowed()) else {
        panic!("both tables are admitted");
    };
    let reach = [
        ReadReach::Folder("_tables/ns/t/u/".into()),
        ReadReach::File("runs/b.csv.gz".into()),
    ];
    assert_eq!(admitted.keys, reach);
    assert_eq!(admitted.incarnation, 9);
    let aliases: Vec<_> = admitted
        .tables
        .iter()
        .map(|table| table.alias.as_str())
        .collect();
    assert_eq!(aliases, ["a", "b"]);
    assert_eq!(
        admitted.tables[1].files[0].compression,
        FileCompression::Gzip
    );
}

#[test]
fn prefixes_list_fully() {
    // Every page is listed before any file is authorized; each file is then authorized.
    let mut admit = operation(vec![("t", prefix("runs/"))]);
    admit.next(bucket()).unwrap();
    assert_eq!(admit.step, Step::List);
    admit.next(page(&["runs/a.csv"], true)).unwrap();
    assert_eq!(admit.step, Step::List);
    admit.next(page(&["runs/b.csv"], false)).unwrap();
    assert_eq!(admit.step, Step::Allow);
    admit.next(allowed()).unwrap();
    let Ok(Next::Done(admitted)) = admit.next(allowed()) else {
        panic!("both files are admitted");
    };
    assert_eq!(admitted.tables[0].files.len(), 2);
    let denied = {
        let mut admit = operation(vec![("t", prefix("runs/"))]);
        admit.next(bucket()).unwrap();
        admit.next(page(&["runs/a.csv"], false)).unwrap();
        admit.next(child(Err::<(), _>(AuthorizeError::PermissionDenied)))
    };
    let expected = AdmitTablesError::Authorize(AuthorizeError::PermissionDenied);
    assert_eq!(denied, Err(expected));
}

#[test]
fn skips_directory_markers() {
    use aruna_core::structs::execution::source_access::SourceMetadata;

    let check = |size| {
        let mut admit = operation(vec![("t", prefix("runs/"))]);
        admit.next(bucket()).unwrap();
        let mut marker = object("runs/");
        marker.source_metadata = Some(SourceMetadata {
            content_length: size,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        });
        let turn = admit.next(child(Ok::<_, ListBucketError>(ListBucketResult {
            objects: vec![marker, object("runs/a.csv.gz")],
            common_prefixes: Vec::new(),
            continuation_token: None,
        })));
        (admit, turn)
    };
    let (mut admit, turn) = check(0);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let Ok(Next::Done(admitted)) = admit.next(allowed()) else {
        panic!("only the real file requires authorization");
    };
    assert_eq!(admitted.keys, [ReadReach::File("runs/a.csv.gz".into())]);
    assert_eq!(
        admitted.tables[0].files[0].compression,
        FileCompression::Gzip
    );
    let (_, turn) = check(1);
    assert!(matches!(turn, Err(AdmitTablesError::Invalid(_))));
}

#[test]
fn odd_sources_refused() {
    // An empty prefix, mixed compressions, a bad key or an unknown format refuse.
    let mut empty = operation(vec![("t", prefix("runs/"))]);
    empty.next(bucket()).unwrap();
    assert!(matches!(
        empty.next(page(&[], false)),
        Err(AdmitTablesError::Invalid(_))
    ));
    let mut mixed = operation(vec![("t", prefix("runs/"))]);
    mixed.next(bucket()).unwrap();
    let turn = mixed.next(page(&["runs/a.csv", "runs/b.csv.gz"], false));
    assert!(matches!(turn, Err(AdmitTablesError::Invalid(_))));
    for name in ["../a.csv", "runs/a.txt"] {
        let mut odd = operation(vec![("t", key(name))]);
        assert!(matches!(
            odd.next(bucket()),
            Err(AdmitTablesError::Invalid(_))
        ));
    }
    let mut locked = operation(vec![("t", key("a.csv"))]);
    let refused = child(Err::<(BucketInfo, u128), _>(ReadableError::Locked));
    assert_eq!(
        locked.next(refused),
        Err(AdmitTablesError::Bucket(ReadableError::Locked))
    );
}

#[test]
fn many_tables_iterate() {
    // Resolved Iceberg tables need no read, so a long run of them is taken in one turn without
    // nesting calls; a bucket the caller read already is not read again.
    let auth = AuthContext::new(UserId::local(Ulid(5), realm()), realm());
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let iceberg = |n: usize| TableInput::Iceberg {
        input: IcebergInput {
            bucket: "data".to_string(),
            metadata_location: format!("s3://data/{n}.json"),
            snapshot_id: None,
        },
        root: format!("_tables/ns/t{n}/u/"),
    };
    let tables = (0..100_000)
        .map(|n| (format!("t{n:06}"), iceberg(n)))
        .collect();
    let mut admit =
        AdmitTablesOperation::new(&auth, (realm(), node), "data", tables).with_scope((info(), 9));
    let Ok(Next::Done(admitted)) = admit.first() else {
        panic!("every table is admitted without a read");
    };
    assert_eq!((admitted.tables.len(), admitted.incarnation), (100_000, 9));
}

// A listing here shows only the keys this member holds, so a folder of a distributed bucket is
// refused; a named file is read wherever it lies.
#[test]
fn distributed_folder_refused() {
    let distributed = || {
        let mut info = info();
        info.distribution = Some(DistributionBinding {
            set_id: Ulid(1),
            member_id: Ulid(2),
            incarnation: 9,
            revision: DistributionRevision::default(),
        });
        child(Ok::<_, ReadableError>((info, 9u128)))
    };
    let mut folder = operation(vec![("t", prefix("runs/"))]);
    let refused = folder.next(distributed());
    assert!(refused.is_err(), "{refused:?}");

    let mut file = operation(vec![("t", key("runs/a.csv"))]);
    file.next(distributed()).unwrap();
    assert!(matches!(file.next(allowed()), Ok(Next::Done(_))));
}
