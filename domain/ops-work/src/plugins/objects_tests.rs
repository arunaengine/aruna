//! Tests resolving plugin object paths and readable versions as calls and results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::ChildOutcome;

use super::*;
use crate::plugins::work::tests::sample_install;

fn realm() -> RealmId {
    RealmId::from_bytes([1u8; 32])
}

fn install() -> PluginInstall {
    sample_install(Ulid::from_parts(1, 1))
}

fn object(path: &str) -> LocalObject {
    let install = install();
    LocalObject::new((realm(), install.receiver), &install, path)
}

fn data_path(rest: &str) -> String {
    let install = install();
    format!(
        "/{}/g/{}/data/{}/{rest}",
        realm(),
        install.group_id,
        install.receiver
    )
}

fn kind_of<T: std::fmt::Debug>(result: Result<T, CallError>) -> ErrorKind {
    result.unwrap_err().0.kind
}

fn child<T>(value: T) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(Ok::<T, String>(value)))
}

#[test]
fn resolves_local_object() {
    let mut local = object(&data_path("bucket/dir/key"));
    assert!(matches!(local.first(), Ok(Next::Call(IoCall::Child(_)))));
    let expected = ("bucket".to_string(), "dir/key".to_string());
    assert_eq!(local.next(child(true)), Ok(Next::Done(expected)));
}

#[test]
fn refuses_foreign_paths() {
    assert_eq!(kind_of(object("/other").first()), ErrorKind::Invalid);
    let other = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let install = install();
    let path = format!("/{}/g/{}/data/{other}/b/k", realm(), install.group_id);
    assert_eq!(kind_of(object(&path).first()), ErrorKind::Unavailable);
    let mut local = object(&data_path("bucket/key"));
    local.first().unwrap();
    assert_eq!(kind_of(local.next(child(false))), ErrorKind::NotFound);
    let mut failed = object(&data_path("bucket/key"));
    failed.first().unwrap();
    let down = IoResult::Child(ChildOutcome::new(Err::<bool, _>("down".to_string())));
    assert_eq!(kind_of(failed.next(down)), ErrorKind::Unavailable);
}

// A storage that fails may answer later. A record nobody can read never does.
#[tokio::test]
async fn bucket_read_error() {
    use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
    use aruna_runner::driver::drive;
    use aruna_test_harness::metadata::refusing;
    use aruna_test_harness::plugins::{node_context, rows::Txn};
    let failing = node_context(|storage| refusing(storage, S3_BUCKET_KEYSPACE));
    let down = drive(object(&data_path("lab/key")), &failing).await;
    assert_eq!(kind_of(down), ErrorKind::Unavailable);
    let ctx = node_context(|storage| storage);
    let bad = vec![(b"broken".to_vec(), vec![0xff, 0x00, 0x01])];
    Txn::direct(&ctx)
        .write(S3_BUCKET_KEYSPACE, bad)
        .await
        .unwrap();
    for bucket in ["broken", "absent"] {
        let gone = drive(object(&data_path(&format!("{bucket}/key"))), &ctx).await;
        assert_eq!(kind_of(gone), ErrorKind::NotFound, "{bucket}");
    }
}

#[test]
fn unmarked_version_passes() {
    let version = Ulid::from_parts(5, 5);
    let mut read = Unmarked::new(("b", "k"), None);
    assert!(matches!(read.first(), Ok(Next::Call(IoCall::Child(_)))));
    let marks = read.next(child::<Option<Ulid>>(Some(version)));
    assert!(matches!(marks, Ok(Next::Call(IoCall::Child(_)))));
    let clean = IoResult::Child(ChildOutcome::new(Ok::<bool, StoreError>(false)));
    assert_eq!(read.next(clean), Ok(Next::Done(Some(version))));
}

#[test]
fn marked_version_refused() {
    let mut read = Unmarked::new(("b", "k"), None);
    read.next(child::<Option<Ulid>>(Some(Ulid::from_parts(5, 5))))
        .unwrap();
    let marked = IoResult::Child(ChildOutcome::new(Ok::<bool, StoreError>(true)));
    assert_eq!(kind_of(read.next(marked)), ErrorKind::Denied);
}

#[test]
fn missing_object_empty() {
    let mut read = Unmarked::new(("b", "k"), None);
    let none = read.next(child::<Option<Ulid>>(None));
    assert_eq!(none, Ok(Next::Done(None)));
    let mut failed = Unmarked::new(("b", "k"), None);
    let down = IoResult::Child(ChildOutcome::new(Err::<Option<Ulid>, _>(
        "down".to_string(),
    )));
    assert_eq!(kind_of(failed.next(down)), ErrorKind::Unavailable);
}

#[test]
fn read_shows_size() {
    // A run record of a read shows how many bytes came back, never the bytes.
    let install = install();
    let scope = RunScope {
        realm_id: realm(),
        local: install.receiver,
        run: aruna_test_harness::plugins::queued(install.install_id, 1),
    };
    let mut read = ReadObject::new(&scope, &data_path("in/a.txt"), None, 64);
    read.phase = ReadPhase::Collect;
    let collected = BlobEvent::StreamCollected {
        bytes: Ok(b"object body".to_vec()),
    };
    let answer = read.next(IoResult::Event(Box::new(Event::blob(collected))));
    let Ok(Next::Done(bytes)) = answer else {
        panic!("the collected bytes answer the read");
    };
    assert_eq!(bytes.0, b"object body");
    let outcome = ChildOutcome::new(Ok::<_, CallError>(bytes));
    assert_eq!(format!("{outcome:?}"), "Ok(11 bytes)");
}
