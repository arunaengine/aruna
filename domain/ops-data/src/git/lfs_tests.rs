//! Tests LFS object checks call by call.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::testing::{asks_child, auth, child, dataset, node};
use super::*;
use crate::s3::object::lookup::{FoundVersion, VersionLookupError};

fn stored(group_id: Option<Ulid>, holder: NodeId) -> StoredObject {
    StoredObject {
        node_id: holder,
        group_id,
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        version_id: Ulid::from_bytes([3; 16]),
        size: 4,
        sha256: "ab".repeat(32),
        blake3: [1; 32],
        global: None,
    }
}

fn lfs(size: u64) -> LfsObject {
    LfsObject {
        oid: "ab".repeat(32),
        size,
    }
}

/// An inspection on node one stepped to the answer of its location search.
fn inspecting(object: LfsObject) -> InspectObjectOperation {
    let id = dataset().document_id;
    let mut inspect = inspect(Some(node(1)), &auth(), id, &object, Permission::WRITE);
    inspect.step = InspectStep::Locate;
    inspect.document = Some(dataset());
    inspect
}

fn looked_up(found: Result<FoundVersion, VersionLookupError>) -> IoResult {
    child(found)
}

fn purged() -> IoResult {
    looked_up(Err(VersionLookupError::NoSuchVersion))
}

// Content whose version was deleted for good is missing until a newer copy of it is here.
#[test]
fn purged_object_missing() {
    let first = stored(None, node(1));
    let located = || child(Ok::<_, GitError>(Some(stored(None, node(1)))));
    let mut inspect = inspecting(lfs(4));
    assert!(asks_child(&inspect.next(located())));
    assert!(asks_child(&inspect.next(purged())));
    let stale = child(Ok::<_, GitError>(Some(first.clone())));
    assert_eq!(inspect.next(stale), Ok(Next::Done(None)));

    let newer = StoredObject {
        version_id: Ulid::from_bytes([5; 16]),
        ..first
    };
    let mut inspect = inspecting(lfs(4));
    inspect.next(located()).unwrap();
    inspect.next(purged()).unwrap();
    let copy = child(Ok::<_, GitError>(Some(newer.clone())));
    assert!(asks_child(&inspect.next(copy)));
    let held = inspect.next(looked_up(Ok(FoundVersion::default())));
    assert_eq!(held, Ok(Next::Done(Some(newer))));
}

// A push may keep a file whose version was deleted for good, so its hook asks for the record only.
#[test]
fn recorded_object_kept() {
    let found = Some(stored(None, node(1)));
    let mut inspect = inspecting(lfs(4)).recorded();
    let answer = inspect.next(child(Ok::<_, GitError>(found.clone())));
    assert_eq!(answer, Ok(Next::Done(found)));
}

/// An upload on node one stepped to the check of the copy that the index names.
fn uploading() -> UploadObjectOperation {
    let scope = (Some(node(1)), NodeRouting::default());
    let id = dataset().document_id;
    let mut run = upload(scope, &auth(), id, lfs(4), Blob::empty());
    run.step = UploadStep::Copy;
    run.document = Some(dataset());
    run.bucket = Some("bucket".to_string());
    let copy = child(Ok::<_, GitError>(Some(stored(None, node(1)))));
    assert!(asks_child(&run.next(copy)));
    run
}

// The index alone does not end an upload: a version deleted for good is stored again.
#[test]
fn purged_upload_stored() {
    let mut run = uploading();
    assert!(asks_child(&run.next(purged())));
    assert_eq!(run.step, UploadStep::Forget);
    // The copy of an upload that was first is looked at again, not dropped.
    assert!(asks_child(&run.next(child(Ok::<_, GitError>(false)))));
    assert_eq!(run.step, UploadStep::Copy);
    let copy = child(Ok::<_, GitError>(Some(stored(None, node(1)))));
    run.next(copy).unwrap();
    run.next(purged()).unwrap();
    assert!(asks_child(&run.next(child(Ok::<_, GitError>(true)))));
    assert_eq!(run.step, UploadStep::Permit);
    assert!(asks_child(&run.next(child(Ok::<(), GitError>(())))));
    assert_eq!(run.step, UploadStep::Store);
    let held = looked_up(Ok(FoundVersion::default()));
    assert_eq!(uploading().next(held), Ok(Next::Done(())));
    // A failed look is no proof of absence, so the client tries again later.
    let failed = looked_up(Err(VersionLookupError::Failed));
    assert_eq!(uploading().next(failed), Err(GitError::Unavailable));
}

// An object with a malformed id is refused before anything is read.
#[test]
fn invalid_object_refused() {
    let object = LfsObject {
        oid: "x".to_string(),
        size: 1,
    };
    assert_eq!(inspecting(object).first(), Err(GitError::Invalid));
}

// Content no record names is looked up among this node's own copies.
#[test]
fn locate_falls_back() {
    let mut find = locate(&dataset(), &"cd".repeat(32));
    find.first().unwrap();
    let scanned = child(Ok::<_, GitError>(Vec::<GitRecord>::new()));
    assert!(matches!(find.next(scanned), Ok(Next::Call(_))));
    assert!(find.scanned);
    let found = Some(stored(None, node(2)));
    let answer = find.next(child(Ok::<_, GitError>(found.clone())));
    assert_eq!(answer, Ok(Next::Done(found)));
}

// A size other than the recorded one is invalid.
#[test]
fn size_must_match() {
    let mut inspect = inspecting(lfs(9));
    let found = Some(stored(None, node(2)));
    let answer = inspect.next(child(Ok::<_, GitError>(found)));
    assert_eq!(answer, Err(GitError::Invalid));
}

// Without a known group only a read can be decided, by the source node.
#[test]
fn unknown_group_reads() {
    let object = stored(None, node(2));
    let mut write = PermitObjectOperation::new(&auth(), &object, Permission::WRITE);
    assert_eq!(write.first(), Err(GitError::Invalid));
    let mut read = PermitObjectOperation::new(&auth(), &object, Permission::READ);
    read.first().unwrap();
    let refused = BaoReadError::Refused(aruna_core::replication_protocol::BaoReadRefusal::NotFound);
    let answer = read.next(child(Err::<BaoReadOutput, _>(refused)));
    assert_eq!(answer, Err(GitError::NotFound));
}
