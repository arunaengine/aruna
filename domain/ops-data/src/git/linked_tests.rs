//! Tests finding the exact objects of a metadata graph call by call.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::calls::ChildOutcome;
use aruna_core::events::{Event, GroupEvent, GroupResult};
use ulid::Ulid;

use super::super::testing::{asks_child, auth, child, dataset, node, object, realm};
use super::*;

fn ids() -> NodeRealm {
    Some((node(1), realm()))
}

fn arn(holder: NodeId) -> VersionedObjectArn {
    VersionedObjectArn::new(realm(), holder, "bucket", "key", Ulid::from(3)).unwrap()
}

fn metadata(hashes: HashMap<String, Vec<u8>>) -> IoResult {
    child(Ok::<_, BaoReadError>(BaoReadOutput::Metadata {
        size: 4,
        blake3: [1; 32],
        etag: None,
        hashes,
        policies: Vec::new(),
    }))
}

fn global() -> DataIdentity {
    DataIdentity {
        global: Some(GlobalId::Version {
            realm_id: realm(),
            version_id: Ulid::from(3),
        }),
        ..DataIdentity::default()
    }
}

#[test]
fn exact_needs_node() {
    let mut read = resolve_exact(None, &arn(node(1)), &auth());
    assert_eq!(read.first(), Err(GitError::Unavailable));
}

// Another node's version is described by that node.
#[test]
fn remote_version_described() {
    let mut read = resolve_exact(Some(node(1)), &arn(node(2)), &auth());
    assert!(asks_child(&read.first()));
    let hashes = HashMap::from([
        (HASH_SHA256.to_string(), vec![0xab; 32]),
        (HASH_BLAKE3.to_string(), vec![1; 32]),
    ]);
    let Ok(Next::Done(found)) = read.next(metadata(hashes)) else {
        panic!("expected the object");
    };
    assert_eq!((found.node_id, found.group_id), (node(2), None));
    assert_eq!(found.sha256, "ab".repeat(32));
}

// A description without its digests is no usable answer.
#[test]
fn missing_digest_unavailable() {
    let mut read = resolve_exact(Some(node(1)), &arn(node(2)), &auth());
    read.first().unwrap();
    assert_eq!(
        read.next(metadata(HashMap::new())),
        Err(GitError::Unavailable)
    );
}

// A local read needs permission; a refusal looks like a missing object.
#[test]
fn refused_read_missing() {
    let mut read = resolve_exact(Some(node(1)), &arn(node(1)), &auth());
    read.step = ExactStep::Authorize;
    let refused = child(Err::<(), _>(AuthorizeError::PermissionDenied));
    assert_eq!(read.next(refused), Err(GitError::NotFound));
}

// A versioned ARN of this realm names the object without any read.
#[test]
fn exact_identity_direct() {
    let identity = DataIdentity {
        exact: Some(arn(node(2))),
        ..DataIdentity::default()
    };
    let mut find = located(ids(), realm(), &identity);
    assert_eq!(find.first(), Ok(Next::Done(vec![arn(node(2))])));
}

#[test]
fn empty_identity_nothing() {
    let mut find = located(ids(), realm(), &DataIdentity::default());
    assert_eq!(find.first(), Ok(Next::Done(Vec::new())));
}

// A global id this node keeps becomes a local exact version.
#[test]
fn global_found_here() {
    let mut find = located(ids(), realm(), &global());
    assert!(asks_child(&find.first()));
    let local = Some(("bucket".to_string(), "key".to_string()));
    let answer = find.next(child(Ok::<_, LocalVersionError>(local)));
    assert_eq!(answer, Ok(Next::Done(vec![arn(node(1))])));
}

// A location may name a version behind its key.
#[test]
fn location_names_version() {
    let version = Ulid::from(3);
    let location = format!("s3://open/data.csv?versionId={version}");
    let mut find = located(ids(), realm(), &DataIdentity::read(&location, &[]));
    assert!(asks_child(&find.first()));
    let group_id = Ulid::from(9);
    let bucket = BucketInfo {
        group_id,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: auth().user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let scope = ("open", group_id);
    let read = objects::described(Some(node(1)), scope, "data.csv", Some(version));
    assert_eq!(
        find.next(child(Ok::<_, GetBucketError>(bucket))),
        Ok(Next::Call(IoCall::child(read)))
    );
}

// Every copy on this node is a candidate, of the copies elsewhere only a few.
#[test]
fn local_copies_kept() {
    let identity = DataIdentity {
        hash: Some([9; 32]),
        ..DataIdentity::default()
    };
    let copy = |holder: u8, index: u128| HashIndex {
        blake3_hash: [9; 32],
        realm_id: realm(),
        group_id: Ulid::from(9),
        node_id: node(holder),
        bucket: "bucket".to_string(),
        key: format!("key-{index}"),
        version_id: Ulid::from(index),
    };
    for (holder, kept) in [(1, 6), (2, MAX_CANDIDATES)] {
        let mut find = located(ids(), realm(), &identity);
        assert!(asks_child(&find.first()));
        let copies: Vec<_> = (0..6).map(|index| copy(holder, index)).collect();
        let found = find.next(child(Ok::<_, ResolvePathsError>(copies)));
        let Ok(Next::Done(found)) = found else {
            panic!("expected the candidates");
        };
        assert_eq!(found.len(), kept);
    }
}

// A global id this node cannot look up goes to the resolver under its budget.
#[test]
fn global_asks_resolver() {
    let mut find = located(ids(), realm(), &global());
    find.first().unwrap();
    let failed = LocalVersionError::Failed("no index".to_string());
    let answer = find.next(child(Err::<Option<(String, String)>, _>(failed)));
    assert!(matches!(answer, Ok(Next::Call(IoCall::Group(_)))));
}

// Candidates are tried in order and the last failure is reported.
#[test]
fn lookup_tries_candidates() {
    let mut find = lookup(ids(), realm(), &auth(), &DataIdentity::default());
    assert!(asks_child(&find.first()));
    let found = vec![arn(node(1)), arn(node(2))];
    assert!(asks_child(&find.next(child(Ok::<_, GitError>(found)))));
    let refused = child(Err::<StoredObject, _>(GitError::NotFound));
    assert!(asks_child(&find.next(refused)));
    let down = child(Err::<StoredObject, _>(GitError::Unavailable));
    assert_eq!(find.next(down), Err(GitError::Unavailable));
}

#[test]
fn lookup_without_candidates() {
    let mut find = lookup(ids(), realm(), &auth(), &DataIdentity::default());
    find.first().unwrap();
    let none = child(Ok::<_, GitError>(Vec::<VersionedObjectArn>::new()));
    assert_eq!(find.next(none), Err(GitError::NotFound));
}

// Text that is no JSON links nothing.
#[test]
fn invalid_graph_empty() {
    let mut links = linked(ids(), &dataset(), "not json", &auth());
    assert_eq!(links.first(), Ok(Next::Done(Vec::new())));
}

fn location_answer() -> IoResult {
    let document = dataset();
    let chosen = DatasetLocation::default_for(document.group_id, document.document_id);
    child(Ok::<_, GitError>((chosen, true)))
}

// A readable file is linked at its path; an unreadable one is left out.
#[test]
fn links_readable_files() {
    let graph = serde_json::json!({"@graph": [
        {"@id": "data/a.csv", "@type": "File"},
        {"@id": "data/b.csv", "@type": "File"},
        {"@id": "./", "@type": "Dataset"}]});
    let mut links = linked(ids(), &dataset(), &graph.to_string(), &auth());
    assert_eq!(links.files.len(), 2);
    links.first().unwrap();
    assert!(matches!(
        links.next(location_answer()),
        Ok(Next::Call(IoCall::Group(_)))
    ));
    let done = |outcome: Result<StoredObject, GitError>| {
        GroupResult::Done(Box::new(Event::Child(ChildOutcome::new(outcome))))
    };
    let results = vec![done(Ok(object(node(1)))), done(Err(GitError::NotFound))];
    let finished = IoResult::Group(GroupEvent::Finished { results });
    let Ok(Next::Done(found)) = links.next(finished) else {
        panic!("expected the links");
    };
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].entity, "data/a.csv");
    assert_eq!(found[0].path.as_deref(), Some("data/a.csv"));
}

// The version behind an object name is no part of the file name in the repository, and two
// versions of one object keep a name each, whatever their order.
#[test]
fn version_leaves_path() {
    let document = dataset();
    let place = DatasetLocation::default_for(document.group_id, document.document_id);
    let name = format!("s3://{}/{}", place.bucket, place.key("c.csv"));
    let version = |index: u128| format!("{name}?versionId={}", Ulid::from(index));
    for (ids_named, plain) in [
        (vec![version(3), version(4)], 0),
        (vec![version(3), name.clone(), version(4)], 1),
        (vec![version(3), "s3://other/run/c.csv".to_string()], 1),
    ] {
        let files: Vec<_> = (ids_named.iter())
            .map(|id| serde_json::json!({"@id": id, "@type": "File"}))
            .collect();
        let graph = serde_json::json!({ "@graph": files });
        let mut links = linked(ids(), &document, &graph.to_string(), &auth());
        links.first().unwrap();
        links.next(location_answer()).unwrap();
        // The key gives a file outside the dataset its name.
        let stored = StoredObject {
            key: "run/c.csv".to_string(),
            ..object(node(1))
        };
        let results = (ids_named.iter())
            .map(|_| ChildOutcome::new(Ok::<_, GitError>(stored.clone())))
            .map(|outcome| GroupResult::Done(Box::new(Event::Child(outcome))))
            .collect();
        let finished = IoResult::Group(GroupEvent::Finished { results });
        let Ok(Next::Done(found)) = links.next(finished) else {
            panic!("expected the links");
        };
        let paths: Vec<_> = found
            .iter()
            .map(|file| file.path.clone().unwrap())
            .collect();
        assert_eq!(paths[plain], "c.csv");
        let distinct: std::collections::BTreeSet<_> = paths.iter().collect();
        assert_eq!(distinct.len(), ids_named.len());
    }
}

// No file is left out without a word: the snapshot refuses a dataset that is too large.
#[test]
fn keeps_every_file() {
    let file = |index: u128| {
        let exact = VersionedObjectArn::new(realm(), node(1), "bucket", "key", Ulid::from(index));
        serde_json::json!({"@id": exact.unwrap().to_w3id(), "@type": "File"})
    };
    let entities: Vec<_> = (1..=10_001).map(file).collect();
    let graph = serde_json::json!({ "@graph": entities });
    let links = linked(ids(), &dataset(), &graph.to_string(), &auth());
    assert_eq!(links.files.len(), 10_001);
    // Every file that may be linked is checked for a restricted writer as well.
    let check = unreadable_file(ids(), realm(), &auth(), &entities);
    assert_eq!(check.files.len(), 10_001);
}

#[test]
fn readable_entities_pass() {
    let mut check = unreadable_file(ids(), realm(), &auth(), &[]);
    assert_eq!(check.first(), Ok(Next::Done(None)));
}

// The first object that cannot be read names its entity.
#[test]
fn unreadable_entity_named() {
    let mut check = unreadable_file(ids(), realm(), &auth(), &[]);
    let identity = DataIdentity {
        exact: Some(arn(node(2))),
        ..DataIdentity::default()
    };
    check.files.push_back(("entity".to_string(), identity));
    assert!(asks_child(&check.first()));
    let refused = child(Err::<StoredObject, _>(GitError::NotFound));
    assert_eq!(
        check.next(refused),
        Ok(Next::Done(Some("entity".to_string())))
    );
}

// Every Aruna file form is checked through lookup, while plain external URLs are skipped.
#[test]
fn checks_every_form() {
    use aruna_core::structs::storage::data::identity::content_id;
    let version = GlobalId::Version {
        realm_id: realm(),
        version_id: Ulid::from(3),
    }
    .to_url();
    let entities = vec![
        serde_json::json!({"@id": "s3://private-bucket/secret.csv", "@type": "File"}),
        serde_json::json!({"@id": version, "@type": "MediaObject"}),
        serde_json::json!({"@id": content_id([9; 32]), "@type": "File"}),
        serde_json::json!({"@id": "https://example.org/plain.csv", "@type": "File"}),
    ];
    let mut check = unreadable_file(ids(), realm(), &auth(), &entities);
    assert_eq!(check.files.len(), 3);
    assert!(asks_child(&check.first()));
    let refused = child(Err::<StoredObject, _>(GitError::NotFound));
    assert_eq!(
        check.next(refused),
        Ok(Next::Done(Some(
            "s3://private-bucket/secret.csv".to_string()
        )))
    );
}

#[test]
fn readable_forms_pass() {
    use aruna_core::structs::storage::data::identity::content_id;
    let entities = vec![
        serde_json::json!({"@id": "s3://open/data.csv", "@type": "File"}),
        serde_json::json!({"@id": content_id([9; 32]), "@type": "File"}),
    ];
    let mut check = unreadable_file(ids(), realm(), &auth(), &entities);
    assert!(asks_child(&check.first()));
    assert!(asks_child(
        &check.next(child(Ok::<_, GitError>(object(node(1)))))
    ));
    assert_eq!(
        check.next(child(Ok::<_, GitError>(object(node(1))))),
        Ok(Next::Done(None))
    );
}
