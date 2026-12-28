//! Pure unit tests for sending one file of a run to its node: what each answer of it means.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
use aruna_core::structs::storage::distribution::route::RouteError;
use aruna_ops_data::distribution::guard::GuardError;
use aruna_ops_data::replication::bao_read::BaoReadError;

use super::super::tests::{child, sample_run};
use super::*;
use crate::tests::records::node;

const VERSION: Ulid = Ulid(7);

/// An upload of a file of three bytes, which was sent already.
fn sent(create_only: bool) -> (ForwardFileOperation, String) {
    let mut run = sample_run();
    run.session = Some(SessionRef {
        sid: "one".into(),
        kind: SessionKind::Assistant,
        name: None,
        via: None,
    });
    let target = Target {
        bucket: "split".into(),
        key: "z/two.txt".into(),
        version: None,
        owned: false,
        node: None,
    };
    let there = MemberTarget {
        set_id: Ulid(1),
        range_id: Ulid(2),
        node_id: node(9),
    };
    let body = (BackendStream::once(Bytes::from_static(b"two")), Some(3));
    let place = (run.group_id, &target);
    let forward = ForwardFileOperation::new(&run, place, there, Vec::new(), body);
    let mut forward = forward.create_only(create_only);
    forward.stamp(1_000_000);
    let call = format!("{:?}", forward.first().unwrap());
    (forward, call)
}

fn refusal(status: u16) -> MemberRefusal {
    MemberRefusal::Refused {
        node_id: node(9),
        status,
        code: Some("Code".into()),
        message: "its reason".into(),
    }
}

fn answered(status: u16) -> IoResult {
    child(Err::<MemberBody, _>(refusal(status)))
}

// The upload tells the length and that a file there must stay, never more. A node without a check
// of a key learns the session of the person.
#[test]
fn sends_one_request() {
    let (_, call) = sent(false);
    for part in ["PutObject", "z/two.txt", "content-length", "\"3\""] {
        assert!(call.contains(part), "{part}: {call}");
    }
    assert!(!call.contains("if-none-match"), "{call}");
    assert!(call.contains("answer_limit: Some(600s)"), "{call}");
    assert!(sent(true).1.contains("if-none-match"));
}

// Only what waiting may change is a fault of the host; each refusal keeps the reason of the node.
#[test]
fn names_each_refusal() {
    let silent = MemberRefusal::Unreachable {
        set_id: Ulid(1),
        range_id: Ulid(2),
        node_id: node(9),
        late: false,
    };
    let moving = MemberRefusal::Route(GuardError::Route(RouteError::Moving(Ulid(2))));
    let gone = MemberRefusal::Route(GuardError::Route(RouteError::NotMember(Ulid(1))));
    let broken = MemberRefusal::Broken("cut".into());
    let stalled = MemberRefusal::Refused {
        node_id: node(9),
        status: 400,
        code: Some("RequestTimeout".into()),
        message: "S3 request made no progress".into(),
    };
    let expired = MemberRefusal::Refused {
        node_id: node(9),
        status: 403,
        code: Some("AccessDenied".into()),
        message: format!("Delegation refused: {}", DelegationError::Expired),
    };
    for (refusal, waits) in [
        (silent, true),
        (moving, true),
        (broken, true),
        (expired, true),
        (stalled, true),
        (refusal(500), true),
        (refusal(503), true),
        (refusal(403), false),
        (refusal(404), false),
        (refusal(409), false),
        (refusal(412), false),
        (gone, false),
    ] {
        let text = format!("{refusal:?}");
        let error = refused(refusal, "aruna://split/z/two.txt");
        let is_fault = matches!(error, ContractError::Internal { .. });
        assert_eq!(is_fault, waits, "{text}: {error}");
        assert!(error.to_string().contains("z/two.txt"), "{error}");
        if text.contains("its reason") {
            assert!(error.to_string().contains("its reason"), "{error}");
        }
    }
    let denied = refused(refusal(403), "a");
    assert!(matches!(denied, ContractError::Denied { .. }), "{denied}");
}

// A file that lies there already is the result only when the workflow asked to keep it.
#[test]
fn keeps_existing_file() {
    let (mut plain, _) = sent(false);
    let Next::Done(Err(error)) = plain.next(answered(412)).unwrap() else {
        panic!("a refused upload counts");
    };
    assert!(!matches!(error, ContractError::Internal { .. }), "{error}");

    let (mut keeping, _) = sent(true);
    keeping.next(answered(412)).unwrap();
    let mut found = keeping.target.clone();
    found.version = Some(VERSION);
    let there = Ok::<_, CatalogError>(PartAnswer::There(node(8), found));
    let asked = format!("{:?}", keeping.next(child(there)).unwrap());
    assert!(asked.contains(&format!("{:?}", node(8))), "{asked}");
    let Next::Done(Ok(file)) = keeping.next(metadata()).unwrap() else {
        panic!("the file there is the result");
    };
    let kept = (file.node, file.version, file.made);
    assert_eq!(kept, (node(8), VERSION, false));

    // Meanwhile the file may be gone, and a later try writes it.
    let (mut deleted, _) = sent(true);
    deleted.next(answered(412)).unwrap();
    let missing = child(Ok::<_, CatalogError>(PartAnswer::Missing));
    let answer = deleted.next(missing).unwrap();
    assert!(
        matches!(answer, Next::Done(Err(ContractError::Internal { .. }))),
        "{answer:?}"
    );
}

fn metadata() -> IoResult {
    child(Ok::<_, BaoReadError>(BaoReadOutput::Metadata {
        size: 3,
        blake3: [5; 32],
        etag: None,
        hashes: HashMap::from([(HASH_SHA256.to_owned(), vec![6; 32])]),
        policies: Vec::new(),
    }))
}

// An upload counts with the version the node names and what it tells about it, and not before.
#[test]
fn counts_after_reading() {
    let body = |version: Option<Ulid>| {
        let version = version.map(|version| ("x-amz-version-id".to_owned(), version.to_string()));
        child(Ok::<_, MemberRefusal>(MemberBody {
            status: 200,
            headers: version.into_iter().collect(),
            stream: BackendStream::empty(),
        }))
    };
    let (mut unnamed, _) = sent(false);
    let answer = unnamed.next(body(None)).unwrap();
    assert!(
        matches!(answer, Next::Done(Err(ContractError::Internal { .. }))),
        "{answer:?}"
    );
    for silent in [true, false] {
        let (mut forward, _) = sent(false);
        let read = forward.next(body(Some(VERSION))).unwrap();
        assert!(matches!(read, Next::Call(_)), "{read:?}");
        if silent {
            let lost = child(Err::<BaoReadOutput, _>(BaoReadError::NotFinished));
            let answer = forward.next(lost).unwrap();
            assert!(
                matches!(answer, Next::Done(Err(ContractError::Internal { .. }))),
                "{answer:?}"
            );
            continue;
        }
        let expected = StoredFile {
            node: node(9),
            version: VERSION,
            size: 3,
            sha256: Some(hex::encode([6; 32])),
            blake3: Some(hex::encode([5; 32])),
            made: true,
        };
        let answer = forward.next(metadata()).unwrap();
        assert_eq!(answer, Next::Done(Ok(expected)));
    }
}
