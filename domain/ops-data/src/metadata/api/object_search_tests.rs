//! Drives the object search through signers, discovery, fanout, skipped buckets and signature.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::search::{ObjectInventoryHit, ObjectKeyMatch, SearchNodeHit};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::blob::BlobHeadKey;
use aruna_core::user::id::UserId;
use ulid::Ulid;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn secret(seed: u8) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[seed; 32])
}

fn node(seed: u8) -> NodeId {
    secret(seed).public()
}

fn request(mode: ObjectQueryMode, cursor: Option<String>) -> SearchQueryRequest {
    SearchQueryRequest {
        auth: AuthContext {
            user_id: UserId::nil(realm()),
            realm_id: realm(),
            path_restrictions: None,
            session: None,
        },
        bearer_token: None,
        query: "reads".to_string(),
        key_match: ObjectKeyMatch::Substring,
        bucket: None,
        limit: 1,
        cursor,
        mode,
        target_nodes: None,
    }
}

fn started(request: SearchQueryRequest) -> ObjectSearchOperation {
    let mut search = search_objects(realm(), node(1), request, false);
    search.stamp(1_000);
    search
}

// Resume positions are object head keys, as a node's key index pages them.
fn head_key(key: &str) -> Vec<u8> {
    BlobHeadKey::new("data", key).to_bytes().unwrap()
}

fn page(keys: &[&str], next: Option<&str>) -> SearchNodePage {
    let hit = |key: &&str| SearchNodeHit {
        hit: ObjectInventoryHit {
            node_id: node(1),
            group_id: Ulid::nil(),
            bucket: "data".to_string(),
            key: key.to_string(),
            content_w3id: None,
            checksum: None,
            size: None,
            updated_at: None,
            metadata: Default::default(),
        },
        cursor_key: head_key(key),
    };
    SearchNodePage {
        hits: keys.iter().map(hit).collect(),
        next_start_after: next.map(head_key),
        observed_at: UNIX_EPOCH,
        incomplete_ranges: 0,
        remote_ranges: 0,
        index_progress: Vec::new(),
        partial_ranges: Vec::new(),
        skipped_buckets: Vec::new(),
        changed: Some(Vec::new()),
        layout: None,
    }
}

fn fanout(parts: Vec<SearchNodePage>) -> IoResult {
    let parts = parts.into_iter().map(|part| (node(1), part)).collect();
    let answer: Result<FanoutParts<SearchNodePage>, MetadataApiError> =
        Ok((parts, MetadataFanoutStats::default()));
    IoResult::Child(ChildOutcome::new(answer))
}

#[test]
fn last_page_ends() {
    let mut search = started(request(ObjectQueryMode::Local, None));
    assert!(matches!(search.first(), Ok(Next::Call(IoCall::Child(_)))));
    let Ok(Next::Done(execution)) = search.next(fanout(vec![page(&["a"], None)])) else {
        panic!("expected the last page");
    };
    assert_eq!(execution.hits.len(), 1);
    assert_eq!(execution.next_cursor, None);
    assert_eq!(execution.as_of, UNIX_EPOCH + Duration::from_millis(1_000));
}

#[test]
fn open_page_signs() {
    let mut search = started(request(ObjectQueryMode::Local, None));
    search.first().unwrap();
    let Ok(Next::Call(IoCall::Effect(call))) = search.next(fanout(vec![page(&["a"], Some("a"))]))
    else {
        panic!("expected the cursor signature");
    };
    let Effect::Net(NetEffect::CursorSign(bytes)) = *call else {
        panic!("expected a cursor signature");
    };
    assert!(aruna_core::cursor::names_signer(&bytes, node(1).as_bytes()));
    let signed = NetEvent::CursorSigned(Some(secret(1).sign(&bytes)));
    let Ok(Next::Done(execution)) = search.next(IoResult::Event(Box::new(Event::Net(signed))))
    else {
        panic!("expected a page with its cursor");
    };
    let next = execution.next_cursor.expect("a cursor");
    let fingerprint = search.plan.as_ref().unwrap().fingerprint;
    assert!(ObjectCursor::decode(&next, fingerprint, &[node(1)]).is_ok());
}

#[test]
fn cursor_reads_config() {
    let raw = "cursor".to_string();
    let mut search = started(request(ObjectQueryMode::DistributedBestEffort, Some(raw)));
    assert!(matches!(search.first(), Ok(Next::Call(IoCall::Child(_)))));
    let missing = Err::<RealmConfigDocument, _>(GetConfigError::DocumentNotFound);
    let refused = search.next(IoResult::Child(ChildOutcome::new(missing)));
    assert!(matches!(refused, Err(MetadataApiError::ServiceUnavailable)));
}

#[test]
fn late_discovery_local() {
    let mut search = started(request(ObjectQueryMode::DistributedBestEffort, None));
    let Ok(Next::Call(IoCall::Group(group))) = search.first() else {
        panic!("expected the bounded discovery");
    };
    assert_eq!(
        group.form,
        GroupForm::All {
            deadline: Some(DISTRIBUTED_QUERY_DEADLINE)
        }
    );
    let late = IoResult::Group(GroupEvent::Finished {
        results: vec![GroupResult::Unfinished],
    });
    assert!(matches!(
        search.next(late),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let ObjectStage::Fanout(partitions) = &search.stage else {
        panic!("expected the fanout");
    };
    assert!(partitions.discovery_failed);
}

#[test]
fn strict_discovery_refused() {
    let mut search = started(request(ObjectQueryMode::DistributedStrict, None));
    search.first().unwrap();
    let late = IoResult::Group(GroupEvent::Finished {
        results: vec![GroupResult::Unfinished],
    });
    assert!(matches!(
        search.next(late),
        Err(MetadataApiError::ServiceUnavailable)
    ));
}

/// The answer of one skipped bucket search that found "b" and ended.
fn bucket_found(search: &ObjectSearchOperation) -> IoResult {
    let (found, _) = assemble_object_execution(
        (search.plan.as_ref().unwrap(), node(1)),
        fresh_partitions(
            search.plan.as_ref().unwrap(),
            node(1),
            (vec![node(1)], false),
            UNIX_EPOCH,
        )
        .unwrap(),
        vec![(node(1), page(&["b"], None))],
        MetadataFanoutStats::default(),
    )
    .unwrap();
    let answer: Result<ObjectExecution, MetadataApiError> = Ok(found);
    let results = vec![GroupResult::Done(Box::new(Event::Child(
        ChildOutcome::new(answer),
    )))];
    IoResult::Group(GroupEvent::Finished { results })
}

/// A page whose scan reached the distributed bucket "sharded".
fn reached(keys: &[&str], next: Option<&str>) -> SearchNodePage {
    SearchNodePage {
        incomplete_ranges: 1,
        skipped_buckets: vec!["sharded".to_string()],
        ..page(keys, next)
    }
}

// A bucket that was searched is not searched again when a later page reaches it.
#[test]
fn searches_bucket_once() {
    let mut search = started(request(ObjectQueryMode::Local, None));
    search.first().unwrap();
    let first = search.next(fanout(vec![reached(&["a"], Some("a"))]));
    assert!(matches!(first, Ok(Next::Call(IoCall::Group(_)))));
    let found = bucket_found(&search);
    search.next(found).unwrap();
    let ObjectStage::Sign(signing) = &mut search.stage else {
        panic!("expected the cursor signature");
    };
    let bytes = signing.1.signing_bytes(OBJECT_CURSOR_CONTEXT).unwrap();
    signing.1.signature = secret(1).sign(&bytes);
    let cursor = signing.1.encode().unwrap();

    let mut search = started(request(ObjectQueryMode::Local, Some(cursor)));
    search.first().unwrap();
    let last = search.next(fanout(vec![reached(&["c"], None)]));
    let Ok(Next::Done(execution)) = last else {
        panic!("expected no second search of the bucket: {last:?}");
    };
    assert_eq!(execution.hits.len(), 1);
    assert!(execution.complete);
}

// A bucket reached on a later page is searched as of the start of the whole search.
#[test]
fn skipped_keeps_watermark() {
    let mut search = started(request(ObjectQueryMode::Local, None));
    search.first().unwrap();
    let Ok(Next::Call(IoCall::Group(group))) =
        search.next(fanout(vec![reached(&["a"], Some("a"))]))
    else {
        panic!("expected the skipped bucket search");
    };
    let Some(Effect::SubOperation(mut bucket)) = group.members.into_iter().next() else {
        panic!("expected a bucket search");
    };
    bucket.stamp(2_000);
    let _ = bucket.start();
    let IoResult::Child(rows) = fanout(vec![page(&[], None)]) else {
        panic!("expected the fanout answer");
    };
    let _ = bucket.step(Event::Child(rows));
    let Event::Child(result) = bucket.finalize() else {
        panic!("expected the bucket result");
    };
    let nested = result.take::<ObjectExecution, MetadataApiError>();
    let nested = nested.unwrap().unwrap();
    assert_eq!(nested.as_of, UNIX_EPOCH + Duration::from_millis(1_000));
}

#[test]
fn skipped_buckets_searched() {
    let mut search = started(request(ObjectQueryMode::Local, None));
    search.first().unwrap();
    let skipped = SearchNodePage {
        incomplete_ranges: 1,
        skipped_buckets: vec!["sharded".to_string()],
        ..page(&[], None)
    };
    let Ok(Next::Call(IoCall::Group(group))) = search.next(fanout(vec![skipped])) else {
        panic!("expected the skipped bucket search");
    };
    assert_eq!(group.members.len(), 1);
    let finished = bucket_found(&search);
    let Ok(Next::Done(execution)) = search.next(finished) else {
        panic!("expected the merged page");
    };
    let keys: Vec<_> = execution.hits.iter().map(|hit| hit.key.as_str()).collect();
    assert_eq!(keys, vec!["b"]);
    assert_eq!(execution.incomplete_ranges, 0);
    assert!(execution.complete);
}

#[test]
fn failed_skip_incomplete() {
    let mut search = started(request(ObjectQueryMode::Local, None));
    search.first().unwrap();
    let skipped = SearchNodePage {
        incomplete_ranges: 1,
        skipped_buckets: vec!["sharded".to_string()],
        ..page(&[], None)
    };
    search.next(fanout(vec![skipped])).unwrap();
    let answer: Result<ObjectExecution, MetadataApiError> =
        Err(MetadataApiError::ServiceUnavailable);
    let results = vec![GroupResult::Done(Box::new(Event::Child(
        ChildOutcome::new(answer),
    )))];
    let Ok(Next::Done(execution)) = search.next(IoResult::Group(GroupEvent::Finished { results }))
    else {
        panic!("expected an incomplete page");
    };
    assert_eq!(execution.incomplete_ranges, 1);
    assert!(!execution.complete);
}

#[test]
fn bucket_still_discovers() {
    // A bucket filter on a distributed search must still run peer discovery because another node
    // may own an independent ordinary bucket with the same name.
    let mut query = request(ObjectQueryMode::DistributedBestEffort, None);
    query.bucket = Some("data".to_string());
    let mut search = started(query);
    assert!(matches!(search.first(), Ok(Next::Call(IoCall::Group(_)))));
    assert_eq!(search.stage, ObjectStage::Discovery);

    // Local mode and explicit target_nodes still skip discovery.
    let mut local = request(ObjectQueryMode::Local, None);
    local.bucket = Some("data".to_string());
    let mut local_search = started(local);
    assert!(matches!(
        local_search.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(local_search.stage, ObjectStage::Fanout(_)));

    let mut targeted = request(ObjectQueryMode::DistributedBestEffort, None);
    targeted.bucket = Some("data".to_string());
    targeted.target_nodes = Some(vec![node(1), node(2)]);
    let mut targeted_search = started(targeted);
    assert!(matches!(
        targeted_search.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(targeted_search.stage, ObjectStage::Fanout(_)));
}
