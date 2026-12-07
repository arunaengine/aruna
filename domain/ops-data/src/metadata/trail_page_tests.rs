//! Tests audit trail paging: peer selection and budgets, cursors, partial pages and merging.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    AUDIT_CURSOR_CHARS, AUDIT_DEADLINE_SECS, AUDIT_PAGE_LIMIT, AuditAggregate, AuditPageEntry,
    AuditPageResponse, Effect, Event, GroupEvent, GroupForm, GroupResult, IoCall, IoResult, Key,
    ListAuditError, ListAuditOperation, LocalPageOperation, MAX_AUDIT_PEERS,
    METADATA_AUDIT_KEYSPACE, MetadataTransportMessage, NetEffect, Next, Operation, StorageEvent,
    Value, audit_scope, decode_cursor, encode_cursor, encode_message, select_peers,
};
use crate::metadata::audit_entry::{admin_refusal, audit_member};
use crate::metadata::repository::{audit_entry, metadata_audit_key};
use aruna_core::audit::AUDIT_KEY_BYTES;
use aruna_core::audit::{AuditPageBatch, AuditPageRequest};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{MetadataAnswer, NetEvent};
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::protocol::MetadataReadError;
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
};
use aruna_core::structs::storage::metadata_registry::{
    MetadataAuditOperation, MetadataAuditRecord,
};
use aruna_core::user::id::UserId;
use aruna_runner::driver::DriverContext;
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::BTreeSet;
use std::time::Duration;
use ulid::Ulid;

fn record(group_id: Ulid, document_id: Ulid, realm_id: RealmId) -> MetadataAuditRecord {
    MetadataAuditRecord {
        realm_id,
        group_id,
        document_id,
        graph_iri: "urn:test".to_string(),
        user_id: UserId::local(Ulid::from_bytes([1u8; 16]), realm_id),
        node_id: iroh::SecretKey::from_bytes(&[2u8; 32]).public(),
        operation: MetadataAuditOperation::Create,
        occurred_at_ms: 1,
        details: None,
    }
}

#[test]
fn checks_audit_member() {
    let realm_id = RealmId([1u8; 32]);
    let node = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let mut config =
        aruna_core::structs::identity::realm::RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(node, RealmNodeKind::Server);

    assert!(audit_member(&config, realm_id, node));
    assert!(!audit_member(&config, RealmId([3u8; 32]), node));
    assert!(!audit_member(
        &config,
        realm_id,
        iroh::SecretKey::from_bytes(&[4u8; 32]).public()
    ));
}

fn entry(group_id: Ulid, document_id: Ulid, audit_id: Ulid, realm_id: RealmId) -> AuditPageEntry {
    AuditPageEntry {
        key: metadata_audit_key(group_id, document_id, audit_id).to_vec(),
        record: record(group_id, document_id, realm_id),
    }
}

fn batch(
    node: aruna_core::id::NodeId,
    realm_id: RealmId,
    group_id: Ulid,
    document_id: Option<Ulid>,
    page: AuditPageResponse,
) -> AuditPageBatch {
    let mut batch = AuditPageBatch::new();
    batch
        .add_page(
            node,
            page,
            &AuditPageRequest {
                auth_token: None,
                config_digest: [0u8; 32],
                realm_id,
                group_id,
                document_id,
                start_after: None,
                limit: 200,
            },
        )
        .unwrap();
    batch
}

fn members(operation: &mut ListAuditOperation) -> Vec<Effect> {
    let Ok(Next::Call(IoCall::Group(group))) = operation.first() else {
        panic!("expected one audit group");
    };
    group.members
}

fn local_page(values: Vec<(Key, Value)>) -> GroupResult {
    let page = StorageEvent::IterResult {
        values,
        next_start_after: None,
    };
    GroupResult::Done(Box::new(Event::Storage(page)))
}

fn empty_local() -> GroupResult {
    local_page(Vec::new())
}

fn empty_page() -> AuditPageResponse {
    AuditPageResponse {
        records: Vec::new(),
        next_start_after: None,
    }
}

fn answer(node: aruna_core::id::NodeId, page: AuditPageResponse) -> GroupResult {
    let message = MetadataTransportMessage::ForwardedAuditPage { result: Ok(page) };
    let answer = MetadataAnswer {
        peer: node,
        elapsed: Duration::ZERO,
        result: Ok(encode_message(&message).unwrap()),
    };
    GroupResult::Done(Box::new(Event::Net(NetEvent::MetadataAnswer(Box::new(
        answer,
    )))))
}

fn asked(operation: &mut ListAuditOperation) -> Vec<aruna_core::id::NodeId> {
    (members(operation).into_iter())
        .filter_map(|member| match member {
            Effect::Net(NetEffect::MetadataRequest(request)) => Some(request.peer),
            _ => None,
        })
        .collect()
}

/// Each asked peer's result in member order: its page, or unfinished without one.
fn peer_pages(
    operation: &mut ListAuditOperation,
    pages: &[(aruna_core::id::NodeId, AuditPageResponse)],
) -> Vec<GroupResult> {
    (asked(operation).into_iter())
        .map(|peer| match pages.iter().find(|(node, _)| *node == peer) {
            Some((_, page)) => answer(peer, page.clone()),
            None => GroupResult::Unfinished,
        })
        .collect()
}

/// Runs the operation's one group with `results` and returns the aggregate.
fn aggregate(
    operation: &mut ListAuditOperation,
    results: Vec<GroupResult>,
) -> Result<AuditAggregate, ListAuditError> {
    operation.first()?;
    match operation.next(IoResult::Group(GroupEvent::Finished { results }))? {
        Next::Done(aggregate) => Ok(aggregate),
        _ => panic!("expected the aggregate"),
    }
}

#[test]
fn one_request_each() {
    // Each distinct peer gets its own request; the group bounds how many run at once.
    let unique: Vec<aruna_core::id::NodeId> = (1u8..=3)
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect();
    let mut peers = unique.clone();
    peers.insert(1, unique[0]);
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id: RealmId([0u8; 32]),
            group_id: Ulid::from_bytes([3u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        unique[0],
        true,
        peers,
    );
    let Ok(Next::Call(IoCall::Group(group))) = operation.first() else {
        panic!("expected one audit group");
    };
    assert_eq!(group.members.len(), 4);
    assert_eq!(group.limit, 9);
    let asked = asked(&mut operation);
    assert_eq!(asked.len(), unique.len());
    assert_eq!(
        asked.iter().copied().collect::<BTreeSet<_>>(),
        unique.iter().copied().collect::<BTreeSet<_>>()
    );
    let mut results = vec![empty_local()];
    results.extend(peer_pages(&mut operation, &[]));
    let aggregate = aggregate(&mut operation, results).unwrap();
    assert!(aggregate.partial);
    assert_eq!(aggregate.missing_nodes.len(), unique.len());
    assert!(aggregate.records.is_empty());
}

#[test]
fn selection_ignores_order() {
    let peers: Vec<_> = (1u8..=130)
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect();
    let scope = audit_scope(
        RealmId([1u8; 32]),
        peers[0],
        Ulid::from_bytes([2u8; 16]),
        None,
        None,
        10,
        [3u8; 32],
    );
    let first = select_peers(peers.clone(), MAX_AUDIT_PEERS, &scope);
    let mut reversed = peers;
    reversed.reverse();
    let second = select_peers(reversed, MAX_AUDIT_PEERS, &scope);
    assert_eq!(first.selected, second.selected);
    assert_eq!(first.missing_count, second.missing_count);
    assert!(first.missing_count > 0);
}

#[test]
fn selection_local_seed() {
    let peers: Vec<_> = (1u8..=130)
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect();
    let first = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [3u8; 32],
            realm_id: RealmId([1u8; 32]),
            group_id: Ulid::from_bytes([2u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        peers[0],
        false,
        peers.clone(),
    );
    let second = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [3u8; 32],
            realm_id: RealmId([1u8; 32]),
            group_id: Ulid::from_bytes([2u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        peers[1],
        false,
        peers,
    );
    assert_ne!(first.peers, second.peers);
}

#[test]
fn peer_budget() {
    let realm_id = RealmId([1u8; 32]);
    let local = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let peers: Vec<_> = (2u8..=u8::try_from(MAX_AUDIT_PEERS + 2).unwrap())
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect();
    for include_local in [true, false] {
        let mut operation = ListAuditOperation::new(
            AuditPageRequest {
                auth_token: None,
                config_digest: [0u8; 32],
                realm_id,
                group_id: Ulid::from_bytes([2u8; 16]),
                document_id: None,
                start_after: None,
                limit: 10,
            },
            local,
            include_local,
            peers.clone(),
        );
        assert_eq!(asked(&mut operation).len(), MAX_AUDIT_PEERS);
    }
}

#[test]
fn local_plus_peers() {
    let realm_id = RealmId([1u8; 32]);
    let local = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let group = Ulid::from_bytes([2u8; 16]);
    let doc = Ulid::from_bytes([3u8; 16]);
    let peers: Vec<_> = (2u8..=u8::try_from(MAX_AUDIT_PEERS + 1).unwrap())
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id,
            group_id: group,
            document_id: Some(doc),
            start_after: None,
            limit: 10,
        },
        local,
        true,
        peers.clone(),
    );
    let record = record(group, doc, realm_id);
    let local_page = local_page(vec![(
        metadata_audit_key(group, doc, Ulid::from_bytes([4u8; 16])),
        postcard::to_allocvec(&record).unwrap().into(),
    )]);
    let pages: Vec<_> = peers.iter().map(|peer| (*peer, empty_page())).collect();
    let mut results = vec![local_page];
    results.extend(peer_pages(&mut operation, &pages));
    let result = aggregate(&mut operation, results).unwrap();
    assert!(!result.partial);
    assert_eq!(result.records.len(), 1);
    assert_eq!(result.missing_overflow, 0);
}

#[test]
fn limit_clamps() {
    let node = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id: RealmId([1u8; 32]),
            group_id: Ulid::from_bytes([2u8; 16]),
            document_id: None,
            start_after: None,
            limit: usize::MAX,
        },
        node,
        true,
        Vec::new(),
    )
    .within(Duration::from_secs(AUDIT_DEADLINE_SECS));
    let Ok(Next::Call(IoCall::Group(group))) = operation.first() else {
        panic!("expected one audit group");
    };
    let deadline = Some(Duration::from_secs(AUDIT_DEADLINE_SECS));
    assert_eq!(group.form, GroupForm::All { deadline });
    let [Effect::Storage(StorageEffect::Iter { limit, .. })] = group.members.as_slice() else {
        panic!("local page must use storage iteration");
    };
    assert_eq!(*limit, AUDIT_PAGE_LIMIT);
}

#[test]
fn peers_fallback_deadline() {
    // Without a caller's wait the peers still get the fan-out deadline, a lone local page none.
    let node = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let peer = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    for (peers, deadline) in [
        (vec![peer], Some(Duration::from_secs(30))),
        (Vec::new(), None),
    ] {
        let mut operation = ListAuditOperation::new(
            AuditPageRequest {
                auth_token: None,
                config_digest: [0u8; 32],
                realm_id: RealmId([1u8; 32]),
                group_id: Ulid::from_bytes([2u8; 16]),
                document_id: None,
                start_after: None,
                limit: 10,
            },
            node,
            true,
            peers,
        );
        let Ok(Next::Call(IoCall::Group(group))) = operation.first() else {
            panic!("expected one audit group");
        };
        assert_eq!(group.form, GroupForm::All { deadline });
    }
}

#[test]
fn unfinished_local_partial() {
    // A local page still running at the deadline marks this node missing.
    let node = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id: RealmId([1u8; 32]),
            group_id: Ulid::from_bytes([2u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        node,
        true,
        Vec::new(),
    );
    let result = aggregate(&mut operation, vec![GroupResult::Unfinished]).unwrap();
    assert!(result.partial);
    assert!(result.next_cursor.is_none());
    assert_eq!(result.missing_nodes, vec![node]);
}

#[test]
fn success_has_cursor() {
    let realm_id = RealmId([9u8; 32]);
    let group = Ulid::from_bytes([3u8; 16]);
    let doc = Ulid::from_bytes([4u8; 16]);
    let node = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let page = AuditPageResponse {
        records: vec![entry(group, doc, Ulid::from_bytes([1u8; 16]), realm_id)],
        next_start_after: Some(
            metadata_audit_key(group, doc, Ulid::from_bytes([1u8; 16])).to_vec(),
        ),
    };
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id,
            group_id: group,
            document_id: Some(doc),
            start_after: None,
            limit: 10,
        },
        node,
        true,
        vec![node],
    );
    let mut results = vec![empty_local()];
    results.extend(peer_pages(&mut operation, &[(node, page)]));
    let aggregate = aggregate(&mut operation, results).unwrap();
    assert!(!aggregate.partial);
    assert!(aggregate.next_cursor.is_some());
}

#[test]
fn silent_peer_missing() {
    // A peer that never answered must still be reported missing instead of leaving the
    // page looking complete.
    let peers: Vec<aruna_core::id::NodeId> = (4u8..=5)
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id: RealmId([0u8; 32]),
            group_id: Ulid::from_bytes([3u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        peers[0],
        true,
        peers.clone(),
    );

    let mut results = vec![empty_local()];
    results.extend(peer_pages(&mut operation, &[(peers[0], empty_page())]));
    let aggregate = aggregate(&mut operation, results).unwrap();
    assert!(aggregate.partial);
    assert_eq!(aggregate.missing_nodes, vec![peers[1]]);
}

#[test]
fn partial_page_retries() {
    let realm_id = RealmId([9u8; 32]);
    let group = Ulid::from_bytes([3u8; 16]);
    let doc = Ulid::from_bytes([4u8; 16]);
    let first = Ulid::from_bytes([1u8; 16]);
    let second = Ulid::from_bytes([2u8; 16]);
    let third = Ulid::from_bytes([3u8; 16]);
    let live = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let missing = iroh::SecretKey::from_bytes(&[7u8; 32]).public();

    let mut first_entry = entry(group, doc, first, realm_id);
    first_entry.record.occurred_at_ms = 1;
    let mut second_entry = entry(group, doc, second, realm_id);
    second_entry.record.occurred_at_ms = 2;
    let mut third_entry = entry(group, doc, third, realm_id);
    third_entry.record.occurred_at_ms = 3;
    let live_page = AuditPageResponse {
        records: vec![second_entry, third_entry],
        next_start_after: Some(metadata_audit_key(group, doc, third).to_vec()),
    };

    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id,
            group_id: group,
            document_id: Some(doc),
            start_after: None,
            limit: 2,
        },
        live,
        true,
        vec![live, missing],
    );
    let mut results = vec![empty_local()];
    results.extend(peer_pages(&mut operation, &[(live, live_page.clone())]));
    let partial = aggregate(&mut operation, results).unwrap();
    assert!(partial.partial);
    assert!(partial.next_cursor.is_none());

    let mut retry = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id,
            group_id: group,
            document_id: Some(doc),
            start_after: None,
            limit: 2,
        },
        live,
        true,
        vec![live, missing],
    );
    let missing_page = AuditPageResponse {
        records: vec![first_entry],
        next_start_after: None,
    };
    let pages = [(live, live_page), (missing, missing_page)];
    let mut results = vec![empty_local()];
    results.extend(peer_pages(&mut retry, &pages));
    let recovered = aggregate(&mut retry, results).unwrap();
    assert_eq!(
        recovered
            .records
            .iter()
            .map(|record| record.occurred_at_ms)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[test]
fn cursor_round_trips() {
    let realm_id = RealmId([6u8; 32]);
    let config_digest = [5u8; 32];
    let group = Ulid::from_bytes([7u8; 16]);
    let key = metadata_audit_key(
        group,
        Ulid::from_bytes([8u8; 16]),
        Ulid::from_bytes([9u8; 16]),
    )
    .to_vec();
    let encoded = encode_cursor(realm_id, config_digest, group, None, key.clone());
    assert_eq!(
        decode_cursor(&encoded, realm_id, config_digest, group, None).unwrap(),
        key
    );
    assert!(decode_cursor(&encoded, RealmId([4u8; 32]), config_digest, group, None).is_err());
    assert!(decode_cursor(&encoded, realm_id, [4u8; 32], group, None).is_err());
    assert!(
        decode_cursor(
            &encoded,
            realm_id,
            config_digest,
            Ulid::from_bytes([6u8; 16]),
            None
        )
        .is_err()
    );
    assert!(decode_cursor("!!not-base64!!", realm_id, config_digest, group, None).is_err());
    assert!(
        decode_cursor(
            &"a".repeat(AUDIT_CURSOR_CHARS + 1),
            realm_id,
            config_digest,
            group,
            None
        )
        .is_err()
    );
}

#[test]
fn rejects_bad_doc() {
    let realm_id = RealmId([9u8; 32]);
    let group = Ulid::from_bytes([3u8; 16]);
    let doc = Ulid::from_bytes([4u8; 16]);
    let other = Ulid::from_bytes([5u8; 16]);
    let node = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let mut row = entry(group, doc, Ulid::from_bytes([1u8; 16]), realm_id);
    row.record.document_id = other;
    let mut batch = AuditPageBatch::new();
    let error = batch.add_page(
        node,
        AuditPageResponse {
            records: vec![row],
            next_start_after: None,
        },
        &AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id,
            group_id: group,
            document_id: None,
            start_after: None,
            limit: 10,
        },
    );
    assert!(error.is_err());
}

#[test]
fn caps_missing_peers() {
    let realm_id = RealmId([1u8; 32]);
    let local = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let peers: Vec<_> = (2u8..=u8::try_from(MAX_AUDIT_PEERS * 2 + 3).unwrap())
        .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
        .collect();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: Some(AuthToken::bearer("test").unwrap()),
            config_digest: [3u8; 32],
            realm_id,
            group_id: Ulid::from_bytes([2u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        local,
        false,
        peers,
    );
    let result = aggregate(&mut operation, vec![GroupResult::Unfinished]).unwrap();
    assert!(result.partial);
    assert!(result.next_cursor.is_none());
    assert!(result.missing_overflow > 0);
    assert!(result.missing_nodes.len() <= MAX_AUDIT_PEERS);
}

#[test]
fn foreign_answer_missing() {
    let node = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let stranger = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id: RealmId([1u8; 32]),
            group_id: Ulid::from_bytes([2u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        node,
        true,
        vec![node],
    );
    let results = vec![empty_local(), answer(stranger, empty_page())];
    let aggregate = aggregate(&mut operation, results).unwrap();
    assert!(aggregate.partial);
    assert_eq!(aggregate.missing_nodes, vec![node]);
    assert!(operation.next(IoResult::Done).is_err());
}

#[test]
fn rejects_conflicting_rows() {
    let realm_id = RealmId([9u8; 32]);
    let group = Ulid::from_bytes([3u8; 16]);
    let doc = Ulid::from_bytes([4u8; 16]);
    let first = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let second = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let id = Ulid::from_bytes([8u8; 16]);
    let mut left = batch(
        first,
        realm_id,
        group,
        Some(doc),
        AuditPageResponse {
            records: vec![entry(group, doc, id, realm_id)],
            next_start_after: None,
        },
    );
    let mut changed = entry(group, doc, id, realm_id);
    changed.record.occurred_at_ms = 2;
    left.merge(batch(
        second,
        realm_id,
        group,
        Some(doc),
        AuditPageResponse {
            records: vec![changed],
            next_start_after: None,
        },
    ));
    assert!(left.conflict);
    assert_eq!(
        left.records[&metadata_audit_key(group, doc, id).to_vec()].source,
        first
    );
}

#[test]
fn user_skips_local() {
    let node = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id: RealmId([9u8; 32]),
            group_id: Ulid::from_bytes([4u8; 16]),
            document_id: None,
            start_after: None,
            limit: 10,
        },
        node,
        false,
        vec![node],
    );
    assert!(matches!(
        members(&mut operation).as_slice(),
        [Effect::Net(NetEffect::MetadataRequest(_))]
    ));
}

#[tokio::test]
async fn forwarded_policy_deny() {
    // A serving peer must apply the same policy context as the REST gate.
    let storage = MemoryStorage::open();
    let context = std::sync::Arc::new(DriverContext {
        storage_handle: storage.clone(),
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let realm_id = RealmId([8u8; 32]);
    let group_id = Ulid::from_bytes([9u8; 16]);
    let user_id = UserId::local(Ulid::from_bytes([10u8; 16]), realm_id);
    let actor = Actor {
        node_id: iroh::SecretKey::from_bytes(&[11u8; 32]).public(),
        user_id,
        realm_id,
    };
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let mut group_auth = GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
    group_auth.policies.push(RequestPolicy {
        policy_id: Ulid::from_bytes([12u8; 16]),
        name: "deny-audit".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "operation == 'rest'".to_string(),
        enabled: true,
    });
    let group = Group {
        display_name: "audit".to_string(),
        group_id,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner: user_id,
    };
    for (key_space, key, value) in [
        // Policy loading fails closed without the realm config document, so
        // the denial below must come from the group policy, not absent state.
        (
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            RealmConfigDocument::default_for_realm(realm_id, Vec::new())
                .to_bytes(&actor)
                .unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            realm_auth.to_bytes(&actor).unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group_auth.to_bytes(&actor).unwrap(),
        ),
        (
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group.to_bytes(&actor).unwrap(),
        ),
    ] {
        assert!(matches!(
            storage
                .send_storage_effect(StorageEffect::Write {
                    key_space,
                    key: key.into(),
                    value: value.into(),
                    txn_id: None,
                })
                .await,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
    }

    let auth = AuthContext {
        user_id,
        realm_id,
        path_restrictions: None,
        session: None,
    };
    let path = format!("/{realm_id}/g/{group_id}/admin");
    let check = aruna_ops_identity::auth::request_authorization::AuthorizeOperation::new(
        realm_id,
        &auth,
        &path,
        &aruna_core::structs::identity::auth::Permission::WRITE,
        aruna_core::request_policy::PolicyRequestExtras::rest(),
    );
    let result = aruna_runner::driver::drive(check, &context)
        .await
        .map_err(admin_refusal);
    assert!(matches!(result, Err(MetadataReadError::Forbidden)));
}

#[test]
fn merges_holder_projections() {
    // The same record on two holders appears once; a truncated node bounds
    // the page so no key past the horizon leaks before the next request.
    let realm_id = RealmId([9u8; 32]);
    let group = Ulid::from_bytes([3u8; 16]);
    let doc = Ulid::from_bytes([4u8; 16]);
    let first = Ulid::from_bytes([1u8; 16]);
    let second = Ulid::from_bytes([2u8; 16]);
    let third = Ulid::from_bytes([3u8; 16]);
    let holder_a = AuditPageResponse {
        records: vec![
            entry(group, doc, first, realm_id),
            entry(group, doc, third, realm_id),
        ],
        next_start_after: Some(metadata_audit_key(group, doc, third).to_vec()),
    };
    let holder_b = AuditPageResponse {
        records: vec![
            entry(group, doc, first, realm_id),
            entry(group, doc, second, realm_id),
        ],
        next_start_after: None,
    };

    let node_a = iroh::SecretKey::from_bytes(&[5u8; 32]).public();
    let node_b = iroh::SecretKey::from_bytes(&[6u8; 32]).public();
    let mut merged = batch(node_a, realm_id, group, Some(doc), holder_a);
    merged.merge(batch(node_b, realm_id, group, Some(doc), holder_b));
    // horizon is holder_a's last key (third); every key <= third is complete.
    assert_eq!(merged.records.len(), 3);
    assert_eq!(
        merged.horizon,
        Some(metadata_audit_key(group, doc, third).to_vec())
    );
}

#[test]
fn limit_bounds_page() {
    let realm_id = RealmId([9u8; 32]);
    let group = Ulid::from_bytes([3u8; 16]);
    let doc = Ulid::from_bytes([4u8; 16]);
    let ids = [
        Ulid::from_bytes([1u8; 16]),
        Ulid::from_bytes([2u8; 16]),
        Ulid::from_bytes([3u8; 16]),
    ];
    // Each page fits the limit; together they hold one record more than the page shows.
    let page = |ids: &[Ulid]| AuditPageResponse {
        records: ids
            .iter()
            .map(|id| entry(group, doc, *id, realm_id))
            .collect(),
        next_start_after: None,
    };

    let node = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
    let other = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let mut operation = ListAuditOperation::new(
        AuditPageRequest {
            auth_token: None,
            config_digest: [0u8; 32],
            realm_id,
            group_id: group,
            document_id: Some(doc),
            start_after: None,
            limit: 2,
        },
        node,
        true,
        vec![node, other],
    );
    let pages = [(node, page(&ids[..2])), (other, page(&ids[2..]))];
    let mut results = vec![empty_local()];
    results.extend(peer_pages(&mut operation, &pages));
    let aggregate = aggregate(&mut operation, results).unwrap();
    assert_eq!(aggregate.records.len(), 2);
    assert!(aggregate.next_cursor.is_some());
}

#[tokio::test]
async fn local_page_paging() {
    // Cursor paging walks the group's records; a document filter narrows.
    let storage = MemoryStorage::open();
    let context = DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let realm_id = RealmId([9u8; 32]);
    let group_id = Ulid::from_bytes([3u8; 16]);
    let first_doc = Ulid::from_bytes([4u8; 16]);
    let second_doc = Ulid::from_bytes([5u8; 16]);
    for (document_id, audit_id) in [
        (first_doc, Ulid::from_bytes([6u8; 16])),
        (first_doc, Ulid::from_bytes([7u8; 16])),
        (second_doc, Ulid::from_bytes([8u8; 16])),
    ] {
        let row = audit_entry(&record(group_id, document_id, realm_id), audit_id).unwrap();
        aruna_runner::testing::write_entries(&context.storage_handle, vec![row]).await;
    }

    let first = aruna_runner::driver::drive(
        LocalPageOperation::new(realm_id, group_id, None, None, 2),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(first.records.len(), 2);
    let cursor = first.next_start_after.expect("more records");

    let second = aruna_runner::driver::drive(
        LocalPageOperation::new(realm_id, group_id, None, Some(cursor), 2),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(second.records.len(), 1);
    assert_eq!(second.records[0].record.document_id, second_doc);

    let filtered = aruna_runner::driver::drive(
        LocalPageOperation::new(realm_id, group_id, Some(second_doc), None, 50),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(filtered.records.len(), 1);

    let foreign = aruna_runner::driver::drive(
        LocalPageOperation::new(realm_id, Ulid::from_bytes([99u8; 16]), None, None, 50),
        &context,
    )
    .await
    .unwrap();
    assert!(foreign.records.is_empty());
}

#[test]
fn local_page_calls() {
    let realm_id = RealmId([3u8; 32]);
    let group_id = Ulid::from_bytes([4u8; 16]);
    let document_id = Ulid::from_bytes([5u8; 16]);
    let mut prefix = group_id.to_bytes().to_vec();
    prefix.extend_from_slice(&document_id.to_bytes());
    let mut cursor = prefix.clone();
    cursor.resize(AUDIT_KEY_BYTES, 7);
    let after = Some(cursor);
    let mut operation =
        LocalPageOperation::new(realm_id, group_id, Some(document_id), after.clone(), 0);
    assert_eq!(
        operation.first(),
        Ok(Next::Call(IoCall::Page {
            space: METADATA_AUDIT_KEYSPACE,
            prefix: prefix.into(),
            after: after.map(Key::from),
            limit: 1,
        }))
    );
    let empty = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    let Ok(Next::Done(page)) = operation.next(empty) else {
        panic!("expected the page");
    };
    assert!(page.records.is_empty() && page.next_start_after.is_none());
    let broken = IoResult::Page {
        rows: vec![(vec![1u8].into(), vec![0xff].into())],
        next: None,
    };
    assert!(matches!(
        operation.next(broken),
        Err(ListAuditError::Storage(_))
    ));
}
