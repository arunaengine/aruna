//! Tests vault reads from holders: local reads, newest keys, fallbacks and unavailable answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::Effect;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::Effects;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn user(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), RealmId::from_bytes([3; 32]))
}

/// Four servers and two vault replicas, so the realm has holders and non-holders.
fn realm() -> (Value, Vec<NodeId>) {
    let mut config = RealmConfigDocument::new(user(7).realm_id, Vec::new(), 2);
    config.seed_default_placement();
    for seed in 1..=4 {
        config.ensure_node(node(seed), RealmNodeKind::Server);
    }
    let target = DocumentTarget::UserKey {
        realm_id: user(7).realm_id,
        user_id: user(7),
        record_id: Ulid::nil(),
    };
    let holders = plan_target_placement(&config, &target, Default::default())
        .unwrap()
        .unwrap()
        .holders;
    let actor = Actor {
        node_id: node(1),
        user_id: user(7),
        realm_id: user(7).realm_id,
    };
    (config.to_bytes(&actor).unwrap().into(), holders)
}

/// Starts a read on a holder or, with `holds` false, on a node outside the holder set.
fn started(holds: bool, query: VaultQuery) -> (ReadVaultOperation, ReadTurn, Vec<NodeId>) {
    let (config, holders) = realm();
    let node_id = if holds {
        holders[0]
    } else {
        (1..=4)
            .map(node)
            .find(|node| !holders.contains(node))
            .unwrap()
    };
    let mut operation = ReadVaultOperation::new(ReadVaultConfig {
        node_id,
        realm_id: user(7).realm_id,
        user_id: user(7),
        query,
        deadline: Duration::from_secs(10),
    });
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    let turn = operation.next(IoResult::Values(vec![Some(config)]));
    (operation, turn, holders)
}

fn fetched(operation: &mut ReadVaultOperation, fetched: VaultFetchEvent) -> ReadTurn {
    let event = Event::Net(NetEvent::VaultFetch(fetched));
    operation.next(IoResult::Event(Box::new(event)))
}

#[test]
fn fetches_from_holders() {
    let (mut operation, turn, holders) = started(false, VaultQuery::Keys);
    let Ok(Next::Call(IoCall::Child(child))) = turn else {
        panic!("expected a holder fetch child");
    };
    let effects: Effects = [Effect::SubOperation(child)].into_iter().collect();
    let (asked, request) = crate::tests::policy::fetch_requests(effects);
    assert_eq!(asked, holders);
    assert_eq!(
        request,
        MetadataTransportMessage::FetchVaultRecords {
            user_id: user(7),
            query: VaultQuery::Keys,
        }
    );
    // Every reached holder answered without records: the user has none.
    assert_eq!(
        fetched(&mut operation, VaultFetchEvent::NotFound),
        Ok(Next::Done(VaultRecords::Keys(Vec::new())))
    );
}

#[test]
fn reads_holder_locally() {
    let (_, turn, _) = started(true, VaultQuery::Keys);
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { prefix, .. })) if prefix == user_record_prefix(user(7))
    ));
}

/// 65 key records of user 7; records 1 and 65 are the newest.
fn key_rows() -> Vec<(Key, Value)> {
    (1..=65)
        .map(|id| {
            let record = UserKeyRecord {
                realm_id: user(7).realm_id,
                user_id: user(7),
                record_id: Ulid::from_bytes([id; 16]),
                key_id: format!("key-{id}"),
                public_key: [1; 32],
                fingerprint: aruna_core::vault_format::key_fingerprint(&[1; 32]),
                has_recovery: false,
                node_id: node(1),
                placement: PlacementRef::NIL,
                created_at_ms: if id == 1 || id == 65 { 2 } else { 1 },
                signature: None,
            };
            (
                record.target().storage_key(),
                record.to_bytes().unwrap().into(),
            )
        })
        .collect()
}

#[test]
fn reads_newest_keys() {
    let (mut operation, _, _) = started(true, VaultQuery::Keys);
    let rows = key_rows();
    let cursor = rows[63].0.clone();
    let turn = operation.next(IoResult::Page {
        rows: rows[..64].to_vec(),
        next: Some(cursor.clone()),
    });
    assert!(matches!(turn,
        Ok(Next::Call(IoCall::Page {
            after: Some(after), limit: MAX_KEY_RECORDS, ..
        })) if after == cursor));
    let turn = operation.next(IoResult::Page {
        rows: rows[64..].to_vec(),
        next: None,
    });
    let Ok(Next::Done(VaultRecords::Keys(keys))) = turn else {
        panic!("expected keys");
    };
    assert_eq!(keys.len(), MAX_KEY_RECORDS);
    assert_eq!(keys[0].record_id, Ulid::from_bytes([65; 16]));
    assert_eq!(keys[1].record_id, Ulid::from_bytes([1; 16]));
    assert!(
        !keys
            .iter()
            .any(|key| key.record_id == Ulid::from_bytes([2; 16]))
    );
}

#[test]
fn unavailable_stays_unavailable() {
    // No answer is never reported as an absent vault.
    let query = VaultQuery::Heads { auth_token: None };
    let (mut operation, _, _) = started(false, query);
    assert_eq!(
        fetched(
            &mut operation,
            VaultFetchEvent::Unavailable("down".to_string()),
        ),
        Err(ReadVaultError::Unavailable("down".to_string()))
    );
    let query = VaultQuery::Heads { auth_token: None };
    let (mut operation, _, _) = started(false, query);
    assert_eq!(
        fetched(&mut operation, VaultFetchEvent::Denied),
        Err(ReadVaultError::Denied)
    );
}

#[test]
fn rejects_foreign_records() {
    let foreign = VaultRevision {
        realm_id: user(8).realm_id,
        user_id: user(8),
        revision_id: Ulid::from_bytes([1; 16]),
        predecessors: Vec::new(),
        payload: Some("sealed".to_string()),
        node_id: node(1),
        placement: PlacementRef::NIL,
        created_at_ms: 1,
        signature: None,
    };
    let query = VaultQuery::Heads { auth_token: None };
    let (mut operation, _, _) = started(false, query);
    let answer = VaultFetchEvent::Fetched {
        holder: node(1),
        records: Box::new(VaultRecords::Heads(vec![foreign])),
    };
    assert_eq!(
        fetched(&mut operation, answer),
        Err(ReadVaultError::ForeignRecords)
    );
    // An answer of the other kind is refused too.
    let query = VaultQuery::Heads { auth_token: None };
    let (mut operation, _, _) = started(false, query);
    let answer = VaultFetchEvent::Fetched {
        holder: node(1),
        records: Box::new(VaultRecords::Keys(Vec::new())),
    };
    assert_eq!(
        fetched(&mut operation, answer),
        Err(ReadVaultError::ForeignRecords)
    );
}

fn key_record(node_id: NodeId) -> UserKeyRecord {
    UserKeyRecord {
        realm_id: user(7).realm_id,
        user_id: user(7),
        record_id: Ulid::from_bytes([1; 16]),
        key_id: "key-1".to_string(),
        public_key: [1; 32],
        fingerprint: aruna_core::vault_format::key_fingerprint(&[1; 32]),
        has_recovery: false,
        node_id,
        placement: PlacementRef::NIL,
        created_at_ms: 1,
        signature: None,
    }
}

fn vault_fetch() -> (Box<dyn SubOperation>, Vec<NodeId>) {
    let holders = vec![node(1), node(2)];
    let fetch = fetch_child(&VaultFetchEffect {
        holders: HolderList::new(holders.clone()).unwrap(),
        user_id: user(7),
        query: VaultQuery::Keys,
        deadline: Duration::from_secs(10),
    });
    (fetch, holders)
}

fn answer(peer: NodeId, seconds: u64, result: Result<VaultRecords, MetadataReadError>) -> Event {
    let message = MetadataTransportMessage::FetchedVaultRecords { result };
    let frame = aruna_core::metadata::protocol::encode_message(&message).unwrap();
    reply(peer, seconds, Ok(frame))
}

fn reply(
    peer: NodeId,
    seconds: u64,
    result: Result<Vec<u8>, aruna_core::events::PeerRequestError>,
) -> Event {
    Event::Net(NetEvent::MetadataAnswer(Box::new(
        aruna_core::events::MetadataAnswer {
            peer,
            elapsed: Duration::from_secs(seconds),
            result,
        },
    )))
}

fn timed_out(peer: NodeId) -> Event {
    reply(peer, 5, Err(aruna_core::events::PeerRequestError::TimedOut))
}

fn timeout_of(effects: &Effects) -> Duration {
    let Some(Effect::Net(aruna_core::effects::NetEffect::MetadataRequest(request))) =
        effects.first()
    else {
        panic!("expected a holder request, got {effects:?}");
    };
    request.timeout
}

#[test]
fn tries_later_holder() {
    // A silent holder spends only its share of the deadline; the next one still answers.
    let (mut fetch, holders) = vault_fetch();
    assert_eq!(timeout_of(&fetch.start()), Duration::from_secs(5));
    let next = fetch.step(timed_out(holders[0]));
    assert_eq!(timeout_of(&next), Duration::from_secs(5));
    let keys = VaultRecords::Keys(vec![key_record(node(2))]);
    assert!(
        fetch
            .step(answer(holders[1], 1, Ok(keys.clone())))
            .is_empty()
    );
    assert_eq!(
        fetch.finalize(),
        Event::Net(NetEvent::VaultFetch(VaultFetchEvent::Fetched {
            holder: holders[1],
            records: Box::new(keys),
        }))
    );
}

#[test]
fn preserves_fetch_results() {
    // Silence is unavailable, an empty answer is a miss, and a refusal ends the fetch.
    let empty = || Ok(VaultRecords::Keys(Vec::new()));
    let forbidden = || Err(MetadataReadError::Forbidden);
    let cases: [(Vec<Option<Event>>, VaultFetchEvent); 4] = [
        (
            vec![Some(timed_out(node(1))), Some(timed_out(node(2)))],
            VaultFetchEvent::Unavailable("no vault holder answered".to_string()),
        ),
        (
            vec![Some(answer(node(1), 1, empty())), Some(timed_out(node(2)))],
            VaultFetchEvent::NotFound,
        ),
        (
            vec![
                Some(timed_out(node(1))),
                Some(answer(node(2), 1, forbidden())),
            ],
            VaultFetchEvent::Denied,
        ),
        (
            vec![Some(answer(node(1), 1, forbidden())), None],
            VaultFetchEvent::Denied,
        ),
    ];
    for (events, expected) in cases {
        let (mut fetch, _) = vault_fetch();
        fetch.start();
        for event in events.into_iter().flatten() {
            fetch.step(event);
        }
        assert!(fetch.is_complete());
        assert_eq!(fetch.finalize(), Event::Net(NetEvent::VaultFetch(expected)));
    }
}

fn local_page(heads: bool, after: Option<Key>) -> Next<VaultRecords> {
    LocalRecordsOperation::new(user(7), heads).page(after)
}

#[test]
fn serves_newest_keys() {
    // A holder serves the newest key records over every page.
    let rows = key_rows();
    let cursor = rows[63].0.clone();
    let mut operation = LocalRecordsOperation::new(user(7), false);
    assert_eq!(operation.first(), Ok(local_page(false, None)));
    let answer = operation.next(IoResult::Page {
        rows: rows[..64].to_vec(),
        next: Some(cursor.clone()),
    });
    assert_eq!(answer, Ok(local_page(false, Some(cursor))));
    let answer = operation.next(IoResult::Page {
        rows: rows[64..].to_vec(),
        next: None,
    });
    let Ok(Next::Done(VaultRecords::Keys(keys))) = answer else {
        panic!("expected keys");
    };
    assert_eq!(keys.len(), MAX_KEY_RECORDS);
    assert_eq!(keys[0].record_id, Ulid::from_bytes([65; 16]));
    assert_eq!(keys[1].record_id, Ulid::from_bytes([1; 16]));
}

#[test]
fn serves_heads_once() {
    // Heads are bounded by one page; a cursor after it is not followed.
    let mut operation = LocalRecordsOperation::new(user(7), true);
    assert_eq!(operation.first(), Ok(local_page(true, None)));
    let answer = operation.next(IoResult::Page {
        rows: Vec::new(),
        next: Some(Key::from(vec![1u8])),
    });
    assert_eq!(answer, Ok(Next::Done(VaultRecords::Heads(Vec::new()))));
}

#[test]
fn local_read_failures() {
    // An undecodable row or an answer that is not a page answers unavailable.
    let mut operation = LocalRecordsOperation::new(user(7), false);
    operation.first().unwrap();
    let broken = vec![(Key::from(vec![1u8]), Value::from(vec![0xff; 3]))];
    let answer = operation.next(IoResult::Page {
        rows: broken,
        next: None,
    });
    assert_eq!(answer, Err(MetadataReadError::Unavailable));
    let mut operation = LocalRecordsOperation::new(user(7), false);
    operation.first().unwrap();
    assert_eq!(
        operation.next(IoResult::Done),
        Err(MetadataReadError::Unavailable)
    );
}

#[test]
fn fallback_fetches_keys() {
    // An empty local read asks peer holders so a fresh holder catches async-replicated keys.
    let (mut operation, turn, _) = started(true, VaultQuery::Keys);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
    let next = operation.next(IoResult::Page {
        rows: Vec::new(),
        next: None,
    });
    assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
    let secret = iroh::SecretKey::from_bytes(&[2; 32]);
    let mut key = key_record(secret.public());
    key.signature = Some(secret.sign(&key.signing_bytes().unwrap()));
    let answer = VaultFetchEvent::Fetched {
        holder: node(2),
        records: Box::new(VaultRecords::Keys(vec![key.clone()])),
    };
    assert_eq!(
        fetched(&mut operation, answer),
        Ok(Next::Done(VaultRecords::Keys(vec![key])))
    );
}

#[test]
fn fallback_handles_unavailable() {
    // Quiet peers after an empty local read yield no keys; unsigned fetched keys stay refused.
    let (mut operation, _, _) = started(true, VaultQuery::Keys);
    let next = operation.next(IoResult::Page {
        rows: Vec::new(),
        next: None,
    });
    assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(
        fetched(
            &mut operation,
            VaultFetchEvent::Unavailable("down".to_string()),
        ),
        Ok(Next::Done(VaultRecords::Keys(Vec::new())))
    );
    let (mut operation, _, _) = started(true, VaultQuery::Keys);
    let _ = operation.next(IoResult::Page {
        rows: Vec::new(),
        next: None,
    });
    let answer = VaultFetchEvent::Fetched {
        holder: node(2),
        records: Box::new(VaultRecords::Keys(vec![key_record(node(2))])),
    };
    assert_eq!(
        fetched(&mut operation, answer),
        Err(ReadVaultError::ForeignRecords)
    );
}

#[test]
fn fallback_fetches_heads() {
    // An empty local vault page asks peer holders, and quiet peers stay unavailable.
    let query = VaultQuery::Heads { auth_token: None };
    let (mut operation, turn, _) = started(true, query.clone());
    assert!(matches!(turn, Ok(Next::Call(IoCall::Page { .. }))));
    let next = operation.next(IoResult::Page {
        rows: Vec::new(),
        next: None,
    });
    assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
    let secret = iroh::SecretKey::from_bytes(&[2; 32]);
    let mut head = VaultRevision {
        realm_id: user(7).realm_id,
        user_id: user(7),
        revision_id: Ulid::from_bytes([1; 16]),
        predecessors: Vec::new(),
        payload: Some("sealed".to_string()),
        node_id: secret.public(),
        placement: PlacementRef::NIL,
        created_at_ms: 1,
        signature: None,
    };
    head.signature = Some(secret.sign(&head.signing_bytes().unwrap()));
    let answer = VaultFetchEvent::Fetched {
        holder: node(2),
        records: Box::new(VaultRecords::Heads(vec![head.clone()])),
    };
    assert_eq!(
        fetched(&mut operation, answer),
        Ok(Next::Done(VaultRecords::Heads(vec![head])))
    );
    let (mut unavailable, _, _) = started(true, query);
    let _ = unavailable.next(IoResult::Page {
        rows: Vec::new(),
        next: None,
    });
    assert_eq!(
        fetched(
            &mut unavailable,
            VaultFetchEvent::Unavailable("down".to_string()),
        ),
        Err(ReadVaultError::Unavailable("down".to_string()))
    );
}

fn signed_head(seed: u8, id: u8, payload: Option<&str>) -> VaultRevision {
    let secret = iroh::SecretKey::from_bytes(&[seed; 32]);
    let mut head = VaultRevision {
        realm_id: user(7).realm_id,
        user_id: user(7),
        revision_id: Ulid::from_bytes([id; 16]),
        predecessors: Vec::new(),
        payload: payload.map(str::to_string),
        node_id: secret.public(),
        placement: PlacementRef::NIL,
        created_at_ms: 1,
        signature: None,
    };
    head.signature = Some(secret.sign(&head.signing_bytes().unwrap()));
    head
}

fn peer_answers(answers: Vec<PeerAnswer>) -> IoResult {
    IoResult::Child(aruna_core::calls::ChildOutcome::new(Ok::<_, FetchError>(
        answers,
    )))
}

#[test]
fn pages_remote_heads() {
    // AllHeadsOperation pages remote holders via HeadsPage and rejects stalled cursors or silence.
    let (config, holders) = realm();
    let outsider = (1..=4)
        .map(node)
        .find(|node| !holders.contains(node))
        .unwrap();
    let mut operation = AllHeadsOperation::new(ReadVaultConfig {
        node_id: outsider,
        realm_id: user(7).realm_id,
        user_id: user(7),
        query: VaultQuery::Heads { auth_token: None },
        deadline: Duration::from_secs(10),
    });
    assert!(matches!(operation.first(), Ok(Next::Call(IoCall::Read(_)))));
    let turn = operation.next(IoResult::Values(vec![Some(config.clone())]));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));

    let all: Vec<_> = (1..=33)
        .map(|id| signed_head(2, id, Some(if id == 33 { "extra" } else { "same" })))
        .collect();
    let first = MetadataTransportMessage::FetchedVaultRecords {
        result: Ok(VaultRecords::Heads(all[..MAX_VAULT_HEADS].to_vec())),
    };
    let empty = MetadataTransportMessage::FetchedVaultRecords {
        result: Ok(VaultRecords::Heads(Vec::new())),
    };
    // Holder 0 returned a full page of 32 heads, so a second round asks for HeadsPage after #32.
    let turn = operation.next(peer_answers(vec![
        (holders[0], Ok(first.clone())),
        (holders[1], Ok(empty.clone())),
    ]));
    let Ok(Next::Call(IoCall::Child(mut child))) = turn else {
        panic!("expected second peer page");
    };
    let effects = child.start();
    let Some(Effect::Group(group)) = effects.first() else {
        panic!("expected fanout group");
    };
    assert_eq!(group.members.len(), 1);
    let Effect::Net(aruna_core::effects::NetEffect::MetadataRequest(req)) = &group.members[0]
    else {
        panic!("expected metadata request");
    };
    assert_eq!(req.peer, holders[0]);
    assert_eq!(
        aruna_core::metadata::protocol::decode_message(&req.frame).unwrap(),
        MetadataTransportMessage::FetchVaultRecords {
            user_id: user(7),
            query: VaultQuery::HeadsPage {
                auth_token: None,
                after: all[MAX_VAULT_HEADS - 1].revision_id,
            },
        }
    );
    let rest = MetadataTransportMessage::FetchedVaultRecords {
        result: Ok(VaultRecords::Heads(all[MAX_VAULT_HEADS..].to_vec())),
    };
    let Ok(Next::Done(heads)) = operation.next(peer_answers(vec![(holders[0], Ok(rest))])) else {
        panic!("expected all 33 heads");
    };
    assert_eq!(heads.len(), 33);
    assert_eq!(heads[32].payload.as_deref(), Some("extra"));

    // A non-advancing cursor is refused, and any silent holder aborts the read as unavailable.
    let mut stalled = AllHeadsOperation::from_peers(
        ReadVaultConfig {
            node_id: outsider,
            realm_id: user(7).realm_id,
            user_id: user(7),
            query: VaultQuery::Heads { auth_token: None },
            deadline: Duration::from_secs(10),
        },
        vec![holders[0]],
    );
    assert!(matches!(stalled.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert!(matches!(
        stalled.next(peer_answers(vec![(holders[0], Ok(first.clone()))])),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(
        stalled.next(peer_answers(vec![(holders[0], Ok(first))])),
        Err(ReadVaultError::ForeignRecords)
    );

    let mut quiet = AllHeadsOperation::new(ReadVaultConfig {
        node_id: outsider,
        realm_id: user(7).realm_id,
        user_id: user(7),
        query: VaultQuery::Heads { auth_token: None },
        deadline: Duration::from_secs(10),
    });
    quiet.first().unwrap();
    quiet.next(IoResult::Values(vec![Some(config)])).unwrap();
    assert!(matches!(
        quiet.next(peer_answers(vec![
            (holders[0], Ok(empty)),
            (holders[1], Err("TimedOut".to_string())),
        ])),
        Err(ReadVaultError::Unavailable(_))
    ));
}
