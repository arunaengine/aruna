//! Tests vault routing and the checks of forwarded vault requests as calls and results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::identity::user::vault::VaultChange;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn user() -> UserId {
    UserId::local(Ulid::from_bytes([2; 16]), realm())
}

fn bearer() -> Option<AuthToken> {
    Some(AuthToken::bearer("caller-token").unwrap())
}

fn auth() -> AuthContext {
    AuthContext::new(user(), realm())
}

fn append_config() -> AppendVaultConfig {
    AppendVaultConfig {
        node_id: node(1),
        realm_id: realm(),
        user_id: user(),
        record_id: Ulid::from_bytes([3; 16]),
        change: VaultChange::Delete,
        now_ms: 5,
    }
}

fn answer<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(ChildOutcome::new(result))
}

fn checked(result: Result<AuthContext, PeerAuthRefusal>) -> IoResult {
    answer(result)
}

fn config_answer(config: RealmConfigDocument) -> IoResult {
    answer(Ok::<_, GetConfigError>(config))
}

fn server_config() -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 2);
    config.ensure_node(node(2), RealmNodeKind::Server);
    config
}

fn forwarding() -> AppendRoutedOperation {
    let mut operation = AppendRoutedOperation::new(append_config(), bearer());
    operation.first().unwrap();
    let missed = AppendVaultError::NotHolder {
        holders: vec![node(4)],
    };
    let turn = operation.next(answer(Err::<VaultAppended, _>(missed)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    operation
}

fn holder_says(message: MetadataTransportMessage) -> IoResult {
    answer(Ok::<_, HolderWriteError>(message))
}

#[test]
fn local_append_finishes() {
    let mut operation = AppendRoutedOperation::new(append_config(), None);
    operation.first().unwrap();
    let appended = VaultAppended::Heads(Vec::new());
    assert_eq!(
        operation.next(answer(Ok::<_, AppendVaultError>(appended.clone()))),
        Ok(Next::Done(appended))
    );
}

#[test]
fn holder_answer_returned() {
    let appended = VaultAppended::Heads(Vec::new());
    let message = MetadataTransportMessage::ForwardedVaultChange {
        result: Ok(appended.clone()),
    };
    assert_eq!(
        forwarding().next(holder_says(message)),
        Ok(Next::Done(appended))
    );
}

#[test]
fn holder_refusal_kept() {
    let message = MetadataTransportMessage::ForwardedVaultChange {
        result: Err(VaultRefusal::TooManyKeys),
    };
    assert_eq!(
        forwarding().next(holder_says(message)),
        Err(VaultRouteError::Refused(VaultRefusal::TooManyKeys))
    );
}

#[test]
fn odd_answer_undeliverable() {
    let turn = forwarding().next(holder_says(MetadataTransportMessage::WriteNotFound));
    assert!(matches!(
        turn,
        Err(VaultRouteError::Forward(HolderWriteError::Undeliverable(_)))
    ));
}

fn caller() -> VaultCallerOperation {
    let mut operation = VaultCallerOperation::new(node(2), realm(), bearer());
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    operation
}

#[test]
fn caller_needs_bearer() {
    let mut operation = VaultCallerOperation::new(node(2), realm(), None);
    assert_eq!(operation.first(), Err(MetadataReadError::Unauthorized));
}

#[test]
fn caller_names_user() {
    let mut operation = caller();
    operation.next(checked(Ok(auth()))).unwrap();
    assert_eq!(
        operation.next(config_answer(server_config())),
        Ok(Next::Done(user()))
    );
}

#[test]
fn restricted_caller_forbidden() {
    let mut operation = caller();
    let restricted = AuthContext {
        path_restrictions: Some(Vec::new()),
        ..auth()
    };
    operation.next(checked(Ok(restricted))).unwrap();
    assert_eq!(
        operation.next(config_answer(server_config())),
        Err(MetadataReadError::Forbidden)
    );
}

#[test]
fn refused_peer_stops() {
    assert_eq!(
        caller().next(checked(Err(PeerAuthRefusal::Unauthorized))),
        Err(MetadataReadError::Unauthorized)
    );
}

fn change_message() -> MetadataTransportMessage {
    MetadataTransportMessage::ForwardVaultChange {
        auth_token: bearer(),
        record_id: Ulid::from_bytes([3; 16]),
        change: Box::new(VaultChange::Delete),
        created_at_ms: 5,
    }
}

fn applying() -> ApplyVaultOperation {
    let local = Some((node(1), realm()));
    let mut operation = ApplyVaultOperation::new(local, node(2), change_message());
    operation.first().unwrap();
    operation
}

#[test]
fn apply_reports_denial() {
    let denied = answer(Err::<UserId, _>(MetadataReadError::Forbidden));
    assert_eq!(
        applying().next(denied),
        Ok(Next::Done(MetadataTransportMessage::ForwardedWriteDenied {
            error: WriteAuthError::Forbidden,
        }))
    );
}

#[test]
fn apply_maps_refusal() {
    let mut operation = applying();
    let turn = operation.next(answer(Ok::<_, MetadataReadError>(user())));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let full = answer(Err::<VaultAppended, _>(AppendVaultError::TooManyKeys));
    assert_eq!(
        operation.next(full),
        Ok(Next::Done(MetadataTransportMessage::ForwardedVaultChange {
            result: Err(VaultRefusal::TooManyKeys),
        }))
    );
}

#[test]
fn apply_rejects_other() {
    let mut operation =
        ApplyVaultOperation::new(None, node(2), MetadataTransportMessage::WriteNotFound);
    assert!(matches!(
        operation.first(),
        Ok(Next::Done(MetadataTransportMessage::Reject(_)))
    ));
}

fn serving(query: VaultQuery) -> ServeVaultOperation {
    let local = Some((node(1), realm()));
    let mut operation = ServeVaultOperation::new(local, node(2), user(), query);
    operation.first().unwrap();
    operation
}

#[test]
fn keys_need_infrastructure() {
    let config = RealmConfigDocument::new(realm(), Vec::new(), 2);
    assert_eq!(
        serving(VaultQuery::Keys).next(config_answer(config)),
        Err(MetadataReadError::Forbidden)
    );
}

#[test]
fn foreign_heads_forbidden() {
    let query = VaultQuery::Heads {
        auth_token: bearer(),
    };
    let mut operation = serving(query);
    let turn = operation.next(config_answer(server_config()));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let other = UserId::local(Ulid::from_bytes([9; 16]), realm());
    assert_eq!(
        operation.next(answer(Ok::<_, MetadataReadError>(other))),
        Err(MetadataReadError::Forbidden)
    );
}

#[test]
fn serve_needs_network() {
    let mut operation = ServeVaultOperation::new(None, node(2), user(), VaultQuery::Keys);
    assert_eq!(operation.first(), Err(MetadataReadError::Unavailable));
}

#[test]
fn serves_heads_page() {
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 2);
    config.seed_default_placement();
    config.ensure_node(node(1), RealmNodeKind::Server);
    config.ensure_node(node(2), RealmNodeKind::Server);
    let after = Ulid::from_bytes([5; 16]);
    let query = VaultQuery::HeadsPage {
        auth_token: bearer(),
        after,
    };
    let mut operation = serving(query);
    operation.next(config_answer(config)).unwrap();
    let Ok(Next::Call(IoCall::Child(mut child))) =
        operation.next(answer(Ok::<_, MetadataReadError>(user())))
    else {
        panic!("expected paged local read");
    };
    let expected = aruna_core::structs::identity::user::vault::user_record_key(user(), after);
    let effects = child.start();
    assert!(matches!(
        effects.first(),
        Some(aruna_core::effects::Effect::Storage(
            aruna_core::effects::StorageEffect::Iter {
                start: Some(aruna_core::effects::IterStart::After(key)),
                ..
            }
        )) if key == &expected
    ));
}

type Store = std::collections::BTreeMap<
    (aruna_core::types::KeySpace, aruna_core::types::Key),
    aruna_core::types::Value,
>;

fn two_holders() -> (aruna_core::types::Value, Vec<NodeId>) {
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 2);
    config.seed_default_placement();
    config.ensure_node(node(1), RealmNodeKind::Server);
    config.ensure_node(node(2), RealmNodeKind::Server);
    let actor = aruna_core::structs::identity::auth::Actor {
        node_id: node(1),
        user_id: user(),
        realm_id: realm(),
    };
    (
        config.to_bytes(&actor).unwrap().into(),
        vec![node(1), node(2)],
    )
}

fn signed_head(seed: u8, id: u8, payload: Option<&str>) -> VaultRevision {
    let secret = iroh::SecretKey::from_bytes(&[seed; 32]);
    let mut head = VaultRevision {
        realm_id: realm(),
        user_id: user(),
        revision_id: Ulid::from_bytes([id; 16]),
        predecessors: Vec::new(),
        payload: payload.map(str::to_string),
        node_id: secret.public(),
        placement: aruna_core::structs::placement::record::PlacementRef::NIL,
        created_at_ms: 1,
        signature: None,
    };
    head.signature = Some(secret.sign(&head.signing_bytes().unwrap()));
    head
}

fn iter_store(
    store: &Store,
    space: aruna_core::types::KeySpace,
    prefix: Option<aruna_core::types::Key>,
    start: Option<aruna_core::effects::IterStart>,
    limit: usize,
) -> (
    Vec<(aruna_core::types::Key, aruna_core::types::Value)>,
    Option<aruna_core::types::Key>,
) {
    use aruna_core::effects::IterStart;
    let mut rows: Vec<_> = store
        .iter()
        .filter(|((row_space, key), _)| {
            *row_space == space
                && prefix
                    .as_ref()
                    .is_none_or(|pref| key.starts_with(pref.as_ref()))
                && match &start {
                    None => true,
                    Some(IterStart::After(after)) => key > after,
                    Some(IterStart::At(at)) => key >= at,
                    Some(IterStart::Before(_)) => unreachable!("no read goes backwards here"),
                }
        })
        .take(limit + 1)
        .map(|((_, key), value)| (key.clone(), value.clone()))
        .collect();
    let next = if rows.len() > limit {
        rows.truncate(limit);
        rows.last().map(|(key, _)| key.clone())
    } else {
        None
    };
    (rows, next)
}

type PeerFn<'a> = &'a mut dyn FnMut(
    aruna_core::effects::MetadataRequestEffect,
) -> Result<Vec<u8>, aruna_core::events::PeerRequestError>;

fn run_effect(
    effect: aruna_core::effects::Effect,
    store: &mut Store,
    secret: &iroh::SecretKey,
    peer: PeerFn<'_>,
) -> aruna_core::events::Event {
    use aruna_core::effects::{Effect, NetEffect, StorageEffect};
    use aruna_core::events::{
        Event, GroupEvent, GroupResult, MetadataAnswer, NetEvent, StorageEvent, VaultSignEvent,
    };
    use aruna_core::task::{TaskEffect, TaskEvent};
    match effect {
        Effect::Storage(StorageEffect::StartTransaction { .. }) => {
            Event::Storage(StorageEvent::TransactionStarted {
                txn_id: Ulid::from_bytes([1; 16]),
            })
        }
        Effect::Storage(StorageEffect::CommitTransaction { txn_id }) => {
            Event::Storage(StorageEvent::TransactionCommitted {
                txn_id,
                sequence: 1,
            })
        }
        Effect::Storage(StorageEffect::AbortTransaction { txn_id }) => {
            Event::Storage(StorageEvent::TransactionAborted { txn_id })
        }
        Effect::Storage(StorageEffect::BatchRead { reads, .. }) => {
            let values = reads
                .into_iter()
                .map(|(space, key)| {
                    let value = store.get(&(space, key.clone())).cloned();
                    (key, value)
                })
                .collect();
            Event::Storage(StorageEvent::BatchReadResult { values })
        }
        Effect::Storage(StorageEffect::Iter {
            key_space,
            prefix,
            start,
            limit,
            ..
        }) => {
            let (values, next_start_after) = iter_store(store, key_space, prefix, start, limit);
            Event::Storage(StorageEvent::IterResult {
                values,
                next_start_after,
            })
        }
        Effect::Storage(StorageEffect::BatchWrite { writes, .. }) => {
            let entries = writes
                .into_iter()
                .map(|(space, key, value)| {
                    store.insert((space, key.clone()), value);
                    (space, key)
                })
                .collect();
            Event::Storage(StorageEvent::BatchWriteResult { entries })
        }
        Effect::Storage(StorageEffect::BatchDelete { deletes, .. }) => {
            for entry in &deletes {
                store.remove(entry);
            }
            Event::Storage(StorageEvent::BatchDeleteResult { entries: deletes })
        }
        Effect::Net(NetEffect::VaultSign(mut records)) => {
            if let VaultRecords::Heads(heads) = &mut *records {
                for head in heads {
                    head.signature = Some(secret.sign(&head.signing_bytes().unwrap()));
                }
            }
            Event::Net(NetEvent::VaultSign(VaultSignEvent::Signed(records)))
        }
        Effect::Net(NetEffect::MetadataRequest(req)) => {
            let peer_id = req.peer;
            let result = peer(*req);
            Event::Net(NetEvent::MetadataAnswer(Box::new(MetadataAnswer {
                peer: peer_id,
                elapsed: Duration::ZERO,
                result,
            })))
        }
        Effect::Group(group) => {
            let mut results = Vec::with_capacity(group.members.len());
            for member in group.members {
                let event = run_effect(member, store, secret, peer);
                results.push(GroupResult::Done(Box::new(event)));
            }
            Event::Group(GroupEvent::Finished { results })
        }
        Effect::SubOperation(mut sub) => {
            sub.seed(1);
            sub.stamp(5);
            let mut effects = sub.start();
            while !sub.is_complete() {
                let next = effects.into_iter().next().expect("sub effect");
                let event = run_effect(next, store, secret, peer);
                effects = sub.step(event);
            }
            sub.finalize()
        }
        Effect::Task(
            TaskEffect::ResetTimer { key, after } | TaskEffect::ScheduleIdleTimer { key, after },
        ) => Event::Task(TaskEvent::TimerScheduled { key, after }),
        other => panic!("unexpected effect: {other:?}"),
    }
}

fn run_op<O: Operation>(
    operation: O,
    store: &mut Store,
    secret: &iroh::SecretKey,
    peer: PeerFn<'_>,
) -> Result<O::Output, O::Error> {
    let mut run = aruna_core::calls::CallRun::new(operation);
    run.seed(1);
    run.stamp(5);
    let mut effects = run.start();
    while !run.is_complete() {
        let next = effects.into_iter().next().expect("run effect");
        let event = run_effect(next, store, secret, peer);
        effects = run.step(event);
    }
    run.finalize()
}

fn serve_heads(store: &Store, req: aruna_core::effects::MetadataRequestEffect) -> Vec<u8> {
    use aruna_core::keyspaces::VAULT_REVISION_KEYSPACE;
    use aruna_core::structs::identity::user::vault::{
        MAX_VAULT_HEADS, user_record_key, user_record_prefix,
    };
    let MetadataTransportMessage::FetchVaultRecords { user_id, query } =
        aruna_core::metadata::protocol::decode_message(&req.frame).unwrap()
    else {
        panic!("expected vault fetch");
    };
    let start = match query {
        VaultQuery::Heads { .. } => None,
        VaultQuery::HeadsPage { after, .. } => Some(aruna_core::effects::IterStart::After(
            user_record_key(user_id, after),
        )),
        VaultQuery::Keys => panic!("expected heads query"),
    };
    let (rows, _) = iter_store(
        store,
        VAULT_REVISION_KEYSPACE,
        Some(user_record_prefix(user_id)),
        start,
        MAX_VAULT_HEADS,
    );
    let heads: Vec<_> = rows
        .into_iter()
        .map(|(_, value)| VaultRevision::from_bytes(&value).unwrap())
        .collect();
    let reply = MetadataTransportMessage::FetchedVaultRecords {
        result: Ok(VaultRecords::Heads(heads)),
    };
    aruna_core::metadata::protocol::encode_message(&reply).unwrap()
}

fn apply_vault(
    store: &mut Store,
    revision: &VaultRevision,
) -> aruna_core::document_apply::events::ApplyOutcome {
    let topic = irokle::TopicId::from_bytes([1u8; 32]);
    let peer = irokle::PeerId::from_bytes(*revision.node_id.as_bytes());
    let actor_id = irokle::actor_id_for(topic, peer);
    let plan = aruna_core::document_apply::events::ApplyEventPlan {
        topic_id: topic,
        actor_id,
        realm_id: realm(),
        identity: aruna_core::structs::sync_quarantine::SyncQuarantineIdentity {
            topic,
            actor: actor_id,
            actor_seq: 1,
            position: 0,
        },
        event: aruna_core::document::DocumentEvent::Upsert {
            event_id: revision.revision_id,
            target: revision.target(),
            bytes: revision.to_bytes().unwrap(),
            change: revision.sync_change(),
        },
    };
    let secret = iroh::SecretKey::from_bytes(&[1; 32]);
    run_op(
        aruna_core::row_plan::PlanOperation::new(plan),
        store,
        &secret,
        &mut |_| panic!("apply needs no peer"),
    )
    .unwrap()
}

fn live_heads(records: VaultRecords) -> Vec<VaultRevision> {
    let VaultRecords::Heads(heads) = records else {
        panic!("expected heads");
    };
    heads.into_iter().filter(|h| h.payload.is_some()).collect()
}

#[test]
fn delete_retires_remote() {
    // Holder 2 saved while holder 1 was away; GET, DELETE and GET stay empty after sync.
    use super::super::read::ReadVaultOperation;
    use aruna_core::keyspaces::{REALM_CONFIG_KEYSPACE, VAULT_REVISION_KEYSPACE};
    use aruna_core::structs::identity::user::vault::user_record_key;

    let (config_bytes, holders) = two_holders();
    let config_key = DocumentTarget::RealmConfig { realm_id: realm() }.storage_key();
    let mut store_1 = Store::from([(
        (REALM_CONFIG_KEYSPACE, config_key.clone()),
        config_bytes.clone(),
    )]);
    let mut store_2 = Store::from([((REALM_CONFIG_KEYSPACE, config_key), config_bytes)]);
    let saved = signed_head(2, 1, Some("sealed"));
    store_2.insert(
        (
            VAULT_REVISION_KEYSPACE,
            user_record_key(user(), saved.revision_id),
        ),
        saved.to_bytes().unwrap().into(),
    );

    let secret_1 = iroh::SecretKey::from_bytes(&[1; 32]);
    let read_cfg = |node_id| ReadVaultConfig {
        node_id,
        realm_id: realm(),
        user_id: user(),
        query: VaultQuery::Heads {
            auth_token: bearer(),
        },
        deadline: Duration::from_secs(10),
    };

    // 1. GET on returning holder 1 fetches the saved head from peer holder 2.
    let before = run_op(
        ReadVaultOperation::new(read_cfg(holders[0])),
        &mut store_1,
        &secret_1,
        &mut |req| Ok(serve_heads(&store_2, req)),
    )
    .unwrap();
    assert_eq!(live_heads(before).len(), 1);

    // 2. DELETE on returning holder 1 resolves peer holder 2's head and writes a delete marker.
    let VaultAppended::Heads(markers) = run_op(
        AppendRoutedOperation::new(append_config(), bearer()),
        &mut store_1,
        &secret_1,
        &mut |req| Ok(serve_heads(&store_2, req)),
    )
    .unwrap() else {
        panic!("expected delete marker");
    };
    assert_eq!(markers.len(), 1);
    assert!(markers[0].payload.is_none());
    assert_eq!(markers[0].predecessors, vec![saved.revision_id]);

    // 3. Next GET on holder 1 sees the delete marker and returns no live heads.
    let after = run_op(
        ReadVaultOperation::new(read_cfg(holders[0])),
        &mut store_1,
        &secret_1,
        &mut |req| Ok(serve_heads(&store_2, req)),
    )
    .unwrap();
    assert!(live_heads(after).is_empty());

    // 4. Replication in both directions keeps both holders empty.
    let skipped = apply_vault(&mut store_1, &saved);
    assert_eq!(
        skipped,
        aruna_core::document_apply::events::ApplyOutcome::Skipped
    );
    assert!(matches!(
        apply_vault(&mut store_2, &markers[0]),
        aruna_core::document_apply::events::ApplyOutcome::Applied { .. }
    ));
    let secret_2 = iroh::SecretKey::from_bytes(&[2; 32]);
    for (holder, store, secret) in [
        (holders[0], &mut store_1, &secret_1),
        (holders[1], &mut store_2, &secret_2),
    ] {
        let synced = run_op(
            ReadVaultOperation::new(read_cfg(holder)),
            store,
            secret,
            &mut |_| panic!("local marker answers without peers"),
        )
        .unwrap();
        assert!(live_heads(synced).is_empty());
    }
}

#[test]
fn delete_finds_newer() {
    // Holder 1 returns with an older save; holder 2 replaced it meanwhile. While holder 2 is off,
    // what lies on holder 1 is deleted alone.
    use aruna_core::keyspaces::{REALM_CONFIG_KEYSPACE, VAULT_REVISION_KEYSPACE};
    use aruna_core::structs::identity::user::vault::user_record_key;
    let (config_bytes, _) = two_holders();
    let config_key = DocumentTarget::RealmConfig { realm_id: realm() }.storage_key();
    let config_row = ((REALM_CONFIG_KEYSPACE, config_key), config_bytes);
    let stored = |id| {
        let head = signed_head(2, id, Some("sealed"));
        let key = user_record_key(user(), head.revision_id);
        let value = head.to_bytes().unwrap().into();
        ((VAULT_REVISION_KEYSPACE, key), value)
    };
    let secret_1 = iroh::SecretKey::from_bytes(&[1; 32]);
    let store_2 = Store::from([stored(2)]);
    for (reachable, retired) in [(true, vec![1, 2]), (false, vec![1])] {
        let mut store_1 = Store::from([config_row.clone(), stored(1)]);
        let deleted = run_op(
            AppendRoutedOperation::new(append_config(), bearer()),
            &mut store_1,
            &secret_1,
            &mut |req| match reachable {
                true => Ok(serve_heads(&store_2, req)),
                false => Err(aruna_core::events::PeerRequestError::TimedOut),
            },
        );
        let Ok(VaultAppended::Heads(markers)) = deleted else {
            panic!("expected a delete marker, got {deleted:?}");
        };
        let retired: Vec<_> = (retired.iter())
            .map(|id| Ulid::from_bytes([*id; 16]))
            .collect();
        assert_eq!(markers[0].predecessors, retired);
    }
}

#[test]
fn delete_requires_peers() {
    // Unreachable peers fail DELETE instead of returning 204; empty peers return 204 unwritten.
    use aruna_core::keyspaces::{REALM_CONFIG_KEYSPACE, VAULT_REVISION_KEYSPACE};
    let (config_bytes, _) = two_holders();
    let config_key = DocumentTarget::RealmConfig { realm_id: realm() }.storage_key();
    let mut store_1 = Store::from([((REALM_CONFIG_KEYSPACE, config_key), config_bytes)]);
    let store_2 = Store::new();
    let secret_1 = iroh::SecretKey::from_bytes(&[1; 32]);

    let failed = run_op(
        AppendRoutedOperation::new(append_config(), bearer()),
        &mut store_1,
        &secret_1,
        &mut |_| Err(aruna_core::events::PeerRequestError::TimedOut),
    );
    assert!(matches!(
        failed,
        Err(VaultRouteError::Forward(HolderWriteError::Undeliverable(_)))
    ));

    let empty = run_op(
        AppendRoutedOperation::new(append_config(), bearer()),
        &mut store_1,
        &secret_1,
        &mut |req| Ok(serve_heads(&store_2, req)),
    )
    .unwrap();
    assert_eq!(empty, VaultAppended::Heads(Vec::new()));
    assert!(
        store_1
            .keys()
            .all(|(space, _)| *space != VAULT_REVISION_KEYSPACE)
    );
}
