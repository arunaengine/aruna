//! Tests sync peer selection, fan-out cursors and the inbound stream and byte budgets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::{
    DocumentSyncService, FRAME_LEN_LIMIT, INBOUND_FRAME_TIMEOUT, INBOUND_GLOBAL_BYTES,
    INBOUND_PEER_BYTES, INBOUND_PEER_STREAMS, INBOUND_STREAM_TIMEOUT, InboundByteReservation,
    InboundSyncBudget, OUTBOUND_PEER_LIMIT, PeerSelection, SYNC_FANOUT_KEYSPACE, SYNC_STREAM_BYTES,
    select_sync_peers,
};
use super::publish_runs::{create_shards, runs_on, shard_topic};
use super::*;
use crate::document_sync::cursor::advance_cursor;
use crate::document_sync::cursor::current_cursor;
use crate::document_sync::cursor::read_sync_frame;
use crate::document_sync::cursor::remove_cursor;
use crate::error::NetError;
use crate::streams::sent_stream;
use crate::test_support::sync_options;
use ::irokle::PeerId;
use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions};
use std::collections::BTreeSet;
use std::sync::Arc;

fn group_sync_topics<F>(
    topic_ids: &[::irokle::TopicId],
    mut select: F,
) -> BTreeMap<BTreeSet<PeerId>, (PeerSelection, Vec<::irokle::TopicId>)>
where
    F: FnMut(::irokle::TopicId) -> PeerSelection,
{
    let mut groups: BTreeMap<BTreeSet<PeerId>, (PeerSelection, Vec<::irokle::TopicId>)> =
        BTreeMap::new();
    for topic_id in topic_ids.iter().copied() {
        let selection = select(topic_id);
        let selected = selection.peers.clone();
        if let Some((group, topics)) = groups.get_mut(&selected) {
            group.truncated |= selection.truncated;
            topics.push(topic_id);
        } else {
            groups.insert(selected, (selection, vec![topic_id]));
        }
    }
    groups
}

#[test]
fn budget_caps_streams() {
    // Per-peer and global caps hold, and dropping a permit restores both.
    let budget = Arc::new(InboundSyncBudget::default());
    let mut held = Vec::new();
    for _ in 0..INBOUND_PEER_STREAMS {
        held.push(budget.acquire(peer(1)).expect("within per-peer budget"));
    }
    assert!(budget.acquire(peer(1)).is_none());
    assert!(budget.acquire(peer(2)).is_some());

    held.pop();
    assert!(budget.acquire(peer(1)).is_some());

    let mut fill = Vec::new();
    for seed in 10..u8::MAX {
        match budget.acquire(peer(seed)) {
            Some(permit) => fill.push(permit),
            None => break,
        }
    }
    assert!(budget.acquire(peer(3)).is_none());
    fill.clear();
    assert!(budget.acquire(peer(3)).is_some());
}

#[test]
fn inbound_timeout_order() {
    assert!(INBOUND_FRAME_TIMEOUT < INBOUND_STREAM_TIMEOUT);
}

#[test]
fn sync_peers_bounded() {
    let selection = select_sync_peers((1u8..=32).map(peer), peer(0), b"document-sync-subject", 0);

    assert_eq!(selection.peers.len(), OUTBOUND_PEER_LIMIT);
    assert!(selection.truncated);
    assert!(!selection.peers.contains(&peer(0)));
}

#[test]
fn sync_peers_dedup() {
    let candidates = (1u8..=9).map(peer).collect::<Vec<_>>();
    let selection = select_sync_peers(
        candidates.iter().copied().chain(candidates.iter().copied()),
        peer(0),
        b"document-sync-subject",
        0,
    );

    assert_eq!(selection.peers.len(), OUTBOUND_PEER_LIMIT);
    assert!(selection.truncated);
}

#[test]
fn sync_peers_cover() {
    let candidates = (1u8..=17).map(peer).collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    let rounds = candidates.len().div_ceil(OUTBOUND_PEER_LIMIT);
    for round in 0..rounds as u64 {
        seen.extend(
            select_sync_peers(
                candidates.iter().copied(),
                peer(0),
                b"document-sync-subject",
                round,
            )
            .peers,
        );
    }

    assert_eq!(seen, candidates);
}

#[test]
fn fanout_cursor_restart() {
    for database in DatabaseKind::DURABLE {
        restart_cursor(*database);
    }
}

fn restart_cursor(database: DatabaseKind) {
    let root = TempDir::new().expect("fanout cursor tempdir");
    let topic_id = topic(42);
    {
        let db = Database::open(database, root.path(), OpenOptions::new())
            .expect("fanout cursor database");
        let cursors = db
            .keyspace(SYNC_FANOUT_KEYSPACE, KeyspaceOptions::default())
            .expect("fanout cursor keyspace");
        assert_eq!(
            current_cursor(&cursors, topic_id, test_genesis(1)).expect("first cursor"),
            0
        );
        advance_cursor(&cursors, topic_id, test_genesis(1), 0).expect("advance cursor");
        db.sync(Durability::SyncAll).expect("persist fanout cursor");
    }
    let db = Database::open(database, root.path(), OpenOptions::new())
        .expect("reopen fanout cursor database");
    let cursors = db
        .keyspace(SYNC_FANOUT_KEYSPACE, KeyspaceOptions::default())
        .expect("reopen fanout cursor keyspace");
    assert_eq!(
        current_cursor(&cursors, topic_id, test_genesis(1)).expect("restarted cursor"),
        1
    );
    // A replaced genesis must restart peer selection instead of inheriting
    // the losing chain's rotation.
    assert_eq!(
        current_cursor(&cursors, topic_id, test_genesis(2)).expect("replaced cursor"),
        0
    );
    advance_cursor(&cursors, topic_id, test_genesis(2), 0).expect("rebind cursor");
    assert_eq!(
        current_cursor(&cursors, topic_id, test_genesis(2)).expect("rebound cursor"),
        1
    );
}

#[test]
fn fanout_cursor_clear() {
    for database in DatabaseKind::DURABLE {
        clear_cursor(*database);
    }
}

fn clear_cursor(database: DatabaseKind) {
    // A topic reset can remove stale fan-out progress before re-emission.
    let selection = select_sync_peers((1u8..=9).map(peer), peer(0), b"missing-topic", 0);
    assert_eq!(selection.peers.len(), OUTBOUND_PEER_LIMIT);
    assert!(selection.truncated);
    let root = TempDir::new().expect("fanout cursor clear tempdir");
    let topic_id = topic(43);
    {
        let db = Database::open(database, root.path(), OpenOptions::new())
            .expect("fanout cursor clear database");
        let cursors = db
            .keyspace(SYNC_FANOUT_KEYSPACE, KeyspaceOptions::default())
            .expect("fanout cursor clear keyspace");
        advance_cursor(&cursors, topic_id, test_genesis(3), 0).expect("create fanout cursor");
        assert!(
            cursors
                .contains_key(topic_cursor_key(topic_id))
                .expect("find fanout cursor")
        );
        remove_cursor(&cursors, topic_id).expect("clear fanout cursor");
        db.sync(Durability::SyncAll)
            .expect("persist cleared fanout cursor");
    }
    let db = Database::open(database, root.path(), OpenOptions::new())
        .expect("reopen fanout cursor clear database");
    let cursors = db
        .keyspace(SYNC_FANOUT_KEYSPACE, KeyspaceOptions::default())
        .expect("reopen fanout cursor clear keyspace");
    assert!(
        !cursors
            .contains_key(topic_cursor_key(topic_id))
            .expect("find cleared fanout cursor")
    );
}

#[test]
fn sync_peers_permutation() {
    let forward = select_sync_peers((1u8..=32).map(peer), peer(0), b"document-sync-subject", 0);
    let reverse = select_sync_peers(
        (1u8..=32).rev().map(peer),
        peer(0),
        b"document-sync-subject",
        0,
    );

    assert_eq!(forward.peers, reverse.peers);
    assert_ne!(forward.peers, (1u8..=8).map(peer).collect::<BTreeSet<_>>());
}

#[test]
fn sync_peers_rotate() {
    let first = select_sync_peers((1u8..=32).map(peer), peer(0), b"document-sync-subject", 0);
    let second = select_sync_peers((1u8..=32).map(peer), peer(0), b"document-sync-subject", 1);

    assert!(second.peers.iter().any(|peer| !first.peers.contains(peer)));
}

// A round that takes every peer leaves nothing to turn and writes no cursor. Once peers are left
// out, each round moves on, also a failed one, until all of them had their turn.
#[tokio::test]
async fn whole_rounds_unsaved() {
    let (_dir, storage) = test_storage();
    let service = runs_on(storage, FjallPersistPolicy::Buffer).await;
    create_shards(&service, 1);
    let topic_id = shard_topic(0);
    let limit = u8::try_from(OUTBOUND_PEER_LIMIT).expect("a small limit");
    let genesis = service.topic_genesis(topic_id).expect("genesis reads");
    let genesis = genesis.expect("the topic stands");
    let round = || current_cursor(&service.fanout_cursors, topic_id, genesis);
    for peers in [0, limit] {
        let nodes = (1..=peers).map(node);
        service.refresh_peer_candidates(nodes).expect("peers known");
        for _ in 0..2 {
            service.deliver_documents(vec![topic_id], Vec::new()).await;
            service.sync_document_event(topic_id, Vec::new()).await;
        }
        let key = topic_cursor_key(topic_id);
        let written = service.fanout_cursors.contains_key(key);
        assert!(!written.expect("cursor reads"), "{peers} peers");
    }
    let nodes = (1..=limit + 1).map(node);
    service.refresh_peer_candidates(nodes).expect("peers known");
    let mut seen = BTreeSet::new();
    for turn in 0..2 {
        assert_eq!(round().expect("cursor reads"), turn);
        let selection = service.sync_peer_selection(&[], &topic_id);
        seen.extend(selection.expect("peers selected").peers);
        service.deliver_documents(vec![topic_id], Vec::new()).await;
    }
    assert_eq!(seen.len(), usize::from(limit) + 1);
    service.shutdown().await;
}

// A topic that this node does not have yet turns its peers too, or each retry would ask the same
// ones. Its first turn after the genesis came replaces that cursor.
#[tokio::test]
async fn missing_topic_turns() {
    let service = runs_on(test_storage().1, FjallPersistPolicy::Buffer).await;
    let limit = u8::try_from(OUTBOUND_PEER_LIMIT).expect("a small limit");
    let nodes = (1..=limit + 1).map(node);
    service.refresh_peer_candidates(nodes).expect("peers known");
    let topic_id = shard_topic(0);
    let select = || service.sync_peer_selection(&[], &topic_id);
    let first = select().expect("peers selected");
    let moved = service.advance_cursor(topic_id, first.turn());
    moved.expect("the cursor moves");
    let second = select().expect("peers selected");
    assert_ne!(first.peers, second.peers);

    create_shards(&service, 1);
    let genesis = service.topic_genesis(topic_id).expect("genesis reads");
    let genesis = genesis.expect("the topic stands");
    let moved = service.advance_cursor(topic_id, second.turn());
    moved.expect("the cursor moves");
    let round = current_cursor(&service.fanout_cursors, topic_id, genesis);
    assert_eq!(round.expect("cursor reads"), second.round + 1);
    service.shutdown().await;
}

#[test]
fn sync_topics_grouped() {
    let topics = [topic(1), topic(2), topic(3)];
    let groups = group_sync_topics(&topics, |topic_id| {
        let selected = if topic_id == topics[1] {
            peer(2)
        } else {
            peer(1)
        };
        PeerSelection {
            peers: BTreeSet::from([selected]),
            truncated: false,
            round: 0,
        }
    });

    assert_eq!(groups.len(), 2);
    assert_eq!(
        groups
            .values()
            .map(|(_, topics)| topics.len())
            .sum::<usize>(),
        topics.len()
    );
    assert!(
        groups
            .values()
            .any(|(_, grouped)| grouped == &vec![topics[1]])
    );
    assert!(
        groups
            .values()
            .any(|(_, grouped)| grouped == &vec![topics[0], topics[2]])
    );
}

#[test]
fn write_permission_scope() {
    let realm_id = RealmId::from_bytes([74; 32]);
    let group_id = Ulid::from_parts(1_700, 1);
    let user_id = UserId::local(Ulid::from_parts(1_701, 1), realm_id);
    let role = Role {
        role_id: Ulid::from_parts(1_702, 1),
        name: "group-admin".to_string(),
        permissions: HashMap::from([(format!("/{realm_id}/g/{group_id}/*"), Permission::WRITE)]),
        assigned_users: HashSet::from([user_id]),
    };

    assert!(has_write_permission(
        user_id,
        &format!("/{realm_id}/g/{group_id}/admin"),
        [&role],
    ));
    assert!(!has_write_permission(
        user_id,
        &format!("/{realm_id}/g/{group_id}/admin/config"),
        [&role],
    ));

    let anonymous = UserId::nil(realm_id);
    let public_role = Role {
        assigned_users: HashSet::from([anonymous]),
        ..role.clone()
    };
    assert!(!has_write_permission(
        anonymous,
        &format!("/{realm_id}/g/{group_id}/admin"),
        [&public_role],
    ));
}

#[test]
fn revocation_expiry_bound() {
    // The shared admission window bounds replicated reducer retention.
    let now = 1_000;
    let bound =
        now + MAX_TOKEN_LIFETIME + aruna_core::auth::LASTING_GRANT_SECS + REVOCATION_GRACE_SECS;

    assert!(valid_revocation_expiry(bound, now));
    assert!(!valid_revocation_expiry(bound + 1, now));
    assert!(!valid_revocation_expiry(u64::MAX, now));
}

#[test]
fn index_skip_expiry() {
    let realm_id = RealmId::from_bytes([76; 32]);
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let actor = test_actor(
        45,
        UserId::local(Ulid::from_parts(1_810, 1), realm_id),
        realm_id,
    );
    let mut state = AdminDocumentState::new(target.clone());
    state
        .apply(&test_admin_event(
            Ulid::from_parts(1_811, 1),
            target,
            &actor,
            1,
            AdminDocumentOperation::ConfigTokenRevoked {
                token_hash: aruna_core::auth::bearer_token_hash("scheduled"),
                expires_at: 2_000,
                token_owner: actor.user_id,
            },
        ))
        .expect("revocation applies");

    assert!(!needs_revocation_index(false, true, &state, 2_000));
    assert!(needs_revocation_index(
        false,
        true,
        &state,
        2_000 + REVOCATION_GRACE_SECS + 1
    ));
    assert!(needs_revocation_index(true, true, &state, 2_000));
    assert!(needs_revocation_index(false, false, &state, 2_000));
}

#[test]
fn floor_stays_monotonic() {
    // A clock rollback must not resurrect compacted revocation paths.
    let realm_id = RealmId::from_bytes([75; 32]);
    let actor = test_actor(
        44,
        UserId::local(Ulid::from_parts(1_800, 1), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let token_hash = aruna_core::auth::bearer_token_hash("floor-token");
    let mut state = AdminDocumentState::new(target.clone());
    state
        .apply(&test_admin_event(
            Ulid::from_parts(1_801, 1),
            target,
            &actor,
            1,
            AdminDocumentOperation::ConfigTokenRevoked {
                token_hash: token_hash.clone(),
                expires_at: 10_000,
                token_owner: actor.user_id,
            },
        ))
        .expect("revocation applies");

    state.compact_revocations(10_000);
    state.compact_revocations(9_999);

    assert_eq!(state.revocation_floor, 10_000);
    assert!(
        state
            .materialized_revoked_tokens()
            .contains_key(&token_hash)
    );
}

#[tokio::test]
async fn malformed_state_aborts() {
    // A decode failure after transaction start must release the snapshot.
    let (_dir, storage) = test_storage();
    let realm_id = RealmId::from_bytes([76; 32]);
    let actor = test_actor(
        45,
        UserId::local(Ulid::from_parts(1_810, 1), realm_id),
        realm_id,
    );
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let document_target = DocumentTarget::RealmConfig { realm_id };
    batch_write_to(
        &storage,
        vec![(
            DOCUMENT_STATE_KEYSPACE,
            reducer_state_key(&target),
            vec![0xff].into(),
        )],
    )
    .await
    .expect("malformed state writes");

    assert!(
        apply_admin_operation(
            &storage,
            document_target.clone(),
            test_admin_event(
                Ulid::from_parts(1_811, 1),
                target.clone(),
                &actor,
                1,
                AdminDocumentOperation::ConfigSettingsSet {
                    metadata_replication: MetadataReplicationConfig::new(3),
                    discovery: test_discovery(27, "https://abort.example:443"),
                },
            ),
        )
        .await
        .is_err()
    );
    batch_delete_to(
        &storage,
        vec![(DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target))],
    )
    .await
    .expect("malformed state deletes");

    apply_admin_operation(
        &storage,
        document_target,
        test_admin_event(
            Ulid::from_parts(1_812, 1),
            target,
            &actor,
            1,
            AdminDocumentOperation::ConfigSettingsSet {
                metadata_replication: MetadataReplicationConfig::new(3),
                discovery: test_discovery(27, "https://abort.example:443"),
            },
        ),
    )
    .await
    .expect("valid state applies after abort");
}

#[tokio::test]
async fn admits_known_peers() {
    // An inbound sync stream is refused before any read unless the pusher
    // is a configured realm peer.
    let root = TempDir::new().expect("tempdir");
    let service = open_restart_service(root.path(), "storage").await;
    let stranger = iroh::SecretKey::from_bytes(&[41u8; 32]).public();

    assert!(service.admit_inbound(stranger).is_err());
    service.add_peer_candidate(stranger).expect("peer added");
    let permit = service.admit_inbound(stranger);
    assert!(permit.is_ok());
}

#[test]
fn budget_caps_bytes() {
    // Per-peer and global byte ceilings hold, and release restores both.
    let budget = Arc::new(InboundSyncBudget::default());
    assert!(budget.reserve_bytes(peer(1), INBOUND_PEER_BYTES));
    assert!(!budget.reserve_bytes(peer(1), 1));
    budget.release_bytes(peer(1), INBOUND_PEER_BYTES);
    assert!(budget.reserve_bytes(peer(1), 1));
    budget.release_bytes(peer(1), 1);

    let mut reserved = 0usize;
    for seed in 10..u8::MAX {
        if budget.reserve_bytes(peer(seed), INBOUND_PEER_BYTES) {
            reserved = reserved.saturating_add(INBOUND_PEER_BYTES);
        } else {
            break;
        }
    }
    assert!(reserved <= INBOUND_GLOBAL_BYTES);
    assert!(!budget.reserve_bytes(peer(9), INBOUND_PEER_BYTES));
}

#[test]
fn drop_releases_reservation() {
    // A stream's reservation is returned to the budget when it drops.
    let budget = Arc::new(InboundSyncBudget::default());
    {
        let mut reservation = InboundByteReservation::new(budget.clone(), peer(1));
        reservation
            .reserve(INBOUND_PEER_BYTES)
            .expect("first reservation fits");
        assert!(reservation.reserve(1).is_err());
    }
    assert!(budget.reserve_bytes(peer(1), INBOUND_PEER_BYTES));
}

#[test]
fn empty_frame_released() {
    let budget = Arc::new(InboundSyncBudget::default());
    {
        let mut reservation = InboundByteReservation::new(budget.clone(), peer(1));
        reservation.reserve(0).expect("nothing always fits");
    }
    let state = budget.state.lock();
    assert_eq!(state.global_bytes, 0);
    assert!(state.per_peer_bytes.is_empty());
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig {
        cases: 64,
        rng_seed: proptest::test_runner::RngSeed::Fixed(0x5c0d_2026),
        failure_persistence: None,
        ..proptest::prelude::ProptestConfig::default()
    })]

    // Step 0 opens a stream and reserves, 1 reserves more on an open stream, 2 drops one.
    #[test]
    fn reservations_release_exactly(
        steps in proptest::collection::vec((0u8..3, 0u8..6, 0usize..6, 0usize..8), 1..200),
    ) {
        let sizes = [
            0,
            1,
            INBOUND_PEER_BYTES / 2,
            INBOUND_PEER_BYTES,
            INBOUND_PEER_BYTES + 1,
            usize::MAX,
        ];
        let budget = Arc::new(InboundSyncBudget::default());
        let mut streams: Vec<(InboundByteReservation, u8, usize)> = Vec::new();
        for (step, seed, size, pick) in steps {
            let bytes = sizes[size];
            let target = match step {
                0 => {
                    let reservation = InboundByteReservation::new(budget.clone(), peer(seed));
                    streams.push((reservation, seed, 0));
                    Some(streams.len() - 1)
                }
                1 if !streams.is_empty() => Some(pick % streams.len()),
                2 if !streams.is_empty() => {
                    drop(streams.swap_remove(pick % streams.len()));
                    None
                }
                _ => None,
            };
            if let Some(index) = target {
                let owner = streams[index].1;
                let global: u128 = streams.iter().map(|(_, _, held)| *held as u128).sum();
                let held: u128 = streams
                    .iter()
                    .filter(|(_, other, _)| *other == owner)
                    .map(|(_, _, held)| *held as u128)
                    .sum();
                let fits = global + bytes as u128 <= INBOUND_GLOBAL_BYTES as u128
                    && held + bytes as u128 <= INBOUND_PEER_BYTES as u128;
                proptest::prop_assert_eq!(streams[index].0.reserve(bytes).is_ok(), fits);
                if fits {
                    streams[index].2 += bytes;
                }
            }
            reservations_match(&budget, &streams);
        }
        streams.clear();
        reservations_match(&budget, &streams);
    }
}

fn reservations_match(budget: &InboundSyncBudget, streams: &[(InboundByteReservation, u8, usize)]) {
    let mut expected = BTreeMap::new();
    for (_, seed, held) in streams.iter().filter(|(_, _, held)| *held > 0) {
        *expected.entry(peer(*seed)).or_insert(0) += held;
    }
    let state = budget.state.lock();
    assert_eq!(state.global_bytes, expected.values().sum::<usize>());
    assert_eq!(state.per_peer_bytes, expected);
}

#[tokio::test]
async fn sync_frame_limits() {
    let budget = Arc::new(InboundSyncBudget::default());
    let mut reservation = InboundByteReservation::new(budget, peer(1));
    let stream_error = |result: std::result::Result<Option<Vec<u8>>, NetError>| match result {
        Err(NetError::Stream(message)) => message,
        other => panic!("expected a stream error, got {other:?}"),
    };
    let limit = FRAME_LEN_LIMIT as u32;
    let mut bytes_read = 0;

    let mut over = sent_stream(&(limit + 1).to_be_bytes()).await;
    let error = read_sync_frame(&mut over.1, &mut bytes_read, &mut reservation).await;
    assert_eq!(
        stream_error(error),
        "document sync frame exceeds maximum length"
    );
    assert_eq!(bytes_read, 0);
    // At the limit the length passes and only the missing payload fails.
    let mut at = sent_stream(&limit.to_be_bytes()).await;
    let error = read_sync_frame(&mut at.1, &mut bytes_read, &mut reservation).await;
    assert_eq!(
        stream_error(error),
        "incomplete document sync frame payload"
    );
    assert_eq!(bytes_read, 4 + FRAME_LEN_LIMIT);

    let mut cut = sent_stream(&[0, 0]).await;
    let error = read_sync_frame(&mut cut.1, &mut 0, &mut reservation).await;
    assert_eq!(stream_error(error), "incomplete document sync frame length");
    // Two empty frames: the first reaches the stream budget exactly, the second passes it.
    let mut near = SYNC_STREAM_BYTES - 4;
    let mut empty = sent_stream(&[0; 8]).await;
    let first = read_sync_frame(&mut empty.1, &mut near, &mut reservation).await;
    assert_eq!(first.ok(), Some(Some(Vec::new())));
    assert_eq!(near, SYNC_STREAM_BYTES);
    let second = read_sync_frame(&mut empty.1, &mut near, &mut reservation).await;
    assert_eq!(
        stream_error(second),
        format!("document sync stream exceeded {SYNC_STREAM_BYTES} bytes")
    );
    let mut ended = sent_stream(&[]).await;
    let end = read_sync_frame(&mut ended.1, &mut 0, &mut reservation).await;
    assert_eq!(end.ok(), Some(None));
}

#[tokio::test]
async fn removed_peer_denied() {
    // A startup peer admits during bootstrap, then loses admission once
    // realm config materializes without it, with no restart.
    let root = TempDir::new().expect("tempdir");
    let startup = node(51);
    let current = node(52);
    let service = DocumentSyncService::open_with_policy(
        restart_endpoint().await,
        storage_at(&root.path().join("storage")),
        &[startup],
        sync_options(),
        restart_realm(),
    )
    .expect("service opens");

    assert!(service.admit_inbound(startup).is_ok());

    service
        .refresh_peer_candidates([current])
        .expect("refresh applies");

    assert!(matches!(
        service.admit_inbound(startup),
        Err(NetError::AdmissionRejected(_))
    ));
    assert!(service.admit_inbound(current).is_ok());
}
