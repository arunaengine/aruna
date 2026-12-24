//! Tests interest digest publishing: work caps, dirty markers, retries and cache refresh.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::notifications::watch::listing::{ListWatchesOperation, WatchScope};
use aruna_core::document::{DocumentChange, DocumentOutboxEvent, DocumentOutboxRecord};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::row_plan::PlanOperation;
use aruna_core::structs::execution::notification_watch::{
    INTEREST_ENTRY_CAP, dirty_marker_write, interest_dirty_key,
};
use aruna_core::structs::execution::notification_watch::{
    WatchEventKind, WatchEventMask, WatchInterestEntry,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId, RealmNodeKind};
use aruna_core::testing::snapshot_apply;
use aruna_core::user::id::UserId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{scan_prefix, write_entries, write_value};
use aruna_storage::storage::memory::MemoryStorage;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

use crate::tests::notifications::{create_local_watch, delete_local_watch};

async fn publish_watch_interest(ctx: &DriverContext, node_id: NodeId) -> Result<bool, String> {
    let publish = PublishInterestOperation::new(Some(node_id));
    drive(publish, ctx).await.map_err(|error| error.to_string())
}

async fn refresh_target_interest(ctx: &DriverContext, targets: &[DocumentTarget]) {
    let Some(net_handle) = ctx.net_handle.as_ref() else {
        return;
    };
    let refresh = RefreshInterestOperation::new(targets, *net_handle.realm_id());
    drive(refresh, ctx)
        .await
        .expect("the interest refresh runs");
}

async fn clear_consumed_markers(
    ctx: &DriverContext,
    observed: Vec<(Key, Value)>,
) -> Result<(), IoError> {
    match drive(ClearMarkersOperation::new(observed), ctx).await {
        Ok(()) | Err(IoError::Conflict) => Ok(()),
        Err(error) => Err(error),
    }
}

/// The digest the publish run builds for `realm_id` from the watches held and authorized here.
async fn build_realm_digest(
    ctx: &DriverContext,
    node_id: NodeId,
    realm_id: RealmId,
    config: &RealmConfigDocument,
) -> Result<(WatchInterestDigest, bool), String> {
    let list = ListWatchesOperation::new(WatchScope::Realm(realm_id));
    let page = drive(list, ctx).await.map_err(|error| error.to_string())?;
    let filter = WatchFilterOperation::realm(realm_id, config, node_id, page.subscriptions)
        .map_err(|error| error.to_string())?;
    let filtered = drive(filter, ctx)
        .await
        .map_err(|error| error.to_string())?;
    let watches = filtered.subscriptions.into_iter();
    let entries = watches.map(|watch| (watch.path_prefix, watch.event_mask));
    let digest = WatchInterestDigest::from_subscriptions(node_id, entries);
    Ok((digest, filtered.check_failed))
}

fn test_ctx() -> DriverContext {
    aruna_runner::testing::memory_context()
}

async fn ctx_with_net(realm_id: RealmId, secret: [u8; 32]) -> (TempDir, DriverContext, NetHandle) {
    let dir = tempdir().unwrap();
    let storage = MemoryStorage::open();
    let net = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            secret_key: Some(iroh::SecretKey::from_bytes(&secret)),
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await
    .unwrap();
    let ctx = DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    (dir, ctx, net)
}

async fn write_digest(ctx: &DriverContext, realm_id: RealmId, digest: &WatchInterestDigest) {
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: WATCH_INTEREST_KEYSPACE,
            key: Key::from(interest_node_key(realm_id, digest.node_id)),
            value: Value::from(digest.to_bytes().unwrap()),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected digest write event: {other:?}"),
    }
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn user(realm: u8, seed: u8) -> UserId {
    UserId::new(Ulid::from_bytes([seed; 16]), RealmId([realm; 32]))
}

fn mask() -> WatchEventMask {
    WatchEventMask::from_kinds([WatchEventKind::MetadataCreated])
}

fn metadata_prefix(group_id: Ulid, suffix: &str) -> String {
    format!("meta/{group_id}/{suffix}")
}

async fn install_authorization(
    ctx: &DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
    group_id: Ulid,
    owner: UserId,
    readers: &[UserId],
) {
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let mut group_auth = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
    group_auth
        .roles
        .values_mut()
        .find(|role| role.name == "viewer")
        .unwrap()
        .assigned_users
        .extend(readers.iter().copied());
    // Policy loading resolves the group record before group policies apply.
    let group = Group {
        display_name: "watch".to_string(),
        group_id,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner,
    };
    for (key_space, key, value) in [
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
            ctx.storage_handle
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
}

async fn install_realm_config(
    ctx: &DriverContext,
    realm_id: RealmId,
    nodes: &[NodeId],
) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    for node_id in nodes {
        config.ensure_node(*node_id, RealmNodeKind::Server);
    }
    let actor = Actor {
        node_id: nodes[0],
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            key: realm_id.as_bytes().to_vec().into(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => config,
        other => panic!("unexpected realm config write result: {other:?}"),
    }
}

fn user_for_holder(realm_id: RealmId, config: &RealmConfigDocument, holder: NodeId) -> UserId {
    for seed in 1..50_000u128 {
        let candidate = UserId::new(Ulid::from_bytes(seed.to_be_bytes()), realm_id);
        if crate::notifications::placement::resolve_inbox_holder(&candidate, config).unwrap()
            == Some(holder)
        {
            return candidate;
        }
    }
    panic!("no user resolved to holder {holder}");
}

async fn read_marker(ctx: &DriverContext, realm_id: RealmId) -> Option<Value> {
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: WATCH_INTEREST_KEYSPACE,
            key: Key::from(interest_dirty_key(realm_id)),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value,
        other => panic!("unexpected marker read event: {other:?}"),
    }
}

async fn dirty_count(ctx: &DriverContext) -> usize {
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: WATCH_INTEREST_KEYSPACE,
            prefix: Some(Key::from(WATCH_DIRTY_PREFIX.to_vec())),
            start: None,
            limit: 1024,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
        other => panic!("unexpected marker scan event: {other:?}"),
    }
}

async fn read_pending(ctx: &DriverContext, realm_id: RealmId) -> Option<Value> {
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: WATCH_INTEREST_KEYSPACE,
            key: Key::from(interest_pending_key(realm_id)),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value,
        other => panic!("unexpected pending marker read event: {other:?}"),
    }
}

async fn read_digest(
    ctx: &DriverContext,
    realm_id: RealmId,
    node_id: NodeId,
) -> Option<WatchInterestDigest> {
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: WATCH_INTEREST_KEYSPACE,
            key: Key::from(interest_node_key(realm_id, node_id)),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) => Some(WatchInterestDigest::from_bytes(bytes.as_ref()).unwrap()),
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => None,
        other => panic!("unexpected digest read event: {other:?}"),
    }
}

#[test]
fn catchall_covers_events() {
    let digest = catchall_digest(node(1));
    let entry = &digest.entries[0];
    assert!(entry.path_prefix.is_empty());
    assert_eq!(entry.event_mask.bits(), 15);
}

#[test]
fn digest_caps_work() {
    let digest = WatchInterestDigest {
        node_id: node(1),
        entries: (0..=INTEREST_ENTRY_CAP)
            .map(|index| WatchInterestEntry {
                path_prefix: format!("p/{index}"),
                event_mask: mask(),
            })
            .collect(),
    };
    assert!(digest_over(&digest).expect("digest serializes"));
}

#[tokio::test]
async fn dirty_page_caps() {
    let ctx = test_ctx();
    for index in 0..=DIRTY_REALM_CAP {
        assert!(matches!(
            ctx.storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space: WATCH_INTEREST_KEYSPACE,
                    key: format!("dirty/bad/{index}").into_bytes().into(),
                    value: vec![index as u8].into(),
                    txn_id: None,
                })
                .await,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
    }

    assert!(!publish_watch_interest(&ctx, node(1)).await.unwrap());
    assert_eq!(dirty_count(&ctx).await, 1);
    assert!(!publish_watch_interest(&ctx, node(1)).await.unwrap());
    assert_eq!(dirty_count(&ctx).await, 0);
}

#[tokio::test]
async fn create_marks_dirty() {
    let ctx = test_ctx();
    let owner = user(1, 2);
    let group_id = Ulid::generate();

    create_local_watch(
        &ctx.storage_handle,
        owner,
        metadata_prefix(group_id, "a"),
        mask(),
        1,
    )
    .await
    .expect("create succeeds");

    assert!(read_marker(&ctx, owner.realm_id).await.is_some());
}

#[tokio::test]
async fn publish_clears_markers() {
    let ctx = test_ctx();
    let node_id = node(5);
    let owner = user(1, 2);
    install_realm_config(&ctx, owner.realm_id, &[node_id]).await;
    let group_id = Ulid::generate();
    install_authorization(&ctx, owner.realm_id, node_id, group_id, owner, &[]).await;

    create_local_watch(
        &ctx.storage_handle,
        owner,
        metadata_prefix(group_id, "a"),
        mask(),
        1,
    )
    .await
    .expect("create a");
    create_local_watch(
        &ctx.storage_handle,
        owner,
        metadata_prefix(group_id, "b"),
        mask(),
        2,
    )
    .await
    .expect("create b");

    assert!(
        publish_watch_interest(&ctx, node_id)
            .await
            .expect("publish")
    );

    let digest = read_digest(&ctx, owner.realm_id, node_id)
        .await
        .expect("digest written");
    assert_eq!(digest.node_id, node_id);
    let prefixes: Vec<&str> = digest
        .entries
        .iter()
        .map(|entry| entry.path_prefix.as_str())
        .collect();
    assert_eq!(
        prefixes,
        vec![
            metadata_prefix(group_id, "a"),
            metadata_prefix(group_id, "b")
        ]
    );

    // Markers consumed once the digest is durable.
    assert!(read_marker(&ctx, owner.realm_id).await.is_none());
    // Nothing left to publish.
    assert!(
        !publish_watch_interest(&ctx, node_id)
            .await
            .expect("republish")
    );
}

// An acknowledged unchanged digest consumes a fresh dirty marker without
// another replication handoff.
#[tokio::test]
async fn unchanged_skips_publish() {
    let ctx = test_ctx();
    let realm_id = RealmId([7u8; 32]);
    let node_id = node(5);
    let owner = user(7, 2);
    let group_id = Ulid::generate();
    install_realm_config(&ctx, realm_id, &[node_id]).await;
    install_authorization(&ctx, realm_id, node_id, group_id, owner, &[]).await;
    create_local_watch(
        &ctx.storage_handle,
        owner,
        metadata_prefix(group_id, "a"),
        mask(),
        1,
    )
    .await
    .expect("create");

    assert!(
        publish_watch_interest(&ctx, node_id)
            .await
            .expect("publish")
    );
    let before = read_digest(&ctx, realm_id, node_id)
        .await
        .expect("digest")
        .to_bytes()
        .unwrap();
    assert!(read_pending(&ctx, realm_id).await.is_none());

    drive(InterestOperation::mark(realm_id), &ctx)
        .await
        .expect("mark dirty");
    assert!(
        !publish_watch_interest(&ctx, node_id)
            .await
            .expect("republish")
    );

    let after = read_digest(&ctx, realm_id, node_id)
        .await
        .expect("digest")
        .to_bytes()
        .unwrap();
    assert_eq!(after, before);
    assert!(read_marker(&ctx, realm_id).await.is_none());
    assert!(read_pending(&ctx, realm_id).await.is_none());
}

// Persistent authorization unavailability retains retries while identical
// empty digests stop producing replicated events.
#[tokio::test]
async fn retry_stays_dirty() {
    let ctx = test_ctx();
    let realm_id = RealmId([8u8; 32]);
    let node_id = node(6);
    let owner = user(8, 2);
    let group_id = Ulid::generate();
    install_realm_config(&ctx, realm_id, &[node_id]).await;
    create_local_watch(
        &ctx.storage_handle,
        owner,
        metadata_prefix(group_id, "a"),
        mask(),
        1,
    )
    .await
    .expect("create");

    assert!(
        publish_watch_interest(&ctx, node_id)
            .await
            .expect("publish")
    );
    assert!(read_marker(&ctx, realm_id).await.is_some());
    let digest = read_digest(&ctx, realm_id, node_id)
        .await
        .expect("empty digest");
    assert!(digest.entries.is_empty());
    let before = digest.to_bytes().unwrap();

    assert!(
        !publish_watch_interest(&ctx, node_id)
            .await
            .expect("republish")
    );
    let after = read_digest(&ctx, realm_id, node_id)
        .await
        .expect("empty digest")
        .to_bytes()
        .unwrap();
    assert_eq!(after, before);
    assert!(read_marker(&ctx, realm_id).await.is_some());
}

// A digest without a place to go to is not announced, so its markers keep asking for it.
#[tokio::test]
async fn unplaced_stays_dirty() {
    let ctx = test_ctx();
    let (realm_id, node_id) = (RealmId([8u8; 32]), node(6));
    let mut config = install_realm_config(&ctx, realm_id, &[node_id]).await;
    config.seed_default_placement();
    // A candidate map that no bucket uses yet.
    config.candidate_maps.push(config.freeze_map(1));
    let actor = Actor {
        node_id,
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let (space, key) = (REALM_CONFIG_KEYSPACE, realm_id.as_bytes().to_vec());
    write_value(
        &ctx.storage_handle,
        space,
        key,
        config.to_bytes(&actor).unwrap(),
    )
    .await;
    drive(InterestOperation::mark(realm_id), &ctx)
        .await
        .expect("mark dirty");

    let published = publish_watch_interest(&ctx, node_id).await;
    assert!(published.is_err(), "announced nothing: {published:?}");
    assert!(read_marker(&ctx, realm_id).await.is_some());
    assert!(read_pending(&ctx, realm_id).await.is_some());
}

#[tokio::test]
async fn delete_publishes_empty() {
    let ctx = test_ctx();
    let node_id = node(5);
    let owner = user(1, 2);
    install_realm_config(&ctx, owner.realm_id, &[node_id]).await;
    let group_id = Ulid::generate();
    install_authorization(&ctx, owner.realm_id, node_id, group_id, owner, &[]).await;

    let created = create_local_watch(
        &ctx.storage_handle,
        owner,
        metadata_prefix(group_id, "a"),
        mask(),
        1,
    )
    .await
    .expect("create");
    assert!(
        publish_watch_interest(&ctx, node_id)
            .await
            .expect("publish")
    );

    delete_local_watch(&ctx.storage_handle, owner, created.watch_id)
        .await
        .expect("delete");
    assert!(read_marker(&ctx, owner.realm_id).await.is_some());

    assert!(
        publish_watch_interest(&ctx, node_id)
            .await
            .expect("republish")
    );
    let digest = read_digest(&ctx, owner.realm_id, node_id)
        .await
        .expect("empty digest is still written");
    assert!(digest.entries.is_empty());
}

#[tokio::test]
async fn digest_omits_moved() {
    let ctx = test_ctx();
    let realm_id = RealmId([2u8; 32]);
    let local_node_id = node(5);
    let remote_node_id = node(6);
    let config = install_realm_config(&ctx, realm_id, &[local_node_id, remote_node_id]).await;
    let local_owner = user_for_holder(realm_id, &config, local_node_id);
    let stale_owner = user_for_holder(realm_id, &config, remote_node_id);
    let group_id = Ulid::generate();
    install_authorization(
        &ctx,
        realm_id,
        local_node_id,
        group_id,
        local_owner,
        &[stale_owner],
    )
    .await;

    create_local_watch(
        &ctx.storage_handle,
        local_owner,
        metadata_prefix(group_id, "local"),
        mask(),
        1,
    )
    .await
    .unwrap();
    create_local_watch(
        &ctx.storage_handle,
        stale_owner,
        metadata_prefix(group_id, "stale"),
        mask(),
        2,
    )
    .await
    .unwrap();

    let digest = build_realm_digest(&ctx, local_node_id, realm_id, &config)
        .await
        .unwrap()
        .0;

    assert_eq!(digest.entries.len(), 1);
    assert_eq!(
        digest.entries[0].path_prefix,
        metadata_prefix(group_id, "local")
    );
}

#[tokio::test]
async fn marker_respects_generation() {
    let ctx = test_ctx();
    let realm_id = RealmId([1u8; 32]);

    // Two distinct generations for the same realm marker: only the observed
    // generation should be cleared.
    let (space, key, first) = dirty_marker_write(realm_id, Ulid::from_parts(1, 1));
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: space,
            key: key.clone(),
            value: first.clone(),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write: {other:?}"),
    }

    // A concurrent CRUD bumped the generation after we observed `first`.
    let observed = vec![(key.clone(), first)];
    let (space2, key2, second) = dirty_marker_write(realm_id, Ulid::from_parts(2, 2));
    assert_eq!(key2, key);
    match ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: space2,
            key: key2,
            value: second,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write: {other:?}"),
    }

    clear_consumed_markers(&ctx, observed)
        .await
        .expect("clear runs");

    // The re-dirtied marker survived because its generation moved on.
    assert!(read_marker(&ctx, realm_id).await.is_some());
}

#[tokio::test]
async fn rebuild_reads_digests() {
    let ctx = test_ctx();
    let realm_id = RealmId([3u8; 32]);
    let holder = node(11);
    install_realm_config(&ctx, realm_id, &[holder]).await;

    write_digest(
        &ctx,
        realm_id,
        &WatchInterestDigest {
            node_id: holder,
            entries: vec![WatchInterestEntry {
                path_prefix: "bucket/".to_string(),
                event_mask: mask(),
            }],
        },
    )
    .await;
    // A positive digest from a node outside current membership must not add
    // a matchable holder.
    write_digest(
        &ctx,
        realm_id,
        &WatchInterestDigest {
            node_id: node(12),
            entries: vec![WatchInterestEntry {
                path_prefix: "bucket/".to_string(),
                event_mask: mask(),
            }],
        },
    )
    .await;

    let table = drive(RebuildTableOperation::default(), &ctx)
        .await
        .expect("table rebuilds");
    assert_eq!(
        table.matching_nodes(realm_id, "bucket/object", WatchEventKind::MetadataCreated),
        vec![holder]
    );
    assert_eq!(table.nodes(realm_id).map(|nodes| nodes.len()), Some(1));
}

// A consumed empty digest must be re-dirtied by group authorization
// reconciliation so a later READ grant restores remote interest.
#[tokio::test]
async fn regrant_restores_digest() {
    let realm_id = RealmId([6u8; 32]);
    let (_dir, ctx, net) = ctx_with_net(realm_id, [72u8; 32]).await;
    let node_id = net.node_id();
    install_realm_config(&ctx, realm_id, &[node_id]).await;
    let group_id = Ulid::generate();
    let auth_owner = user(6, 3);
    let watch_owner = user(6, 2);
    let prefix = metadata_prefix(group_id, "a");
    install_authorization(&ctx, realm_id, node_id, group_id, auth_owner, &[]).await;
    create_local_watch(&ctx.storage_handle, watch_owner, prefix.clone(), mask(), 1)
        .await
        .expect("create");

    assert!(
        publish_watch_interest(&ctx, node_id)
            .await
            .expect("publish")
    );
    assert!(
        read_digest(&ctx, realm_id, node_id)
            .await
            .expect("empty digest")
            .entries
            .is_empty()
    );
    assert!(read_marker(&ctx, realm_id).await.is_none());

    install_authorization(
        &ctx,
        realm_id,
        node_id,
        group_id,
        auth_owner,
        &[watch_owner],
    )
    .await;
    refresh_target_interest(&ctx, &[DocumentTarget::GroupAuthorization { group_id }]).await;

    assert!(read_marker(&ctx, realm_id).await.is_some());
    assert!(
        publish_watch_interest(&ctx, node_id)
            .await
            .expect("republish")
    );
    let digest = read_digest(&ctx, realm_id, node_id)
        .await
        .expect("restored digest");
    assert_eq!(digest.entries.len(), 1);
    assert_eq!(digest.entries[0].path_prefix, prefix);
}

/// Applies a digest of `node_id` from its `series` on the node of `ctx`, as a pass there does.
async fn apply_digest(
    ctx: &DriverContext,
    (local, node_id): (NodeId, NodeId),
    event: (Vec<u8>, DocumentChange),
    series: u32,
) {
    let realm_id = RealmId([7u8; 32]);
    let target = DocumentTarget::WatchInterest { realm_id, node_id };
    let apply = snapshot_apply((local, node_id), (realm_id, target), event, series);
    drive(PlanOperation::new(apply), ctx).await.unwrap();
}

/// The digest announced last, as the outbox holds it.
async fn announced_digest(ctx: &DriverContext) -> (Vec<u8>, DocumentChange) {
    let rows = scan_prefix(&ctx.storage_handle, SYNC_OUTBOX_KEYSPACE, b"").await;
    let announced = rows.iter().map(|(_, value)| {
        let record: DocumentOutboxRecord = postcard::from_bytes(value).unwrap();
        match record.event {
            DocumentOutboxEvent::Upsert { bytes, change } => (bytes, change),
            event => panic!("not a digest: {event:?}"),
        }
    });
    let newest = announced.max_by_key(|(_, change)| change.current.generation);
    newest.expect("an announced digest")
}

// A restored node gets back a digest from before its restore. The higher number replaces the newer
// one, until the recovery builds the digest from the watches again, which the peers then take.
#[tokio::test]
async fn returned_digest_recovers() {
    let (realm_id, node_id, remote) = (RealmId([7u8; 32]), node(14), node(15));
    let restored = DriverContext::storage_and_tasks(MemoryStorage::open());
    let peer = DriverContext::storage_and_tasks(MemoryStorage::open());
    let mut config = install_realm_config(&restored, realm_id, &[node_id, remote]).await;
    config.seed_default_placement();
    let owner = user_for_holder(realm_id, &config, node_id);
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let install = async |config: &RealmConfigDocument| {
        let key = realm_id.as_bytes().to_vec().into();
        let row = config.to_bytes(&actor).unwrap().into();
        let rows = vec![(aruna_core::keyspaces::REALM_CONFIG_KEYSPACE, key, row)];
        write_entries(&restored.storage_handle, rows).await;
    };
    // Without a place for the digest nothing is announced, and the marker keeps asking for it.
    let mut waiting = config.clone();
    waiting.candidate_maps.push(config.freeze_map(1));
    install(&waiting).await;
    let group_id = Ulid::from_parts(7, 7);
    install_authorization(&restored, realm_id, node_id, group_id, owner, &[]).await;
    let prefix = metadata_prefix(group_id, "a");
    let watch = create_local_watch(&restored.storage_handle, owner, prefix, mask(), 1);
    watch.await.expect("the watch is stored");
    assert!(publish_watch_interest(&restored, node_id).await.is_err());
    assert_eq!(dirty_count(&restored).await, 1);
    install(&config).await;
    assert!(publish_watch_interest(&restored, node_id).await.unwrap());
    let wanted = read_digest(&restored, realm_id, node_id).await.unwrap();
    assert_eq!(wanted.entries.len(), 1);

    let (_, mut change) = announced_digest(&restored).await;
    change.current.generation += 1_000;
    let empty = WatchInterestDigest::from_subscriptions(node_id, []);
    let before = (empty.to_bytes().unwrap(), change);
    apply_digest(&peer, (remote, node_id), before.clone(), 0).await;
    apply_digest(&restored, (node_id, node_id), before, 0).await;
    let replaced = read_digest(&restored, realm_id, node_id).await;
    assert_eq!(replaced, Some(empty));

    let due = drive(InterestOperation::restore(), &restored)
        .await
        .unwrap();
    assert!(due, "nothing builds the digest again");
    assert!(publish_watch_interest(&restored, node_id).await.unwrap());
    let announced = announced_digest(&restored).await;
    apply_digest(&peer, (remote, node_id), announced.clone(), 7).await;
    apply_digest(&restored, (node_id, node_id), announced, 7).await;
    for ctx in [&peer, &restored] {
        let digest = read_digest(ctx, realm_id, node_id).await;
        assert_eq!(digest.as_ref(), Some(&wanted));
        assert_eq!(dirty_count(ctx).await, 0, "the recovery ends");
    }
}

#[tokio::test]
async fn refresh_updates_network() {
    let realm_id = RealmId([4u8; 32]);
    let (_dir, ctx, net) = ctx_with_net(realm_id, [70u8; 32]).await;
    let holder = node(13);
    install_realm_config(&ctx, realm_id, &[holder]).await;

    assert!(net.watch_interest_snapshot().is_empty());

    write_digest(
        &ctx,
        realm_id,
        &WatchInterestDigest {
            node_id: holder,
            entries: vec![WatchInterestEntry {
                path_prefix: "data/".to_string(),
                event_mask: mask(),
            }],
        },
    )
    .await;

    let target = DocumentTarget::WatchInterest {
        realm_id,
        node_id: holder,
    };
    refresh_target_interest(&ctx, &[target]).await;

    let snapshot = net.watch_interest_snapshot();
    assert_eq!(
        snapshot.matching_nodes(realm_id, "data/x", WatchEventKind::MetadataCreated),
        vec![holder]
    );
}

#[tokio::test]
async fn refresh_retracts_holder() {
    let realm_id = RealmId([5u8; 32]);
    let (_dir, ctx, net) = ctx_with_net(realm_id, [71u8; 32]).await;
    let retained = node(14);
    let removed = node(15);
    install_realm_config(&ctx, realm_id, &[retained, removed]).await;
    for holder in [retained, removed] {
        write_digest(
            &ctx,
            realm_id,
            &WatchInterestDigest {
                node_id: holder,
                entries: vec![WatchInterestEntry {
                    path_prefix: "data/".to_string(),
                    event_mask: mask(),
                }],
            },
        )
        .await;
    }
    refresh_target_interest(
        &ctx,
        &[DocumentTarget::WatchInterest {
            realm_id,
            node_id: retained,
        }],
    )
    .await;
    assert_eq!(
        net.watch_interest_snapshot().matching_nodes(
            realm_id,
            "data/x",
            WatchEventKind::MetadataCreated,
        ),
        vec![retained, removed]
    );

    install_realm_config(&ctx, realm_id, &[retained]).await;
    refresh_target_interest(&ctx, &[DocumentTarget::RealmConfig { realm_id }]).await;

    assert_eq!(
        net.watch_interest_snapshot().matching_nodes(
            realm_id,
            "data/x",
            WatchEventKind::MetadataCreated,
        ),
        vec![retained]
    );
    assert!(read_digest(&ctx, realm_id, removed).await.is_some());
}
