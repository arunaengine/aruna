//! Tests inbound sync handling: re-emits, BAO frames, fixture cleanup and location summaries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_blob::blob::BlobHandler;
use aruna_clock::testing::poll_until;
use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentEffect, DocumentEvent, DocumentNetEvent,
    DocumentSyncPublish, DocumentSyncRevision,
};
use aruna_core::document_apply::cursor::AppliedCursor;
use aruna_core::document_apply::topic_cursor_key;
use aruna_core::document_apply::waiting::{WaitingEvent, waiting_key};
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent, StorageEvent};
use aruna_core::keyspaces::{
    ADMIN_WAITING_KEYSPACE, APPLIED_OPS_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE,
    S3_BUCKET_KEYSPACE,
};
use aruna_core::metadata::GraphLifecycleRecord;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::replication_protocol::{
    LocationSummaryRequest, VersionReplicationManifest, VersionReplicationMessage,
};
use aruna_core::storage_entries::{reducer_state_entry, reducer_state_key};
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::blob::{Backend, BackendConfig, BucketInfo};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::replication::ReplicationItemKind;
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::user::id::UserId;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::testing::{read_value, write_entries};
use aruna_storage::storage::worker::FjallStorage;
use byteview::ByteView;
use commonstorage::KeyspaceOptions;
use irokle::Storage as _;
use std::collections::HashMap;
use tempfile::tempdir;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use ulid::Ulid;

#[derive(Debug)]
struct StreamCapture(mpsc::UnboundedSender<(Alpn, BiStream, NodeId)>);

#[async_trait]
impl InboundEventHandler for StreamCapture {
    async fn handle_incoming_stream(&self, alpn: Alpn, stream: BiStream, node_id: NodeId) {
        self.0.send((alpn, stream, node_id)).unwrap();
    }
}

/// One evicted delete of a lifecycle document, re-emitted under its own event id.
fn evicted(seed: u8) -> DocumentEvictedDocument {
    let event_id = Ulid::from_parts(u64::from(seed), u128::from(seed));
    let placement = aruna_core::structs::placement::record::PlacementRef::NIL;
    let change = aruna_core::document::DocumentChange {
        base: None,
        current: aruna_core::document::DocumentSyncRevision {
            generation: 1,
            event_id,
            actor: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
            updated_at_ms: u64::from(seed),
        },
        kind: aruna_core::document::DocumentChangeKind::Delete,
        placement,
    };
    DocumentEvictedDocument {
        event_id,
        target: DocumentTarget::MetadataDocumentLifecycle {
            document_id: event_id,
        },
        event: aruna_core::document::DocumentOutboxEvent::Delete { change },
        placement,
        allow_genesis: false,
    }
}

#[tokio::test]
async fn reemit_lands_once() {
    // A failed first write reports the hand-off incomplete, so the journal keeps it; after
    // recovery every replay writes each document once, under its evicted event id.
    let dir = tempdir().unwrap();
    let storage = FjallStorage::open(dir.path().join("storage").to_str().unwrap()).unwrap();
    let net_handle = aruna_p2p::NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await
    .unwrap();
    let context = |storage_handle| DriverContext {
        storage_handle,
        net_handle: Some(net_handle.clone()),
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let documents = vec![evicted(1), evicted(2)];
    let (failed, receivers) = aruna_storage::storage::handle::StorageHandle::new();
    drop(receivers);
    let failed = context(failed);
    assert!(!reemit_evicted_documents(&failed, documents.clone()).await);

    let recovered = context(storage.clone());
    for _ in 0..2 {
        assert!(reemit_evicted_documents(&recovered, documents.clone()).await);
    }
    let rows = match storage
        .send_storage_effect(aruna_core::effects::StorageEffect::Iter {
            key_space: aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values,
        other => panic!("unexpected outbox read: {other:?}"),
    };
    let mut ids: Vec<_> = rows
        .iter()
        .map(|(_, value)| {
            postcard::from_bytes::<aruna_core::document::DocumentOutboxRecord>(value)
                .unwrap()
                .outbox_id
        })
        .collect();
    ids.sort();
    let expected: Vec<_> = documents.iter().map(|document| document.event_id).collect();
    assert_eq!(ids, expected);
    net_handle.shutdown().await;
}

// A replica into an offered bucket, delete markers included, is denied, so the sender stops.
#[tokio::test]
async fn failed_bao_closes() {
    let dir_a = tempdir().unwrap();
    let dir_b = tempdir().unwrap();
    let storage_a = FjallStorage::open(dir_a.path().to_str().unwrap()).unwrap();
    let storage_b = FjallStorage::open(dir_b.path().to_str().unwrap()).unwrap();
    let config = || NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        discovery_method: DiscoveryMethod::None,
        relay_method: RelayMethod::None,
        ..NetConfig::default()
    };
    let net_a = aruna_p2p::NetHandle::new(config(), storage_a)
        .await
        .unwrap();
    let net_b = aruna_p2p::NetHandle::new(config(), storage_b.clone())
        .await
        .unwrap();
    net_a.add_peer_addr(net_b.endpoint_addr()).await;
    net_b.add_peer_addr(net_a.endpoint_addr()).await;

    let (stream_tx, mut stream_rx) = mpsc::unbounded_channel();
    net_b.set_inbound_handler(Arc::new(StreamCapture(stream_tx)));
    let blob_root = dir_b.path().join("blobs");
    std::fs::create_dir(&blob_root).unwrap();
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            root: blob_root.to_str().unwrap().to_string(),
            service_config: HashMap::new(),
            bucket_prefix: None,
            max_bucket_size: None,
            multipart_bucket: None,
            timeouts: Default::default(),
        },
        storage_b.clone(),
        net_b.clone(),
    )
    .await
    .unwrap();
    let handler = OperationsInboundHandler::new(
        Arc::new(DriverContext {
            storage_handle: storage_b,
            net_handle: Some(net_b.clone()),
            blob_handle: Some(blob_handle),
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        }),
        RoCrateLimits::default(),
        BTreeSet::new(),
        JobsRuntime::new(),
        Shutdown::new(),
        Readiness::new(),
    );

    let mut outbound = net_a.open_stream(net_b.node_id(), Alpn::Bao).await.unwrap();
    outbound.0.write_u32(8).await.unwrap();
    outbound.0.write_all(b"x").await.unwrap();
    outbound.0.finish().unwrap();
    let (alpn, inbound, peer) = tokio::time::timeout(Duration::from_secs(5), stream_rx.recv())
        .await
        .unwrap()
        .unwrap();

    handler.handle_incoming_stream(alpn, inbound, peer).await;

    let closed = tokio::time::timeout(Duration::from_millis(250), outbound.1.read_to_end(1)).await;
    assert!(
        matches!(closed, Ok(Ok(ref bytes)) if bytes.is_empty()),
        "BR-003_EXPECT_CLOSE: failed initial Bao stream remained open: {closed:?}"
    );

    net_a.shutdown().await;
    net_b.shutdown().await;
}

/// A node context with storage, net and metadata below `dir`, and its net handle.
async fn fixture_context(dir: &tempfile::TempDir) -> (aruna_p2p::NetHandle, Arc<DriverContext>) {
    let storage = FjallStorage::open(dir.path().to_str().unwrap()).unwrap();
    let net = aruna_p2p::NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await
    .unwrap();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        dir.path().join("metadata"),
        net.node_id(),
        Some(net.document_sync_node()),
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .unwrap();
    storage.install_metadata_indexes(dir.path().join("metadata"));
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net.clone()),
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    (net, context)
}

// The handler holds the context that holds the net handle, so only deregistering it lets
// the net, its sync service and that service's folder go.
#[tokio::test]
async fn dropped_fixture_deregisters() {
    let dir = tempdir().unwrap();
    let (net, context) = fixture_context(&dir).await;
    let fixture = initialize_incoming_fixture(context.clone()).expect("net handle installs");
    let handler = fixture.handler.clone();
    drop(fixture);
    assert_eq!(
        handler.strong_count(),
        0,
        "the net handle let the handler go"
    );
    net.shutdown().await;
}

#[tokio::test]
async fn fixtures_stop_cleanly() {
    for _ in 0..2 {
        let dir = tempdir().unwrap();
        let (net, context) = fixture_context(&dir).await;

        let fixture = initialize_incoming_fixture(context.clone()).expect("net handle installs");
        assert!(fixture.installed(), "handler registered on the net handle");
        // The gauge and the periodic maintenance loop are both tracked.
        assert!(fixture.shutdown().tracked_children() >= 2);
        assert!(
            fixture.stop(Duration::from_secs(5)).await,
            "maintenance children drained"
        );
        assert_eq!(fixture.shutdown().tracked_children(), 0);
        assert!(!fixture.installed(), "handler deregistered");

        drop(fixture);
        net.shutdown().await;
        drop(context);
    }
}

/// One deleted graph as the event that tells it, for a shard topic of its own.
fn deleted_graph(realm_id: RealmId, node_id: NodeId, index: u64) -> DocumentSyncPublish {
    let event_id = Ulid::from_parts(1_800_000_000_000 + index, 1);
    let graph_iri = format!("urn:aruna:backlog:{index}");
    let record = GraphLifecycleRecord::deleted(
        graph_iri.clone(),
        realm_id,
        Ulid::from_parts(99, 1),
        Ulid::from_parts(99, 2),
        1,
    );
    DocumentSyncPublish::Upsert {
        event_id,
        target: DocumentTarget::MetadataGraphLifecycle { graph_iri },
        bytes: postcard::to_allocvec(&record).unwrap(),
        change: DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: 1,
                event_id,
                actor: node_id,
                updated_at_ms: 1,
            },
            kind: DocumentChangeKind::Upsert,
            placement: PlacementRef {
                strategy_id: Ulid::from_parts(99, 7),
                shard: 11,
            },
        },
        allow_genesis: false,
    }
}

// One trigger applies a whole backlog, however many batches of a topic it takes.
#[tokio::test]
async fn backlog_applies_fully() {
    const DOCUMENTS: usize = 2_100;
    let dir = tempdir().unwrap();
    let (net, context) = fixture_context(&dir).await;
    let (realm_id, node_id) = (*net.realm_id(), net.node_id());
    let documents: Vec<_> = (0..DOCUMENTS as u64)
        .map(|index| deleted_graph(realm_id, node_id, index))
        .collect();
    let DocumentSyncPublish::Upsert { target, change, .. } = &documents[0] else {
        panic!("a deleted graph is an upsert");
    };
    let topic = target.sync_topic_id(realm_id, &change.placement);
    net.ensure_sync_topics(&[topic], Vec::new()).await.unwrap();
    // Documents of a shard wait until its holders are known.
    let (holders, none) = (vec![node_id], Default::default());
    net.reconcile_shard_membership(
        &[topic],
        holders.clone(),
        holders,
        &none,
        &Default::default(),
    )
    .await
    .unwrap();
    let publish = DocumentEffect::PublishDocuments {
        documents,
        peers: Vec::new(),
        expected: Vec::new(),
        rows: Vec::new(),
    };
    let publish = Effect::Net(NetEffect::DocumentSync(publish));
    let published = net.send_effect(publish).await;
    assert!(
        matches!(
            published,
            Event::Net(NetEvent::DocumentSync(
                DocumentNetEvent::DocumentsPublished { .. }
            ))
        ),
        "unexpected publish answer: {published:?}"
    );
    let database = context.storage_handle.database().expect("local database");
    let cursors = database
        .keyspace(APPLIED_OPS_KEYSPACE, KeyspaceOptions::default())
        .unwrap();
    let key = topic_cursor_key(topic);
    // The own events count as applied; without the mark they stand as if a peer had sent them.
    let marks = "sync/document-sync-published";
    let marks = database.keyspace(marks, KeyspaceOptions::default());
    marks.unwrap().remove(topic.as_bytes()).unwrap();
    let storage = net.document_sync_node().storage().clone();
    let genesis = storage.topic_state(&topic).unwrap().unwrap().genesis;
    let end = AppliedCursor::marked(
        genesis,
        storage.actor_clock(&topic).unwrap(),
        |actor, seq| storage.actor_index(&topic, actor, seq),
    );
    let end = ByteView::from(postcard::to_allocvec(&end.unwrap()).unwrap());

    let fixture = initialize_incoming_fixture(context.clone()).expect("net handle installs");
    let handler = fixture.handler.upgrade().expect("handler stays");
    handler.handle_fetched_topics(vec![topic]).await;
    let applied = poll_until(Duration::from_secs(60), async || {
        (cursors.get(&key).unwrap().as_ref() == Some(&end)).then_some(())
    });
    assert!(applied.await.is_some(), "the backlog did not apply fully");
    drop(handler);
    assert!(fixture.stop(Duration::from_secs(30)).await);
    net.shutdown().await;
}

/// The creation of a group by the server with the key `secret`, as an event that waits although
/// nothing it names is missing.
fn waiting_group(realm_id: RealmId, secret: &iroh::SecretKey, number: u64) -> WaitingEvent {
    let group_id = Ulid::from_parts(number, 1);
    let actor = Actor {
        node_id: secret.public(),
        user_id: UserId::local(Ulid::from_parts(1, 1), realm_id),
        realm_id,
    };
    let event = AdminDocumentEvent {
        event_id: Ulid::from_parts(number, 2),
        target: AdminDocumentTarget::Group { group_id },
        origin_node_id: actor.node_id,
        origin_seq: 1,
        observed: Default::default(),
        known_clocks: Some(Default::default()),
        op: AdminDocumentOperation::GroupCreated {
            realm_id,
            display_name: "Waiting".to_string(),
            owner: actor.user_id,
        },
        actor,
    };
    let placement = PlacementRef {
        strategy_id: Ulid::from_parts(99, 7),
        shard: number as u32,
    };
    let target = DocumentTarget::GroupAuthorization { group_id };
    WaitingEvent {
        identity: SyncQuarantineIdentity {
            topic: target.sync_topic_id(realm_id, &placement),
            actor: irokle::ActorId::from_bytes([9; 32]),
            actor_seq: 1,
            position: 0,
        },
        event: DocumentEvent::AdminOperation {
            origin_signature: secret.sign(&event.signing_bytes(&placement).unwrap()),
            target,
            event: Box::new(event),
            placement,
        },
        since_ms: 1,
    }
}

// The first of two waiting groups has a state that cannot be read. It is tried over and over, while
// the other one applies, and it applies itself once the state is whole, long before the maintenance.
#[tokio::test]
async fn failed_release_retries() {
    let dir = tempdir().unwrap();
    let (net, context) = fixture_context(&dir).await;
    let realm_id = *net.realm_id();
    let secret = iroh::SecretKey::from_bytes(&[31; 32]);
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(secret.public(), RealmNodeKind::Server);
    let author = Actor {
        node_id: secret.public(),
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let config_target = DocumentTarget::RealmConfig { realm_id };
    let mut rows = vec![(
        config_target.storage_keyspace(),
        config_target.storage_key(),
        config.to_bytes(&author).unwrap().into(),
    )];
    let mut groups = [1, 2].map(|number| waiting_group(realm_id, &secret, number));
    groups.sort_by_key(|group| group.identity.topic);
    let [broken, other] = groups.map(|group| {
        let DocumentEvent::AdminOperation { event, .. } = &group.event else {
            panic!("a group is created by an admin event");
        };
        let waiting = group.to_bytes().unwrap().into();
        rows.push((ADMIN_WAITING_KEYSPACE, waiting_key(event), waiting));
        event.target.clone()
    });
    let unreadable = ByteView::from(vec![0xff]);
    rows.push((
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&broken),
        unreadable,
    ));
    write_entries(&context.storage_handle, rows).await;
    let is_here = async |group: &AdminDocumentTarget| {
        let AdminDocumentTarget::Group { group_id } = *group else {
            panic!("only groups wait here");
        };
        let key = DocumentTarget::Group { group_id }.storage_key().to_vec();
        let row = read_value(&context.storage_handle, GROUP_KEYSPACE, key).await;
        row.is_some()
    };

    let fixture = initialize_incoming_fixture(context.clone()).expect("net handle installs");
    let handler = fixture.handler.upgrade().expect("handler stays");
    let coalescer = &handler.document_sync_reconcile;
    coalescer.queue().search();
    let topic = irokle::TopicId::from_bytes([7; 32]);
    coalescer.trigger(context.clone(), vec![topic]);
    let failing = poll_until(Duration::from_secs(30), async || {
        (coalescer.lag_snapshot().0 == 1 && is_here(&other).await).then_some(())
    });
    assert!(failing.await.is_some(), "the other group did not apply");
    assert!(!is_here(&broken).await);

    let whole = reducer_state_entry(&AdminDocumentState::new(broken.clone())).unwrap();
    write_entries(&context.storage_handle, vec![whole]).await;
    let applied = poll_until(SYNC_MAINTENANCE_INTERVAL / 2, async || {
        is_here(&broken).await.then_some(())
    });
    assert!(applied.await.is_some(), "nobody tried the group again");
    drop(handler);
    assert!(fixture.stop(Duration::from_secs(30)).await);
    net.shutdown().await;
}

/// Two joined nodes with net_b's realm config in storage, so net_a can be
/// admitted as infrastructure or as a device. `exchange` pushes one framed
/// control message through the real handler and reports stream closure.
struct BaoBoundary {
    net_a: aruna_p2p::NetHandle,
    net_b: aruna_p2p::NetHandle,
    handler: OperationsInboundHandler,
    inbound: mpsc::UnboundedReceiver<(Alpn, BiStream, NodeId)>,
    _dirs: (tempfile::TempDir, tempfile::TempDir),
}

impl BaoBoundary {
    async fn start(device_peer: bool) -> Self {
        let dir_a = tempdir().unwrap();
        let dir_b = tempdir().unwrap();
        let storage_a = FjallStorage::open(dir_a.path().to_str().unwrap()).unwrap();
        let storage_b = FjallStorage::open(dir_b.path().to_str().unwrap()).unwrap();
        let realm_id = RealmId::from_bytes([8u8; 32]);
        let config = |realm_id: RealmId| NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        };
        let net_a = aruna_p2p::NetHandle::new(config(realm_id), storage_a)
            .await
            .unwrap();
        let net_b = aruna_p2p::NetHandle::new(config(realm_id), storage_b.clone())
            .await
            .unwrap();
        net_a.add_peer_addr(net_b.endpoint_addr()).await;
        net_b.add_peer_addr(net_a.endpoint_addr()).await;

        let mut realm =
            aruna_core::structs::identity::realm::RealmConfigDocument::default_for_realm(
                realm_id,
                Vec::new(),
            );
        realm.ensure_node(
            net_b.node_id(),
            aruna_core::structs::identity::realm::RealmNodeKind::Server,
        );
        let owner = UserId::nil(realm_id);
        if device_peer {
            realm.ensure_node(
                net_a.node_id(),
                aruna_core::structs::identity::realm::RealmNodeKind::User { owner },
            );
        } else {
            realm.ensure_node(
                net_a.node_id(),
                aruna_core::structs::identity::realm::RealmNodeKind::Server,
            );
        }
        let actor = aruna_core::structs::identity::auth::Actor {
            node_id: net_b.node_id(),
            user_id: owner,
            realm_id,
        };
        let realm_target = DocumentTarget::RealmConfig { realm_id };
        storage_b
            .send_storage_effect(aruna_core::effects::StorageEffect::Write {
                key_space: realm_target.storage_keyspace(),
                key: realm_target.storage_key(),
                value: realm.to_bytes(&actor).unwrap().into(),
                txn_id: None,
            })
            .await;

        let (stream_tx, stream_rx) = mpsc::unbounded_channel();
        net_b.set_inbound_handler(Arc::new(StreamCapture(stream_tx)));
        let blob_root = dir_b.path().join("blobs");
        std::fs::create_dir(&blob_root).unwrap();
        let blob_handle = BlobHandler::new(
            BackendConfig {
                backend_type: Backend::FileSystem,
                root: blob_root.to_str().unwrap().to_string(),
                service_config: HashMap::new(),
                bucket_prefix: None,
                max_bucket_size: None,
                multipart_bucket: None,
                timeouts: Default::default(),
            },
            storage_b.clone(),
            net_b.clone(),
        )
        .await
        .unwrap();
        let handler = OperationsInboundHandler::new(
            Arc::new(DriverContext {
                storage_handle: storage_b,
                net_handle: Some(net_b.clone()),
                blob_handle: Some(blob_handle),
                graph_handle: None,
                task_handle: None,
                compute_handle: None,
                outbound_handle: None,
                vfs_handle: None,
                jobs_runtime: None,
                query_handle: None,
            }),
            RoCrateLimits::default(),
            BTreeSet::new(),
            JobsRuntime::new(),
            Shutdown::new(),
            Readiness::new(),
        );
        Self {
            net_a,
            net_b,
            handler,
            inbound: stream_rx,
            _dirs: (dir_a, dir_b),
        }
    }

    async fn exchange(&mut self, frame: &[u8]) -> bool {
        let mut outbound = self
            .net_a
            .open_stream(self.net_b.node_id(), Alpn::Bao)
            .await
            .unwrap();
        outbound.0.write_all(frame).await.unwrap();
        outbound.0.finish().unwrap();
        let (alpn, stream, peer) =
            tokio::time::timeout(Duration::from_secs(5), self.inbound.recv())
                .await
                .expect("inbound stream captured")
                .expect("inbound stream channel open");
        self.handler
            .handle_incoming_stream(alpn, stream, peer)
            .await;
        let closed =
            tokio::time::timeout(Duration::from_millis(250), outbound.1.read_to_end(1)).await;
        matches!(closed, Ok(Ok(ref bytes)) if bytes.is_empty())
    }

    async fn reply(&mut self, frame: &[u8]) -> Vec<u8> {
        let mut outbound = self
            .net_a
            .open_stream(self.net_b.node_id(), Alpn::Bao)
            .await
            .unwrap();
        outbound.0.write_all(frame).await.unwrap();
        outbound.0.finish().unwrap();
        let (alpn, stream, peer) =
            tokio::time::timeout(Duration::from_secs(5), self.inbound.recv())
                .await
                .expect("inbound stream captured")
                .expect("inbound stream channel open");
        self.handler
            .handle_incoming_stream(alpn, stream, peer)
            .await;
        let reply = tokio::time::timeout(
            Duration::from_millis(250),
            outbound.1.read_to_end(64 * 1024),
        )
        .await
        .expect("protocol reply arrived")
        .expect("reply stream readable");
        assert!(
            !reply.is_empty(),
            "BR-003_EXPECT_REPLY: routed message closed without a protocol reply"
        );
        reply
    }
}

fn replication_frame(message: &VersionReplicationMessage) -> Vec<u8> {
    let payload = message.to_bytes().expect("replication message encodes");
    let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(&payload);
    frame
}

#[tokio::test]
async fn refuses_device_family() {
    let mut boundary = BaoBoundary::start(true).await;
    let manifest = VersionReplicationMessage::VersionManifest(VersionReplicationManifest {
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        version_id: Ulid::generate(),
        group_id: Ulid::generate(),
        kind: ReplicationItemKind::Materialized,
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: UserId::nil(RealmId::from_bytes([8u8; 32])),
        current_version: true,
        current_version_generation: None,
        auth_context: AuthContext::anonymous(RealmId::from_bytes([8u8; 32])),
        blob: None,
        source: None,
        multipart: None,
        reference_intent: false,
        origin: None,
        upstream_sources: Vec::new(),
        writer_auth_context: None,
        reference_metadata: None,
        metadata: HashMap::new(),
        reference_advance: None,
        reference_advance_count: None,
        placement_policies: Vec::new(),
        original_epoch: Default::default(),
        version_generation: 0,
        logical_identity: None,
        distribution: None,
        version_origin: None,
        version_hop: None,
        sync_source: None,
    });
    let summary = VersionReplicationMessage::LocationSummaryRequest(LocationSummaryRequest {
        realm_id: RealmId::from_bytes([8u8; 32]),
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        version_id: None,
        auth_context: AuthContext::anonymous(RealmId::from_bytes([8u8; 32])),
    });
    for message in [manifest, summary] {
        assert!(
            boundary.exchange(&replication_frame(&message)).await,
            "BR-003_EXPECT_CLOSE: device bao family refusal remained open"
        );
    }
    boundary.net_a.shutdown().await;
    boundary.net_b.shutdown().await;
}

#[tokio::test]
async fn bao_frame_validation() {
    let mut boundary = BaoBoundary::start(false).await;
    let mut malformed = 8u32.to_be_bytes().to_vec();
    malformed.extend_from_slice(b"x");
    let oversized = u32::MAX.to_be_bytes().to_vec();
    for frame in [malformed, oversized] {
        assert!(
            boundary.exchange(&frame).await,
            "BR-003_EXPECT_CLOSE: malformed bao frame remained open"
        );
    }
    boundary.net_a.shutdown().await;
    boundary.net_b.shutdown().await;
}

#[tokio::test]
async fn answers_location_summary() {
    let mut boundary = BaoBoundary::start(false).await;
    let realm_id = RealmId::from_bytes([8u8; 32]);
    // The bucket record names a group with no authorization document in
    // storage, so the operation answers a deterministic typed denial.
    let bucket = BucketInfo {
        group_id: Ulid::generate(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: UserId::nil(realm_id),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    boundary
        .handler
        .context
        .storage_handle
        .send_storage_effect(aruna_core::effects::StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: b"bucket".to_vec().into(),
            value: bucket.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    let request = VersionReplicationMessage::LocationSummaryRequest(LocationSummaryRequest {
        realm_id,
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        version_id: None,
        auth_context: AuthContext::anonymous(realm_id),
    });
    let reply = boundary.reply(&replication_frame(&request)).await;
    let len = u32::from_be_bytes(reply[..4].try_into().unwrap()) as usize;
    assert_eq!(len, reply.len() - 4, "reply frame length matches payload");
    assert_eq!(
        VersionReplicationMessage::from_bytes(&reply[4..]).unwrap(),
        VersionReplicationMessage::LocationSummaryDenied,
        "BR-003_EXPECT_REPLY: an accepted message must answer, not close silently"
    );
    boundary.net_a.shutdown().await;
    boundary.net_b.shutdown().await;
}

#[tokio::test]
async fn cancel_drops_handler() {
    let mut boundary = BaoBoundary::start(false).await;
    let mut outbound = boundary
        .net_a
        .open_stream(boundary.net_b.node_id(), Alpn::Bao)
        .await
        .unwrap();
    // One byte surfaces the stream without completing a frame, so the
    // handler is inside its bounded read when the outer timeout drops it.
    outbound.0.write_all(&[0u8]).await.unwrap();
    let (alpn, stream, peer) =
        tokio::time::timeout(Duration::from_secs(5), boundary.inbound.recv())
            .await
            .expect("inbound stream captured")
            .expect("inbound stream channel open");
    let cancelled = tokio::time::timeout(
        Duration::from_millis(200),
        boundary.handler.handle_incoming_stream(alpn, stream, peer),
    )
    .await;
    assert!(cancelled.is_err(), "handler completed without a frame");
    drop(outbound);
    boundary.net_a.shutdown().await;
    boundary.net_b.shutdown().await;
}

// A stop does not wait for the next try of a topic, which can be half a minute away.
#[tokio::test(start_paused = true)]
async fn stop_wakes_retry() {
    let shutdown = Shutdown::new();
    let worker = Arc::new(DocumentReconcileCoalescer::new(shutdown.clone()));
    let topic = irokle::TopicId::from_bytes([1; 32]);
    for _ in 0..8 {
        (worker.queue()).finished(vec![topic], PassEnd::Broken, Instant::now());
    }
    let (storage, _receivers) = aruna_storage::storage::handle::StorageHandle::new();
    worker.trigger(Arc::new(DriverContext::storage_only(storage)), vec![topic]);
    let budget = Duration::from_secs(8);
    tokio::time::sleep(budget).await;
    assert_eq!(shutdown.tracked_children(), 1);
    assert!(shutdown.drain(budget).await);
}
