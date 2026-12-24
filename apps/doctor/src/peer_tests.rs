//! Tests that a node whose databases were merged syncs with its peer and answers queries as before.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::tests::{merge, merged_rows, split_node};
use crate::bundle::tests::{identity, insert};
use crate::copy::tests::NodeRows;
use crate::tests::fixtures::{built_kinds, open_database};
use aruna::inbound::{IncomingFixture, initialize_incoming_fixture};
use aruna::tasks::incoming::restore::start_task_queues;
use aruna_clock::testing::poll_until;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    KEYSPACE_CATALOG, NODE_STATE_KEY, NODE_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::metadata::MetadataQueryResults;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structured_id::StructuredId;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentOperation, mint_local_document,
};
use aruna_ops_data::metadata::local_query::LocalQueryOperation;
use aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation;
use aruna_ops_identity::shard::restore::RestoreTopicsOperation;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive, drive_retry};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_runner::testing::{scan_prefix, seed_open_access};
use aruna_scheduler::TaskHandle;
use aruna_scheduler::shutdown::Shutdown;
use aruna_storage::storage::worker::FjallStorage;
use aruna_test_harness::metadata::open_graphs;
use aruna_test_harness::projection::replay_event_log;
use commonstorage::{Database, DatabaseKind, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Runtime;
use ulid::Ulid;

const REALM: RealmId = RealmId([61; 32]);
/// A hang cap, never a speed bound.
pub(crate) const CAP: Duration = Duration::from_secs(300);
const NAMES: &str = "SELECT ?name WHERE { ?s <http://schema.org/name> ?name }";

fn group_id() -> GroupId {
    Ulid::from_parts(5, 5)
}

/// A node on its own runtime, so a stop ends everything that holds its database.
pub(crate) struct Peer {
    pub(crate) runtime: Runtime,
    pub(crate) context: Arc<DriverContext>,
    pub(crate) net: NetHandle,
    incoming: IncomingFixture,
    queues: Shutdown,
}

impl Peer {
    fn start(root: &Path, kind: DatabaseKind, seed: u8) -> Self {
        Self::open(root, kind, iroh::SecretKey::from_bytes(&[seed; 32]), REALM)
    }

    pub(crate) fn open(
        root: &Path,
        kind: DatabaseKind,
        secret: iroh::SecretKey,
        realm_id: RealmId,
    ) -> Self {
        let runtime = Runtime::new().unwrap();
        let (context, net, incoming, queues) = runtime.block_on(async {
            let policy = FjallPersistPolicy::Buffer;
            let path = root.to_str().unwrap();
            let storage = FjallStorage::open_database(kind, path, policy, CACHE_BYTES, SLOW_CALL);
            let storage = storage.unwrap();
            let settings = NetConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                secret_key: Some(secret),
                realm_id,
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                ..NetConfig::default()
            };
            let net = NetHandle::new(settings, storage.clone()).await.unwrap();
            let tasks = TaskHandle::new();
            let graphs = open_graphs(&root.join("craqle"), &net, &storage);
            let context = Arc::new(DriverContext {
                net_handle: Some(net.clone()),
                graph_handle: Some(graphs),
                task_handle: Some(tasks.clone()),
                ..DriverContext::storage_only(storage)
            });
            let incoming = initialize_incoming_fixture(context.clone()).unwrap();
            let queues = Shutdown::new();
            start_task_queues(context.clone(), tasks, JobsRuntime::new(), &queues).await;
            (context, net, incoming, queues)
        });
        Self {
            runtime,
            context,
            net,
            incoming,
            queues,
        }
    }

    pub(crate) fn rows(&self) -> NodeRows {
        let mut rows = NodeRows::new();
        self.runtime.block_on(async {
            for space in KEYSPACE_CATALOG {
                for (key, value) in scan_prefix(&self.context.storage_handle, space, b"").await {
                    rows.insert((space.to_string(), key.to_vec()), value.to_vec());
                }
            }
        });
        rows
    }

    /// Waits until the outbox is empty and every other node confirmed all events of this one.
    pub(crate) fn wait_delivered(&self) {
        let mut seen = String::new();
        let delivered = self.runtime.block_on(poll_until(CAP, async || {
            let storage = &self.context.storage_handle;
            let open = scan_prefix(storage, SYNC_OUTBOX_KEYSPACE, b"").await.len();
            let lag = self.net.delivery_lag(1).await;
            seen = format!("{open} rows, {lag:?}");
            (open == 0 && lag.is_ok_and(|lag| lag.owed == 0)).then_some(())
        }));
        assert!(delivered.is_some(), "still open: {seen}");
    }

    fn actor(&self) -> Actor {
        Actor {
            node_id: self.net.node_id(),
            user_id: UserId::nil(REALM),
            realm_id: REALM,
        }
    }

    /// Makes both nodes known to each other and joins the topics they share, as a start does.
    fn meet(&self, other: &Self) {
        for (node, peer) in [(self, other), (other, self)] {
            node.runtime.block_on(async {
                node.net.add_peer_addr(peer.net.endpoint_addr()).await;
                node.net.reload_realm_peers().await.unwrap();
            });
        }
        for node in [self, other, self] {
            let (id, context) = (node.net.node_id(), node.context.as_ref());
            node.runtime.block_on(async {
                let restore = RestoreTopicsOperation::new(id, REALM);
                drive(restore, context).await.unwrap();
                // A placement that is not settled yet asks for another pass by itself.
                let _ = drive(ReconcilePlacementsOperation::new(REALM, id, true), context).await;
            });
        }
    }

    /// Stores the rows that say who may read, and `config`.
    fn configure(&self, config: &RealmConfigDocument) {
        let scope = (REALM, group_id(), self.net.node_id());
        let write = StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: (*REALM.as_bytes()).into(),
            value: config.to_bytes(&self.actor()).unwrap().into(),
            txn_id: None,
        };
        let written = self.runtime.block_on(async {
            seed_open_access(&self.context, scope, "/denied", None, Vec::new()).await;
            self.context.storage_handle.send_storage_effect(write).await
        });
        assert!(matches!(
            written,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
    }

    /// Creates a public document called `name`.
    fn create(&self, config: &RealmConfigDocument, name: &str) {
        let (actor, group_id) = (self.actor(), group_id());
        let mut ids = IdMint::new(rand::random());
        let now = aruna_core::time::unix_timestamp_millis();
        let minted = mint_local_document(config, &actor, group_id, name, &mut ids, now).unwrap();
        let document = CreateDocumentConfig {
            actor,
            group_id,
            document_id: minted.as_ulid(),
            document_path: name.to_string(),
            public: true,
            payload: CreateDocumentPayload::Scaffold {
                name: name.to_string(),
                description: "Written beside a merge".to_string(),
                date_published: "2026-12-23".to_string(),
                license: None,
            },
        };
        self.runtime.block_on(async {
            let context = self.context.as_ref();
            let create = || CreateDocumentOperation::new(document.clone());
            drive_retry(create, context, b"create").await.unwrap();
            replay_event_log(context).await.unwrap();
        });
    }

    /// Waits until a query on this node finds the documents called `expected` and no other.
    fn wait_names(&self, expected: &[&str]) {
        let mut seen = String::new();
        let found = self.runtime.block_on(poll_until(CAP, async || {
            let query = LocalQueryOperation::new((REALM, None), None, NAMES.into());
            let answer = drive(query, self.context.as_ref()).await;
            seen = format!("{answer:?}");
            let Ok(MetadataQueryResults::Solutions(rows)) = answer else {
                return None;
            };
            let names: Vec<_> = rows.iter().flat_map(|row| row.values()).collect();
            let named = |name: &&str| names.iter().any(|found| found.contains(*name));
            (names.len() == expected.len() && expected.iter().all(named)).then_some(())
        }));
        assert!(
            found.is_some(),
            "expected {expected:?}, last answer: {seen}"
        );
    }

    /// Stops the node and waits until its database may be opened again.
    pub(crate) fn stop(self, root: &Path, kind: DatabaseKind) {
        let Self {
            runtime,
            context,
            net,
            incoming,
            queues,
        } = self;
        runtime.block_on(async {
            assert!(incoming.stop(CAP).await);
            context.task_handle.as_ref().unwrap().shutdown(CAP).await;
            assert!(queues.drain(CAP).await);
            net.shutdown().await;
            let graphs = context.graph_handle.as_ref().unwrap();
            graphs.flush_persistence().await.unwrap();
            graphs.close().await.unwrap();
            context.storage_handle.sync_all().await.unwrap();
        });
        drop((incoming, context, net));
        runtime.shutdown_timeout(CAP);
        let released = Runtime::new().unwrap().block_on(poll_until(CAP, async || {
            Database::open(kind, root, OpenOptions::new()).ok()
        }));
        assert!(released.is_some(), "the stopped node keeps its database");
    }
}

// The merged node keeps its place in every topic: it gets what its peer wrote while it was away,
// its own next change reaches the peer, and queries find the graphs of before and after.
#[test]
fn merged_node_syncs() {
    for kind in built_kinds() {
        let dir = tempfile::tempdir().unwrap();
        let (root, other) = (dir.path().join("first"), dir.path().join("second"));
        let first = Peer::start(&root, kind, 1);
        let second = Peer::start(&other, kind, 2);
        let mut config = RealmConfigDocument::default_for_realm(REALM, Vec::new());
        config.seed_default_placement();
        for (band, node) in [&first, &second].into_iter().enumerate() {
            config.ensure_node(node.net.node_id(), RealmNodeKind::Management);
            config.seed_job_control(node.net.node_id(), band as u32);
        }
        first.configure(&config);
        second.configure(&config);
        first.meet(&second);
        first.create(&config, "before");
        second.wait_names(&["before"]);
        first.wait_names(&["before"]);

        first.stop(&root, kind);
        second.create(&config, "meanwhile");
        insert(
            &open_database(&root),
            NODE_STATE_KEYSPACE,
            NODE_STATE_KEY,
            &identity(),
        );
        let whole = split_node(&root, kind);
        let checks = merge(&root).unwrap().checks;
        assert_eq!(checks.cursors_unknown, 0);
        assert_eq!(merged_rows(&root), whole);

        let first = Peer::start(&root, kind, 1);
        first.wait_names(&["before"]);
        first.meet(&second);
        first.wait_names(&["before", "meanwhile"]);
        first.create(&config, "after");
        second.wait_names(&["after", "before", "meanwhile"]);
        first.stop(&root, kind);
        second.stop(&other, kind);
    }
}
