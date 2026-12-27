//! A node with its queues and its own runtime, for tests with migrated nodes that sync.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::copy::tests::NodeRows;
use aruna::inbound::{IncomingFixture, initialize_incoming_fixture};
use aruna::tasks::incoming::restore::start_task_queues;
use aruna_clock::testing::poll_until;
use aruna_core::keyspaces::{KEYSPACE_CATALOG, SYNC_OUTBOX_KEYSPACE};
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::structs::identity::realm::RealmId;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_runner::testing::scan_prefix;
use aruna_scheduler::TaskHandle;
use aruna_scheduler::shutdown::Shutdown;
use aruna_storage::storage::worker::FjallStorage;
use aruna_test_harness::metadata::open_graphs;
use commonstorage::{Database, DatabaseKind, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Runtime;

/// A hang cap, never a speed bound.
pub(crate) const CAP: Duration = Duration::from_secs(300);

/// A node on its own runtime, so a stop ends everything that holds its database.
pub(crate) struct Peer {
    pub(crate) runtime: Runtime,
    pub(crate) context: Arc<DriverContext>,
    pub(crate) net: NetHandle,
    incoming: IncomingFixture,
    queues: Shutdown,
}

impl Peer {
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
