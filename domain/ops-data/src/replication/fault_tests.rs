//! Tries every storage fault of the source from the request of a copy to the version stored at
//! its target, with real files on both sides. The storage of the target does not fail here.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aruna_core::alpn::Alpn;
use aruna_core::document::DocumentTarget;
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{BLOB_VERSIONS_KEYSPACE, REPLICATION_JOB_KEYSPACE};
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::storage::replication_queue::{
    ReplicateScopeInput, ReplicateScopeTarget, ReplicationMode,
};
use aruna_p2p::streams::BiStream;
use aruna_p2p::{InboundEventHandler, NetHandle};
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{blob_over, seed_access, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use aruna_test_harness::staging::create_test_bucket;
use tempfile::TempDir;
use tokio::sync::RwLock;

use super::drain::{NextTimerOperation, ProcessBatchOperation};
use super::drain_timer::ReplicationTimerOperation;
use super::incoming::stream::{BaoAdmission, BaoPeerStream, ServeBaoOperation};
use super::page::deliver::MetadataPages;
use super::queue::QueueBlobOperation;
use crate::tests::loopback::{Later, own_net};
use crate::tests::objects::{
    BUCKET, CONTENT, KEY, SECRET, group, head_version, node, owner, read_object, realm,
    store_object, stored, sweep_blobs, unsettled,
};
use crate::timer::TimerInput;

/// Longer than any wait between two attempts of a copy.
const RETRY_MS: u64 = 24 * 60 * 60 * 1000;
/// Attempts after which a copy that still waits never ends.
const ATTEMPTS: u64 = 4;
const STREAM_WAIT: Duration = Duration::from_secs(30);

/// Copies the current version of an object to a node with a store and files of its own, which
/// shares the net of the source, so both ends talk over in-process streams.
struct Copy {
    net: NetHandle,
    target: Arc<Target>,
    /// Whether the request was accepted, also when the node ends while it works on the copy.
    accepted: AtomicBool,
}

#[derive(Default)]
struct Target {
    /// The target of the running case and the folder of its files.
    node: Mutex<Option<(TempDir, DriverContext)>>,
    /// Read while a stream is served, so a write guard waits for the target to rest.
    serving: RwLock<()>,
}

impl Target {
    fn context(&self) -> DriverContext {
        let node = self.node.lock().unwrap();
        node.as_ref().expect("the case has a target").1.clone()
    }

    fn files(&self) -> std::path::PathBuf {
        let node = self.node.lock().unwrap();
        node.as_ref()
            .expect("the case has a target")
            .0
            .path()
            .into()
    }
}

#[async_trait::async_trait]
impl InboundEventHandler for Target {
    async fn handle_incoming_stream(&self, _alpn: Alpn, stream: BiStream, peer: NodeId) {
        let _serving = self.serving.read().await;
        let context = self.context();
        let blob = context.blob_handle.as_ref().unwrap();
        let Ok(stream_id) = blob.accept_stream(peer, stream, STREAM_WAIT).await else {
            return;
        };
        let Ok(payload) = blob.first_frame(stream_id, STREAM_WAIT).await else {
            return blob.close_stream(stream_id).await;
        };
        let stream = BaoPeerStream {
            realm_id: realm(),
            local_node: node(),
            peer,
            stream_id,
        };
        let (routing, limits) = (node_routing(&context), RoCrateLimits::default());
        let serve = ServeBaoOperation::new(stream, BaoAdmission::Infra, payload, routing, &limits);
        if drive(serve, &context).await.is_err() {
            blob.close_stream(stream_id).await;
        }
    }
}

impl Copy {
    async fn new() -> Self {
        let net = own_net(SECRET, realm()).await;
        let target = Arc::new(Target::default());
        net.set_inbound_handler(target.clone());
        let accepted = AtomicBool::new(false);
        Self {
            net,
            target,
            accepted,
        }
    }

    async fn over(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        let context = blob_over(&test_context(storage), files, self.net.clone()).await;
        DriverContext {
            net_handle: Some(self.net.clone()),
            ..context
        }
    }
}

/// Stores the realm with this node in it, the group and its bucket; its owner's auth.
async fn seed_bucket(context: &DriverContext) -> AuthContext {
    let auth = seed_access(context, (realm(), group(), node()), "/denied").await;
    let actor = Actor {
        node_id: node(),
        user_id: auth.user_id,
        realm_id: realm(),
    };
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 1);
    config.ensure_node(node(), RealmNodeKind::Server);
    let target = DocumentTarget::RealmConfig { realm_id: realm() };
    let bytes = config.to_bytes(&actor).unwrap();
    let write = aruna_ops_identity::document_repository::write_effect(&target, bytes, None);
    context.storage_handle.send_effect(write).await;
    create_test_bucket(context, group(), owner(), BUCKET).await;
    auth
}

impl Scenario for Copy {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        self.over(storage, files).await
    }

    async fn seed(&self, context: &DriverContext) {
        self.accepted.store(false, Ordering::Relaxed);
        seed_bucket(context).await;
        store_object(context).await;
        let files = tempfile::tempdir().unwrap();
        let target = self.over(MemoryStorage::open(), files.path()).await;
        seed_bucket(&target).await;
        *self.target.node.lock().unwrap() = Some((files, target));
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let input = ReplicateScopeInput {
            bucket: BUCKET.to_string(),
            target: ReplicateScopeTarget::Object {
                key: KEY.to_string(),
            },
            target_node_id: node(),
            auth_context: AuthContext::new(owner(), realm()),
            replicate_delete_markers: true,
            mode: ReplicationMode::OnDemand,
        };
        let queue = QueueBlobOperation::new(input, None).with_plaintext(false);
        let queued = drive(queue, context).await;
        self.accepted.store(queued.is_ok(), Ordering::Relaxed);
        let mut timer = TimerInput::new(aruna_core::time::unix_timestamp_millis(), Some(node()));
        timer.routing = node_routing(context);
        timer.serving = context.node_and_realm();
        drive(ReplicationTimerOperation::new(&timer), context)
            .await
            .ok();
        queued.map(|_| ()).map_err(|error| error.to_string())
    }

    async fn recover(&self, context: &DriverContext) {
        for attempt in 1..=ATTEMPTS {
            drop(self.target.serving.write().await);
            let next = drive(NextTimerOperation::new(), context).await;
            if next.expect("the queue is read").is_none() {
                break;
            }
            let (routing, serving) = (node_routing(context), context.node_and_realm());
            let batch = ProcessBatchOperation::new(MetadataPages, routing, serving);
            let run = drive(Later(batch, attempt * RETRY_MS), context).await;
            run.expect("the queue is drained");
        }
        drop(self.target.serving.write().await);
        sweep_blobs(context).await;
        sweep_blobs(&self.target.context()).await;
    }

    async fn check(
        &self,
        context: &DriverContext,
        files: &Path,
        _acknowledged: bool,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let accepted = self.accepted.load(Ordering::Relaxed);
        let target = self.target.context();
        let waiting = stored(context, REPLICATION_JOB_KEYSPACE).len();
        if waiting > 0 {
            problems.push(format!("{waiting} copies wait after every attempt"));
        }
        let version = head_version(context);
        if read_object(context).await != Ok(Some(CONTENT.to_vec())) {
            problems.push("the source lost the object".to_string());
        }
        // The queue is empty, so an accepted request stands for one copy of that version.
        let versions = stored(&target, BLOB_VERSIONS_KEYSPACE).len();
        let copied = match read_object(&target).await {
            Ok(Some(content)) => versions == 1 && content == CONTENT,
            Ok(None) => versions == 0 && !accepted,
            Err(_) => false,
        };
        let held = head_version(&target);
        if !copied || held.is_some_and(|held| Some(held) != version) {
            problems.push(format!(
                "the target has {versions} versions, its head {held:?}"
            ));
        }
        let target_files = self.target.files();
        let sides = [
            ("source", context, files),
            ("target", &target, &target_files),
        ];
        for (side, context, files) in sides {
            let found = unsettled(context, files).await;
            problems.extend(found.iter().map(|problem| format!("{side}: {problem}")));
        }
        problems
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copying_survives_faults() {
    assert_sound(&Copy::new().await).await;
}
