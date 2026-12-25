//! Tries every storage fault inside an edit on a device, from its queue to the holder that
//! accepts it, and while no holder answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use aruna_core::alpn::Alpn;
use aruna_core::document::DocumentTarget;
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::metadata::api::{ExportMetadataResult, RoCrateExportView, UpdateDocumentMutation};
use aruna_core::metadata::protocol::{MetadataTransportMessage, decode_frame, encode_frame};
use aruna_core::metadata::{
    MetadataCrateRequest, MetadataEffect, MetadataGraphPolicy, MetadataRequestDurability,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::synced_folder::SyncRefusal;
use aruna_core::structured_id::StructuredId;
use aruna_core::user::id::UserId;
use aruna_p2p::streams::BiStream;
use aruna_p2p::{InboundEventHandler, NetHandle};
use aruna_rdf_graph::{GraphHandle, GraphOptions, MetadataSearchStorage};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::explore::{Scenario, assert_sound};
use aruna_runner::testing::{seed_access, send_metadata_effect, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use ulid::Ulid;

use super::drain::drain_publish_queue;
use super::edit::{apply_local_edit, read_actor, render, replay_queued_edits};
use crate::device::publish_queue::{DrainOutcome, PublishKind, PublishState};
use crate::device::replica::{ReplicaOrigin, ReplicaRecord};
use crate::device::replica_store::{read_replica, store_replica};
use crate::device::sync_status::read_publish_entries;
use crate::metadata::api::export_types::ExportMetadataRequest;
use crate::metadata::create_document::mint_local_document;
use crate::metadata::forward::routed::export::DeviceExportOperation;
use crate::tests::loopback::{Later, OnePeer, own_net};

/// Longer than any wait between two attempts to publish an edit.
const RETRY_MS: u64 = 24 * 60 * 60 * 1000;
/// Passes after which an edit that still waits never leaves.
const PASSES: u64 = 4;

/// Edits a document on a device and tries to publish the edit. The device's net also holds the
/// document, so the forwarded edit travels over an in-process stream.
struct DeviceEdit {
    net: NetHandle,
    holder: Arc<Holder>,
}

/// Accepts every edit and keeps its dot, which a repeated forward does not count again.
struct Holder {
    /// Whether the holder answers; else it hangs up and the edit waits on the device.
    answers: bool,
    accepted: Mutex<BTreeSet<([u8; 32], u64)>>,
}

#[async_trait::async_trait]
impl InboundEventHandler for Holder {
    async fn handle_incoming_stream(&self, _alpn: Alpn, mut stream: BiStream, _peer: NodeId) {
        if !self.answers {
            return;
        }
        // A device that ends breaks its stream off, and the edit then never arrived here.
        let mut header = [0u8; 5];
        if stream.1.read_exact(&mut header).await.is_err() {
            return;
        }
        let length = u32::from_be_bytes(header[1..].try_into().unwrap());
        let mut frame = vec![0u8; length as usize];
        if stream.1.read_exact(&mut frame).await.is_err() {
            return;
        }
        let Ok(MetadataTransportMessage::ForwardApplyBatch { batch, .. }) =
            decode_frame(header[0], &frame)
        else {
            panic!("the device forwards only its edits");
        };
        let dot = (batch.actor, batch.counter);
        self.accepted.lock().unwrap().insert(dot);
        let result = Ok(Box::new(record()));
        let answer = MetadataTransportMessage::ForwardedApplyBatch { result };
        let answer = encode_frame(&answer).unwrap();
        stream.0.write_all(&answer).await.ok();
        stream.0.finish().ok();
    }
}

fn actor() -> Actor {
    let realm_id = RealmId::from_bytes([7; 32]);
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[66; 32]).public(),
        user_id: UserId::local(Ulid::from_parts(7, 2), realm_id),
        realm_id,
    }
}

fn config() -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(actor().realm_id, Vec::new(), 1);
    config.seed_default_placement();
    config.ensure_node(actor().node_id, RealmNodeKind::Server);
    config.snapshot_candidate_map();
    config
}

fn record() -> MetadataRegistryRecord {
    let (group_id, path) = (Ulid::from_parts(7, 1), "notes");
    let mut ids = IdMint::new(1);
    let minted = mint_local_document(&config(), &actor(), group_id, path, &mut ids, 1);
    let document_id = minted.unwrap().as_ulid();
    MetadataRegistryRecord {
        realm_id: actor().realm_id,
        group_id,
        document_id,
        public: true,
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        ..crate::tests::device::record()
    }
}

/// The replica of the document as the last refresh left it.
fn refreshed(jsonld: String) -> ReplicaRecord {
    let record = record();
    let origin = ReplicaOrigin::Realm;
    let path = record.document_path.clone();
    let mut replica = ReplicaRecord::new(record.document_id, record.group_id, path, origin);
    replica.record = Some(Box::new(record));
    replica.displayed_jsonld = jsonld;
    replica
}

async fn current(context: &DriverContext) -> ReplicaRecord {
    let read = drive(read_replica(record().document_id), context).await;
    read.unwrap().expect("the replica is stored")
}

/// The document as the owner reads it on the device, or opens it in the editor.
async fn read_document(context: &DriverContext, view: RoCrateExportView) -> String {
    let request = ExportMetadataRequest {
        auth: None,
        document_id: record().document_id,
        view,
        limit: None,
        offset: None,
        after: None,
    };
    let export = DeviceExportOperation::new(current(context).await, request);
    match drive(export, context).await {
        Ok(ExportMetadataResult::Full { jsonld, .. }) => jsonld,
        Ok(ExportMetadataResult::Raw { raw, .. }) => raw.revision.jsonld,
        other => panic!("the device exports the document, not {other:?}"),
    }
}

/// The document as the graph of the device holds it.
async fn shown(context: &DriverContext) -> String {
    let render = render(&record().graph_iri);
    drive(render, context).await.unwrap()
}

impl DeviceEdit {
    async fn new(answers: bool) -> Self {
        let net = own_net([66; 32], actor().realm_id).await;
        let accepted = Mutex::default();
        let holder = Arc::new(Holder { answers, accepted });
        net.set_inbound_handler(holder.clone());
        Self { net, holder }
    }
}

impl Scenario for DeviceEdit {
    async fn context(&self, storage: StorageHandle, files: &Path) -> DriverContext {
        let options = GraphOptions::default().with_search_storage(MetadataSearchStorage::Memory);
        let graph = GraphHandle::open(files.join("meta"), actor().node_id, None, None, options);
        storage.install_metadata_indexes(files.join("meta"));
        DriverContext {
            net_handle: Some(self.net.clone()),
            graph_handle: Some(graph.expect("the graph store opens")),
            ..test_context(storage)
        }
    }

    async fn seed(&self, context: &DriverContext) {
        self.holder.accepted.lock().unwrap().clear();
        let scope = (actor().realm_id, record().group_id, actor().node_id);
        seed_access(context, scope, "/denied").await;
        let target = DocumentTarget::RealmConfig {
            realm_id: actor().realm_id,
        };
        let bytes = config().to_bytes(&actor()).unwrap();
        let write = aruna_ops_identity::document_repository::write_effect(&target, bytes, None);
        context.storage_handle.send_effect(write).await;
        let request = MetadataCrateRequest {
            graph_iri: record().graph_iri,
            name: "Notes".to_string(),
            description: "Offline notes".to_string(),
            date_published: "2026-08-29".to_string(),
            license: None,
            policy: MetadataGraphPolicy {
                public: false,
                permission_paths: vec![record().permission_path],
            },
            durability: MetadataRequestDurability::Durable,
            deterministic_actor: Some([1; 32]),
        };
        let request = Box::new(request);
        send_metadata_effect(context, MetadataEffect::CreateCrate { request }).await;
        let replica = refreshed(shown(context).await);
        drive(store_replica(&replica), context).await.unwrap();
    }

    async fn act(&self, context: &DriverContext) -> Result<(), String> {
        let replica = refreshed(String::new());
        let mutation = UpdateDocumentMutation::UpsertDataEntity {
            jsonld: r#"{"@id":"ada.txt","@type":"File","name":"Ada"}"#.to_string(),
        };
        let edit = apply_local_edit(actor().user_id, actor().node_id, &replica, mutation, 0);
        let edited = drive(edit, context).await;
        let drain = drain_publish_queue(context.node_and_realm());
        drive(drain, context).await.ok();
        edited.map(|_| ()).map_err(|error| error.to_string())
    }

    /// Every case ends with a start of the node: only the replay there merges an edit that was
    /// queued before its answer got lost.
    async fn recover(&self, context: &DriverContext) {
        drive(replay_queued_edits(), context).await.unwrap();
        if !self.holder.answers {
            return;
        }
        for pass in 1..=PASSES {
            let drain = drain_publish_queue(context.node_and_realm());
            let drained = drive(Later(drain, pass * RETRY_MS), context).await;
            if drained == Ok(DrainOutcome::Idle) {
                return;
            }
        }
    }

    async fn check(
        &self,
        context: &DriverContext,
        _files: &Path,
        acknowledged: bool,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let entries = drive(read_publish_entries(), context).await.unwrap();
        if entries.len() > 1 || (acknowledged && entries.is_empty()) {
            problems.push(format!("{} entries for one edit", entries.len()));
        }
        let mut published = BTreeSet::new();
        for entry in &entries {
            let done = matches!(entry.state, PublishState::Published { .. });
            if done != self.holder.answers {
                problems.push(format!("the edit stays {:?}", entry.state));
            }
            if let (true, PublishKind::Edit { batch, .. }) = (done, &entry.kind) {
                published.insert((batch.actor, batch.counter));
            }
        }
        if *self.holder.accepted.lock().unwrap() != published {
            problems.push("the holder and the queue know other edits".to_string());
        }
        let replica = current(context).await;
        let waiting = entries.len() - published.len();
        if replica.pending_edits as usize != waiting {
            let counted = replica.pending_edits;
            problems.push(format!("{counted} edits counted, {waiting} wait"));
        }
        let read = read_actor(record().document_id);
        let counter = drive(read, context).await.unwrap().map(|own| own.counter);
        if counter.unwrap_or_default() as usize != entries.len() {
            problems.push(format!("the device's actor stands at {counter:?}"));
        }
        // A waiting edit is only here. A published one that broke off before it was merged or
        // shown comes back with the next refresh from the holder, which this node does not run.
        let merged = shown(context).await.contains("Ada");
        let displayed = read_document(context, RoCrateExportView::Full).await;
        let edited = read_document(context, RoCrateExportView::Raw).await;
        if displayed.contains("Ada") != edited.contains("Ada") {
            problems.push("the editor opens another document than the owner sees".to_string());
        }
        let displayed = displayed.contains("Ada");
        let (may, must) = (!entries.is_empty(), waiting > 0);
        if (merged || displayed) && !may || !(merged && displayed) && must {
            problems.push(format!(
                "the graph has the edit: {merged}, the owner sees it: {displayed}"
            ));
        }
        if acknowledged && !merged {
            problems.push("the graph lacks the acknowledged edit".to_string());
        }
        problems
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publishing_survives_faults() {
    assert_sound(&DeviceEdit::new(true).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_edit_survives() {
    assert_sound(&DeviceEdit::new(false).await).await;
}

// Ten tries without an answer leave the edit waiting, and it goes out by itself once the realm is
// back. An edit the holder keeps refusing is parked for the owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_edit_returns() {
    let answer = |result| Some(MetadataTransportMessage::ForwardedApplyBatch { result });
    let refusal = answer(Err(SyncRefusal::Unavailable));
    for (failure, parks) in [(None, false), (refusal, true)] {
        let device = DeviceEdit::new(false).await;
        let peer = Arc::new(OnePeer(Mutex::new(failure)));
        device.net.set_inbound_handler(peer.clone());
        let files = tempfile::tempdir().unwrap();
        let context = device.context(MemoryStorage::open(), files.path()).await;
        device.seed(&context).await;
        device.act(&context).await.unwrap();
        let publish = async |pass| {
            let drain = drain_publish_queue(context.node_and_realm());
            drive(Later(drain, pass * RETRY_MS), &context)
                .await
                .unwrap();
            let entries = drive(read_publish_entries(), &context).await.unwrap();
            entries[0].state.clone()
        };
        let mut state = publish(1).await;
        for pass in 2..=10 {
            state = publish(pass).await;
        }
        assert_eq!(matches!(state, PublishState::Failed { .. }), parks);
        // One refusal right after the realm is back does not park it either.
        if !parks {
            *peer.0.lock().unwrap() = answer(Err(SyncRefusal::Unavailable));
            assert!(!matches!(publish(11).await, PublishState::Failed { .. }));
        }
        *peer.0.lock().unwrap() = answer(Ok(Box::new(record())));
        let published = matches!(publish(12).await, PublishState::Published { .. });
        assert_eq!(published, !parks);
    }
}
