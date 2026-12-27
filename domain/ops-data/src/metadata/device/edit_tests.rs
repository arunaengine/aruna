//! Tests owner edits on a device replica: forwarding, queue replay and holder refusals.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    ApplyEditOperation, DeviceEditError, EditStep, accepts_edits, apply_local_edit,
    authored_source, read_actor, reject_edit, render, replay_queued_edits, replays_edit,
};
use crate::device::publish_queue::{
    MAX_PUBLISH_ENTRIES, PublishEntry, PublishKind, PublishState, publish_entry,
};
use crate::device::replica::{ReplicaOrigin, ReplicaRecord};
use crate::tests::device::record;
use aruna_core::calls::IoResult;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::metadata::{
    MetadataBatch, MetadataBatchSource, MetadataCrateRequest, MetadataEffect, MetadataEvent,
    MetadataGraphPolicy, MetadataRequestDurability,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::user::id::UserId;
use aruna_runner::driver::DriverContext;
use aruna_runner::driver::drive;
use craqle::VectorClock;
use std::sync::Arc;
use ulid::Ulid;

fn node(seed: u8) -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn edit(state: PublishState) -> PublishEntry {
    let mut entry = PublishEntry::edit(
        Ulid::generate(),
        UserId::local(Ulid::generate(), RealmId::from_bytes([3u8; 32])),
        &record(),
        MetadataBatch {
            graph_iri: record().graph_iri,
            actor: [7u8; 32],
            counter: 1,
            base_clock: VectorClock::default(),
            ops: Vec::new(),
            timestamp_millis: 9,
        },
        MetadataBatchSource::UpsertDataEntity {
            jsonld: "{}".to_string(),
        },
        aruna_core::time::unix_timestamp_millis(),
    );
    entry.state = state;
    entry
}

/// A device node whose replica already holds the document's graph.
async fn device() -> (
    tempfile::TempDir,
    Arc<DriverContext>,
    MetadataRegistryRecord,
) {
    let dir = tempfile::tempdir().unwrap();
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let graph = aruna_rdf_graph::GraphHandle::open(
        dir.path().join("metadata"),
        node(1),
        None,
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default()
            .with_search_storage(aruna_rdf_graph::MetadataSearchStorage::Memory),
    )
    .unwrap();
    storage.install_metadata_indexes(dir.path().join("metadata"));
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph),
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let record = record();
    assert!(matches!(
        aruna_runner::testing::send_metadata_effect(
            &context,
            MetadataEffect::CreateCrate {
                request: Box::new(MetadataCrateRequest {
                    graph_iri: record.graph_iri.clone(),
                    name: "Notes".to_string(),
                    description: "Offline notes".to_string(),
                    date_published: "2026-08-29".to_string(),
                    license: None,
                    policy: MetadataGraphPolicy {
                        public: false,
                        permission_paths: vec![record.permission_path.clone()],
                    },
                    durability: MetadataRequestDurability::Durable,
                    deterministic_actor: Some([1u8; 32]),
                }),
            }
        )
        .await,
        Event::Metadata(MetadataEvent::CreateCrateResult { .. })
    ));
    (dir, context, record)
}

fn contact(name: &str) -> aruna_core::metadata::api::UpdateDocumentMutation {
    aruna_core::metadata::api::UpdateDocumentMutation::UpsertContextualEntity {
        jsonld: format!(r##"{{"@id":"#{name}","@type":"Person","name":"{name}"}}"##),
    }
}

fn replica(record: &MetadataRegistryRecord) -> ReplicaRecord {
    let mut replica = ReplicaRecord::new(
        record.document_id,
        record.group_id,
        record.document_path.clone(),
        ReplicaOrigin::Realm,
    );
    replica.record = Some(Box::new(record.clone()));
    replica
}

// A copy the owner read is edited offline by the owner alone; a selected one as before.
#[tokio::test]
async fn admits_read_copy() {
    let (_dir, _context, record) = device().await;
    let mut read = replica(&record);
    read.selected = false;
    read.displayed_jsonld = r#"{"@graph":[]}"#.to_string();
    assert!(accepts_edits(&read, true));
    assert!(!accepts_edits(&read, false));
    read.displayed_jsonld.clear();
    assert!(
        !accepts_edits(&read, true),
        "an empty copy has nothing to edit"
    );
    assert!(accepts_edits(&replica(&record), false));
}

// A visibility change only a holder can apply is never queued as a local edit: offline it
// fails, while a plain edit of the same read copy still queues.
#[tokio::test]
async fn forwards_visibility_change() {
    use crate::metadata::forward::routed::update::{DocumentUpdate, RouteUpdateOperation};
    use aruna_core::document::DocumentTarget;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};

    let (_dir, context, record) = device().await;
    let owner = UserId::local(Ulid::generate(), record.realm_id);
    let actor = Actor {
        node_id: node(1),
        user_id: owner,
        realm_id: record.realm_id,
    };
    let mut config = RealmConfigDocument::new(record.realm_id, Vec::new(), 1);
    config.ensure_node(node(1), RealmNodeKind::User { owner });
    let target = DocumentTarget::RealmConfig {
        realm_id: record.realm_id,
    };
    context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: target.storage_keyspace(),
            key: target.storage_key(),
            value: config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    let mut read = replica(&record);
    read.selected = false;
    read.displayed_jsonld = r#"{"@graph":[]}"#.to_string();
    assert!(
        drive(crate::device::replica_store::store_replica(&read), &context)
            .await
            .is_ok()
    );
    let update = |public: Option<bool>| {
        aruna_runner::driver::drive(
            RouteUpdateOperation::new(
                (
                    actor.clone(),
                    context.net_handle.as_ref().map(|net| net.node_id()),
                ),
                (None, record.document_id),
                DocumentUpdate {
                    public,
                    mutation: contact("ada"),
                    expected_revision: None,
                    commit_message: None,
                },
                None,
            ),
            &context,
        )
    };

    assert!(update(Some(false)).await.is_err());
    assert!(
        drive(crate::device::sync_status::read_publish_entries(), &context)
            .await
            .unwrap_or_default()
            .is_empty()
    );
    update(None).await.expect("a plain edit queues locally");
    assert_eq!(
        drive(crate::device::sync_status::read_publish_entries(), &context)
            .await
            .unwrap_or_default()
            .len(),
        1
    );
}

#[tokio::test]
async fn edits_share_actor() {
    // Reusing the device's actor keeps clocks small; its dots must stay ordered.
    let (_dir, context, record) = device().await;
    let owner = UserId::local(Ulid::generate(), record.realm_id);
    for name in ["ada", "grace"] {
        let edit = apply_local_edit(owner, node(1), &replica(&record), contact(name), 0);
        drive(edit, &context).await.expect("edit applies");
    }
    let batches: Vec<MetadataBatch> =
        drive(crate::device::sync_status::read_publish_entries(), &context)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter_map(|entry| match entry.kind {
                PublishKind::Edit { batch, .. } => Some(*batch),
                PublishKind::Create => None,
            })
            .collect();
    let [first, second] = batches.as_slice() else {
        panic!("expected two queued edits, got {batches:?}");
    };
    assert_eq!((first.actor, first.counter), (second.actor, 1));
    assert_eq!(second.counter, 2);
    assert!(second.base_clock.contains(&craqle::Dot {
        actor: craqle::ActorId::from_bytes(first.actor),
        counter: 1,
    }));
    let stored = drive(read_actor(record.document_id), &context)
        .await
        .expect("actor readable")
        .expect("actor stored");
    assert_eq!((stored.actor, stored.counter), (first.actor, 2));
}

// The edit counts onto the stored replica, not onto the copy read before its hold.
#[tokio::test]
async fn counts_current_replica() {
    let (_dir, context, record) = device().await;
    let owner = UserId::local(Ulid::generate(), record.realm_id);
    let stored = replica(&record);
    let store = crate::device::replica_store::store_replica(&stored);
    drive(store, &context).await.unwrap();
    let stale = ReplicaRecord {
        pending_edits: 1,
        ..stored
    };
    let edit = apply_local_edit(owner, node(1), &stale, contact("ada"), 0);
    drive(edit, &context).await.expect("edit applies");
    let read = crate::device::replica_store::read_replica(record.document_id);
    let current = drive(read, &context).await.unwrap().unwrap();
    assert_eq!(current.pending_edits, 1);
}

// A refresh that read the replica before an edit was queued keeps the count of that edit.
#[tokio::test]
async fn refresh_keeps_count() {
    use crate::device::replica_store::{read_replica, store_replica};
    let (_dir, context, record) = device().await;
    let owner = UserId::local(Ulid::generate(), record.realm_id);
    let read = replica(&record);
    drive(store_replica(&read), &context).await.unwrap();
    let edit = apply_local_edit(owner, node(1), &read, contact("ada"), 0);
    drive(edit, &context).await.expect("edit applies");
    let graph = aruna_core::metadata::protocol::GraphState {
        snapshot: craqle::GraphReplicaSnapshot {
            graph: craqle::GraphId::new(&record.graph_iri),
            clock: VectorClock::default(),
            quads: Vec::new(),
        },
        record: record.clone(),
        displayed_jsonld: "{}".to_string(),
        dataset_digest: None,
        findings: 0,
    };
    let install = super::super::install_graph::InstallGraphOperation::new(read, graph, 9);
    assert_eq!(drive(install, &context).await, Ok(true));
    let stored = drive(read_replica(record.document_id), &context).await;
    let stored = stored.unwrap().expect("the replica is kept");
    assert_eq!((stored.last_synced_ms, stored.pending_edits), (Some(9), 1));
}

// A row that was deselected while the edit was made comes back, but only for its owner.
#[tokio::test]
async fn returned_row_private() {
    use crate::device::replica_store::read_replica;
    let (_dir, context, record) = device().await;
    let owner = UserId::local(Ulid::generate(), record.realm_id);
    let mut read = replica(&record);
    read.record.as_mut().unwrap().public = true;
    let edit = apply_local_edit(owner, node(1), &read, contact("ada"), 0);
    drive(edit, &context).await.expect("edit applies");
    let stored = drive(read_replica(record.document_id), &context).await;
    let stored = stored.unwrap().expect("the row is back");
    assert_eq!(stored.pending_edits, 1);
    assert!(!stored.record.unwrap().public);
}

#[tokio::test]
async fn queue_preserves_graph() {
    // Planning must not expose an edit that cannot enter the durable queue.
    let (_dir, context, record) = device().await;
    let owner = UserId::local(Ulid::generate(), record.realm_id);
    for _ in 0..MAX_PUBLISH_ENTRIES {
        let entry = PublishEntry::new(
            Ulid::generate(),
            owner,
            record.group_id,
            "queued".to_string(),
            false,
            "{}".to_string(),
            aruna_core::time::unix_timestamp_millis(),
        );
        let (key_space, key, value) = publish_entry(&entry).unwrap();
        assert!(matches!(
            context
                .storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space,
                    key,
                    value,
                    txn_id: None,
                })
                .await,
            Event::Storage(StorageEvent::WriteResult { .. })
        ));
    }
    let mut replica = ReplicaRecord::new(
        record.document_id,
        record.group_id,
        record.document_path.clone(),
        ReplicaOrigin::Realm,
    );
    replica.record = Some(Box::new(record.clone()));
    let before = drive(render(&record.graph_iri), &context).await.unwrap();

    assert_eq!(
        drive(
            apply_local_edit(owner, node(1), &replica, contact("ada"), 0,),
            &context,
        )
        .await,
        Err(DeviceEditError::QueueFull {
            limit: MAX_PUBLISH_ENTRIES
        })
    );
    // The refused edit must not consume a dot either.
    assert_eq!(
        drive(read_actor(record.document_id), &context).await,
        Ok(None)
    );
    assert_eq!(
        drive(render(&record.graph_iri), &context).await.unwrap(),
        before
    );
}

#[test]
fn replays_unpublished_edits() {
    // Only an edit still on its way to the realm is local state nothing
    // else restores; a create carries no batch to replay at all.
    assert!(replays_edit(&edit(PublishState::Pending {
        due_at_ms: 0,
        attempts: 0,
        last_error: None,
    })));
    assert!(replays_edit(&edit(PublishState::Publishing {
        document_id: record().document_id,
        due_at_ms: 0,
        attempts: 1,
    })));
    assert!(!replays_edit(&edit(PublishState::Published {
        document_id: record().document_id,
    })));
    assert!(!replays_edit(&edit(PublishState::Failed {
        reason: "denied".to_string(),
        retryable: false,
        document_id: Some(record().document_id),
    })));

    let create = PublishEntry::new(
        Ulid::generate(),
        UserId::local(Ulid::generate(), RealmId::from_bytes([3u8; 32])),
        Ulid::from_bytes([1u8; 16]),
        "notes".to_string(),
        false,
        "{}".to_string(),
        aruna_core::time::unix_timestamp_millis(),
    );
    assert!(matches!(create.kind, PublishKind::Create));
    assert!(!replays_edit(&create));
}

fn editing(with_record: bool) -> ApplyEditOperation {
    let mut read = ReplicaRecord::new(
        record().document_id,
        record().group_id,
        record().document_path,
        ReplicaOrigin::Realm,
    );
    if with_record {
        read.record = Some(Box::new(record()));
    }
    let owner = UserId::local(Ulid::from_bytes([1; 16]), RealmId::from_bytes([3; 32]));
    apply_local_edit(owner, node(1), &read, contact("ada"), 0)
}

fn metadata(event: MetadataEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Metadata(event)))
}

// Only a replica with a record can take an edit, and it holds the document while it does.
#[test]
fn edit_needs_record() {
    use aruna_core::operation::{HoldScope, Operation};
    let mut empty = editing(false);
    assert_eq!(empty.hold_scope(), None);
    assert_eq!(empty.first(), Err(DeviceEditError::NoReplica));
    let held = editing(true);
    let scope = HoldScope::DocumentWrite(record().document_id);
    assert_eq!(held.hold_scope(), Some(scope));
}

// A mutation only a holder originates is refused before any read.
#[test]
fn holder_mutation_refused() {
    use aruna_core::operation::Operation;
    let mut edit = editing(true);
    edit.authored = None;
    assert!(matches!(edit.first(), Err(DeviceEditError::Invalid(_))));
    assert!(authored_source(contact("ada")).is_some());
}

// A planning refusal reaches the owner and queues nothing.
#[test]
fn plan_refusal_surfaces() {
    use aruna_core::calls::IoResult as Answer;
    use aruna_core::metadata::MetadataError;
    use aruna_core::operation::Operation;
    let mut edit = editing(true);
    edit.first().unwrap();
    edit.next(Answer::Values(vec![None])).unwrap();
    assert_eq!(edit.step, EditStep::Plan);
    let refused = MetadataEvent::Error {
        graph_iri: None,
        error: MetadataError::InvalidInput("bad".to_string()),
    };
    let answer = edit.next(metadata(refused));
    assert_eq!(answer, Err(DeviceEditError::Invalid("bad".to_string())));
}

// A refresh can bring a private text after the edit read the replica, and it stays private.
#[test]
fn newer_record_kept() {
    use crate::device::replica_store::store_replica;
    use aruna_core::calls::{ChildOutcome, IoCall, IoError, Next};
    use aruna_core::operation::Operation;
    let begun = || {
        let mut edit = editing(true);
        edit.record.as_mut().unwrap().public = true;
        edit.step = EditStep::Current;
        edit.batch = Some(MetadataBatch {
            graph_iri: record().graph_iri,
            actor: [7u8; 32],
            counter: 1,
            base_clock: VectorClock::default(),
            ops: Vec::new(),
            timestamp_millis: 9,
        });
        edit
    };
    // Without the stored row nothing is written, since its readers are not known.
    let mut unread = begun();
    let failed = Err::<Option<ReplicaRecord>, _>(IoError::Conflict);
    let turn = unread.next(IoResult::Child(ChildOutcome::new(failed)));
    assert!(turn.is_ok() && unread.step == EditStep::Arm);
    let mut edit = begun();
    let mut current = edit.replica.clone();
    current.record.as_mut().unwrap().public = false;
    let read = Ok::<_, IoError>(Some(current.clone()));
    edit.next(IoResult::Child(ChildOutcome::new(read))).unwrap();
    let text = Ok::<_, DeviceEditError>("{}".to_string());
    let stored = edit.next(IoResult::Child(ChildOutcome::new(text)));
    current
        .local_clock
        .advance(craqle::ActorId::from_bytes([7; 32]), 1);
    current.displayed_jsonld = "{}".to_string();
    let canonical = craqle::canonicalize_jsonld("{}").ok();
    current.dataset_digest = canonical.map(|canonical| canonical.digest);
    assert_eq!(
        stored,
        Ok(Next::Call(IoCall::child(store_replica(&current))))
    );
}

// A refused edit without an actor row changes nothing.
#[test]
fn reject_needs_actor() {
    use aruna_core::calls::Next;
    use aruna_core::operation::Operation;
    let mut reject = reject_edit(record().document_id, ([1; 32], 1));
    reject.first().unwrap();
    let answer = reject.next(IoResult::Values(vec![None]));
    assert_eq!(answer, Ok(Next::Done(false)));
}

// With no queued edit nothing merges and nothing is flushed.
#[test]
fn replay_empty_queue() {
    use aruna_core::calls::{ChildOutcome, Next};
    use aruna_core::operation::Operation;
    let mut replay = replay_queued_edits();
    replay.first().unwrap();
    let none = Ok::<_, aruna_core::calls::IoError>(Vec::<PublishEntry>::new());
    let answer = replay.next(IoResult::Child(ChildOutcome::new(none)));
    assert_eq!(answer, Ok(Next::Done(0)));
}
