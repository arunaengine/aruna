//! Tests that the documents of one signed event are applied, refused, deferred and published again
//! each on its own, and that nodes agree whatever they received together, late, twice or in part.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use ::irokle::PeerId;
use ::irokle::sync::SyncMessage;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::metadata::MetadataBatchSource;
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::testing::batch_payload;
use aruna_core::types::Value;
use bytes::Bytes;

const STRATEGY: Ulid = Ulid::from_parts(2_151, 1);
const SHARDS: [u32; 3] = [4, 5, 6];

fn placement(shard: u32) -> PlacementRef {
    PlacementRef {
        strategy_id: STRATEGY,
        shard,
    }
}

pub(super) fn packed_topic(shard: u32) -> ::irokle::TopicId {
    aruna_core::document::shard_topic_id(RealmId::from_bytes([42; 32]), &placement(shard))
}

/// The create event of document `number` of `shard`.
pub(super) fn created(shard: u32, number: u64) -> MetadataEventRecord {
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let bucket = BucketId::new(shard as u16).unwrap();
    let document_id = MetaResourceId::from_parts(number, handle, bucket, 1).unwrap();
    let event_id = Ulid::from_parts(number * 1_000, shard.into());
    let group_id = Ulid::from_parts(2_152, 1);
    let mut create = metadata_create_event(group_id, document_id.as_ulid(), 100, event_id, 91);
    create.record.placement = placement(shard);
    create
}

/// Update `revision` of the document that `create` makes.
fn updated(create: &MetadataEventRecord, revision: u64) -> MetadataEventRecord {
    let mut update = create.clone();
    let first = create.event_id;
    update.event_id = Ulid::from_parts(first.timestamp_ms() + revision, first.random());
    update.occurred_at_ms += revision;
    update.record.updated_at_ms += revision;
    update.record.last_event_id = update.event_id;
    update.payload = batch_payload(MetadataBatchSource::ReplaceRoCrate {
        jsonld: format!("{{\"revision\":{revision}}}"),
    });
    update
}

fn upsert_event(
    target: DocumentTarget,
    bytes: Vec<u8>,
    (event_id, placement): (Ulid, PlacementRef),
) -> DocumentEvent {
    let change = DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: event_id.timestamp_ms(),
            event_id,
            actor: node(91),
            updated_at_ms: event_id.timestamp_ms(),
        },
        kind: DocumentChangeKind::Upsert,
        placement,
    };
    DocumentEvent::Upsert {
        event_id,
        target,
        bytes,
        change,
    }
}

/// The event that carries `record` itself.
pub(super) fn logged(record: &MetadataEventRecord) -> DocumentEvent {
    let target = DocumentTarget::MetadataCreateEvent {
        document_id: record.record.document_id,
        event_id: record.event_id,
    };
    let bytes = postcard::to_allocvec(record).expect("the record encodes");
    upsert_event(target, bytes, (record.event_id, record.record.placement))
}

/// The event that carries the registry record of `record`.
pub(super) fn registered(record: &MetadataEventRecord) -> DocumentEvent {
    let target = DocumentTarget::MetadataRegistry {
        group_id: record.record.group_id,
        document_id: record.record.document_id,
    };
    let bytes = postcard::to_allocvec(&record.record).expect("the record encodes");
    let event_id = Ulid::from_parts(
        record.event_id.timestamp_ms(),
        record.event_id.random() + 500,
    );
    upsert_event(target, bytes, (event_id, record.record.placement))
}

fn publishable(event: DocumentEvent) -> DocumentSyncPublish {
    let DocumentEvent::Upsert {
        event_id,
        target,
        bytes,
        change,
    } = event
    else {
        panic!("the tests publish upserts");
    };
    DocumentSyncPublish::Upsert {
        event_id,
        target,
        bytes,
        change,
        allow_genesis: false,
    }
}

fn payload(event: &DocumentEvent) -> Bytes {
    event.to_payload().expect("the event encodes")
}

/// Appends one signed event of `payloads` as a received one: stored, not applied.
pub(super) fn append_pack(
    service: &DocumentSyncService,
    topic_id: ::irokle::TopicId,
    payloads: Vec<Bytes>,
) -> SyncQuarantineIdentity {
    let envelope = DocumentBatch::envelope(payloads).expect("the documents fit an event");
    service
        .publish_raw_event(topic_id, envelope.payload.to_vec())
        .expect("the event appends")
}

/// One event with a good document, one that cannot be read, one of another topic, and the registry
/// record of the good one.
pub(super) fn mixed_payloads(good: &MetadataEventRecord) -> Vec<Bytes> {
    vec![
        payload(&logged(good)),
        Bytes::from_static(&[0xff; 3]),
        payload(&logged(&created(SHARDS[1], 9))),
        payload(&registered(good)),
    ]
}

/// Stores a realm config whose strategy places the documents of these tests.
async fn store_strategy(service: &DocumentSyncService, storage: &StorageHandle) {
    let realm_id = service.realm_id;
    let actor = service.local_node_id().expect("local node");
    let mut config = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    config.ensure_node(actor, RealmNodeKind::Management);
    config.placement_bindings.push(PlacementBinding {
        handle: PlacementHandle::new(METADATA_HANDLE).unwrap(),
        scope: PlacementScope::Realm(realm_id),
        document_class: DocumentClass::Metadata,
        strategy_id: STRATEGY,
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    });
    config.strategies.push(PlacementStrategy {
        strategy_id: STRATEGY,
        name: "packed".to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
    });
    let user_id = UserId::local(Ulid::from_parts(2_150, 1), realm_id);
    let bytes = config.to_bytes(&test_actor(91, user_id, realm_id));
    let target = DocumentTarget::RealmConfig { realm_id };
    let row = target_write_entry(target, bytes.expect("realm config serializes").into());
    batch_write_to(storage, vec![row])
        .await
        .expect("the realm config is stored");
}

/// A node of the test realm that knows `peers`, on a database in memory.
async fn packed_node(seed: u8, peers: &[NodeId]) -> (DocumentSyncService, StorageHandle) {
    let (_dir, storage) = test_storage();
    let service = DocumentSyncService::open_with_policy(
        test_endpoint(seed).await,
        storage.clone(),
        peers,
        sync_options(),
        RealmId::from_bytes([42; 32]),
    )
    .expect("document sync service opens");
    store_strategy(&service, &storage).await;
    (service, storage)
}

async fn row_of(storage: &StorageHandle, event: &DocumentEvent) -> Option<Value> {
    let (space, key) = (
        event.target().storage_keyspace(),
        event.target().storage_key(),
    );
    read_storage_value(storage, space, key).await
}

/// The positions of the refused documents with the sequence of their events.
pub(super) async fn refused(storage: &StorageHandle) -> Vec<(u64, u32)> {
    let rows = quarantine_rows(storage).await;
    assert_eq!(quarantine_usage(storage).await.records, rows.len() as u64);
    let identities = rows
        .iter()
        .map(|row| (row.identity.actor_seq, row.identity.position));
    identities.collect()
}

// Each document of one event ends for itself: the good ones apply, the broken and the misplaced one
// leave evidence at their own positions, and the update without its create keeps the cursor back
// until the create came. No pass does anything twice.
#[tokio::test]
async fn mixed_event_settles() {
    let (service, storage) = packed_node(91, &[]).await;
    let topic_id = packed_topic(SHARDS[0]);
    let topics = SHARDS.map(packed_topic);
    service
        .ensure_sync_topics(&topics, Vec::new())
        .expect("shard topic geneses");
    let (good, late) = (created(SHARDS[0], 1), created(SHARDS[0], 2));
    let update = updated(&late, 1);
    let mut payloads = mixed_payloads(&good);
    payloads.push(payload(&logged(&update)));
    let mixed = append_pack(&service, topic_id, payloads);
    let evidence = [1, 2].map(|position| (mixed.actor_seq, position));
    for _ in 0..2 {
        service
            .reconcile_document_topics([topic_id])
            .await
            .expect("the pass runs");
        assert!(row_of(&storage, &logged(&good)).await.is_some());
        assert!(row_of(&storage, &registered(&good)).await.is_some());
        assert!(row_of(&storage, &logged(&update)).await.is_none());
        assert_eq!(refused(&storage).await, evidence);
        assert!(!cursor_advanced(&service, &storage, topic_id).await);
    }

    append_pack(&service, topic_id, vec![payload(&logged(&late))]);
    for _ in 0..2 {
        let pass = service.reconcile_document_topics([topic_id]).await;
        pass.expect("the pass runs");
    }
    assert!(row_of(&storage, &logged(&late)).await.is_some());
    assert!(row_of(&storage, &logged(&update)).await.is_some());
    assert!(cursor_advanced(&service, &storage, topic_id).await);
    assert_eq!(refused(&storage).await, evidence);
    let pass = service.reconcile_document_topics([topic_id]).await;
    assert!(pass.expect("the pass runs").targets.is_empty());
    service.shutdown().await;
}

// An event of another form, with nothing in it, with bytes behind it or with too many documents is
// refused as a whole, and the topic goes on behind it.
#[tokio::test]
async fn unreadable_event_refused() {
    let (service, storage) = packed_node(91, &[]).await;
    let topic_id = packed_topic(SHARDS[0]);
    service
        .ensure_sync_topics(&[topic_id], Vec::new())
        .expect("shard topic genesis");
    let good = created(SHARDS[0], 1);
    let alone = payload(&logged(&good));
    let packed = DocumentBatch::envelope(vec![alone.clone()]).expect("one document fits");
    let crowded = vec![Bytes::from_static(&[0]); DocumentBatch::LIMIT + 1];
    let crowded = ::irokle::PayloadBatch::pack(crowded, usize::MAX).expect("the payloads pack");
    let unreadable = [
        Vec::new(),
        alone.to_vec(),
        [&packed.payload[..], &[0]].concat(),
        postcard::to_allocvec(&crowded[0]).expect("the payloads encode"),
    ];
    let appended = unreadable.map(|bytes| {
        let appended = service.publish_raw_event(topic_id, bytes);
        (appended.expect("the event appends").actor_seq, 0)
    });
    append_pack(&service, topic_id, vec![alone]);
    let pass = service.reconcile_document_topics([topic_id]).await;
    pass.expect("the pass runs");
    assert_eq!(refused(&storage).await, appended);
    assert!(row_of(&storage, &logged(&good)).await.is_some());
    assert!(cursor_advanced(&service, &storage, topic_id).await);
    service.shutdown().await;
}

/// The ids of the document events a topic holds, in their order.
fn held_events(service: &DocumentSyncService, topic_id: ::irokle::TopicId) -> Vec<Ulid> {
    let ops = ::irokle::oplog::topological(service.node().storage(), &topic_id);
    let batches = ops.expect("ops read").into_iter().filter_map(|op| {
        let TopicPayload::Event(envelope) = op.signed.body.payload else {
            return None;
        };
        DocumentBatch::read(&envelope).ok()
    });
    let events = batches.flat_map(|batch| batch.events().collect::<Vec<_>>());
    events.map(|(_, event)| event.event_id()).collect()
}

/// Brings `to` what it lacks of `topics` from `from`, in one stream. `lose` names the ops that a
/// broken connection took.
fn exchange(
    from: &DocumentSyncService,
    to: &DocumentSyncService,
    topics: &[::irokle::TopicId],
    mut lose: impl FnMut() -> bool,
) {
    let source: PeerId = from.node().peer_id();
    let mut messages = Vec::new();
    for topic_id in topics {
        let summary = to
            .node()
            .sync_summary(*topic_id)
            .expect("the summary reads");
        let data = from.node().plan_sync_data(to.node().peer_id(), &summary);
        let mut data = data.expect("the data reads");
        data.ops.retain(|_| !lose());
        if data.ops.is_empty() {
            continue;
        }
        messages.push(SyncMessage::Open(from.node().sync_open(*topic_id)));
        messages.push(SyncMessage::Data(data));
    }
    let source = iroh::EndpointId::from_bytes(source.as_bytes()).expect("a node key");
    (to.net.handle_messages(source, messages)).expect("the stream is handled");
}

// Two nodes start one topic on their own and fill it with packs and single events. The side whose
// genesis loses gets each of its documents back once, publishes them on the other chain, also when
// it stops before the journal is released, and both sides end with every document once.
#[tokio::test]
async fn evicted_packs_return() {
    let topic_id = packed_topic(SHARDS[0]);
    let nodes = [91, 92].map(node);
    let first = packed_node(91, &nodes[1..]).await.0;
    let second = packed_node(92, &nodes[..1]).await.0;
    let mut written = BTreeMap::new();
    for (index, service) in [(0, &first), (1, &second)] {
        service
            .ensure_sync_topics(&[topic_id], nodes.to_vec())
            .expect("shard topic genesis");
        let documents = (1..=6).map(|number| created(SHARDS[0], 10 * index + number));
        let events: Vec<_> = documents.map(|record| logged(&record)).collect();
        let peer = service.node().peer_id();
        let ids: Vec<_> = events.iter().map(DocumentEvent::event_id).collect();
        written.insert(peer, ids);
        for part in [&events[..4], &events[4..5], &events[5..]] {
            let documents = part.iter().cloned().map(publishable).collect();
            let event = service.publish_documents(documents, Vec::new()).await;
            let published = matches!(event, DocumentNetEvent::DocumentsPublished { .. });
            assert!(published, "{event:?}");
        }
    }
    let genesis = |service: &DocumentSyncService| {
        let state = service.node().storage().topic_state(&topic_id);
        state.expect("state reads").expect("topic exists").genesis
    };
    let (winner, loser) = match genesis(&first) < genesis(&second) {
        true => (&first, &second),
        false => (&second, &first),
    };
    exchange(winner, loser, &[topic_id], || false);
    let mut own = written[&loser.node().peer_id()].clone();
    assert_eq!(
        held_events(loser, topic_id),
        written[&winner.node().peer_id()]
    );
    own.sort_unstable();
    // Each start reads the journal again until it is released, and gets the same documents.
    let journal = [
        loser.pending_evictions().await.expect("the journal reads"),
        loser.pending_evictions().await.expect("the journal reads"),
    ];
    assert_eq!(journal[0], journal[1]);
    let documents = journal[0].iter().flat_map(|eviction| &eviction.documents);
    let events = documents.map(|document| {
        let DocumentOutboxEvent::Upsert { bytes, change } = document.event.clone() else {
            panic!("only upserts were published");
        };
        DocumentSyncPublish::Upsert {
            event_id: document.event_id,
            target: document.target.clone(),
            bytes,
            change,
            allow_genesis: document.allow_genesis,
        }
    });
    let events: Vec<_> = events.collect();
    let mut returned: Vec<_> = events.iter().map(DocumentSyncPublish::event_id).collect();
    returned.sort_unstable();
    assert_eq!(returned, own);
    for eviction in &journal[0] {
        let released = loser.clear_eviction(eviction.key).await;
        released.expect("the journal entry goes");
    }
    // The first drain stopped before it knew, so the next one publishes the rows again.
    for _ in 0..2 {
        let event = loser.publish_documents(events.clone(), Vec::new()).await;
        let published = matches!(event, DocumentNetEvent::DocumentsPublished { .. });
        assert!(published, "{event:?}");
    }
    exchange(loser, winner, &[topic_id], || false);
    let mut all: Vec<_> = written.into_values().flatten().collect();
    all.sort_unstable();
    for service in [winner, loser] {
        let mut held = held_events(service, topic_id);
        held.sort_unstable();
        assert_eq!(held, all);
    }
    first.shutdown().await;
    second.shutdown().await;
}
