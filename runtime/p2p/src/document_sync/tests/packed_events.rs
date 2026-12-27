//! Tests that the documents of one signed event are applied, refused, deferred and published again
//! each on its own, and that nodes agree whatever they received together, late, twice or in part.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::shard_manifest::own_position;
use ::irokle::PeerId;
use ::irokle::sync::SyncMessage;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::handle::StoragePort;
use aruna_core::metadata::{MetadataBatchSource, MetadataEventPayload};
use aruna_core::storage_entries::logged_event_key;
use aruna_core::structs::placement::transition::DrainLimit;
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::testing::batch_payload;
use aruna_core::types::Value;
use bytes::Bytes;
use commonstorage::KeyspaceOptions;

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

/// The event that carries the persistent id of the document of `record`, sent by the writer of
/// its shard.
pub(super) fn minted(record: &MetadataEventRecord) -> DocumentEvent {
    let placement = record.record.placement;
    let writer = node(91 + (placement.shard - SHARDS[0]) as u8);
    let event_id = Ulid::from_parts(
        record.event_id.timestamp_ms(),
        record.event_id.random() + 500,
    );
    let mapping = pid_mapping(record.record.document_id, writer, event_id);
    let bytes = mapping.to_bytes().expect("the mapping encodes");
    DocumentEvent::Upsert {
        event_id,
        target: persistent_id_target(mapping.target),
        bytes,
        change: persistent_id_change(&mapping, placement),
    }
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

/// One event with a good document, one that cannot be read, one of another topic, and the
/// persistent id of the good one.
pub(super) fn mixed_payloads(good: &MetadataEventRecord) -> Vec<Bytes> {
    vec![
        payload(&logged(good)),
        Bytes::from_static(&[0xff; 3]),
        payload(&logged(&created(SHARDS[1], 9))),
        payload(&minted(good)),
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
    packed_on(test_storage().1, seed, peers).await
}

async fn packed_on(
    storage: StorageHandle,
    seed: u8,
    peers: &[NodeId],
) -> (DocumentSyncService, StorageHandle) {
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

/// The stored row of `event`; a create is in the one row its document has for it.
pub(super) async fn row_of(storage: &StorageHandle, event: &DocumentEvent) -> Option<Value> {
    let key = match event {
        DocumentEvent::Upsert {
            target: DocumentTarget::MetadataCreateEvent { .. },
            bytes,
            ..
        } => logged_event_key(&postcard::from_bytes(bytes).expect("the record decodes")),
        _ => event.target().storage_key(),
    };
    read_storage_value(storage, event.target().storage_keyspace(), key).await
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
        assert!(row_of(&storage, &minted(&good)).await.is_some());
        assert!(row_of(&storage, &logged(&update)).await.is_none());
        assert_eq!(refused(&storage).await, evidence);
        assert!(!cursor_advanced(&service, topic_id).await);
    }

    append_pack(&service, topic_id, vec![payload(&logged(&late))]);
    for _ in 0..2 {
        let pass = service.reconcile_document_topics([topic_id]).await;
        pass.expect("the pass runs");
    }
    assert!(row_of(&storage, &logged(&late)).await.is_some());
    assert!(row_of(&storage, &logged(&update)).await.is_some());
    assert!(cursor_advanced(&service, topic_id).await);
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
    assert!(cursor_advanced(&service, topic_id).await);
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
pub(super) fn exchange(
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

/// A small source of test choices that a seed repeats.
struct Choices(u64);

impl Choices {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % limit as u64) as usize
    }
}

/// Every row that applying events may write, with the open work and the evidence. When a document
/// was refused is the only thing in which nodes may differ.
async fn applied_rows(
    service: &DocumentSyncService,
    storage: &StorageHandle,
) -> BTreeMap<(String, Vec<u8>), Vec<u8>> {
    let mut rows = BTreeMap::new();
    for space in [
        EVENT_LOG_KEYSPACE,
        ID_MAPPING_KEYSPACE,
        DOCUMENT_CONFLICT_KEYSPACE,
    ] {
        let scan = StorageEffect::Iter {
            key_space: space,
            prefix: None,
            start: None,
            limit: 10_000,
            txn_id: None,
        };
        match storage.send_storage_effect(scan).await {
            Event::Storage(StorageEvent::IterResult { values, .. }) => rows.extend(
                (values.into_iter())
                    .map(|(key, value)| ((space.to_string(), key.to_vec()), value.to_vec())),
            ),
            other => panic!("the rows read: {other:?}"),
        }
    }
    for mut row in quarantine_rows(storage).await {
        row.quarantined_at_ms = 0;
        let value = postcard::to_allocvec(&row).expect("the evidence encodes");
        rows.insert(("evidence".to_string(), row.storage_key()), value);
    }
    let deferred = read_storage_value(storage, APPLIED_OPS_KEYSPACE, deferred_topics_key()).await;
    let deferred: BTreeMap<DocumentSyncDependency, BTreeSet<::irokle::TopicId>> = deferred
        .map(|row| postcard::from_bytes(&row).expect("the open work decodes"))
        .unwrap_or_default();
    assert!(deferred.is_empty(), "open work is left: {deferred:?}");
    for topic_id in SHARDS.map(packed_topic) {
        let cursor = read_test_cursor(storage, topic_id)
            .await
            .unwrap_or_default();
        let clock = service.node().storage().actor_clock(&topic_id);
        assert_eq!(
            cursor,
            clock.expect("the clock reads"),
            "the cursor covers all"
        );
        let value = postcard::to_allocvec(&cursor).expect("the cursor encodes");
        rows.insert(("cursor".to_string(), topic_id.as_bytes().to_vec()), value);
    }
    rows
}

/// The next events of one writer: a new document with its persistent id, an update of one, or an
/// update whose create is `withheld` until later. Some carry something that no node can apply.
fn next_payloads(
    choices: &mut Choices,
    shard: u32,
    (written, withheld): (&mut Vec<MetadataEventRecord>, &mut Vec<MetadataEventRecord>),
) -> Vec<Bytes> {
    let number = written.len() as u64 + 1;
    let known = written.iter().filter(|record| record.is_create());
    let known: Vec<_> = known.cloned().collect();
    let new = created(shard, number + 100 * u64::from(shard));
    let record = match choices.below(5) {
        0 if !known.is_empty() => updated(&known[choices.below(known.len())], number),
        1 if !withheld.is_empty() => withheld.remove(0),
        2 => {
            withheld.push(new.clone());
            updated(&new, number)
        }
        _ => new,
    };
    let mut payloads = vec![payload(&logged(&record))];
    if record.is_create() {
        payloads.push(payload(&minted(&record)));
    }
    written.push(record);
    match choices.below(8) {
        0 => payloads.push(Bytes::from(vec![0xff, number as u8])),
        1 => payloads.push(payload(&logged(&created(shard + 1, 900 + number)))),
        _ => {}
    }
    payloads
}

// Three nodes write documents, some alone and some many in one event, lose parts of what they send
// each other, get updates before their creates, apply at any time and start over from an empty
// cursor. In the end all hold what was written, exactly as a node that got one event at a time.
#[tokio::test]
async fn random_orders_agree() {
    let seeds = [91, 92, 93].map(node);
    let topics = SHARDS.map(packed_topic);
    for seed in 0..12 {
        let mut choices = Choices(seed);
        let mut nodes = Vec::new();
        for (index, own) in [91, 92, 93].into_iter().enumerate() {
            let peers: Vec<_> = (seeds.iter().enumerate())
                .filter(|(other, _)| *other != index)
                .map(|(_, peer)| *peer)
                .chain([node(94)])
                .collect();
            nodes.push(packed_node(own, &peers).await);
        }
        let serial = packed_node(94, &seeds).await;
        let first = &nodes[0].0;
        first
            .ensure_sync_topics(&topics, Vec::new())
            .expect("shard topic geneses");
        for (other, _) in nodes[1..].iter().chain([&serial]) {
            exchange(first, other, &topics, || false);
        }
        let mut unfit = 0;
        // Each shard has one writer, as a document has one node that takes its writes.
        let mut written = vec![Vec::new(); nodes.len()];
        let mut withheld = vec![Vec::new(); nodes.len()];
        for _ in 0..60 {
            let index = choices.below(nodes.len());
            let (service, storage) = &nodes[index];
            match choices.below(6) {
                0 | 1 => {
                    let mut payloads = Vec::new();
                    for _ in 0..=choices.below(4) {
                        payloads.extend(next_payloads(
                            &mut choices,
                            SHARDS[index],
                            (&mut written[index], &mut withheld[index]),
                        ));
                    }
                    let fits = |payload: &&Bytes| {
                        let event = DocumentEvent::from_payload(payload);
                        event.is_ok_and(|event| event.placement().shard == SHARDS[index])
                    };
                    unfit += payloads.len() - payloads.iter().filter(fits).count();
                    let packed = choices.below(2) == 0;
                    let events = match packed {
                        true => vec![payloads],
                        false => payloads.into_iter().map(|payload| vec![payload]).collect(),
                    };
                    for payloads in events {
                        append_pack(service, topics[index], payloads);
                    }
                }
                2 | 3 => {
                    let other = &nodes[(index + 1 + choices.below(nodes.len() - 1)) % nodes.len()];
                    let loses = choices.below(3);
                    let lose = || loses > 0 && choices.below(3) < loses;
                    exchange(service, &other.0, &topics, lose);
                }
                4 => {
                    let from = choices.below(topics.len());
                    let pass = service.reconcile_document_topics(topics[from..].iter().copied());
                    pass.await.expect("the pass runs");
                }
                _ => reset_test_cursor(service, topics[choices.below(topics.len())]).await,
            }
            let _ = storage;
        }
        for (index, creates) in withheld.into_iter().enumerate() {
            for create in creates {
                append_pack(
                    &nodes[index].0,
                    topics[index],
                    vec![payload(&logged(&create))],
                );
                written[index].push(create);
            }
        }
        for _ in 0..3 {
            for from in &nodes {
                for to in &nodes {
                    exchange(&from.0, &to.0, &topics, || false);
                }
            }
        }
        // The fourth node gets the ops one by one, each applied before the next one comes.
        for topic_id in topics {
            let ops = ::irokle::oplog::topological(first.node().storage(), &topic_id);
            for op in ops.expect("ops read") {
                let data = SyncData {
                    topic_id,
                    ops: vec![op],
                };
                let received = serial
                    .0
                    .node()
                    .receive_sync_data_from(first.node().peer_id(), data);
                received.expect("the op is received");
                let pass = serial.0.reconcile_document_topics([topic_id]).await;
                pass.expect("the pass runs");
            }
        }
        let mut expected = None;
        for (service, storage) in [&serial].into_iter().chain(&nodes) {
            for _ in 0..3 {
                let pass = service.reconcile_document_topics(topics).await;
                pass.expect("the pass runs");
            }
            assert_eq!(refused(storage).await.len(), unfit, "seed {seed}");
            for record in written.iter().flatten() {
                let row = row_of(storage, &logged(record)).await;
                assert!(row.is_some(), "seed {seed} lost {}", record.event_id);
            }
            let rows = applied_rows(service, storage).await;
            assert!(rows.len() > topics.len(), "seed {seed} wrote nothing");
            let expected = expected.get_or_insert_with(|| rows.clone());
            assert_eq!(&rows, expected, "seed {seed}");
        }
        for (service, _) in nodes.into_iter().chain([serial]) {
            service.shutdown().await;
        }
    }
}

fn lifecycle_event(record: &MetadataEventRecord) -> DocumentEvent {
    let lifecycle = MetadataLifecycleRecord::for_event(record.clone(), None);
    let change = aruna_core::storage_entries::lifecycle_revision_change(
        &lifecycle,
        record.node_id,
        record.record.placement,
    );
    DocumentEvent::Upsert {
        event_id: record.event_id,
        target: DocumentTarget::MetadataDocumentLifecycle {
            document_id: record.record.document_id,
        },
        bytes: postcard::to_allocvec(&lifecycle).unwrap(),
        change,
    }
}

// One receiver applies the concurrent changes together, another between deliveries.
#[tokio::test]
async fn revision_survives_batching() {
    use aruna_core::storage_entries::{shard_revision_read, shard_revision_value};

    let topic = packed_topic(SHARDS[0]);
    let nodes = [91, 92, 93, 94].map(node);
    let first = packed_node(91, &nodes[1..]).await.0;
    let second = packed_node(92, &[nodes[0], nodes[2], nodes[3]]).await.0;
    let (together, batch_store) = packed_node(93, &nodes[..2]).await;
    let (apart, serial_store) = packed_node(94, &nodes[..2]).await;
    first.ensure_sync_topics(&[topic], Vec::new()).unwrap();
    let create = created(SHARDS[0], 1);
    let event = lifecycle_event(&create);
    append_pack(&first, topic, vec![payload(&event)]);
    for receiver in [&second, &together, &apart] {
        exchange(&first, receiver, &[topic], || false);
        receiver.reconcile_document_topics([topic]).await.unwrap();
    }
    let actor =
        |service: &DocumentSyncService| ::irokle::actor_id_for(topic, service.node().peer_id());
    let (early, late) = if actor(&first) < actor(&second) {
        (&first, &second)
    } else {
        (&second, &first)
    };
    for (writer, version) in [(early, 2), (late, 1)] {
        let mut update = updated(&create, version);
        update.node_id = writer.local_node_id().unwrap();
        append_pack(writer, topic, vec![payload(&lifecycle_event(&update))]);
        exchange(writer, &apart, &[topic], || false);
        apart.reconcile_document_topics([topic]).await.unwrap();
        exchange(writer, &together, &[topic], || false);
    }
    together.reconcile_document_topics([topic]).await.unwrap();
    let (space, key) = shard_revision_read(event.target(), &create.record.placement);
    let mut revisions = Vec::new();
    for (service, storage) in [(&apart, serial_store), (&together, batch_store)] {
        assert!(cursor_advanced(service, topic).await);
        for version in [1, 2] {
            assert!(
                row_of(&storage, &logged(&updated(&create, version)))
                    .await
                    .is_some()
            );
        }
        let bytes = read_storage_value(&storage, space, key.clone())
            .await
            .unwrap();
        revisions.push(shard_revision_value(space, &bytes).unwrap().generation);
        service.shutdown().await;
    }
    first.shutdown().await;
    second.shutdown().await;
    let newest = updated(&create, 2).record.updated_at_ms;
    assert_eq!(revisions, [newest; 2]);
}

/// [`packed_node`] after a restore, which gave it a new series.
async fn restored_node(seed: u8, peers: &[NodeId]) -> (DocumentSyncService, StorageHandle) {
    let (_, storage) = test_storage();
    // As the doctor writes it, since a store in memory keeps other rows beside its database.
    let (key_space, key) = aruna_core::node::state::author_series_row();
    let database = StoragePort::database(&storage).unwrap();
    let states = database.keyspace(key_space, KeyspaceOptions::default());
    states.unwrap().insert(&*key, 7_u32.to_be_bytes()).unwrap();
    packed_on(storage, seed, peers).await
}

// A node restored from a backup goes on in a new series. Its peer applies the new event, gives back
// the one that the backup lacks, and both nodes end with both.
#[tokio::test]
async fn restored_writer_converges() {
    let topic = packed_topic(SHARDS[0]);
    let nodes = [91, 92].map(node);
    let (peer, peer_rows) = packed_node(92, &nodes[..1]).await;
    peer.ensure_sync_topics(&[topic], Vec::new()).unwrap();
    let (writer, _) = packed_node(91, &nodes[1..]).await;
    let (restored, rows) = restored_node(91, &nodes[1..]).await;
    // The backup holds the topic without the event that the writer publishes after it.
    for service in [&writer, &restored] {
        exchange(&peer, service, &[topic], || false);
    }
    let (before, after) = (created(SHARDS[0], 1), created(SHARDS[0], 2));
    let publish = async |service: &DocumentSyncService, create: &MetadataEventRecord| {
        let documents = vec![publishable(lifecycle_event(create))];
        let event = service.publish_documents(documents, Vec::new()).await;
        assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
    };
    publish(&writer, &before).await;
    exchange(&writer, &peer, &[topic], || false);
    peer.reconcile_document_topics([topic]).await.unwrap();
    writer.shutdown().await;

    publish(&restored, &after).await;
    install_set(&peer, topic, (&nodes, &nodes), &[]).await;
    exchange(&restored, &peer, &[topic], || false);
    exchange(&peer, &restored, &[topic], || false);
    for service in [&peer, &restored] {
        service.reconcile_document_topics([topic]).await.unwrap();
        let clock = peer.node().storage().actor_clock(&topic).unwrap();
        assert!(service.applied_covers(topic, &[clock]).await.unwrap());
        let mut held = held_events(service, topic);
        held.sort_unstable();
        assert_eq!(held, [before.event_id, after.event_id]);
    }
    assert!(row_of(&peer_rows, &logged(&after)).await.is_some());
    assert!(row_of(&rows, &logged(&before)).await.is_some());
    assert_eq!(refused(&peer_rows).await, []);
    assert_eq!(refused(&rows).await, []);
    for service in [peer, restored] {
        service.shutdown().await;
    }
}

// A third holder receives a document but loses that history before its first apply.
#[tokio::test]
async fn relayed_eviction_applies() {
    evicted_document_applies(false).await;
}

// The same, and the holder wrote the document itself, after the backup it was restored from.
#[tokio::test]
async fn restored_eviction_applies() {
    evicted_document_applies(true).await;
}

async fn evicted_document_applies(restored: bool) {
    let topic = packed_topic(SHARDS[0]);
    let nodes = [91, 92, 93].map(node);
    let first = packed_node(91, &nodes[1..]).await.0;
    let second = packed_node(92, &[nodes[0], nodes[2]]).await.0;
    for service in [&first, &second] {
        service.ensure_sync_topics(&[topic], Vec::new()).unwrap();
    }
    let genesis = |service: &DocumentSyncService| service.topic_genesis(topic).unwrap().unwrap();
    let (winner, loser) = if genesis(&first) < genesis(&second) {
        (&first, &second)
    } else {
        (&second, &first)
    };
    let mut create = created(SHARDS[0], 1);
    let (writer, storage) = packed_node(93, &nodes[..2]).await;
    let author = if restored { &writer } else { loser };
    create.node_id = author.local_node_id().unwrap();
    let document = lifecycle_event(&create);
    if restored {
        exchange(loser, &writer, &[topic], || false);
    }
    let event = author
        .publish_documents(vec![publishable(document.clone())], Vec::new())
        .await;
    assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
    let (relay, storage) = if restored {
        exchange(&writer, loser, &[topic], || false);
        writer.shutdown().await;
        restored_node(93, &nodes[..2]).await
    } else {
        (writer, storage)
    };
    exchange(loser, &relay, &[topic], || false);
    assert_eq!(held_events(&relay, topic), vec![document.event_id()]);
    exchange(winner, &relay, &[topic], || false);
    let journal = relay.pending_evictions().await.unwrap();
    assert_eq!(journal.len(), 1);
    assert_eq!(journal[0].documents.len(), 1);
    assert_eq!(journal[0].documents[0].event_id, document.event_id());
    assert!(!journal[0].documents[0].allow_genesis);
    relay.clear_eviction(journal[0].key).await.unwrap();
    let event = relay
        .publish_documents(vec![publishable(document)], Vec::new())
        .await;
    assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
    for _ in 0..2 {
        relay.reconcile_document_topics([topic]).await.unwrap();
    }
    let covered = cursor_advanced(&relay, topic).await;
    let present = row_of(&storage, &logged(&create)).await.is_some();
    for service in [&first, &second, &relay] {
        service.shutdown().await;
    }
    assert_eq!((covered, present), (true, true));
}

// The largest dataset that a node accepts fills nearly a whole sync frame and still arrives.
#[tokio::test]
async fn largest_document_arrives() {
    let topic = packed_topic(SHARDS[0]);
    let nodes = [91, 92].map(node);
    let (writer, _) = packed_node(91, &nodes[1..]).await;
    let (peer, rows) = packed_node(92, &nodes[..1]).await;
    writer.ensure_sync_topics(&[topic], Vec::new()).unwrap();
    let mut create = created(SHARDS[0], 1);
    create.payload = MetadataEventPayload::RoCrate {
        jsonld: "x".repeat(15 << 20),
    };
    let creates = [create, created(SHARDS[0], 2)];
    let documents = [0, 1].map(|index| publishable(lifecycle_event(&creates[index])));
    let event = writer.publish_documents(documents.into(), Vec::new()).await;
    assert!(
        matches!(event, DocumentNetEvent::DocumentsPublished { .. }),
        "{event:?}"
    );
    exchange(&writer, &peer, &[topic], || false);
    assert_eq!(held_events(&peer, topic).len(), 2);
    for _ in 0..2 {
        peer.reconcile_document_topics([topic]).await.unwrap();
    }
    for create in &creates {
        assert!(row_of(&rows, &logged(create)).await.is_some());
    }
    for service in [writer, peer] {
        service.shutdown().await;
    }
}

// Installs the holder set of a topic with what former holders reported.
async fn install_set(
    service: &DocumentSyncService,
    topic: ::irokle::TopicId,
    (members, publishers): (&[NodeId], &[NodeId]),
    limits: &[(NodeId, DrainLimit)],
) {
    let limits = BTreeMap::from([(topic, limits.iter().cloned().collect())]);
    let (none, members, publishers) = (BTreeSet::new(), members.to_vec(), publishers.to_vec());
    let set = service
        .reconcile_shard_membership(&[topic], members, publishers, &none, &limits)
        .await;
    set.expect("the holder set installs");
}

/// When the receiver of a former holder's changes is restarted.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Restart {
    Never,
    /// Before it gets them, with its set installed.
    Before,
    /// After it got them and before it used them.
    Between,
}

/// Node 91 gave the shard to node 92 and reported. Node 93 was away meanwhile, gets what 91 wrote
/// before and after the report from 92, and uses it with the `limits` that `told` makes of the
/// report. Answers which of the three changes count there and which numbers it refused.
async fn former_changes(
    restored: bool,
    restart: Restart,
    told: impl Fn(DrainLimit) -> Option<DrainLimit>,
) -> ([bool; 3], Vec<(u64, u32)>) {
    let topic = packed_topic(SHARDS[0]);
    let nodes = [91, 92, 93].map(node);
    let (relay, _) = packed_node(92, &[nodes[0], nodes[2]]).await;
    let others = vec![nodes[0], nodes[2]];
    relay.ensure_sync_topics(&[topic], others).unwrap();
    let (mut away, rows) = packed_node(93, &nodes[..2]).await;
    exchange(&relay, &away, &[topic], || false);

    let creates = [1, 2, 3].map(|number| created(SHARDS[0], number));
    let publish = async |former: &DocumentSyncService, create: &MetadataEventRecord| {
        let documents = vec![publishable(lifecycle_event(create))];
        let event = former.publish_documents(documents, Vec::new()).await;
        assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
        exchange(former, &relay, &[topic], || false);
    };
    let (mut former, _) = packed_node(91, &nodes[1..]).await;
    exchange(&relay, &former, &[topic], || false);
    publish(&former, &creates[0]).await;
    if restored {
        // Its peer gives back what the backup lacks, and it goes on in a series of its own.
        former.shutdown().await;
        former = restored_node(91, &nodes[1..]).await.0;
        exchange(&relay, &former, &[topic], || false);
    }
    publish(&former, &creates[1]).await;
    let limit = own_position(&former.node(), topic).unwrap().unwrap();
    assert_eq!(limit.last.iter().count(), 1 + usize::from(restored));
    publish(&former, &creates[2]).await;

    let limits: Vec<_> = (told(limit).into_iter())
        .map(|limit| (nodes[0], limit))
        .collect();
    let holders = &nodes[1..];
    if restart != Restart::Between {
        install_set(&away, topic, (holders, holders), &limits).await;
    }
    for moment in [Restart::Before, Restart::Between] {
        if restart == moment {
            away.shutdown().await;
            away = packed_on(rows.clone(), 93, &nodes[..2]).await.0;
            install_set(&away, topic, (holders, holders), &limits).await;
        }
        if moment == Restart::Before {
            exchange(&relay, &away, &[topic], || false);
        }
    }
    away.reconcile_document_topics([topic]).await.unwrap();
    let mut counted = [false; 3];
    for (counts, create) in counted.iter_mut().zip(&creates) {
        *counts = row_of(&rows, &logged(create)).await.is_some();
    }
    for service in [former, relay, away] {
        service.shutdown().await;
    }
    (counted, refused(&rows).await)
}

// A server that was away while the shard moved takes exactly what the former holder reported,
// however late it comes, and refuses the next change. It makes no difference when it restarts.
#[tokio::test]
async fn reported_limit_decides() {
    for restart in [Restart::Never, Restart::Before, Restart::Between] {
        for restored in [false, true] {
            let number = if restored { 2 } else { 3 };
            assert_eq!(
                former_changes(restored, restart, Some).await,
                ([true, true, false], vec![(number, 0)]),
                "{restart:?}, restored {restored}"
            );
        }
    }
}

// A former holder that is being emptied stays in the set for a while. Its report counts all the same.
#[test]
fn limit_beats_set() {
    let genesis = ::irokle::OpId::from_bytes([3; 32]);
    let (topic, peer) = (packed_topic(SHARDS[0]), node_to_peer(&node(91)));
    let actor = ::irokle::actor_id_for(topic, peer);
    let mut last = ::irokle::ActorClock::new();
    last.observe(actor, 5);
    let policy = ShardPublisherPolicy {
        current: BTreeSet::from([peer]),
        limits: BTreeMap::from([(peer, DrainLimit { genesis, last })]),
    };
    let counts = [5, 6].map(|actor_seq| {
        let event = SyncQuarantineIdentity {
            topic,
            actor,
            actor_seq,
            position: 0,
        };
        policy.allows(&event, genesis)
    });
    assert_eq!(counts, [Some(true), Some(false)]);
}

// A server that gets a shard before it knows the holders uses its documents only afterwards, since
// some may lie behind the report of a former one.
#[tokio::test]
async fn unknown_set_waits() {
    let topic = packed_topic(SHARDS[0]);
    let nodes = [91, 92].map(node);
    let (holder, _) = packed_node(91, &nodes[1..]).await;
    holder
        .ensure_sync_topics(&[topic], nodes[1..].to_vec())
        .unwrap();
    let (fresh, rows) = packed_node(92, &nodes[..1]).await;
    let create = created(SHARDS[0], 1);
    let documents = vec![publishable(lifecycle_event(&create))];
    holder.publish_documents(documents, Vec::new()).await;
    exchange(&holder, &fresh, &[topic], || false);
    for known in [false, true] {
        if known {
            install_set(&fresh, topic, (&nodes, &nodes), &[]).await;
        }
        fresh.reconcile_known_topics(vec![topic]).await.unwrap();
        assert_eq!(row_of(&rows, &logged(&create)).await.is_some(), known);
    }
    // The set goes with the shard, so its limits are not used when the shard comes back.
    fresh.close_topic(topic).unwrap();
    assert!(!fresh.shard_publishers.read().contains_key(&topic));
    for service in [holder, fresh] {
        service.shutdown().await;
    }
}

// Earlier releases reported no number. Nobody knows where such a history ends, so all of it counts.
#[tokio::test]
async fn unnumbered_report_counts() {
    let outcome = former_changes(false, Restart::Between, |_| None).await;
    assert_eq!(outcome, ([true; 3], Vec::new()));
}

// The numbers of a report say nothing about the topic once it began anew with another first event.
#[tokio::test]
async fn foreign_lineage_refused() {
    let elsewhere = |limit| {
        let genesis = ::irokle::OpId::from_bytes([9; 32]);
        Some(DrainLimit { genesis, ..limit })
    };
    let outcome = former_changes(false, Restart::Never, elsewhere).await;
    assert_eq!(outcome, ([false; 3], vec![(1, 0), (2, 0), (3, 0)]));
}

// A target of a moving shard learns first that it became a holder, and publishes. A node that still
// has it as a mere member must not refuse its document for good, also not after a restore.
#[tokio::test]
async fn early_holder_waits() {
    for restored in [false, true] {
        let topic = packed_topic(SHARDS[0]);
        let nodes = [91, 92].map(node);
        let early = match restored {
            true => restored_node(91, &nodes[1..]).await.0,
            false => packed_node(91, &nodes[1..]).await.0,
        };
        assert_eq!(early.node().author_series(), 7 * u32::from(restored));
        let (service, storage) = packed_node(92, &nodes[..1]).await;
        let peers = vec![nodes[0]];
        service.ensure_sync_topics(&[topic], peers).unwrap();
        exchange(&service, &early, &[topic], || false);
        let create = created(SHARDS[0], 1);
        let document = publishable(lifecycle_event(&create));
        let event = early.publish_documents(vec![document], Vec::new()).await;
        assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
        // The same set installed again must not let the document in as history either.
        for _ in 0..2 {
            install_set(&service, topic, (&nodes, &nodes[1..]), &[]).await;
            exchange(&early, &service, &[topic], || false);
            service.reconcile_document_topics([topic]).await.unwrap();
            assert!(refused(&storage).await.is_empty(), "refused for good");
            let present = row_of(&storage, &logged(&create)).await.is_some();
            assert!(!present, "let in too early");
        }

        install_set(&service, topic, (&nodes, &nodes), &[]).await;
        service.reconcile_document_topics([topic]).await.unwrap();
        let present = row_of(&storage, &logged(&create)).await.is_some();
        early.shutdown().await;
        service.shutdown().await;
        assert!(present, "the document of the new holder is missing");
    }
}

// Only the documents of a mere member wait. A peer that it adds counts at once, since what the
// holders publish afterwards builds on it.
#[tokio::test]
async fn member_change_passes() {
    let topic = packed_topic(SHARDS[0]);
    let nodes = [91, 92].map(node);
    let early = packed_node(91, &nodes[1..]).await.0;
    let service = packed_node(92, &nodes[..1]).await.0;
    let peers = vec![nodes[0]];
    service.ensure_sync_topics(&[topic], peers).unwrap();
    exchange(&service, &early, &[topic], || false);
    install_set(&service, topic, (&nodes, &nodes[1..]), &[]).await;
    early.allow_topic_peers(&[topic], vec![node(93)]).unwrap();
    exchange(&early, &service, &[topic], || false);
    let clock = service.node().storage().actor_clock(&topic).unwrap();
    let actor = ::irokle::actor_id_for(topic, early.node().peer_id());
    assert_eq!(clock.get(&actor), 1);

    service.reconcile_document_topics([topic]).await.unwrap();
    let caught_up = cursor_advanced(&service, topic).await;
    early.shutdown().await;
    service.shutdown().await;
    assert!(caught_up, "a change of members holds the cursor back");
}

// An update waits for its create, which is in a later page or never comes. The documents behind it
// arrive all the same, the create as well, and the cursor moves on only once nothing waits.
#[tokio::test]
async fn waiting_page_progresses() {
    let topic = packed_topic(SHARDS[0]);
    for comes in [true, false] {
        let sender = packed_node(91, &[node(92)]).await.0;
        let (service, storage) = packed_node(92, &[node(91)]).await;
        sender.ensure_sync_topics(&[topic], Vec::new()).unwrap();
        let create = created(SHARDS[0], 1);
        let update = updated(&create, 1);
        let first = vec![publishable(lifecycle_event(&update))];
        let others = (2..=1_024).chain([if comes { 1 } else { 1_025 }]);
        let last = others.map(|number| publishable(lifecycle_event(&created(SHARDS[0], number))));
        for documents in [first, last.collect()] {
            let event = sender.publish_documents(documents, Vec::new()).await;
            assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
        }
        exchange(&sender, &service, &[topic], || false);
        sender.shutdown().await;
        // A pass names the topic only while it reads something new. The next trigger starts again.
        for _trigger in 0..2 {
            let mut left = vec![topic];
            for _pass in 0..4 {
                let pass = service.reconcile_document_topics(left).await.unwrap();
                assert!(pass.failed.is_none());
                left = pass.left;
            }
            assert!(left.is_empty(), "the passes end");
            assert_eq!(cursor_advanced(&service, topic).await, comes);
        }
        for number in 2..=1_024 {
            let row = row_of(&storage, &logged(&created(SHARDS[0], number))).await;
            assert!(row.is_some(), "document {number}");
        }
        assert_eq!(row_of(&storage, &logged(&create)).await.is_some(), comes);
        assert_eq!(row_of(&storage, &logged(&update)).await.is_some(), comes);
        service.shutdown().await;
    }
}

// The create of an update on the second page comes with the third one, and the first page waits for
// good. The maintenance starts the scan again, which then finds the update. What the node publishes
// itself between two passes changes nothing.
#[tokio::test]
async fn retries_middle_page() {
    for receiver_restored in [false, true] {
        let topic = packed_topic(SHARDS[0]);
        let sender = packed_node(91, &[node(92)]).await.0;
        let (service, storage) = match receiver_restored {
            true => restored_node(92, &[node(91)]).await,
            false => packed_node(92, &[node(91)]).await,
        };
        sender.ensure_sync_topics(&[topic], Vec::new()).unwrap();
        let create = created(SHARDS[0], 1);
        let update = updated(&create, 1);
        let waiting = updated(&created(SHARDS[0], 2), 1);
        for (page, first) in (1..).zip([&waiting, &update, &create]) {
            let others = (1..=512).map(|number| created(SHARDS[0], page * 1_000 + number));
            let records = std::iter::once(first.clone()).chain(others);
            let payloads = records.map(|record| payload(&lifecycle_event(&record)));
            append_pack(&sender, topic, payloads.collect());
        }
        // What the receiver wrote before its restore comes back behind the page that waits.
        let mut before = created(SHARDS[0], 3);
        before.node_id = service.local_node_id().unwrap();
        if receiver_restored {
            let writer = packed_node(92, &[node(91)]).await.0;
            exchange(&sender, &writer, &[topic], || false);
            let documents = vec![publishable(lifecycle_event(&before))];
            let event = writer.publish_documents(documents, Vec::new()).await;
            assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
            exchange(&writer, &sender, &[topic], || false);
            writer.shutdown().await;
        }
        exchange(&sender, &service, &[topic], || false);
        sender.shutdown().await;
        // As events of now, or a restored node would take them for ones that its backup lacks.
        let now = aruna_clock::unix_timestamp_secs() + 10;
        for restarted in [false, true] {
            let mut left = vec![topic];
            for pass in 0..5 {
                // A scan that has not reached the end yet goes on.
                if pass < 3 {
                    service.restart_scans();
                }
                left = service.reconcile_document_topics(left).await.unwrap().left;
                let mut own = created(SHARDS[0], now + pass + 5 * u64::from(restarted));
                own.node_id = service.local_node_id().unwrap();
                let own = vec![publishable(lifecycle_event(&own))];
                let event = service.publish_documents(own, Vec::new()).await;
                assert!(matches!(event, DocumentNetEvent::DocumentsPublished { .. }));
            }
            assert!(
                left.is_empty(),
                "the passes end, restored {receiver_restored}"
            );
            assert!(row_of(&storage, &logged(&create)).await.is_some());
            let returned = row_of(&storage, &logged(&before)).await.is_some();
            assert_eq!(returned, receiver_restored, "what it wrote before");
            let applied = row_of(&storage, &logged(&update)).await.is_some();
            assert_eq!(applied, restarted, "the update on the second page");
            assert!(!cursor_advanced(&service, topic).await);
        }
        service.shutdown().await;
    }
}
