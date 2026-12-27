//! Tests the document delete calls: what it had seen, the hidden rows, fences and error mapping.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::document::DocumentChangeKind;
use aruna_core::keyspaces::{
    GRAPH_LIFECYCLE_KEYSPACE, HIDDEN_RECORD_KEYSPACE, ID_MAPPING_KEYSPACE, METADATA_AUDIT_KEYSPACE,
    PRUNE_JOB_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE,
};
use aruna_core::metadata::{MetadataBatchSource, MetadataEventPayload, MetadataEventRecord};
use aruna_core::storage_entries::registry_delete_entries;
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::structs::placement::record::PlacementStrategy;
use aruna_core::testing::batch_payload;

type Rows = Vec<(KeySpace, Key, Value)>;

fn actor() -> Actor {
    let realm_id = RealmId::from_bytes([7u8; 32]);
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(1, 1), realm_id),
        realm_id,
    }
}

fn record(actor: &Actor) -> MetadataRegistryRecord {
    let group_id = Ulid::from_bytes([3; 16]);
    let document_id = Ulid::from_bytes([5; 16]);
    let document_path = "datasets/delete-lifecycle";
    let last_event_id = Ulid::from_parts(4, 4);
    MetadataRegistryRecord {
        realm_id: actor.realm_id,
        group_id,
        document_id,
        document_path: document_path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &actor.realm_id,
            group_id,
            document_path,
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: vec![actor.node_id],
        created_at_ms: 1,
        updated_at_ms: 2,
        establishing_event_id: last_event_id,
        last_event_id,
    }
}

/// A realm with one strategy; `activated` snapshots the candidate map, so the buckets
/// carry a generation and the delete reads their fences.
fn config(record: &mut MetadataRegistryRecord, actor: &Actor, activated: bool) -> Value {
    let mut config = RealmConfigDocument::new(record.realm_id, Vec::new(), 3);
    let strategy = PlacementStrategy {
        strategy_id: Ulid::from_bytes([1; 16]),
        name: "default".to_string(),
        replica_count: Some(1),
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 64,
    };
    config.default_strategy_id = Some(strategy.strategy_id);
    config.strategies = vec![strategy.clone()];
    config.ensure_node(actor.node_id, RealmNodeKind::Server);
    if activated {
        config.snapshot_candidate_map();
    }
    record.placement = aruna_core::placement::choose_origin_bucket(
        &config,
        &strategy,
        actor.node_id,
        &record.document_id.to_bytes(),
    )
    .expect("origin holds a bucket");
    postcard::to_allocvec(&config).unwrap().into()
}

fn encoded<T: serde::Serialize>(value: &T) -> Option<Value> {
    Some(postcard::to_allocvec(value).unwrap().into())
}

fn fixed_ms() -> u64 {
    1_700_000_000_000
}

const ENTROPY: u128 = 0x7a;

/// The first id the pinned run mints.
fn fixed_id() -> Ulid {
    IdMint::new(ENTROPY).mint(fixed_ms())
}

fn operation(actor: &Actor, record: &MetadataRegistryRecord) -> DeleteDocumentOperation {
    let mut delete =
        DeleteDocumentOperation::new(actor.clone(), record.group_id, record.document_id);
    delete.stamp(fixed_ms());
    delete.seed(ENTROPY);
    delete
}

/// Answers the registry read with `record` and the next one with `config` and `earlier`; returns the
/// next turn.
fn after_reads(
    operation: &mut DeleteDocumentOperation,
    record: &MetadataRegistryRecord,
    config: Option<Value>,
    earlier: Option<Value>,
) -> DeleteTurn {
    let key = metadata_registry_key(record.group_id, record.document_id);
    let row = vec![(METADATA_INDEX_KEYSPACE, key)];
    assert_eq!(operation.first(), Ok(Next::Call(IoCall::Read(row))));
    operation
        .next(IoResult::Values(vec![encoded(record)]))
        .unwrap();
    operation.next(IoResult::Values(vec![config, earlier, None]))
}

/// The page of the log that a delete of `record` asks for.
fn log_page(record: &MetadataRegistryRecord, after: Option<Key>) -> DeleteTurn {
    Ok(Next::Call(IoCall::Page {
        space: EVENT_LOG_KEYSPACE,
        prefix: event_log_prefix(record.document_id),
        after,
        limit: LOG_PAGE_SIZE,
    }))
}

/// Answers the log with the create alone.
fn after_log(operation: &mut DeleteDocumentOperation, record: &MetadataRegistryRecord) -> Rows {
    written(operation.next(logged(&[create(record)], None)))
}

fn logged(events: &[MetadataEventRecord], next: Option<Key>) -> IoResult {
    let row = |event| (Key::from(vec![1]), encoded(event).unwrap());
    IoResult::Page {
        rows: events.iter().map(row).collect(),
        next,
    }
}

fn create(record: &MetadataRegistryRecord) -> MetadataEventRecord {
    MetadataEventRecord {
        event_id: record.establishing_event_id,
        record: record.clone(),
        user_id: actor().user_id,
        node_id: actor().node_id,
        payload: MetadataEventPayload::RoCrate {
            jsonld: "{}".to_string(),
        },
        occurred_at_ms: 1,
    }
}

/// The change `counter` of `author`.
fn edit(record: &MetadataRegistryRecord, author: u8, counter: u64) -> MetadataEventRecord {
    let jsonld = "{}".to_string();
    let mut payload = batch_payload(MetadataBatchSource::UpsertDataEntity { jsonld });
    if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut payload {
        (batch.actor, batch.counter) = ([author; 32], counter);
    }
    MetadataEventRecord {
        event_id: Ulid::from_parts(20 + counter, u128::from(author)),
        payload,
        ..create(record)
    }
}

/// The deletion that `rows` store and send, which are the same.
fn deletion(rows: &Rows) -> SeenDelete {
    let stored = rows_in(rows, DOCUMENT_LIFECYCLE_KEYSPACE)[0];
    let [outbox] = &outboxes(rows)[..] else {
        panic!("one record goes to the holders");
    };
    let DocumentOutboxEvent::Upsert { bytes, change } = &outbox.event else {
        panic!("expected a lifecycle upsert");
    };
    assert_eq!(stored.as_ref(), bytes.as_slice());
    assert_eq!(change.kind, DocumentChangeKind::Delete);
    match postcard::from_bytes(stored).unwrap() {
        MetadataLifecycleRecord::DeleteSeen { delete } => *delete,
        other => panic!("expected a deletion with what it had seen, got {other:?}"),
    }
}

fn written(turn: DeleteTurn) -> Rows {
    match turn {
        Ok(Next::Call(IoCall::Write(rows))) => rows,
        other => panic!("expected the delete's writes, got {other:?}"),
    }
}

fn rows_in<'a>(rows: &'a Rows, key_space: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|(space, _, _)| *space == key_space)
        .map(|(_, _, value)| value)
        .collect()
}

fn outboxes(rows: &Rows) -> Vec<DocumentOutboxRecord> {
    rows_in(rows, SYNC_OUTBOX_KEYSPACE)
        .into_iter()
        .map(|value| postcard::from_bytes(value).expect("outbox record decodes"))
        .collect()
}

#[test]
fn delete_runs_ordered() {
    // One transaction reads the row, the config with the earlier deletions and the log, writes, then
    // deletes; the sync drain follows the commit. Graph, postings and persistent id stay.
    let actor = actor();
    let record = record(&actor);
    let mut operation = operation(&actor, &record);
    assert_eq!(operation.transaction(), TransactionMode::Write);
    let log = after_reads(&mut operation, &record, None, None);
    assert_eq!(log, log_page(&record, None));
    let rows = after_log(&mut operation, &record);
    for space in [
        GRAPH_LIFECYCLE_KEYSPACE,
        DOCUMENT_LIFECYCLE_KEYSPACE,
        SYNC_REVISION_KEYSPACE,
        METADATA_AUDIT_KEYSPACE,
        SYNC_OUTBOX_KEYSPACE,
    ] {
        assert_eq!(rows_in(&rows, space).len(), 1, "{space}");
    }
    for space in [PRUNE_JOB_KEYSPACE, ID_MAPPING_KEYSPACE] {
        assert!(rows_in(&rows, space).is_empty(), "{space}");
    }
    let mark: GraphLifecycleRecord =
        postcard::from_bytes(rows_in(&rows, GRAPH_LIFECYCLE_KEYSPACE)[0]).unwrap();
    assert!(mark.is_deleted() && !mark.is_final());
    // The record lies aside, with who is told if the document returns.
    let user_id = encoded(&actor.user_id).unwrap();
    let aside = [encoded(&record).unwrap(), user_id];
    assert_eq!(rows_in(&rows, HIDDEN_RECORD_KEYSPACE), aside.each_ref());
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(registry_delete_entries(&record))))
    );
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Then {
            output: (),
            calls: vec![
                metadata_call(MetadataEffect::UncacheRecord {
                    document_id: record.document_id,
                }),
                IoCall::Effect(Box::new(schedule_drain_effect())),
            ],
        })
    );
}

// The delete names each change in the log, page after page, whether it is built or not.
#[test]
fn delete_names_seen() {
    let actor = actor();
    let mut stored = record(&actor);
    stored.last_event_id = Ulid::from_parts(8, 8);
    let mut operation = operation(&actor, &stored);
    after_reads(&mut operation, &stored, None, None).unwrap();
    let events = [create(&stored), edit(&stored, 1, 1), edit(&stored, 2, 7)];
    let after = Some(Key::from(vec![9]));
    let next = operation.next(logged(&events[..2], after.clone()));
    assert_eq!(next, log_page(&stored, after));
    let rows = written(operation.next(logged(&events[2..], None)));
    let delete = deletion(&rows);
    assert_eq!(delete.newest.deleted_after_id, stored.last_event_id);
    assert_eq!(delete.newest.event_id, fixed_id());
    assert_eq!(delete.newest.tombstone.updated_at_ms, fixed_ms());
    assert!(events.iter().all(|event| !delete.misses(event)));
    assert!(delete.misses(&edit(&stored, 2, 8)));
    assert!(delete.misses(&edit(&stored, 3, 1)));
    let document = &outboxes(&rows)[0];
    assert_eq!(
        document.target,
        DocumentTarget::MetadataDocumentLifecycle {
            document_id: stored.document_id
        }
    );
    assert_eq!(document.peers, vec![actor.node_id]);
}

// A dataset that outlived a deletion is deleted again: the new one adds to what the first had seen.
// It is the newest one also when the first came from a clock ahead of this one, since a known id is
// never sent again.
#[test]
fn delete_joins_earlier() {
    let actor = actor();
    let stored = record(&actor);
    let mut seen = SeenChanges::default();
    seen.take(&edit(&stored, 3, 4));
    let ahead_ms = fixed_ms() + 5_000;
    let mut newest = MetadataDeleteRecord {
        event_id: Ulid::from_parts(ahead_ms, 1),
        tombstone: GraphLifecycleRecord::deleted(
            stored.graph_iri.clone(),
            stored.realm_id,
            stored.group_id,
            stored.document_id,
            ahead_ms,
        ),
        deleted_after_id: stored.last_event_id,
    };
    newest.tombstone = newest.tombstone.hidden();
    let first = newest.event_id;
    let seen = [(first, seen)].into();
    let first_delete = Box::new(SeenDelete { newest, seen });
    let earlier = encoded(&MetadataLifecycleRecord::DeleteSeen {
        delete: first_delete,
    });
    let mut operation = operation(&actor, &stored);
    after_reads(&mut operation, &stored, None, earlier).unwrap();
    let delete = deletion(&after_log(&mut operation, &stored));
    let second = delete.newest.event_id;
    assert_eq!(second.timestamp_ms(), ahead_ms + 1);
    // What each author had seen stays apart, since each deletion is judged on its own.
    assert!(delete.seen[&second].misses(&edit(&stored, 3, 4)));
    assert!(delete.seen[&first].misses(&create(&stored)));
    assert!(!delete.misses(&edit(&stored, 3, 4)));
    assert!(!delete.misses(&create(&stored)));
}

// The clock of this node is behind the last change. The delete covers that change all the same, so
// that no holder keeps the row for a newer one.
#[test]
fn delete_covers_record() {
    let actor = actor();
    let mut stored = record(&actor);
    stored.updated_at_ms = fixed_ms() + 1_000;
    stored.last_event_id = Ulid::from_parts(stored.updated_at_ms, 1);
    let mut operation = operation(&actor, &stored);
    after_reads(&mut operation, &stored, None, None).unwrap();
    let rows = after_log(&mut operation, &stored);
    let tombstone: GraphLifecycleRecord =
        postcard::from_bytes(rows_in(&rows, GRAPH_LIFECYCLE_KEYSPACE)[0]).unwrap();
    assert!(tombstone.updated_at_ms >= stored.updated_at_ms);
    let DocumentOutboxEvent::Upsert { change, .. } = &outboxes(&rows)[0].event else {
        panic!("expected a lifecycle upsert");
    };
    let deleted = (change.current.generation, change.current.event_id);
    assert!(deleted > (stored.updated_at_ms, stored.last_event_id));
    let id_ms = change.current.event_id.timestamp_ms();
    assert_eq!(id_ms, stored.updated_at_ms + 1);
}

// A change from a clock ahead of this one is logged but not projected yet. The holders compare the
// newest revision, so the delete comes after that one too.
#[test]
fn delete_follows_log() {
    let actor = actor();
    let stored = record(&actor);
    let mut waiting = edit(&stored, 4, 1);
    waiting.record.updated_at_ms = fixed_ms() + 9_000;
    let mut operation = operation(&actor, &stored);
    after_reads(&mut operation, &stored, None, None).unwrap();
    let rows = written(operation.next(logged(&[create(&stored), waiting.clone()], None)));
    let newest = deletion(&rows).newest;
    assert_eq!(
        newest.tombstone.updated_at_ms,
        waiting.record.updated_at_ms + 1
    );
}

// A group that is deleted, or about to be, takes no deletion of a dataset either.
#[test]
fn group_fence_holds() {
    let actor = actor();
    let stored = record(&actor);
    let broken = Some(Value::from(vec![0xff]));
    let mut operation = operation(&actor, &stored);
    operation.first().unwrap();
    let row = IoResult::Values(vec![encoded(&stored)]);
    let Ok(Next::Call(IoCall::Read(reads))) = operation.next(row) else {
        panic!("the transaction reads the fences");
    };
    assert_eq!(reads[2], group_fence_key(stored.group_id));
    let fenced = operation.next(IoResult::Values(vec![None, None, broken]));
    assert!(matches!(fenced, Err(DeleteDocumentError::SyncDelete(_))));
}

// The deletion rides the bucket the create stamped, so it lands on the document's own topic and
// reaches its holders only.
#[test]
fn delete_rides_stored() {
    let actor = actor();
    let mut stored = record(&actor);
    let config = config(&mut stored, &actor, false);
    let mut operation = operation(&actor, &stored);
    after_reads(&mut operation, &stored, Some(config), None).unwrap();
    let rows = after_log(&mut operation, &stored);
    let placements: Vec<_> = outboxes(&rows)
        .into_iter()
        .map(|outbox| match outbox.event {
            DocumentOutboxEvent::Upsert { change, .. } | DocumentOutboxEvent::Delete { change } => {
                change.placement
            }
            other => panic!("unexpected outbox event {other:?}"),
        })
        .collect();
    assert_eq!(placements, [stored.placement]);
}

#[test]
fn delete_takes_fence() {
    // An admitted delete stamps the generation it resolved at onto its outbox row, so the drain
    // can bound the predecessor set.
    let actor = actor();
    let mut stored = record(&actor);
    let config = config(&mut stored, &actor, true);
    let mut operation = operation(&actor, &stored);
    let Ok(Next::Call(IoCall::Read(fences))) =
        after_reads(&mut operation, &stored, Some(config), None)
    else {
        panic!("the transaction reads the bucket fences");
    };
    let log = operation.next(IoResult::Values(vec![None; fences.len()]));
    assert_eq!(log, log_page(&stored, None));
    for outbox in outboxes(&after_log(&mut operation, &stored)) {
        assert_eq!(outbox.generation, 1);
    }
}

#[test]
fn fence_rejects_delete() {
    // The departing holder closed generation one: no tombstone may commit.
    let actor = actor();
    let mut stored = record(&actor);
    let config = config(&mut stored, &actor, true);
    let mut operation = operation(&actor, &stored);
    let Ok(Next::Call(IoCall::Read(fences))) =
        after_reads(&mut operation, &stored, Some(config), None)
    else {
        panic!("the transaction reads the bucket fences");
    };
    let closed = Some(Value::from(1u64.to_be_bytes().to_vec()));
    assert_eq!(
        operation.next(IoResult::Values(vec![closed; fences.len()])),
        Err(DeleteDocumentError::PlacementFenced)
    );
}

#[test]
fn missing_row_fails() {
    let actor = actor();
    let stored = record(&actor);
    let mut absent = operation(&actor, &stored);
    absent.first().unwrap();
    assert_eq!(
        absent.next(IoResult::Values(vec![None])),
        Err(DeleteDocumentError::DocumentNotFound)
    );
    // A final deletion is never replaced by one that a change can outlive.
    let gone = encoded(&MetadataLifecycleRecord::Delete {
        event: MetadataDeleteRecord {
            event_id: Ulid::from_parts(3, 3),
            tombstone: GraphLifecycleRecord::deleted(
                stored.graph_iri.clone(),
                stored.realm_id,
                stored.group_id,
                stored.document_id,
                3,
            ),
            deleted_after_id: stored.last_event_id,
        },
    });
    assert_eq!(
        after_reads(&mut operation(&actor, &stored), &stored, None, gone),
        Err(DeleteDocumentError::DocumentNotFound)
    );
}

/// The delete samples its identity and phase time from the injected source, and a retry
/// copy keeps it, so the same inputs emit byte-identical rows.
#[test]
fn delete_trace_pinned() {
    let actor = actor();
    let stored = record(&actor);
    let mut first = operation(&actor, &stored);
    after_reads(&mut first, &stored, None, None).unwrap();
    // The runner stamps and seeds a retry like any run; pinned inputs give the same rows.
    let mut retried = operation(&actor, &stored).fresh_copy();
    retried.stamp(fixed_ms());
    retried.seed(ENTROPY);
    after_reads(&mut retried, &stored, None, None).unwrap();
    assert_eq!(
        after_log(&mut first, &stored),
        after_log(&mut retried, &stored)
    );
}

#[test]
fn errors_map() {
    assert_eq!(
        DeleteDocumentError::from(IoError::Conflict),
        DeleteDocumentError::StorageError(StorageError::TransactionConflict)
    );
    assert!(DeleteDocumentOperation::is_conflict(
        &DeleteDocumentError::from(IoError::Conflict)
    ));
    assert_eq!(
        DeleteDocumentError::from(IoError::Aborted),
        DeleteDocumentError::Io(IoError::Aborted)
    );
    let actor = actor();
    let stored = record(&actor);
    let mut operation = operation(&actor, &stored);
    operation.first().unwrap();
    assert!(matches!(
        operation.next(IoResult::Done),
        Err(DeleteDocumentError::Io(IoError::Unexpected { .. }))
    ));
}
