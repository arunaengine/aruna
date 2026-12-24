//! Tests the document delete calls: tombstones, fences, PID read denial and error mapping.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::document::DocumentChangeKind;
use aruna_core::keyspaces::{
    DOCUMENT_LIFECYCLE_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE, METADATA_AUDIT_KEYSPACE,
    PRUNE_JOB_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
use aruna_core::structs::persistent_id::PersistentIdStatus;
use aruna_core::structs::placement::record::PlacementStrategy;

use aruna_core::types::Value;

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

/// Answers the registry read with `record` and the config read with `config` and
/// `mapping`; returns the next turn.
fn after_reads(
    operation: &mut DeleteDocumentOperation,
    record: &MetadataRegistryRecord,
    config: Option<Value>,
    mapping: Option<Value>,
) -> DeleteTurn {
    begun(operation, record);
    operation
        .next(IoResult::Values(vec![encoded(record)]))
        .unwrap();
    operation.next(IoResult::Values(vec![config, mapping]))
}

/// Answers the read ahead of the transaction and the staged graph; the row is read next.
fn begun(operation: &mut DeleteDocumentOperation, record: &MetadataRegistryRecord) {
    let found = operation.first();
    assert!(matches!(found, Ok(Next::Call(IoCall::Child(_)))));
    let stage = MetadataEffect::StageGraphs {
        changes: vec![MetadataEffect::DeleteGraph {
            graph_iri: record.graph_iri.clone(),
        }],
        records: Vec::new(),
    };
    let stage = IoCall::from(Effect::Metadata(stage));
    let turn = operation.next(IoResult::Values(vec![encoded(record)]));
    assert_eq!(turn, Ok(Next::Call(stage)));
    let answer = MetadataEvent::GraphDeleted {
        graph_iri: record.graph_iri.clone(),
    };
    let read = operation.next(staged(vec![answer]));
    let key = metadata_registry_key(record.group_id, record.document_id);
    let row = vec![(METADATA_INDEX_KEYSPACE, key)];
    assert_eq!(read, Ok(Next::Call(IoCall::Read(row))));
}

fn staged(answers: Vec<MetadataEvent>) -> IoResult {
    let txn_id = Ulid::from_parts(1, 1);
    let event = MetadataEvent::GraphsStaged { txn_id, answers };
    IoResult::Event(Box::new(Event::Metadata(event)))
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
    // One transaction deletes the graph, reads the row, the config and the mapping, writes, then
    // deletes; the prune queue and the sync drain follow the commit.
    let actor = actor();
    let record = record(&actor);
    let mut operation = operation(&actor, &record);
    assert_eq!(operation.transaction(), TransactionMode::Write);
    begun(&mut operation, &record);
    let reads = vec![
        (
            REALM_CONFIG_KEYSPACE,
            ByteView::from(*record.realm_id.as_bytes()),
        ),
        (
            ID_MAPPING_KEYSPACE,
            ByteView::from(persistent_id_key(record.document_id)),
        ),
    ];
    assert_eq!(
        operation.next(IoResult::Values(vec![encoded(&record)])),
        Ok(Next::Call(IoCall::Read(reads)))
    );
    let rows = written(operation.next(IoResult::Values(vec![None, None])));
    for space in [
        GRAPH_LIFECYCLE_KEYSPACE,
        PRUNE_JOB_KEYSPACE,
        DOCUMENT_LIFECYCLE_KEYSPACE,
        SYNC_REVISION_KEYSPACE,
        METADATA_AUDIT_KEYSPACE,
    ] {
        assert_eq!(rows_in(&rows, space).len(), 1, "{space}");
    }
    assert_eq!(outboxes(&rows).len(), 2);
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Call(IoCall::Delete(registry_delete_entries(&record))))
    );
    assert_eq!(
        operation.next(IoResult::Done),
        Ok(Next::Then {
            output: (),
            calls: vec![
                IoCall::Effect(Box::new(schedule_prune_drain())),
                IoCall::Effect(Box::new(schedule_drain_effect())),
            ],
        })
    );
}

// A graph that could not be staged does not keep its document. Its prune follows the commit.
#[test]
fn unstaged_graph_pruned() {
    let actor = actor();
    let stored = record(&actor);
    let refused = |error| MetadataEvent::Error {
        graph_iri: None,
        error,
    };
    let backend = refused(MetadataError::Backend("busy".to_string()));
    let missing = IoResult::Event(Box::new(Event::Metadata(refused(
        MetadataError::HandleMissing,
    ))));
    for answer in [missing, staged(vec![backend])] {
        let mut operation = operation(&actor, &stored);
        operation.first().unwrap();
        let row = || IoResult::Values(vec![encoded(&stored)]);
        operation.next(row()).unwrap();
        operation.next(answer).unwrap();
        operation.next(row()).unwrap();
        written(operation.next(IoResult::Values(vec![None, None])));
        operation.next(IoResult::Done).unwrap();
        let Ok(Next::Then { calls, .. }) = operation.next(IoResult::Done) else {
            panic!("the delete commits");
        };
        let graph_iri = stored.graph_iri.clone();
        let prune = metadata_call(MetadataEffect::DeleteGraph { graph_iri });
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[1], prune);
    }
}

#[test]
fn delete_writes_tombstones() {
    // The lifecycle tombstone follows the stored row, and the prune job starts fresh.
    let actor = actor();
    let mut stored = record(&actor);
    stored.last_event_id = Ulid::from_parts(8, 8);
    let rows = written(after_reads(
        &mut operation(&actor, &stored),
        &stored,
        None,
        None,
    ));
    let job: GraphPruneRecord =
        postcard::from_bytes(rows_in(&rows, PRUNE_JOB_KEYSPACE)[0]).unwrap();
    assert_eq!(job.graph_iri, stored.graph_iri);
    assert_eq!(job.attempts, 0);
    assert_eq!(job.due_at_ms, fixed_ms());
    let lifecycle: MetadataLifecycleRecord =
        postcard::from_bytes(rows_in(&rows, DOCUMENT_LIFECYCLE_KEYSPACE)[0]).unwrap();
    let MetadataLifecycleRecord::Delete { event } = lifecycle else {
        panic!("expected a delete lifecycle record");
    };
    assert_eq!(event.deleted_after_id, stored.last_event_id);
    assert_eq!(event.event_id, fixed_id());
    assert_eq!(event.tombstone.updated_at_ms, fixed_ms());
    let document = &outboxes(&rows)[0];
    assert_eq!(
        document.target,
        DocumentTarget::MetadataDocumentLifecycle {
            document_id: stored.document_id
        }
    );
    let DocumentOutboxEvent::Upsert { change, .. } = &document.event else {
        panic!("expected a lifecycle upsert");
    };
    assert_eq!(change.kind, DocumentChangeKind::Delete);
    assert_eq!(document.peers, vec![actor.node_id]);
}

// The clock of this node is behind the last change. The delete covers that change all the same, so
// that no holder keeps the row for a newer one.
#[test]
fn delete_covers_record() {
    let actor = actor();
    let mut stored = record(&actor);
    stored.updated_at_ms = fixed_ms() + 1_000;
    stored.last_event_id = Ulid::from_parts(stored.updated_at_ms, 1);
    let rows = written(after_reads(
        &mut operation(&actor, &stored),
        &stored,
        None,
        None,
    ));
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

// Every record of a document rides the bucket its create stamped, so its tombstones land on the
// document's own topic and reach its holders only.
#[test]
fn delete_rides_stored() {
    let actor = actor();
    let mut stored = record(&actor);
    let config = config(&mut stored, &actor, false);
    let rows = written(after_reads(
        &mut operation(&actor, &stored),
        &stored,
        Some(config),
        None,
    ));
    let placements: Vec<_> = outboxes(&rows)
        .into_iter()
        .map(|outbox| match outbox.event {
            DocumentOutboxEvent::Upsert { change, .. } | DocumentOutboxEvent::Delete { change } => {
                change.placement
            }
            other => panic!("unexpected outbox event {other:?}"),
        })
        .collect();
    assert_eq!(placements, vec![stored.placement; 2]);
}

#[test]
fn delete_takes_fence() {
    // An admitted delete stamps the generation it resolved at onto every tombstone row,
    // so the drain can bound the predecessor set.
    let actor = actor();
    let mut stored = record(&actor);
    let config = config(&mut stored, &actor, true);
    let mut operation = operation(&actor, &stored);
    let Ok(Next::Call(IoCall::Read(fences))) =
        after_reads(&mut operation, &stored, Some(config), None)
    else {
        panic!("the transaction reads the bucket fences");
    };
    let rows = written(operation.next(IoResult::Values(vec![None; fences.len()])));
    for outbox in outboxes(&rows) {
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
    // Before the transaction, and in it when another delete came between.
    let actor = actor();
    let stored = record(&actor);
    for begins in [false, true] {
        let mut operation = operation(&actor, &stored);
        match begins {
            true => begun(&mut operation, &stored),
            false => drop(operation.first().unwrap()),
        }
        assert_eq!(
            operation.next(IoResult::Values(vec![None])),
            Err(DeleteDocumentError::DocumentNotFound)
        );
    }
}

// The PID tombstone is part of the delete: a crash after the commit must not leave a
// deleted document's mapping active. Without a minted pid nothing is written for it.
#[test]
fn delete_tombstones_minted() {
    let actor = actor();
    let stored = record(&actor);
    let unminted = written(after_reads(
        &mut operation(&actor, &stored),
        &stored,
        None,
        None,
    ));
    assert!(rows_in(&unminted, ID_MAPPING_KEYSPACE).is_empty());

    let revision = aruna_core::structs::persistent_id::PersistentIdRevision {
        event_id: Ulid::from_parts(17, 17),
        actor: actor.node_id,
        occurred_at_ms: 1,
    };
    let mut minted = PersistentIdMapping::requested(
        stored.document_id,
        false,
        actor.user_id,
        JobId::from_bytes([7; 16]),
        stored.public,
        stored.permission_path.clone(),
        revision,
    );
    assert!(minted.activate(actor.user_id, revision));
    let mapping = Some(Value::from(minted.to_bytes().unwrap()));
    let rows = written(after_reads(
        &mut operation(&actor, &stored),
        &stored,
        None,
        mapping,
    ));
    let tombstoned = PersistentIdMapping::from_bytes(rows_in(&rows, ID_MAPPING_KEYSPACE)[0])
        .expect("mapping decodes");
    assert_eq!(tombstoned.target, stored.document_id);
    assert_eq!(tombstoned.status, PersistentIdStatus::Tombstoned);
}

#[test]
fn pid_read_denied() {
    // A mapping that does not decode fails the delete before any write.
    let actor = actor();
    let stored = record(&actor);
    let garbage = Some(Value::from(vec![0xff, 0x00, 0xff]));
    assert!(matches!(
        after_reads(&mut operation(&actor, &stored), &stored, None, garbage),
        Err(DeleteDocumentError::SyncDelete(_))
    ));
}

/// The delete samples its identity and phase time from the injected source, and a retry
/// copy keeps it, so the same inputs emit byte-identical rows.
#[test]
fn delete_trace_pinned() {
    let actor = actor();
    let stored = record(&actor);
    let first = written(after_reads(
        &mut operation(&actor, &stored),
        &stored,
        None,
        None,
    ));
    // The runner stamps and seeds a retry like any run; pinned inputs give the same rows.
    let mut retried = operation(&actor, &stored).fresh_copy();
    retried.stamp(fixed_ms());
    retried.seed(ENTROPY);
    let second = written(after_reads(&mut retried, &stored, None, None));
    assert_eq!(first, second);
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
