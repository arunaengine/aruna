//! Tests the document update calls: fences, revision checks, raw limits and origin budgets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentOutboxRecord,
    DocumentSyncRevision,
};
use aruna_core::events::StorageEvent;
use aruna_core::id::NodeId;
use aruna_core::id_mint::run_entropy;
use aruna_core::keyspaces::{
    COMMIT_MESSAGE_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, DOCUMENT_JOB_KEYSPACE,
    DOCUMENT_LIFECYCLE_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE,
    METADATA_AUDIT_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
};
use aruna_core::metadata::{EventSize, MetadataLifecycleRecord};
use aruna_core::storage_entries::{shard_revision_read, shard_revision_value};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;

use crate::metadata::checkpoint_window::{CheckpointWindowOperation, due};

type Rows = Vec<(&'static str, Key, Value)>;

fn actor() -> Actor {
    let realm_id = RealmId::from_bytes([9u8; 32]);
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
        user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(1, 1), realm_id),
        realm_id,
    }
}

fn record(actor: &Actor) -> MetadataRegistryRecord {
    let group_id = Ulid::from_parts(2, 2);
    let document_id = Ulid::from_parts(3, 3);
    let document_path = "datasets/update-atomicity";
    MetadataRegistryRecord {
        realm_id: actor.realm_id,
        group_id,
        document_id,
        document_path: document_path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: false,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &actor.realm_id,
            group_id,
            document_path,
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: vec![actor.node_id],
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: Ulid::from_parts(1, 1),
        last_event_id: Ulid::from_parts(1, 1),
    }
}

fn replace_jsonld(document_id: Ulid, name: &str) -> String {
    format!(
        r#"{{
  "@context": "https://w3id.org/ro/crate/1.2/context",
  "@graph": [
    {{
      "@id": "ro-crate-metadata.json",
      "@type": "CreativeWork",
      "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
      "about": {{"@id": "https://w3id.org/aruna/{document_id}"}}
    }},
    {{
      "@id": "https://w3id.org/aruna/{document_id}",
      "@type": "Dataset",
      "name": "{name}",
      "description": "Updated atomically",
      "datePublished": "2026-01-01",
      "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
    }}
  ]
}}"#
    )
}

fn upsert() -> UpdateDocumentMutation {
    UpdateDocumentMutation::UpsertDataEntity {
        jsonld: r#"{"@id":"./data/file.txt","@type":"File","name":"file.txt"}"#.to_string(),
    }
}

fn replace(record: &MetadataRegistryRecord, name: &str) -> UpdateDocumentMutation {
    UpdateDocumentMutation::ReplaceRoCrate {
        jsonld: replace_jsonld(record.document_id, name),
    }
}

fn config(
    actor: Actor,
    record: &MetadataRegistryRecord,
    mutation: UpdateDocumentMutation,
) -> UpdateDocumentConfig {
    UpdateDocumentConfig {
        actor,
        group_id: record.group_id,
        document_id: record.document_id,
        public: Some(true),
        mutation,
        expected_revision: None,
    }
}

fn encoded<T: serde::Serialize>(value: &T) -> Option<Value> {
    Some(postcard::to_allocvec(value).unwrap().into())
}

fn event(event: Event) -> IoResult {
    IoResult::Event(Box::new(event))
}

fn create_event(record: &MetadataRegistryRecord) -> MetadataEventRecord {
    let node_id = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    MetadataEventRecord {
        event_id: record.establishing_event_id,
        record: record.clone(),
        user_id: aruna_core::user::id::UserId::local(Ulid::from_parts(2, 2), record.realm_id),
        node_id,
        payload: MetadataEventPayload::Scaffold {
            name: "name".to_string(),
            description: "description".to_string(),
            date_published: "2026-01-01".to_string(),
            license: None,
        },
        occurred_at_ms: record.created_at_ms,
    }
}

fn batch(record: &MetadataRegistryRecord) -> MetadataBatch {
    MetadataBatch {
        graph_iri: record.graph_iri.clone(),
        actor: [7u8; 32],
        counter: 1,
        base_clock: craqle::VectorClock::default(),
        ops: Vec::new(),
        timestamp_millis: 1,
    }
}

fn planned_answer(batch: MetadataBatch) -> IoResult {
    event(Event::Metadata(MetadataEvent::BatchPlanned {
        graph_iri: batch.graph_iri.clone(),
        batch,
    }))
}

/// Drives an update through its reads up to the plan call.
fn to_plan(operation: &mut UpdateDocumentOperation, record: &MetadataRegistryRecord) -> UpdateTurn {
    operation.stamp(fixed_ms());
    operation.seed(ENTROPY);
    operation.first().unwrap();
    operation
        .next(IoResult::Values(vec![encoded(record)]))
        .unwrap();
    operation.next(IoResult::Values(vec![None, None]))
}

/// The transactional commit of a planned update of `record`.
fn commit_of(
    operation: UpdateDocumentOperation,
    record: &MetadataRegistryRecord,
) -> UpdateCommitOperation {
    let mut operation = operation;
    to_plan(&mut operation, record).unwrap();
    operation.planned_batch = Some(batch(record));
    let mut commit = operation.commit_operation().unwrap();
    commit.stamp(fixed_ms());
    commit
}

fn commit(
    record: &MetadataRegistryRecord,
    mutation: UpdateDocumentMutation,
) -> UpdateCommitOperation {
    commit_of(
        UpdateDocumentOperation::new(config(actor(), record, mutation)),
        record,
    )
}

fn page(values: Vec<(Key, Value)>, next: Option<Key>) -> IoResult {
    event(Event::Storage(StorageEvent::IterResult {
        values,
        next_start_after: next,
    }))
}

/// The size rows of a document with only its create, as the budget scan reads them: none.
fn sizes() -> IoResult {
    page(Vec::new(), None)
}

/// Steps a commit through the registry and window reads to its sidecar read.
fn to_sidecars(commit: &mut UpdateCommitOperation, stored: &MetadataRegistryRecord) -> CommitTurn {
    commit.first().unwrap();
    commit
        .next(IoResult::Values(vec![encoded(stored)]))
        .unwrap();
    commit.next(page(Vec::new(), None))
}

fn sidecars(record: &MetadataRegistryRecord) -> Vec<Option<Value>> {
    vec![encoded(&create_event(record)), None]
}

/// Runs a commit with the create's history to its writes.
fn commit_rows(commit: &mut UpdateCommitOperation, record: &MetadataRegistryRecord) -> CommitTurn {
    to_sidecars(commit, record).unwrap();
    commit.next(IoResult::Values(sidecars(record))).unwrap();
    commit.next(sizes())
}

fn written(turn: CommitTurn) -> Rows {
    match turn {
        Ok(Next::Call(IoCall::Write(rows))) => rows,
        other => panic!("expected the update's writes, got {other:?}"),
    }
}

fn values_in<'a>(rows: &'a Rows, key_space: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|(space, _, _)| *space == key_space)
        .map(|(_, _, value)| value)
        .collect()
}

fn outboxes(rows: &Rows) -> Vec<DocumentOutboxRecord> {
    values_in(rows, SYNC_OUTBOX_KEYSPACE)
        .into_iter()
        .map(|value| postcard::from_bytes(value).expect("outbox row decodes"))
        .collect()
}

/// Checks the rows of an accepted update and returns its event.
fn update_event(
    rows: &Rows,
    payload: impl FnOnce(&MetadataEventPayload) -> bool,
) -> MetadataEventRecord {
    for key_space in [
        EVENT_LOG_KEYSPACE,
        METADATA_INDEX_KEYSPACE,
        DOCUMENT_INDEX_KEYSPACE,
        METADATA_AUDIT_KEYSPACE,
        SYNC_OUTBOX_KEYSPACE,
        MATERIALIZATION_STATUS_KEYSPACE,
        MATERIALIZATION_JOB_KEYSPACE,
        DOCUMENT_JOB_KEYSPACE,
    ] {
        assert!(
            !values_in(rows, key_space).is_empty(),
            "missing {key_space}"
        );
    }
    let event: MetadataEventRecord =
        postcard::from_bytes(values_in(rows, EVENT_LOG_KEYSPACE)[0]).expect("event decodes");
    assert!(payload(&event.payload));
    let outbox = &outboxes(rows)[0];
    assert_eq!(outbox.outbox_id, event.event_id);
    let (space, key) = shard_revision_read(&outbox.target, &event.record.placement);
    let revision = (rows.iter())
        .find(|row| (row.0, &row.1) == (space, &key))
        .map(|(_, _, value)| shard_revision_value(space, value).unwrap())
        .expect("the revision is written");
    assert_eq!(revision.event_id, event.event_id);
    assert_eq!(revision.generation, event.record.updated_at_ms);
    assert!(values_in(rows, DOCUMENT_LIFECYCLE_KEYSPACE).is_empty());
    event
}

fn is_replace(payload: &MetadataEventPayload) -> bool {
    matches!(
        payload,
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::ReplaceRoCrate { .. },
            ..
        }
    )
}

fn is_data_upsert(payload: &MetadataEventPayload) -> bool {
    matches!(
        payload,
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::UpsertDataEntity { .. },
            ..
        }
    )
}

#[test]
fn update_plans_outside() {
    // The reads and the plan run outside a transaction; the commit is a child.
    let actor = actor();
    let record = record(&actor);
    let mut operation =
        UpdateDocumentOperation::new(config(actor, &record, replace(&record, "Plan")));
    assert_eq!(operation.transaction(), TransactionMode::None);
    let key = metadata_registry_key(record.group_id, record.document_id);
    assert_eq!(
        operation.first(),
        Ok(Next::Call(IoCall::Read(vec![(
            METADATA_INDEX_KEYSPACE,
            key
        )])))
    );
    let reads = vec![
        (
            REALM_CONFIG_KEYSPACE,
            ByteView::from(*record.realm_id.as_bytes()),
        ),
        (
            METADATA_ACTOR_KEYSPACE,
            metadata_actor_key(record.document_id),
        ),
    ];
    assert_eq!(
        operation.next(IoResult::Values(vec![encoded(&record)])),
        Ok(Next::Call(IoCall::Read(reads)))
    );
    let plan = operation.next(IoResult::Values(vec![None, None]));
    let actor = operation.actor.as_ref().expect("actor taken");
    let expected = MetadataEffect::PlanBatch {
        graph_iri: record.graph_iri.clone(),
        actor: actor.actor,
        counter: actor.counter,
        source: batch_source(&operation.config.mutation).expect("a batch source"),
    };
    assert_eq!(plan, Ok(Next::Call(metadata_call(expected))));
    assert!(matches!(
        operation.next(planned_answer(batch(&record))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let stored = record.clone();
    let outcome = IoResult::Child(ChildOutcome::new(Ok::<_, UpdateDocumentError>(
        stored.clone(),
    )));
    assert_eq!(
        operation.next(outcome),
        Ok(Next::Then {
            output: stored,
            calls: vec![
                IoCall::Effect(Box::new(schedule_materialization())),
                IoCall::Effect(Box::new(schedule_drain_effect())),
            ],
        })
    );
}

// The row holds back the readers of the newest event until its graph is there. An update holds its
// own readers back too, and one that names no visibility keeps a closed document closed.
#[test]
fn waiting_readers_kept() {
    let mut stored = record(&actor());
    for (newest, asked, kept) in [
        (false, None, false),
        (true, Some(false), false),
        (false, Some(true), true),
    ] {
        let mut update = commit(&stored, replace(&stored, "Readers"));
        update.config.public = asked;
        update.first().unwrap();
        let mut turn = update.next(IoResult::Values(vec![encoded(&stored)]));
        if asked.is_none() {
            assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
            let mut event = create_event(&stored);
            event.record.public = newest;
            turn = update.next(logged(&event));
        }
        assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
        update.next(page(Vec::new(), None)).unwrap();
        update.next(IoResult::Values(sidecars(&stored))).unwrap();
        let rows = written(update.next(sizes()));
        let event: MetadataEventRecord =
            postcard::from_bytes(values_in(&rows, EVENT_LOG_KEYSPACE)[0]).unwrap();
        assert_eq!(event.record.public, kept, "{newest}, {asked:?}");
        for space in [METADATA_INDEX_KEYSPACE, DOCUMENT_INDEX_KEYSPACE] {
            let row: MetadataRegistryRecord =
                postcard::from_bytes(values_in(&rows, space)[0]).unwrap();
            assert!(!row.public, "{space} opened before the graph changed");
            assert_eq!(row.last_event_id, event.event_id);
        }
    }

    // Fewer readers count at once.
    stored.public = true;
    let mut update = commit(&stored, replace(&stored, "Closed"));
    update.config.public = Some(false);
    let rows = written(commit_rows(&mut update, &stored));
    let row = values_in(&rows, DOCUMENT_INDEX_KEYSPACE)[0];
    let row: MetadataRegistryRecord = postcard::from_bytes(row).unwrap();
    assert!(!row.public);
}

/// The answer that `event` is the newest of its document's log.
fn logged(event: &MetadataEventRecord) -> IoResult {
    let key = aruna_core::storage_entries::logged_event_key(event);
    page(vec![(key, encoded(event).unwrap())], None)
}

// A change that closed a document may be logged before the row says so. A checkpoint and the edit
// of a device name no visibility, so they keep the document closed.
#[test]
fn logged_close_stays() {
    let mut stored = record(&actor());
    stored.public = true;
    let (closing, _) = closed_document(&mut stored, 2);
    let edit = UpdateDocumentMutation::ApplyBatch {
        batch: Box::new(batch(&stored)),
        authored: batch_source(&upsert()).unwrap(),
    };
    for mutation in [UpdateDocumentMutation::Checkpoint, edit] {
        let mut update = commit(&stored, mutation);
        update.config.public = None;
        update.snapshot = Some(None);
        update.first().unwrap();
        update
            .next(IoResult::Values(vec![encoded(&stored)]))
            .unwrap();
        update.next(logged(&closing)).unwrap();
        assert!(!update.update_event().unwrap().record.public);
    }
}

/// The event of a crate that replaces the one of `record` and names this visibility.
fn replacement(record: &MetadataRegistryRecord, public: bool) -> MetadataEventRecord {
    let mut update = commit(record, replace(record, "Replaced"));
    update.config.public = Some(public);
    let rows = written(commit_rows(&mut update, record));
    update_event(&rows, |payload| {
        matches!(payload, MetadataEventPayload::ApplyBatch { .. })
    })
}

/// The changes that name no visibility: a checkpoint and the edit of a device.
fn unnamed_changes(record: &MetadataRegistryRecord) -> [UpdateDocumentMutation; 2] {
    let edit = UpdateDocumentMutation::ApplyBatch {
        batch: Box::new(batch(record)),
        authored: MetadataBatchSource::RemoveDataEntity {
            id: "./a".to_string(),
        },
    };
    [UpdateDocumentMutation::Checkpoint, edit]
}

// The change that may open a document is logged, but its graph is not built yet. A change that names
// no visibility waits for it, as its own graph would show everybody the content from before. Only
// the checkpoint of its own build was planned on its graph. Once it is built, the row decides.
#[test]
fn logged_opening_waits() {
    let stored = record(&actor());
    let opening = replacement(&stored, true);
    let mut built = MaterializationStatusRecord::pending(&opening, 1);
    let waiting = encoded(&built);
    built.state = MaterializationState::Materialized;
    let built = encoded(&built);
    let answer = |mutation, base, status: &Option<Value>| {
        let mut update = commit(&stored, mutation);
        update.config.public = None;
        update.config.expected_revision = base;
        update.snapshot = Some(None);
        update.first().unwrap();
        let read = update.next(IoResult::Values(vec![encoded(&stored)]));
        assert!(matches!(read, Ok(Next::Call(_))));
        let mut read = update.next(logged(&opening));
        let asked = materialization_status_key(stored.document_id);
        if read == Ok(Next::Call(read_row(MATERIALIZATION_STATUS_KEYSPACE, asked))) {
            read = update.next(IoResult::Values(vec![status.clone()]));
        }
        read?;
        Ok(update.update_event()?.record.public)
    };
    let expected = opening.event_id;
    let pending = || Err(UpdateDocumentError::GraphPending { expected });
    for (base, status, expected) in [
        (None, &None, [pending(), pending()]),
        (Some(stored.last_event_id), &waiting, [pending(), pending()]),
        (Some(expected), &waiting, [Ok(true), pending()]),
        (None, &built, [Ok(false), Ok(false)]),
    ] {
        let answers = unnamed_changes(&stored).map(|mutation| answer(mutation, base, status));
        assert_eq!(answers, expected, "{base:?}");
    }
}

#[test]
fn commit_runs_ordered() {
    // The commit re-reads the row, finds the window, checks the sidecars and history,
    // writes once and answers with the updated row.
    let record = record(&actor());
    let mut commit = commit(&record, replace(&record, "Commit"));
    assert_eq!(commit.transaction(), TransactionMode::Write);
    let Ok(Next::Call(IoCall::Effect(last))) = ({
        commit.first().unwrap();
        commit.next(IoResult::Values(vec![encoded(&record)]))
    }) else {
        panic!("expected the checkpoint lookup");
    };
    assert!(matches!(
        *last,
        Effect::Storage(StorageEffect::Last { key_space, txn_id: None, .. })
            if key_space == METADATA_CHECKPOINT_KEYSPACE
    ));
    let Ok(Next::Call(IoCall::Read(reads))) = commit.next(page(Vec::new(), None)) else {
        panic!("expected the sidecar reads");
    };
    assert_eq!(reads.len(), 2);
    let Ok(Next::Call(IoCall::Effect(scan))) = commit.next(IoResult::Values(sidecars(&record)))
    else {
        panic!("expected the history scan");
    };
    assert!(matches!(
        *scan,
        Effect::Storage(StorageEffect::Iter {
            limit: RAW_EVENT_LIMIT,
            start: None,
            txn_id: None,
            ..
        })
    ));
    let rows = written(commit.next(sizes()));
    let event = update_event(&rows, is_replace);
    assert_eq!(event.record.last_event_id, event.event_id);
    let stale = commit.next(IoResult::Done);
    assert!(matches!(stale, Ok(Next::Call(IoCall::Delete(_)))));
    assert_eq!(commit.next(IoResult::Done), Ok(Next::Done(event.record)));
}

// The bucket is chosen once, by the create-receiving node; an update keeps the stored one.
#[test]
fn update_keeps_placement() {
    let mut record = record(&actor());
    record.placement = PlacementRef {
        strategy_id: Ulid::from_bytes([5u8; 16]),
        shard: 11,
    };
    let mut commit = commit(&record, replace(&record, "Placement Preserved"));
    let rows = written(commit_rows(&mut commit, &record));
    assert_eq!(
        update_event(&rows, is_replace).record.placement,
        record.placement
    );
}

// The one row with the document's revision names the update, also without a holder to tell.
#[test]
fn update_writes_revision() {
    for holders in [vec![actor().node_id], Vec::new()] {
        let mut record = record(&actor());
        record.placement = PlacementRef {
            strategy_id: Ulid::from_bytes([5u8; 16]),
            shard: 11,
        };
        let create = record.clone();
        record.holder_node_ids = holders;
        let mut commit = commit(&record, upsert());
        to_sidecars(&mut commit, &record).unwrap();
        commit.next(IoResult::Values(sidecars(&create))).unwrap();
        let rows = written(commit.next(sizes()));
        let document_id = record.document_id;
        let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
        let (space, key) = shard_revision_read(&target, &record.placement);
        let revisions: Vec<Ulid> = (rows.iter())
            .filter(|row| (row.0, &row.1) == (space, &key))
            .map(|row| shard_revision_value(space, &row.2).unwrap().event_id)
            .collect();
        let logged = rows.iter().find(|row| row.0 == EVENT_LOG_KEYSPACE).unwrap();
        let event: MetadataEventRecord = postcard::from_bytes(&logged.2).unwrap();
        assert_eq!(revisions, [event.event_id]);
    }
}

#[test]
fn update_uses_fence() {
    // The row read inside the transaction decides, not the one read before it.
    let record = record(&actor());
    let mut fenced = record.clone();
    fenced.placement = PlacementRef {
        strategy_id: Ulid::from_bytes([6u8; 16]),
        shard: 12,
    };
    let mut commit = commit(&record, upsert());
    commit.first().unwrap();
    commit
        .next(IoResult::Values(vec![encoded(&fenced)]))
        .unwrap();
    commit.next(page(Vec::new(), None)).unwrap();
    commit.next(IoResult::Values(sidecars(&record))).unwrap();
    let rows = written(commit.next(sizes()));
    assert_eq!(
        update_event(&rows, is_data_upsert).record.placement,
        fenced.placement
    );
}

/// A realm whose buckets are activated at generation one, so an update takes their fences.
fn activated_config(record: &mut MetadataRegistryRecord) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(record.realm_id, Vec::new(), 3);
    config.ensure_node(
        actor().node_id,
        aruna_core::structs::identity::realm::RealmNodeKind::Server,
    );
    let strategy_id = Ulid::from_bytes([5u8; 16]);
    config
        .strategies
        .push(aruna_core::structs::placement::record::PlacementStrategy {
            strategy_id,
            name: "default".to_string(),
            replica_count: Some(1),
            distinct_locations: false,
            affinity: Vec::new(),
            shard_count: 16,
        });
    config.default_strategy_id = Some(strategy_id);
    config.snapshot_candidate_map();
    record.placement = PlacementRef {
        strategy_id,
        shard: 11,
    };
    config
}

/// A commit in an activated realm, answered up to its fence read with `closed`.
fn fenced_commit(
    closed: &[Option<u64>],
) -> (UpdateCommitOperation, MetadataRegistryRecord, CommitTurn) {
    let mut record = record(&actor());
    let realm = activated_config(&mut record);
    let mut commit = commit(&record, upsert());
    commit.realm_config = Some(realm);
    let Ok(Next::Call(IoCall::Read(reads))) = to_sidecars(&mut commit, &record) else {
        panic!("expected the sidecar and fence reads");
    };
    assert_eq!(reads.len(), 2 + closed.len(), "one read per fenced bucket");
    let mut values = sidecars(&record);
    values.extend(
        closed
            .iter()
            .map(|generation| generation.map(|g| Value::from(g.to_be_bytes().to_vec()))),
    );
    let turn = commit.next(IoResult::Values(values));
    (commit, record, turn)
}

// A server that gave the shard away changes its documents until it closes them for its last report.
// What it holds is never asked for that fence.
#[test]
fn left_documents_close() {
    for (closed, is_open) in [(None, true), (Some(1), false)] {
        let mut record = record(&actor());
        let realm = activated_config(&mut record);
        let mut commit = commit(&record, upsert());
        commit.config.actor.node_id = iroh::SecretKey::from_bytes(&[77; 32]).public();
        commit.realm_config = Some(realm);
        let Ok(Next::Call(IoCall::Read(reads))) = to_sidecars(&mut commit, &record) else {
            panic!("expected the sidecar and fence reads");
        };
        assert_eq!(reads.len(), 4, "both fences are read");
        let mut values = sidecars(&record);
        let closed = closed.map(|generation: u64| Value::from(generation.to_be_bytes().to_vec()));
        values.extend([None, closed]);
        let turn = commit.next(IoResult::Values(values));
        assert_eq!(turn != Err(UpdateDocumentError::PlacementFenced), is_open);
    }
}

#[test]
fn update_takes_bucket() {
    // An admitted update stamps the generation it resolved at onto every outbox row.
    let (mut commit, _, turn) = fenced_commit(&[None]);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Effect(_)))));
    let rows = written(commit.next(sizes()));
    let outboxes = outboxes(&rows);
    assert!(!outboxes.is_empty(), "an admitted update publishes");
    for row in outboxes {
        assert_eq!(row.generation, 1, "row for {:?}", row.placement);
    }
}

#[test]
fn closed_fence_rejects() {
    // The departing holder closed generation one: nothing may commit after that.
    let (_, _, turn) = fenced_commit(&[Some(1)]);
    assert_eq!(turn, Err(UpdateDocumentError::PlacementFenced));
}

#[test]
fn rejects_raw_limit() {
    let record = record(&actor());
    let mut commit = commit(&record, upsert());
    to_sidecars(&mut commit, &record).unwrap();
    commit.next(IoResult::Values(sidecars(&record))).unwrap();
    let full = (0..RAW_EVENT_LIMIT)
        .map(|index| (Key::from(vec![index as u8]), Value::from(vec![0])))
        .collect();
    assert_eq!(
        commit.next(page(full, Some(Key::from(vec![1])))),
        Err(UpdateDocumentError::RawLimit)
    );
}

#[test]
fn update_carries_message() {
    let rows = |message: Option<&str>| {
        let record = record(&actor());
        let operation = UpdateDocumentOperation::new(config(actor(), &record, upsert()))
            .with_message(message.map(str::to_owned));
        let mut commit = commit_of(operation, &record);
        written(commit_rows(&mut commit, &record))
    };
    let sent = |rows: &Rows| {
        let sent: MetadataLifecycleRecord = outboxes(rows)
            .into_iter()
            .find_map(|outbox| match (outbox.target, outbox.event) {
                (
                    DocumentTarget::MetadataDocumentLifecycle { .. },
                    DocumentOutboxEvent::Upsert { bytes, .. },
                ) => Some(postcard::from_bytes(&bytes).unwrap()),
                _ => None,
            })
            .expect("lifecycle outbox is written");
        sent
    };
    let audit = |rows: &Rows| {
        postcard::from_bytes::<MetadataAuditRecord>(values_in(rows, METADATA_AUDIT_KEYSPACE)[0])
            .unwrap()
    };

    let plain = rows(None);
    assert!(values_in(&plain, COMMIT_MESSAGE_KEYSPACE).is_empty());
    assert!(matches!(
        sent(&plain),
        MetadataLifecycleRecord::Upsert { .. }
    ));
    assert!(!audit(&plain).details.unwrap_or_default().contains(';'));

    let noted = rows(Some("Add the raw file"));
    let (_, key, value) = noted
        .iter()
        .find(|(space, _, _)| *space == COMMIT_MESSAGE_KEYSPACE)
        .expect("message row is written");
    let event = sent(&noted).upsert().cloned().expect("upsert");
    assert_eq!(
        *key,
        document_event_key(event.record.document_id, event.event_id)
    );
    assert_eq!(
        postcard::from_bytes::<String>(value).unwrap(),
        "Add the raw file"
    );
    assert_eq!(sent(&noted).message(), Some("Add the raw file"));
    let details = audit(&noted).details.unwrap_or_default();
    assert!(details.ends_with("; Add the raw file"), "{details}");
}

// The accepted batch journals the change once for plugins, with its author.
#[test]
fn journals_accepted_update() {
    let actor = actor();
    let record = record(&actor);
    let mut commit = commit(&record, upsert());
    let rows = written(commit_rows(&mut commit, &record));
    let journal: Vec<SourceEvent> = rows
        .iter()
        .filter(|(space, key, _)| {
            *space == aruna_core::keyspaces::EVENT_JOURNAL_KEYSPACE
                && key.first() == Some(&aruna_core::plugin_runs::JOURNAL_ROW)
        })
        .map(|(_, _, value)| SourceEvent::from_bytes(value).unwrap())
        .collect();
    let [row] = journal.as_slice() else {
        panic!("expected one journal row, got {journal:?}");
    };
    assert_eq!(row.kind, SourceKind::DatasetUpdated);
    assert_eq!(row.resource, record.document_id.to_string());
    assert_eq!(row.actor, Some(actor.user_id));
}

#[test]
fn refuses_changed_graph() {
    let planned = |version: String| {
        let record = record(&actor());
        let mut operation =
            UpdateDocumentOperation::new(config(actor(), &record, replace(&record, "merged")))
                .with_expected_graph(version);
        to_plan(&mut operation, &record).unwrap();
        operation.next(planned_answer(batch(&record)))
    };
    let current = aruna_core::metadata::graph_version(&craqle::VectorClock::default());
    assert!(matches!(planned(current), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(
        planned("older".into()),
        Err(UpdateDocumentError::GraphChanged)
    );
}

fn guarded(expected: Ulid) -> CommitTurn {
    let record = record(&actor());
    let mut config = config(actor(), &record, replace(&record, "pulled"));
    config.expected_revision = Some(expected);
    let mut commit = commit_of(UpdateDocumentOperation::new(config), &record);
    commit_rows(&mut commit, &record)
}

#[test]
fn checks_expected_revision() {
    let stale = Ulid::from_parts(0, 7);
    assert_eq!(
        guarded(stale),
        Err(UpdateDocumentError::RevisionConflict {
            expected: stale,
            current: Ulid::from_parts(1, 1),
        })
    );
    assert!(matches!(
        guarded(Ulid::from_parts(1, 1)),
        Ok(Next::Call(IoCall::Write(_)))
    ));
}

// An entry can arrive before its event. A change with an older base conflicts with it, and one
// that names no base is planned again behind it, once this holder has all of a closed document.
#[test]
fn newer_row_conflicts() {
    let old = record(&actor());
    let mut row = old.clone();
    (row.last_event_id, row.updated_at_ms) =
        (Ulid::from_parts(fixed_ms() + 1_000, 1), fixed_ms() + 1_000);
    let (expected, current) = (old.last_event_id, row.last_event_id);
    let revision = UpdateDocumentError::RevisionConflict { expected, current };
    let pending = || UpdateDocumentError::GraphPending { expected: current };
    let conflict = UpdateDocumentError::from(IoError::Conflict);
    for (planned, public, base, answer) in [
        (&old, false, Some(expected), Some(revision)),
        (&old, false, None, Some(pending())),
        (&row, false, None, Some(pending())),
        (&old, true, None, Some(conflict)),
        (&row, true, None, None),
    ] {
        let row = MetadataRegistryRecord {
            public,
            ..row.clone()
        };
        let mut write = commit(planned, replace(planned, "Edit"));
        write.config.expected_revision = base;
        to_sidecars(&mut write, &row).unwrap();
        let sidecars = sidecars(&old);
        write.next(IoResult::Values(sidecars)).unwrap();
        assert_eq!(write.next(sizes()).err(), answer);
    }
}

// The entry keeps one row in each index: that of the time before goes in the same commit.
#[test]
fn update_moves_rows() {
    let record = record(&actor());
    let mut commit = commit(&record, upsert());
    let rows = written(commit_rows(&mut commit, &record));
    let event = update_event(&rows, is_data_upsert);
    let [group, recent, _] = aruna_core::storage_entries::registry_index_entries(&record);
    let old = vec![(group.0, group.1), (recent.0, recent.1)];
    for (_, key) in &old {
        assert!(!rows.iter().any(|(_, written, _)| written == key));
    }
    let stale = commit.next(IoResult::Done);
    assert_eq!(stale, Ok(Next::Call(IoCall::Delete(old))));
    assert_eq!(commit.next(IoResult::Done), Ok(Next::Done(event.record)));
}

/// Size rows of `count` later events of `node`, as the budget scan reads them.
fn later_sizes(record: &MetadataRegistryRecord, node_id: NodeId, count: u32) -> IoResult {
    let size = postcard::to_allocvec(&EventSize { node_id, bytes: 1 }).unwrap();
    let row = |index: u32| {
        let event_id = Ulid::from_parts(1 << 20, u128::from(index));
        let key = document_event_key(record.document_id, event_id);
        (key, Value::from(size.clone()))
    };
    page((0..count).map(row).collect(), None)
}

#[test]
fn counts_origin_events() {
    // The create and this node's later events use up its share of the window; the events of
    // another origin do not.
    let other = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
    let mut record = record(&actor());
    record.holder_node_ids.push(other);
    sort_node_ids(&mut record.holder_node_ids);
    let create = create_event(&record);
    let size = EventSize::of(&create).unwrap().bytes;
    let quotas = raw_quotas(
        record.document_id,
        &record.holder_node_ids,
        create.node_id,
        size,
    );
    let own = quotas
        .unwrap()
        .into_iter()
        .find(|quota| quota.node_id == actor().node_id);
    let limit = own.unwrap().event_limit;
    let updated = |node_id: NodeId, count: u32| {
        let mut commit = commit(&record, upsert());
        to_sidecars(&mut commit, &record).unwrap();
        commit.next(IoResult::Values(sidecars(&record))).unwrap();
        commit.next(later_sizes(&record, node_id, count))
    };
    // The create is this node's first event.
    assert_eq!(create.node_id, actor().node_id);
    let rows = written(updated(actor().node_id, limit - 2));
    update_event(&rows, is_data_upsert);
    let spent = Err(UpdateDocumentError::RawLimit);
    assert_eq!(updated(actor().node_id, limit - 1), spent);
    written(updated(other, limit - 1));
}

#[test]
fn rejects_new_origin() {
    // A node outside the create's origins has no quota.
    let original = record(&actor());
    let mut current = original.clone();
    let mut outsider = actor();
    outsider.node_id = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
    current.holder_node_ids = vec![outsider.node_id];
    let operation = UpdateDocumentOperation::new(config(outsider, &current, upsert()));
    let mut commit = commit_of(operation, &current);
    to_sidecars(&mut commit, &current).unwrap();
    assert_eq!(
        commit.next(IoResult::Values(sidecars(&original))),
        Err(UpdateDocumentError::RawLimit)
    );
}

#[test]
fn rejects_no_holders() {
    let mut record = record(&actor());
    record.holder_node_ids.clear();
    let mut commit = commit(&record, upsert());
    to_sidecars(&mut commit, &record).unwrap();
    assert_eq!(
        commit.next(IoResult::Values(sidecars(&record))),
        Err(UpdateDocumentError::RawLimit)
    );
}

#[test]
fn update_fence_missing() {
    let record = record(&actor());
    let mut commit = commit(&record, upsert());
    commit.first().unwrap();
    assert_eq!(
        commit.next(IoResult::Values(vec![None])),
        Err(UpdateDocumentError::DocumentNotFound)
    );
}

fn plan_profile_type(document_path: &str) -> UpdateTurn {
    let mut record = record(&actor());
    record.document_path = document_path.to_string();
    let mut operation =
        UpdateDocumentOperation::new(config(actor(), &record, replace(&record, "Profile Type")));
    to_plan(&mut operation, &record).unwrap();
    let mut batch = batch(&record);
    batch.ops.push(aruna_core::metadata::MetadataQuadOp::Add {
        subject: format!("<{}>", record.graph_iri),
        predicate: "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>".to_string(),
        object: "<http://www.w3.org/ns/dx/prof/Profile>".to_string(),
        dot: aruna_core::metadata::MetadataDot {
            actor: [7u8; 32],
            counter: 1,
        },
    });
    operation.next(planned_answer(batch))
}

#[test]
fn profiles_stay_inside() {
    let Err(UpdateDocumentError::MetadataError(MetadataError::InvalidInput(message))) =
        plan_profile_type("resolver-check/profile")
    else {
        panic!("expected the Profile path refusal");
    };
    assert!(message.contains("Profiles must be stored under profiles/"));
    assert!(matches!(
        plan_profile_type("profiles/example"),
        Ok(Next::Call(IoCall::Child(_)))
    ));
}

#[test]
fn denial_before_plan() {
    // An invalid entity payload is denied before any plan or transaction.
    let record = record(&actor());
    let mutation = UpdateDocumentMutation::UpsertDataEntity {
        jsonld: r#"{"name":"missing identity"}"#.to_string(),
    };
    let mut operation = UpdateDocumentOperation::new(config(actor(), &record, mutation));
    assert_eq!(
        to_plan(&mut operation, &record),
        Err(UpdateDocumentError::MetadataError(
            MetadataError::InvalidInput("entity payload must define string `@id`".to_string())
        ))
    );
}

#[test]
fn checkpoint_takes_snapshot() {
    // A checkpoint reads no actor and plans nothing: it carries the graph state.
    let record = record(&actor());
    let mut operation =
        UpdateDocumentOperation::new(config(actor(), &record, UpdateDocumentMutation::Checkpoint));
    operation.first().unwrap();
    let reads = vec![(
        REALM_CONFIG_KEYSPACE,
        ByteView::from(*record.realm_id.as_bytes()),
    )];
    assert_eq!(
        operation.next(IoResult::Values(vec![encoded(&record)])),
        Ok(Next::Call(IoCall::Read(reads)))
    );
    let snapshot = MetadataEffect::GraphSnapshot {
        graph_iri: record.graph_iri.clone(),
    };
    assert_eq!(
        operation.next(IoResult::Values(vec![None])),
        Ok(Next::Call(metadata_call(snapshot)))
    );
    let failed = event(Event::Metadata(MetadataEvent::Error {
        graph_iri: Some(record.graph_iri.clone()),
        error: MetadataError::GraphNotFound,
    }));
    assert_eq!(
        operation.next(failed),
        Err(UpdateDocumentError::MetadataError(
            MetadataError::GraphNotFound
        ))
    );
}

#[test]
fn checkpoint_opens_window() {
    let record = record(&actor());
    let checkpoint = MetadataEventRecord {
        event_id: Ulid::from_parts(30, 30),
        payload: MetadataEventPayload::Checkpoint { snapshot: None },
        ..create_event(&record)
    };
    let mut commit = commit(&record, replace(&record, "After Checkpoint"));
    commit.first().unwrap();
    commit
        .next(IoResult::Values(vec![encoded(&record)]))
        .unwrap();
    let window = vec![(
        document_event_key(record.document_id, checkpoint.event_id),
        Value::from(Vec::new()),
    )];
    commit.next(page(window, None)).unwrap();
    // The new window starts over. The read also returns the checkpoint event, which sets the
    // window's quota.
    let mut values = sidecars(&record);
    values.push(encoded(&checkpoint));
    let Ok(Next::Call(IoCall::Effect(scan))) = commit.next(IoResult::Values(values)) else {
        panic!("expected the window scan");
    };
    let at = IterStart::At(document_event_key(record.document_id, checkpoint.event_id));
    assert!(
        matches!(*scan, Effect::Storage(StorageEffect::Iter { start: Some(ref start), .. }) if *start == at)
    );
    let entries = aruna_core::storage_entries::logged_event_entries(&checkpoint).unwrap();
    let (_, key, size) = entries[1].clone();
    written(commit.next(page(vec![(key, size)], None)));
}

// The largest checkpoint asks for no other one. Behind it each origin keeps room until the next one
// is due: its writer half a share, the others a fifth.
#[test]
fn checkpoint_leaves_room() {
    let largest = RAW_BYTES_LIMIT as usize / 4;
    let snapshot = craqle::GraphReplicaSnapshot {
        graph: craqle::GraphId::new(&"g".repeat(largest - 6)),
        clock: craqle::VectorClock::default(),
        quads: Vec::new(),
    };
    let encoded_size = postcard::experimental::serialized_size(&snapshot);
    assert_eq!(encoded_size, Ok(largest));
    for holders in [1u8, 2, 3, 10] {
        let mut record = record(&actor());
        let origins = 1..=holders;
        record.holder_node_ids = origins
            .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
            .collect();
        // The longest path that a key can hold.
        (record.document_path, record.permission_path) = ("p".repeat(1024), "p".repeat(1024));
        let checkpoint = MetadataEventRecord {
            node_id: record.holder_node_ids[0],
            payload: MetadataEventPayload::Checkpoint {
                snapshot: Some(Box::new(snapshot.clone())),
            },
            ..create_event(&record)
        };
        let bytes = postcard::experimental::serialized_size(&checkpoint).unwrap() as u64;
        let (origins, writer) = (&record.holder_node_ids, checkpoint.node_id);
        let quotas = raw_quotas(record.document_id, origins, writer, bytes).unwrap();
        let count = u64::from(holders);
        let share = (u64::from(EVENT_LIMIT - 1) / count, RAW_BYTES_LIMIT / count);
        let is_due = |changes: &[(NodeId, u64)]| {
            let sizes = [(writer, bytes)].into_iter().chain(changes.iter().copied());
            let sizes = sizes.map(|(node_id, bytes)| EventSize { node_id, bytes });
            let rows = sizes.map(|size| (Key::from(Vec::new()), encoded(&size).unwrap()));
            let mut window = CheckpointWindowOperation::new(record.document_id, None);
            window.first().unwrap();
            window
                .next(page(vec![(Vec::new().into(), Vec::new().into())], None))
                .unwrap();
            let Ok(Next::Done(used)) = window.next(page(rows.collect(), None)) else {
                panic!("expected the use of the window");
            };
            due(used, share, true)
        };
        assert!(!is_due(&[]), "{holders} holders, the checkpoint alone");
        for quota in quotas {
            let kept = share.1 / if quota.node_id == writer { 2 } else { 5 };
            for part in 0..64 {
                let change = share.1 / 64 * part;
                let left = quota.byte_limit.checked_sub(quota.encoded_bytes + change);
                let roomy = left.is_some_and(|left| left >= kept);
                assert!(
                    roomy || is_due(&[(quota.node_id, change)]),
                    "{holders} holders, {part} parts used, {left:?} left"
                );
            }
        }
    }
}

#[test]
fn reuses_node_actor() {
    let record = record(&actor());
    let mut operation =
        UpdateDocumentOperation::new(config(actor(), &record, replace(&record, "Actor Reuse")));
    let previous = MetadataActor {
        document_id: record.document_id,
        actor: [5u8; 32],
        counter: 41,
        last_event_id: Ulid::from_parts((u64::MAX >> 16) - 1, 7),
        rejected: Vec::new(),
    };
    operation.first().unwrap();
    operation
        .next(IoResult::Values(vec![encoded(&record)]))
        .unwrap();
    let plan = operation.next(IoResult::Values(vec![None, encoded(&previous)]));
    let expected = MetadataEffect::PlanBatch {
        graph_iri: record.graph_iri.clone(),
        actor: previous.actor,
        counter: 42,
        source: batch_source(&operation.config.mutation).expect("a batch source"),
    };
    assert_eq!(plan, Ok(Next::Call(metadata_call(expected))));
    assert!(operation.event_id > previous.last_event_id);
    let next = operation.actor.clone().expect("actor advanced");
    assert_eq!(next.last_event_id, operation.event_id);
    assert_eq!(next.counter, 42);
}

// Two holders whose clocks are behind the document change it at once. Each change is an event of
// its own, so that no log keeps only one of them.
#[test]
fn holders_keep_changes() {
    let holders = [7u8, 8].map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public());
    let mut record = record(&actor());
    let newest = Ulid::from_parts(fixed_ms() + 1_000, ENTROPY);
    (record.establishing_event_id, record.last_event_id) = (newest, newest);
    record.holder_node_ids.extend(holders);
    sort_node_ids(&mut record.holder_node_ids);
    let [one, other] = [(1, holders[0]), (2, holders[1])].map(|(process, node_id)| {
        let writer = Actor { node_id, ..actor() };
        let mut operation = UpdateDocumentOperation::new(config(writer, &record, upsert()));
        operation.stamp(fixed_ms());
        operation.seed(run_entropy(process, 1));
        operation.first().unwrap();
        operation
            .next(IoResult::Values(vec![encoded(&record)]))
            .unwrap();
        operation.next(IoResult::Values(vec![None, None])).unwrap();
        operation.planned_batch = Some(batch(&record));
        let mut commit = operation.commit_operation().unwrap();
        let rows = written(commit_rows(&mut commit, &record));
        update_event(&rows, is_data_upsert).event_id
    });
    assert!(one > newest && other > newest);
    assert_ne!(one, other, "the logs keep one of the changes");
}

// An id cannot follow the last millisecond that ids can name.
#[test]
fn refuses_last_time() {
    let mut record = record(&actor());
    record.last_event_id = Ulid::from_parts(u64::MAX >> 16, 1);
    let mut operation = UpdateDocumentOperation::new(config(actor(), &record, upsert()));
    let refused = to_plan(&mut operation, &record);
    assert_eq!(refused, Err(UpdateDocumentError::RawLimit));
}

// The time of a change is that of its event, so that the changes of two holders are in the same
// order by time and by event. It never falls below the time of the change before.
#[test]
fn time_follows_event() {
    let mut record = record(&actor());
    for (before_ms, expected_ms) in [(1, fixed_ms()), (fixed_ms() + 1_000, fixed_ms() + 1_000)] {
        record.updated_at_ms = before_ms;
        let mut commit = commit(&record, upsert());
        commit.stamp(fixed_ms() + 500);
        let rows = written(commit_rows(&mut commit, &record));
        let event = update_event(&rows, is_data_upsert);
        assert_eq!(event.record.updated_at_ms, expected_ms);
    }
}

// A received change is in the log while its registry row is still missing, and the clock here is
// behind it. A change that lost to it comes after it at the next try.
#[test]
fn retry_follows_log() {
    let record = record(&actor());
    let logged = Ulid::from_parts(fixed_ms() + 1_000, 1);
    for mutation in [upsert(), UpdateDocumentMutation::Checkpoint] {
        let lost = UpdateDocumentOperation::new(config(actor(), &record, mutation));
        let mut retry = lost.fresh_copy();
        assert_eq!(retry.on_conflict(1), AfterConflict::Rerun);
        retry.stamp(fixed_ms());
        retry.seed(ENTROPY);
        let last = StorageEffect::Last {
            key_space: EVENT_LOG_KEYSPACE,
            prefix: Some(event_log_prefix(record.document_id)),
            txn_id: None,
        };
        let read = IoCall::Effect(Box::new(Effect::Storage(last)));
        assert_eq!(retry.first(), Ok(Next::Call(read)));
        let row = (
            document_event_key(record.document_id, logged),
            Vec::new().into(),
        );
        let read = retry.next(page(vec![row], None));
        assert!(matches!(read, Ok(Next::Call(IoCall::Read(_)))));
        retry
            .next(IoResult::Values(vec![encoded(&record), None]))
            .unwrap();
        retry.next(IoResult::Values(vec![None, None])).unwrap();
        assert!(retry.event_id > logged);
    }
}

// A document outlived a deletion whose author has a clock ahead of this one. A change keeps its own
// time, so nobody holds it back, and the newer revision stays the one that the holders compare.
#[test]
fn newer_revision_stays() {
    let record = record(&actor());
    let document_id = record.document_id;
    let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
    for (stored_ms, moves) in [(fixed_ms() - 1_000, true), (fixed_ms() + 1_000, false)] {
        let change = DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: stored_ms,
                event_id: Ulid::from_parts(stored_ms, 1),
                actor: actor().node_id,
                updated_at_ms: stored_ms,
            },
            kind: DocumentChangeKind::Delete,
            placement: record.placement,
        };
        let (space, key, stored) = shard_revision_entry(&target, &change).unwrap();
        let mut commit = commit(&record, upsert());
        to_sidecars(&mut commit, &record).unwrap();
        let mut values = sidecars(&record);
        values[1] = Some(stored);
        commit.next(IoResult::Values(values)).unwrap();
        let rows = written(commit.next(sizes()));
        let revisions = rows.iter().filter(|row| (row.0, &row.1) == (space, &key));
        assert_eq!(revisions.count(), usize::from(moves));
        let logged = values_in(&rows, EVENT_LOG_KEYSPACE);
        let event: MetadataEventRecord = postcard::from_bytes(logged[0]).unwrap();
        assert_eq!(event.occurred_at_ms, fixed_ms());
    }
}

/// The event at `closed_ms` with which another holder closed the public document `stored`, and the
/// rows of a node that logged it and did not project it yet.
fn closed_document(
    stored: &mut MetadataRegistryRecord,
    closed_ms: u64,
) -> (MetadataEventRecord, Rows) {
    use aruna_core::storage_entries as entries;
    let peer = iroh::SecretKey::from_bytes(&[7; 32]).public();
    stored.holder_node_ids.push(peer);
    sort_node_ids(&mut stored.holder_node_ids);
    let create = create_event(stored);
    let mut closing = create.clone();
    closing.node_id = peer;
    closing.event_id = Ulid::from_parts(closed_ms, 1);
    closing.record.last_event_id = closing.event_id;
    (closing.record.updated_at_ms, closing.occurred_at_ms) = (closed_ms, closed_ms);
    closing.record.public = false;
    closing.payload = MetadataEventPayload::ApplyBatch {
        batch: batch(stored),
        authored: batch_source(&replace(stored, "Closed")).unwrap(),
    };
    let mut rows = entries::registry_write_entries(stored).unwrap();
    rows.extend(entries::logged_event_entries(&create).unwrap());
    rows.extend(entries::create_projection_entries(&closing).unwrap());
    (closing, rows)
}

/// Lets a device edit the public document, whose closing event at `closed_ms` is only logged.
async fn edit_closed(
    closed_ms: u64,
    skew_ms: u64,
) -> (Ulid, Result<MetadataRegistryRecord, UpdateDocumentError>) {
    use crate::metadata::projection::store_clock_skew;
    use aruna_runner::driver::{drive, drive_retry};
    use aruna_runner::testing::{test_context, write_entries};
    use aruna_storage::storage::memory::MemoryStorage;

    let mut stored = record(&actor());
    stored.public = true;
    let (closing, rows) = closed_document(&mut stored, closed_ms);
    let mut edit = batch(&stored);
    edit.actor = [8; 32];
    let mutation = UpdateDocumentMutation::ApplyBatch {
        batch: Box::new(edit),
        authored: batch_source(&upsert()).unwrap(),
    };
    let mut input = config(actor(), &stored, mutation);
    input.public = None;
    let storage = MemoryStorage::open();
    write_entries(&storage, rows).await;
    let context = test_context(storage);
    drive(store_clock_skew(skew_ms), &context).await.unwrap();
    let build = || UpdateDocumentOperation::new(input.clone());
    let edited = drive_retry(build, &context, b"closed").await;
    (closing.event_id, edited)
}

// The clock here is past the closing event, so the edit of a device is accepted at its first try.
#[tokio::test]
async fn edit_keeps_closed() {
    let (closing, edited) = edit_closed(fixed_ms(), 0).await;
    let row = edited.expect("the edit is accepted");
    assert!(row.last_event_id > closing);
    assert!(!row.public, "the edit opened the document again");
}

// A holder with a clock ahead closed the document, and that event waits here for its projection.
// The edit of a device must neither open the document again nor take the time of the event.
#[tokio::test]
async fn retry_keeps_private() {
    for skew_ms in [u64::MAX, 0] {
        let (expected, edited) = edit_closed(1 << 42, skew_ms).await;
        assert_eq!(edited, Err(UpdateDocumentError::GraphPending { expected }));
    }
}

/// The event of a save of `record` that the holder of `seed` starts and stores at these times.
fn holder_change(
    record: &MetadataRegistryRecord,
    seed: u8,
    [started_ms, stored_ms]: [u64; 2],
) -> MetadataEventRecord {
    let node_id = iroh::SecretKey::from_bytes(&[seed; 32]).public();
    let writer = Actor { node_id, ..actor() };
    let mut operation =
        UpdateDocumentOperation::new(config(writer, record, replace(record, "Opened")));
    operation.stamp(fixed_ms() + started_ms);
    operation.seed(run_entropy(seed.into(), 1));
    operation.first().unwrap();
    operation
        .next(IoResult::Values(vec![encoded(record)]))
        .unwrap();
    operation.next(IoResult::Values(vec![None, None])).unwrap();
    operation.planned_batch = Some(MetadataBatch {
        actor: [seed; 32],
        ..batch(record)
    });
    let mut commit = operation.commit_operation().unwrap();
    commit.stamp(fixed_ms() + stored_ms);
    let rows = written(commit_rows(&mut commit, record));
    update_event(&rows, is_replace)
}

// Two holders open a closed document at once, and the change that started first is stored last.
// Once both are built everybody may read it, and its entry and its status name the same change.
#[tokio::test]
async fn both_openings_finish() {
    use aruna_core::metadata::{MaterializationState, MaterializationStatusRecord};
    use aruna_core::storage_entries as entries;
    use aruna_rdf_graph::{GraphHandle, GraphOptions};
    use aruna_runner::testing::{read_value, test_context, write_entries};
    use aruna_storage::storage::memory::MemoryStorage;
    use aruna_test_harness::metadata::{materialization_jobs_exist, process_materialization_batch};
    use aruna_test_harness::projection::project_create_events;

    let mut closed = record(&actor());
    let holders = [7u8, 8].map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public());
    closed.holder_node_ids.extend(holders);
    sort_node_ids(&mut closed.holder_node_ids);
    let first = holder_change(&closed, 7, [1, 4]);
    let second = holder_change(&closed, 8, [2, 3]);
    for arriving in [[&first, &second], [&second, &first]] {
        let directory = tempfile::tempdir().unwrap();
        let storage = MemoryStorage::open();
        storage.install_metadata_indexes(directory.path());
        let options = GraphOptions::default();
        let graph = GraphHandle::open(
            directory.path(),
            actor().node_id,
            None,
            storage.clone(),
            options,
        );
        let mut context = test_context(storage.clone());
        context.graph_handle = Some(graph.unwrap());
        for event in [&create_event(&closed), arriving[0], arriving[1]] {
            write_entries(&storage, entries::logged_event_entries(event).unwrap()).await;
            let projected = project_create_events(&context, vec![event.clone()], None).await;
            projected.unwrap();
        }
        for _ in 0..3 {
            process_materialization_batch(&context).await.unwrap();
        }
        assert!(!materialization_jobs_exist(&context).await.unwrap());

        let key = entries::metadata_document_key(closed.document_id).to_vec();
        let row = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key).await;
        let row: MetadataRegistryRecord = postcard::from_bytes(&row.unwrap()).unwrap();
        let key = entries::materialization_status_key(closed.document_id).to_vec();
        let status = read_value(&storage, MATERIALIZATION_STATUS_KEYSPACE, key).await;
        let status: MaterializationStatusRecord = postcard::from_bytes(&status.unwrap()).unwrap();
        assert_eq!(status.state, MaterializationState::Materialized);
        assert_eq!(row.last_event_id, status.event_id);
        assert!(row.public, "the document stays closed");
    }
}

/// A holder's save of the whole document that adds one word, made after `counter - 1` changes of the
/// same holder.
fn worded_save(
    record: &MetadataRegistryRecord,
    (seed, counter, at_ms): (u8, u64, u64),
    (subject, word): (&str, &str),
    public: bool,
) -> MetadataEventRecord {
    use aruna_core::metadata::{MetadataDot, MetadataQuadOp};

    let mut change = holder_change(record, seed, [at_ms, at_ms]);
    change.record.public = public;
    let MetadataEventPayload::ApplyBatch { batch, .. } = &mut change.payload else {
        panic!("a holder's change is a batch");
    };
    let actor = [seed; 32];
    batch.counter = counter;
    if counter > 1 {
        let earlier = craqle::ActorId::from_bytes(actor);
        batch.base_clock.advance(earlier, counter - 1);
    }
    let object = match word.starts_with("https://") {
        true => format!("<{word}>"),
        false => format!("\"{word}\""),
    };
    batch.ops.push(MetadataQuadOp::Add {
        subject: format!("<{subject}>"),
        predicate: "<http://schema.org/keywords>".to_string(),
        object,
        dot: MetadataDot { actor, counter },
    });
    change
}

/// A holder's public change of a single entry that adds one word, see [`worded_save`].
fn worded_change(
    record: &MetadataRegistryRecord,
    stamp: (u8, u64, u64),
    words: (&str, &str),
) -> MetadataEventRecord {
    let mut change = worded_save(record, stamp, words, true);
    if let MetadataEventPayload::ApplyBatch { authored, .. } = &mut change.payload {
        *authored = batch_source(&upsert()).expect("a batch source");
    }
    change
}

/// Builds the changes on a new node, step by step, and answers whether a build still waits, the
/// entry, the status and the graph with the references a search finds. A change `set_aside` comes
/// back from its earlier failure.
async fn built_node(
    create: &MetadataEventRecord,
    steps: &[&[&MetadataEventRecord]],
    set_aside: Option<&MetadataEventRecord>,
) -> (
    bool,
    MetadataRegistryRecord,
    aruna_core::metadata::MaterializationStatusRecord,
    (
        Box<craqle::GraphReplicaSnapshot>,
        Vec<aruna_core::metadata::IriIndexRecord>,
    ),
) {
    use crate::metadata::materialization_queue::RequeueParkedOperation;
    use aruna_core::keyspaces::IRI_INDEX_KEYSPACE;
    use aruna_core::metadata::{
        DeadLetterRecord, MaterializationState, MaterializationStatusRecord,
        MetadataMaterializationRecord,
    };
    use aruna_core::storage_entries as entries;
    use aruna_rdf_graph::{GraphHandle, GraphOptions};
    use aruna_runner::driver::drive;
    use aruna_runner::testing::{
        read_value, scan_prefix, send_metadata_effect, test_context, write_entries,
    };
    use aruna_storage::storage::memory::MemoryStorage;
    use aruna_test_harness::metadata::{materialization_jobs_exist, process_materialization_batch};
    use aruna_test_harness::projection::project_create_events;

    let document_id = create.record.document_id;
    let directory = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    let options = GraphOptions::default();
    let node_id = actor().node_id;
    let graph = GraphHandle::open(directory.path(), node_id, None, storage.clone(), options);
    let mut context = test_context(storage.clone());
    context.graph_handle = Some(graph.unwrap());
    for events in [&[create][..]].iter().chain(steps) {
        for event in *events {
            write_entries(&storage, entries::create_projection_entries(event).unwrap()).await;
            let projected = project_create_events(&context, vec![(*event).clone()], None).await;
            projected.unwrap();
        }
        let failed = set_aside.filter(|failed| events.iter().any(|event| event == failed));
        if let Some(failed) = failed {
            let queued = StorageEffect::Delete {
                key_space: DOCUMENT_JOB_KEYSPACE,
                key: entries::document_job_key(document_id, failed.event_id),
                txn_id: None,
            };
            storage.send_storage_effect(queued).await;
            let status = MaterializationStatusRecord {
                state: MaterializationState::Failed,
                ..MaterializationStatusRecord::pending(failed, 1)
            };
            let letter = DeadLetterRecord {
                job: MetadataMaterializationRecord::new(failed, 1),
                last_error: "input rejected".to_string(),
                parked_at_ms: 1,
                parks: 3,
                requeue_at_ms: 1,
            };
            let rows = vec![
                entries::dead_letter_entry(&letter).unwrap(),
                entries::materialization_status_entry(&status).unwrap(),
            ];
            write_entries(&storage, rows).await;
            for _ in 0..3 {
                process_materialization_batch(&context).await.unwrap();
            }
            let requeued = drive(RequeueParkedOperation::new(), &context).await;
            assert_eq!(requeued.unwrap(), 1);
        }
        for _ in 0..3 {
            process_materialization_batch(&context).await.unwrap();
        }
        // A build that waits for an earlier change is tried again in the next step.
        for (_, job) in scan_prefix(&storage, DOCUMENT_JOB_KEYSPACE, &[]).await {
            let mut job: MetadataMaterializationRecord = postcard::from_bytes(&job).unwrap();
            let waited = StorageEffect::Delete {
                key_space: MATERIALIZATION_JOB_KEYSPACE,
                key: entries::materialization_job_key(&job),
                txn_id: None,
            };
            storage.send_storage_effect(waited).await;
            job.due_at_ms = 1;
            let rows = vec![
                entries::materialization_job_entry(&job).unwrap(),
                entries::document_job_entry(&job).unwrap(),
            ];
            write_entries(&storage, rows).await;
        }
    }
    let waiting = materialization_jobs_exist(&context).await.unwrap();
    let key = entries::metadata_document_key(document_id).to_vec();
    let row = read_value(&storage, DOCUMENT_INDEX_KEYSPACE, key).await;
    let key = entries::materialization_status_key(document_id).to_vec();
    let status = read_value(&storage, MATERIALIZATION_STATUS_KEYSPACE, key).await;
    let graph_iri = create.record.graph_iri.clone();
    let snapshot = MetadataEffect::GraphSnapshot { graph_iri };
    let snapshot = send_metadata_effect(&context, snapshot).await;
    let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = snapshot else {
        panic!("the graph is there: {snapshot:?}");
    };
    let references = scan_prefix(&storage, IRI_INDEX_KEYSPACE, &[]).await;
    let references = references.iter().map(|(_, row)| postcard::from_bytes(row));
    (
        waiting,
        postcard::from_bytes(&row.unwrap()).unwrap(),
        postcard::from_bytes(&status.unwrap()).unwrap(),
        (snapshot, references.collect::<Result<_, _>>().unwrap()),
    )
}

/// A dataset with this visibility that three nodes hold.
fn shared_record(public: bool) -> MetadataRegistryRecord {
    let mut shared = record(&actor());
    shared.public = public;
    let holders = [7u8, 8].map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public());
    shared.holder_node_ids.extend(holders);
    sort_node_ids(&mut shared.holder_node_ids);
    shared
}

// Two nodes with a clock behind change the document in the same millisecond. A closing that arrives
// between the two moves the time of the first entry, but the second one is still the newest.
#[tokio::test]
async fn corrected_entry_advances() {
    let shared = shared_record(true);
    let root = shared.graph_iri.as_str();
    let first = worded_change(&shared, (7, 1, 3), (root, "first"));
    let closing = worded_save(&shared, (8, 1, 2), (root, "closed"), false);
    let mut second = worded_change(&shared, (8, 2, 3), (root, "second"));
    second.record.public = false;
    let steps: [&[_]; 3] = [&[&first], &[&closing], &[&second]];
    let (_, row, built, _) = built_node(&create_event(&shared), &steps, None).await;
    assert_eq!(row.last_event_id, built.event_id);
    assert!(!row.public);
}

// A change that no node can build keeps its place in the order without its content. All nodes then
// hold the same document: one that builds the changes in order, one that gets this change late, and
// one that set it aside before it could leave out content.
#[tokio::test]
async fn unbuildable_change_passes() {
    use aruna_core::metadata::MaterializationState;

    let shared = shared_record(true);
    let root = shared.graph_iri.as_str();
    let create = create_event(&shared);
    let broken = worded_change(&shared, (7, 1, 2), ("./my file.txt", "never"));
    let other = worded_change(&shared, (8, 1, 3), (root, "other"));
    let later = worded_change(&shared, (7, 2, 4), (root, "later"));
    let mut graphs = Vec::new();
    for (steps, set_aside) in [
        ([&[&broken, &other, &later][..], &[]], None),
        ([&[&other], &[&broken, &later]], None),
        ([&[&broken], &[&other, &later]], Some(&broken)),
    ] {
        let (waiting, _, status, graph) = built_node(&create, &steps, set_aside).await;
        assert!(!waiting);
        assert_eq!(status.event_id, later.event_id);
        assert_eq!(status.state, MaterializationState::Materialized);
        graphs.push(graph);
    }
    let holds = |word: &str| {
        let word = format!("\"{word}\"");
        graphs[0].0.quads.iter().any(|quad| quad.object.0 == word)
    };
    assert!(holds("other") && holds("later") && !holds("never"));
    assert!(graphs.iter().all(|graph| *graph == graphs[0]));
}

// Two holders change a document at once. The change of one is set aside on a node after its build
// failed too often, and the other one is built there. The first comes in with its next try, and a
// search by reference finds what it names.
#[tokio::test]
async fn passed_change_returns() {
    use aruna_core::metadata::MaterializationState;

    let shared = shared_record(true);
    let root = shared.graph_iri.as_str();
    let create = create_event(&shared);
    let named = "https://example.org/one";
    let first = worded_change(&shared, (7, 1, 2), (root, named));
    let second = worded_change(&shared, (8, 1, 3), (root, "two"));
    let mut graphs = Vec::new();
    for set_aside in [None, Some(&first)] {
        let steps: [&[_]; 1] = [&[&first, &second]];
        let (waiting, _, status, graph) = built_node(&create, &steps, set_aside).await;
        assert!(!waiting);
        assert_eq!(status.event_id, second.event_id);
        assert_eq!(status.state, MaterializationState::Materialized);
        assert!(graph.1.iter().any(|row| row.object_iri == named));
        graphs.push(graph);
    }
    assert_eq!(graphs[0], graphs[1]);
}

// The document was closed after such a change. That neither stops the builds nor lets the nodes
// differ, whichever of the two a node gets first.
#[tokio::test]
async fn closed_since_heals() {
    use aruna_core::metadata::MaterializationState;

    let shared = shared_record(true);
    let create = create_event(&shared);
    let broken = worded_change(&shared, (7, 1, 2), ("./my file.txt", "never"));
    let closing = worded_save(&shared, (8, 1, 3), (&shared.graph_iri, "closing"), false);
    let mut graphs = Vec::new();
    for steps in [
        [&[&broken, &closing][..], &[]],
        [&[&broken], &[&closing]],
        [&[&closing], &[&broken]],
    ] {
        let (waiting, row, status, graph) = built_node(&create, &steps, None).await;
        assert!(!waiting && !row.public);
        assert_eq!(row.last_event_id, closing.event_id);
        assert_eq!(status.event_id, closing.event_id);
        assert_eq!(status.state, MaterializationState::Materialized);
        graphs.push(graph);
    }
    assert!(graphs.iter().all(|graph| *graph == graphs[0]));
}

// A holder that does not know yet that the document was closed changes an entry, and no node can
// build that. In either order the private content stays private, also behind this newer change.
#[tokio::test]
async fn entry_stays_private() {
    use aruna_core::metadata::MaterializationState;

    let shared = shared_record(true);
    let create = create_event(&shared);
    let closing = worded_save(&shared, (8, 1, 2), (&shared.graph_iri, "private"), false);
    let broken = worded_change(&shared, (7, 1, 3), ("./my file.txt", "never"));
    let mut graphs = Vec::new();
    for steps in [[&[&closing][..], &[&broken]], [&[&broken], &[&closing]]] {
        let (waiting, row, status, graph) = built_node(&create, &steps, None).await;
        assert!(!waiting && !row.public);
        assert_eq!(row.last_event_id, broken.event_id);
        assert_eq!(status.event_id, broken.event_id);
        assert_eq!(status.state, MaterializationState::Materialized);
        let mut quads = graph.0.quads.iter();
        assert!(quads.any(|quad| quad.object.0 == "\"private\""));
        graphs.push(graph);
    }
    assert_eq!(graphs[0], graphs[1]);
}

// A dataset has its own visibility. Somebody adds an entry to a closed dataset while another person
// opens it: in either order the dataset is open, and the entry is public with it.
#[tokio::test]
async fn entry_leaves_open() {
    let shared = shared_record(false);
    let create = create_event(&shared);
    let opening = worded_save(&shared, (8, 1, 3), (&shared.graph_iri, "open"), true);
    for at_ms in [2, 4] {
        let mut entry = worded_change(&shared, (7, 1, at_ms), (&shared.graph_iri, "entry"));
        entry.record.public = false;
        let mut graphs = Vec::new();
        for steps in [[&[&opening][..], &[&entry]], [&[&entry], &[&opening]]] {
            let (waiting, row, _, (graph, _)) = built_node(&create, &steps, None).await;
            assert!(!waiting && row.public);
            for word in ["\"open\"", "\"entry\""] {
                assert!(graph.quads.iter().any(|quad| quad.object.0 == word));
            }
            graphs.push(graph);
        }
        assert_eq!(graphs[0], graphs[1]);
    }
}

// A save that closes the document is set aside on a node, and a later change is built there. Once
// the save comes back it counts as on every other node: only who knew it can open the document.
#[tokio::test]
async fn returned_closing_counts() {
    let shared = shared_record(false);
    let root = shared.graph_iri.as_str();
    let create = create_event(&shared);
    let closing = worded_save(&shared, (7, 1, 2), (root, "closing"), false);
    let mut later = worded_change(&shared, (8, 1, 3), (root, "later"));
    later.record.public = false;
    for knew in [true, false] {
        let mut opening = worded_save(&shared, (8, 2, 4), (root, "opening"), true);
        if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut opening.payload
            && knew
        {
            let closer = craqle::ActorId::from_bytes([7; 32]);
            batch.base_clock.advance(closer, 1);
        }
        let mut graphs = Vec::new();
        for set_aside in [None, Some(&closing)] {
            let steps: [&[_]; 2] = [&[&closing, &later], &[&opening]];
            let (waiting, row, status, graph) = built_node(&create, &steps, set_aside).await;
            assert!(!waiting);
            assert_eq!(row.public, knew);
            assert_eq!(status.event_id, opening.event_id);
            graphs.push(graph);
        }
        assert_eq!(graphs[0], graphs[1]);
    }
}

// The save of a whole document that opens it may also take words back. Without its content they
// would be public, so nothing opens the document, also no change behind that save.
#[tokio::test]
async fn rejected_opening_stays() {
    use aruna_core::metadata::MaterializationState;

    let shared = shared_record(false);
    let create = create_event(&shared);
    let opening = worded_save(&shared, (7, 1, 2), ("./my file.txt", "never"), true);
    let behind = worded_change(&shared, (7, 2, 3), (&shared.graph_iri, "behind"));
    for steps in [
        [&[&opening, &behind][..], &[]],
        [&[&opening], &[&behind]],
        [&[&behind], &[&opening]],
    ] {
        let (_, row, status, _) = built_node(&create, &steps, None).await;
        assert!(!row.public, "the document stays closed");
        assert_ne!(status.state, MaterializationState::Materialized);
    }
}

// A change that a device made and a checkpoint come after the last event too, also with a clock
// behind it, so that the next change can name them as its base.
#[test]
fn device_revision_advances() {
    let mut record = record(&actor());
    record.last_event_id = Ulid::from_parts(fixed_ms() + 1_000, ENTROPY);
    let device = UpdateDocumentMutation::ApplyBatch {
        batch: Box::new(batch(&record)),
        authored: batch_source(&upsert()).expect("a batch source"),
    };
    for mutation in [device, UpdateDocumentMutation::Checkpoint] {
        let mut operation = UpdateDocumentOperation::new(config(actor(), &record, mutation));
        to_plan(&mut operation, &record).unwrap();
        assert!(operation.event_id > record.last_event_id);
    }
}

// A checkpoint carries the graph only if everybody may read the document already. One that is made
// while the change that opens the document is built names it as public, but the graph stays here.
#[test]
fn closed_checkpoint_empty() {
    for open in [true, false] {
        let mut record = record(&actor());
        record.public = open;
        let mut commit = commit(&record, UpdateDocumentMutation::Checkpoint);
        commit.snapshot = Some(Some(Box::new(craqle::GraphReplicaSnapshot {
            graph: craqle::GraphId::new(&record.graph_iri),
            clock: craqle::VectorClock::default(),
            quads: Vec::new(),
        })));
        to_sidecars(&mut commit, &record).unwrap();
        let event = commit.update_event().unwrap();
        assert!(event.record.public);
        let MetadataEventPayload::Checkpoint { snapshot } = &event.payload else {
            panic!("expected a checkpoint, got {:?}", event.payload);
        };
        assert_eq!(snapshot.is_some(), open);
    }
}

// An event that came since the change was planned is the newest of the log, so the change is
// planned again after it.
#[test]
fn later_event_replans() {
    let record = record(&actor());
    let later = MetadataEventRecord {
        event_id: Ulid::from_parts(fixed_ms() + 1, 1),
        node_id: iroh::SecretKey::from_bytes(&[7u8; 32]).public(),
        payload: MetadataEventPayload::Checkpoint { snapshot: None },
        ..create_event(&record)
    };
    // The log counts a create without a size row, so only the later event has one.
    let entries = aruna_core::storage_entries::logged_event_entries(&later).unwrap();
    let size = (entries[1].1.clone(), entries[1].2.clone());
    let mut commit = commit(&record, upsert());
    to_sidecars(&mut commit, &record).unwrap();
    commit.next(IoResult::Values(sidecars(&record))).unwrap();
    let refused = commit.next(page(vec![size], None));
    assert_eq!(refused, Err(IoError::Conflict.into()));
}

// The next save is newer than the entry before it, also from a node with a clock behind and beside an
// entry of the same event with a later time.
#[test]
fn next_save_newest() {
    let mut record = record(&actor());
    record.updated_at_ms = fixed_ms() + 1_000;
    record.last_event_id = Ulid::from_parts(record.updated_at_ms, u128::MAX >> 48);
    record.establishing_event_id = record.last_event_id;
    let saved = holder_change(&record, 9, [1, 2]);
    let refused = (record.last_event_id, record.updated_at_ms + 1);
    assert!(saved.record.freshness() > refused, "{:?}", saved.record);
}

fn fixed_ms() -> u64 {
    1_700_000_000_000
}

const ENTROPY: u128 = 0x7b;

/// The event id the pinned run mints.
fn fixed_id() -> Ulid {
    IdMint::new(ENTROPY).mint(fixed_ms())
}

/// The update takes its event identity and time from the pinned stamp and seed, so
/// identical inputs produce identical rows.
#[test]
fn update_source_pinned() {
    let record = record(&actor());
    let rows = || {
        let operation = UpdateDocumentOperation::new(config(actor(), &record, upsert()));
        let mut commit = commit_of(operation, &record);
        assert_eq!(commit.event_id, fixed_id());
        let mut rows = written(commit_rows(&mut commit, &record));
        // The plugin journal keys its rows with its own unique id.
        rows.retain(|(space, _, _)| *space != aruna_core::keyspaces::EVENT_JOURNAL_KEYSPACE);
        rows
    };
    let first = rows();
    let event: MetadataEventRecord =
        postcard::from_bytes(values_in(&first, EVENT_LOG_KEYSPACE)[0]).unwrap();
    assert_eq!(event.record.updated_at_ms, fixed_ms());
    assert_eq!(first, rows());
}

#[test]
fn errors_map() {
    assert_eq!(
        UpdateDocumentError::from(IoError::Conflict),
        UpdateDocumentError::StorageError(aruna_core::errors::StorageError::TransactionConflict)
    );
    assert!(UpdateDocumentOperation::is_conflict(
        &UpdateDocumentError::from(IoError::Conflict)
    ));
    assert_eq!(
        UpdateDocumentError::from(IoError::Aborted),
        UpdateDocumentError::Io(IoError::Aborted)
    );
    let record = record(&actor());
    let mut commit = commit(&record, upsert());
    commit.first().unwrap();
    assert!(matches!(
        commit.next(IoResult::Done),
        Err(UpdateDocumentError::Io(IoError::Unexpected { .. }))
    ));
}

/// The first edit of an old form as the migration writes it: by its user, with the graph of now and
/// the readers of now.
fn restated(
    record: &MetadataRegistryRecord,
    (at_ms, public): (u64, bool),
    snapshot: &craqle::GraphReplicaSnapshot,
) -> MetadataEventRecord {
    let mut edit = holder_change(record, 7, [at_ms, at_ms]);
    edit.record.public = public;
    edit.payload = MetadataEventPayload::Checkpoint {
        snapshot: Some(Box::new(snapshot.clone())),
    };
    assert!(edit.restates());
    edit
}

/// What a node that gets the changes one after another shows everybody after each of them, and
/// what its graph holds at the end.
async fn shown_steps(
    create: &MetadataEventRecord,
    changes: &[MetadataEventRecord],
) -> (Vec<Vec<String>>, Box<craqle::GraphReplicaSnapshot>) {
    let mut shown = Vec::new();
    let mut last = None;
    for count in 0..=changes.len() {
        let steps: Vec<Vec<_>> = changes[..count].iter().map(|change| vec![change]).collect();
        let steps: Vec<&[_]> = steps.iter().map(|step| &step[..]).collect();
        let (_, row, _, (graph, _)) = built_node(create, &steps, None).await;
        let texts = graph.quads.iter().map(|quad| quad.object.0.clone());
        shown.push(texts.filter(|_| row.public).collect());
        last = Some(graph);
    }
    (shown, last.expect("the graph of the create"))
}

fn holds(texts: &[String], word: &str) -> bool {
    texts.contains(&format!("\"{word}\""))
}

// A document from before release 3.0.0-alpha.134 was created public, and an old edit closed it and
// added private words. A node that gets it only after the migration closes it as well, with these
// words, and so nobody reads the private change after them.
#[tokio::test]
async fn migrated_closing_counts() {
    let shared = shared_record(true);
    let root = shared.graph_iri.as_str();
    let create = create_event(&shared);
    let private = worded_save(&shared, (7, 1, 2), (root, "private"), false);
    let (_, _, _, (now, _)) = built_node(&create, &[&[&private]], None).await;
    let mut later = worded_change(&shared, (8, 1, 3), (root, "later"));
    later.record.public = false;
    let changes = [restated(&shared, (2, false), &now), later];
    let (shown, graph) = shown_steps(&create, &changes).await;
    assert!(holds(&shown[0], "name"), "it was created public");
    assert_eq!(shown[1..], [Vec::<String>::new(), Vec::new()]);
    let held: Vec<_> = graph
        .quads
        .iter()
        .map(|quad| quad.object.0.clone())
        .collect();
    assert!(holds(&held, "private") && holds(&held, "later"));
}

// An old edit opened a document with new words. A late node opens it too, and never shows the
// words of the private create.
#[tokio::test]
async fn migrated_opening_counts() {
    let shared = shared_record(false);
    let create = create_event(&shared);
    let opening = worded_save(&shared, (7, 1, 2), (&shared.graph_iri, "open"), true);
    let (_, _, _, (mut now, _)) = built_node(&create, &[&[&opening]], None).await;
    let name = now
        .quads
        .iter_mut()
        .find(|quad| quad.object.0 == "\"name\"");
    let name = name.expect("the name from the create");
    name.object.0 = "\"new name\"".to_string();
    name.dots = vec![craqle::Dot {
        actor: craqle::ActorId::from_bytes([7; 32]),
        counter: 1,
    }];
    let (shown, _) = shown_steps(&create, &[restated(&shared, (2, true), &now)]).await;
    assert!(shown[0].is_empty(), "it was created private");
    assert!(holds(&shown[1], "open"), "{:?}", shown[1]);
    assert!(holds(&shown[1], "new name") && !holds(&shown[1], "name"));
}

// After an old public edit a save closed the document with private words, which the graph of now
// holds. A late node gets that graph with the old edit and shows these words at no step.
#[tokio::test]
async fn migrated_words_hidden() {
    let shared = shared_record(true);
    let root = shared.graph_iri.as_str();
    let create = create_event(&shared);
    let closing = worded_save(&shared, (8, 1, 3), (root, "private"), false);
    let (_, _, _, (now, _)) = built_node(&create, &[&[&closing]], None).await;
    let changes = [restated(&shared, (2, false), &now), closing.clone()];
    let (shown, _) = shown_steps(&create, &changes).await;
    assert!(shown.iter().all(|texts| !holds(texts, "private")));
    assert!(shown[2].is_empty(), "closed at the end");
    // With the readers of then, the first step would show them.
    let changes = [restated(&shared, (2, true), &now), closing];
    assert!(holds(&shown_steps(&create, &changes).await.0[1], "private"));

    // Only a save that knew all of that graph opens the document again.
    for knew in [true, false] {
        let mut opening = worded_save(&shared, (9, 1, 4), (root, "again"), true);
        if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut opening.payload
            && knew
        {
            batch.base_clock = now.clock.clone();
        }
        let changes = [restated(&shared, (2, false), &now), opening];
        let (shown, _) = shown_steps(&create, &changes).await;
        assert_eq!(!shown[2].is_empty(), knew);
    }
}

// The old edit comes from one holder and a newer change from another, so a late node may get the
// newer one first. That one waits for the graph of the old edit, which is joined all the same, and
// both orders end alike.
#[tokio::test]
async fn late_edit_joins() {
    let shared = shared_record(true);
    let root = shared.graph_iri.as_str();
    let create = create_event(&shared);
    let private = worded_save(&shared, (7, 1, 2), (root, "private"), false);
    let (_, _, _, (now, _)) = built_node(&create, &[&[&private]], None).await;
    let edit = restated(&shared, (2, false), &now);
    let mut later = worded_change(&shared, (8, 1, 3), (root, "later"));
    later.record.public = false;
    if let MetadataEventPayload::ApplyBatch { batch, .. } = &mut later.payload {
        batch.base_clock = now.clock.clone();
    }
    let (waiting, ..) = built_node(&create, &[&[&later]], None).await;
    assert!(waiting, "the newer change knew more than this node has");
    let mut ends = Vec::new();
    for steps in [[&[&edit][..], &[&later]], [&[&later], &[&edit]]] {
        let (waiting, row, status, graph) = built_node(&create, &steps, None).await;
        assert!(!waiting, "both changes are built");
        assert!(!row.public, "the old edit closed the document");
        assert_eq!(status.event_id, later.event_id);
        ends.push((row, graph));
    }
    assert_eq!(ends[0], ends[1]);
}
