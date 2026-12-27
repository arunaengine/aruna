//! Tests document creation: call order, conflict fences, profiles, stamped buckets and retries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::metadata::create_entry::CreateEntryOperation;

use std::sync::Arc;

use aruna_core::calls::ChildOutcome;
use aruna_core::effects::StorageEffect;
use aruna_core::events::StorageEvent;
use aruna_core::keyspaces::{
    DEDUP_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE, ID_MAPPING_KEYSPACE, JOB_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE, REALM_CONFIG_KEYSPACE, SCHEDULE_INDEX_KEYSPACE,
    VALIDATION_STATUS_KEYSPACE,
};
use aruna_core::metadata::ProfileValidationState;
use aruna_core::placement::resolve_shard_holders;
use aruna_core::storage_entries::{create_event_key, pending_projection_key};
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::structs::persistent_id::{PersistentIdStatus, persistent_id_change};
use aruna_core::structs::placement::record::{
    FIRST_GRANTABLE_HANDLE, HANDLE_RANGE_SIZE, HandleRange, PlacementBinding,
};
use aruna_core::structured_id::StructuredId;
use aruna_core::sync_checks::validate_pid_mapping;
use aruna_storage::storage::handle::{EffectReceiver, StorageHandle};
use aruna_storage::storage::memory::MemoryStorage;

use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{scan_prefix, write_value};

type Rows = Vec<(&'static str, Key, Value)>;

fn actor(realm_id: RealmId, key_byte: u8) -> Actor {
    Actor {
        node_id: iroh::SecretKey::from_bytes(&[key_byte; 32]).public(),
        user_id: aruna_core::user::id::UserId::local(Ulid::generate(), realm_id),
        realm_id,
    }
}

// Four servers at replica one: no node holds every bucket, and the holder
// accepting this low-level create is also its PID authority.
fn realm_config(actor: &Actor) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(actor.realm_id, Vec::new());
    config.seed_default_placement();
    config.strategies[0].replica_count = Some(1);
    config.ensure_node(actor.node_id, RealmNodeKind::Server);
    for seed in 20..23u8 {
        config.ensure_node(
            iroh::SecretKey::from_bytes(&[seed; 32]).public(),
            RealmNodeKind::Server,
        );
    }
    let range_id = Ulid::from_bytes([19; 16]);
    config.placement_handle_ranges.push(HandleRange {
        range_id,
        owner: actor.node_id,
        start: FIRST_GRANTABLE_HANDLE,
        end: FIRST_GRANTABLE_HANDLE + HANDLE_RANGE_SIZE,
    });
    config.placement_bindings.push(PlacementBinding {
        handle: PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap(),
        scope: PlacementScope::Realm(actor.realm_id),
        document_class: DocumentClass::JobControl,
        strategy_id: config.default_strategy_id.unwrap(),
        allocator_range_id: Some(range_id),
        allocated_by: Some(actor.node_id),
        allocated_at_ms: Some(1),
    });
    config
}

/// Mints the held-bucket structured id the driver would produce for a local
/// create against `config`, so a step-scripted create resolves a real binding
/// and a bucket the actor holds (the id the fence and placement now require).
fn held_doc_id(config: &RealmConfigDocument, actor: &Actor, group_id: GroupId, path: &str) -> Ulid {
    let normalized = MetadataRegistryRecord::normalize_document_path(path);
    let (handle, placement) =
        super::resolve_create_placement(config, actor, group_id, &normalized, false)
            .expect("test config provisions a metadata binding and a held bucket");
    super::mint_document_id(
        handle,
        &placement,
        &mut IdMint::new(0x5eed),
        1_700_000_000_000,
    )
    .expect("mint")
    .as_ulid()
}

fn config(actor: Actor, group_id: GroupId, document_id: Ulid) -> CreateDocumentConfig {
    CreateDocumentConfig {
        actor,
        group_id,
        document_id,
        document_path: "datasets/fast-create".to_string(),
        public: true,
        payload: CreateDocumentPayload::Scaffold {
            name: "Fast Create".to_string(),
            description: "Validate then append only".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
    }
}

fn validation_result(document_id: Ulid) -> IoResult {
    IoResult::Event(Box::new(Event::Metadata(MetadataEvent::ValidationResult {
        graph_iri: format!("https://w3id.org/aruna/{document_id}"),
    })))
}

/// A create in a realm where `actor` holds the bucket its minted id names.
fn held_create(seed: u8, path: &str) -> (Actor, RealmConfigDocument, CreateDocumentConfig) {
    let actor = actor(RealmId([seed; 32]), seed);
    let realm_config = realm_config(&actor);
    let group_id = GroupId::generate();
    let document_id = held_doc_id(&realm_config, &actor, group_id, path);
    let mut config = config(actor.clone(), group_id, document_id);
    config.document_path = path.to_string();
    (actor, realm_config, config)
}

fn fence_values(actor: &Actor, realm_config: &RealmConfigDocument) -> IoResult {
    let config = realm_config.to_bytes(actor).expect("realm config encodes");
    IoResult::Values(vec![None, Some(config.to_vec().into()), None])
}

/// Answers the commit's fence reads, and its persistent id fence read if it has one.
fn commit_turn(
    commit: &mut CreateCommitOperation,
    actor: &Actor,
    realm_config: &RealmConfigDocument,
) -> CommitTurn {
    let reads = commit.first().unwrap();
    let Next::Call(IoCall::Read(reads)) = reads else {
        panic!("expected the create fence read");
    };
    assert_eq!(
        reads.iter().map(|(space, _)| *space).collect::<Vec<_>>(),
        [
            EVENT_LOG_KEYSPACE,
            REALM_CONFIG_KEYSPACE,
            aruna_core::keyspaces::GROUP_DELETE_KEYSPACE,
        ]
    );
    match commit.next(fence_values(actor, realm_config))? {
        Next::Call(IoCall::Read(pid)) if pid.len() == 1 => {
            commit.next(IoResult::Values(vec![None]))
        }
        turn => Ok(turn),
    }
}

fn create_rows(
    config: CreateDocumentConfig,
    actor: &Actor,
    realm_config: &RealmConfigDocument,
) -> (CreateCommitOperation, Rows) {
    let mut create = CreateDocumentOperation::new_generated_id(config);
    create.first().expect("the content is valid");
    let mut commit = create.commit_operation();
    match commit_turn(&mut commit, actor, realm_config) {
        Ok(Next::Call(IoCall::Write(rows))) => (commit, rows),
        other => panic!("expected the create writes, got {other:?}"),
    }
}

fn row<'a>(rows: &'a Rows, key_space: &str) -> &'a (&'static str, Key, Value) {
    rows.iter()
        .find(|(space, _, _)| *space == key_space)
        .unwrap_or_else(|| panic!("missing {key_space}"))
}

fn stored_mapping(rows: &Rows) -> PersistentIdMapping {
    PersistentIdMapping::from_bytes(&row(rows, ID_MAPPING_KEYSPACE).2).expect("mapping decodes")
}

/// Checks the rows of an accepted create and returns its event.
fn assert_create_rows(rows: &Rows, document_id: Ulid, actor: &Actor) -> MetadataEventRecord {
    assert!(
        !rows
            .iter()
            .any(|(space, _, _)| *space == REALM_CONFIG_KEYSPACE)
    );
    let (_, key, value) = row(rows, EVENT_LOG_KEYSPACE);
    assert_eq!(key, &create_event_key(document_id));
    let event: MetadataEventRecord = postcard::from_bytes(value).expect("event decodes");
    assert_eq!(event.record.document_id, document_id);
    assert!(event.record.holder_node_ids.contains(&actor.node_id));
    assert!(
        event
            .record
            .holder_node_ids
            .windows(2)
            .all(|pair| pair[0].as_bytes() < pair[1].as_bytes())
    );
    assert_eq!(event.user_id, actor.user_id);
    assert_eq!(event.node_id, actor.node_id);
    assert!(matches!(
        &event.payload,
        MetadataEventPayload::Scaffold { .. }
    ));

    // The accepting node is the document's authority, so nothing is left to mint.
    let mapping = stored_mapping(rows);
    assert_eq!(mapping.status, PersistentIdStatus::Active);
    assert_eq!(mapping.job_id, None);
    assert_eq!(mapping.minted_by, Some(actor.user_id));
    assert_eq!(mapping.minted_at_ms, Some(event.occurred_at_ms));
    let change = persistent_id_change(&mapping, event.record.placement);
    assert_eq!(validate_pid_mapping(document_id, &mapping, &change), Ok(()));
    for job_space in [JOB_KEYSPACE, SCHEDULE_INDEX_KEYSPACE, DEDUP_INDEX_KEYSPACE] {
        assert!(!rows.iter().any(|(space, _, _)| *space == job_space));
    }

    let (_, marker_key, marker) = row(rows, PENDING_PROJECTION_KEYSPACE);
    assert_eq!(
        marker_key,
        &pending_projection_key(document_id, event.event_id)
    );
    assert!(marker.as_ref().is_empty());
    event
}

#[test]
fn create_runs_ordered() {
    // Validation and the registry check run outside a transaction; the commit is a child.
    let (_, _, config) = held_create(8, "datasets/fast-create");
    let document_id = config.document_id;
    let mut operation = CreateDocumentOperation::new(config);
    assert_eq!(operation.transaction(), TransactionMode::None);
    let Ok(Next::Call(IoCall::Effect(validation))) = operation.first() else {
        panic!("expected the crate validation");
    };
    let Effect::Metadata(MetadataEffect::ValidateCreateCrate { request }) = *validation else {
        panic!("expected the create crate validation");
    };
    assert_eq!(
        request.graph_iri,
        format!("https://w3id.org/aruna/{document_id}")
    );
    assert_eq!(
        request.durability,
        MetadataRequestDurability::WalAlreadyDurable
    );
    let existing = vec![(DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id))];
    assert_eq!(
        operation.next(validation_result(document_id)),
        Ok(Next::Call(IoCall::Read(existing)))
    );
    assert!(matches!(
        operation.next(IoResult::Values(vec![None])),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let created = CreateDocumentResult {
        record: MetadataRegistryRecord {
            document_id,
            ..commit_record()
        },
        event_id: Ulid::from_parts(5, 5),
    };
    let outcome = ChildOutcome::new(Ok::<_, CreateDocumentError>(created.clone()));
    assert_eq!(
        operation.next(IoResult::Child(outcome)),
        Ok(Next::Done(created))
    );
}

fn commit_record() -> MetadataRegistryRecord {
    CreateDocumentOperation::new(config(
        actor(RealmId([1; 32]), 1),
        GroupId::from_bytes([1; 16]),
        Ulid::nil(),
    ))
    .commit_operation()
    .build_record(Vec::new(), PlacementRef::NIL)
}

#[test]
fn generated_skips_check() {
    let (_, _, config) = held_create(6, "datasets/fast-create");
    let document_id = config.document_id;
    let mut operation = CreateDocumentOperation::new_generated_id(config);
    operation.first().unwrap();
    assert!(matches!(
        operation.next(validation_result(document_id)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
}

#[test]
fn existing_row_refuses() {
    let (_, _, config) = held_create(9, "datasets/fast-create");
    let document_id = config.document_id;
    let mut operation = CreateDocumentOperation::new(config);
    operation.first().unwrap();
    operation.next(validation_result(document_id)).unwrap();
    let stored = postcard::to_allocvec(&commit_record()).unwrap();
    assert_eq!(
        operation.next(IoResult::Values(vec![Some(stored.into())])),
        Err(CreateDocumentError::DocumentAlreadyExists)
    );
}

#[test]
fn commit_writes_create() {
    let (actor, realm_config, config) = held_create(12, "datasets/fast-create");
    let document_id = config.document_id;
    let (mut commit, rows) = create_rows(config, &actor, &realm_config);
    assert_eq!(commit.transaction(), TransactionMode::Write);
    let event = assert_create_rows(&rows, document_id, &actor);
    assert_eq!(
        commit.next(IoResult::Done),
        Ok(Next::Done(CreateDocumentResult {
            record: event.record,
            event_id: event.event_id,
        }))
    );
}

// Only the document's authority decides a mint, so any other node asks for it with a job.
#[test]
fn replica_requests_mint() {
    let (actor, realm_config, config) = held_create(14, "datasets/fast-create");
    let document_id = config.document_id;
    let (mut commit, rows) = create_rows(config, &actor, &realm_config);
    let event = assert_create_rows(&rows, document_id, &actor);
    let mut moved = realm_config;
    moved
        .nodes
        .retain(|node| node.node_id != actor.node_id.to_string());
    let rows = commit.pid_entries(&moved, &event).unwrap();
    let job = JobRecord::from_bytes(&row(&rows, JOB_KEYSPACE).2).expect("PID job decodes");
    assert!(matches!(
        job.payload,
        JobPayload::MintPersistentId(ref spec) if spec.document_id == document_id
    ));
    let mapping = stored_mapping(&rows);
    assert_eq!(mapping.job_id, Some(job.job_id));
    assert_eq!(mapping.status, PersistentIdStatus::Requested);
}

#[test]
fn unprofiled_status_derived() {
    // The not-profiled status reads no clock when built, so equal inputs give equal
    // operations, and the event of the commit tells it with the runner's time.
    let (actor, realm_config, config) = held_create(13, "datasets/fast-create");
    let built = CreateDocumentOperation::new_generated_id(config.clone());
    assert_eq!(built, CreateDocumentOperation::new_generated_id(config));
    let mut commit = built.commit_operation();
    commit.stamp(7);
    let Ok(Next::Call(IoCall::Write(rows))) = commit_turn(&mut commit, &actor, &realm_config)
    else {
        panic!("expected the create writes");
    };
    let stored = |rows: &Rows| {
        let mut spaces = rows.iter().map(|(space, _, _)| *space);
        spaces.any(|space| space == VALIDATION_STATUS_KEYSPACE)
    };
    assert!(!stored(&rows));
    let event: MetadataEventRecord =
        postcard::from_bytes(&row(&rows, EVENT_LOG_KEYSPACE).2).unwrap();
    let status = unprofiled_create(&event);
    assert_eq!(status.validated_at_ms, Some(7));
    assert_eq!(status.dataset_revision, event.event_id);

    // Any other verdict is stored.
    let (actor, realm_config, config) = held_create(13, "datasets/fast-create");
    let mut profiled = CreateDocumentOperation::new_generated_id(config).commit_operation();
    if let Some(status) = &mut profiled.route_profile_status {
        status.state = ProfileValidationState::Valid;
    }
    let Ok(Next::Call(IoCall::Write(rows))) = commit_turn(&mut profiled, &actor, &realm_config)
    else {
        panic!("expected the create writes");
    };
    assert!(stored(&rows));
}

#[test]
fn create_conflict_fence() {
    // A rerun after a lost conflict goes straight to the commit; its fence read replays an
    // identical accepted create and refuses a different one.
    let (actor, realm_config, config) = held_create(31, "datasets/fast-create");
    let mut winner: MetadataEventRecord = {
        let (_, rows) = create_rows(config.clone(), &actor, &realm_config);
        postcard::from_bytes(&row(&rows, EVENT_LOG_KEYSPACE).2).unwrap()
    };
    winner.event_id = Ulid::from_bytes([33; 16]);
    winner.record.establishing_event_id = winner.event_id;
    winner.record.last_event_id = winner.event_id;
    assert!(accepted_create_matches(&config, &winner));
    let mut mismatched = winner.clone();
    mismatched.payload = MetadataEventPayload::RoCrate {
        jsonld: "{}".to_string(),
    };
    assert!(!accepted_create_matches(&config, &mismatched));

    let mut rerun = CreateDocumentOperation::new_generated_id(config.clone());
    assert_eq!(rerun.on_conflict(1), AfterConflict::Rerun);
    assert!(matches!(rerun.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(
        CreateDocumentOperation::new_generated_id(config.clone()).on_conflict(4),
        AfterConflict::Fail
    );

    let accepted = |event: &MetadataEventRecord| {
        let mut commit =
            CreateDocumentOperation::new_generated_id(config.clone()).commit_operation();
        commit.first().unwrap();
        let acceptance = postcard::to_allocvec(event).unwrap();
        commit.next(IoResult::Values(vec![Some(acceptance.into()), None, None]))
    };
    assert_eq!(
        accepted(&winner),
        Ok(Next::Done(CreateDocumentResult {
            record: winner.record.clone(),
            event_id: winner.event_id,
        }))
    );
    assert_eq!(
        accepted(&mismatched),
        Err(CreateDocumentError::DocumentAlreadyExists)
    );
}

// The record and event take the runner's time and the phase source's id, so a stamp and a
// fixed source pin the whole create trace.
#[test]
fn create_source_pinned() {
    let realm_id = RealmId([43u8; 32]);
    let actor = actor(realm_id, 5);
    let document_id = Ulid::from_bytes([43; 16]);
    let mut commit =
        CreateDocumentOperation::new(config(actor, GroupId::from_bytes([0x43; 16]), document_id))
            .commit_operation();
    commit.stamp(1_700_000_000_000);
    commit.seed(0x77);

    let record = commit.build_record(Vec::new(), PlacementRef::NIL);
    assert_eq!(record.created_at_ms, 1_700_000_000_000);
    assert_eq!(record.updated_at_ms, 1_700_000_000_000);
    let event = commit.create_event_record(&record);
    let minted = IdMint::new(0x77).mint(1_700_000_000_000);
    assert_eq!(event.event_id, minted);
    assert_eq!(event.occurred_at_ms, 1_700_000_000_000);
}

#[test]
fn fresh_copy_resets() {
    let (_, _, config) = held_create(41, "datasets/fast-create");
    let document_id = config.document_id;
    let mut operation = CreateDocumentOperation::new_generated_id(config.clone());
    operation.first().unwrap();
    operation.next(validation_result(document_id)).unwrap();
    operation.conflict_recheck = true;

    let expected = CreateDocumentOperation::new_generated_id(config);
    assert_eq!(operation.fresh_copy(), expected);
}

#[test]
fn profile_create_records() {
    let (actor, realm_config, mut config) = held_create(7, "profiles/example");
    let document_id = config.document_id;
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    config.payload = CreateDocumentPayload::RoCrate {
        jsonld: serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": {"@id": graph_iri.clone()}
                },
                {
                    "@id": graph_iri,
                    "@type": ["Dataset", "http://www.w3.org/ns/dx/prof/Profile"]
                }
            ]
        })
        .to_string(),
    };
    let (_, rows) = create_rows(config, &actor, &realm_config);
    let mappings = rows
        .iter()
        .filter(|(space, _, _)| *space == ID_MAPPING_KEYSPACE)
        .map(|(_, _, value)| PersistentIdMapping::from_bytes(value).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(mappings.len(), 1);
    assert_eq!(
        mappings[0].pid,
        PersistentIdMapping::profile_pid(document_id)
    );
    assert_ne!(
        mappings[0].pid,
        MetadataRegistryRecord::graph_iri_for(document_id)
    );
}

fn profile_config(document_path: &str) -> CreateDocumentConfig {
    let realm_id = RealmId([13u8; 32]);
    let document_id = Ulid::generate();
    let mut config = config(actor(realm_id, 8), GroupId::generate(), document_id);
    config.document_path = document_path.to_string();
    config.payload = CreateDocumentPayload::RoCrate {
        jsonld: serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": {"@id": "./"}
                },
                {
                    "@id": "./",
                    "@type": ["Dataset", "http://www.w3.org/ns/dx/prof/Profile"]
                }
            ]
        })
        .to_string(),
    };
    config
}

#[test]
fn profiles_stay_inside() {
    let mut outside =
        CreateDocumentOperation::new_generated_id(profile_config("resolver-check/profile"));
    let Err(CreateDocumentError::MetadataError(MetadataError::InvalidInput(message))) =
        outside.first()
    else {
        panic!("expected the Profile path refusal");
    };
    assert!(message.contains("Profiles must be stored under profiles/"));

    let mut inside =
        CreateDocumentOperation::new_generated_id(profile_config("/profiles/example/"));
    let Ok(Next::Call(IoCall::Effect(validation))) = inside.first() else {
        panic!("expected crate validation");
    };
    assert!(matches!(
        *validation,
        Effect::Metadata(MetadataEffect::ValidateRoCrate { .. })
    ));
}

#[test]
fn stamped_bucket_held() {
    // Topic membership is the holder set, so the origin can only publish a
    // create onto a bucket it holds: the stamp must land in its held set.
    let (actor, realm_config, config) = held_create(21, "datasets/fast-create");
    let document_id = config.document_id;
    let (mut commit, _) = create_rows(config, &actor, &realm_config);
    let Ok(Next::Done(created)) = commit.next(IoResult::Done) else {
        panic!("expected the created document");
    };
    let placement = created.record.placement;
    assert_ne!(placement, PlacementRef::NIL);
    assert!(resolve_shard_holders(&realm_config, &placement).contains(&actor.node_id));
    // The stamped placement bucket is exactly the bucket carried in the id.
    let id = MetaResourceId::from_bytes(document_id.to_bytes()).expect("structured id");
    assert_eq!(u32::from(id.bucket().get()), placement.shard);
}

#[test]
fn rejects_unstructured_id() {
    // An unstructured document id (reserved handle 0) must hard-error at the
    // placement/routing boundary, never be silently treated as absent.
    let realm_id = RealmId([44u8; 32]);
    let actor = actor(realm_id, 3);
    let group_id = GroupId::generate();
    let realm_config = realm_config(&actor);
    // random == 1 packs handle 0 (bits 60..79): a plain, unstructured ULID.
    let document_id = Ulid::from_parts(1_700_000_000_000, 1);
    assert!(MetaResourceId::from_bytes(document_id.to_bytes()).is_err());
    let commit = CreateDocumentOperation::new_generated_id(config(actor, group_id, document_id))
        .commit_operation();
    assert!(matches!(
        commit.placement_from_id(Some(&realm_config)),
        Err(CreateDocumentError::PlacementBindingUnavailable(_))
    ));
}

#[test]
fn validation_rejects_append() {
    let document_id = Ulid::generate();
    let mut operation = CreateDocumentOperation::new(config(
        actor(RealmId([13u8; 32]), 8),
        GroupId::generate(),
        document_id,
    ));
    operation.first().unwrap();
    let rejected = Event::Metadata(MetadataEvent::Error {
        graph_iri: Some(format!("https://w3id.org/aruna/{document_id}")),
        error: MetadataError::InvalidInput("invalid RO-Crate".to_string()),
    });
    assert_eq!(
        operation.next(IoResult::Event(Box::new(rejected))),
        Err(CreateDocumentError::MetadataError(
            MetadataError::InvalidInput("invalid RO-Crate".to_string())
        ))
    );
}

#[test]
fn errors_map() {
    assert_eq!(
        CreateDocumentError::from(IoError::Storage(StorageError::WriteError("boom".into()))),
        CreateDocumentError::StorageError(StorageError::WriteError("boom".into()))
    );
    assert!(CreateDocumentOperation::is_conflict(
        &CreateDocumentError::from(IoError::Conflict)
    ));
    assert_eq!(
        CreateDocumentError::from(IoError::Aborted),
        CreateDocumentError::Io(IoError::Aborted)
    );
    let (actor, realm_config, config) = held_create(10, "datasets/fast-create");
    let (mut commit, _) = create_rows(config, &actor, &realm_config);
    assert!(matches!(
        commit.next(IoResult::Values(Vec::new())),
        Err(CreateDocumentError::Io(IoError::Unexpected { .. }))
    ));
}

// Answers each storage effect of the create flow; the first `conflict_commits` commits
// fail with a conflict and the rest succeed. Only the realm config read finds a row.
fn scripted_conflict_actor(
    receiver: EffectReceiver,
    conflict_commits: u32,
    realm_config: Vec<u8>,
) -> std::thread::JoinHandle<u32> {
    std::thread::spawn(move || {
        let mut starts = 0u32;
        let mut commits = 0u32;
        while let Ok((effect, response_tx, _span, _at, _guard)) = receiver.recv() {
            let event = match effect {
                StorageEffect::StartTransaction { .. } => {
                    starts += 1;
                    StorageEvent::TransactionStarted {
                        txn_id: Ulid::from_parts(u64::from(starts), 1),
                    }
                }
                StorageEffect::Read { key, .. } => StorageEvent::ReadResult { key, value: None },
                StorageEffect::BatchRead { reads, .. } => StorageEvent::BatchReadResult {
                    values: reads
                        .into_iter()
                        .map(|(key_space, key)| {
                            let found = (key_space == REALM_CONFIG_KEYSPACE)
                                .then(|| realm_config.clone().into());
                            (key, found)
                        })
                        .collect(),
                },
                StorageEffect::BatchWrite { .. } => StorageEvent::BatchWriteResult {
                    entries: Vec::new(),
                },
                StorageEffect::CommitTransaction { txn_id } => {
                    commits += 1;
                    if commits <= conflict_commits {
                        StorageEvent::Error {
                            error: StorageError::TransactionConflict,
                        }
                    } else {
                        StorageEvent::TransactionCommitted {
                            txn_id,
                            sequence: 1,
                        }
                    }
                }
                StorageEffect::AbortTransaction { txn_id } => {
                    StorageEvent::TransactionAborted { txn_id }
                }
                StorageEffect::Write { key, .. } => StorageEvent::WriteResult { key },
                other => panic!("unexpected storage effect: {other:?}"),
            };
            response_tx.send(event);
        }
        starts
    })
}

fn conflict_test_context(storage: StorageHandle, temp: &std::path::Path) -> Arc<DriverContext> {
    let node_id = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let metadata_storage = MemoryStorage::open();
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        temp.join("meta"),
        node_id,
        None,
        metadata_storage.clone(),
        aruna_rdf_graph::GraphOptions::default(),
    )
    .unwrap();
    metadata_storage.install_metadata_indexes(temp.join("meta"));
    Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: Some(graph_handle),
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    })
}

// Real timers: the scripted storage runs on an OS thread, so a paused clock
// would auto-advance the storage request timeout before it can respond.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_recovers_conflict() {
    // A commit conflict on the first drive is retried; the fresh transaction
    // then commits, so the wrapper returns Ok.
    let temp = tempfile::tempdir().unwrap();
    let (storage, receivers) = StorageHandle::new();

    let realm_id = RealmId([61u8; 32]);
    let actor = actor(realm_id, 9);
    let group_id = GroupId::generate();
    let realm_config = realm_config(&actor);
    let document_id = held_doc_id(&realm_config, &actor, group_id, "datasets/fast-create");
    let config_bytes = realm_config.to_bytes(&actor).expect("realm config encodes");
    let actor_thread = scripted_conflict_actor(receivers.foreground, 1, config_bytes);
    let context = conflict_test_context(storage, temp.path());

    let operation = CreateDocumentOperation::new_generated_id(config(actor, group_id, document_id));
    let result = drive(
        CreateEntryOperation::new(
            operation,
            context.net_handle.as_ref().map(|net| net.node_id()),
        ),
        &context,
    )
    .await;
    assert!(result.is_ok(), "retry recovers conflict: {result:?}");

    drop(context);
    let starts = actor_thread.join().unwrap();
    assert_eq!(starts, 2, "the lost commit and the rerun each open one txn");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_exhausts_conflict() {
    // Every commit conflicts, so the wrapper exhausts its retries and returns
    // the conflict; each attempt opens one txn.
    let temp = tempfile::tempdir().unwrap();
    let (storage, receivers) = StorageHandle::new();

    let realm_id = RealmId([62u8; 32]);
    let actor = actor(realm_id, 9);
    let group_id = GroupId::generate();
    let realm_config = realm_config(&actor);
    let document_id = held_doc_id(&realm_config, &actor, group_id, "datasets/fast-create");
    let config_bytes = realm_config.to_bytes(&actor).expect("realm config encodes");
    let actor_thread = scripted_conflict_actor(receivers.foreground, u32::MAX, config_bytes);
    let context = conflict_test_context(storage, temp.path());

    let operation = CreateDocumentOperation::new_generated_id(config(actor, group_id, document_id));
    let result = drive(
        CreateEntryOperation::new(
            operation,
            context.net_handle.as_ref().map(|net| net.node_id()),
        ),
        &context,
    )
    .await;
    assert!(matches!(
        result,
        Err(CreateDocumentError::StorageError(
            StorageError::TransactionConflict
        ))
    ));

    drop(context);
    let starts = actor_thread.join().unwrap();
    assert_eq!(starts, 4, "four attempts each open one txn");
}

#[test]
fn content_read_late() {
    // A create that is refused while it waits never pays for reading its content.
    let (_, _, mut config) = held_create(51, "datasets/fast-create");
    config.payload = CreateDocumentPayload::RoCrate {
        jsonld: serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": {"@id": "./"}
                },
                {"@id": "./", "@type": "Dataset"}
            ]
        })
        .to_string(),
    };
    let mut operation = CreateDocumentOperation::new(config.clone());
    assert_eq!(operation.route_profile_status, None);
    operation.first().unwrap();
    let unprofiled = Some(not_profiled_status(config.document_id));
    assert_eq!(operation.route_profile_status, unprofiled);
    // A fresh operation that starts with the rerun after a lost conflict reads it as well.
    let mut retry = CreateDocumentOperation::new(config);
    assert_eq!(retry.on_conflict(1), AfterConflict::Rerun);
    retry.first().unwrap();
    assert_eq!(retry.route_profile_status, unprofiled);
}

// The clock is paused only while creates wait, as none of them reaches the storage thread then.
#[tokio::test]
async fn refused_create_unstored() {
    const ROWS: [&str; 3] = [
        DOCUMENT_INDEX_KEYSPACE,
        EVENT_LOG_KEYSPACE,
        PENDING_PROJECTION_KEYSPACE,
    ];
    let temp = tempfile::tempdir().unwrap();
    let context = conflict_test_context(MemoryStorage::open(), temp.path());
    let (actor, realm_config, config) = held_create(52, "datasets/fast-create");
    let bytes = realm_config.to_bytes(&actor).unwrap();
    let key = actor.realm_id.as_bytes().to_vec();
    let storage = &context.storage_handle;
    write_value(storage, REALM_CONFIG_KEYSPACE, key, bytes).await;
    let graph = context.graph_handle.clone().unwrap();
    let built = |lag_ms| graph.run(MetadataEffect::CreatesBuilt { count: 1, lag_ms });
    built(60_000).await;
    let create = || {
        let mut create = CreateDocumentOperation::new_generated_id(config.clone());
        create.refusable = true;
        CreateEntryOperation::new(create, Some(actor.node_id))
    };
    let wait = || {
        graph.run(MetadataEffect::AwaitCreate {
            forwarded: false,
            refusable: true,
        })
    };

    tokio::time::pause();
    let ahead = futures_util::future::join_all((0..10).map(|_| wait()));
    let (_, refused) = tokio::join!(ahead, drive(create(), &context));
    tokio::time::resume();
    let busy = CreateDocumentError::MetadataError(MetadataError::NodeBusy);
    assert_eq!(refused, Err(busy));
    for space in ROWS {
        assert!(scan_prefix(storage, space, &[]).await.is_empty(), "{space}");
    }

    // The same create, sent again once the node keeps up, is stored once.
    built(0).await;
    let created = drive(create(), &context).await.unwrap();
    assert_eq!(created.record.document_id, config.document_id);
    for space in [EVENT_LOG_KEYSPACE, PENDING_PROJECTION_KEYSPACE] {
        assert_eq!(scan_prefix(storage, space, &[]).await.len(), 1, "{space}");
    }
}

#[tokio::test(start_paused = true)]
async fn dropped_create_skipped() {
    // A caller that closes its connection drops its create, which then uses up no turn.
    let temp = tempfile::tempdir().unwrap();
    let context = conflict_test_context(MemoryStorage::open(), temp.path());
    let graph = context.graph_handle.clone().unwrap();
    let built = |lag_ms| graph.run(MetadataEffect::CreatesBuilt { count: 1, lag_ms });
    let wait = || {
        graph.run(MetadataEffect::AwaitCreate {
            forwarded: false,
            refusable: true,
        })
    };
    assert_eq!(wait().await, MetadataEvent::CreateNoted);
    built(60_000).await;
    let (_, _, config) = held_create(53, "datasets/fast-create");
    let entry = CreateEntryOperation::new(CreateDocumentOperation::new_generated_id(config), None);
    let mut dropped = Box::pin(drive(entry, &context));
    assert!(futures_util::poll!(&mut dropped).is_pending());
    let mut next = Box::pin(wait());
    assert!(futures_util::poll!(&mut next).is_pending());
    drop(dropped);
    // This batch lets exactly one create go on.
    built(500).await;
    let answer = futures_util::poll!(&mut next);
    assert_eq!(answer, std::task::Poll::Ready(MetadataEvent::CreateNoted));
}
