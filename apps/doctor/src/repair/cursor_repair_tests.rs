//! Tests the cursor repair checks: dry runs, store locks, actor refusals and malformed metadata.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::merge::tests::merge;
use crate::tests::fixtures::{built_kinds, open_database, open_graphs, open_sync, write_old_node};
use aruna_core::keyspaces::GRAPH_SPACE_PREFIX;
use aruna_core::metadata::{MetadataBatch, MetadataBatchSource, MetadataEventPayload};
use aruna_core::testing::batch_payload;
use commonstorage::{ErrorKind, KeyspaceOptions};
use craqle::{
    AllowAllAuthorizer, CraqleIrokleOptions, CraqleNode, CraqleOptions, CraqleRequestDurability,
    CreateCrateRequest, EncodedTerm, GraphPolicy, MaterializedQuadChange, SearchStorage,
    SharedStore,
};
use irokle::{DatabaseStorage, Ed25519Signer, Irokle, PeerId};
use std::collections::BTreeSet;
use tempfile::{TempDir, tempdir};

const GRAPH: &str = "https://w3id.org/aruna/0000000000000000000000001A";
const REPLICA_SEED: u8 = 9;
const NODE_SECRET: [u8; 32] = [21; 32];
const OTHER_SECRET: [u8; 32] = [31; 32];
const DEVICE_ACTOR: [u8; 32] = [88; 32];
const EVENT_ONE: Ulid = Ulid(101);
const EVENT_TWO: Ulid = Ulid(102);

fn document() -> Ulid {
    MetadataRegistryRecord::graph_document(GRAPH).unwrap()
}

/// Logs one event of the document, as every holder keeps it in its event log.
fn log_event(
    db: &Database,
    event_id: Ulid,
    node_id: iroh::PublicKey,
    payload: MetadataEventPayload,
) {
    use aruna_core::structs::placement::record::PlacementRef;
    let realm_id = aruna_core::structs::identity::realm::RealmId([3u8; 32]);
    let event = MetadataEventRecord {
        event_id,
        record: MetadataRegistryRecord {
            realm_id,
            group_id: Ulid(1),
            document_id: document(),
            document_path: "datasets/repair".into(),
            graph_iri: GRAPH.to_string(),
            public: false,
            permission_path: String::new(),
            placement: PlacementRef::NIL,
            holder_node_ids: vec![node_id],
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: event_id,
            last_event_id: event_id,
        },
        user_id: aruna_core::user::id::UserId::nil(realm_id),
        node_id,
        payload,
        occurred_at_ms: 1,
    };
    let (_, key, value) = aruna_core::storage_entries::create_event_entry(&event).unwrap();
    let log = db.keyspace(EVENT_LOG_KEYSPACE, KeyspaceOptions::default());
    log.unwrap().insert(key, value).unwrap();
}

/// One local, unpublished data entity written as `actor`.
fn patch_local(node: &CraqleNode, actor: [u8; 32]) {
    let entity = craqle::CreateEntityRequest {
        graph: GraphId::new(GRAPH),
        entity_id: "local.csv".to_string(),
        entity_type: "File".to_string(),
        name: "local".to_string(),
        additional_triples: Vec::new(),
    };
    let request = craqle::PatchEntityRequest {
        entity,
        replaced_predicates: Vec::new(),
    };
    let durability = CraqleRequestDurability::WalAlreadyDurable;
    let actor = Some(craqle::ActorId::from_bytes(actor));
    node.patch_data_with(&AllowAllAuthorizer, request, durability, actor)
        .unwrap();
}

fn other_node() -> iroh::PublicKey {
    iroh::SecretKey::from_bytes(&OTHER_SECRET).public()
}

/// The document actor another node starts at `EVENT_TWO`.
fn other_actor() -> [u8; 32] {
    MetadataActor::next(None, document(), other_node(), EVENT_TWO)
        .unwrap()
        .actor
}

/// The Craqle actor Aruna writes local metadata with: the id of the node holding `NODE_SECRET`.
fn node_writer() -> craqle::ActorId {
    let node_id = iroh::SecretKey::from_bytes(&NODE_SECRET).public();
    craqle::ActorId::from_bytes(*node_id.as_bytes())
}

/// Stores the node identity Aruna keeps beside the Craqle and sync stores.
fn store_identity(path: &Path) {
    use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
    use aruna_core::structs::identity::node_state::{
        BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
    };
    let realm = aruna_core::structs::identity::realm::RealmId([3u8; 32]);
    let state = PersistedNodeState {
        boot_origin: BootOrigin::Onboarded,
        status: PersistedNodeStatus::PendingOnboarding,
        realm_id: realm,
        net_secret_key: NODE_SECRET,
        onboarding_phase: None,
        onboarding_sync_ticket: None,
        identity: PersistedNodeIdentity::User {
            owner: aruna_core::user::id::UserId::nil(realm),
        },
    };
    let value = postcard::to_allocvec(&state).unwrap();
    super::super::tests::write(path, NODE_STATE_KEYSPACE, vec![(NODE_STATE_KEY, value)]);
}

/// One `replaced_replica` scenario; the default is a safe repair of Aruna-style content.
#[derive(Default)]
struct Setup {
    /// One signer mints both geneses.
    shared_signer: bool,
    /// The first genesis carries a published crate the replica applies.
    first_writes: bool,
    /// The replica publishes once more and applies it before any reconcile.
    own_write: bool,
    /// The replica's local content is written by an actor that is not this node.
    stranger_writes: bool,
    /// The replica's graph only has a local policy, so Craqle wrote no separate clock key.
    policy_only: bool,
    /// The storage root has no node database with an identity.
    without_identity: bool,
    /// The replica's content comes from a materialized event and another node's first batch.
    aruna_writers: bool,
    /// The replica merged a batch whose actor a device chose.
    device_writer: bool,
}

fn signed(seed: u8) -> Irokle {
    Irokle::builder()
        .with_signer(Ed25519Signer::from_bytes(&[seed; 32]))
        .build()
        .unwrap()
}

fn replica_irokle(path: &Path) -> Irokle<DatabaseStorage> {
    Irokle::builder()
        .with_signer(Ed25519Signer::from_bytes(&[REPLICA_SEED; 32]))
        .with_storage(open_sync(&open_database(path)))
        .build()
        .unwrap()
}

fn member<S: Storage>(database: &Database, irokle: &Irokle<S>, peers: &[PeerId]) -> CraqleNode {
    let sync = CraqleIrokleOptions::new().with_initial_peers(peers.iter().copied());
    let options = CraqleOptions::new()
        .with_search_storage(SearchStorage::Memory)
        .with_irokle(irokle.clone(), sync);
    let shared = SharedStore {
        database: database.clone(),
        prefix: GRAPH_SPACE_PREFIX,
        search_folder: Path::new(""),
    };
    CraqleNode::open_shared(shared, options).unwrap()
}

fn push<A: Storage, B: Storage>(from: &Irokle<A>, to: &Irokle<B>, topic: TopicId) {
    let summary = to.sync_summary(topic).unwrap();
    let data = from.plan_sync_data(to.peer_id(), &summary).unwrap();
    let ack = to.receive_sync_data_from(from.peer_id(), data).unwrap();
    let _ = from.apply_sync_ack(&ack.0);
}

fn policy() -> GraphPolicy {
    GraphPolicy {
        public: true,
        permission_paths: vec!["/t/x".to_string()],
    }
}

fn create(node: &CraqleNode, name: &str, durability: CraqleRequestDurability) {
    let request = CreateCrateRequest::new(
        GraphId::new(GRAPH),
        name,
        "description",
        "2025-01-01",
        None,
        policy(),
    );
    node.create_crate_with_durability(&AllowAllAuthorizer, request, durability)
        .unwrap();
}

fn scaffold() -> MetadataEventPayload {
    MetadataEventPayload::Scaffold {
        name: "first".to_string(),
        description: "description".to_string(),
        date_published: "2025-01-01".to_string(),
        license: None,
    }
}

/// A batch a device planned under an actor it chose itself.
fn device_batch() -> MetadataEventPayload {
    let source = MetadataBatchSource::UpsertDataEntity {
        jsonld: "{}".to_string(),
    };
    MetadataEventPayload::ApplyBatch {
        batch: MetadataBatch {
            graph_iri: GRAPH.to_string(),
            actor: DEVICE_ACTOR,
            counter: 1,
            base_clock: VectorClock::new(),
            ops: Vec::new(),
            timestamp_millis: 0,
        },
        authored: source,
    }
}

/// The replica's unpublished local crate, written as `actor`.
fn create_local(node: &CraqleNode, actor: craqle::ActorId) {
    let request = CreateCrateRequest::new(
        GraphId::new(GRAPH),
        "first",
        "description",
        "2025-01-01",
        None,
        policy(),
    );
    let durability = CraqleRequestDurability::WalAlreadyDurable;
    node.create_crate_with_durability_as(&AllowAllAuthorizer, request, durability, Some(actor))
        .unwrap();
}

/// A stopped replica whose cursor names a genesis minted by seed 1, while its sync store now
/// holds a second genesis for the same graph topic, shaped by `setup`.
fn replaced_replica(setup: Setup) -> (TempDir, CursorRepair) {
    let temp = tempdir().unwrap();
    if !setup.without_identity {
        store_identity(temp.path());
    }
    let second_seed = if setup.shared_signer { 1 } else { 2 };
    let (first, second) = (signed(1), signed(second_seed));
    let replica_sync = replica_irokle(temp.path());
    let replica_id = replica_sync.peer_id();
    let other = signed(8).peer_id();
    let first_node = member(&Database::memory(), &first, &[replica_id]);
    let second_node = member(&Database::memory(), &second, &[replica_id, other]);
    let replica = member(
        replica_sync.storage().database(),
        &replica_sync,
        &[first.peer_id()],
    );
    let graph = GraphId::new(GRAPH);
    if setup.first_writes {
        create(&first_node, "first", CraqleRequestDurability::Durable);
    } else {
        let writer = if setup.stranger_writes {
            craqle::ActorId::from_bytes([77; 32])
        } else {
            node_writer()
        };
        if setup.aruna_writers {
            let writer = deterministic_materialization_actor(EVENT_ONE);
            create_local(&replica, craqle::ActorId::from_bytes(writer));
            patch_local(&replica, other_actor());
            let node = iroh::SecretKey::from_bytes(&NODE_SECRET).public();
            log_event(
                replica_sync.storage().database(),
                EVENT_ONE,
                node,
                scaffold(),
            );
            let upsert = batch_payload(MetadataBatchSource::UpsertDataEntity {
                jsonld: "{}".to_string(),
            });
            log_event(
                replica_sync.storage().database(),
                EVENT_TWO,
                other_node(),
                upsert,
            );
        } else if setup.device_writer {
            create_local(&replica, node_writer());
            patch_local(&replica, DEVICE_ACTOR);
            log_event(
                replica_sync.storage().database(),
                EVENT_TWO,
                other_node(),
                device_batch(),
            );
        } else if setup.policy_only {
            let write = craqle::PolicyWrite {
                graph: &graph,
                policy: policy(),
                durability: CraqleRequestDurability::WalAlreadyDurable,
            };
            replica.set_policy_with(&AllowAllAuthorizer, write).unwrap();
        } else {
            create_local(&replica, writer);
        }
        first_node
            .mint_irokle_topic(&graph, BTreeSet::from([replica_id]))
            .unwrap();
        first_node
            .set_graph_policy(&AllowAllAuthorizer, &graph, policy())
            .unwrap();
    }
    create(&second_node, "second", CraqleRequestDurability::Durable);
    second_node
        .add_data_entity(
            &AllowAllAuthorizer,
            &graph,
            "later.csv",
            "File",
            "on second",
        )
        .unwrap();
    let topic = first_node
        .irokle_topic_id(&GraphId::new(GRAPH))
        .unwrap()
        .unwrap();
    push(&first, &replica_sync, topic);
    replica.reconcile_irokle().unwrap();
    if setup.own_write {
        replica
            .add_data_entity(&AllowAllAuthorizer, &graph, "own.csv", "File", "own")
            .unwrap();
    }
    replica_sync.storage().reset_topic(&topic).unwrap();
    push(&second, &replica_sync, topic);
    let request = dry_request(temp.path());
    (temp, request)
}

fn dry_request(path: &Path) -> CursorRepair {
    CursorRepair {
        database_path: path.display().to_string(),
        graph: GRAPH.to_string(),
        apply: false,
    }
}

/// A stopped replica whose topic was reset and rejoined under the same genesis.
fn rejoined_replica() -> (TempDir, CursorRepair) {
    let temp = tempdir().unwrap();
    store_identity(temp.path());
    let first = signed(1);
    let replica_sync = replica_irokle(temp.path());
    let first_node = member(&Database::memory(), &first, &[replica_sync.peer_id()]);
    let replica = member(
        replica_sync.storage().database(),
        &replica_sync,
        &[first.peer_id()],
    );
    create(&first_node, "first", CraqleRequestDurability::Durable);
    let topic = first_node
        .irokle_topic_id(&GraphId::new(GRAPH))
        .unwrap()
        .unwrap();
    push(&first, &replica_sync, topic);
    replica.reconcile_irokle().unwrap();
    replica_sync.storage().reset_topic(&topic).unwrap();
    push(&first, &replica_sync, topic);
    let request = dry_request(temp.path());
    (temp, request)
}

/// A reset under the same genesis can rejoin truncated history, so it is refused outright.
#[test]
fn refuses_same_genesis() {
    let (_temp, request) = rejoined_replica();
    let error = repair_output(&request).unwrap_err();
    assert!(
        matches!(&error, ExplorerError::Refused(reason) if reason.contains("same genesis")),
        "{error}"
    );
}

#[test]
fn dry_run_reports() {
    let (_temp, request) = replaced_replica(Setup::default());
    let output = repair_output(&request).unwrap();
    assert_ne!(output.stale.genesis, output.current.genesis);
    // The local unpublished writes are listed but belong to no topic actor.
    assert!(!output.stale.actors.is_empty() && !output.applied_actors.is_empty());
    assert!(output.overlap.is_empty() && !output.applied);
    let again = repair_output(&request).unwrap();
    assert_eq!(again.old_cursor_digest, output.old_cursor_digest);
}

/// Every key and value of the node database, read without starting a node.
fn store_state(path: &Path) -> BTreeMap<(String, Vec<u8>), Vec<u8>> {
    let mut state = BTreeMap::new();
    let db = open_database(path);
    for name in db.keyspace_names().unwrap() {
        let keyspace = db.keyspace(&name, KeyspaceOptions::default()).unwrap();
        for guard in keyspace.iter() {
            let (key, value) = guard.into_inner().unwrap();
            state.insert((name.clone(), key.to_vec()), value.to_vec());
        }
    }
    state
}

/// A dry run starts no node, so it rebuilds, repairs or settles nothing.
#[test]
fn dry_run_untouched() {
    let (temp, request) = replaced_replica(Setup {
        aruna_writers: true,
        ..Setup::default()
    });
    let before = store_state(temp.path());
    repair_output(&request).unwrap();
    assert_eq!(store_state(temp.path()), before);
    assert!(!temp.path().join("craqle").join("search").exists());
}

/// The database stays locked from validation through the write, so nothing changes between.
#[test]
fn holds_store_lock() {
    let (temp, mut request) = replaced_replica(Setup::default());
    let node = temp.path().to_path_buf();
    let locked = std::rc::Rc::new(std::cell::Cell::new(false));
    let seen = locked.clone();
    BEFORE_WRITE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            let refused = Database::open_existing(&node, OpenOptions::new()).err();
            seen.set(refused.is_some_and(|error| error.kind() == ErrorKind::Locked));
        }));
    });
    request.apply = true;
    assert!(repair_output(&request).unwrap().applied);
    assert!(locked.get());
}

/// One signer minted both geneses, so its sequences collide and the cursor stays.
#[test]
fn refuses_shared_actor() {
    let (_temp, mut request) = replaced_replica(Setup {
        shared_signer: true,
        first_writes: true,
        ..Setup::default()
    });
    let output = repair_output(&request).unwrap();
    let [overlap] = output.overlap.as_slice() else {
        panic!("expected one shared actor, got {:?}", output.overlap);
    };
    assert!(overlap.stale_cursor > 0 && overlap.current > 0);
    request.apply = true;
    let error = repair_output(&request).unwrap_err();
    assert!(matches!(error, ExplorerError::Refused(_)));
    request.apply = false;
    let after = repair_output(&request).unwrap();
    assert_eq!(after.old_cursor_digest, output.old_cursor_digest);
}

/// The graph applied an old-genesis actor that has not published on the current genesis
/// yet; its later records there would reuse those sequences, so the cursor stays.
#[test]
fn refuses_applied_actor() {
    let (_temp, mut request) = replaced_replica(Setup {
        first_writes: true,
        ..Setup::default()
    });
    let output = repair_output(&request).unwrap();
    let [overlap] = output.overlap.as_slice() else {
        panic!("expected one applied actor, got {:?}", output.overlap);
    };
    assert!(overlap.stale_cursor > 0 && overlap.applied > 0 && overlap.current == 0);
    let applied = output.applied_actors.get(&overlap.actor);
    assert_eq!(applied.map(|actor| actor.sequence), Some(overlap.applied));
    request.apply = true;
    let error = repair_output(&request).unwrap_err();
    assert!(matches!(error, ExplorerError::Refused(_)));
    request.apply = false;
    let after = repair_output(&request).unwrap();
    assert_eq!(after.old_cursor_digest, output.old_cursor_digest);
}

/// The replica applied its own record before the cursor took it, then rejoined a genesis it
/// has not published on; its actor is in neither clock but its sequences would restart.
#[test]
fn refuses_member_actor() {
    let (_temp, mut request) = replaced_replica(Setup {
        own_write: true,
        ..Setup::default()
    });
    let output = repair_output(&request).unwrap();
    let [overlap] = output.overlap.as_slice() else {
        panic!("expected the replica's actor, got {:?}", output.overlap);
    };
    assert!(overlap.applied > 0 && overlap.stale_cursor == 0 && overlap.current == 0);
    let applied = output.applied_actors.get(&overlap.actor);
    assert_eq!(applied.map(|actor| actor.sequence), Some(overlap.applied));
    request.apply = true;
    let error = repair_output(&request).unwrap_err();
    assert!(matches!(error, ExplorerError::Refused(_)));
}

/// Local content written by an actor that is not this node could be an old peer's record
/// a crash left applied but unconsumed; only this node's own writer is exempt.
#[test]
fn refuses_unknown_actor() {
    let (_temp, mut request) = replaced_replica(Setup {
        stranger_writes: true,
        ..Setup::default()
    });
    let output = repair_output(&request).unwrap();
    let stranger = hex::encode([77; 32]);
    let [overlap] = output.overlap.as_slice() else {
        panic!("expected the stranger, got {:?}", output.overlap);
    };
    assert_eq!(overlap.actor, stranger);
    assert!(overlap.applied > 0 && overlap.stale_cursor == 0 && overlap.current == 0);
    assert_eq!(output.applied_actors[&stranger].origin, "unidentified");
    request.apply = true;
    let error = repair_output(&request).unwrap_err();
    assert!(matches!(error, ExplorerError::Refused(_)));
}

/// A graph that never had a data mutation keeps its clock in the graph metadata.
#[test]
fn reads_metadata_clock() {
    let (_temp, mut request) = replaced_replica(Setup {
        policy_only: true,
        ..Setup::default()
    });
    let output = repair_output(&request).unwrap();
    assert!(output.overlap.is_empty() && output.applied_actors.is_empty());
    request.apply = true;
    assert!(repair_output(&request).unwrap().applied);
}

/// A metadata record that is cut short or carries extra bytes is malformed, not a clock.
#[test]
fn rejects_malformed_metadata() {
    let mut clock = VectorClock::new();
    clock.0.insert(craqle::ActorId::from_bytes([5; 32]), 3);
    let meta = GraphMeta {
        policy: policy(),
        policy_tag: PolicyTag::GENESIS,
        clock: clock.clone(),
        irokle_topic: Some([1; 32]),
        rocrate_context: None,
        rocrate_license: Some("license".to_string()),
        rocrate_license_digest: None,
        context_tag: ContextTag {
            counter: 2,
            actor: craqle::ActorId::from_bytes([6; 32]),
        },
    };
    let bytes = postcard::to_allocvec(&meta).unwrap();
    assert_eq!(graph_meta(&bytes).unwrap().clock, clock);
    let longer = [bytes.as_slice(), &[0]].concat();
    for malformed in [&bytes[..bytes.len() - 1], longer.as_slice()] {
        let error = graph_meta(malformed).err().unwrap();
        assert!(matches!(error, ExplorerError::Decode(_)), "{error}");
    }
}

/// Adds or deletes one quad for each of `places` in one change.
fn change_quads(node: &CraqleNode, places: std::ops::Range<u32>, adds: bool) {
    let graph = GraphId::new(GRAPH);
    let term = |text: String| EncodedTerm(format!("<urn:{text}>"));
    let changes = places.map(|place| {
        let graph = graph.clone();
        let (subject, predicate) = (term("s".to_string()), term("p".to_string()));
        let object = term(place.to_string());
        match adds {
            true => MaterializedQuadChange::Insert {
                graph,
                subject,
                predicate,
                object,
            },
            false => MaterializedQuadChange::Delete {
                graph,
                subject,
                predicate,
                object,
            },
        }
    });
    let changes = changes.collect();
    node.apply_changes(&AllowAllAuthorizer, &graph, changes)
        .unwrap();
}

/// The clock is the one Craqle reads while a graph grows out of its one row and back into it.
#[test]
fn reads_both_forms() {
    let temp = tempdir().unwrap();
    let db = open_database(temp.path());
    let node = open_graphs(&db, &temp.path().join("craqle"));
    let graph = GraphId::new(GRAPH);
    assert!(applied_dots(&db, &graph).unwrap().is_none());
    let rows = db.keyspace(CRAQLE_ROWS_KEYSPACE, KeyspaceOptions::default());
    let rows = rows.unwrap();
    for (places, adds, in_row) in [
        (0..3, true, true),
        (3..200, true, false),
        (1..200, false, true),
    ] {
        change_quads(&node, places, adds);
        assert_eq!(!rows.is_empty().unwrap(), in_row);
        let clock = node.vector_clock(&graph).unwrap();
        assert!(!clock.0.is_empty());
        assert_eq!(applied_dots(&db, &graph).unwrap(), Some(clock));
    }
}

/// A graph row that was cut, has more bytes or comes from a later release is no graph.
#[test]
fn rejects_damaged_rows() {
    let temp = tempdir().unwrap();
    let db = open_database(temp.path());
    change_quads(&open_graphs(&db, &temp.path().join("craqle")), 0..3, true);
    let rows = db.keyspace(CRAQLE_ROWS_KEYSPACE, KeyspaceOptions::default());
    let (_, row) = rows.unwrap().iter().next().unwrap().into_inner().unwrap();
    assert_eq!(GraphRow::decode(&row).unwrap().quads.len(), 3);
    let longer = [&row[..], &[0]].concat();
    let later = [&[ROW_FORMAT + 1], &row[1..]].concat();
    let cut = (0..row.len()).map(|length| &row[..length]);
    for damaged in cut.chain([longer.as_slice(), later.as_slice()]) {
        let error = GraphRow::decode(damaged).err().unwrap();
        assert!(matches!(error, ExplorerError::Decode(_)), "{error}");
    }
}

/// Every path below `path`, so a refused dry run can be shown to have created nothing.
fn files(path: &Path) -> BTreeSet<std::path::PathBuf> {
    let mut found = BTreeSet::new();
    let mut pending = vec![path.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap().path();
            if entry.is_dir() {
                pending.push(entry.clone());
            }
            found.insert(entry);
        }
    }
    found
}

/// A root that is not an existing database is refused before anything opens it, so a dry run
/// creates no database there. A node without an identity, and one without graphs, keep their rows.
#[test]
fn refuses_missing_stores() {
    let empty = tempdir().unwrap();
    assert!(repair_output(&dry_request(empty.path())).is_err());
    assert!(files(empty.path()).is_empty());

    let (temp, request) = replaced_replica(Setup {
        without_identity: true,
        ..Setup::default()
    });
    let before = store_state(temp.path());
    let error = repair_output(&request).unwrap_err();
    assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
    assert_eq!(store_state(temp.path()), before);

    let bare = tempdir().unwrap();
    store_identity(bare.path());
    let before = store_state(bare.path());
    let error = repair_output(&dry_request(bare.path())).unwrap_err();
    assert!(matches!(error, ExplorerError::Refused(_)), "{error}");
    assert_eq!(store_state(bare.path()), before);
}

/// Only an Aruna metadata graph IRI in its canonical form names a document to inspect.
#[test]
fn refuses_foreign_graph() {
    let (_temp, mut request) = replaced_replica(Setup::default());
    for graph in [
        "urn:test:doctor-repair-cursor",
        "https://w3id.org/aruna/0000000000000000000000001a",
    ] {
        request.graph = graph.to_string();
        let error = repair_output(&request).unwrap_err();
        assert!(
            matches!(&error, ExplorerError::Refused(reason) if reason.contains("metadata graph")),
            "{graph}: {error}"
        );
    }
}

/// A materialized event's actor and another node's first-batch actor are Aruna's own local
/// writers, identified from the event log, so they do not block the repair.
#[test]
fn identifies_local_writers() {
    let (_temp, mut request) = replaced_replica(Setup {
        aruna_writers: true,
        ..Setup::default()
    });
    let output = repair_output(&request).unwrap();
    assert!(output.overlap.is_empty(), "{:?}", output.overlap);
    let origin = |actor: [u8; 32]| output.applied_actors[&hex::encode(actor)].origin.clone();
    let materialized = deterministic_materialization_actor(EVENT_ONE);
    assert_eq!(
        origin(materialized),
        format!("materialization of event {EVENT_ONE}")
    );
    assert_eq!(
        origin(other_actor()),
        format!(
            "document actor of node {} from event {EVENT_TWO}",
            other_node()
        )
    );
    request.apply = true;
    assert!(repair_output(&request).unwrap().applied);
}

/// A device chooses its batch actor itself; no derivation names it, so it still refuses.
#[test]
fn refuses_device_actor() {
    let (_temp, mut request) = replaced_replica(Setup {
        device_writer: true,
        ..Setup::default()
    });
    let output = repair_output(&request).unwrap();
    let device = hex::encode(DEVICE_ACTOR);
    assert_eq!(output.applied_actors[&device].origin, "unidentified");
    assert!(output.overlap.iter().any(|overlap| overlap.actor == device));
    request.apply = true;
    let error = repair_output(&request).unwrap_err();
    assert!(matches!(error, ExplorerError::Refused(_)));
}

/// After the repair Craqle opens with sync again, and the kept graph takes the new genesis.
#[test]
fn apply_repairs_cursor() {
    let (temp, mut request) = replaced_replica(Setup::default());
    request.apply = true;
    let output = repair_output(&request).unwrap();
    assert!(output.applied && output.replacement_cursor_digest.is_some());
    let error = repair_output(&request).unwrap_err();
    assert!(
        matches!(error, ExplorerError::Refused(_)),
        "a repeat changes nothing"
    );

    assert_reconciles(temp.path());
}

/// Craqle opens the node at `path` with sync, and its graph has the content of both geneses.
fn assert_reconciles(path: &Path) {
    let replica_sync = replica_irokle(path);
    let replica = member(replica_sync.storage().database(), &replica_sync, &[]);
    replica.reconcile_irokle().unwrap();
    let graph = GraphId::new(GRAPH);
    let export = replica.export_rocrate(&AllowAllAuthorizer, &graph).unwrap();
    assert!(
        export.contains("first") && export.contains("on second"),
        "{export}"
    );
}

/// A node of an earlier release that was merged and not started since has Craqle's rows of format
/// 1.0. The dry run changes none of them, and the repair only the cursor.
#[test]
fn repairs_old_rows() {
    for kind in built_kinds() {
        let temp = tempdir().unwrap();
        write_old_node(temp.path(), kind);
        merge(temp.path()).unwrap();
        let before = store_state(temp.path());
        let mut request = dry_request(temp.path());
        let output = repair_output(&request).unwrap();
        let own = &output.applied_actors[&hex::encode(node_writer().as_bytes())];
        assert_eq!((own.sequence, own.origin.as_str()), (1, "this node"));
        assert!(output.applied_actors.len() == 1 && output.overlap.is_empty());
        assert_eq!(store_state(temp.path()), before);

        request.apply = true;
        assert!(repair_output(&request).unwrap().applied);
        let mut after = store_state(temp.path());
        after.retain(|key, value| before.get(key) != Some(value));
        let kinds: Vec<_> = after
            .keys()
            .map(|(name, key)| (name.as_str(), key[0]))
            .collect();
        let changed = [AUDIT_PREFIX, CURSOR_PREFIX].map(|kind| (CRAQLE_GRAPHS_KEYSPACE, kind));
        assert_eq!(kinds, changed);
        assert_reconciles(temp.path());
    }
}

#[test]
fn refuses_running_node() {
    let (temp, mut request) = replaced_replica(Setup::default());
    let running = open_graphs(&open_database(temp.path()), &temp.path().join("craqle"));
    request.apply = true;
    assert!(repair_output(&request).is_err());
    drop(running);
    request.apply = false;
    assert!(repair_output(&request).is_ok_and(|output| !output.applied));
}
