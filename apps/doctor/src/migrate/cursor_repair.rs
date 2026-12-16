//! Moves one metadata graph's Craqle sync cursor onto its topic's current genesis on a stopped
//! node, refusing while an actor published on both the stale and the current genesis.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::info_topics;
use crate::error::CliError;
use crate::explorer::ExplorerError;
use aruna_core::keyspaces::EVENT_LOG_KEYSPACE;
use aruna_core::metadata::{
    MetadataActor, MetadataEventRecord, deterministic_materialization_actor,
};
use aruna_core::storage_entries::{event_log_key, event_log_prefix};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use craqle::{
    GraphId, GraphPolicy, PolicyTag, TopicCursorRepairAudit, VectorClock, topic_cursor_digest,
};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use fjall::{OptimisticTxDatabase, Readable};
use irokle::{ActorClock, FjallStorage, OpId, Storage, TopicId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use ulid::Ulid;

const CURSOR_VERSION: u8 = 2;
const CURSOR_PREFIX: u8 = b'C';
const BINDING_PREFIX: u8 = b'T';
const AUDIT_PREFIX: u8 = b'A';
const TOPIC_DOMAIN: &str = "craqle-graph-topic-v1";
const META_PREFIX: u8 = b'M';
const CLOCK_PREFIX: u8 = b'K';
const TERM_DOMAIN: &[u8] = b"craqle-term/v1\0";

/// Craqle's version 2 applied topic cursor, checked by version, topic and checksum.
#[derive(Serialize, Deserialize)]
struct CursorPayload {
    version: u8,
    topic: TopicId,
    epoch: u64,
    genesis: OpId,
    clock: ActorClock,
    target: Option<ActorClock>,
}

/// Craqle's stored graph metadata, field for field; its clock is the fallback clock.
#[derive(Serialize, Deserialize)]
struct GraphMeta {
    policy: GraphPolicy,
    policy_tag: PolicyTag,
    clock: VectorClock,
    irokle_topic: Option<[u8; 32]>,
    rocrate_context: Option<String>,
    rocrate_license: Option<String>,
    rocrate_license_digest: Option<[u8; 32]>,
    context_tag: ContextTag,
}

/// Craqle's ordering tag for stored RO-Crate render hints.
#[derive(Serialize, Deserialize)]
struct ContextTag {
    counter: u64,
    actor: craqle::ActorId,
}

#[derive(Serialize, Deserialize)]
struct CursorEnvelope {
    payload: CursorPayload,
    checksum: [u8; 32],
}

/// One `metadata repair-cursor` invocation.
#[derive(Debug)]
pub struct CursorRepair {
    pub database_path: String,
    pub graph: String,
    /// Craqle store; defaults to `<database_path>/craqle`.
    pub craqle_path: Option<String>,
    /// Document sync store; defaults to `<database_path>/document-sync`.
    pub sync_path: Option<String>,
    pub apply: bool,
}

#[derive(Debug, Serialize)]
pub struct RepairOutput {
    graph: String,
    topic_id: String,
    stale: BranchView,
    current: BranchView,
    /// Every actor in the graph's applied clock; all but identified local writers block.
    applied_actors: BTreeMap<String, AppliedActor>,
    /// Actors whose sequences can collide across the geneses, so a replay could skip records.
    overlap: Vec<ActorOverlap>,
    old_cursor_digest: String,
    replacement_cursor_digest: Option<String>,
    applied: bool,
}

#[derive(Debug, Serialize)]
struct BranchView {
    epoch: u64,
    genesis: String,
    actors: BTreeMap<String, u64>,
}

#[derive(Debug, Serialize)]
struct AppliedActor {
    sequence: u64,
    /// How the event log or node identity names this local writer, or "unidentified".
    origin: String,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct ActorOverlap {
    actor: String,
    stale_cursor: u64,
    applied: u64,
    current: u64,
}

pub async fn repair_cursor(request: CursorRepair) -> Result<(), CliError> {
    let output = tokio::task::spawn_blocking(move || repair_output(&request))
        .await
        .map_err(std::io::Error::other)??;
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

fn repair_output(request: &CursorRepair) -> Result<RepairOutput, ExplorerError> {
    // The document id names the event log that identifies the graph's local writers.
    let document_id = MetadataRegistryRecord::graph_document(&request.graph)
        .filter(|document| MetadataRegistryRecord::graph_iri_for(*document) == request.graph)
        .ok_or_else(|| {
            ExplorerError::Refused(format!(
                "{} is not an Aruna metadata graph IRI",
                request.graph
            ))
        })?;
    let storage = Path::new(&request.database_path);
    let craqle_path = request
        .craqle_path
        .as_ref()
        .map_or_else(|| storage.join("craqle"), PathBuf::from);
    let sync_path = request
        .sync_path
        .as_ref()
        .map_or_else(|| storage.join("document-sync"), PathBuf::from);
    // Opening a path that holds no database would create one, and an inspection writes nothing.
    for path in [
        storage.to_path_buf(),
        craqle_path.join("store"),
        sync_path.clone(),
    ] {
        if !fjall_database(&path) {
            return Err(ExplorerError::Refused(format!(
                "{} is not an existing database",
                path.display()
            )));
        }
    }
    let graph = GraphId::new(&request.graph);
    let writers = local_writers(storage, document_id)?;
    // Both stores stay open, and so locked, from validation through the durable write; the
    // locks also refuse while the node runs.
    let sync = FjallStorage::open(&sync_path)?;
    let (db, graphs) = open_graphs(&craqle_path)?;
    let topic = graph_topic(&graph);
    let applied = applied_dots(&db, &graphs, &graph)?;
    let bound = graphs.get(store_key(BINDING_PREFIX, &topic))?;
    if bound.as_deref() != Some(request.graph.as_bytes()) {
        return Err(ExplorerError::Refused(format!(
            "topic {topic} is not bound to graph {graph}"
        )));
    }
    let bytes = graphs
        .get(store_key(CURSOR_PREFIX, &topic))?
        .map(|value| value.to_vec())
        .ok_or_else(|| ExplorerError::Refused("graph has no applied sync cursor".to_string()))?;
    let stale = decode_cursor(&topic, &bytes)?;
    let view = sync.topic_view(&topic, None)?.ok_or_else(|| {
        ExplorerError::Refused(format!("topic {topic} is not in the local sync store"))
    })?;
    if stale.genesis == view.state.genesis {
        let reason = if stale.epoch == view.epoch {
            "the cursor already names the current topic branch"
        } else {
            // A reset clears actor tips, so a rejoin can bring back truncated history.
            "the topic kept the same genesis after a reset; a rejoin can reuse applied sequences, \
             and this command only repairs a replaced genesis"
        };
        return Err(ExplorerError::Refused(reason.to_string()));
    }
    // Members that never published still restart their sequences on the current genesis.
    let members = view
        .state
        .members
        .iter()
        .chain(view.state.membership_controls.keys())
        .map(|peer| irokle::actor_id_for(topic, *peer));
    // Every applied actor but this node's own unpublished writer can restart on the new genesis.
    let candidates: BTreeSet<[u8; 32]> = applied
        .0
        .keys()
        .map(|actor| *actor.as_bytes())
        .chain(stale.clock.iter().map(|(actor, _)| *actor.as_bytes()))
        .chain(view.clock.iter().map(|(actor, _)| *actor.as_bytes()))
        .chain(members.map(|actor| *actor.as_bytes()))
        .filter(|actor| !writers.contains_key(actor))
        .collect();
    let overlap = actor_overlap(&candidates, &stale.clock, &applied, &view.clock);
    let applied_actors = applied
        .0
        .iter()
        .map(|(actor, sequence)| {
            let origin = writers
                .get(actor.as_bytes())
                .map_or("unidentified", String::as_str);
            let entry = AppliedActor {
                sequence: *sequence,
                origin: origin.to_string(),
            };
            (hex::encode(actor.as_bytes()), entry)
        })
        .collect();
    let mut output = RepairOutput {
        graph: request.graph.clone(),
        topic_id: topic.to_string(),
        stale: branch_view(stale.epoch, &stale.genesis, &stale.clock),
        current: branch_view(view.epoch, &view.state.genesis, &view.clock),
        applied_actors,
        overlap,
        old_cursor_digest: hex::encode(topic_cursor_digest(&bytes)),
        replacement_cursor_digest: None,
        applied: false,
    };
    if !request.apply {
        return Ok(output);
    }
    if !output.overlap.is_empty() {
        return Err(ExplorerError::Refused(format!(
            "actor sequences can collide across the geneses, so a replay could skip records: {}",
            serde_json::to_string(&output.overlap).unwrap_or_default()
        )));
    }
    let replacement = encode_cursor(CursorPayload {
        version: CURSOR_VERSION,
        topic,
        epoch: view.epoch,
        genesis: view.state.genesis,
        clock: ActorClock::default(),
        target: None,
    })?;
    let audit = replace_cursor(&db, &graphs, &topic, &bytes, &replacement)?;
    drop((db, sync));
    output.replacement_cursor_digest = Some(hex::encode(audit.replacement_cursor_digest));
    output.applied = true;
    Ok(output)
}

/// Craqle's deterministic topic id for a graph IRI.
fn graph_topic(graph: &GraphId) -> TopicId {
    let mut hasher = blake3::Hasher::new_derive_key(TOPIC_DOMAIN);
    hasher.update(graph.as_str().as_bytes());
    TopicId::from_bytes(*hasher.finalize().as_bytes())
}

fn store_key(prefix: u8, topic: &TopicId) -> [u8; 33] {
    let mut key = [prefix; 33];
    key[1..].copy_from_slice(topic.as_bytes());
    key
}

fn open_graphs(craqle_path: &Path) -> Result<(Database, Keyspace), ExplorerError> {
    let store = craqle_path.join("store");
    let not_craqle =
        || ExplorerError::Refused(format!("{} is not a Craqle store", store.display()));
    let db = Database::builder(&store).open()?;
    // Opening a missing keyspace would create it, and an inspection must write nothing.
    if !db.keyspace_exists("graphs") || !db.keyspace_exists("terms") {
        return Err(not_craqle());
    }
    let graphs = db.keyspace("graphs", KeyspaceCreateOptions::default)?;
    Ok((db, graphs))
}

/// Compare-and-replace with an audit record, as Craqle's authorized cursor repair writes it.
/// That repair needs Craqle opened with sync, and its open-time reconcile fails on this cursor.
fn replace_cursor(
    db: &Database,
    graphs: &Keyspace,
    topic: &TopicId,
    old: &[u8],
    replacement: &[u8],
) -> Result<TopicCursorRepairAudit, ExplorerError> {
    let key = store_key(CURSOR_PREFIX, topic);
    if graphs.get(key)?.as_deref() != Some(old) {
        return Err(ExplorerError::Refused(
            "the cursor changed since it was read".to_string(),
        ));
    }
    let audit = TopicCursorRepairAudit {
        topic: *topic,
        old_cursor_digest: topic_cursor_digest(old),
        replacement_cursor_digest: topic_cursor_digest(replacement),
        repaired_at_unix_nanos: chrono::Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX),
    };
    let mut audit_key = vec![AUDIT_PREFIX];
    audit_key.extend_from_slice(topic.as_bytes());
    audit_key.extend_from_slice(&audit.old_cursor_digest);
    audit_key.extend_from_slice(&audit.replacement_cursor_digest);
    let audit_value = postcard::to_allocvec(&audit)
        .map_err(|error| ExplorerError::Decode(format!("cursor audit: {error}")))?;
    #[cfg(test)]
    if let Some(hook) = BEFORE_WRITE.with(|hook| hook.borrow_mut().take()) {
        hook();
    }
    let mut batch = db.batch();
    batch.insert(graphs, key, replacement.to_vec());
    batch.insert(graphs, audit_key, audit_value);
    batch.commit()?;
    db.persist(PersistMode::SyncAll)?;
    Ok(audit)
}

/// The graph's applied clock, read from Craqle's keys: a node start would rebuild search,
/// repair diagnostics and settle validation work in the store.
fn applied_dots(
    db: &Database,
    graphs: &Keyspace,
    graph: &GraphId,
) -> Result<VectorClock, ExplorerError> {
    let term = format!("<{}>", graph.as_str());
    let mut hasher = blake3::Hasher::new();
    hasher.update(TERM_DOMAIN);
    hasher.update(term.as_bytes());
    let hash = hasher.finalize();
    let id = &hash.as_bytes()[..16];
    let graph_key = |prefix: u8| [&[prefix][..], id].concat();
    let terms = db.keyspace("terms", KeyspaceCreateOptions::default)?;
    let known = terms.get(id)?.as_deref() == Some(term.as_bytes());
    let Some(meta) = graphs.get(graph_key(META_PREFIX))?.filter(|_| known) else {
        return Err(ExplorerError::Refused(format!("graph {graph} not found")));
    };
    match graphs.get(graph_key(CLOCK_PREFIX))? {
        Some(clock) => postcard::from_bytes(&clock)
            .map_err(|error| ExplorerError::Decode(format!("graph clock: {error}"))),
        // Craqle reads this fallback until a data mutation writes the separate clock key.
        None => metadata_clock(&meta),
    }
}

/// The clock inside Craqle's stored graph metadata; any other length is malformed.
fn metadata_clock(bytes: &[u8]) -> Result<VectorClock, ExplorerError> {
    let malformed = |reason: String| ExplorerError::Decode(format!("graph metadata: {reason}"));
    let (meta, rest) = postcard::take_from_bytes::<GraphMeta>(bytes)
        .map_err(|error| malformed(error.to_string()))?;
    if !rest.is_empty() {
        return Err(malformed(format!("{} trailing bytes", rest.len())));
    }
    Ok(meta.clock)
}

fn encode_cursor(payload: CursorPayload) -> Result<Vec<u8>, ExplorerError> {
    let bytes = postcard::to_allocvec(&payload)
        .map_err(|error| ExplorerError::Decode(format!("applied cursor: {error}")))?;
    let checksum = *blake3::hash(&bytes).as_bytes();
    postcard::to_allocvec(&CursorEnvelope { payload, checksum })
        .map_err(|error| ExplorerError::Decode(format!("applied cursor: {error}")))
}

fn decode_cursor(topic: &TopicId, bytes: &[u8]) -> Result<CursorPayload, ExplorerError> {
    let envelope: CursorEnvelope = postcard::from_bytes(bytes)
        .map_err(|error| ExplorerError::Decode(format!("applied cursor: {error}")))?;
    let payload = postcard::to_allocvec(&envelope.payload)
        .map_err(|error| ExplorerError::Decode(format!("applied cursor: {error}")))?;
    if envelope.payload.version != CURSOR_VERSION
        || envelope.payload.topic != *topic
        || envelope.checksum != *blake3::hash(&payload).as_bytes()
    {
        return Err(ExplorerError::Refused(
            "applied cursor has another version, another topic or a bad checksum".to_string(),
        ));
    }
    Ok(envelope.payload)
}

/// An actor collides when the graph applied any of its records, or when both geneses have it,
/// since the current genesis keeps its actor id and restarts its sequences.
fn actor_overlap(
    candidates: &BTreeSet<[u8; 32]>,
    stale: &ActorClock,
    applied: &VectorClock,
    current: &ActorClock,
) -> Vec<ActorOverlap> {
    candidates
        .iter()
        .filter_map(|bytes| {
            let actor = irokle::ActorId::from_bytes(*bytes);
            let (stale_cursor, current) = (stale.get(&actor), current.get(&actor));
            let applied = applied_sequence(applied, &actor);
            let collides = applied > 0 || (stale_cursor > 0 && current > 0);
            collides.then_some(ActorOverlap {
                actor: hex::encode(bytes),
                stale_cursor,
                applied,
                current,
            })
        })
        .collect()
}

/// Fjall recovers a database only where its version marker exists and creates one anywhere else.
fn fjall_database(path: &Path) -> bool {
    path.join("version").is_file()
}

/// The actors Aruna writes this document's graph with locally, each with its derivation: the
/// node id, and per logged event its materialization actor and the document actor its node
/// starts there. These are domain-separated hashes, so none is an Irokle topic actor.
fn local_writers(
    database_path: &Path,
    document_id: Ulid,
) -> Result<BTreeMap<[u8; 32], String>, ExplorerError> {
    let db = OptimisticTxDatabase::builder(database_path).open()?;
    // Runs before the repair writes: a newer release's graph is not this release's to change.
    super::node_layout::refuse_newer(super::node_layout::stored_layout(&db)?)?;
    let state = info_topics::persisted_node_state(&db)?
        .ok_or_else(|| ExplorerError::Refused("node has no stored identity".to_string()))?;
    let node_id = iroh::SecretKey::from_bytes(&state.net_secret_key).public();
    let mut writers = BTreeMap::from([(*node_id.as_bytes(), "this node".to_string())]);
    // Opening a missing keyspace would create it.
    if !db.keyspace_exists(EVENT_LOG_KEYSPACE) {
        return Ok(writers);
    }
    let events = db.keyspace(EVENT_LOG_KEYSPACE, KeyspaceCreateOptions::default)?;
    let read = db.read_tx();
    for entry in read.prefix(&events, event_log_prefix(document_id)) {
        let (key, value) = entry.into_inner()?;
        let event: MetadataEventRecord = postcard::from_bytes(&value)
            .map_err(|error| ExplorerError::Decode(format!("metadata event: {error}")))?;
        let id = event.event_id;
        if key.as_ref() != event_log_key(document_id, id).as_ref() {
            return Err(ExplorerError::Decode(format!(
                "metadata event {id} is stored under another key"
            )));
        }
        writers
            .entry(deterministic_materialization_actor(id))
            .or_insert_with(|| format!("materialization of event {id}"));
        if let Some(actor) = MetadataActor::next(None, document_id, event.node_id, id) {
            writers.entry(actor.actor).or_insert_with(|| {
                format!("document actor of node {} from event {id}", event.node_id)
            });
        }
    }
    Ok(writers)
}

fn applied_sequence(applied: &VectorClock, actor: &irokle::ActorId) -> u64 {
    applied
        .0
        .get(&craqle::ActorId::from_bytes(*actor.as_bytes()))
        .copied()
        .unwrap_or(0)
}

fn branch_view(epoch: u64, genesis: &OpId, clock: &ActorClock) -> BranchView {
    BranchView {
        epoch,
        genesis: hex::encode(genesis.as_bytes()),
        actors: clock
            .iter()
            .map(|(actor, sequence)| (hex::encode(actor.as_bytes()), *sequence))
            .collect(),
    }
}

#[cfg(test)]
thread_local! {
    /// Runs right before the cursor write, so a test can check that both stores stay locked.
    static BEFORE_WRITE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
#[path = "cursor_repair_tests.rs"]
mod tests;
