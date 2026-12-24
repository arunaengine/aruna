//! Moves one metadata graph's Craqle sync cursor onto its topic's current genesis on a stopped
//! node, refusing while an actor published on both the stale and the current genesis.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::node_layout::{open_stopped, refuse_newer, stored_layout};
use super::topic_rows::{self, open_sync};
use crate::error::CliError;
use crate::explorer::ExplorerError;
use aruna_core::keyspaces::{CRAQLE_GRAPHS_KEYSPACE, CRAQLE_ROWS_KEYSPACE, EVENT_LOG_KEYSPACE};
use aruna_core::metadata::{
    MetadataActor, MetadataEventRecord, deterministic_materialization_actor,
};
use aruna_core::storage_entries::{event_log_prefix, logged_event_key};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use commonstorage::{Database, DatabaseKind, Durability, Keyspace};
use commonstorage::{OpenOptions, Readable};
use craqle::{
    Dot, GraphId, GraphPolicy, PolicyTag, TopicCursorRepairAudit, VectorClock, topic_cursor_digest,
};
use irokle::{ActorClock, OpId, Storage, TopicId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use ulid::Ulid;

const CURSOR_VERSION: u8 = 2;
const CURSOR_PREFIX: u8 = b'C';
const BINDING_PREFIX: u8 = b'T';
const AUDIT_PREFIX: u8 = b'A';
const TOPIC_DOMAIN: &str = "craqle-graph-topic-v1";
const META_PREFIX: u8 = b'M';
const CLOCK_PREFIX: u8 = b'K';
const TERM_DOMAIN: &[u8] = b"craqle-term/v1\0";
/// The first byte of a graph in one row.
const ROW_FORMAT: u8 = 1;

/// Craqle's version 2 applied topic cursor, checked by version, topic and checksum.
#[derive(Serialize, Deserialize)]
pub(crate) struct CursorPayload {
    version: u8,
    topic: TopicId,
    epoch: u64,
    pub(crate) genesis: OpId,
    pub(crate) clock: ActorClock,
    target: Option<ActorClock>,
}

/// Craqle's stored graph metadata, field for field; its clock is the fallback clock.
#[derive(Serialize, Deserialize)]
pub(crate) struct GraphMeta {
    pub(crate) policy: GraphPolicy,
    policy_tag: PolicyTag,
    pub(crate) clock: VectorClock,
    pub(crate) irokle_topic: Option<[u8; 32]>,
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
    // Opening a path that holds no database would create one, and an inspection writes nothing.
    if DatabaseKind::detect(storage)?.is_none() {
        return Err(ExplorerError::Refused(format!(
            "{} is not an existing database",
            storage.display()
        )));
    }
    let graph = GraphId::new(&request.graph);
    // The database stays open, and so locked, from validation through the durable write; the lock
    // also refuses while the node runs.
    let db = open_stopped(storage, OpenOptions::new())?;
    let writers = local_writers(&db, document_id)?;
    let sync = open_sync(&db)?.ok_or_else(|| {
        ExplorerError::Refused("the node never stored any document sync rows".to_string())
    })?;
    let graphs = graph_rows(&db)?;
    let topic = graph_topic(&graph);
    let applied = applied_dots(&db, &graph)?
        .ok_or_else(|| ExplorerError::Refused(format!("graph {graph} not found")))?;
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

/// The rows of the metadata graphs in the node database. An inspection writes nothing, so it
/// creates no missing keyspace.
fn graph_rows(db: &Database) -> Result<Keyspace, ExplorerError> {
    db.existing_keyspace(CRAQLE_GRAPHS_KEYSPACE)?
        .ok_or_else(|| {
            ExplorerError::Refused("the node never stored any metadata graph".to_string())
        })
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
    db.sync(Durability::SyncAll)?;
    Ok(audit)
}

/// The graph's applied clock, or `None` without the graph. It is read from Craqle's rows: a node
/// start would convert the store, rebuild search and repair diagnostics in it.
pub(crate) fn applied_dots(
    db: &Database,
    graph: &GraphId,
) -> Result<Option<VectorClock>, ExplorerError> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(TERM_DOMAIN);
    hasher.update(format!("<{}>", graph.as_str()).as_bytes());
    let hash = hasher.finalize();
    let id = &hash.as_bytes()[..16];
    let stored = |space: &str, key: &[u8]| match db.existing_keyspace(space)? {
        Some(rows) => rows.get(key),
        None => Ok(None),
    };
    if let Some(row) = stored(CRAQLE_ROWS_KEYSPACE, id)? {
        return Ok(GraphRow::decode(&row)?.meta.map(|meta| meta.clock));
    }
    // A larger graph, and any graph of format 1.0, has a row for each part.
    let part = |prefix: u8| stored(CRAQLE_GRAPHS_KEYSPACE, &[&[prefix][..], id].concat());
    let Some(meta) = part(META_PREFIX)? else {
        return Ok(None);
    };
    match part(CLOCK_PREFIX)? {
        Some(clock) => graph_clock(&clock).map(Some),
        // Craqle reads this fallback until a data mutation writes the separate clock key.
        None => Ok(Some(graph_meta(&meta)?.clock)),
    }
}

/// A small graph, which Craqle keeps in one row since its format 1.1.
pub(crate) struct GraphRow {
    pub(crate) meta: Option<GraphMeta>,
    /// The last counter of each actor in the log.
    pub(crate) heads: Vec<Dot>,
    /// The term ids of subject, predicate and object of each quad, with its dots.
    pub(crate) quads: Vec<([u128; 3], Vec<Dot>)>,
}

impl GraphRow {
    /// Reads the whole row, so that a damaged one never passes. The clock of the metadata is the
    /// applied one here.
    pub(crate) fn decode(row: &[u8]) -> Result<Self, ExplorerError> {
        let (parts, heads, quads) = split_row(row).ok_or_else(|| {
            ExplorerError::Decode("graph row: damaged or of a later release".to_string())
        })?;
        let [clock, meta] = parts;
        let mut meta = meta.map(graph_meta).transpose()?;
        if let (Some(meta), Some(clock)) = (&mut meta, clock) {
            meta.clock = graph_clock(clock)?;
        }
        Ok(Self { meta, heads, quads })
    }
}

type RowParts<'a> = ([Option<&'a [u8]>; 2], Vec<Dot>, Vec<([u128; 3], Vec<Dot>)>);

/// Splits a graph in one row into its clock and metadata, its heads and its quads. Craqle writes
/// numbers as postcard does: four counts, three sizes, actors, terms, and then the parts.
fn split_row(row: &[u8]) -> Option<RowParts<'_>> {
    let ((format, counts, sizes), mut rest) =
        postcard::take_from_bytes::<(u8, [u64; 4], [u64; 3])>(row).ok()?;
    let [actors, terms, heads, quads] = counts;
    let mut take = |size: u64| {
        let (taken, left) = rest.split_at_checked(usize::try_from(size).ok()?)?;
        rest = left;
        Some(taken)
    };
    let actors = take(actors.checked_mul(32)?)?.as_chunks::<32>().0;
    let terms = take(terms.checked_mul(16)?)?.as_chunks::<16>().0;
    // A size is one more than the length, and zero without the part.
    let mut part = |size: u64| match size.checked_sub(1) {
        Some(size) => take(size).map(Some),
        None => Some(None),
    };
    let parts = [part(sizes[0])?, part(sizes[1])?];
    // The lowest bit of this length tells whether the diagnostics share the bytes of the clock.
    take(sizes[2].saturating_sub(1) / 2)?;
    let heads = take_dots(&mut rest, actors, heads)?;
    let (mut found, mut dots) = (Vec::new(), Vec::new());
    for _ in 0..quads {
        let mut ids = [0; 3];
        for id in &mut ids {
            let place = usize::try_from(take_number(&mut rest)?).ok()?;
            *id = u128::from_be_bytes(*terms.get(place)?);
        }
        // Without dots of its own a quad has those of the one before it.
        let count = take_number(&mut rest)?;
        if count > 0 {
            dots = take_dots(&mut rest, actors, count)?;
        }
        found.push((ids, dots.clone()));
    }
    (format == ROW_FORMAT && rest.is_empty()).then_some((parts, heads, found))
}

fn take_dots(rest: &mut &[u8], actors: &[[u8; 32]], count: u64) -> Option<Vec<Dot>> {
    let dot = |_| {
        let actor = usize::try_from(take_number(rest)?).ok()?;
        Some(Dot {
            actor: craqle::ActorId::from_bytes(*actors.get(actor)?),
            counter: take_number(rest)?,
        })
    };
    (0..count).map(dot).collect()
}

fn take_number(rest: &mut &[u8]) -> Option<u64> {
    let (number, left) = postcard::take_from_bytes(rest).ok()?;
    *rest = left;
    Some(number)
}

pub(crate) fn graph_clock(bytes: &[u8]) -> Result<VectorClock, ExplorerError> {
    postcard::from_bytes(bytes)
        .map_err(|error| ExplorerError::Decode(format!("graph clock: {error}")))
}

/// Craqle's stored graph metadata; any other length is malformed.
pub(crate) fn graph_meta(bytes: &[u8]) -> Result<GraphMeta, ExplorerError> {
    let malformed = |reason: String| ExplorerError::Decode(format!("graph metadata: {reason}"));
    let (meta, rest) = postcard::take_from_bytes::<GraphMeta>(bytes)
        .map_err(|error| malformed(error.to_string()))?;
    if !rest.is_empty() {
        return Err(malformed(format!("{} trailing bytes", rest.len())));
    }
    Ok(meta)
}

fn encode_cursor(payload: CursorPayload) -> Result<Vec<u8>, ExplorerError> {
    let bytes = postcard::to_allocvec(&payload)
        .map_err(|error| ExplorerError::Decode(format!("applied cursor: {error}")))?;
    let checksum = *blake3::hash(&bytes).as_bytes();
    postcard::to_allocvec(&CursorEnvelope { payload, checksum })
        .map_err(|error| ExplorerError::Decode(format!("applied cursor: {error}")))
}

pub(crate) fn decode_cursor(topic: &TopicId, bytes: &[u8]) -> Result<CursorPayload, ExplorerError> {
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

/// The actors Aruna writes this document's graph with locally, each with its derivation: the
/// node id, and per logged event its materialization actor and the document actor its node
/// starts there. These are domain-separated hashes, so none is an Irokle topic actor.
fn local_writers(
    db: &Database,
    document_id: Ulid,
) -> Result<BTreeMap<[u8; 32], String>, ExplorerError> {
    // Runs before the repair writes: a newer release's graph is not this release's to change.
    refuse_newer(stored_layout(db)?)?;
    let state = topic_rows::persisted_node_state(db)?
        .ok_or_else(|| ExplorerError::Refused("node has no stored identity".to_string()))?;
    let node_id = iroh::SecretKey::from_bytes(&state.net_secret_key).public();
    let mut writers = BTreeMap::from([(*node_id.as_bytes(), "this node".to_string())]);
    let Some(events) = db.existing_keyspace(EVENT_LOG_KEYSPACE)? else {
        return Ok(writers);
    };
    let read = db.snapshot();
    for entry in read.prefix(&events, event_log_prefix(document_id)) {
        let (key, value) = entry.into_inner()?;
        let event: MetadataEventRecord = postcard::from_bytes(&value)
            .map_err(|error| ExplorerError::Decode(format!("metadata event: {error}")))?;
        let id = event.event_id;
        if event.record.document_id != document_id
            || key.as_ref() != logged_event_key(&event).as_ref()
        {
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
    /// Runs right before the cursor write, so a test can check that the database stays locked.
    static BEFORE_WRITE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
#[path = "cursor_repair_tests.rs"]
mod tests;
