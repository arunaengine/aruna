//! Defines metadata auth tokens, crate events, raw revisions and validation records, and holds
//! the payloads and messages nodes exchange about metadata.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap};

use craqle::{GraphReplicaSnapshot, VectorClock};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

use crate::errors::{ConversionError, StorageError};
use crate::id::NodeId;
use crate::metadata::deletion::SeenDelete;
use crate::structs::identity::auth::AuthContext;
use crate::structs::identity::realm::RealmId;
use crate::structs::persistent_id::PersistentIdMapping;
use crate::structs::storage::metadata_registry::{MetadataAuditOperation, MetadataRegistryRecord};
use crate::types::{GroupId, TxnId};
use crate::user::id::UserId;

pub mod api;
pub mod deletion;
pub mod graph_scope;
pub mod protocol;
pub mod rank;
pub mod record_counts;

pub const MAX_TOKEN_LEN: usize = 4096;

/// The community Profile the node carries shapes for, so a crate tagged with it
/// is validated without a realm document registering it.
pub const CRATE_PROFILE_IRI: &str = "https://w3id.org/ro/wfrun/process/0.5";

/// Requirements of a Zenodo record: the DataCite fields.
pub const ZENODO_PROFILE_IRI: &str = "https://w3id.org/aruna/profiles/repository/zenodo";

/// Requirements of an InvenioRDM record: the DataCite fields and a publisher.
pub const INVENIO_PROFILE_IRI: &str = "https://w3id.org/aruna/profiles/repository/invenio";

/// Whether the node validates this IRI from its own embedded shapes.
pub fn is_builtin_profile(iri: &str) -> bool {
    iri == CRATE_PROFILE_IRI || crate::repository::kind::builtin_profile(iri).is_some()
}

/// Supported RO-Crate specification IRIs and the remaining RO-Crate community profiles (workflow run
/// crates, Workflow RO-Crate) are version markers, not Profiles. A built-in Profile is deliberately not
/// a marker: it has to reach validation as a Profile tag for its embedded shapes to run.
pub fn is_rocrate_specification(iri: &str) -> bool {
    !is_builtin_profile(iri)
        && (matches!(
            iri,
            "https://w3id.org/ro/crate/1.2" | "https://w3id.org/ro/crate/1.3"
        ) || iri.starts_with("https://w3id.org/ro/wfrun/")
            || iri.starts_with("https://w3id.org/workflowhub/workflow-ro-crate/"))
}

/// Credential a forwarded metadata or job-control request carries to the holder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthToken {
    Bearer(MetadataBearerToken),
    Internal(AuthContext),
    /// A device's queued write for its owner. A holder refuses it when the owner's token cutoff
    /// is later than the authoring token's issue time or the authoring time.
    Replay {
        auth: AuthContext,
        issued_at: u64,
        authored_at_ms: u64,
    },
}

impl AuthToken {
    pub fn bearer(token: impl Into<String>) -> Result<Self, AuthTokenError> {
        MetadataBearerToken::new(token).map(Self::Bearer)
    }

    pub fn internal(auth: AuthContext) -> Self {
        Self::Internal(auth)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct MetadataBearerToken(String);

/// Redacted so a peer reply logged with `?` can never print a credential.
impl std::fmt::Debug for MetadataBearerToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("MetadataBearerToken(redacted)")
    }
}

impl MetadataBearerToken {
    pub fn new(token: impl Into<String>) -> Result<Self, AuthTokenError> {
        let token = token.into();
        if token.len() > MAX_TOKEN_LEN {
            return Err(AuthTokenError {
                length: token.len(),
            });
        }
        Ok(Self(token))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for MetadataBearerToken {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let token = String::deserialize(deserializer)?;
        Self::new(token).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("metadata bearer token length {length} exceeds maximum {MAX_TOKEN_LEN}")]
pub struct AuthTokenError {
    length: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataGraphPolicy {
    pub public: bool,
    pub permission_paths: Vec<String>,
}

impl MetadataGraphPolicy {
    pub fn normalized(mut self) -> Self {
        self.permission_paths.sort();
        self.permission_paths.dedup();
        self
    }
}

/// Durability policy for metadata backend mutations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataRequestDurability {
    /// Persist the metadata backend before acknowledging the request. The local flush strength is
    /// controlled by `ARUNA_FJALL_PERSIST_MODE`: `buffer` flushes to OS buffers, while `sync_all` waits until
    /// data and metadata are on disk.
    #[default]
    Durable,
    /// Use when the metadata event has already been accepted by the WAL path. Craqle/document-sync
    /// projection persistence may be deferred, but this does not upgrade the WAL write beyond the
    /// configured persist mode.
    WalAlreadyDurable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataCrateRequest {
    pub graph_iri: String,
    pub name: String,
    pub description: String,
    pub date_published: String,
    pub license: Option<String>,
    pub policy: MetadataGraphPolicy,
    #[serde(default)]
    pub durability: MetadataRequestDurability,
    #[serde(default)]
    pub deterministic_actor: Option<[u8; 32]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataEventPayload {
    Scaffold {
        name: String,
        description: String,
        date_published: String,
        license: Option<String>,
    },
    RoCrate {
        jsonld: String,
    },
    /// An OR-Set change set fixed at the origin. Every holder materializes it
    /// by merging `batch`; `authored` is kept for audit only.
    ApplyBatch {
        batch: MetadataBatch,
        authored: MetadataBatchSource,
    },
    /// Starts a new history window: raw budgets count events from here on. The graph
    /// state it carries joins every holder's graph, so holders converge on it.
    Checkpoint {
        snapshot: Option<Box<GraphReplicaSnapshot>>,
    },
}

/// The author's submission behind a planned batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataBatchSource {
    ReplaceRoCrate {
        jsonld: String,
    },
    UpsertDataEntity {
        jsonld: String,
    },
    UpsertContextualEntity {
        jsonld: String,
    },
    /// Replaces one data entity by `@id`: the properties it omits go, other entities stay.
    ReplaceDataEntity {
        jsonld: String,
    },
    /// Removes one root-linked `File` entity and its root link; other entities stay.
    RemoveDataEntity {
        id: String,
    },
}

impl MetadataBatchSource {
    pub fn jsonld(&self) -> &str {
        match self {
            Self::ReplaceRoCrate { jsonld }
            | Self::UpsertDataEntity { jsonld }
            | Self::UpsertContextualEntity { jsonld }
            | Self::ReplaceDataEntity { jsonld } => jsonld,
            Self::RemoveDataEntity { id } => id,
        }
    }

    pub fn audit_operation(&self) -> MetadataAuditOperation {
        match self {
            Self::ReplaceRoCrate { .. } => MetadataAuditOperation::ReplaceRoCrate,
            Self::UpsertDataEntity { .. } | Self::ReplaceDataEntity { .. } => {
                MetadataAuditOperation::UpsertDataEntity
            }
            Self::UpsertContextualEntity { .. } => MetadataAuditOperation::UpsertContextualEntity,
            Self::RemoveDataEntity { .. } => MetadataAuditOperation::RemoveDataEntity,
        }
    }
}

impl MetadataEventPayload {
    pub fn audit_operation(&self) -> MetadataAuditOperation {
        match self {
            Self::Scaffold { .. } | Self::RoCrate { .. } => MetadataAuditOperation::Create,
            Self::ApplyBatch { authored, .. } => authored.audit_operation(),
            Self::Checkpoint { .. } => MetadataAuditOperation::Checkpoint,
        }
    }

    pub fn requires_existing_graph(&self) -> bool {
        matches!(self, Self::ApplyBatch { .. } | Self::Checkpoint { .. })
    }

    pub fn materialization_kind(&self) -> &'static str {
        match self {
            Self::Scaffold { .. } => "scaffold",
            Self::RoCrate { .. } => "rocrate",
            Self::ApplyBatch { .. } => "apply_batch",
            Self::Checkpoint { .. } => "checkpoint",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataEventRecord {
    pub event_id: Ulid,
    pub record: MetadataRegistryRecord,
    pub user_id: UserId,
    #[serde(deserialize_with = "crate::id::stored_node")]
    pub node_id: NodeId,
    pub payload: MetadataEventPayload,
    pub occurred_at_ms: u64,
}

impl MetadataEventRecord {
    /// Whether the event creates its document (a scaffold or an initial RO-Crate).
    pub fn is_create(&self) -> bool {
        matches!(
            self.payload,
            MetadataEventPayload::Scaffold { .. } | MetadataEventPayload::RoCrate { .. }
        )
    }

    /// Whether the event closes its document: a create or a save of the whole crate that is private.
    /// A private change of a part only repeats what its author knew.
    pub fn closes(&self) -> bool {
        let saved = matches!(
            &self.payload,
            MetadataEventPayload::ApplyBatch {
                authored: MetadataBatchSource::ReplaceRoCrate { .. },
                ..
            }
        );
        !self.record.public && (saved || self.is_create() || self.restates())
    }

    /// Whether the event states the present graph of its document anew, as the migration writes the
    /// first edit of an old form. It decides like a save of the whole crate that knew all of that
    /// graph. The checkpoints that nodes write themselves name no user.
    pub fn restates(&self) -> bool {
        let holds_graph = matches!(
            &self.payload,
            MetadataEventPayload::Checkpoint { snapshot: Some(_) }
        );
        holds_graph && !self.user_id.is_nil()
    }
}

/// Decides whether a closed document opens: once a public save is built whose author knew every
/// private one, in whichever order they came.
#[derive(Debug, Default, PartialEq)]
pub struct OpeningRule {
    known: Vec<craqle::VectorClock>,
    /// What an opening has to know of each closing.
    closings: Vec<craqle::VectorClock>,
}

impl OpeningRule {
    /// Takes one event of the log of the document. Everybody knew the create, and all but whole
    /// saves only repeat what their author knew.
    pub fn take(&mut self, event: MetadataEventRecord, is_built: impl Fn(Ulid) -> bool) {
        let restates = event.restates();
        let (own, known) = match event.payload {
            MetadataEventPayload::ApplyBatch {
                batch,
                authored: MetadataBatchSource::ReplaceRoCrate { .. },
            } => {
                let own = (craqle::ActorId::from_bytes(batch.actor), batch.counter);
                (craqle::VectorClock([own].into()), batch.base_clock)
            }
            MetadataEventPayload::Checkpoint {
                snapshot: Some(snapshot),
            } if restates => (snapshot.clock.clone(), snapshot.clock),
            _ => return,
        };
        if !event.record.public {
            self.closings.push(own);
        } else if is_built(event.event_id) {
            self.known.push(known);
        }
    }

    pub fn opens(&self) -> bool {
        let knows = |known: &craqle::VectorClock| {
            let mut dots = self.closings.iter().flat_map(|closing| &closing.0);
            dots.all(|(&actor, &counter)| known.contains(&craqle::Dot { actor, counter }))
        };
        self.known.iter().any(knows)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataRawRevision {
    /// The displayed revision: the joined text of all changes, also when it breaks its Profile.
    pub jsonld: String,
    /// The last event whose merge is reflected in `jsonld`.
    pub winning_event_id: Ulid,
    pub context_digest: [u8; 32],
    pub dataset_digest: Option<[u8; 32]>,
    /// Stored rows no longer hold it. An answer has it while the displayed text breaks its Profile.
    pub merged: Option<MetadataMergedRevision>,
}

/// The displayed text while it breaks its Profile, with the number of findings. In a stored row
/// from before, `jsonld` beside it is an older text that fitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataMergedRevision {
    pub jsonld: String,
    pub findings: u32,
}

/// Most graphs a query or search may name in its filter.
pub const GRAPH_FILTER_LIMIT: usize = 1024;
/// Most solution rows one metadata query returns.
pub const QUERY_MAX_ROWS: usize = 10_000;
/// Most serialized bytes of one metadata query result.
pub const MAX_RESULT_BYTES: usize = 8 * 1024 * 1024;
/// The prefixes every metadata query is parsed and evaluated with.
pub const QUERY_PREFIXES: &str = "\
PREFIX schema: <http://schema.org/>\n\
PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>\n\
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n\
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n\
PREFIX fts: <urn:craqle:fts:>\n";

pub const EVENT_LIMIT: u32 = 1024;
pub const RAW_BYTES_LIMIT: u64 = 16 * 1024 * 1024;

/// What the history budget needs of one logged event, so a write never decodes the events. The
/// create has no row for it, since its event is one read away under the document id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSize {
    pub node_id: NodeId,
    /// The length of the event's stored encoding.
    pub bytes: u64,
}

impl EventSize {
    pub fn of(event: &MetadataEventRecord) -> Result<Self, ConversionError> {
        Ok(Self {
            node_id: event.node_id,
            bytes: postcard::experimental::serialized_size(event)? as u64,
        })
    }
}

/// What one origin may write into a history window and has written, counted from the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawOriginBudget {
    pub document_id: Ulid,
    pub node_id: NodeId,
    pub event_limit: u32,
    pub byte_limit: u64,
    pub events: u32,
    pub encoded_bytes: u64,
}

/// This node's CRDT actor for one document. Reusing it keeps vector clocks bounded by the
/// number of writing nodes; the counter and last event id only ever grow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataActor {
    pub document_id: Ulid,
    pub actor: [u8; 32],
    pub counter: u64,
    pub last_event_id: Ulid,
    /// Actors and the first counter the realm permanently refused; those dots never apply.
    pub rejected: Vec<([u8; 32], u64)>,
}

impl MetadataActor {
    /// The next dot after `current`. A node without one, whose storage was reset, or whose
    /// actor had an edit refused starts a fresh actor, so it never repeats a dot.
    pub fn next(
        current: Option<&Self>,
        document_id: Ulid,
        node_id: NodeId,
        event_id: Ulid,
    ) -> Option<Self> {
        let rejected = current.map_or_else(Vec::new, |current| current.rejected.clone());
        match current {
            Some(current)
                if !current
                    .rejected
                    .iter()
                    .any(|(actor, _)| *actor == current.actor) =>
            {
                Some(Self {
                    document_id,
                    actor: current.actor,
                    counter: current.counter.checked_add(1)?,
                    last_event_id: event_id,
                    rejected,
                })
            }
            _ => {
                let mut hasher = blake3::Hasher::new();
                hasher.update(b"aruna-metadata-actor-v2\0");
                hasher.update(node_id.as_bytes());
                hasher.update(&document_id.to_bytes());
                hasher.update(&event_id.to_bytes());
                Some(Self {
                    document_id,
                    actor: *hasher.finalize().as_bytes(),
                    counter: 1,
                    last_event_id: event_id,
                    rejected,
                })
            }
        }
    }

    /// Records that the realm refused `(actor, counter)`; that dot and every later one of
    /// the same actor can never apply anywhere.
    pub fn reject(&mut self, actor: [u8; 32], counter: u64) {
        match self.rejected.iter_mut().find(|(known, _)| *known == actor) {
            Some((_, first)) => *first = (*first).min(counter),
            None => self.rejected.push((actor, counter)),
        }
    }

    /// Whether `(actor, counter)` depends on or is a refused dot.
    pub fn refused(&self, actor: [u8; 32], counter: u64) -> bool {
        self.rejected
            .iter()
            .any(|(known, first)| *known == actor && counter >= *first)
    }

    /// Removes refused dots from `clock`, so a new edit does not wait for them.
    pub fn strip(&self, clock: &mut VectorClock) {
        for (actor, first) in &self.rejected {
            let key = craqle::ActorId::from_bytes(*actor);
            if clock.0.get(&key).is_some_and(|seen| seen >= first) {
                match first.checked_sub(1).filter(|kept| *kept > 0) {
                    Some(kept) => {
                        clock.0.insert(key, kept);
                    }
                    None => {
                        clock.0.remove(&key);
                    }
                }
            }
        }
    }
}

pub fn raw_quotas(
    document_id: Ulid,
    origins: &[NodeId],
    creator: NodeId,
    create_bytes: u64,
) -> Option<Vec<RawOriginBudget>> {
    if create_bytes > RAW_BYTES_LIMIT || origins.is_empty() {
        return None;
    }
    let mut origins = origins.to_vec();
    origins.sort_unstable_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    origins.dedup();
    let creator_index = origins.iter().position(|origin| *origin == creator)?;
    let origin_count = u32::try_from(origins.len()).ok()?;
    let remaining_events = EVENT_LIMIT.checked_sub(1)?;
    let event_share = remaining_events / origin_count;
    let event_remainder = remaining_events % origin_count;
    let remaining_bytes = RAW_BYTES_LIMIT.checked_sub(create_bytes)?;
    let origin_count_bytes = u64::from(origin_count);
    let byte_share = remaining_bytes / origin_count_bytes;
    let byte_remainder = remaining_bytes % origin_count_bytes;

    let quotas = origins
        .into_iter()
        .enumerate()
        .map(|(index, node_id)| {
            let index = u64::try_from(index).ok()?;
            let creator = usize::try_from(index).ok()? == creator_index;
            let event_limit =
                event_share + u32::from(index < u64::from(event_remainder)) + u32::from(creator);
            let byte_limit =
                byte_share + u64::from(index < byte_remainder) + u64::from(creator) * create_bytes;
            Some(RawOriginBudget {
                document_id,
                node_id,
                event_limit,
                byte_limit,
                events: u32::from(creator),
                encoded_bytes: if creator { create_bytes } else { 0 },
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(quotas)
}

#[derive(Deserialize)]
struct MetadataRawContext<'a> {
    #[serde(borrow, rename = "@context")]
    context: &'a serde_json::value::RawValue,
}

/// Digest of a crate's `@context`, binding a revision to the terms it was
/// written against.
pub fn raw_context_digest(jsonld: &str) -> Result<[u8; 32], MetadataError> {
    let raw_context: MetadataRawContext = serde_json::from_str(jsonld)
        .map_err(|error| MetadataError::InvalidInput(error.to_string()))?;
    Ok(*blake3::hash(raw_context.context.get().as_bytes()).as_bytes())
}

/// The crate text an event installs as the raw base, if it is a base event. A batch event answers with
/// its authored crate: the replay only serves a document until its first merge renders the graph.
pub fn raw_base_jsonld(payload: &MetadataEventPayload) -> Option<&str> {
    match payload {
        MetadataEventPayload::RoCrate { jsonld }
        | MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::ReplaceRoCrate { jsonld },
            ..
        } => Some(jsonld),
        _ => None,
    }
}

/// The entity an event upserts onto the raw base, whether the root links it, and whether it
/// replaces the stored entity instead of patching it.
pub fn raw_upsert_entity(payload: &MetadataEventPayload) -> Option<(&str, (bool, bool))> {
    match payload {
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::UpsertDataEntity { jsonld },
            ..
        } => Some((jsonld, (true, false))),
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::ReplaceDataEntity { jsonld },
            ..
        } => Some((jsonld, (true, true))),
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::UpsertContextualEntity { jsonld },
            ..
        } => Some((jsonld, (false, false))),
        _ => None,
    }
}

/// The event whose whole text a replay of `events` starts from.
fn raw_base(events: &[MetadataEventRecord]) -> Option<&MetadataEventRecord> {
    let bases = events
        .iter()
        .filter(|event| raw_base_jsonld(&event.payload).is_some());
    bases.max_by_key(|event| event.event_id)
}

/// Whether the text that [`resolve_raw_revision`] makes of `events` holds a private change. One can
/// be here before it closes the document.
pub fn raw_holds_private(events: &[MetadataEventRecord]) -> bool {
    raw_base(events).is_some_and(|base| {
        let mut used = events.iter();
        used.any(|event| !event.record.public && event.event_id >= base.event_id)
    })
}

pub fn resolve_raw_revision(
    events: &[MetadataEventRecord],
) -> Result<Option<MetadataRawRevision>, MetadataError> {
    let Some(base) = raw_base(events) else {
        return Ok(None);
    };
    let Some(jsonld) = raw_base_jsonld(&base.payload) else {
        return Ok(None);
    };
    let context_digest = raw_context_digest(jsonld)?;
    let mut document: serde_json::Value = serde_json::from_str(jsonld)
        .map_err(|error| MetadataError::InvalidInput(error.to_string()))?;
    let mut updates = events
        .iter()
        .filter(|event| {
            let change = raw_upsert_entity(&event.payload).is_some()
                || raw_removed_entity(&event.payload).is_some();
            event.event_id > base.event_id && change
        })
        .collect::<Vec<_>>();
    updates.sort_by_key(|event| event.event_id);
    let mut winning_event_id = base.event_id;
    for event in updates {
        if apply_raw_event(&mut document, &event.payload)? {
            winning_event_id = event.event_id;
        }
    }
    let jsonld = serde_json::to_string(&document)
        .map_err(|error| MetadataError::InvalidInput(error.to_string()))?;
    let dataset_digest = craqle::canonicalize_jsonld(&jsonld)
        .ok()
        .map(|canonical| canonical.digest);
    Ok(Some(MetadataRawRevision {
        jsonld,
        winning_event_id,
        context_digest,
        dataset_digest,
        merged: None,
    }))
}

/// The entity a removal event drops from the raw revision, with its root link.
pub fn raw_removed_entity(payload: &MetadataEventPayload) -> Option<&str> {
    match payload {
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::RemoveDataEntity { id },
            ..
        } => Some(id),
        _ => None,
    }
}

/// Applies an event's entity change to a raw revision document; returns whether it had one.
pub fn apply_raw_event(
    document: &mut serde_json::Value,
    payload: &MetadataEventPayload,
) -> Result<bool, MetadataError> {
    if let Some((jsonld, mode)) = raw_upsert_entity(payload) {
        apply_raw_upsert(document, jsonld, mode)?;
        return Ok(true);
    }
    match raw_removed_entity(payload) {
        Some(id) => apply_raw_remove(document, id).map(|()| true),
        None => Ok(false),
    }
}

/// Drops one entity and the root's `hasPart` link to it; references from other entities stay.
pub fn apply_raw_remove(document: &mut serde_json::Value, id: &str) -> Result<(), MetadataError> {
    let terms = RawTerms::new(document);
    let entity_id = raw_entity_id(&serde_json::json!({ "@id": id }), &terms)
        .ok_or_else(|| MetadataError::InvalidInput("entity @id is missing".to_string()))?;
    let graph = document
        .as_object_mut()
        .and_then(|object| {
            object
                .iter_mut()
                .find_map(|(key, value)| terms.is_graph(key).then_some(value))
        })
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| {
            MetadataError::InvalidInput("RO-Crate @graph array is missing".to_string())
        })?;
    graph.retain(|entry| raw_entity_id(entry, &terms).as_deref() != Some(entity_id.as_str()));
    let root_id = raw_root_id(graph, &terms);
    let root = (graph.iter_mut())
        .find(|entry| raw_entity_id(entry, &terms).as_deref() == Some(root_id.as_str()))
        .and_then(serde_json::Value::as_object_mut);
    for (key, value) in root.into_iter().flatten() {
        if !terms.expands_to(key, &HAS_PART_KEYS) {
            continue;
        }
        let linked = |value: &serde_json::Value| {
            raw_entity_id(value, &terms).as_deref() == Some(entity_id.as_str())
        };
        match value {
            serde_json::Value::Array(values) => values.retain(|value| !linked(value)),
            single if linked(single) => *single = serde_json::Value::Array(Vec::new()),
            _ => {}
        }
    }
    Ok(())
}

/// The spellings of the root's `hasPart` key the raw revision recognizes.
const HAS_PART_KEYS: [&str; 4] = [
    "hasPart",
    "schema:hasPart",
    "http://schema.org/hasPart",
    "https://schema.org/hasPart",
];

/// The id of the crate root the metadata descriptor is about, else `./`.
fn raw_root_id(graph: &[serde_json::Value], terms: &RawTerms) -> String {
    graph
        .iter()
        .find(|entry| raw_entity_id(entry, terms).as_deref() == Some("ro-crate-metadata.json"))
        .and_then(serde_json::Value::as_object)
        .and_then(|descriptor| {
            descriptor.iter().find_map(|(key, value)| {
                terms
                    .expands_to(
                        key,
                        &[
                            "about",
                            "schema:about",
                            "http://schema.org/about",
                            "https://schema.org/about",
                        ],
                    )
                    .then(|| raw_entity_id(value, terms))
                    .flatten()
            })
        })
        .unwrap_or_else(|| "./".to_string())
}

pub fn apply_raw_upsert(
    document: &mut serde_json::Value,
    jsonld: &str,
    (link_root, replace): (bool, bool),
) -> Result<(), MetadataError> {
    let mut entity: serde_json::Value = serde_json::from_str(jsonld)
        .map_err(|error| MetadataError::InvalidInput(error.to_string()))?;
    let terms = RawTerms::new(document);
    let entity_id = raw_entity_id(&entity, &terms)
        .ok_or_else(|| MetadataError::InvalidInput("entity @id is missing".to_string()))?;
    if let Some(value) = entity.as_object_mut().and_then(|entity| {
        entity
            .iter_mut()
            .find_map(|(key, value)| terms.is_id(key).then_some(value))
    }) {
        *value = serde_json::Value::String(entity_id.clone());
    }
    let graph = document
        .as_object_mut()
        .and_then(|object| {
            object
                .iter_mut()
                .find_map(|(key, value)| terms.is_graph(key).then_some(value))
        })
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| {
            MetadataError::InvalidInput("RO-Crate @graph array is missing".to_string())
        })?;
    if let Some(existing) = graph
        .iter_mut()
        .find(|entry| raw_entity_id(entry, &terms).as_deref() == Some(entity_id.as_str()))
    {
        let existing = existing.as_object_mut().ok_or_else(|| {
            MetadataError::InvalidInput("RO-Crate entity must be an object".to_string())
        })?;
        if replace {
            existing.clear();
        }
        let update = entity.as_object().ok_or_else(|| {
            MetadataError::InvalidInput("entity payload must be an object".to_string())
        })?;
        for (property, value) in update {
            if terms.is_id(property) {
                existing.retain(|key, _| !terms.is_id(key));
            }
            existing.insert(property.clone(), value.clone());
        }
    } else {
        graph.push(entity);
    }
    if link_root {
        link_raw_entity(graph, &entity_id, &terms)?;
    }
    Ok(())
}

struct RawTerms {
    terms: HashMap<String, Option<String>>,
}

impl RawTerms {
    fn new(document: &serde_json::Value) -> Self {
        let mut terms = HashMap::new();
        if let Some(context) = document.get("@context") {
            collect_raw_terms(context, &mut terms);
        }
        Self { terms }
    }

    fn is_id(&self, key: &str) -> bool {
        key == "@id"
            || self
                .terms
                .get(key)
                .is_some_and(|iri| iri.as_deref() == Some("@id"))
    }

    fn is_graph(&self, key: &str) -> bool {
        key == "@graph"
            || self
                .terms
                .get(key)
                .is_some_and(|iri| iri.as_deref() == Some("@graph"))
    }

    fn expands_to(&self, key: &str, values: &[&str]) -> bool {
        match self.terms.get(key) {
            Some(Some(iri)) => values.contains(&iri.as_str()),
            Some(None) => false,
            None => values.contains(&key),
        }
    }

    fn term_matches(&self, term: &str, values: &[&str]) -> bool {
        match self.terms.get(term) {
            Some(Some(iri)) => values.contains(&iri.as_str()),
            Some(None) => false,
            None => true,
        }
    }
}

fn collect_raw_terms(context: &serde_json::Value, terms: &mut HashMap<String, Option<String>>) {
    match context {
        serde_json::Value::Array(values) => {
            for value in values {
                collect_raw_terms(value, terms);
            }
        }
        serde_json::Value::Object(values) => {
            for (term, definition) in values {
                let iri = match definition {
                    serde_json::Value::String(iri) => Some(iri.as_str()),
                    serde_json::Value::Object(definition) => {
                        definition.get("@id").and_then(serde_json::Value::as_str)
                    }
                    _ => None,
                };
                terms.insert(term.clone(), iri.map(str::to_string));
            }
        }
        _ => {}
    }
}

fn raw_entity_id(entity: &serde_json::Value, terms: &RawTerms) -> Option<String> {
    let id = entity
        .as_object()?
        .iter()
        .find_map(|(key, value)| terms.is_id(key).then(|| value.as_str()).flatten())?;
    Some(
        if id == "ro-crate-metadata.json"
            || id.starts_with("./")
            || id.starts_with("../")
            || id.starts_with('#')
            || id.starts_with("_:")
            || id.contains("://")
            || (id.contains(':') && !id.contains('/'))
        {
            id.to_string()
        } else {
            format!("./{id}")
        },
    )
}

fn link_raw_entity(
    graph: &mut [serde_json::Value],
    entity_id: &str,
    terms: &RawTerms,
) -> Result<(), MetadataError> {
    let root_id = raw_root_id(graph, terms);
    let root = graph
        .iter_mut()
        .find(|entry| raw_entity_id(entry, terms).as_deref() == Some(root_id.as_str()))
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| MetadataError::InvalidInput("RO-Crate root is missing".to_string()))?;
    let has_part = root
        .keys()
        .find(|key| terms.expands_to(key, &HAS_PART_KEYS))
        .cloned()
        .unwrap_or_else(|| {
            if terms.term_matches(
                "hasPart",
                &[
                    "schema:hasPart",
                    "http://schema.org/hasPart",
                    "https://schema.org/hasPart",
                ],
            ) {
                "hasPart".to_string()
            } else {
                "https://schema.org/hasPart".to_string()
            }
        });
    let reference = serde_json::json!({ "@id": entity_id });
    match root.get_mut(&has_part) {
        Some(serde_json::Value::Array(values))
            if values
                .iter()
                .any(|value| raw_entity_id(value, terms).as_deref() == Some(entity_id)) => {}
        Some(serde_json::Value::Array(values)) => values.push(reference),
        Some(value) if raw_entity_id(value, terms).as_deref() == Some(entity_id) => {}
        Some(value) => {
            *value = serde_json::Value::Array(vec![value.clone(), reference]);
        }
        None => {
            root.insert(has_part, serde_json::Value::Array(vec![reference]));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataLifecycleRecord {
    Upsert {
        event: Box<MetadataEventRecord>,
    },
    Delete {
        event: MetadataDeleteRecord,
    },
    /// An upsert whose author gave a commit message for its ARC snapshot.
    /// Stored rows depend on the variant order, so new variants go last.
    UpsertWithMessage {
        event: Box<MetadataEventRecord>,
        message: String,
    },
    /// A create with the persistent id that became active together with it, so the holders enter
    /// both from one event. A later change of the persistent id has an event of its own.
    Create {
        event: Box<MetadataEventRecord>,
        message: Option<String>,
        mapping: Box<PersistentIdMapping>,
    },
    /// A deletion that names what its author had seen. [`Self::Delete`] names nothing and is final.
    DeleteSeen {
        delete: Box<SeenDelete>,
    },
}

impl MetadataLifecycleRecord {
    /// The upsert of `event`, carrying `message` when the author gave one.
    pub fn for_event(event: MetadataEventRecord, message: Option<String>) -> Self {
        let event = Box::new(event);
        match message {
            Some(message) => Self::UpsertWithMessage { event, message },
            None => Self::Upsert { event },
        }
    }

    pub fn document_id(&self) -> Ulid {
        match self {
            Self::Upsert { event }
            | Self::UpsertWithMessage { event, .. }
            | Self::Create { event, .. } => event.record.document_id,
            Self::Delete { event } => event.tombstone.document_id,
            Self::DeleteSeen { delete } => delete.newest.tombstone.document_id,
        }
    }

    pub fn event_id(&self) -> Ulid {
        match self {
            Self::Upsert { event }
            | Self::UpsertWithMessage { event, .. }
            | Self::Create { event, .. } => event.event_id,
            Self::Delete { event } => event.event_id,
            Self::DeleteSeen { delete } => delete.newest.event_id,
        }
    }

    /// The upserted event; `None` for a delete.
    pub fn upsert(&self) -> Option<&MetadataEventRecord> {
        match self {
            Self::Upsert { event }
            | Self::UpsertWithMessage { event, .. }
            | Self::Create { event, .. } => Some(event),
            Self::Delete { .. } | Self::DeleteSeen { .. } => None,
        }
    }

    /// The deletion, whether final or not; `None` for an upsert.
    pub fn deletion(&self) -> Option<&MetadataDeleteRecord> {
        match self {
            Self::Delete { event } => Some(event),
            Self::DeleteSeen { delete } => Some(&delete.newest),
            Self::Upsert { .. } | Self::UpsertWithMessage { .. } | Self::Create { .. } => None,
        }
    }

    pub fn message(&self) -> Option<&str> {
        match self {
            Self::UpsertWithMessage { message, .. } => Some(message),
            Self::Create { message, .. } => message.as_deref(),
            Self::Upsert { .. } | Self::Delete { .. } | Self::DeleteSeen { .. } => None,
        }
    }

    /// The persistent id a create brings along.
    pub fn mapping(&self) -> Option<&PersistentIdMapping> {
        match self {
            Self::Create { mapping, .. } => Some(mapping),
            Self::Upsert { .. }
            | Self::UpsertWithMessage { .. }
            | Self::Delete { .. }
            | Self::DeleteSeen { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataDeleteRecord {
    pub event_id: Ulid,
    pub tombstone: GraphLifecycleRecord,
    #[serde(rename = "deleted_after_event_id")]
    pub deleted_after_id: Ulid,
}

impl MetadataDeleteRecord {
    /// The place among the deletions of a document.
    pub fn order(&self) -> (u64, Ulid) {
        (self.tombstone.updated_at_ms, self.event_id)
    }

    /// Whether this delete tombstones the document `document_id` of `group_id`.
    pub fn deletes_document(&self, group_id: GroupId, document_id: Ulid) -> bool {
        self.tombstone.is_deleted()
            && self.tombstone.group_id == group_id
            && self.tombstone.document_id == document_id
    }

    /// Whether this delete covers `record`: the same document and graph, and not older.
    pub fn covers_graph(&self, record: &GraphLifecycleRecord) -> bool {
        self.deletes_document(record.group_id, record.document_id)
            && self.tombstone.graph_iri == record.graph_iri
            && self.tombstone.updated_at_ms >= record.updated_at_ms
    }
}

/// CRDT actor used when materializing `event_id` into the local graph store,
/// identical on every holder so replayed materializations dedupe exactly.
pub fn deterministic_materialization_actor(event_id: Ulid) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"aruna-metadata-materialization-v1\0");
    hasher.update(&event_id.to_bytes());
    *hasher.finalize().as_bytes()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaterializationState {
    Pending,
    Materialized,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializationStatusRecord {
    pub document_id: Ulid,
    pub event_id: Ulid,
    pub graph_iri: String,
    pub context_digest: Option<[u8; 32]>,
    pub dataset_digest: Option<[u8; 32]>,
    pub state: MaterializationState,
    pub attempts: u32,
    /// Application-level failures only; infrastructure errors retry without
    /// counting so an overloaded node never gives up on a document.
    pub failures: u32,
    pub last_error: Option<String>,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IriIndexRecord {
    pub document_id: Ulid,
    pub document_cursor: Ulid,
    pub predicate_iri: String,
    pub object_iri: String,
    pub subject_iris: Vec<String>,
}

impl MaterializationStatusRecord {
    pub fn pending(event: &MetadataEventRecord, updated_at_ms: u64) -> Self {
        Self {
            document_id: event.record.document_id,
            event_id: event.event_id,
            graph_iri: event.record.graph_iri.clone(),
            context_digest: None,
            dataset_digest: None,
            state: MaterializationState::Pending,
            attempts: 0,
            failures: 0,
            last_error: None,
            updated_at_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataMaterializationRecord {
    pub document_id: Ulid,
    pub event_id: Ulid,
    pub due_at_ms: u64,
    /// Total tries; drives retry backoff and stale-duplicate detection.
    pub attempts: u32,
    /// Application-level failures only; the attempt cap tests this counter so a
    /// storm of timeouts cannot park a job.
    pub failures: u32,
    /// How often this job was already parked. Carried across requeue so the
    /// dead-letter backoff of a poison document keeps growing.
    pub parks: u32,
}

/// A job that exhausted its failure budget. Kept so the queue drain can pick it
/// up again later: parking must never silently drop a document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetterRecord {
    pub job: MetadataMaterializationRecord,
    pub last_error: String,
    pub parked_at_ms: u64,
    /// How often this job has been parked; drives the requeue backoff.
    pub parks: u32,
    pub requeue_at_ms: u64,
}

impl MetadataMaterializationRecord {
    pub fn new(event: &MetadataEventRecord, due_at_ms: u64) -> Self {
        Self {
            document_id: event.record.document_id,
            event_id: event.event_id,
            due_at_ms,
            attempts: 0,
            failures: 0,
            parks: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphPruneRecord {
    pub graph_iri: String,
    pub due_at_ms: u64,
    pub attempts: u32,
    pub last_error: Option<String>,
}

impl GraphPruneRecord {
    pub fn new(graph_iri: String, due_at_ms: u64) -> Self {
        Self {
            graph_iri,
            due_at_ms,
            attempts: 0,
            last_error: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyRoCrateRequest {
    pub graph_iri: String,
    pub jsonld: String,
    pub policy: MetadataGraphPolicy,
    #[serde(default)]
    pub durability: MetadataRequestDurability,
    #[serde(default)]
    pub deterministic_actor: Option<[u8; 32]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataDocumentView {
    pub record: MetadataRegistryRecord,
    pub jsonld: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataRoCratePage {
    pub jsonld: String,
    pub total_data_entities: usize,
    pub returned_data_entities: usize,
    pub next_offset: Option<usize>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MetadataSearchHit {
    pub document_id: String,
    pub group_id: String,
    pub document_path: String,
    pub graph_iri: String,
    pub subject_iri: String,
    pub score: f32,
    pub title: String,
    pub snippet: Option<String>,
    /// `rdf:type` IRIs of the matched subject, so a caller can tell a file
    /// entity from the dataset it belongs to. Capped by the answering node.
    pub subject_types: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataDot {
    pub actor: [u8; 32],
    pub counter: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataClockRelation {
    Equal,
    LocalAhead,
    RemoteAhead,
    Concurrent,
}

/// A short version of a graph: it changes with every applied dot, also a late, older one.
pub fn graph_version(clock: &VectorClock) -> String {
    let bytes = postcard::to_allocvec(clock).unwrap_or_default();
    hex::encode(blake3::hash(&bytes).as_bytes())
}

pub fn compare_metadata_clocks(local: &VectorClock, remote: &VectorClock) -> MetadataClockRelation {
    let mut local_ahead = false;
    let mut remote_ahead = false;

    for actor in local.0.keys().chain(remote.0.keys()) {
        let local = local.0.get(actor).copied().unwrap_or_default();
        let remote = remote.0.get(actor).copied().unwrap_or_default();
        if local > remote {
            local_ahead = true;
        }
        if remote > local {
            remote_ahead = true;
        }
    }

    match (local_ahead, remote_ahead) {
        (false, false) => MetadataClockRelation::Equal,
        (true, false) => MetadataClockRelation::LocalAhead,
        (false, true) => MetadataClockRelation::RemoteAhead,
        (true, true) => MetadataClockRelation::Concurrent,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataQuadOp {
    Add {
        subject: String,
        predicate: String,
        object: String,
        dot: MetadataDot,
    },
    Remove {
        subject: String,
        predicate: String,
        object: String,
        witnessed: VectorClock,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataBatch {
    pub graph_iri: String,
    pub actor: [u8; 32],
    pub counter: u64,
    pub base_clock: VectorClock,
    pub ops: Vec<MetadataQuadOp>,
    pub timestamp_millis: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GraphLifecycleStatus {
    /// Gone for good: its rows and its graph are removed.
    Deleted,
    /// Deleted for every reader, but kept, as a change that no deletion had seen brings it back.
    Hidden,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphLifecycleRecord {
    pub graph_iri: String,
    pub realm_id: RealmId,
    pub group_id: GroupId,
    pub document_id: Ulid,
    pub status: GraphLifecycleStatus,
    pub updated_at_ms: u64,
}

impl GraphLifecycleRecord {
    pub fn deleted(
        graph_iri: String,
        realm_id: RealmId,
        group_id: GroupId,
        document_id: Ulid,
        updated_at_ms: u64,
    ) -> Self {
        Self {
            graph_iri,
            realm_id,
            group_id,
            document_id,
            status: GraphLifecycleStatus::Deleted,
            updated_at_ms,
        }
    }

    /// The same record for a graph that is only hidden.
    pub fn hidden(self) -> Self {
        Self {
            status: GraphLifecycleStatus::Hidden,
            ..self
        }
    }

    /// Whether no reader may see the graph.
    pub fn is_deleted(&self) -> bool {
        match self.status {
            GraphLifecycleStatus::Deleted | GraphLifecycleStatus::Hidden => true,
        }
    }

    /// Whether the graph never comes back, so that its rows may go.
    pub fn is_final(&self) -> bool {
        matches!(self.status, GraphLifecycleStatus::Deleted)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataQueryResults {
    Solutions(Vec<BTreeMap<String, String>>),
    Boolean(bool),
    Graph(Vec<(String, String, String)>),
}

impl MetadataQueryResults {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Solutions(_) => "solutions",
            Self::Boolean(_) => "boolean",
            Self::Graph(_) => "graph",
        }
    }

    /// Records the kind and size of these results on a query span.
    pub fn record_on(&self, span: &tracing::Span) {
        span.record("result", self.kind());
        match self {
            Self::Solutions(rows) => span.record("row_count", rows.len() as u64),
            Self::Boolean(_) => span.record("row_count", 1u64),
            Self::Graph(triples) => span.record("triple_count", triples.len() as u64),
        };
    }
}

/// A row of SPARQL solutions: variable name to term text.
pub type SolutionRow = std::collections::BTreeMap<String, String>;

/// CPU-bound work on query results that the graph runs off the async workers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeJob {
    /// The union of partition results in the order the `ORDER BY` of `partition` names.
    Order {
        partition: String,
        results: Vec<MetadataQueryResults>,
    },
    /// How many leading rows order equal to the first one under the order of `partition`.
    Ties {
        partition: String,
        rows: Vec<SolutionRow>,
    },
    /// The two side queries of the bounded join `query`, when it is one.
    Plan { query: String },
    /// The rows of both sides of the bounded join `query` plans, joined.
    Join {
        query: String,
        left: Vec<SolutionRow>,
        right: Vec<SolutionRow>,
    },
}

/// What a merge produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeOutput {
    Rows(MetadataQueryResults),
    Tied(usize),
    /// The side queries of a bounded join, or `None` for every other query.
    Sides(Option<[String; 2]>),
}

/// Why a merge produced nothing.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MergeError {
    /// The rows exceed the result byte budget.
    #[error("the merged result is too large")]
    TooLarge,
    /// The query cannot be merged this way; the text says why.
    #[error("{0}")]
    Refused(String),
    /// The time budget ran out.
    #[error("the merge ran out of time")]
    Cancelled,
    #[error("the merge failed: {0}")]
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataEffect {
    ValidateCreateCrate {
        request: Box<MetadataCrateRequest>,
    },
    ValidateRoCrate {
        request: ApplyRoCrateRequest,
    },
    CreateCrate {
        request: Box<MetadataCrateRequest>,
    },
    ApplyRoCrate {
        request: ApplyRoCrateRequest,
    },
    SetGraphPolicy {
        graph_iri: String,
        policy: MetadataGraphPolicy,
    },
    AddGraphPeer {
        graph_iri: String,
        node_id: NodeId,
    },
    /// The document sync topic of one graph, bound or derived; answers `GraphTopic`.
    GraphTopic {
        graph_iri: String,
    },
    /// Binds the graph to the sync topic this node already holds; answers `TopicChanged`.
    BindTopic {
        graph_iri: String,
    },
    /// Creates the graph's sync topic with `members`; answers `TopicChanged`.
    MintTopic {
        graph_iri: String,
        members: std::collections::BTreeSet<NodeId>,
    },
    /// Adds `peers` to the graph's sync topic; answers `TopicChanged`.
    AddTopicPeers {
        graph_iri: String,
        peers: Vec<NodeId>,
    },
    GetGraphPolicy {
        graph_iri: String,
    },
    ExportRoCrate {
        graph_iri: String,
    },
    ExportRoCrateSummary {
        graph_iri: String,
    },
    ExportRoCratePage {
        graph_iri: String,
        offset: Option<usize>,
        after: Option<String>,
        limit: usize,
    },
    DeleteGraph {
        graph_iri: String,
    },
    ListGraphs,
    /// Builds the graph store's query indexes when they are missing.
    EnsureIndexes,
    ContainsGraph {
        graph_iri: String,
    },
    /// Whether the graph already applied dot `(actor, counter)`.
    ContainsDot {
        graph_iri: String,
        actor: [u8; 32],
        counter: u64,
    },
    // Device replicas
    GraphSnapshot {
        graph_iri: String,
    },
    /// Exports the graph together with the [`graph_version`] it was exported at.
    ExportVersioned {
        graph_iri: String,
    },
    InstallSnapshot {
        graph_iri: String,
        snapshot: Box<GraphReplicaSnapshot>,
    },
    // OR-Set metadata graphs
    /// Plans `source` as dot `(actor, counter)` without changing the graph. A counter above
    /// one depends on the actor's previous dot, so replicas apply one actor's batches in order.
    PlanBatch {
        graph_iri: String,
        actor: [u8; 32],
        counter: u64,
        source: MetadataBatchSource,
    },
    MergeBatch {
        graph_iri: String,
        batch: MetadataBatch,
    },
    /// Stages `changes`, each a change of one graph or a question about it, in a new write
    /// transaction that the asking run then owns: its later storage calls join it, its outcome
    /// commits it. Only its first storage call may be this one, and never in a group of calls.
    StageGraphs {
        changes: Vec<MetadataEffect>,
        /// Registry rows the run writes in the same transaction. They tell who may read the graphs
        /// from then on, so a read that runs meanwhile knows which it has to check again.
        records: Vec<MetadataRegistryRecord>,
    },
    // Profile checks of unsaved candidates; nothing is committed.
    /// Structural RO-Crate findings of a candidate that carries no Profile tag.
    CheckStructure {
        jsonld: String,
    },
    /// Evaluates a candidate against one Profile revision's shapes.
    CheckProfile {
        shapes: crate::profile_shapes::ProfileShapes,
        jsonld: String,
    },
    /// The shape sources this node keeps of one Profile revision.
    CachedShapes {
        profile_id: Ulid,
        revision: Ulid,
    },
    /// Keeps the fetched shape sources of one Profile revision.
    CacheShapes {
        profile_id: Ulid,
        revision: Ulid,
        shapes: Vec<String>,
    },
    /// Merges query results off the async workers within `budget`.
    MergeRows {
        job: MergeJob,
        budget: std::time::Duration,
    },
    /// The title of a document: the name of its graph's root entity, else its path.
    DescribeTitle {
        graph_iri: String,
        document_path: String,
    },
    /// Every `(subject, predicate, object)` triple of a graph whose object is an IRI.
    IriReferences {
        graph_iri: String,
    },
    /// The summary of a graph at a document cursor, from this node's summary cache when it
    /// holds that cursor.
    ExportSummaryAt {
        graph_iri: String,
        cursor: Ulid,
    },
    /// Keeps the summary of a graph in this node's summary cache for a document cursor.
    KeepSummary {
        graph_iri: String,
        cursor: Ulid,
        jsonld: String,
    },
    /// Writes the graph store and its sync journal to disk.
    FlushGraph,
    // This node's caches.
    /// The generation of the registry records, read before a write whose row is told later.
    CacheGeneration,
    /// Tells of changed registry rows, so no kept query result from before them is used again.
    CacheRecords {
        records: Vec<MetadataRegistryRecord>,
        generation: Option<u64>,
    },
    /// Tells of a removed registry row, like `CacheRecords`.
    UncacheRecord {
        document_id: Ulid,
    },
    /// A distributed query result this node's query cache holds under `key`, with the
    /// invalidation stamp taken before the read.
    QueryCacheGet {
        key: [u8; 32],
    },
    /// Keeps a complete distributed query result under `key`, unless anything it depends on
    /// changed since `stamp`.
    QueryCachePut {
        key: [u8; 32],
        stamp: [u64; 2],
        results: MetadataQueryResults,
        nodes_queried: usize,
    },
    /// The kept counts of the registry records, an old table included.
    RecordCounts,
    /// Keeps the counts of a scan of all registry records that took `took_ms`.
    KeepCounts {
        counts: std::sync::Arc<record_counts::RecordCounts>,
        took_ms: u64,
    },
    /// The query cache's current stamp, taken before a read whose result it may keep.
    QueryCacheStamp,
    /// Whether a write changed who may read one of `graph_iris` after the count `since` of a query
    /// cache stamp, and of which of them only the registry tells. It may name too many.
    ChangedGraphs {
        graph_iris: Vec<String>,
        since: u64,
    },
    /// Waits up to 5 seconds while this node builds graphs slower than new documents arrive, then
    /// answers `CreateNoted`, or [`MetadataError::NodeBusy`] if the create is `refusable`.
    AwaitCreate {
        /// Whether another node forwarded the create.
        forwarded: bool,
        refusable: bool,
    },
    /// A create ended after its wait without a stored document; answers `CreateNoted`.
    CreateFailed,
    /// A batch built the graphs of `count` creates this node stored, each at its first try. The
    /// newest of them had waited `lag_ms`; answers `CreateNoted`.
    CreatesBuilt {
        count: u64,
        lag_ms: u64,
    },
    /// Whether the deletion cache marks `graph_iri` deleted, an expired mark included.
    DeletionMark {
        graph_iri: String,
    },
    /// Caches whether `graph_iri` is deleted, as its lifecycle row says.
    MarkDeletion {
        graph_iri: String,
        deleted: bool,
    },
    /// Drops a deleted graph's cached registry rows and marks it deleted.
    ForgetGraph {
        graph_iri: String,
    },
    // Reads within a scope an operation decided.
    /// One SPARQL query over the graphs of `scope`.
    QueryScope {
        scope: graph_scope::GraphScope,
        sparql: String,
    },
    /// A text search over the graphs of `scope`, each hit named and described by its record.
    SearchScope {
        scope: graph_scope::GraphScope,
        query: String,
        limit: usize,
        watermark: Option<rank::SearchWatermark>,
    },
    /// Describes one subject of each record's graph, as search hits of equal score.
    DescribeHits {
        skipped: usize,
        targets: Vec<(MetadataRegistryRecord, String)>,
    },
}

impl MetadataEffect {
    /// A stable label for logs and traces.
    pub fn kind(&self) -> &'static str {
        match self {
            MetadataEffect::ValidateCreateCrate { .. } => "validate_create_crate",
            MetadataEffect::ValidateRoCrate { .. } => "validate_rocrate",
            MetadataEffect::CreateCrate { .. } => "create_crate",
            MetadataEffect::ApplyRoCrate { .. } => "apply_rocrate",
            MetadataEffect::SetGraphPolicy { .. } => "set_graph_policy",
            MetadataEffect::AddGraphPeer { .. } => "add_graph_peer",
            MetadataEffect::GraphTopic { .. } => "graph_topic",
            MetadataEffect::BindTopic { .. } => "bind_topic",
            MetadataEffect::MintTopic { .. } => "mint_topic",
            MetadataEffect::AddTopicPeers { .. } => "add_topic_peers",
            MetadataEffect::GetGraphPolicy { .. } => "get_graph_policy",
            MetadataEffect::ExportRoCrate { .. } => "export_rocrate",
            MetadataEffect::ExportRoCrateSummary { .. } => "export_rocrate_summary",
            MetadataEffect::ExportRoCratePage { .. } => "export_rocrate_page",
            MetadataEffect::DeleteGraph { .. } => "delete_graph",
            MetadataEffect::ListGraphs => "list_graphs",
            MetadataEffect::EnsureIndexes => "ensure_indexes",
            MetadataEffect::ContainsGraph { .. } => "contains_graph",
            MetadataEffect::ContainsDot { .. } => "contains_dot",
            MetadataEffect::PlanBatch { .. } => "plan_batch",
            MetadataEffect::MergeBatch { .. } => "merge_batch",
            MetadataEffect::StageGraphs { .. } => "stage_graphs",
            MetadataEffect::GraphSnapshot { .. } => "graph_snapshot",
            MetadataEffect::ExportVersioned { .. } => "export_versioned",
            MetadataEffect::InstallSnapshot { .. } => "install_snapshot",
            MetadataEffect::CheckStructure { .. } => "check_structure",
            MetadataEffect::CheckProfile { .. } => "check_profile",
            MetadataEffect::CachedShapes { .. } => "cached_shapes",
            MetadataEffect::CacheShapes { .. } => "cache_shapes",
            MetadataEffect::ExportSummaryAt { .. } => "export_summary_at",
            MetadataEffect::KeepSummary { .. } => "keep_summary",
            MetadataEffect::DescribeTitle { .. } => "describe_title",
            MetadataEffect::IriReferences { .. } => "iri_references",
            MetadataEffect::MergeRows { .. } => "merge_rows",
            MetadataEffect::FlushGraph => "flush_graph",
            MetadataEffect::CacheGeneration => "cache_generation",
            MetadataEffect::CacheRecords { .. } => "cache_records",
            MetadataEffect::UncacheRecord { .. } => "uncache_record",
            MetadataEffect::RecordCounts => "record_counts",
            MetadataEffect::KeepCounts { .. } => "keep_counts",
            MetadataEffect::QueryCacheStamp => "query_cache_stamp",
            MetadataEffect::ChangedGraphs { .. } => "changed_graphs",
            MetadataEffect::AwaitCreate { .. } => "await_create",
            MetadataEffect::CreateFailed => "create_failed",
            MetadataEffect::CreatesBuilt { .. } => "creates_built",
            MetadataEffect::DeletionMark { .. } => "deletion_mark",
            MetadataEffect::MarkDeletion { .. } => "mark_deletion",
            MetadataEffect::ForgetGraph { .. } => "forget_graph",
            MetadataEffect::QueryScope { .. } => "query_scope",
            MetadataEffect::SearchScope { .. } => "search_scope",
            MetadataEffect::DescribeHits { .. } => "describe_hits",
            MetadataEffect::QueryCacheGet { .. } => "query_cache_get",
            MetadataEffect::QueryCachePut { .. } => "query_cache_put",
        }
    }

    /// The graph this effect acts on; the first requested graph of a search or query.
    pub fn graph_iri(&self) -> Option<String> {
        match self {
            MetadataEffect::ValidateCreateCrate { request } => Some(request.graph_iri.clone()),
            MetadataEffect::ValidateRoCrate { request } => Some(request.graph_iri.clone()),
            MetadataEffect::CreateCrate { request } => Some(request.graph_iri.clone()),
            MetadataEffect::ApplyRoCrate { request } => Some(request.graph_iri.clone()),
            MetadataEffect::SetGraphPolicy { graph_iri, .. }
            | MetadataEffect::AddGraphPeer { graph_iri, .. }
            | MetadataEffect::GraphTopic { graph_iri }
            | MetadataEffect::BindTopic { graph_iri }
            | MetadataEffect::MintTopic { graph_iri, .. }
            | MetadataEffect::AddTopicPeers { graph_iri, .. }
            | MetadataEffect::GetGraphPolicy { graph_iri }
            | MetadataEffect::ExportRoCrate { graph_iri }
            | MetadataEffect::ExportRoCrateSummary { graph_iri }
            | MetadataEffect::ExportSummaryAt { graph_iri, .. }
            | MetadataEffect::KeepSummary { graph_iri, .. }
            | MetadataEffect::DescribeTitle { graph_iri, .. }
            | MetadataEffect::IriReferences { graph_iri }
            | MetadataEffect::DeleteGraph { graph_iri }
            | MetadataEffect::ContainsGraph { graph_iri }
            | MetadataEffect::ContainsDot { graph_iri, .. }
            | MetadataEffect::GraphSnapshot { graph_iri }
            | MetadataEffect::ExportVersioned { graph_iri }
            | MetadataEffect::InstallSnapshot { graph_iri, .. }
            | MetadataEffect::PlanBatch { graph_iri, .. }
            | MetadataEffect::MergeBatch { graph_iri, .. } => Some(graph_iri.clone()),
            MetadataEffect::ExportRoCratePage { graph_iri, .. } => Some(graph_iri.clone()),
            MetadataEffect::ListGraphs
            | MetadataEffect::EnsureIndexes
            | MetadataEffect::StageGraphs { .. }
            | MetadataEffect::ChangedGraphs { .. }
            | MetadataEffect::CheckStructure { .. }
            | MetadataEffect::CheckProfile { .. }
            | MetadataEffect::CachedShapes { .. }
            | MetadataEffect::CacheShapes { .. }
            | MetadataEffect::FlushGraph
            | MetadataEffect::MergeRows { .. }
            | MetadataEffect::CacheGeneration
            | MetadataEffect::CacheRecords { .. }
            | MetadataEffect::UncacheRecord { .. }
            | MetadataEffect::QueryCacheGet { .. }
            | MetadataEffect::QueryCachePut { .. }
            | MetadataEffect::RecordCounts
            | MetadataEffect::KeepCounts { .. }
            | MetadataEffect::QueryCacheStamp
            | MetadataEffect::AwaitCreate { .. }
            | MetadataEffect::CreateFailed
            | MetadataEffect::CreatesBuilt { .. }
            | MetadataEffect::DeletionMark { .. }
            | MetadataEffect::MarkDeletion { .. }
            | MetadataEffect::ForgetGraph { .. }
            | MetadataEffect::QueryScope { .. }
            | MetadataEffect::SearchScope { .. }
            | MetadataEffect::DescribeHits { .. } => None,
        }
    }

    /// Whether a successful run of this effect changes a graph.
    pub fn mutates_graph(&self) -> bool {
        matches!(
            self,
            MetadataEffect::CreateCrate { .. }
                | MetadataEffect::ApplyRoCrate { .. }
                | MetadataEffect::SetGraphPolicy { .. }
                | MetadataEffect::AddGraphPeer { .. }
                | MetadataEffect::DeleteGraph { .. }
                | MetadataEffect::InstallSnapshot { .. }
                | MetadataEffect::MergeBatch { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetadataEvent {
    ValidationResult {
        graph_iri: String,
    },
    CreateCrateResult {
        graph_iri: String,
        batch: MetadataBatch,
    },
    ApplyRoCrateResult {
        graph_iri: String,
        batch: MetadataBatch,
    },
    GraphPolicySet {
        graph_iri: String,
    },
    GraphPeerAdded {
        graph_iri: String,
        node_id: NodeId,
    },
    GraphTopic {
        topic: irokle::TopicId,
    },
    /// The graph's sync topic binding or membership changed as asked.
    TopicChanged,
    GraphPolicyResult {
        graph_iri: String,
        policy: MetadataGraphPolicy,
    },
    RoCrateExportResult {
        graph_iri: String,
        jsonld: String,
    },
    RoCrateSummaryResult {
        graph_iri: String,
        jsonld: String,
    },
    RoCratePageResult {
        graph_iri: String,
        page: Box<MetadataRoCratePage>,
    },
    SearchResult {
        hits: Vec<MetadataSearchHit>,
    },
    QueryResult {
        results: MetadataQueryResults,
    },
    GraphDeleted {
        graph_iri: String,
    },
    GraphListResult {
        graph_iris: Vec<String>,
    },
    /// The graph store's query indexes exist.
    IndexesReady,
    ContainsGraphResult {
        graph_iri: String,
        exists: bool,
    },
    ContainsDotResult {
        graph_iri: String,
        contains: bool,
    },
    // Device replicas
    VersionedExport {
        graph_iri: String,
        jsonld: String,
        version: String,
    },
    GraphSnapshotResult {
        graph_iri: String,
        snapshot: Box<GraphReplicaSnapshot>,
    },
    SnapshotInstalled {
        graph_iri: String,
        applied: bool,
    },
    // OR-Set metadata graphs
    BatchPlanned {
        graph_iri: String,
        batch: MetadataBatch,
    },
    BatchMerged {
        graph_iri: String,
        applied: bool,
    },
    /// The open transaction with the staged changes and the answer to each in their order. A
    /// change that was refused left nothing in the transaction.
    GraphsStaged {
        txn_id: TxnId,
        answers: Vec<MetadataEvent>,
    },
    /// A record that a read within a checked scope rested on changed its readers meanwhile, so
    /// the read answers nothing.
    ScopeMoved,
    /// Whether an asked graph got other readers, and those that may have or may get them now.
    ChangedGraphs {
        moved: bool,
        graph_iris: Vec<String>,
    },
    /// The graph store is on disk.
    GraphFlushed,
    /// The generation of the registry records; a change answers with the one after it.
    CacheGeneration {
        generation: u64,
    },
    /// The merged rows or tie count, or why there are none.
    RowsMerged {
        result: Result<MergeOutput, MergeError>,
    },
    /// The title of a document, or `None` when it has neither a name nor a path.
    DocumentTitle {
        title: Option<String>,
    },
    /// The IRI-object triples of one graph, as `(subject, predicate, object)`.
    IriReferences {
        references: Vec<(String, String, String)>,
    },
    /// The query cache's stamp and its entry, if it holds a current one; a store answers
    /// without an entry.
    QueryCacheEntry {
        stamp: [u64; 2],
        entry: Option<Box<(MetadataQueryResults, usize)>>,
    },
    /// The kept counts of the registry records, if any, and whether they are still fresh.
    RecordCounts {
        counts: Option<(std::sync::Arc<record_counts::RecordCounts>, bool)>,
    },
    CountsKept,
    /// Whether the query cache kept a result.
    QueryCacheStored {
        accepted: bool,
    },
    CreateNoted,
    /// Whether the deletion cache marks the graph deleted.
    DeletionMark {
        deleted: bool,
    },
    /// The deletion cache took a mark.
    DeletionMarked,
    /// The kept shape sources of one Profile revision, if any; a store answers with `None`.
    ProfileShapes {
        shapes: Option<Vec<String>>,
    },
    /// The verdict of a structure or Profile check, or why there is none.
    ProfileChecked {
        report: Result<
            Box<crate::profile_shapes::ProfileShaclReport>,
            crate::profile_shapes::ProfileShaclError,
        >,
    },
    Error {
        graph_iri: Option<String>,
        error: MetadataError,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MetadataError {
    #[error("channel closed")]
    ChannelClosed,
    #[error("invalid effect type")]
    InvalidEffect,
    #[error("metadata backend unavailable")]
    HandleMissing,
    #[error("backend task failed: {0}")]
    TaskJoin(String),
    #[error("invalid metadata input: {0}")]
    InvalidInput(String),
    /// A query ran out of time here; another node or a later try may still answer it.
    #[error("{0}")]
    TimedOut(String),
    #[error("metadata validation failed: {0:?}")]
    Validation(Vec<MetadataValidationViolation>),
    #[error("metadata profile validation failed: {0:?}")]
    ProfileValidation(Vec<ProfileValidationFinding>),
    #[error("metadata graph not found")]
    GraphNotFound,
    /// Durability failure while persisting backend state. Infrastructure, not the
    /// document: retrying it is always valid.
    #[error("metadata persist failed: {0}")]
    Persist(String),
    /// Storage adapter failure, kept typed so callers can tell an overloaded
    /// node from a payload the backend will never accept.
    #[error("metadata storage error: {0}")]
    Storage(#[from] StorageError),
    /// Local transport capacity or policy prevented sending the request before any peer
    /// contact; retryable and never attributable to the remote peer.
    #[error("local metadata transport unavailable: {0}")]
    LocalUnavailable(String),
    #[error("metadata backend error: {0}")]
    Backend(String),
    /// A batch depends on events this replica has not merged yet; it applies once they arrive.
    #[error("metadata causal dependencies missing: {0}")]
    MissingDependencies(String),
    /// Documents arrive faster than their graphs are built. Nothing of the create was stored.
    #[error("this node cannot keep up with new documents; nothing was stored")]
    NodeBusy,
}

impl MetadataError {
    /// A missing graph is a durable registry row whose materialization has not
    /// caught up, which the read API already reports as service unavailable. Only a
    /// rejected document stays permanent.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::ProfileValidation(findings) => {
                !findings.is_empty()
                    && findings.iter().all(|finding| {
                        matches!(
                            finding.code.as_str(),
                            "profile_unavailable" | "validator_unavailable"
                        )
                    })
            }
            Self::Validation(_) | Self::InvalidInput(_) | Self::InvalidEffect => false,
            Self::Storage(error) => error.is_transient(),
            _ => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataValidationViolation {
    pub code: String,
    pub message: String,
    pub pointer: String,
    pub entity_id: Option<String>,
}

impl From<craqle::CrateViolation> for MetadataValidationViolation {
    fn from(violation: craqle::CrateViolation) -> Self {
        Self {
            code: violation.code.to_string(),
            message: violation.message,
            pointer: violation.pointer,
            entity_id: violation.entity_id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileValidationSeverity {
    Violation,
    Warning,
    Info,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileValidationCompleteness {
    Complete,
    Incomplete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileValidationFinding {
    pub code: String,
    pub severity: ProfileValidationSeverity,
    pub focus_node: Option<String>,
    pub path: Option<String>,
    pub rule: String,
    pub message: String,
    /// Registry event id of the evaluated Profile revision, or `builtin`.
    pub profile_revision: Option<String>,
    pub completeness: ProfileValidationCompleteness,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileValidationState {
    NotProfiled,
    Valid,
    Invalid,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileValidationStatus {
    pub document_id: Ulid,
    /// The newest event of the validated render, if a build wrote the status.
    pub dataset_revision: Ulid,
    pub state: ProfileValidationState,
    /// Absent for a built-in Profile, which no registry row defines.
    pub profile_id: Option<Ulid>,
    pub profile_iri: Option<String>,
    pub profile_revision: Option<String>,
    pub evaluator: String,
    pub validated_at_ms: Option<u64>,
    pub findings: Vec<ProfileValidationFinding>,
    pub completeness: ProfileValidationCompleteness,
    pub stale_reason: Option<String>,
    /// Digest of the validated render. Freshness is keyed by this, because a
    /// merge can leave the displayed revision behind the newest event.
    pub dataset_digest: Option<[u8; 32]>,
}

#[cfg(test)]
mod specification_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod actor_tests;
