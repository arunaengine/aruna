//! Defines metadata auth tokens, crate events, raw revisions and validation records, and holds
//! the payloads and messages nodes exchange about metadata.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap};

use craqle::{GraphReplicaSnapshot, VectorClock};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

use crate::errors::StorageError;
use crate::id::NodeId;
use crate::structs::identity::auth::AuthContext;
use crate::structs::identity::realm::RealmId;
use crate::structs::storage::metadata_registry::{MetadataAuditOperation, MetadataRegistryRecord};
use crate::types::GroupId;
use crate::user::id::UserId;

pub mod api;
pub mod protocol;
pub mod rank;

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

#[cfg(test)]
mod specification_tests {
    use super::{CRATE_PROFILE_IRI, is_builtin_profile, is_rocrate_specification};

    #[test]
    fn community_profiles_markers() {
        assert!(is_rocrate_specification("https://w3id.org/ro/crate/1.3"));
        assert!(is_rocrate_specification(
            "https://w3id.org/ro/wfrun/workflow/0.5"
        ));
        assert!(is_rocrate_specification(
            "https://w3id.org/workflowhub/workflow-ro-crate/1.0"
        ));
        assert!(!is_rocrate_specification(
            "https://w3id.org/aruna/profile/01J"
        ));
        assert!(!is_rocrate_specification("https://example.org/profile"));
    }

    #[test]
    fn builtin_profile_tags() {
        // The built-in Profile must tag, so it is never a bare version marker.
        assert!(is_builtin_profile(CRATE_PROFILE_IRI));
        assert!(!is_rocrate_specification(CRATE_PROFILE_IRI));
        assert!(!is_builtin_profile("https://w3id.org/ro/wfrun/process/0.4"));
        for iri in [super::ZENODO_PROFILE_IRI, super::INVENIO_PROFILE_IRI] {
            assert!(is_builtin_profile(iri) && !is_rocrate_specification(iri));
        }
    }
}

/// Credential a forwarded metadata or job-control request carries to the holder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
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
    /// controlled by `ARUNA_FJALL_PERSIST_MODE`: `buffer` flushes to OS buffers, while `sync_all` waits for
    /// Fjall's data-and-metadata fsync path.
    #[default]
    Durable,
    /// Use when the metadata event has already been accepted by the WAL path. Craqle/document-sync
    /// projection persistence may be deferred, but this does not upgrade the WAL write beyond the
    /// configured Fjall persist mode.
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
    ReplaceRoCrate {
        jsonld: String,
    },
    UpsertDataEntity {
        jsonld: String,
    },
    UpsertContextualEntity {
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
            Self::ReplaceRoCrate { .. } => MetadataAuditOperation::ReplaceRoCrate,
            Self::UpsertDataEntity { .. } => MetadataAuditOperation::UpsertDataEntity,
            Self::UpsertContextualEntity { .. } => MetadataAuditOperation::UpsertContextualEntity,
            Self::ApplyBatch { authored, .. } => authored.audit_operation(),
            Self::Checkpoint { .. } => MetadataAuditOperation::Checkpoint,
        }
    }

    pub fn requires_existing_graph(&self) -> bool {
        matches!(
            self,
            Self::ReplaceRoCrate { .. }
                | Self::UpsertDataEntity { .. }
                | Self::UpsertContextualEntity { .. }
                | Self::ApplyBatch { .. }
                | Self::Checkpoint { .. }
        )
    }

    pub fn materialization_kind(&self) -> &'static str {
        match self {
            Self::Scaffold { .. } => "scaffold",
            Self::RoCrate { .. } => "rocrate",
            Self::ReplaceRoCrate { .. } => "replace_rocrate",
            Self::UpsertDataEntity { .. } => "upsert_data_entity",
            Self::UpsertContextualEntity { .. } => "upsert_contextual_entity",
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataRawRevision {
    /// The displayed revision: the last render that passed profile validation.
    pub jsonld: String,
    /// The last event whose merge is reflected in `jsonld`.
    pub winning_event_id: Ulid,
    pub context_digest: [u8; 32],
    pub dataset_digest: Option<[u8; 32]>,
    pub merged: Option<MetadataMergedRevision>,
}

/// The merged graph render while it fails profile validation. The editor opens
/// it so the owner can fix the document; export keeps serving the displayed one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataMergedRevision {
    pub jsonld: String,
    pub findings: u32,
}

/// Most registry records one metadata read may take as candidates.
pub const REGISTRY_CANDIDATE_LIMIT: usize = 1024;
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

/// What the history budget needs of one logged event, so a write never decodes the events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventSize {
    pub node_id: NodeId,
    /// The length of the event's stored encoding.
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
        | MetadataEventPayload::ReplaceRoCrate { jsonld }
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
        MetadataEventPayload::UpsertDataEntity { jsonld }
        | MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::UpsertDataEntity { jsonld },
            ..
        } => Some((jsonld, (true, false))),
        MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::ReplaceDataEntity { jsonld },
            ..
        } => Some((jsonld, (true, true))),
        MetadataEventPayload::UpsertContextualEntity { jsonld }
        | MetadataEventPayload::ApplyBatch {
            authored: MetadataBatchSource::UpsertContextualEntity { jsonld },
            ..
        } => Some((jsonld, (false, false))),
        _ => None,
    }
}

pub fn resolve_raw_revision(
    events: &[MetadataEventRecord],
) -> Result<Option<MetadataRawRevision>, MetadataError> {
    let Some(base) = events
        .iter()
        .filter(|event| raw_base_jsonld(&event.payload).is_some())
        .max_by_key(|event| (event.record.updated_at_ms, event.event_id))
    else {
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
            Self::Upsert { event } | Self::UpsertWithMessage { event, .. } => {
                event.record.document_id
            }
            Self::Delete { event } => event.tombstone.document_id,
        }
    }

    pub fn event_id(&self) -> Ulid {
        match self {
            Self::Upsert { event } | Self::UpsertWithMessage { event, .. } => event.event_id,
            Self::Delete { event } => event.event_id,
        }
    }

    /// The upserted event; `None` for a delete.
    pub fn upsert(&self) -> Option<&MetadataEventRecord> {
        match self {
            Self::Upsert { event } | Self::UpsertWithMessage { event, .. } => Some(event),
            Self::Delete { .. } => None,
        }
    }

    pub fn message(&self) -> Option<&str> {
        match self {
            Self::UpsertWithMessage { message, .. } => Some(message),
            Self::Upsert { .. } | Self::Delete { .. } => None,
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
pub struct UpsertEntityRequest {
    pub graph_iri: String,
    pub jsonld: String,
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
    Deleted,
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

    pub fn is_deleted(&self) -> bool {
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
    UpsertDataEntity {
        request: UpsertEntityRequest,
    },
    UpsertContextualEntity {
        request: UpsertEntityRequest,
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
    /// Writes the graph store and its sync journal to disk.
    FlushGraph,
    // This node's registry cache.
    /// The generation of the registry cache, read before a write whose row it caches later.
    CacheGeneration,
    /// Caches registry rows; with a generation, only when no fill or removal happened since.
    CacheRecords {
        records: Vec<MetadataRegistryRecord>,
        generation: Option<u64>,
    },
    /// Drops one document's row from the registry cache.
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
    /// The live registry rows of one group, when the registry cache holds a fresh copy.
    CachedGroup {
        group_id: GroupId,
    },
    /// The registry cache's snapshot, an expired one included, with its generation.
    RegistrySnapshot,
    /// Stores a registry fill and the deletion state of its graphs, unless the registry cache
    /// changed since `generation`.
    StoreRegistry {
        records: Vec<MetadataRegistryRecord>,
        lifecycle: Vec<(String, bool)>,
        generation: u64,
    },
    /// Re-stamps the deletion states a read resolved, unless the registry cache changed since
    /// `generation`.
    RefreshLifecycle {
        lifecycle: Vec<(String, bool)>,
        generation: u64,
    },
    /// The query cache's current stamp, taken before a read whose result it may keep.
    QueryCacheStamp,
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
    /// One SPARQL query over exactly `graph_iris`, failing on a missing one, or, when not
    /// `exact`, over those of them the store holds.
    QueryScope {
        graph_iris: Vec<String>,
        exact: bool,
        sparql: String,
    },
    /// A text search over the graphs of `records`, each hit named and described by its record;
    /// `exact` as for a query.
    SearchScope {
        records: Vec<MetadataRegistryRecord>,
        exact: bool,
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
            MetadataEffect::UpsertDataEntity { .. } => "upsert_data_entity",
            MetadataEffect::UpsertContextualEntity { .. } => "upsert_contextual_entity",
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
            MetadataEffect::GraphSnapshot { .. } => "graph_snapshot",
            MetadataEffect::ExportVersioned { .. } => "export_versioned",
            MetadataEffect::InstallSnapshot { .. } => "install_snapshot",
            MetadataEffect::CheckStructure { .. } => "check_structure",
            MetadataEffect::CheckProfile { .. } => "check_profile",
            MetadataEffect::CachedShapes { .. } => "cached_shapes",
            MetadataEffect::CacheShapes { .. } => "cache_shapes",
            MetadataEffect::ExportSummaryAt { .. } => "export_summary_at",
            MetadataEffect::DescribeTitle { .. } => "describe_title",
            MetadataEffect::IriReferences { .. } => "iri_references",
            MetadataEffect::MergeRows { .. } => "merge_rows",
            MetadataEffect::FlushGraph => "flush_graph",
            MetadataEffect::CacheGeneration => "cache_generation",
            MetadataEffect::CacheRecords { .. } => "cache_records",
            MetadataEffect::UncacheRecord { .. } => "uncache_record",
            MetadataEffect::CachedGroup { .. } => "cached_group",
            MetadataEffect::RegistrySnapshot => "registry_snapshot",
            MetadataEffect::StoreRegistry { .. } => "store_registry",
            MetadataEffect::RefreshLifecycle { .. } => "refresh_lifecycle",
            MetadataEffect::QueryCacheStamp => "query_cache_stamp",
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
            MetadataEffect::UpsertDataEntity { request }
            | MetadataEffect::UpsertContextualEntity { request } => Some(request.graph_iri.clone()),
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
            | MetadataEffect::CheckStructure { .. }
            | MetadataEffect::CheckProfile { .. }
            | MetadataEffect::CachedShapes { .. }
            | MetadataEffect::CacheShapes { .. }
            | MetadataEffect::FlushGraph
            | MetadataEffect::MergeRows { .. }
            | MetadataEffect::CacheGeneration
            | MetadataEffect::CacheRecords { .. }
            | MetadataEffect::UncacheRecord { .. }
            | MetadataEffect::CachedGroup { .. }
            | MetadataEffect::QueryCacheGet { .. }
            | MetadataEffect::QueryCachePut { .. }
            | MetadataEffect::RegistrySnapshot
            | MetadataEffect::StoreRegistry { .. }
            | MetadataEffect::RefreshLifecycle { .. }
            | MetadataEffect::QueryCacheStamp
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
                | MetadataEffect::UpsertDataEntity { .. }
                | MetadataEffect::UpsertContextualEntity { .. }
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
    EntityUpsertResult {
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
    /// The graph store and its sync journal are on disk.
    GraphFlushed,
    /// The registry cache generation; a cache change answers with the generation after it.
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
    /// The cached registry rows of one group, or `None` without a fresh copy.
    CachedGroup {
        records: Option<Vec<MetadataRegistryRecord>>,
    },
    /// The registry cache's snapshot, whether it is still fresh, and the cache generation.
    RegistrySnapshot {
        records: Option<std::sync::Arc<Vec<MetadataRegistryRecord>>>,
        fresh: bool,
        generation: u64,
    },
    /// Whether a registry fill or deletion refresh was kept.
    /// Whether the query cache kept a result.
    QueryCacheStored {
        accepted: bool,
    },
    RegistryStored {
        accepted: bool,
    },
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
    /// The last event merged into the validated render; display only.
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
mod tests {
    use super::{
        EVENT_LIMIT, GraphLifecycleRecord, MetadataBearerToken, MetadataClockRelation,
        MetadataDeleteRecord, MetadataEventPayload, MetadataEventRecord, MetadataLifecycleRecord,
        MetadataQueryResults, ProfileValidationCompleteness, ProfileValidationSeverity,
        ProfileValidationState, ProfileValidationStatus, RAW_BYTES_LIMIT, apply_raw_remove,
        apply_raw_upsert, compare_metadata_clocks, raw_quotas, resolve_raw_revision,
    };
    use crate::id::NodeId;
    use crate::structs::identity::realm::RealmId;
    use crate::structs::placement::record::PlacementRef;
    use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
    use crate::user::id::UserId;
    use craqle::{ActorId, VectorClock};
    use std::collections::BTreeMap;
    use ulid::Ulid;

    #[test]
    fn compares_metadata_clocks() {
        let empty = VectorClock::default();
        let local = VectorClock(BTreeMap::from([(ActorId::from_bytes([1u8; 32]), 2)]));
        let remote = VectorClock(BTreeMap::from([(ActorId::from_bytes([1u8; 32]), 1)]));
        let concurrent = VectorClock(BTreeMap::from([(ActorId::from_bytes([2u8; 32]), 1)]));

        assert_eq!(
            compare_metadata_clocks(&empty, &empty),
            MetadataClockRelation::Equal
        );
        assert_eq!(
            compare_metadata_clocks(&local, &remote),
            MetadataClockRelation::LocalAhead
        );
        assert_eq!(
            compare_metadata_clocks(&remote, &local),
            MetadataClockRelation::RemoteAhead
        );
        assert_eq!(
            compare_metadata_clocks(&local, &concurrent),
            MetadataClockRelation::Concurrent
        );
    }

    #[test]
    fn metadata_query_variants() {
        assert_eq!(
            MetadataQueryResults::Solutions(Vec::new()).kind(),
            "solutions"
        );
        assert_eq!(MetadataQueryResults::Boolean(true).kind(), "boolean");
        assert_eq!(MetadataQueryResults::Graph(Vec::new()).kind(), "graph");
    }

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    #[test]
    fn logs_event_size() {
        let event = create_event(Ulid::from(1), Ulid::from(2));
        let entries = crate::storage_entries::logged_event_entries(&event).expect("entries");
        let [(log_space, log_key, log), (size_space, size_key, size)] = entries.as_slice() else {
            panic!("an event log row and a size row");
        };
        assert_eq!(*log_space, crate::keyspaces::EVENT_LOG_KEYSPACE);
        assert_eq!(*size_space, crate::keyspaces::EVENT_SIZE_KEYSPACE);
        assert_eq!(size_key, log_key, "both rows share the event log key");
        let size: super::EventSize = postcard::from_bytes(size).expect("size decodes");
        assert_eq!(size.node_id, event.node_id);
        assert_eq!(size.bytes, log.len() as u64);
    }

    fn create_event(document_id: Ulid, event_id: Ulid) -> MetadataEventRecord {
        let realm_id = RealmId::from_bytes([8u8; 32]);
        let group_id = Ulid::generate();
        let document_path = "datasets/lifecycle";
        let record = MetadataRegistryRecord {
            realm_id,
            group_id,
            document_id,
            document_path: document_path.to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: true,
            permission_path: MetadataRegistryRecord::permission_path_for(
                &realm_id,
                group_id,
                document_path,
                document_id,
            ),
            placement: PlacementRef::NIL,
            holder_node_ids: vec![node(1)],
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: event_id,
            last_event_id: event_id,
        };
        MetadataEventRecord {
            event_id,
            record,
            user_id: UserId::local(Ulid::generate(), realm_id),
            node_id: node(1),
            payload: MetadataEventPayload::Scaffold {
                name: "Lifecycle".to_string(),
                description: "Lifecycle envelope".to_string(),
                date_published: "2026-01-01".to_string(),
                license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            },
            occurred_at_ms: 1,
        }
    }

    fn raw_event(
        document_id: Ulid,
        event_id: Ulid,
        updated_at_ms: u64,
        payload: MetadataEventPayload,
    ) -> MetadataEventRecord {
        let mut event = create_event(document_id, event_id);
        event.record.updated_at_ms = updated_at_ms;
        event.record.last_event_id = event_id;
        event.occurred_at_ms = updated_at_ms;
        event.payload = payload;
        event
    }

    #[test]
    fn raw_quotas_sum() {
        let document_id = Ulid::generate();
        let create = create_event(document_id, Ulid::from_parts(1, 1));
        let create_bytes = u64::try_from(postcard::to_allocvec(&create).unwrap().len()).unwrap();
        let budgets = raw_quotas(
            document_id,
            &[node(2), node(1), node(2)],
            node(2),
            create_bytes,
        )
        .unwrap();

        let mut expected = [node(1), node(2)];
        expected.sort_unstable_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        assert_eq!(budgets.len(), 2);
        assert_eq!(budgets[0].node_id, expected[0]);
        assert_eq!(budgets[1].node_id, expected[1]);
        assert_eq!(
            budgets.iter().map(|budget| budget.event_limit).sum::<u32>(),
            EVENT_LIMIT
        );
        assert_eq!(
            budgets.iter().map(|budget| budget.byte_limit).sum::<u64>(),
            RAW_BYTES_LIMIT
        );
        let creator = budgets
            .iter()
            .find(|budget| budget.node_id == node(2))
            .unwrap();
        assert_eq!(creator.events, 1);
        assert_eq!(creator.encoded_bytes, create_bytes);
        assert!(
            budgets
                .iter()
                .all(|budget| budget.events <= budget.event_limit)
        );
    }

    #[test]
    fn raw_quotas_reject() {
        let document_id = Ulid::generate();
        assert!(raw_quotas(document_id, &[], node(1), 0).is_none());
        assert!(raw_quotas(document_id, &[node(1)], node(2), 0).is_none());
        assert!(raw_quotas(document_id, &[node(1)], node(1), RAW_BYTES_LIMIT + 1,).is_none());
    }

    #[test]
    fn raw_revision_replays() {
        let document_id = Ulid::generate();
        let base_id = Ulid::from_parts(2, 0);
        let context_id = Ulid::from_parts(3, 0);
        let data_id = Ulid::from_parts(4, 0);
        let base = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "about": { "@id": "./" }
                },
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": "crate"
                },
                {
                    "@id": "#person",
                    "@type": "Person",
                    "name": "before",
                    "affiliation": { "@id": "#org" }
                }
            ]
        });
        let events = vec![
            raw_event(
                document_id,
                base_id,
                2,
                MetadataEventPayload::RoCrate {
                    jsonld: base.to_string(),
                },
            ),
            raw_event(
                document_id,
                context_id,
                3,
                MetadataEventPayload::UpsertContextualEntity {
                    jsonld: serde_json::json!({
                        "@id": "#person",
                        "@type": "Person",
                        "name": "after"
                    })
                    .to_string(),
                },
            ),
            raw_event(
                document_id,
                data_id,
                4,
                MetadataEventPayload::UpsertDataEntity {
                    jsonld: serde_json::json!({
                        "@id": "data/file.txt",
                        "@type": "File",
                        "name": "file"
                    })
                    .to_string(),
                },
            ),
        ];

        let revision = resolve_raw_revision(&events).unwrap().unwrap();
        let raw: serde_json::Value = serde_json::from_str(&revision.jsonld).unwrap();
        let graph = raw["@graph"].as_array().unwrap();
        let person = graph
            .iter()
            .find(|entry| entry["@id"] == "#person")
            .unwrap();
        assert_eq!(person["name"], "after");
        assert_eq!(person["affiliation"]["@id"], "#org");
        let root = graph.iter().find(|entry| entry["@id"] == "./").unwrap();
        assert_eq!(root["hasPart"][0]["@id"], "./data/file.txt");
        assert_eq!(revision.winning_event_id, data_id);
    }

    #[test]
    fn raw_uses_lww() {
        let document_id = Ulid::generate();
        let newer_id = Ulid::from_parts(2, 0);
        let later_id = Ulid::from_parts(3, 0);
        let document = |name: &str| {
            serde_json::json!({
                "@context": "https://w3id.org/ro/crate/1.2/context",
                "@graph": [{ "@id": "./", "@type": "Dataset", "name": name }]
            })
            .to_string()
        };
        let events = vec![
            raw_event(
                document_id,
                newer_id,
                10,
                MetadataEventPayload::RoCrate {
                    jsonld: document("winner"),
                },
            ),
            raw_event(
                document_id,
                later_id,
                9,
                MetadataEventPayload::ReplaceRoCrate {
                    jsonld: document("later event"),
                },
            ),
        ];

        let revision = resolve_raw_revision(&events).unwrap().unwrap();
        let raw: serde_json::Value = serde_json::from_str(&revision.jsonld).unwrap();
        assert_eq!(raw["@graph"][0]["name"], "winner");
        assert_eq!(revision.winning_event_id, newer_id);
    }

    #[test]
    fn raw_context_digest() {
        let document_id = Ulid::generate();
        let event_id = Ulid::from_parts(2, 0);
        let jsonld = r#"{"@context":[ "https://w3id.org/ro/crate/1.2/context" ],"@graph":[]}"#;
        let events = vec![raw_event(
            document_id,
            event_id,
            1,
            MetadataEventPayload::RoCrate {
                jsonld: jsonld.to_string(),
            },
        )];

        let revision = resolve_raw_revision(&events).unwrap().unwrap();
        assert_eq!(
            revision.context_digest,
            *blake3::hash(br#"[ "https://w3id.org/ro/crate/1.2/context" ]"#).as_bytes()
        );
        assert!(revision.dataset_digest.is_some());
    }

    #[test]
    fn raw_aliases_apply() {
        let mut document = serde_json::json!({
            "@context": [
                "https://w3id.org/ro/crate/1.2/context",
                {
                    "items": "@graph",
                    "node": "@id",
                    "relation": "http://schema.org/about",
                    "parts": "http://schema.org/hasPart"
                }
            ],
            "items": [
                {
                    "node": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "relation": {"node": "./"}
                },
                {
                    "node": "./",
                    "@type": "Dataset",
                    "parts": []
                }
            ]
        });
        let entity = serde_json::json!({
            "node": "data/a.txt",
            "@type": "File",
            "name": "a"
        })
        .to_string();

        apply_raw_upsert(&mut document, &entity, (true, false)).unwrap();

        assert_eq!(document["items"][2]["node"], "./data/a.txt");
        assert_eq!(document["items"][1]["parts"][0]["@id"], "./data/a.txt");
    }

    #[test]
    fn raw_remove_drops() {
        // The entity and the root's link go; another entity's reference to it stays.
        let mut document = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {"@id": "ro-crate-metadata.json", "about": {"@id": "./"}},
                {"@id": "./", "@type": "Dataset",
                 "hasPart": [{"@id": "./a.txt"}, {"@id": "./b.txt"}]},
                {"@id": "./a.txt", "@type": "File", "name": "a"},
                {"@id": "./b.txt", "@type": "File", "name": "b"},
                {"@id": "#notes", "@type": "CreativeWork", "about": {"@id": "./a.txt"}}
            ]
        });
        apply_raw_remove(&mut document, "a.txt").unwrap();
        let graph = document["@graph"].as_array().unwrap();
        assert!(graph.iter().all(|entity| entity["@id"] != "./a.txt"));
        assert_eq!(graph[1]["hasPart"], serde_json::json!([{"@id": "./b.txt"}]));
        assert_eq!(graph[3]["about"]["@id"], "./a.txt");
    }

    #[test]
    fn raw_replace_drops() {
        let mut document = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {"@id": "./", "@type": "Dataset", "hasPart": [{"@id": "./a.txt"}]},
                {"@id": "./a.txt", "@type": "File", "name": "a", "contentSize": "5"}
            ]
        });
        let entity = r#"{"@id":"./a.txt","@type":"File","name":"b"}"#;
        apply_raw_upsert(&mut document, entity, (true, true)).unwrap();
        let file = &document["@graph"][1];
        assert_eq!(file["name"], "b");
        assert!(file.get("contentSize").is_none());
        assert_eq!(document["@graph"][0]["hasPart"][0]["@id"], "./a.txt");
    }

    #[test]
    fn raw_overrides_preserved() {
        let mut document = serde_json::json!({
            "@context": [
                "https://w3id.org/ro/crate/1.2/context",
                {
                    "about": "https://example.test/about",
                    "hasPart": "https://example.test/hasPart"
                }
            ],
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "http://schema.org/about": {"@id": "./"}
                },
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "hasPart": "preserved"
                }
            ]
        });
        let entity = serde_json::json!({
            "@id": "data/a.txt",
            "@type": "File"
        })
        .to_string();

        apply_raw_upsert(&mut document, &entity, (true, false)).unwrap();

        assert_eq!(document["@graph"][1]["hasPart"], "preserved");
        assert_eq!(
            document["@graph"][1]["https://schema.org/hasPart"][0]["@id"],
            "./data/a.txt"
        );
    }

    #[test]
    fn metadata_document_event() {
        let document_id = Ulid::generate();
        let event_id = Ulid::generate();
        let create = create_event(document_id, event_id);

        let lifecycle = MetadataLifecycleRecord::Upsert {
            event: Box::new(create.clone()),
        };

        assert_eq!(lifecycle.document_id(), document_id);
        assert_eq!(lifecycle.event_id(), event_id);
        assert_eq!(
            postcard::from_bytes::<MetadataLifecycleRecord>(
                &postcard::to_allocvec(&lifecycle).expect("lifecycle serializes")
            )
            .expect("lifecycle decodes"),
            lifecycle
        );
    }

    #[test]
    fn lifecycle_variant_tags() {
        // Postcard encodes the variant index first; stored rows and sync ops depend on it.
        let create = create_event(Ulid::from(1), Ulid::from(2));
        let plain = MetadataLifecycleRecord::for_event(create.clone(), None);
        let noted = MetadataLifecycleRecord::for_event(create.clone(), Some("Add run".into()));
        let old = postcard::to_allocvec(&plain).expect("lifecycle serializes");
        let new = postcard::to_allocvec(&noted).expect("lifecycle serializes");

        assert_eq!(old[0], 0);
        assert_eq!(new[0], 2);
        assert_eq!(
            old[1..],
            postcard::to_allocvec(&create).expect("event serializes")[..]
        );
        let decoded: MetadataLifecycleRecord = postcard::from_bytes(&new).expect("decodes");
        assert_eq!(decoded.message(), Some("Add run"));
        assert_eq!(decoded.upsert(), Some(&create));
        assert_eq!(plain.message(), None);
    }

    #[test]
    fn metadata_document_fence() {
        let document_id = Ulid::generate();
        let event_id = Ulid::generate();
        let deleted_after_id = Ulid::generate();
        let realm_id = RealmId::from_bytes([9u8; 32]);
        let group_id = Ulid::generate();
        let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
        let tombstone =
            GraphLifecycleRecord::deleted(graph_iri.clone(), realm_id, group_id, document_id, 2);

        let lifecycle = MetadataLifecycleRecord::Delete {
            event: MetadataDeleteRecord {
                event_id,
                tombstone: tombstone.clone(),
                deleted_after_id,
            },
        };

        assert_eq!(lifecycle.document_id(), document_id);
        assert_eq!(lifecycle.event_id(), event_id);
        let MetadataLifecycleRecord::Delete { event } = lifecycle else {
            panic!("expected delete lifecycle record");
        };
        assert_eq!(event.tombstone, tombstone);
        assert_eq!(event.deleted_after_id, deleted_after_id);
    }

    #[test]
    fn debug_hides_token() {
        // A peer reply logged with `?` must never print the credential.
        let token = MetadataBearerToken::new("super-secret-value").unwrap();
        let rendered = format!("{token:?}");
        assert!(!rendered.contains("super-secret-value"));
        assert!(format!("{:?}", Some(token)).contains("redacted"));
    }

    #[test]
    fn legacy_revision_decodes() {
        // A Ulid postcard-encodes as its 26 character text, so rows written
        // while the revision was a Ulid decode into the current String field.
        #[derive(serde::Serialize)]
        struct LegacyFinding {
            code: String,
            severity: ProfileValidationSeverity,
            focus_node: Option<String>,
            path: Option<String>,
            rule: String,
            message: String,
            profile_revision: Option<Ulid>,
            completeness: ProfileValidationCompleteness,
        }

        #[derive(serde::Serialize)]
        struct LegacyStatus {
            document_id: Ulid,
            dataset_revision: Ulid,
            state: ProfileValidationState,
            profile_id: Option<Ulid>,
            profile_iri: Option<String>,
            profile_revision: Option<Ulid>,
            evaluator: String,
            validated_at_ms: Option<u64>,
            findings: Vec<LegacyFinding>,
            completeness: ProfileValidationCompleteness,
            stale_reason: Option<String>,
            dataset_digest: Option<[u8; 32]>,
        }

        let revision = Ulid::generate();
        let legacy = LegacyStatus {
            document_id: Ulid::generate(),
            dataset_revision: Ulid::generate(),
            state: ProfileValidationState::Invalid,
            profile_id: Some(Ulid::generate()),
            profile_iri: Some("https://example.org/profile".to_string()),
            profile_revision: Some(revision),
            evaluator: "shacl".to_string(),
            validated_at_ms: Some(7),
            findings: vec![LegacyFinding {
                code: "missing".to_string(),
                severity: ProfileValidationSeverity::Violation,
                focus_node: None,
                path: None,
                rule: "rule".to_string(),
                message: "message".to_string(),
                profile_revision: Some(revision),
                completeness: ProfileValidationCompleteness::Complete,
            }],
            completeness: ProfileValidationCompleteness::Complete,
            stale_reason: None,
            dataset_digest: Some([3u8; 32]),
        };

        let bytes = postcard::to_allocvec(&legacy).unwrap();
        let decoded: ProfileValidationStatus = postcard::from_bytes(&bytes).unwrap();

        assert_eq!(decoded.profile_revision, Some(revision.to_string()));
        assert_eq!(
            decoded.findings[0].profile_revision,
            Some(revision.to_string())
        );
    }
}

#[cfg(test)]
mod actor_tests {
    use super::*;

    #[test]
    fn actors_stay_distinct() {
        let node = iroh::SecretKey::from_bytes(&[3; 32]).public();
        let document = Ulid::from(1);
        let first = MetadataActor::next(None, document, node, Ulid::from(10)).expect("first");
        assert_eq!(first.counter, 1);
        let second =
            MetadataActor::next(Some(&first), document, node, Ulid::from(11)).expect("next");
        assert_eq!((second.actor, second.counter), (first.actor, 2));
        // A node that lost its record must not reuse the old actor's dots.
        let reset = MetadataActor::next(None, document, node, Ulid::from(12)).expect("reset");
        assert_ne!(reset.actor, first.actor);
        let other = MetadataActor::next(None, Ulid::from(2), node, Ulid::from(10)).expect("other");
        assert_ne!(other.actor, first.actor);
    }

    #[test]
    fn refused_actor_retires() {
        let node = iroh::SecretKey::from_bytes(&[3; 32]).public();
        let document = Ulid::from(1);
        let first = MetadataActor::next(None, document, node, Ulid::from(5)).expect("first");
        let mut second =
            MetadataActor::next(Some(&first), document, node, Ulid::from(6)).expect("second");
        second.reject(first.actor, 2);
        assert!(second.refused(first.actor, 2) && second.refused(first.actor, 3));
        assert!(!second.refused(first.actor, 1));
        let fresh =
            MetadataActor::next(Some(&second), document, node, Ulid::from(7)).expect("fresh");
        assert_ne!(fresh.actor, first.actor);
        assert_eq!(fresh.counter, 1);
        assert_eq!(fresh.rejected, vec![(first.actor, 2)]);
        let mut clock = VectorClock::default();
        clock.advance(craqle::ActorId::from_bytes(first.actor), 3);
        clock.advance(craqle::ActorId::from_bytes([9; 32]), 4);
        fresh.strip(&mut clock);
        assert_eq!(
            clock.0.get(&craqle::ActorId::from_bytes(first.actor)),
            Some(&1)
        );
        assert_eq!(clock.0.get(&craqle::ActorId::from_bytes([9; 32])), Some(&4));
    }
}
