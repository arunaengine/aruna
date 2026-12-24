//! Builds the job ids, report rows, crate documents, update payloads, admin conflicts, realm
//! records, peer byte edits and the environment guard that tests of several crates share.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The environment guard sets and removes variables, which edition 2024 makes unsafe.
#![allow(unsafe_code)]

use craqle::VectorClock;
use serde_json::{Value, json};
use ulid::Ulid;

use crate::admin_documents::AdminDocumentDot;
use crate::document::{AppliedStep, DocumentChange, DocumentEvent, DocumentTarget};
use crate::document_apply::events::ApplyEventPlan;
use crate::document_apply::followups::{FollowUpNode, QueuedApply};
use crate::id::NodeId;
use crate::metadata::{MetadataBatch, MetadataBatchSource, MetadataEventPayload};
use crate::reducer::{AdminConflict, AdminConflictValue};
use crate::structs::execution::job::identity::JobId;
use crate::structs::execution::job::input::{ImportReportDetail, ImportReportRow, ReasonCode};
use crate::structs::identity::auth::NodeCapabilities;
use crate::structs::identity::realm::{OidcProviderConfig, RealmId};
use crate::structs::placement::record::{FIRST_GRANTABLE_HANDLE, PlacementRef};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::structs::sync_quarantine::SyncQuarantineIdentity;
use crate::structured_id::{BucketId, PlacementHandle};

/// A job id at `timestamp_ms` in the first grantable handle and bucket 0.
pub fn job_at(timestamp_ms: u64, nonce: u64) -> JobId {
    JobId::from_parts(
        timestamp_ms,
        PlacementHandle::new(FIRST_GRANTABLE_HANDLE).unwrap(),
        BucketId::new(0).unwrap(),
        nonce,
    )
    .unwrap()
}

/// An import report row that says `entry_key` was imported under its own name.
pub fn report_row(entry_key: &str) -> ImportReportRow {
    ImportReportRow {
        entry_key: entry_key.to_string(),
        code: ReasonCode::Imported,
        message: None,
        detail: ImportReportDetail {
            archive_path: entry_key.to_string(),
            target_key: Some(entry_key.to_string()),
            version_id: None,
            blake3: None,
            size: None,
            arn: None,
            w3id: None,
            validation: None,
        },
    }
}

/// A plain RO-Crate 1.2 metadata document with `parts` and the `extra` graph entities.
pub fn crate_document(parts: Value, extra: Vec<Value>) -> Value {
    let mut graph = vec![
        json!({"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
            "about": {"@id": "./"}, "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}}),
        json!({"@id": "./", "@type": "Dataset", "name": "Plain", "description": "Plain crate",
            "datePublished": "2026-09-28", "hasPart": parts,
            "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}),
    ];
    graph.extend(extra);
    json!({"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": graph})
}

/// The payload of an update event whose author sent `authored`, with an empty batch.
pub fn batch_payload(authored: MetadataBatchSource) -> MetadataEventPayload {
    MetadataEventPayload::ApplyBatch {
        batch: MetadataBatch {
            graph_iri: "urn:graph".to_string(),
            actor: [7u8; 32],
            counter: 1,
            base_clock: VectorClock::default(),
            ops: Vec::new(),
            timestamp_millis: 1,
        },
        authored,
    }
}

/// The realm whose key comes from `seed`, and what a management node of it signs with.
pub fn realm_signer(seed: u8) -> (RealmId, NodeCapabilities) {
    let key = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
    let realm_id = RealmId::from_bytes(key.verifying_key().to_bytes());
    let capabilities = NodeCapabilities::management_node(key);
    (realm_id, capabilities.expect("the realm key encodes"))
}

/// An admin document dot of the node with key seed `seed`.
pub fn admin_dot(seed: u8) -> AdminDocumentDot {
    AdminDocumentDot {
        event_id: Ulid::from_bytes([seed; 16]),
        origin_node_id: iroh::SecretKey::from_bytes(&[seed; 32]).public(),
        origin_seq: u64::from(seed),
    }
}

/// A conflict at `path` between the values `value-<first_seed>` and `value-<second_seed>`.
pub fn admin_conflict(path: &str, first_seed: u8, second_seed: u8) -> AdminConflict {
    AdminConflict {
        path: path.to_string(),
        values: vec![
            AdminConflictValue {
                value: Some(format!("value-{first_seed}")),
                dot: admin_dot(first_seed),
            },
            AdminConflictValue {
                value: Some(format!("value-{second_seed}")),
                dot: admin_dot(second_seed),
            },
        ],
    }
}

/// An OIDC provider `id` whose issuer ends in `issuer_suffix`.
pub fn oidc_provider(id: &str, issuer_suffix: &str) -> OidcProviderConfig {
    OidcProviderConfig {
        id: id.to_string(),
        issuer: format!("https://issuer.example/{issuer_suffix}"),
        audience: "aruna".to_string(),
        discovery_url: format!(
            "https://issuer.example/{issuer_suffix}/.well-known/openid-configuration"
        ),
    }
}

/// A public registry record of a new document at `document_path` in a new group of realm 7.
pub fn registry_record(document_path: &str) -> MetadataRegistryRecord {
    let document_id = Ulid::generate();
    MetadataRegistryRecord {
        realm_id: RealmId([7u8; 32]),
        group_id: Ulid::generate(),
        document_id,
        document_path: document_path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: format!("/metadata/{document_path}"),
        placement: PlacementRef::NIL,
        holder_node_ids: Vec::new(),
        created_at_ms: 0,
        updated_at_ms: 0,
        establishing_event_id: Ulid::nil(),
        last_event_id: Ulid::nil(),
    }
}

/// The apply on the node `local` of a snapshot that `node_id` published to `target` in its `series`.
pub fn snapshot_apply(
    (local, node_id): (NodeId, NodeId),
    (realm_id, target): (RealmId, DocumentTarget),
    (bytes, change): (Vec<u8>, DocumentChange),
    series: u32,
) -> QueuedApply<ApplyEventPlan> {
    let topic_id = target.sync_topic_id(realm_id, &PlacementRef::NIL);
    let peer = irokle::PeerId::from_bytes(*node_id.as_bytes());
    let actor_id = irokle::actor_id_for(topic_id, peer).in_series(series);
    let identity = SyncQuarantineIdentity {
        topic: topic_id,
        actor: actor_id,
        actor_seq: 1,
        position: 0,
    };
    let event = DocumentEvent::Upsert {
        event_id: change.current.event_id,
        target,
        bytes,
        change,
    };
    QueuedApply {
        plan: ApplyEventPlan {
            topic_id,
            actor_id,
            realm_id,
            identity,
            event,
        },
        node: FollowUpNode {
            node_id: local,
            realm_id,
            from: AppliedStep::Metadata,
        },
        identity,
    }
}

/// `bytes` with one edit a peer could send: `kind` 0 flips the byte at `at` with `value`, 1 keeps
/// a strict prefix and 2 appends `value` one to four times.
pub fn mutated(bytes: &[u8], kind: u8, at: usize, value: u8) -> Vec<u8> {
    let mut edited = bytes.to_vec();
    match (kind % 3, bytes.len()) {
        (0, 0) => edited.push(value),
        (0, len) => edited[at % len] ^= value.max(1),
        (1, 0) => {}
        (1, len) => edited.truncate(at % len),
        _ => edited.extend(std::iter::repeat_n(value, at % 4 + 1)),
    }
    edited
}

/// `bytes` with the `width` bytes at `at` replaced by `value` as a postcard varint.
pub fn with_varint(bytes: &[u8], at: usize, width: usize, value: u64) -> Vec<u8> {
    let varint = postcard::to_allocvec(&value).unwrap_or_default();
    [&bytes[..at], &varint[..], &bytes[at + width..]].concat()
}

/// Restores every swapped environment variable on drop, also when the test panics first.
pub struct EnvGuard {
    previous: Vec<(String, Option<String>)>,
}

impl EnvGuard {
    /// Sets each variable with a value and removes each without one.
    /// Callers hold their crate's environment lock for the life of the guard.
    pub fn swap(entries: &[(&str, Option<String>)]) -> Self {
        let previous = entries
            .iter()
            .map(|(key, value)| {
                let previous = std::env::var(key).ok();
                match value {
                    // SAFETY: test builds only; callers hold their crate's environment lock, so no
                    // other test touches the variables.
                    Some(value) => unsafe { std::env::set_var(key, value) },
                    // SAFETY: the caller's environment lock keeps other tests out, as above.
                    None => unsafe { std::env::remove_var(key) },
                }
                ((*key).to_string(), previous)
            })
            .collect();
        Self { previous }
    }

    /// Sets each variable to its value.
    pub fn set(vars: &[(&str, String)]) -> Self {
        let entries: Vec<_> = vars
            .iter()
            .map(|(key, value)| (*key, Some(value.clone())))
            .collect();
        Self::swap(&entries)
    }

    /// Removes each variable.
    pub fn remove(keys: &[&str]) -> Self {
        let entries: Vec<_> = keys.iter().map(|key| (*key, None)).collect();
        Self::swap(&entries)
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (key, value) in self.previous.drain(..) {
            match value {
                // SAFETY: callers create the guard after taking their environment lock, so it
                // drops while the lock still keeps other tests away from the environment.
                Some(value) => unsafe { std::env::set_var(key, value) },
                // SAFETY: the same environment lock is still held, as above.
                None => unsafe { std::env::remove_var(key) },
            }
        }
    }
}
