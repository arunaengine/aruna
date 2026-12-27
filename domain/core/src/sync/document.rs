//! Defines document targets, their storage keys, sync revisions and outbox events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::time::Duration;

use byteview::ByteView;
use irokle::{EventEnvelope, PayloadBatch};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::admin_documents::{AdminDocumentEvent, KnownClocks};
use crate::document_apply::ApplyError;
use crate::effects::Effect;
use crate::errors::ConversionError;
use crate::federation::Signed;
use crate::id::{NodeId, TopicId};
use crate::keyspaces::{
    APPLIED_SYNC_KEYSPACE, AUTH_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE, EMAIL_SETTINGS_KEYSPACE,
    EVENT_LOG_KEYSPACE, GIT_PACK_KEYSPACE, GIT_RECORD_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
    GROUP_KEYSPACE, ID_MAPPING_KEYSPACE, METADATA_INDEX_KEYSPACE, NODE_INFO_KEYSPACE,
    NODE_STATS_KEYSPACE, OWNER_SECRETS_KEYSPACE, PLACEMENT_POLICY_KEYSPACE, REALM_CONFIG_KEYSPACE,
    REPOSITORY_LINK_KEYSPACE, USER_KEY_KEYSPACE, USER_KEYSPACE, VAULT_REVISION_KEYSPACE,
    WATCH_INTEREST_KEYSPACE, WATCH_SUBSCRIPTIONS_KEYSPACE, WEBHOOK_SETTINGS_KEYSPACE,
};
use crate::metadata::{GraphLifecycleRecord, MetadataEventRecord};
use crate::repository::link::link_key;
use crate::state_event::StateEvent;
use crate::storage_entries::{document_event_key, document_lifecycle_key, graph_lifecycle_key};
use crate::structs::execution::notification_watch::{interest_node_key, watch_subscription_key};
use crate::structs::execution::setting::setting_key;
use crate::structs::identity::node_layout::MigratedValue;
use crate::structs::identity::realm::RealmId;
use crate::structs::identity::user::vault::user_record_key;
use crate::structs::persistent_id::persistent_id_key;
use crate::structs::placement::policy::document::placement_policy_key;
use crate::structs::placement::record::{PLACEMENT_EPOCH_PAD, PlacementRef};
use crate::structs::storage::node_info::node_info_key;
use crate::structs::storage::usage::{usage_global_key, usage_snapshot_key};
use crate::task::{TaskEffect, TaskKey};
use crate::types::{GroupId, Key, KeySpace, Value};
use crate::user::id::UserId;

// Matches irokle's 1024-topic wire batches; the worst-case data stream sends
// three messages per topic, staying under the peer's 4096-message stream cap.
pub const BATCH_TOPIC_LIMIT: usize = 1_024;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DocumentTarget {
    Group {
        group_id: GroupId,
    },
    GroupAuthorization {
        group_id: GroupId,
    },
    RealmAuthorization {
        realm_id: RealmId,
    },
    RealmConfig {
        realm_id: RealmId,
    },
    User {
        user_id: UserId,
    },
    MetadataRegistry {
        group_id: GroupId,
        document_id: Ulid,
    },
    MetadataCreateEvent {
        document_id: Ulid,
        event_id: Ulid,
    },
    MetadataDocumentLifecycle {
        document_id: Ulid,
    },
    MetadataGraphLifecycle {
        graph_iri: String,
    },
    /// The document's w3id PID mapping. Rides the document-lifecycle placement so the PID authority is
    /// co-located with the document's holders, but keeps its own keyspace: the registry row is deleted with
    /// the document while the mapping must survive it to serve a permanent 410.
    PersistentIdMapping {
        document_id: Ulid,
    },
    NodeUsage {
        realm_id: RealmId,
        node_id: NodeId,
        group_id: Option<GroupId>,
    },
    WatchInterest {
        realm_id: RealmId,
        node_id: NodeId,
    },
    WatchSubscription {
        owner: UserId,
        watch_id: Ulid,
    },
    NodeInfo {
        realm_id: RealmId,
        node_id: NodeId,
    },
    /// One immutable placement-policy document. Placed by its policy id alone,
    /// so a reader resolves the rule's holders from a ref without any catalog.
    PlacementPolicy {
        policy_id: Ulid,
    },
    /// One repository link of a document. Only its owner node writes it; holders keep a copy.
    RepositoryLink {
        document_id: Ulid,
        link_id: Ulid,
    },
    /// One immutable Git record of a metadata document, on the document's topic.
    GitRecord {
        document_id: Ulid,
        event_id: Ulid,
    },
    /// The bytes of one Git pack by SHA-256, on the document's topic next to its record.
    GitPack {
        document_id: Ulid,
        sha256: [u8; 32],
    },
    /// One immutable save of a user's vault, placed by the user id.
    VaultRevision {
        /// The realm that stores the record, which may differ from the user's home realm.
        realm_id: RealmId,
        user_id: UserId,
        revision_id: Ulid,
    },
    /// One public key record of a user, placed with the user's vault.
    UserKey {
        realm_id: RealmId,
        user_id: UserId,
        record_id: Ulid,
    },
    // Appended, because stored rows and sync ops carry the variant index.
    /// One immutable version of a user's email setting; the highest stamp decides.
    EmailPreference {
        owner: UserId,
        preference_id: Ulid,
    },
    /// One immutable version of a user's webhook setting; the highest stamp decides.
    WebhookSubscription {
        owner: UserId,
        subscription_id: Ulid,
    },
    /// One immutable register write of a user or group secret.
    OwnerSecret {
        realm_id: RealmId,
        owner: crate::secret_registers::SecretOwner,
        name: crate::secrets::SecretName,
        part: crate::secret_registers::SecretPart,
        write_id: Ulid,
    },
}

impl DocumentTarget {
    /// Admin documents (user, group, and realm authorization/config) replicate
    /// only as `AdminOperation` events over their shared topic; they never take
    /// placements or sync as whole documents.
    pub fn is_admin_document(&self) -> bool {
        matches!(
            self,
            Self::Group { .. }
                | Self::GroupAuthorization { .. }
                | Self::RealmAuthorization { .. }
                | Self::RealmConfig { .. }
                | Self::User { .. }
        )
    }

    /// Whether a change of this document can change what a dashboard shows. Usage snapshots
    /// republish often and are left out; the dashboard polls usage on its own.
    pub fn changes_dashboard(&self) -> bool {
        self.is_admin_document()
            || matches!(
                self,
                Self::MetadataRegistry { .. }
                    | Self::MetadataCreateEvent { .. }
                    | Self::MetadataDocumentLifecycle { .. }
                    | Self::MetadataGraphLifecycle { .. }
            )
    }

    pub fn topic_id(&self) -> TopicId {
        match self {
            Self::Group { group_id } | Self::GroupAuthorization { group_id } => {
                TopicId::group(*group_id)
            }
            Self::RealmAuthorization { realm_id } | Self::RealmConfig { realm_id } => {
                TopicId::realm(*realm_id)
            }
            Self::User { user_id } => TopicId::users(user_id.realm_id),
            Self::VaultRevision { realm_id, .. } | Self::UserKey { realm_id, .. } => {
                TopicId::users(*realm_id)
            }
            Self::MetadataRegistry { document_id, .. }
            | Self::MetadataCreateEvent { document_id, .. }
            | Self::GitRecord { document_id, .. }
            | Self::GitPack { document_id, .. }
            | Self::MetadataDocumentLifecycle { document_id }
            | Self::PersistentIdMapping { document_id }
            | Self::RepositoryLink { document_id, .. } => TopicId::metadata(*document_id),
            Self::MetadataGraphLifecycle { graph_iri } => {
                TopicId::metadata(graph_lifecycle_topic(graph_iri))
            }
            Self::NodeUsage { realm_id, .. } => TopicId::realm(*realm_id),
            Self::WatchInterest { realm_id, .. } => TopicId::realm(*realm_id),
            Self::WatchSubscription { owner, .. }
            | Self::EmailPreference { owner, .. }
            | Self::WebhookSubscription { owner, .. } => TopicId::realm(owner.realm_id),
            Self::OwnerSecret { realm_id, .. } => TopicId::realm(*realm_id),
            Self::NodeInfo { realm_id, .. } => TopicId::realm(*realm_id),
            Self::PlacementPolicy { policy_id } => TopicId::metadata(*policy_id),
        }
    }

    pub fn storage_keyspace(&self) -> &'static str {
        match self {
            Self::Group { .. } => GROUP_KEYSPACE,
            Self::GroupAuthorization { .. } | Self::RealmAuthorization { .. } => AUTH_KEYSPACE,
            Self::RealmConfig { .. } => REALM_CONFIG_KEYSPACE,
            Self::User { .. } => USER_KEYSPACE,
            Self::MetadataRegistry { .. } => METADATA_INDEX_KEYSPACE,
            Self::MetadataCreateEvent { .. } => EVENT_LOG_KEYSPACE,
            Self::GitRecord { .. } => GIT_RECORD_KEYSPACE,
            Self::GitPack { .. } => GIT_PACK_KEYSPACE,
            Self::MetadataDocumentLifecycle { .. } => DOCUMENT_LIFECYCLE_KEYSPACE,
            Self::MetadataGraphLifecycle { .. } => GRAPH_LIFECYCLE_KEYSPACE,
            Self::PersistentIdMapping { .. } => ID_MAPPING_KEYSPACE,
            Self::NodeUsage { .. } => NODE_STATS_KEYSPACE,
            Self::WatchInterest { .. } => WATCH_INTEREST_KEYSPACE,
            Self::WatchSubscription { .. } => WATCH_SUBSCRIPTIONS_KEYSPACE,
            Self::EmailPreference { .. } => EMAIL_SETTINGS_KEYSPACE,
            Self::WebhookSubscription { .. } => WEBHOOK_SETTINGS_KEYSPACE,
            Self::OwnerSecret { .. } => OWNER_SECRETS_KEYSPACE,
            Self::NodeInfo { .. } => NODE_INFO_KEYSPACE,
            Self::PlacementPolicy { .. } => PLACEMENT_POLICY_KEYSPACE,
            Self::RepositoryLink { .. } => REPOSITORY_LINK_KEYSPACE,
            Self::VaultRevision { .. } => VAULT_REVISION_KEYSPACE,
            Self::UserKey { .. } => USER_KEY_KEYSPACE,
        }
    }

    pub fn storage_key(&self) -> Key {
        match self {
            Self::Group { group_id } | Self::GroupAuthorization { group_id } => {
                ByteView::from(group_id.to_bytes().to_vec())
            }
            Self::RealmAuthorization { realm_id } | Self::RealmConfig { realm_id } => {
                ByteView::from(realm_id.as_bytes().to_vec())
            }
            Self::User { user_id } => ByteView::from(user_id.to_bytes()),
            Self::MetadataRegistry {
                group_id,
                document_id,
            } => {
                let mut bytes = Vec::with_capacity(32);
                bytes.extend_from_slice(&group_id.to_bytes());
                bytes.extend_from_slice(&document_id.to_bytes());
                ByteView::from(bytes)
            }
            Self::MetadataCreateEvent {
                document_id,
                event_id,
            } => document_event_key(*document_id, *event_id),
            Self::GitRecord {
                document_id,
                event_id,
            } => crate::git::git_record_key(*document_id, *event_id),
            Self::GitPack {
                document_id,
                sha256,
            } => crate::git::git_pack_key(*document_id, sha256),
            Self::MetadataDocumentLifecycle { document_id } => document_lifecycle_key(*document_id),
            Self::MetadataGraphLifecycle { graph_iri } => graph_lifecycle_key(graph_iri),
            Self::PersistentIdMapping { document_id } => {
                ByteView::from(persistent_id_key(*document_id))
            }
            Self::NodeUsage {
                node_id, group_id, ..
            } => match group_id {
                Some(group_id) => ByteView::from(usage_snapshot_key(*group_id, *node_id)),
                None => ByteView::from(usage_global_key(*node_id)),
            },
            Self::WatchInterest { realm_id, node_id } => {
                ByteView::from(interest_node_key(*realm_id, *node_id))
            }
            Self::WatchSubscription { owner, watch_id } => {
                watch_subscription_key(*owner, *watch_id)
            }
            Self::EmailPreference {
                owner,
                preference_id: id,
            }
            | Self::WebhookSubscription {
                owner,
                subscription_id: id,
            } => ByteView::from(setting_key(owner, *id)),
            Self::OwnerSecret {
                owner,
                name,
                part,
                write_id,
                ..
            } => ByteView::from(crate::secret_registers::document_key(
                owner, name, *part, *write_id,
            )),
            Self::NodeInfo { node_id, .. } => ByteView::from(node_info_key(*node_id)),
            Self::PlacementPolicy { policy_id } => ByteView::from(placement_policy_key(*policy_id)),
            Self::RepositoryLink {
                document_id,
                link_id,
            } => ByteView::from(link_key(*document_id, *link_id)),
            Self::VaultRevision {
                user_id,
                revision_id,
                ..
            } => user_record_key(*user_id, *revision_id),
            Self::UserKey {
                user_id, record_id, ..
            } => user_record_key(*user_id, *record_id),
        }
    }

    /// Whether this target's records ride a shard topic (group, user, metadata classes) rather than a
    /// shared realm-scoped domain topic. Shard topics are join-only for everyone but the shard's rank-0
    /// holder, which creates the genesis eagerly.
    pub fn uses_shard_topic(&self) -> bool {
        matches!(
            self,
            Self::Group { .. }
                | Self::GroupAuthorization { .. }
                | Self::User { .. }
                | Self::MetadataRegistry { .. }
                | Self::MetadataCreateEvent { .. }
                | Self::GitRecord { .. }
                | Self::GitPack { .. }
                | Self::MetadataDocumentLifecycle { .. }
                | Self::MetadataGraphLifecycle { .. }
                | Self::PersistentIdMapping { .. }
                | Self::PlacementPolicy { .. }
                | Self::RepositoryLink { .. }
                | Self::VaultRevision { .. }
                | Self::UserKey { .. }
        )
    }

    /// Returns a placement-derived topic for shard-classed targets and a shared domain topic otherwise.
    /// A missing shard placement is an emitter bug: debug builds assert and release builds warn.
    pub fn sync_topic_id(&self, realm_id: RealmId, placement: &PlacementRef) -> irokle::TopicId {
        if self.uses_shard_topic() {
            if *placement == PlacementRef::NIL {
                debug_assert!(
                    false,
                    "shard-classed target {self:?} derived a topic from a NIL placement"
                );
                tracing::warn!(
                    target = ?self,
                    "shard-classed target has a NIL placement; deriving a NIL shard topic"
                );
            }
            shard_topic_id(realm_id, placement)
        } else {
            self.shared_topic_id()
        }
    }

    fn shared_topic_id(&self) -> irokle::TopicId {
        let mut bytes = b"aruna-document-topic-v1".to_vec();
        bytes.extend_from_slice(&self.topic_id().to_bytes());
        match self {
            Self::RealmAuthorization { .. } => bytes.extend_from_slice(b"/realm-auth"),
            Self::RealmConfig { .. } => bytes.extend_from_slice(b"/realm-config"),
            // No node id in the suffix: every node's usage snapshot flows over a
            // single shared realm-scoped topic that all realm nodes subscribe to.
            Self::NodeUsage { .. } => bytes.extend_from_slice(b"/node-usage"),
            // Likewise realm-shared: every node's watch-interest digest rides one
            // topic so origin nodes receive all holders' interest.
            // Notification settings share it: every infrastructure node joins, devices never.
            Self::WatchInterest { .. }
            | Self::WatchSubscription { .. }
            | Self::EmailPreference { .. }
            | Self::WebhookSubscription { .. }
            | Self::OwnerSecret { .. } => bytes.extend_from_slice(b"/watch-interest"),
            // Realm-shared: every node's info document rides one topic
            // (no node id in the suffix) so all realm nodes receive every peer's.
            Self::NodeInfo { .. } => bytes.extend_from_slice(b"/node-info"),
            // Realm-shared: every node subscribes so an access key created on any
            // node replicates to all, making the credential valid realm-wide.
            other => {
                debug_assert!(false, "shared_topic_id on shard-classed target {other:?}");
                bytes.extend_from_slice(b"/shard-misroute");
            }
        }
        irokle::TopicId::hash(bytes)
    }
}

/// A shard whose sync topic the local node is an authoritative holder of and whose co-holder membership
/// is still being topped up. Keyed by realm ‖ strategy ‖ pad ‖ shard(be); one record per shard, not per
/// document (every document in the shard rides the same topic).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingShardPlacement {
    pub realm_id: RealmId,
    pub placement: PlacementRef,
    pub selected_peers: Vec<NodeId>,
    pub updated_at: u64,
    pub authoritative_node_id: NodeId,
}

/// One held shard document and revision. Deletes remain as tombstone rows matching lifecycle sidecars.
/// Per-entry keys avoid a read-modify-write blob on the hot write path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardManifestEntry {
    pub target: DocumentTarget,
    pub revision: DocumentSyncRevision,
}

/// Authoritative shard inventory, topic digest, cursor, and provenance assembled from local state.
/// A co-holder sends only its [`ManifestHeader`]; it is never document-synchronized.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardManifest {
    pub placement: PlacementRef,
    pub holder: NodeId,
    pub entries: Vec<ShardManifestEntry>,
    pub cursor: Vec<u8>,
    pub digest: [u8; 32],
    pub updated_at_ms: u64,
}

/// What a co-holder sends of its manifest over shard ALPN: the topic digest and the entry digest,
/// with the shard, the holder, the assembly time and the entry count. No entries travel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestHeader {
    pub placement: PlacementRef,
    pub holder: NodeId,
    pub digest: [u8; 32],
    pub updated_at_ms: u64,
    pub entry_count: u64,
    pub entry_digest: [u8; 32],
}

impl ManifestHeader {
    /// The header of `manifest`: its entries counted and digested by [`manifest_entry_digest`].
    pub fn new(manifest: &ShardManifest) -> Self {
        Self {
            placement: manifest.placement,
            holder: manifest.holder,
            digest: manifest.digest,
            updated_at_ms: manifest.updated_at_ms,
            entry_count: manifest.entries.len() as u64,
            entry_digest: manifest_entry_digest(&manifest.entries),
        }
    }
}

/// New-holder request: give me the header of your manifest for this shard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardTransportMessage {
    ManifestRequest {
        realm_id: RealmId,
        placement: PlacementRef,
    },
    /// Asks a migrated node for one page of a value that its realm needs for a decision.
    MigratedPage {
        realm_id: RealmId,
        value: MigratedValue,
        index: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentOutboxRecord {
    pub outbox_id: Ulid,
    #[serde(deserialize_with = "crate::id::stored_node")]
    pub node_id: NodeId,
    pub target: DocumentTarget,
    #[serde(deserialize_with = "crate::id::stored_nodes")]
    pub peers: Vec<NodeId>,
    pub event: DocumentOutboxEvent,
    /// Placement reference this record rides under: for `Upsert`/`Delete` the
    /// envelope change's ref, for `AdminOperation` the target's resolved ref.
    /// Does not affect the outbox FIFO key.
    pub placement: PlacementRef,
    /// Activation generation the write was admitted at, so a departing holder
    /// drains exactly the finite set its closed fence bounds. `0` means the
    /// writer took no fence and the row always counts toward the drain.
    pub generation: u64,
    pub updated_at: u64,
    /// Whether the publisher may mint this document's sync topic genesis when it
    /// is missing. Only the node that originated the document sets this; every
    /// other publisher waits (retryable) for the origin's genesis to replicate.
    pub allow_genesis: bool,
    /// A fresh id eviction recovery writes into a row it re-emits, so the row never equals the
    /// one an older drain read and finishes; `None` on a first write.
    pub incarnation: Option<Ulid>,
}

impl DocumentOutboxRecord {
    /// Stamps the generation the bucket's write fence admitted this row at.
    pub fn fenced_at(mut self, generation: u64) -> Self {
        self.generation = generation;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DocumentOutboxEvent {
    Upsert {
        bytes: Vec<u8>,
        change: DocumentChange,
    },
    AdminOperation {
        event: Box<AdminDocumentEvent>,
        /// Set only on a relayed record, where this node is not the origin and
        /// forwards the origin's signature verbatim. `None` means the local node
        /// is the origin and signs the envelope when it publishes.
        origin_signature: Option<iroh::Signature>,
    },
    Delete {
        change: DocumentChange,
    },
    /// A whole admin document signed with the realm key. Any holder of its shard publishes it.
    AdminState {
        state: Box<Signed<StateEvent>>,
    },
}

impl DocumentOutboxEvent {
    /// Admin record originated by this node; the publisher signs the envelope.
    pub fn admin(event: AdminDocumentEvent) -> Self {
        // Without the clocks other nodes refuse the change, which nobody would see here.
        debug_assert_eq!(event.known_clocks.is_some(), event.target.names_clocks());
        Self::AdminOperation {
            event: Box::new(event),
            origin_signature: None,
        }
    }

    /// Admin record originated by this node for a change other documents decide about, with what
    /// its author knew of them.
    pub fn known_admin(mut event: AdminDocumentEvent, known_clocks: &KnownClocks) -> Self {
        event.known_clocks = Some(known_clocks.clone());
        Self::admin(event)
    }

    /// Admin record accepted from another origin, kept exactly as signed.
    pub fn relayed_admin(event: AdminDocumentEvent, origin_signature: iroh::Signature) -> Self {
        Self::AdminOperation {
            event: Box::new(event),
            origin_signature: Some(origin_signature),
        }
    }
}

impl DocumentOutboxEvent {
    pub fn kind(&self) -> &'static [u8] {
        match self {
            Self::Upsert { .. } | Self::AdminState { .. } => b"upsert",
            Self::Delete { .. } => b"delete",
            Self::AdminOperation { .. } => b"admin-operation",
        }
    }
}

/// The topics and admin origins whose later records in one publish batch wait behind an earlier
/// record that retries, so none of them lands or syncs ahead of it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldDomains {
    topics: BTreeSet<irokle::TopicId>,
    origins: BTreeSet<NodeId>,
}

impl HeldDomains {
    /// Holds the topic and the admin origin of a record that retries.
    pub fn hold(&mut self, topic: irokle::TopicId, origin: Option<NodeId>) {
        self.topics.insert(topic);
        self.origins.extend(origin);
    }

    /// Whether a record waits behind a held one; a waiting record holds both its domains too.
    pub fn waits(&mut self, topic: irokle::TopicId, origin: Option<NodeId>) -> bool {
        let waits = self.topics.contains(&topic)
            || origin.is_some_and(|origin| self.origins.contains(&origin));
        if waits {
            self.hold(topic, origin);
        }
        waits
    }
}

/// A payload recovered from a genesis tie-break, journalled until its replacement outbox row is
/// durable. `event_id` is the evicted event's own id, so repeating the recovery rewrites one stable
/// outbox row instead of adding a duplicate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentEvictedDocument {
    pub event_id: Ulid,
    pub target: DocumentTarget,
    pub event: DocumentOutboxEvent,
    pub placement: PlacementRef,
    pub allow_genesis: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DocumentSyncRevision {
    pub generation: u64,
    pub event_id: Ulid,
    #[serde(deserialize_with = "crate::id::stored_node")]
    pub actor: NodeId,
    pub updated_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentChange {
    pub base: Option<DocumentSyncRevision>,
    pub current: DocumentSyncRevision,
    pub kind: DocumentChangeKind,
    pub placement: PlacementRef,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentSyncConflict {
    pub target: DocumentTarget,
    pub local_change: Option<DocumentChange>,
    pub local_bytes: Option<Vec<u8>>,
    pub incoming_change: DocumentChange,
    pub incoming_bytes: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DocumentChangeKind {
    Upsert,
    Delete,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocumentApplyDecision {
    Apply,
    SkipStale,
    SkipTombstoned,
    Conflict,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocumentSyncPublish {
    Upsert {
        event_id: Ulid,
        target: DocumentTarget,
        bytes: Vec<u8>,
        change: DocumentChange,
        allow_genesis: bool,
    },
    AdminOperation {
        target: DocumentTarget,
        event: Box<AdminDocumentEvent>,
        placement: PlacementRef,
        allow_genesis: bool,
        /// `None` when the local node is the origin and signs at publish time.
        origin_signature: Option<iroh::Signature>,
    },
    Delete {
        event_id: Ulid,
        target: DocumentTarget,
        change: DocumentChange,
        allow_genesis: bool,
    },
    AdminState {
        target: DocumentTarget,
        state: Box<Signed<StateEvent>>,
        placement: PlacementRef,
        allow_genesis: bool,
    },
}

impl DocumentSyncPublish {
    pub fn target(&self) -> &DocumentTarget {
        match self {
            Self::Upsert { target, .. }
            | Self::Delete { target, .. }
            | Self::AdminOperation { target, .. }
            | Self::AdminState { target, .. } => target,
        }
    }

    pub fn event_id(&self) -> Ulid {
        match self {
            Self::Upsert { event_id, .. } | Self::Delete { event_id, .. } => *event_id,
            Self::AdminOperation { event, .. } => event.event_id,
            Self::AdminState { state, .. } => state.payload.event_id,
        }
    }

    pub fn allow_genesis(&self) -> bool {
        match self {
            Self::Upsert { allow_genesis, .. }
            | Self::Delete { allow_genesis, .. }
            | Self::AdminOperation { allow_genesis, .. }
            | Self::AdminState { allow_genesis, .. } => *allow_genesis,
        }
    }
}

/// One bounded causal batch of a document sync topic, read under its stored cursor. The new
/// cursor is written, as `cursor_value` under `cursor_key`, only once the batch applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileBatch {
    /// The encoded cursor the batch starts from, where an overflow replay resumes.
    pub start_value: ByteView,
    pub cursor_key: ByteView,
    pub cursor_value: ByteView,
    /// Ops whose payload never decoded into an event.
    pub rejections: Vec<crate::structs::sync_quarantine::SyncRejection>,
    pub events: Vec<BatchEvent>,
    /// Whether the topic holds more events behind this batch.
    pub more: bool,
}

/// One step of an overflow replay over a topic's stored events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OverflowPage {
    /// The topic no longer exists on this node.
    TopicGone,
    /// The replay reached the topic's applied cursor.
    Finished,
    Page {
        /// The encoded position this page starts from.
        at: ByteView,
        /// The encoded position after this page.
        next: ByteView,
        events: Vec<(DocumentEvent, irokle::ActorId)>,
    },
}

/// One document event of a [`ReconcileBatch`] with its publishing actor, that actor's sequence and
/// its position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchEvent {
    pub event: DocumentEvent,
    pub actor: irokle::ActorId,
    pub actor_seq: u64,
    /// The place of the document in the signed event of that sequence.
    pub position: u32,
    /// Whether the topic's shard publisher policy admits this actor at this sequence.
    pub publisher_allowed: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentReconcileResult {
    pub targets: Vec<DocumentTarget>,
    pub metadata_create_events: Vec<MetadataEventRecord>,
    pub metadata_graph_tombstones: Vec<GraphLifecycleRecord>,
    /// The first event that failed, while the other topics were applied; its topic waits for the
    /// next pass. A stored follow-up never carries it.
    #[serde(skip)]
    pub failed: Option<ApplyError>,
    /// The topics that failed, which only a later try can apply.
    #[serde(skip)]
    pub failed_topics: BTreeSet<irokle::TopicId>,
    /// Topics with more events than the pass took, for the caller's next pass. A topic that waits
    /// for something else is not among them.
    #[serde(skip)]
    pub left: Vec<irokle::TopicId>,
}

impl DocumentReconcileResult {
    pub fn applied(&self) -> usize {
        self.targets.len()
    }

    /// Adds what a `later` pass did. What that one left is what is left now.
    pub fn append(&mut self, later: Self) {
        self.targets.extend(later.targets);
        self.metadata_create_events
            .extend(later.metadata_create_events);
        self.metadata_graph_tombstones
            .extend(later.metadata_graph_tombstones);
        self.failed = self.failed.take().or(later.failed);
        self.failed_topics.extend(later.failed_topics);
        self.left = later.left;
    }

    /// The result of a pass without a failed event, for a caller that runs no follow-ups.
    pub fn complete(self) -> Result<Self, ApplyError> {
        match self.failed {
            Some(error) => Err(error),
            None => Ok(self),
        }
    }
}

/// The follow-up of an [`AppliedSync`] the node drain runs next, in this order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum AppliedStep {
    #[default]
    Usage,
    Interest,
    Mail,
    Metadata,
}

impl AppliedStep {
    /// The follow-up after this one, `None` after the last.
    pub fn after(self) -> Option<Self> {
        match self {
            Self::Usage => Some(Self::Interest),
            Self::Interest => Some(Self::Mail),
            Self::Mail => Some(Self::Metadata),
            Self::Metadata => None,
        }
    }
}

/// A reconcile a shard pull applied, kept until the node drain ran its usage, watch, mail and
/// metadata follow-ups. The id orders the rows and is the generation of the usage refresh.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedSync {
    pub id: Ulid,
    pub node_id: NodeId,
    /// The realm this node serves, when it runs a net transport.
    pub realm_id: Option<RealmId>,
    pub result: DocumentReconcileResult,
    /// The drain stores each finished follow-up here, so a rerun after a restart goes on.
    pub next: AppliedStep,
}

impl AppliedSync {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// The signed event of a document topic: document events that were published together, in their
/// order. The op id and the position of a document event in it name that document event for good.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, irokle::Event)]
#[irokle(type_id = "aruna.document.v3")]
pub struct DocumentBatch(PayloadBatch);

impl DocumentBatch {
    /// Document events one signed event may carry. A reader refuses a larger one as a whole, so
    /// what one event leaves behind stays bounded.
    pub const LIMIT: usize = 1_024;

    /// The signed event that carries the encoded document events `payloads`.
    pub fn envelope(payloads: Vec<bytes::Bytes>) -> irokle::Result<EventEnvelope> {
        if payloads.len() > Self::LIMIT {
            return Err(irokle::Error::OpTooLarge);
        }
        // A document that is larger goes alone. Irokle refuses it only if no sync frame holds it.
        let limit = match payloads.len() {
            1 => usize::MAX,
            _ => irokle::MAX_EVENT_BYTES,
        };
        let batches = PayloadBatch::pack(payloads, limit)?;
        let mut batches = batches.into_iter();
        match (batches.next(), batches.next()) {
            (Some(batch), None) => EventEnvelope::encode_event(&Self(batch)),
            (None, _) => Err(irokle::Error::Storage("an event needs a document".into())),
            _ => Err(irokle::Error::OpTooLarge),
        }
    }

    /// The signed event of `event` alone.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn single(event: &DocumentEvent) -> EventEnvelope {
        let payload = event.to_payload().expect("a document event encodes");
        Self::envelope(vec![payload]).expect("a document event fits a signed event")
    }

    /// Reads a signed event. One of another form fails as a whole and names no document.
    pub fn read(envelope: &EventEnvelope) -> Result<Self, String> {
        let batch: Self = (envelope.decode_event()).map_err(|error| error.to_string())?;
        // Decoding stops at the end of the batch, so bytes behind it show another form.
        let read = batch.0.encoded_len().map_err(|error| error.to_string())?;
        let count = batch.0.payloads().len();
        if count == 0 || read != envelope.payload.len() {
            return Err("the event is not a batch of document events".to_string());
        }
        if count > Self::LIMIT {
            return Err(format!("the event carries {count} documents"));
        }
        Ok(batch)
    }

    /// The encoded document events, each at its position from zero.
    pub fn payloads(&self) -> &[bytes::Bytes] {
        self.0.payloads()
    }

    /// The document event at `position`, `None` where there is none or it cannot be read.
    pub fn event(&self, position: u32) -> Option<DocumentEvent> {
        let payload = self.payloads().get(usize::try_from(position).ok()?)?;
        DocumentEvent::from_payload(payload).ok()
    }

    /// The document events that can be read, with their positions.
    pub fn events(&self) -> impl Iterator<Item = (u32, DocumentEvent)> + '_ {
        (0..)
            .zip(self.payloads())
            .filter_map(|(position, payload)| {
                let event = DocumentEvent::from_payload(payload).ok()?;
                Some((position, event))
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DocumentEvent {
    Upsert {
        event_id: Ulid,
        target: DocumentTarget,
        bytes: Vec<u8>,
        change: DocumentChange,
    },
    AdminOperation {
        target: DocumentTarget,
        event: Box<AdminDocumentEvent>,
        placement: PlacementRef,
        /// The origin's signature over the envelope. Carried on the wire so a
        /// relay hop preserves origin authority instead of substituting its own.
        origin_signature: iroh::Signature,
    },
    Delete {
        event_id: Ulid,
        target: DocumentTarget,
        change: DocumentChange,
    },
    /// A whole admin document signed with the realm key, for nodes that have none of it.
    AdminState {
        target: DocumentTarget,
        state: Box<Signed<StateEvent>>,
        placement: PlacementRef,
    },
}

impl DocumentEvent {
    /// The event as one payload of a [`DocumentBatch`].
    pub fn to_payload(&self) -> Result<bytes::Bytes, ConversionError> {
        Ok(bytes::Bytes::from(postcard::to_allocvec(self)?))
    }

    pub fn from_payload(payload: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(payload)?)
    }

    pub fn target(&self) -> &DocumentTarget {
        let (Self::Upsert { target, .. }
        | Self::Delete { target, .. }
        | Self::AdminOperation { target, .. }
        | Self::AdminState { target, .. }) = self;
        target
    }

    pub fn event_id(&self) -> Ulid {
        match self {
            Self::Upsert { event_id, .. } | Self::Delete { event_id, .. } => *event_id,
            Self::AdminOperation { event, .. } => event.event_id,
            Self::AdminState { state, .. } => state.payload.event_id,
        }
    }

    /// Placement the event rides under: the envelope change's ref for
    /// `Upsert`/`Delete`, the stamped admin ref for `AdminOperation`. Feeds
    /// [`DocumentTarget::sync_topic_id`] on both publish and reconcile.
    pub fn placement(&self) -> PlacementRef {
        match self {
            Self::Upsert { change, .. } | Self::Delete { change, .. } => change.placement,
            Self::AdminOperation { placement, .. } | Self::AdminState { placement, .. } => {
                *placement
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocumentEffect {
    /// `expected` names, by document position, the lineage root a topic must still have for
    /// its event to append; a document on a moved topic retries. `rows` name in the same way the
    /// outbox row that goes with the commit of the event.
    PublishDocuments {
        documents: Vec<DocumentSyncPublish>,
        peers: Vec<NodeId>,
        expected: Vec<Option<[u8; 32]>>,
        rows: Vec<Option<SettledRow>>,
    },
    SyncDocument {
        topic: irokle::TopicId,
        peers: Vec<NodeId>,
    },
    SyncDocuments {
        topics: Vec<irokle::TopicId>,
        peers: Vec<NodeId>,
    },
    /// Brings `peers` what this node published to `topics` and pulls nothing. The answer names the
    /// topics whose own events still wait for a reconcile here, normally none.
    DeliverDocuments {
        topics: Vec<irokle::TopicId>,
        peers: Vec<NodeId>,
    },
    /// Reads the next causal batch of a topic above its stored applied cursor.
    ReconcileBatch {
        topic: irokle::TopicId,
        stored_cursor: Option<ByteView>,
    },
    /// Reads the next overflow replay page of a topic from the encoded position `start`.
    OverflowPage {
        topic: irokle::TopicId,
        start: ByteView,
        applied: Option<ByteView>,
    },
    /// Rebuilds the peer set after a realm config change; the runner carries it out.
    ReloadRealmPeers,
    /// Counts one durably stored Git record of the document for its readers.
    NoteGitRecord { document_id: Ulid },
}

/// The outbox row an event was read from. The commit that appends the event deletes it, but only
/// while it still holds the content of `digest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledRow {
    pub key: Key,
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DocumentNetEvent {
    /// `lineages` hold, by document position, the lineage root each event was found or
    /// appended on; `None` where it is unknown. `settled` are the positions whose outbox row went
    /// with the commit of the event.
    DocumentsPublished {
        targets: Vec<DocumentTarget>,
        lineages: Vec<Option<[u8; 32]>>,
        settled: Vec<usize>,
    },
    DocumentsPartiallyPublished {
        published_indices: Vec<usize>,
        retry_indices: Vec<usize>,
        error: String,
        lineages: Vec<Option<[u8; 32]>>,
        settled: Vec<usize>,
    },
    DocumentsReconciled {
        applied: usize,
        targets: Vec<DocumentTarget>,
        metadata_create_events: Vec<MetadataEventRecord>,
        metadata_graph_tombstones: Vec<GraphLifecycleRecord>,
        /// Why one topic failed while the others were applied.
        failed: Option<String>,
    },
    /// These topics were synced with their peers and flushed; a reconcile applies them next.
    DocumentsSynced {
        topics: Vec<irokle::TopicId>,
    },
    /// The next batch of a topic, or none when the topic has nothing new to apply.
    ReconcileBatch(Option<Box<ReconcileBatch>>),
    OverflowPage(Box<OverflowPage>),
    RealmPeersReloaded,
    GitRecordNoted,
    Error {
        target: Option<Box<DocumentTarget>>,
        error: String,
    },
}

impl DocumentNetEvent {
    /// The event that reports the outcome of a reconcile pass.
    pub fn reconciled<E: std::fmt::Display>(result: Result<DocumentReconcileResult, E>) -> Self {
        match result {
            Ok(result) => Self::DocumentsReconciled {
                applied: result.applied(),
                targets: result.targets,
                metadata_create_events: result.metadata_create_events,
                metadata_graph_tombstones: result.metadata_graph_tombstones,
                failed: result.failed.map(|error| error.to_string()),
            },
            Err(error) => Self::Error {
                target: None,
                error: error.to_string(),
            },
        }
    }
}

/// A digest of the entries that does not depend on their order.
pub fn manifest_entry_digest(entries: &[ShardManifestEntry]) -> [u8; 32] {
    let mut encoded_entries: Vec<Vec<u8>> = entries.iter().map(canonical_entry_bytes).collect();
    encoded_entries.sort();

    let mut hasher = blake3::Hasher::new();
    hasher.update(&(encoded_entries.len() as u64).to_be_bytes());
    for encoded in encoded_entries {
        hasher.update(&(encoded.len() as u64).to_be_bytes());
        hasher.update(&encoded);
    }
    *hasher.finalize().as_bytes()
}

/// The row that queues `applied` for the node drain.
pub fn applied_sync_entry(
    applied: &AppliedSync,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    let key = Key::from(applied.id.to_bytes().to_vec());
    let value = Value::from(applied.to_bytes()?);
    Ok((APPLIED_SYNC_KEYSPACE, key, value))
}

/// The counter row of the order `document_id`'s queued follow-ups were accepted in.
pub fn order_counter_key(document_id: Ulid) -> Key {
    Key::from(document_id.to_bytes().to_vec())
}

/// The entry of the follow-up batch queued `sequence`-th for `document_id`; it holds the id.
pub fn order_entry_key(document_id: Ulid, sequence: u64) -> Key {
    let mut key = document_id.to_bytes().to_vec();
    key.extend_from_slice(&sequence.to_be_bytes());
    Key::from(key)
}

/// Arms the node drain of applied reconciles to run now.
pub fn schedule_applied_drain() -> Effect {
    Effect::Task(TaskEffect::ResetTimer {
        key: TaskKey::DrainAppliedSync,
        after: Duration::ZERO,
    })
}

pub fn compare_sync_revisions(
    local: &DocumentSyncRevision,
    remote: &DocumentSyncRevision,
) -> Ordering {
    local.cmp(remote)
}

pub fn sync_apply_decision(
    local: Option<&DocumentChange>,
    incoming: &DocumentChange,
) -> DocumentApplyDecision {
    let Some(local) = local else {
        return DocumentApplyDecision::Apply;
    };

    if incoming.current == local.current {
        return if incoming.kind == local.kind {
            DocumentApplyDecision::Apply
        } else {
            DocumentApplyDecision::Conflict
        };
    }

    if local.kind == DocumentChangeKind::Delete
        && incoming.kind == DocumentChangeKind::Upsert
        && incoming.base.as_ref() != Some(&local.current)
    {
        return DocumentApplyDecision::SkipTombstoned;
    }

    match incoming.current.generation.cmp(&local.current.generation) {
        Ordering::Less => DocumentApplyDecision::SkipStale,
        Ordering::Equal => DocumentApplyDecision::Conflict,
        Ordering::Greater if incoming.base.as_ref() == Some(&local.current) => {
            DocumentApplyDecision::Apply
        }
        Ordering::Greater => DocumentApplyDecision::Conflict,
    }
}

/// Derives a stable topic from realm, strategy, and shard without network-layer config lookup.
/// Holder or epoch turnover does not change it; all shard-classed targets use this derivation.
pub fn shard_topic_id(realm_id: RealmId, placement: &PlacementRef) -> irokle::TopicId {
    let mut bytes = b"aruna-shard-topic-v1".to_vec();
    bytes.extend_from_slice(realm_id.as_bytes());
    bytes.extend_from_slice(&placement.strategy_id.to_bytes());
    bytes.extend_from_slice(&PLACEMENT_EPOCH_PAD);
    bytes.extend_from_slice(&placement.shard.to_be_bytes());
    irokle::TopicId::hash(bytes)
}

fn canonical_entry_bytes(entry: &ShardManifestEntry) -> Vec<u8> {
    let target_key = crate::storage_entries::sync_revision_key(&entry.target);
    let target_key = target_key.as_ref();
    let mut bytes = Vec::with_capacity(4 + target_key.len() + 8 + 16 + 32 + 8);
    bytes.extend_from_slice(&(target_key.len() as u32).to_be_bytes());
    bytes.extend_from_slice(target_key);
    // The key of a pack is the hash of its data. Holders that packed the same data at the same time
    // keep a revision each, and no later event makes them equal.
    if matches!(entry.target, DocumentTarget::GitPack { .. }) {
        return bytes;
    }
    bytes.extend_from_slice(&entry.revision.generation.to_be_bytes());
    bytes.extend_from_slice(&entry.revision.event_id.to_bytes());
    bytes.extend_from_slice(entry.revision.actor.as_bytes());
    bytes.extend_from_slice(&entry.revision.updated_at_ms.to_be_bytes());
    bytes
}

fn graph_lifecycle_topic(graph_iri: &str) -> Ulid {
    let hash = blake3::hash(graph_iri.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash.as_bytes()[..16]);
    Ulid::from_bytes(bytes)
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
