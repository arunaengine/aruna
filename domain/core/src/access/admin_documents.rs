//! Defines administrative document events, their causal dots and the operations they carry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::id::NodeId;
use crate::structs::identity::auth::{Actor, Permission, Role};
use crate::structs::identity::realm::{
    MetadataReplicationConfig, OidcProviderConfig, QuotaConfig, RealmDiscoveryConfig, RealmId,
    RealmNodeKind,
};
use crate::structs::placement::compute_config::RealmComputeConfig;
use crate::structs::placement::record::{
    BandPool, BindingScope, HandleRange, NodePlacementEntry, PlacementBinding, PlacementOverride,
    PlacementRef, PlacementStrategy, StrategyBinding,
};
use crate::structs::placement::transition::{
    CandidatePlacementMap, CompletionProof, TransitionPlan,
};
use crate::types::{GroupId, RoleId};
use crate::user::id::UserId;

/// Domain separator for the origin signature over an administrative event.
pub const DOCUMENT_EVENT_DOMAIN: &str = "aruna-admin-document-event-v2";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdminDocumentOperation {
    GroupRoleAdded {
        role_id: RoleId,
    },
    #[serde(rename = "GroupRoleUserAssignmentAdded")]
    GroupAssignmentAdded {
        role_id: RoleId,
        user_id: UserId,
    },
    #[serde(rename = "GroupRoleUserAssignmentRemoved")]
    GroupAssignmentRemoved {
        role_id: RoleId,
        user_id: UserId,
    },
    UserAttributeSet {
        key: String,
        value: String,
    },
    UserAttributeRemoved {
        key: String,
    },
    UserNameSet {
        name: String,
    },
    #[serde(rename = "UserSubjectIdAdded")]
    SubjectIdAdded {
        subject_id: String,
    },
    #[serde(rename = "UserSubjectIdRemoved")]
    SubjectIdRemoved {
        subject_id: String,
    },
    RealmRoleAdded {
        role_id: RoleId,
    },
    #[serde(rename = "RealmRoleUserAssignmentAdded")]
    RealmAssignmentAdded {
        role_id: RoleId,
        user_id: UserId,
    },
    #[serde(rename = "RealmRoleUserAssignmentRemoved")]
    RealmAssignmentRemoved {
        role_id: RoleId,
        user_id: UserId,
    },
    GroupRoleCreated {
        role: AdminRoleDefinition,
    },
    GroupRoleRemoved {
        role_id: RoleId,
    },
    RealmRoleCreated {
        role: AdminRoleDefinition,
    },
    #[serde(rename = "RealmConfigNodeEnsured")]
    ConfigNodeEnsured {
        node_id: NodeId,
        kind: RealmNodeKind,
    },
    #[serde(rename = "RealmConfigOidcProviderUpserted")]
    OidcProviderUpserted {
        provider: OidcProviderConfig,
    },
    #[serde(rename = "RealmConfigOidcProviderRemoved")]
    OidcProviderRemoved {
        provider_id: String,
    },
    #[serde(rename = "RealmConfigSettingsSet")]
    ConfigSettingsSet {
        metadata_replication: MetadataReplicationConfig,
        discovery: RealmDiscoveryConfig,
    },
    GroupCreated {
        realm_id: RealmId,
        display_name: String,
        owner: UserId,
    },
    #[serde(rename = "RealmConfigDescriptionSet")]
    ConfigDescriptionSet {
        description: String,
    },
    #[serde(rename = "RealmConfigQuotaSet")]
    ConfigQuotaSet {
        quota: QuotaConfig,
    },
    #[serde(rename = "RealmConfigNodePlacementSet")]
    NodePlacementSet {
        entry: NodePlacementEntry,
    },
    #[serde(rename = "RealmConfigNodePlacementRemoved")]
    NodePlacementRemoved {
        node_id: NodeId,
    },
    #[serde(rename = "RealmConfigPlacementStrategyUpserted")]
    PlacementStrategyUpserted {
        strategy: PlacementStrategy,
    },
    #[serde(rename = "RealmConfigPlacementStrategyRemoved")]
    PlacementStrategyRemoved {
        strategy_id: Ulid,
    },
    #[serde(rename = "RealmConfigDefaultStrategySet")]
    ConfigStrategySet {
        strategy_id: Ulid,
    },
    #[serde(rename = "RealmConfigStrategyBindingSet")]
    StrategyBindingSet {
        binding: StrategyBinding,
    },
    #[serde(rename = "RealmConfigStrategyBindingRemoved")]
    StrategyBindingRemoved {
        scope: BindingScope,
    },
    #[serde(rename = "RealmConfigPlacementOverrideSet")]
    PlacementOverrideSet {
        record: PlacementOverride,
    },
    #[serde(rename = "RealmConfigPlacementOverrideRemoved")]
    PlacementOverrideRemoved {
        subject: Vec<u8>,
    },
    /// Appends an immutable placement binding (append-only, no remove twin). As
    /// an admin operation it can never be relayed (K1): only Management/Server
    /// origins may emit it, and receivers converge it through the reducer.
    #[serde(rename = "RealmConfigPlacementBindingAppended")]
    PlacementBindingAppended {
        binding: PlacementBinding,
    },
    /// Grants an append-only handle range. Only Management may emit it;
    /// overlapping grants fail closed in the derived directory.
    #[serde(rename = "RealmConfigHandleRangeGranted")]
    HandleRangeGranted {
        range: HandleRange,
    },
    /// Assigns an append-only coordinator band pool. Pools form a causal
    /// delegation tree resolved by lineage, not by assignment order.
    #[serde(rename = "RealmConfigBandPoolAssigned")]
    BandPoolAssigned {
        pool: BandPool,
    },
    /// Publishes an immutable candidate map. Two divergent maps at one epoch
    /// conflict and leave the epoch unusable.
    #[serde(rename = "RealmConfigCandidateMapPublished")]
    CandidateMapPublished {
        map: CandidatePlacementMap,
    },
    /// Activates a published map for every bucket of a strategy that has no
    /// activation yet. Explicit, so nothing initializes as a create side effect.
    #[serde(rename = "RealmConfigActivationsInitialized")]
    ConfigActivationsInitialized {
        strategy_id: Ulid,
        candidate_map_epoch: u64,
    },
    /// Starts a proof-gated handoff of a strategy's buckets to a target map.
    #[serde(rename = "RealmConfigTransitionStarted")]
    ConfigTransitionStarted {
        plan: TransitionPlan,
    },
    /// An old holder's frozen frontier for one bucket.
    #[serde(rename = "RealmConfigTransitionBarrierReported")]
    TransitionBarrierReported {
        transition_id: Ulid,
        bucket: u32,
        reported_by: NodeId,
        frontier: Vec<u8>,
    },
    /// A target holder's signed completion proof. Admitted only when the origin
    /// is the signing holder and the signature covers this exact tuple.
    #[serde(rename = "RealmConfigTransitionProofSubmitted")]
    TransitionProofSubmitted {
        transition_id: Ulid,
        strategy_id: Ulid,
        proof: CompletionProof,
    },
    #[serde(rename = "RealmConfigTransitionAborted")]
    ConfigTransitionAborted {
        transition_id: Ulid,
    },
    /// Cuts one bucket over without every proof; the reducer still requires at
    /// least one verified proof.
    #[serde(rename = "RealmConfigTransitionBucketForced")]
    TransitionBucketForced {
        transition_id: Ulid,
        bucket: u32,
        at_risk_report: String,
    },
    /// Diagnostics only: a stall never moves authority.
    #[serde(rename = "RealmConfigTransitionStallReported")]
    TransitionStallReported {
        transition_id: Ulid,
        bucket: u32,
        reported_by: NodeId,
        reason: String,
    },
    #[serde(rename = "RealmConfigPoliciesSet")]
    ConfigPoliciesSet {
        policies: Vec<crate::request_policy::RequestPolicy>,
    },
    /// Revokes one token hash until expiry. The trusted origin attests its owner;
    /// receivers recheck owner or admin authority without replicating the token.
    #[serde(rename = "RealmConfigTokenRevoked")]
    ConfigTokenRevoked {
        token_hash: String,
        expires_at: u64,
        token_owner: UserId,
    },
    GroupPoliciesSet {
        policies: Vec<crate::request_policy::RequestPolicy>,
    },
    /// A departing old holder's statement that its outbox holds nothing for
    /// the bucket any more, so its retention may end (postcard append-only:
    /// new variants only at the enum end).
    #[serde(rename = "RealmConfigTransitionDrainReported")]
    TransitionDrainReported {
        transition_id: Ulid,
        bucket: u32,
        reported_by: NodeId,
    },
    /// Stores the realm's submission-family placement strategy at creation. The
    /// reducer refuses a nil id and any later change, so family routing is
    /// immutable once one node has observed it.
    #[serde(rename = "RealmConfigJobFamilySet")]
    JobFamilySet {
        strategy_id: Ulid,
    },
    /// Replaces the realm's compute configuration wholesale: the directed
    /// location links the planner estimates transfers with, and the standing
    /// group compute quotas new admissions are decided against.
    #[serde(rename = "RealmConfigComputeSet")]
    ConfigComputeSet {
        compute: RealmComputeConfig,
    },
    /// Drops a node from realm membership. The node keeps its keys but stops
    /// being an admitted peer wherever the configuration replicates, so an
    /// evicted device loses its connections at the next membership refresh.
    #[serde(rename = "RealmConfigNodeRemoved")]
    ConfigNodeRemoved {
        node_id: NodeId,
        /// The last revision of each set the node published, as the remover held them;
        /// relays of the node's snapshots stop there.
        cutoffs: Vec<crate::structs::storage::distribution::PublisherCutoff>,
    },
    /// Renames a group after creation. Only the label changes; the group id and
    /// every permission path stay as they are (postcard append-only: new
    /// variants only at the enum end).
    #[serde(rename = "GroupDisplayNameSet")]
    DisplayNameSet {
        display_name: String,
    },
    GroupJoinRequested {
        request: crate::join_request::JoinRequest,
    },
    GroupJoinDecided {
        decision: crate::join_request::JoinDecision,
    },
    GroupDeleted {
        certificate: Box<crate::structs::identity::group_delete::GroupDeleteCertificate>,
    },
    /// Sets or clears where new datasets of the group store their files.
    GroupLocationSet {
        location: Option<crate::structs::storage::dataset_location::DatasetLocation>,
    },
    /// Replaces the realm federation settings with their newly signed descriptor.
    #[serde(rename = "RealmConfigFederationSet")]
    ConfigFederationSet {
        settings: Box<crate::federation::FederationSettings>,
    },
    /// Links a login of another realm to this local account.
    UserAliasAdded {
        alias: UserId,
    },
    /// Removes a linked login of another realm from this local account.
    UserAliasRemoved {
        alias: UserId,
    },
    /// Replaces the realm default on/off state of optional portal features.
    #[serde(rename = "RealmConfigPortalFeaturesSet")]
    ConfigPortalSet {
        features: BTreeMap<String, bool>,
    },
    /// The publisher's signed full snapshot of one distributed bucket's revision.
    DistributionPublished {
        snapshot: Box<crate::structs::storage::distribution::snapshot::SignedSnapshot>,
    },
    /// Replaces whether replicas count toward group quotas. Its own operation, so quota events
    /// signed before the setting keep their encoding.
    #[serde(rename = "RealmConfigReplicasSet")]
    ConfigReplicasSet {
        replicas: crate::structs::identity::realm::ReplicaQuota,
    },
    /// Sets or clears the realm-administered display name of a node. It is a label for people
    /// only: placement, routing and policy never read it.
    #[serde(rename = "RealmConfigNodeNameSet")]
    NodeNameSet {
        node_id: NodeId,
        display_name: Option<String>,
    },
    /// Sets or clears where a node is shown on a map; like its display name, presentation only.
    #[serde(rename = "RealmConfigNodePlaceSet")]
    NodePlaceSet {
        node_id: NodeId,
        place: Option<crate::structs::identity::realm::NodePlace>,
    },
    /// Names the one management node that runs account merges. Only the named node hands the
    /// role on, so two nodes never merge at once; a realm pins its first node when created.
    #[serde(rename = "RealmConfigMergeCoordinatorSet")]
    MergeCoordinatorSet {
        node_id: NodeId,
    },
    /// Sets or deletes one realm vault record. Each entry is its own path, so writes to
    /// different entries never conflict; concurrent writes of one entry leave it absent.
    #[serde(rename = "RealmConfigVaultSet")]
    ConfigVaultSet {
        entry: crate::realm_vault::RealmVaultEntry,
        record: Option<crate::realm_vault::RealmVaultRecord>,
    },
    /// Sets or removes the realm email profile. Concurrent writes turn email off on every node
    /// until a realm admin sets it again.
    #[serde(rename = "RealmConfigEmailSet")]
    ConfigEmailSet {
        profile: Option<crate::structs::execution::email::RealmEmailProfile>,
    },
    /// Sets or deletes the record of one named realm secret. Each name is its own path;
    /// concurrent writes of one name leave it absent until a realm admin writes it again.
    #[serde(rename = "RealmConfigSecretSet")]
    ConfigSecretSet {
        name: crate::secrets::SecretName,
        info: Option<crate::secrets::SecretRecord>,
    },
    /// Publishes or withdraws one plugin version. Each version is its own path; two
    /// publishes of one version at once leave it absent until it is published again.
    #[serde(rename = "RealmConfigPluginSet")]
    ConfigPluginSet {
        name: String,
        version: String,
        plugin: Option<crate::plugins::PublishedPlugin>,
    },
    /// Writes or deletes one plugin install record. Two writes of one install at once leave it
    /// absent until it is written again.
    #[serde(rename = "RealmConfigInstallSet")]
    ConfigInstallSet {
        install_id: ulid::Ulid,
        install: Option<Box<crate::plugin_installs::PluginInstall>>,
    },
    /// Replaces the realm feature policy (postcard append-only: new variants only at the end).
    #[serde(rename = "RealmConfigFeaturesSet")]
    ConfigFeaturesSet {
        features: BTreeMap<
            crate::structs::identity::features::Feature,
            crate::structs::identity::features::FeatureMode,
        >,
    },
    /// A drain report with the encoded [`crate::structs::placement::transition::DrainLimit`] of the
    /// reporter. Without it, as in `TransitionDrainReported`, its changes keep counting.
    #[serde(rename = "RealmConfigTransitionDrainCounted")]
    TransitionDrainCounted {
        transition_id: Ulid,
        bucket: u32,
        reported_by: NodeId,
        limit: Vec<u8>,
    },
    /// Replaces the whole quota policy, so two administrators never end with a mix of both. Earlier
    /// releases wrote `ConfigQuotaSet` and `ConfigReplicasSet` one after the other.
    #[serde(rename = "RealmConfigQuotaReplaced")]
    ConfigQuotaReplaced {
        quota: QuotaConfig,
        replicas: crate::structs::identity::realm::ReplicaQuota,
    },
}

impl AdminDocumentOperation {
    /// Whether applying this operation can remove or narrow a READ scope.
    pub fn narrows_reads(&self) -> bool {
        match self {
            Self::GroupAssignmentRemoved { .. }
            | Self::RealmAssignmentRemoved { .. }
            | Self::GroupRoleRemoved { .. }
            | Self::ConfigPoliciesSet { .. }
            | Self::GroupPoliciesSet { .. } => true,
            Self::GroupRoleCreated { role } | Self::RealmRoleCreated { role } => {
                role.permissions.values().any(|p| *p == Permission::DENY)
            }
            _ => false,
        }
    }
}

/// The bits of an origin sequence that hold the number; the series lies above them.
const SERIES_SHIFT: u32 = 32;

/// Who counts events: a node in one of its series. In series 0 it is the node id itself, and any
/// other series changes the last four bytes, so it is no key that somebody could sign with.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventOrigin([u8; 32]);

impl EventOrigin {
    /// The origin of an event that `node_id` gave the number `origin_seq`.
    pub fn new(node_id: &NodeId, origin_seq: u64) -> Self {
        let mut bytes = *node_id.as_bytes();
        let series = ((origin_seq >> SERIES_SHIFT) as u32).to_be_bytes();
        for (byte, part) in bytes[28..].iter_mut().zip(series) {
            *byte ^= part;
        }
        Self(bytes)
    }

    /// Whether this is `node_id` in any of its series.
    pub fn belongs_to(&self, node_id: &NodeId) -> bool {
        self.0[..28] == node_id.as_bytes()[..28]
    }
}

impl From<&NodeId> for EventOrigin {
    fn from(node_id: &NodeId) -> Self {
        Self::new(node_id, 0)
    }
}

impl From<NodeId> for EventOrigin {
    fn from(node_id: NodeId) -> Self {
        Self::from(&node_id)
    }
}

impl std::fmt::Debug for EventOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "EventOrigin({})", hex::encode(self.0))
    }
}

/// The form of a node id: hex for people, else the plain bytes.
impl Serialize for EventOrigin {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match serializer.is_human_readable() {
            true => serializer.serialize_str(&hex::encode(self.0)),
            false => self.0.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for EventOrigin {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if !deserializer.is_human_readable() {
            return <[u8; 32]>::deserialize(deserializer).map(Self);
        }
        let mut bytes = [0; 32];
        let text = String::deserialize(deserializer)?;
        hex::decode_to_slice(text, &mut bytes).map_err(serde::de::Error::custom)?;
        Ok(Self(bytes))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminDocumentClock {
    pub origins: BTreeMap<EventOrigin, u64>,
}

impl AdminDocumentClock {
    /// The last number of `origin`; a node alone stands for its series 0.
    pub fn sequence_for(&self, origin: impl Into<EventOrigin>) -> u64 {
        self.origins
            .get(&origin.into())
            .copied()
            .unwrap_or_default()
    }

    /// The number that follows in the `series` of `node_id`, `None` once the series is full: the
    /// number never runs into the bits of the series.
    pub fn next_number(&self, node_id: &NodeId, series: u32) -> Option<u64> {
        let before = u64::from(series) << SERIES_SHIFT;
        let last = self.sequence_for(EventOrigin::new(node_id, before));
        let next = last.max(before).checked_add(1)?;
        (next >> SERIES_SHIFT == u64::from(series)).then_some(next)
    }

    pub fn observes(&self, dot: &AdminDocumentDot) -> bool {
        self.sequence_for(dot.origin()) >= dot.origin_seq
    }

    /// Whether this clock covers every component of `other`, a missing component counting as 0.
    /// Of two concurrent clocks neither covers the other.
    pub fn covers(&self, other: &AdminDocumentClock) -> bool {
        (other.origins.iter()).all(|(origin, seq)| self.sequence_for(*origin) >= *seq)
    }

    pub fn advance(&mut self, origin_node_id: NodeId, origin_seq: u64) {
        let origin = EventOrigin::new(&origin_node_id, origin_seq);
        let current = self.origins.entry(origin).or_default();
        *current = (*current).max(origin_seq);
    }

    /// Takes in everything `other` covers.
    pub fn merge(&mut self, other: &AdminDocumentClock) {
        for (origin, seq) in &other.origins {
            let current = self.origins.entry(*origin).or_default();
            *current = (*current).max(*seq);
        }
    }

    pub fn with_observed(mut self, origin_node_id: NodeId, origin_seq: u64) -> Self {
        self.advance(origin_node_id, origin_seq);
        self
    }
}

/// What the author of a change of rights, of a group or of a user had seen of the documents that
/// decide about it. Every node judges the change by these clocks, whatever it knows itself.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KnownClocks {
    /// The events of the realm config that added, changed or removed a node.
    pub nodes: AdminDocumentClock,
    /// The events of the realm roles.
    pub rights: AdminDocumentClock,
    /// The group that owns a changed service account, and its events.
    pub group: Option<(GroupId, AdminDocumentClock)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AdminDocumentDot {
    pub event_id: Ulid,
    pub origin_node_id: NodeId,
    /// See [`AdminDocumentEvent::origin_seq`].
    pub origin_seq: u64,
}

impl AdminDocumentDot {
    pub fn origin(&self) -> EventOrigin {
        EventOrigin::new(&self.origin_node_id, self.origin_seq)
    }
}

/// One stretch of a node's infrastructure membership: its add event and every removal event that
/// saw that add. Retained after removal and re-addition, so old writes keep their evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInterval {
    pub node_id: NodeId,
    pub added: AdminDocumentDot,
    pub removed: Vec<AdminDocumentDot>,
}

impl NodeInterval {
    /// Whether a writer whose realm config clock was `clock` was inside this interval.
    pub fn open_at(&self, clock: &AdminDocumentClock) -> bool {
        clock.observes(&self.added) && !self.removed.iter().any(|dot| clock.observes(dot))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdminDocumentTarget {
    Group {
        group_id: GroupId,
    },
    Realm {
        realm_id: RealmId,
    },
    User {
        user_id: UserId,
    },
    RealmConfig {
        realm_id: RealmId,
    },
    /// One distributed bucket's record; it rides the realm config topic to every realm node.
    Distribution {
        realm_id: RealmId,
        set_id: Ulid,
    },
}

impl AdminDocumentTarget {
    /// Whether other documents decide about a change of this one, so that it names their clocks.
    pub fn names_clocks(&self) -> bool {
        match self {
            Self::Group { .. } | Self::Realm { .. } | Self::User { .. } => true,
            Self::RealmConfig { .. } | Self::Distribution { .. } => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminRoleDefinition {
    pub role_id: RoleId,
    pub name: String,
    pub permissions: BTreeMap<String, Permission>,
}

impl From<&Role> for AdminRoleDefinition {
    fn from(role: &Role) -> Self {
        Self {
            role_id: role.role_id,
            name: role.name.clone(),
            permissions: role
                .permissions
                .iter()
                .map(|(path, permission)| (path.clone(), permission.clone()))
                .collect(),
        }
    }
}

impl From<Role> for AdminRoleDefinition {
    fn from(role: Role) -> Self {
        Self::from(&role)
    }
}

/// Whether `after` drops a role, permission change or assignment of `before`, or assigns a DENY
/// role to a new user: each can narrow a READ scope.
pub fn roles_narrowed(
    before: &std::collections::HashMap<RoleId, Role>,
    after: &std::collections::HashMap<RoleId, Role>,
) -> bool {
    let lost = before.iter().any(|(id, old)| {
        after.get(id).is_none_or(|new| {
            new.permissions != old.permissions || !old.assigned_users.is_subset(&new.assigned_users)
        })
    });
    lost || after.iter().any(|(id, new)| {
        let old = before.get(id).map(|r| &r.assigned_users);
        new.permissions.values().any(|p| *p == Permission::DENY)
            && new
                .assigned_users
                .iter()
                .any(|u| old.is_none_or(|o| !o.contains(u)))
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminDocumentEvent {
    pub event_id: Ulid,
    pub target: AdminDocumentTarget,
    pub origin_node_id: NodeId,
    /// The number among the events of this node for this document, in the lower half. The upper
    /// half names its series: a node restored from a backup goes on in a new one, so it never gives
    /// a number twice.
    pub origin_seq: u64,
    pub observed: AdminDocumentClock,
    /// `None` for the realm config and distribution sets: their own clock says all.
    pub known_clocks: Option<KnownClocks>,
    pub actor: Actor,
    pub op: AdminDocumentOperation,
}

impl AdminDocumentEvent {
    pub fn dot(&self) -> AdminDocumentDot {
        AdminDocumentDot {
            event_id: self.event_id,
            origin_node_id: self.origin_node_id,
            origin_seq: self.origin_seq,
        }
    }

    pub fn origin(&self) -> EventOrigin {
        self.dot().origin()
    }

    /// The series of the number, 0 on a node that was never restored.
    pub fn series(&self) -> u32 {
        (self.origin_seq >> SERIES_SHIFT) as u32
    }

    /// The number within its series.
    pub fn number(&self) -> u32 {
        self.origin_seq as u32
    }

    /// Deterministic bytes the origin signs. Binds the whole envelope plus the
    /// placement it rides, so a relay can forward but never re-target, re-actor,
    /// or re-shard another origin's event.
    pub fn signing_bytes(&self, placement: &PlacementRef) -> Result<Vec<u8>, postcard::Error> {
        postcard::to_allocvec(&(DOCUMENT_EVENT_DOMAIN, self, placement))
    }

    /// Whether `signature` is the origin node's signature over this envelope.
    pub fn origin_signed(&self, placement: &PlacementRef, signature: &iroh::Signature) -> bool {
        self.signing_bytes(placement)
            .is_ok_and(|bytes| self.origin_node_id.verify(&bytes, signature).is_ok())
    }
}

#[cfg(test)]
#[path = "document_event_tests.rs"]
mod tests;
