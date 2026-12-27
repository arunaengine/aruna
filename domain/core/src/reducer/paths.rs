//! Names the group, user and realm config attribute paths and the paths each operation writes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::placement::{
    activation_path, band_pool_path, candidate_map_path, handle_range_path, placement_binding_path,
    placement_node_path, placement_override_path, placement_strategy_path, strategy_binding_path,
    transition_abort_path, transition_barrier_path, transition_drain_path, transition_force_path,
    transition_path, transition_proof_path, transition_stall_path,
};
use super::revocation::revoked_token_path;
use crate::admin_documents::{
    AdminDocumentDot, AdminDocumentEvent, AdminDocumentOperation, AdminRoleDefinition,
};
use crate::id::NodeId;
use crate::structs::identity::realm::{
    MetadataReplicationConfig, OidcProviderConfig, QuotaConfig, RealmDiscoveryConfig,
    RealmNodeKind, ReplicaQuota,
};
use crate::structs::placement::compute_config::RealmComputeConfig;
use crate::structs::placement::record::{
    BindingScope, DocumentClass, NodePlacementEntry, PlacementBinding, PlacementOverride,
    PlacementStrategy, StrategyBinding,
};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::types::RoleId;
use crate::user::id::UserId;
use std::collections::BTreeMap;
use std::str::FromStr;
use ulid::Ulid;

pub const USER_NAME_PATH: &str = "user.name";
pub const DISPLAY_NAME_PATH: &str = "group.display_name";
pub const REALM_ID_PATH: &str = "group.realm_id";
pub const GROUP_OWNER_PATH: &str = "group.owner";
pub const GROUP_POLICIES_PATH: &str = "group.policies";
pub const GROUP_DELETED_PATH: &str = "group.deleted";
pub const GROUP_LOCATION_PATH: &str = "group.dataset_location";
pub const METADATA_REPLICATION_PATH: &str = "realm_config.settings.metadata_replication";
pub const CONFIG_DISCOVERY_PATH: &str = "realm_config.settings.discovery";
pub const CONFIG_DESCRIPTION_PATH: &str = "realm_config.description";
pub const CONFIG_QUOTA_PATH: &str = "realm_config.quota";
pub const CONFIG_COMPUTE_PATH: &str = "realm_config.compute";
pub const CONFIG_FEDERATION_PATH: &str = "realm_config.federation";
pub const CONFIG_PORTAL_PATH: &str = "realm_config.portal_features";
pub const CONFIG_MERGE_PATH: &str = "realm_config.merge_coordinator";
pub const CONFIG_EMAIL_PATH: &str = "realm_config.email";
pub const CONFIG_REPLICAS_PATH: &str = "realm_config.replica_quota";
pub const CONFIG_FEATURES_PATH: &str = "realm_config.features";
pub const CONFIG_POLICIES_PATH: &str = "realm_config.request_policies";
pub const CONFIG_STRATEGY_PATH: &str = "realm_config.placement.default_strategy";
pub const JOB_FAMILY_PATH: &str = "realm_config.placement.job_family_strategy";
pub const REVOKED_TOKENS_PATH: &str = "realm_config.revoked_tokens";

pub(super) fn event_observes_dot(event: &AdminDocumentEvent, dot: &AdminDocumentDot) -> bool {
    event.observed.observes(dot)
        || (event.origin() == dot.origin() && event.origin_seq > dot.origin_seq)
}

/// The places in the state of a document that `op` sets.
pub fn operation_paths(op: &AdminDocumentOperation) -> Vec<String> {
    match op {
        AdminDocumentOperation::GroupRoleAdded { role_id }
        | AdminDocumentOperation::GroupRoleCreated {
            role: AdminRoleDefinition { role_id, .. },
        }
        | AdminDocumentOperation::GroupRoleRemoved { role_id } => vec![group_role_path(role_id)],
        AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id }
        | AdminDocumentOperation::GroupAssignmentRemoved { role_id, user_id } => {
            vec![group_user_path(role_id, user_id)]
        }
        AdminDocumentOperation::GroupJoinRequested { request } => {
            vec![crate::join_request::request_path(request.request_id)]
        }
        AdminDocumentOperation::GroupDeleted { .. } => vec![GROUP_DELETED_PATH.to_string()],
        AdminDocumentOperation::GroupJoinDecided { decision } => {
            let mut paths = vec![crate::join_request::decision_path(decision.request_id)];
            paths.extend(
                decision
                    .role_ids
                    .iter()
                    .map(|role_id| group_user_path(role_id, &decision.user_id)),
            );
            paths
        }
        AdminDocumentOperation::UserAttributeSet { key, .. }
        | AdminDocumentOperation::UserAttributeRemoved { key } => vec![user_attribute_path(key)],
        AdminDocumentOperation::UserNameSet { .. } => vec![USER_NAME_PATH.to_string()],
        AdminDocumentOperation::SubjectIdAdded { subject_id }
        | AdminDocumentOperation::SubjectIdRemoved { subject_id } => {
            vec![user_subject_path(subject_id)]
        }
        AdminDocumentOperation::UserAliasAdded { alias }
        | AdminDocumentOperation::UserAliasRemoved { alias } => vec![user_alias_path(alias)],
        AdminDocumentOperation::RealmRoleAdded { role_id }
        | AdminDocumentOperation::RealmRoleCreated {
            role: AdminRoleDefinition { role_id, .. },
        } => vec![realm_role_path(role_id)],
        AdminDocumentOperation::RealmAssignmentAdded { role_id, user_id }
        | AdminDocumentOperation::RealmAssignmentRemoved { role_id, user_id } => {
            vec![realm_user_path(role_id, user_id)]
        }
        AdminDocumentOperation::ConfigNodeEnsured { node_id, .. } => {
            vec![config_node_path(node_id)]
        }
        AdminDocumentOperation::ConfigNodeRemoved { node_id, .. } => {
            vec![config_node_path(node_id), publisher_cutoffs_path(node_id)]
        }
        AdminDocumentOperation::OidcProviderUpserted { provider } => {
            vec![config_oidc_path(&provider.id)]
        }
        AdminDocumentOperation::OidcProviderRemoved { provider_id } => {
            vec![config_oidc_path(provider_id)]
        }
        AdminDocumentOperation::ConfigSettingsSet { .. } => vec![
            METADATA_REPLICATION_PATH.to_string(),
            CONFIG_DISCOVERY_PATH.to_string(),
        ],
        AdminDocumentOperation::GroupCreated { .. } => vec![
            DISPLAY_NAME_PATH.to_string(),
            REALM_ID_PATH.to_string(),
            GROUP_OWNER_PATH.to_string(),
        ],
        AdminDocumentOperation::DisplayNameSet { .. } => {
            vec![DISPLAY_NAME_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigDescriptionSet { .. } => {
            vec![CONFIG_DESCRIPTION_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigQuotaSet { .. } => {
            vec![CONFIG_QUOTA_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigQuotaReplaced { .. } => vec![
            CONFIG_QUOTA_PATH.to_string(),
            CONFIG_REPLICAS_PATH.to_string(),
        ],
        AdminDocumentOperation::ConfigComputeSet { .. } => {
            vec![CONFIG_COMPUTE_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigFederationSet { .. } => {
            vec![CONFIG_FEDERATION_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigPortalSet { .. } => {
            vec![CONFIG_PORTAL_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigReplicasSet { .. } => {
            vec![CONFIG_REPLICAS_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigFeaturesSet { .. } => {
            vec![CONFIG_FEATURES_PATH.to_string()]
        }
        AdminDocumentOperation::MergeCoordinatorSet { .. } => {
            vec![CONFIG_MERGE_PATH.to_string()]
        }
        AdminDocumentOperation::ConfigVaultSet { entry, .. } => vec![vault_entry_path(entry)],
        AdminDocumentOperation::ConfigEmailSet { .. } => vec![CONFIG_EMAIL_PATH.to_string()],
        AdminDocumentOperation::ConfigSecretSet { name, .. } => vec![secret_info_path(name)],
        AdminDocumentOperation::ConfigPluginSet { name, version, .. } => {
            vec![plugin_entry_path(name, version)]
        }
        AdminDocumentOperation::ConfigInstallSet { install_id, .. } => {
            vec![plugin_install_path(install_id)]
        }
        AdminDocumentOperation::NodeNameSet { node_id, .. } => vec![node_name_path(node_id)],
        AdminDocumentOperation::NodePlaceSet { node_id, .. } => vec![node_place_path(node_id)],
        AdminDocumentOperation::ConfigPoliciesSet { .. } => {
            vec![CONFIG_POLICIES_PATH.to_string()]
        }
        AdminDocumentOperation::GroupPoliciesSet { .. } => {
            vec![GROUP_POLICIES_PATH.to_string()]
        }
        AdminDocumentOperation::GroupLocationSet { .. } => {
            vec![GROUP_LOCATION_PATH.to_string()]
        }
        AdminDocumentOperation::NodePlacementSet { entry } => {
            vec![placement_node_path(&entry.node_id)]
        }
        AdminDocumentOperation::NodePlacementRemoved { node_id } => {
            vec![placement_node_path(node_id)]
        }
        AdminDocumentOperation::PlacementStrategyUpserted { strategy } => {
            vec![placement_strategy_path(&strategy.strategy_id)]
        }
        AdminDocumentOperation::PlacementStrategyRemoved { strategy_id } => {
            vec![placement_strategy_path(strategy_id)]
        }
        AdminDocumentOperation::ConfigStrategySet { .. } => {
            vec![CONFIG_STRATEGY_PATH.to_string()]
        }
        AdminDocumentOperation::JobFamilySet { .. } => {
            vec![JOB_FAMILY_PATH.to_string()]
        }
        AdminDocumentOperation::StrategyBindingSet { binding } => {
            vec![strategy_binding_path(&binding.scope)]
        }
        AdminDocumentOperation::StrategyBindingRemoved { scope } => {
            vec![strategy_binding_path(scope)]
        }
        AdminDocumentOperation::PlacementOverrideSet { record } => {
            vec![placement_override_path(&record.subject)]
        }
        AdminDocumentOperation::PlacementOverrideRemoved { subject } => {
            vec![placement_override_path(subject)]
        }
        AdminDocumentOperation::PlacementBindingAppended { binding } => {
            vec![placement_binding_path(binding.handle)]
        }
        AdminDocumentOperation::CandidateMapPublished { map } => {
            vec![candidate_map_path(map.epoch)]
        }
        AdminDocumentOperation::ConfigActivationsInitialized { strategy_id, .. } => {
            vec![activation_path(strategy_id)]
        }
        AdminDocumentOperation::ConfigTransitionStarted { plan } => {
            vec![transition_path(&plan.transition_id)]
        }
        AdminDocumentOperation::TransitionBarrierReported {
            transition_id,
            bucket,
            reported_by,
            ..
        } => {
            vec![transition_barrier_path(transition_id, *bucket, reported_by)]
        }
        AdminDocumentOperation::TransitionProofSubmitted {
            transition_id,
            proof,
            ..
        } => {
            vec![transition_proof_path(
                transition_id,
                proof.bucket,
                &proof.holder,
            )]
        }
        AdminDocumentOperation::ConfigTransitionAborted { transition_id } => {
            vec![transition_abort_path(transition_id)]
        }
        AdminDocumentOperation::TransitionBucketForced {
            transition_id,
            bucket,
            ..
        } => {
            vec![transition_force_path(transition_id, *bucket)]
        }
        AdminDocumentOperation::TransitionStallReported {
            transition_id,
            bucket,
            reported_by,
            ..
        } => {
            vec![transition_stall_path(transition_id, *bucket, reported_by)]
        }
        AdminDocumentOperation::TransitionDrainReported {
            transition_id,
            bucket,
            reported_by,
        }
        | AdminDocumentOperation::TransitionDrainCounted {
            transition_id,
            bucket,
            reported_by,
            ..
        } => {
            vec![transition_drain_path(transition_id, *bucket, reported_by)]
        }
        AdminDocumentOperation::HandleRangeGranted { range } => {
            vec![handle_range_path(range.range_id)]
        }
        AdminDocumentOperation::BandPoolAssigned { pool } => {
            vec![band_pool_path(pool.pool_id)]
        }
        AdminDocumentOperation::ConfigTokenRevoked {
            token_hash,
            expires_at,
            token_owner,
        } => {
            vec![revoked_token_path(token_hash, *expires_at, token_owner)]
        }
        // Stored per event by the distribution reducer, never as an attribute path.
        AdminDocumentOperation::DistributionPublished { .. } => Vec::new(),
    }
}

pub(super) fn role_definition_value(role: &AdminRoleDefinition) -> String {
    serde_json::to_string(role).expect("admin document role definition serializes")
}

pub fn user_attribute_path(key: &str) -> String {
    format!("user.attributes.{key}")
}

pub fn user_subject_path(subject_id: &str) -> String {
    format!("user.subject_ids.{subject_id}")
}

pub const USER_ALIAS_PREFIX: &str = "user.aliases.";

pub fn user_alias_path(alias: &UserId) -> String {
    format!("{USER_ALIAS_PREFIX}{alias}")
}

pub fn group_role_path(role_id: &RoleId) -> String {
    format!("group.roles.{role_id}")
}

pub fn group_user_path(role_id: &RoleId, user_id: &UserId) -> String {
    format!("group.roles.{role_id}.assigned_users.{user_id}")
}

pub fn realm_role_path(role_id: &RoleId) -> String {
    format!("realm.roles.{role_id}")
}

pub fn realm_user_path(role_id: &RoleId, user_id: &UserId) -> String {
    format!("realm.roles.{role_id}.assigned_users.{user_id}")
}

pub const CONFIG_NODE_PREFIX: &str = "realm_config.nodes.";

pub fn config_node_path(node_id: &NodeId) -> String {
    format!("{CONFIG_NODE_PREFIX}{node_id}")
}

pub fn publisher_cutoffs_path(node_id: &NodeId) -> String {
    format!("realm_config.publisher_cutoffs.{node_id}")
}

pub fn node_name_path(node_id: &NodeId) -> String {
    format!("realm_config.node_names.{node_id}")
}

pub fn node_place_path(node_id: &NodeId) -> String {
    format!("realm_config.node_places.{node_id}")
}

pub const VAULT_ENTRY_PREFIX: &str = "realm_config.vault.";

/// One path per entry, `realm_config.vault.<purpose tag>.<id>`.
pub fn vault_entry_path(entry: &crate::realm_vault::RealmVaultEntry) -> String {
    format!("{VAULT_ENTRY_PREFIX}{}.{}", entry.purpose.tag(), entry.id)
}

pub const NODE_HISTORY_PREFIX: &str = "realm_config.node_history.";

/// One retained path per infrastructure add or removal event of a node; never overwritten.
pub fn node_history_path(node_id: &NodeId, event_id: Ulid) -> String {
    format!("{NODE_HISTORY_PREFIX}{node_id}.{event_id}")
}

pub const SECRET_INFO_PREFIX: &str = "realm_config.secrets.";

/// One path per named realm secret, `realm_config.secrets.<name>`.
pub fn secret_info_path(name: &crate::secrets::SecretName) -> String {
    format!("{SECRET_INFO_PREFIX}{name}")
}

pub const PLUGIN_ENTRY_PREFIX: &str = "realm_config.plugins.";

/// One path per published version, `realm_config.plugins.<name>@<version>`.
pub fn plugin_entry_path(name: &str, version: &str) -> String {
    format!("{PLUGIN_ENTRY_PREFIX}{name}@{version}")
}

pub const PLUGIN_INSTALL_PREFIX: &str = "realm_config.plugin_installs.";

/// One path per install, `realm_config.plugin_installs.<install id>`.
pub fn plugin_install_path(install_id: &ulid::Ulid) -> String {
    format!("{PLUGIN_INSTALL_PREFIX}{install_id}")
}

pub fn config_oidc_path(provider_id: &str) -> String {
    format!("realm_config.oidc_providers.{provider_id}")
}
pub fn binding_scope_key(scope: &BindingScope) -> String {
    match scope {
        BindingScope::Realm => "realm".to_string(),
        BindingScope::Group(group_id) => format!("group:{group_id}"),
        BindingScope::Class(class) => match class {
            DocumentClass::Admin => "class:admin",
            DocumentClass::Group => "class:group",
            DocumentClass::User => "class:user",
            DocumentClass::Metadata => "class:metadata",
            DocumentClass::MetadataRegistry => "class:metadata_registry",
            DocumentClass::JobControl => "class:job_control",
            DocumentClass::PlacementPolicy => "class:placement_policy",
            DocumentClass::UserVault => "class:user_vault",
        }
        .to_string(),
        BindingScope::MetadataPathPrefix(prefix) => format!(
            "metadata_path_prefix:{}",
            MetadataRegistryRecord::normalize_document_path(prefix)
        ),
    }
}

pub(super) fn normalized_binding_scope(scope: &BindingScope) -> BindingScope {
    match scope {
        BindingScope::MetadataPathPrefix(prefix) => BindingScope::MetadataPathPrefix(
            MetadataRegistryRecord::normalize_document_path(prefix),
        ),
        BindingScope::Realm => BindingScope::Realm,
        BindingScope::Group(group_id) => BindingScope::Group(*group_id),
        BindingScope::Class(class) => BindingScope::Class(*class),
    }
}

pub(super) fn normalized_strategy_binding(binding: &StrategyBinding) -> StrategyBinding {
    StrategyBinding {
        scope: normalized_binding_scope(&binding.scope),
        strategy_id: binding.strategy_id,
    }
}

pub(super) fn metadata_replication_value(
    metadata_replication: &MetadataReplicationConfig,
) -> String {
    serde_json::to_string(metadata_replication)
        .expect("admin document metadata replication config serializes")
}

pub(super) fn realm_discovery_value(discovery: &RealmDiscoveryConfig) -> String {
    serde_json::to_string(discovery).expect("admin document realm discovery config serializes")
}

pub(super) fn policies_value(policies: &[crate::request_policy::RequestPolicy]) -> String {
    serde_json::to_string(policies).expect("admin document policies serialize")
}

pub(super) fn policies_from_value(
    value: &str,
) -> Option<Vec<crate::request_policy::RequestPolicy>> {
    serde_json::from_str(value).ok()
}

pub(super) fn quota_value(quota: &QuotaConfig) -> String {
    serde_json::to_string(&supported_quota(quota)).expect("admin document quota config serializes")
}

pub(super) fn supported_quota(quota: &QuotaConfig) -> QuotaConfig {
    let mut quota = quota.clone();
    quota.group_overrides.sort_by_key(|over| over.group_id);
    quota.group_cap_overrides.sort_by_key(|over| over.user_id);
    quota
}

pub(super) fn placement_entry_value(entry: &NodePlacementEntry) -> String {
    serde_json::to_string(entry).expect("admin document placement entry serializes")
}

pub(super) fn placement_strategy_value(strategy: &PlacementStrategy) -> String {
    serde_json::to_string(strategy).expect("admin document placement strategy serializes")
}

pub(super) fn strategy_binding_value(binding: &StrategyBinding) -> String {
    serde_json::to_string(&normalized_strategy_binding(binding))
        .expect("admin document strategy binding serializes")
}

pub(super) fn placement_override_value(record: &PlacementOverride) -> String {
    serde_json::to_string(record).expect("admin document placement override serializes")
}

pub(super) fn placement_binding_value(binding: &PlacementBinding) -> String {
    serde_json::to_string(binding).expect("admin document placement binding serializes")
}

pub(super) fn oidc_provider_value(provider: &OidcProviderConfig) -> String {
    serde_json::to_string(provider).expect("admin document OIDC provider config serializes")
}

pub(super) fn node_kind_value(kind: &RealmNodeKind) -> String {
    serde_json::to_string(kind).expect("realm node kind serializes")
}

pub fn parse_group_role(path: &str) -> Option<RoleId> {
    let role_id = path.strip_prefix("group.roles.")?;

    if role_id.contains(".assigned_users.") {
        return None;
    }

    Ulid::from_string(role_id).ok()
}

pub fn parse_group_assignment(path: &str) -> Option<(RoleId, UserId)> {
    let path = path.strip_prefix("group.roles.")?;
    let (role_id, user_id) = path.split_once(".assigned_users.")?;

    Some((
        Ulid::from_string(role_id).ok()?,
        UserId::from_string(user_id).ok()?,
    ))
}

pub(super) fn group_assignment_role(path: &str) -> Option<RoleId> {
    parse_group_assignment(path).map(|(role_id, _)| role_id)
}

pub fn parse_realm_role(path: &str) -> Option<RoleId> {
    let role_id = path.strip_prefix("realm.roles.")?;

    if role_id.contains(".assigned_users.") {
        return None;
    }

    Ulid::from_string(role_id).ok()
}

pub fn parse_realm_assignment(path: &str) -> Option<(RoleId, UserId)> {
    let path = path.strip_prefix("realm.roles.")?;
    let (role_id, user_id) = path.split_once(".assigned_users.")?;

    Some((
        Ulid::from_string(role_id).ok()?,
        UserId::from_string(user_id).ok()?,
    ))
}

pub(super) fn realm_assignment_role(path: &str) -> Option<RoleId> {
    parse_realm_assignment(path).map(|(role_id, _)| role_id)
}

pub fn parse_config_node(path: &str) -> Option<NodeId> {
    let node_id = path.strip_prefix(CONFIG_NODE_PREFIX)?;
    NodeId::from_str(node_id).ok()
}

pub fn parse_config_oidc(path: &str) -> Option<&str> {
    path.strip_prefix("realm_config.oidc_providers.")
}

pub(super) fn decode_oidc_provider(value: &str) -> Option<OidcProviderConfig> {
    serde_json::from_str(value).ok()
}

pub(super) fn decode_metadata_replication(value: &str) -> Option<MetadataReplicationConfig> {
    serde_json::from_str(value).ok()
}

pub(super) fn decode_realm_discovery(value: &str) -> Option<RealmDiscoveryConfig> {
    serde_json::from_str(value).ok()
}

/// The compute configuration is stored canonically: link and quota order must
/// not decide whether two publishers agree.
pub(super) fn compute_value(compute: &RealmComputeConfig) -> String {
    serde_json::to_string(&canonical_compute(compute))
        .expect("admin document compute config serializes")
}

pub(super) fn canonical_compute(compute: &RealmComputeConfig) -> RealmComputeConfig {
    let mut compute = compute.clone();
    compute
        .links
        .sort_by(|left, right| (&left.from, &left.to).cmp(&(&right.from, &right.to)));
    compute.group_quotas.sort_by_key(|entry| entry.group_id);
    compute
}

pub(super) fn compute_from_value(value: &str) -> Option<RealmComputeConfig> {
    serde_json::from_str(value)
        .ok()
        .map(|compute| canonical_compute(&compute))
}

pub(super) fn federation_value(settings: &crate::federation::FederationSettings) -> String {
    serde_json::to_string(settings).expect("admin document federation settings serialize")
}

/// JSON maps keep key order, so equal settings encode to equal values.
pub(super) fn replicas_value(replicas: &ReplicaQuota) -> String {
    serde_json::to_string(replicas).expect("admin document replica quota serializes")
}

/// JSON maps keep key order, so equal feature sets encode to equal values.
pub(super) fn portal_value(features: &BTreeMap<String, bool>) -> String {
    serde_json::to_string(features).expect("admin document portal features serialize")
}

/// Sorted maps keep key order, so equal policies encode to equal values.
pub(super) fn features_value(
    features: &BTreeMap<
        crate::structs::identity::features::Feature,
        crate::structs::identity::features::FeatureMode,
    >,
) -> String {
    serde_json::to_string(features).expect("admin document feature policy serializes")
}

pub(super) fn quota_from_value(value: &str) -> Option<QuotaConfig> {
    serde_json::from_str(value)
        .ok()
        .map(|quota| supported_quota(&quota))
}
pub(super) fn decode_node_kind(value: &str) -> Option<RealmNodeKind> {
    serde_json::from_str(value).ok()
}
