//! Groups the reducer test modules and shares their imports and helper builders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    AdminApplyStatus, AdminAttributeVersion, AdminConflict, AdminConflictValue, AdminDocumentError,
    AdminDocumentState,
};
use crate::admin_documents::{AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation};
use crate::auth::REVOCATION_GRACE_SECS;
use crate::id::NodeId;
use crate::reducer::overlay::materialize_user_operation;
use crate::reducer::paths::{
    CONFIG_DESCRIPTION_PATH, CONFIG_DISCOVERY_PATH, CONFIG_FEATURES_PATH, CONFIG_QUOTA_PATH,
    CONFIG_STRATEGY_PATH, DISPLAY_NAME_PATH, METADATA_REPLICATION_PATH, REALM_ID_PATH,
    USER_NAME_PATH, binding_scope_key, config_node_path, config_oidc_path, decode_node_kind,
    group_role_path, group_user_path, metadata_replication_value, node_kind_value,
    oidc_provider_value, parse_config_node, parse_config_oidc, parse_group_assignment,
    parse_group_role, parse_realm_assignment, parse_realm_role, realm_discovery_value,
    realm_role_path, realm_user_path, role_definition_value, user_attribute_path,
    user_subject_path,
};
use crate::reducer::placement::{
    handle_range_path, overlay_placement, parse_placement_node, parse_placement_strategy,
    parse_strategy_scope, placement_binding_handle, placement_binding_path, placement_node_path,
    placement_strategy_path, strategy_binding_path,
};
use crate::reducer::revocation::revoked_token_path;
use crate::structs::identity::realm::{
    GroupQuotaOverride, MetadataReplicationConfig, QuotaConfig, RealmConfigDocument,
    RealmDiscoveryConfig, RealmNodeKind, UserCapOverride,
};
use crate::structs::identity::user::User;
use crate::structs::placement::binding_directory::BindingError;
use crate::structs::placement::record::{
    AffinityEffect, AffinityRule, BindingScope, DocumentClass, FIRST_GRANTABLE_HANDLE, HandleRange,
    LabelMatch, MAX_SHARD_COUNT, NodePlacementEntry, PlacementBinding, PlacementOverride,
    PlacementScope, PlacementStrategy, StrategyBinding,
};
use crate::structs::placement::transition::{
    BucketPlan, CandidateMapNode, CandidatePlacementMap, CompletionProof, ProofClaim,
    TransitionLimits, TransitionPlan, TransitionStatus,
};
use crate::structs::storage::node_info::{CLASS_LABEL_PREFIX, KIND_LABEL_KEY};
use crate::structured_id::PlacementHandle;
use crate::user::id::UserId;
use crate::user::validation::{DEACTIVATED_ATTRIBUTE, STOPPED_BY_INSTALL, UserAttributeError};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

use crate::tests::reducer::*;
mod group;
mod joined;
mod placement;
mod realm_config;
mod revocation;
mod roles;
mod settings;
mod snapshot;
mod transitions;
mod user;
