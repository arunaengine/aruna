//! The source group's read rules that a scope replication checks before it sends a version.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id::NodeId;
use aruna_core::request_policy::{PolicyRequestExtras, policy_request_with};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::object_permission_path;
use aruna_core::types::GroupId;
use aruna_ops_identity::auth::enforcement::PolicyEvaluator;
use aruna_ops_identity::auth::permission_rules::PermissionRules;
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum SourceAuthorizationError {
    #[error("source access denied")]
    Denied,
    #[error("source authorization unavailable: {0}")]
    Unavailable(String),
}

pub struct SourceAuthorization {
    pub(in crate::replication) group_id: GroupId,
    pub(in crate::replication) source_node_id: NodeId,
    pub(in crate::replication) auth_context: AuthContext,
    pub(in crate::replication) permissions: PermissionRules,
    pub(in crate::replication) policies: PolicyEvaluator,
}

// Compiled rules and evaluators are derived state; identity fields decide equality.
impl PartialEq for SourceAuthorization {
    fn eq(&self, other: &Self) -> bool {
        self.group_id == other.group_id
            && self.source_node_id == other.source_node_id
            && self.auth_context == other.auth_context
    }
}

impl std::fmt::Debug for SourceAuthorization {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SourceAuthorization")
            .field("group_id", &self.group_id)
            .field("source_node_id", &self.source_node_id)
            .field("auth_context", &self.auth_context)
            .finish_non_exhaustive()
    }
}

impl SourceAuthorization {
    pub fn group_id(&self) -> GroupId {
        self.group_id
    }

    pub(super) fn allows(&self, bucket: &str, key: &str) -> Result<(), SourceAuthorizationError> {
        let path = object_permission_path(
            self.auth_context.realm_id,
            self.group_id,
            self.source_node_id,
            bucket,
            key,
        );
        if !self.permissions.allows(&path, &Permission::READ) {
            return Err(SourceAuthorizationError::Denied);
        }
        let request = policy_request_with(
            &path,
            &Permission::READ,
            Some(&self.auth_context),
            PolicyRequestExtras::operation("s3.GetObject"),
        );
        self.policies
            .evaluate(&request)
            .map_err(|_| SourceAuthorizationError::Denied)
    }
}
