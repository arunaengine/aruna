//! Applies the role changes that group and realm admin documents share to their reducer state.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminRoleDefinition,
};
use aruna_core::id_mint::IdMint;
use aruna_core::reducer::paths::{group_role_path, realm_role_path};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::structs::identity::auth::{Actor, Role};
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;

/// The admin document whose roles a change edits.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RoleScope {
    Group,
    Realm,
}

impl RoleScope {
    /// Whether `role_id` must be added again before a user is assigned to it: the role is
    /// neither materialized nor held in a conflict.
    pub fn needs_seed(self, state: &AdminDocumentState, role_id: RoleId) -> bool {
        let (roles, path) = match self {
            Self::Group => (state.materialized_group_roles(), group_role_path(&role_id)),
            Self::Realm => (state.materialized_realm_roles(), realm_role_path(&role_id)),
        };
        !roles.contains(&role_id) && !state.conflicts.contains_key(&path)
    }

    fn role_added(self, role_id: RoleId) -> AdminDocumentOperation {
        match self {
            Self::Group => AdminDocumentOperation::GroupRoleAdded { role_id },
            Self::Realm => AdminDocumentOperation::RealmRoleAdded { role_id },
        }
    }

    fn role_created(self, role: AdminRoleDefinition) -> AdminDocumentOperation {
        match self {
            Self::Group => AdminDocumentOperation::GroupRoleCreated { role },
            Self::Realm => AdminDocumentOperation::RealmRoleCreated { role },
        }
    }

    fn user_assigned(self, role_id: RoleId, user_id: UserId) -> AdminDocumentOperation {
        match self {
            Self::Group => AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id },
            Self::Realm => AdminDocumentOperation::RealmAssignmentAdded { role_id, user_id },
        }
    }
}

/// Assigns `user_id` to each role in order, adding a role again first where it needs a seed.
pub fn assign_roles(
    state: &mut AdminDocumentState,
    scope: RoleScope,
    actor: &Actor,
    user_id: UserId,
    role_ids: &[RoleId],
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<Vec<AdminDocumentEvent>, AdminDocumentError> {
    let mut admin_events = Vec::new();
    for role_id in role_ids {
        if scope.needs_seed(state, *role_id) {
            let operation = scope.role_added(*role_id);
            admin_events.push(state.apply_operation(actor, operation, ids.mint_event(now_ms))?);
        }
        let operation = scope.user_assigned(*role_id, user_id);
        admin_events.push(state.apply_operation(actor, operation, ids.mint_event(now_ms))?);
    }
    Ok(admin_events)
}

/// Creates `role`, then assigns its users in sorted order.
pub fn create_role(
    state: &mut AdminDocumentState,
    scope: RoleScope,
    actor: &Actor,
    role: &Role,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<Vec<AdminDocumentEvent>, AdminDocumentError> {
    let operation = scope.role_created(AdminRoleDefinition::from(role));
    let mut admin_events = vec![state.apply_operation(actor, operation, ids.mint_event(now_ms))?];
    for user_id in crate::sorted_user_ids(&role.assigned_users) {
        let operation = scope.user_assigned(role.role_id, user_id);
        admin_events.push(state.apply_operation(actor, operation, ids.mint_event(now_ms))?);
    }
    Ok(admin_events)
}
