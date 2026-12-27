//! Applies group events for roles, assignments, display name and join requests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::paths::role_definition_value;
use super::super::{AdminApplyStatus, AdminDocumentError, AdminDocumentState};
use crate::admin_documents::{AdminDocumentEvent, AdminDocumentOperation};
use crate::reducer::paths::{
    DISPLAY_NAME_PATH, GROUP_DELETED_PATH, GROUP_LOCATION_PATH, GROUP_POLICIES_PATH, policies_value,
};
use crate::user::id::UserId;
use ulid::Ulid;

impl AdminDocumentState {
    pub(super) fn apply_group(
        &mut self,
        event: &AdminDocumentEvent,
        group_id: &crate::types::GroupId,
    ) -> Result<AdminApplyStatus, AdminDocumentError> {
        match &event.op {
            AdminDocumentOperation::GroupDeleted { certificate } => {
                use crate::structs::identity::group_delete::{GroupDeletePhase, GroupDeleteRecord};
                if certificate.plan.group_id != *group_id
                    || certificate.plan.realm_id != event.actor.realm_id
                    || certificate.plan.coordinator != event.origin_node_id
                    || certificate.plan.requested_by != event.actor.user_id
                    || !certificate.verify()
                {
                    return Err(AdminDocumentError::InvalidGroupDeletion);
                }
                let record = GroupDeleteRecord {
                    plan: certificate.plan.clone(),
                    phase: GroupDeletePhase::Deleted,
                    deleted_by: Some(event.actor.user_id),
                    event: None,
                };
                let value = serde_json::to_string(&record)
                    .map_err(|_| AdminDocumentError::InvalidGroupDeletion)?;
                self.apply_group_field(event, GROUP_DELETED_PATH, Some(value));
            }
            AdminDocumentOperation::GroupCreated {
                realm_id,
                display_name,
                owner,
            } => self.apply_group_created(event, realm_id, display_name, owner),
            AdminDocumentOperation::GroupRoleAdded { role_id } => {
                self.apply_group_role(event, role_id, self.added_role(event, *role_id));
            }
            AdminDocumentOperation::GroupRoleCreated { role } => {
                self.apply_group_role(event, &role.role_id, role_definition_value(role));
            }
            AdminDocumentOperation::GroupRoleRemoved { role_id } => {
                self.remove_group_role(event, role_id);
            }
            AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id } => {
                self.apply_group_assignment(event, role_id, user_id, Some(user_id.to_string()));
            }
            AdminDocumentOperation::GroupAssignmentRemoved { role_id, user_id } => {
                self.apply_group_assignment(event, role_id, user_id, None);
            }
            AdminDocumentOperation::DisplayNameSet { display_name } => {
                self.apply_group_field(event, DISPLAY_NAME_PATH, Some(display_name.to_string()));
            }
            AdminDocumentOperation::GroupJoinRequested { request } => {
                if request.group_id != *group_id
                    || request.request_id.is_nil()
                    || request.user_id != event.actor.user_id
                    || request.user_id.is_nil()
                    || !self.admits_requester(event, &request.user_id)
                    || !crate::join_request::valid_message(&request.message)
                {
                    return Err(AdminDocumentError::InvalidJoinRequest);
                }
                let value = serde_json::to_string(request)
                    .map_err(|_| AdminDocumentError::InvalidJoinRequest)?;
                self.apply_group_field(
                    event,
                    &crate::join_request::request_path(request.request_id),
                    Some(value),
                );
            }
            AdminDocumentOperation::GroupJoinDecided { decision } => {
                use crate::join_request::JoinDecisionKind;
                if decision.request_id.is_nil()
                    || decision.user_id.is_nil()
                    || !self.admits_requester(event, &decision.user_id)
                    || decision.decided_by != event.actor.user_id
                    || !crate::join_request::valid_message(&decision.reason)
                    || decision.role_ids.iter().any(Ulid::is_nil)
                    || match decision.kind {
                        JoinDecisionKind::Approved => decision.role_ids.is_empty(),
                        JoinDecisionKind::Denied | JoinDecisionKind::Withdrawn => {
                            !decision.role_ids.is_empty()
                        }
                    }
                    || (decision.kind == JoinDecisionKind::Withdrawn
                        && decision.user_id != event.actor.user_id)
                {
                    return Err(AdminDocumentError::InvalidJoinRequest);
                }
                let value = serde_json::to_string(decision)
                    .map_err(|_| AdminDocumentError::InvalidJoinRequest)?;
                self.apply_group_field(
                    event,
                    &crate::join_request::decision_path(decision.request_id),
                    Some(value),
                );
                for role_id in &decision.role_ids {
                    self.apply_group_assignment(
                        event,
                        role_id,
                        &decision.user_id,
                        Some(decision.user_id.to_string()),
                    );
                }
            }
            AdminDocumentOperation::GroupPoliciesSet { policies } => {
                self.apply_group_field(event, GROUP_POLICIES_PATH, Some(policies_value(policies)));
            }
            AdminDocumentOperation::GroupLocationSet { location } => {
                if location.as_ref().is_some_and(|location| !location.valid()) {
                    return Err(AdminDocumentError::InvalidLocation);
                }
                let value = location
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|_| AdminDocumentError::InvalidLocation)?;
                self.apply_group_field(event, GROUP_LOCATION_PATH, value);
            }
            _ => return Err(AdminDocumentError::UnsupportedTarget),
        }
        Ok(AdminApplyStatus::Applied)
    }
}

impl AdminDocumentState {
    /// A requester of the actor's realm, or a foreign one when the group belongs to that realm.
    fn admits_requester(&self, event: &AdminDocumentEvent, user_id: &UserId) -> bool {
        user_id.realm_id == event.actor.realm_id
            || self.materialized_group_realm() == Some(event.actor.realm_id)
    }
}
