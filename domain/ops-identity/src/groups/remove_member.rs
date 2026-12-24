//! Removes a user from some or all roles of a group's authorization document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::effects::Effect;
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::execution::notification::ResourceEvent;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, RoleId};
use aruna_core::user::id::UserId;
use byteview::ByteView;
use std::collections::HashSet;
use thiserror::Error;

use crate::admin_roles::RoleScope;
use crate::auth::check_permissions::CheckPermissionsOperation;
use crate::auth::checked_write::CheckedWrite;
use crate::groups::fenced_stage::{FencedStage, FencedStep};
use crate::sync::notification_outbox::emit_notifications_effect;
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::notification_routing::{RoutingContext, route_resource_event};
use aruna_core::placement::target_placement_ref;

#[derive(Clone, Debug, PartialEq)]
pub struct RemoveFromInput {
    pub actor: Actor,
    pub group_id: GroupId,
    pub user_id: UserId,
    /// None removes the user from every role of the group.
    pub role_ids: Option<HashSet<RoleId>>,
}

#[derive(Debug, Error, PartialEq)]
pub enum RemoveFromError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("topic announcement failed: {0}")]
    TopicAnnouncement(String),
    #[error("the group's bucket cut over to a new holder set; retry the change")]
    PlacementFenced,
    #[error("Unauthorized")]
    Unauthorized,
    #[error("Role not found")]
    RoleNotFound,
    #[error("Invalid user id")]
    InvalidUserId,
    #[error("Authorization document not found")]
    DocNotFound,
    #[error("cannot remove the last admin of a group")]
    LastAdmin,
    #[error(transparent)]
    CheckPermissionsError(#[from] AuthorizationError),
    #[error("Removing user from group did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for RemoveFromError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "RemoveFrom".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// Checks the caller unless the user leaves on their own, then removes the assignments in a write
/// transaction that reruns after a lost conflict, since background writes touch the same rows.
#[derive(Debug, PartialEq)]
pub struct RemoveFromOperation {
    input: RemoveFromInput,
    authorized: bool,
}

impl Operation for RemoveFromOperation {
    type Output = GroupAuthorizationDocument;
    type Error = RemoveFromError;

    fn first(&mut self) -> Result<Next<GroupAuthorizationDocument>, RemoveFromError> {
        if self.input.user_id.is_nil() {
            return Err(RemoveFromError::InvalidUserId);
        }
        // Self-leave needs no admin permission; the last-admin guard still applies.
        if self.input.actor.user_id == self.input.user_id {
            return Ok(self.change());
        }
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            super::member_check(&self.input.actor, self.input.group_id, self.input.user_id),
        ))))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<GroupAuthorizationDocument>, RemoveFromError> {
        if self.authorized {
            return result
                .child::<Option<GroupAuthorizationDocument>, RemoveFromError>()??
                .map(Next::Done)
                .ok_or(RemoveFromError::Unauthorized);
        }
        if !result.child::<bool, AuthorizationError>()?? {
            return Err(RemoveFromError::Unauthorized);
        }
        Ok(self.change())
    }
}

impl RemoveFromOperation {
    pub fn new(input: RemoveFromInput) -> Self {
        RemoveFromOperation {
            input,
            authorized: false,
        }
    }

    fn change(&mut self) -> Next<GroupAuthorizationDocument> {
        self.authorized = true;
        let input = self.input.clone();
        let seed = self.input.user_id.to_bytes();
        let leaves = self.input.actor.user_id == self.input.user_id;
        let check = (!leaves).then(|| {
            super::member_check(&self.input.actor, self.input.group_id, self.input.user_id)
        });
        let build = move || CheckedWrite::new(check.clone(), MemberRemoval::new(input.clone()));
        Next::Call(IoCall::retry_with(build, &seed))
    }
}

/// Reads the group's documents, removes the assignments, takes the bucket fence and marks the
/// group's key epochs due, in one write transaction.
#[derive(Debug, PartialEq)]
struct MemberRemoval {
    input: RemoveFromInput,
    write: FencedStage,
    written: Option<GroupAuthorizationDocument>,
    outbox: bool,
    was_member: bool,
    ids: IdMint,
    now_ms: u64,
}

impl Operation for MemberRemoval {
    type Output = GroupAuthorizationDocument;
    type Error = RemoveFromError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        self.write.marks.stamp(now_ms);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn conflict_retries() -> u32 {
        u32::from(super::CONFLICT_RETRIES)
    }

    fn first(&mut self) -> Result<Next<GroupAuthorizationDocument>, RemoveFromError> {
        let reads = crate::groups::member_reads(self.input.group_id, self.input.actor.realm_id);
        Ok(Next::Call(reads))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<GroupAuthorizationDocument>, RemoveFromError> {
        match self.write.step(result)? {
            FencedStep::Read([auth_doc, reducer, realm_config]) => {
                self.emit_auth_write(auth_doc, reducer, realm_config)
            }
            FencedStep::Call(call) => Ok(Next::Call(call)),
            FencedStep::Fenced => Err(RemoveFromError::PlacementFenced),
            FencedStep::Done => self.finish(),
        }
    }
}

impl MemberRemoval {
    fn new(input: RemoveFromInput) -> Self {
        Self {
            write: FencedStage::new(input.group_id),
            input,
            written: None,
            outbox: false,
            was_member: false,
            ids: IdMint::default(),
            now_ms: 0,
        }
    }

    fn emit_auth_write(
        &mut self,
        auth_doc: Option<ByteView>,
        reducer_state_value: Option<ByteView>,
        realm_config_value: Option<ByteView>,
    ) -> Result<Next<GroupAuthorizationDocument>, RemoveFromError> {
        let mut auth_doc =
            super::parse_auth_record(auth_doc)?.ok_or(RemoveFromError::DocNotFound)?;

        let (was_member, guarded_admin_roles, role_ids) =
            remove_assignments(&mut auth_doc, &self.input)?;

        let target = AdminDocumentTarget::Group {
            group_id: self.input.group_id,
        };
        let previous_reducer_state = reducer_state_value
            .as_ref()
            .map(|value| {
                aruna_core::reducer::decode_reducer_state(value.as_ref())
                    .map_err(ConversionError::from)
            })
            .transpose()?;
        if previous_reducer_state
            .as_ref()
            .is_some_and(|state| state.target != target)
        {
            return Err(AdminDocumentError::TargetMismatch.into());
        }

        let mut reducer_state = previous_reducer_state
            .clone()
            .unwrap_or_else(|| AdminDocumentState::new(target));
        let admin_events = apply_reducer_updates(
            &mut reducer_state,
            &self.input.actor,
            self.input.user_id,
            &role_ids,
            &mut self.ids,
            self.now_ms,
        )?;

        let materialized_assignments = reducer_state.materialized_group_assignments();
        for role_id in &role_ids {
            let role = auth_doc
                .roles
                .get_mut(role_id)
                .ok_or_else(|| RemoveFromError::RoleNotFound)?;
            if materialized_assignments
                .get(role_id)
                .is_some_and(|users| users.contains(&self.input.user_id))
            {
                role.assigned_users.insert(self.input.user_id);
            } else {
                role.assigned_users.remove(&self.input.user_id);
            }
        }

        // A group must always retain at least one admin, otherwise nobody
        // could manage it anymore. This also applies to self-leave.
        // The reducer keeps the last one, so its user is still assigned after the removal.
        if guarded_admin_roles.iter().any(|role_id| {
            let role = auth_doc.roles.get(role_id);
            role_ids.contains(role_id)
                && role.is_some_and(|role| {
                    let users = &role.assigned_users;
                    users.is_empty() || users.contains(&self.input.user_id)
                })
        }) {
            return Err(RemoveFromError::LastAdmin);
        }

        let conflict_delete_keys =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));
        let mut writes = vec![
            (
                AUTH_KEYSPACE,
                auth_doc.group_id.to_bytes().into(),
                auth_doc.to_bytes(&self.input.actor)?.into(),
            ),
            reducer_state_entry(&reducer_state)?,
        ];
        let document_target = DocumentTarget::GroupAuthorization {
            group_id: self.input.group_id,
        };
        let realm_config = realm_config_value
            .as_deref()
            .map(RealmConfigDocument::from_bytes)
            .transpose()?;
        let placement = realm_config
            .as_ref()
            .map(|config| target_placement_ref(config, &document_target, Default::default()))
            .unwrap_or(PlacementRef::NIL);
        let realm_id = self.input.actor.realm_id;
        if let Some(config) = realm_config.as_ref() {
            self.write.fence.add(realm_id, config, [placement]);
        }
        let generation = self.write.fence.generation(&realm_id, &placement);
        for event in &admin_events {
            let record = new_identified_record(
                event.event_id,
                self.input.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::known_admin(event.clone(), &self.write.known_clocks),
                placement,
                false,
            )
            .fenced_at(generation);
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(conflict_write_entries(&reducer_state)?);

        self.written = Some(auth_doc);
        self.outbox = !admin_events.is_empty();
        self.was_member = was_member;
        self.write.written(conflict_delete_keys);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// The notice to the removed user when the change ended their membership.
    fn removed_notice(&mut self, auth_doc: &GroupAuthorizationDocument) -> Option<IoCall> {
        let still_member = auth_doc
            .roles
            .values()
            .any(|role| role.assigned_users.contains(&self.input.user_id));
        if self.was_member && !still_member {
            let records = route_resource_event(
                &ResourceEvent::GroupMemberRemoved {
                    group_id: self.input.group_id,
                    affected_user: self.input.user_id,
                    actor_user_id: self.input.actor.user_id,
                },
                RoutingContext {
                    group_auth: Some(auth_doc),
                    realm_auth: None,
                    realm_id: self.input.actor.realm_id,
                },
                self.write.marks.now(),
                &mut self.ids,
            );
            if let (false, Effect::SubOperation(child)) =
                (records.is_empty(), emit_notifications_effect(records))
            {
                return Some(IoCall::Child(child));
            }
        }
        None
    }

    /// After the commit, wakes the outbox drain when admin events were queued and notifies a
    /// removed member; failures there are only logged, as the change itself is durable.
    fn finish(&mut self) -> Result<Next<GroupAuthorizationDocument>, RemoveFromError> {
        let output = self.written.take().ok_or(RemoveFromError::NotFinished)?;
        let mut calls = Vec::new();
        if self.outbox {
            calls.push(IoCall::Effect(Box::new(schedule_drain_effect())));
        }
        calls.extend(self.removed_notice(&output));
        if calls.is_empty() {
            return Ok(Next::Done(output));
        }
        Ok(Next::Then { output, calls })
    }
}

fn remove_assignments(
    auth_doc: &mut GroupAuthorizationDocument,
    input: &RemoveFromInput,
) -> Result<(bool, Vec<RoleId>, Vec<RoleId>), RemoveFromError> {
    let was_member = auth_doc
        .roles
        .values()
        .any(|role| role.assigned_users.contains(&input.user_id));
    let guarded_admin_roles = auth_doc
        .roles
        .iter()
        .filter_map(|(role_id, role)| {
            (role.name == "admin" && role.assigned_users.contains(&input.user_id))
                .then_some(*role_id)
        })
        .collect();
    let role_ids = match &input.role_ids {
        Some(role_ids) => {
            let mut sorted_role_ids: Vec<_> = role_ids.iter().copied().collect();
            sorted_role_ids.sort();
            for role_id in &sorted_role_ids {
                let role = auth_doc
                    .roles
                    .get_mut(role_id)
                    .ok_or(RemoveFromError::RoleNotFound)?;
                role.assigned_users.remove(&input.user_id);
            }
            sorted_role_ids
        }
        None => {
            let mut sorted_role_ids = Vec::new();
            for (role_id, role) in &mut auth_doc.roles {
                if role.assigned_users.remove(&input.user_id) {
                    sorted_role_ids.push(*role_id);
                }
            }
            sorted_role_ids.sort();
            sorted_role_ids
        }
    };
    Ok((was_member, guarded_admin_roles, role_ids))
}

fn apply_reducer_updates(
    state: &mut AdminDocumentState,
    actor: &Actor,
    user_id: UserId,
    role_ids: &[RoleId],
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<Vec<AdminDocumentEvent>, AdminDocumentError> {
    let mut admin_events = Vec::new();
    for role_id in role_ids {
        if RoleScope::Group.needs_seed(state, *role_id) {
            let event = state.apply_operation(
                actor,
                AdminDocumentOperation::GroupRoleAdded { role_id: *role_id },
                ids.mint_event(now_ms),
            )?;
            admin_events.push(event);
        }
        let event = state.apply_operation(
            actor,
            AdminDocumentOperation::GroupAssignmentRemoved {
                role_id: *role_id,
                user_id,
            },
            ids.mint_event(now_ms),
        )?;
        admin_events.push(event);
    }

    Ok(admin_events)
}

#[cfg(test)]
#[path = "member_removal_tests.rs"]
pub mod test;
