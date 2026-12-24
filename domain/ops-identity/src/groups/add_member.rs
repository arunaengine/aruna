//! Adds a user with its roles to a group's authorization document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::effects::Effect;
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::overlay::settle_administrators;
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::execution::notification::ResourceEvent;
use aruna_core::structs::identity::auth::{Actor, Permission};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, Key, KeySpace, RoleId};
use aruna_core::user::id::UserId;
use byteview::ByteView;
use std::collections::HashSet;
use thiserror::Error;

use crate::admin_roles::{RoleScope, assign_roles};
use crate::auth::check_permissions::CheckPermissionsOperation;
use crate::auth::checked_write::CheckedWrite;
use crate::auth::epoch_due::DueMarks;
use crate::sync::notification_outbox::emit_notifications_effect;
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::notification_routing::{RoutingContext, route_resource_event};
use aruna_core::placement::fence::WriteFence;
use aruna_core::placement::target_placement_ref;

#[derive(Clone, Debug, PartialEq)]
pub struct AddUserInput {
    pub actor: Actor,
    pub group_id: GroupId,
    pub user_id: UserId,
    pub role_ids: HashSet<RoleId>,
}

#[derive(Debug, Error, PartialEq)]
pub enum AddUserError {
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
    #[error(transparent)]
    CheckPermissionsError(#[from] AuthorizationError),
    #[error("Adding user to group did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for AddUserError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "AddUser".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// The written document, whether admin events reached the outbox, and whether the user is a new
/// member.
type AddedMember = (GroupAuthorizationDocument, bool, bool);

/// Checks the caller, adds the member in a write transaction that reruns after a lost conflict,
/// then wakes the outbox drain or announces the document, and notifies a new member.
#[derive(Debug, PartialEq)]
pub struct AddUserOperation {
    input: AddUserInput,
    step: Step,
    added: Option<(GroupAuthorizationDocument, bool)>,
    now_ms: u64,
    ids: IdMint,
}

/// What the member addition waits for after the caller check.
#[derive(Debug, PartialEq)]
enum Step {
    Check,
    Write,
    Announce,
}

impl Operation for AddUserOperation {
    type Output = GroupAuthorizationDocument;
    type Error = AddUserError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Result<Next<GroupAuthorizationDocument>, AddUserError> {
        if self.input.user_id.is_nil() {
            return Err(AddUserError::InvalidUserId);
        }
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            super::member_check(&self.input.actor, self.input.group_id, self.input.user_id),
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<GroupAuthorizationDocument>, AddUserError> {
        match self.step {
            Step::Check => {
                if !result.child::<bool, AuthorizationError>()?? {
                    return Err(AddUserError::Unauthorized);
                }
                Ok(self.change())
            }
            Step::Write => self.written(result),
            Step::Announce => self.announced(result),
        }
    }
}

impl AddUserOperation {
    pub fn new(input: AddUserInput) -> Self {
        AddUserOperation {
            input,
            step: Step::Check,
            added: None,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn change(&mut self) -> Next<GroupAuthorizationDocument> {
        self.step = Step::Write;
        let input = self.input.clone();
        let seed = self.input.user_id.to_bytes();
        let check = Some(super::member_check(
            &self.input.actor,
            self.input.group_id,
            self.input.user_id,
        ));
        let build = move || CheckedWrite::new(check.clone(), MemberAddition::new(input.clone()));
        Next::Call(IoCall::retry_with(build, &seed))
    }

    fn written(
        &mut self,
        result: IoResult,
    ) -> Result<Next<GroupAuthorizationDocument>, AddUserError> {
        let (auth_doc, outbox, newly_added) = result
            .child::<Option<AddedMember>, AddUserError>()??
            .ok_or(AddUserError::Unauthorized)?;
        if outbox {
            // A failed drain timer leaves the durable outbox retryable.
            let drain = IoCall::Effect(Box::new(schedule_drain_effect()));
            return Ok(self.finish(auth_doc, newly_added, Some(drain)));
        }
        let document = DocumentTarget::GroupAuthorization {
            group_id: auth_doc.group_id,
        };
        let announce = crate::realm::announce_call(&self.input.actor, document);
        let announce = announce.ok_or(AddUserError::NotFinished)?;
        self.added = Some((auth_doc, newly_added));
        self.step = Step::Announce;
        Ok(Next::Call(announce))
    }

    fn announced(
        &mut self,
        result: IoResult,
    ) -> Result<Next<GroupAuthorizationDocument>, AddUserError> {
        let outcome =
            crate::realm::announced(result).map_err(|got| AddUserError::UnexpectedEvent {
                state: "Announce".to_string(),
                expected: "Event::SubOperation(SubOperationEvent::DocumentSyncResult)",
                got,
            })?;
        outcome.map_err(AddUserError::TopicAnnouncement)?;
        let (auth_doc, newly_added) = self.added.take().ok_or(AddUserError::NotFinished)?;
        Ok(self.finish(auth_doc, newly_added, None))
    }

    /// The document, with the drain wake and a new member's notice made after it; their failures
    /// are only logged, as the change is already durable.
    fn finish(
        &mut self,
        auth_doc: GroupAuthorizationDocument,
        newly_added: bool,
        drain: Option<IoCall>,
    ) -> Next<GroupAuthorizationDocument> {
        let mut calls: Vec<IoCall> = drain.into_iter().collect();
        calls.extend(self.added_notice(&auth_doc, newly_added));
        if calls.is_empty() {
            return Next::Done(auth_doc);
        }
        Next::Then {
            output: auth_doc,
            calls,
        }
    }

    /// The notice to a member the change newly added.
    fn added_notice(
        &mut self,
        auth_doc: &GroupAuthorizationDocument,
        newly_added: bool,
    ) -> Option<IoCall> {
        if newly_added {
            let records = route_resource_event(
                &ResourceEvent::GroupMemberAdded {
                    group_id: self.input.group_id,
                    affected_user: self.input.user_id,
                    actor_user_id: self.input.actor.user_id,
                },
                RoutingContext {
                    group_auth: Some(auth_doc),
                    realm_auth: None,
                    realm_id: self.input.actor.realm_id,
                },
                self.now_ms,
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
}

/// Reads the group's documents, writes the assignments, takes the bucket fence, and marks the
/// group's key epochs due when a DENY role is assigned, in one write transaction.
#[derive(Debug, PartialEq)]
struct MemberAddition {
    input: AddUserInput,
    stage: Stage,
    /// Bucket the authorization rows publish onto, read inside the write transaction.
    fence: WriteFence,
    deny: bool,
    written: Option<AddedMember>,
    deletes: Vec<(KeySpace, Key)>,
    marks: DueMarks,
    ids: IdMint,
    now_ms: u64,
}

/// What the member addition transaction waits for.
#[derive(Debug, PartialEq)]
enum Stage {
    Read,
    Write,
    Delete,
    Fence,
    Marks,
}

impl Operation for MemberAddition {
    type Output = AddedMember;
    type Error = AddUserError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        self.marks.stamp(now_ms);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn conflict_retries() -> u32 {
        u32::from(super::CONFLICT_RETRIES)
    }

    fn first(&mut self) -> Result<Next<AddedMember>, AddUserError> {
        let reads = crate::groups::member_reads(self.input.group_id, self.input.actor.realm_id);
        Ok(Next::Call(reads))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AddedMember>, AddUserError> {
        match self.stage {
            Stage::Read => {
                let [auth_doc, reducer, realm_config] = aruna_core::rows::values::<3>(result)?;
                self.emit_auth_write(auth_doc, reducer, realm_config)
            }
            Stage::Write if !self.deletes.is_empty() => {
                result.done()?;
                self.stage = Stage::Delete;
                Ok(Next::Call(IoCall::Delete(std::mem::take(
                    &mut self.deletes,
                ))))
            }
            Stage::Write | Stage::Delete => {
                result.done()?;
                self.after_writes()
            }
            Stage::Fence => {
                let IoResult::Values(values) = result else {
                    return Err(AddUserError::NotFinished);
                };
                let keys = self.fence.reads().into_iter().map(|(_, key)| key);
                let rows: Vec<_> = keys.zip(values).collect();
                if !self.fence.admits(&rows) {
                    return Err(AddUserError::PlacementFenced);
                }
                self.after_fence()
            }
            Stage::Marks => match self.marks.next(result, true) {
                Ok(Some(call)) => Ok(Next::Call(call)),
                Ok(None) => self.finish(),
                Err(error) => Err(StorageError::WriteError(error.to_string()).into()),
            },
        }
    }
}

impl MemberAddition {
    fn new(input: AddUserInput) -> Self {
        let marks = DueMarks::new(Some(input.group_id), 0);
        Self {
            input,
            stage: Stage::Read,
            fence: Default::default(),
            deny: false,
            written: None,
            deletes: Vec::new(),
            marks,
            ids: IdMint::default(),
            now_ms: 0,
        }
    }

    fn emit_auth_write(
        &mut self,
        auth_doc: Option<ByteView>,
        reducer_state_value: Option<ByteView>,
        realm_config_value: Option<ByteView>,
    ) -> Result<Next<AddedMember>, AddUserError> {
        let mut auth_doc = super::parse_auth_record(auth_doc)?.ok_or(AddUserError::DocNotFound)?;
        let role_ids = sorted_role_ids(&self.input.role_ids);
        for role_id in &role_ids {
            if !auth_doc.roles.contains_key(role_id) {
                return Err(AddUserError::RoleNotFound);
            }
        }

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
        let admin_events = assign_roles(
            &mut reducer_state,
            RoleScope::Group,
            &self.input.actor,
            self.input.user_id,
            &role_ids,
            &mut self.ids,
            self.now_ms,
        )?;

        let was_member = auth_doc
            .roles
            .values()
            .any(|role| role.assigned_users.contains(&self.input.user_id));

        let materialized_assignments = reducer_state.materialized_group_assignments();
        for role_id in role_ids {
            let role = auth_doc
                .roles
                .get_mut(&role_id)
                .ok_or_else(|| AddUserError::RoleNotFound)?;
            if materialized_assignments
                .get(&role_id)
                .is_some_and(|users| users.contains(&self.input.user_id))
            {
                role.assigned_users.insert(self.input.user_id);
            } else {
                role.assigned_users.remove(&self.input.user_id);
            }
        }
        settle_administrators(&mut auth_doc.roles, &reducer_state);
        let newly_added = !was_member
            && auth_doc
                .roles
                .values()
                .any(|role| role.assigned_users.contains(&self.input.user_id));

        let key = auth_doc.group_id.to_bytes().into();
        let value = auth_doc.to_bytes(&self.input.actor)?.into();
        let stale_conflict_deletes =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));
        let mut writes = vec![
            (AUTH_KEYSPACE, key, value),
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
            self.fence.add(realm_id, config, [placement]);
        }
        let generation = self.fence.generation(&realm_id, &placement);
        for event in &admin_events {
            let record = new_identified_record(
                event.event_id,
                self.input.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::admin(event.clone()),
                placement,
                false,
            )
            .fenced_at(generation);
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(conflict_write_entries(&reducer_state)?);

        // An assigned DENY rule can narrow the member's existing READ scopes.
        self.deny = self.input.role_ids.iter().any(|id| {
            auth_doc
                .roles
                .get(id)
                .is_some_and(|r| r.permissions.values().any(|p| *p == Permission::DENY))
        });
        self.written = Some((auth_doc, !admin_events.is_empty(), newly_added));
        self.deletes = stale_conflict_deletes;
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// Takes the bucket's fence inside the transaction before committing, so a departing
    /// holder's close rejects or conflicts this write.
    fn after_writes(&mut self) -> Result<Next<AddedMember>, AddUserError> {
        if self.fence.is_empty() {
            return self.after_fence();
        }
        self.stage = Stage::Fence;
        Ok(Next::Call(IoCall::Read(self.fence.reads())))
    }

    fn after_fence(&mut self) -> Result<Next<AddedMember>, AddUserError> {
        if self.deny {
            self.stage = Stage::Marks;
            return Ok(Next::Call(self.marks.first()));
        }
        self.finish()
    }

    fn finish(&mut self) -> Result<Next<AddedMember>, AddUserError> {
        self.written
            .take()
            .map(Next::Done)
            .ok_or(AddUserError::NotFinished)
    }
}

fn sorted_role_ids(role_ids: &HashSet<RoleId>) -> Vec<RoleId> {
    let mut role_ids: Vec<_> = role_ids.iter().copied().collect();
    role_ids.sort();
    role_ids
}

#[cfg(test)]
#[path = "member_addition_tests.rs"]
pub mod test;
