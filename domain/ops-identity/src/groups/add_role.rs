//! Adds a role to a group and stores it in the group and its authorization document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::effects::Effect;
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::rows::read_row;
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Role};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, Key, KeySpace};
use aruna_core::user::id::UserId;
use byteview::ByteView;
use std::collections::HashSet;
use thiserror::Error;

use crate::admin_roles::{RoleScope, create_role};
use crate::auth::check_permissions::{CheckPermissionsConfig, CheckPermissionsOperation};
use crate::auth::checked_write::CheckedWrite;
use crate::auth::epoch_due::DueMarks;
use crate::sync::notification_outbox::emit_notifications_effect;
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::notification_routing::{RoutingContext, route_resource_event};
use aruna_core::placement::fence::WriteFence;
use aruna_core::placement::target_placement_ref;
use aruna_core::structs::execution::notification::ResourceEvent;
use aruna_core::structs::identity::auth::Permission;

/// The built-in role of members, which joins without a chosen role fall back to.
const MEMBER_ROLE: &str = "user";
const GROUP_ROLE_NAMES: &[&str] = &["admin", MEMBER_ROLE];

#[derive(Clone, Debug, PartialEq)]
pub struct AddRoleConfig {
    pub auth_context: AuthContext,
    pub actor: Actor,
    pub realm_id: RealmId,
    pub group_id: GroupId,
    pub role: Role,
}

impl AddRoleConfig {
    fn validate(&self) -> Result<(), AddRoleError> {
        // The member role may return to a group that lost it, which its document decides.
        if reserved_role_name(&self.role.name) && self.role.name != MEMBER_ROLE {
            return Err(AddRoleError::ReservedRoleName);
        }

        if self
            .role
            .assigned_users
            .iter()
            .any(|user| user.is_nil() && !user.is_nil_in(self.realm_id))
        {
            return Err(AddRoleError::InvalidAssignedUser);
        }

        if self.role.is_public(self.realm_id)
            && self
                .role
                .permissions
                .values()
                .any(|permission| permission != &Permission::READ)
        {
            return Err(AddRoleError::InvalidPublicRole);
        }

        let subtree_root =
            aruna_core::permission_path::role_subtree_root(self.realm_id, self.group_id);
        if self
            .role
            .permissions
            .keys()
            .any(|pattern| !aruna_core::permission_path::role_path_confined(pattern, &subtree_root))
        {
            return Err(AddRoleError::UnconfinedRolePath);
        }

        Ok(())
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum AddRoleError {
    #[error("the plugin install changed meanwhile; this change is stale")]
    Superseded,
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("topic announcement failed: {0}")]
    TopicAnnouncement(String),
    #[error("Unauthorized")]
    Unauthorized,
    #[error("No group found")]
    GroupNotFound,
    #[error("the group's bucket cut over to a new holder set; retry the change")]
    PlacementFenced,
    #[error("Invalid public role")]
    InvalidPublicRole,
    #[error("Invalid assigned user")]
    InvalidAssignedUser,
    #[error("Role path escapes the group subtree")]
    UnconfinedRolePath,
    #[error("Reserved role name")]
    ReservedRoleName,
    #[error(transparent)]
    CheckPermissionsError(#[from] AuthorizationError),
    #[error("Adding role to group did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for AddRoleError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "AddRole".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// The group and its authorization document after the change, whether admin events reached the
/// outbox, and the users the role newly made members.
type AddedRole = (Group, GroupAuthorizationDocument, bool, Vec<UserId>);

/// Checks the caller, adds the role in a write transaction that reruns after a lost conflict,
/// then wakes the outbox drain or announces both documents, and notifies new members.
#[derive(Debug, PartialEq)]
pub struct AddRoleOperation {
    input: AddRoleConfig,
    guard: Option<aruna_core::plugin_installs::InstallGuard>,
    step: Step,
    added: Option<AddedRole>,
    now_ms: u64,
    ids: IdMint,
}

/// What the role creation waits for after the caller check.
#[derive(Debug, PartialEq)]
enum Step {
    Check,
    Write,
    AnnounceGroup,
    AnnounceAuthorization,
}

impl Operation for AddRoleOperation {
    type Output = (Group, GroupAuthorizationDocument);
    type Error = AddRoleError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Result<Next<(Group, GroupAuthorizationDocument)>, AddRoleError> {
        self.input.validate()?;
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            self.check(),
        ))))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<(Group, GroupAuthorizationDocument)>, AddRoleError> {
        match self.step {
            Step::Check => {
                if !result.child::<bool, AuthorizationError>()?? {
                    return Err(AddRoleError::Unauthorized);
                }
                Ok(self.change())
            }
            Step::Write => self.written(result),
            Step::AnnounceGroup => {
                self.announced(result)?;
                let group_id = self.input.group_id;
                let document = DocumentTarget::GroupAuthorization { group_id };
                self.announce(document, Step::AnnounceAuthorization)
            }
            Step::AnnounceAuthorization => {
                self.announced(result)?;
                let added = self.added.take().ok_or(AddRoleError::NotFinished)?;
                Ok(self.finish(added, None))
            }
        }
    }
}

impl AddRoleOperation {
    /// Applies the role only while the install record is still at the guard's revision.
    pub fn guarded(mut self, guard: aruna_core::plugin_installs::InstallGuard) -> Self {
        self.guard = Some(guard);
        self
    }

    pub fn new(input: AddRoleConfig) -> Self {
        AddRoleOperation {
            input,
            guard: None,
            step: Step::Check,
            added: None,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn change(&mut self) -> Next<(Group, GroupAuthorizationDocument)> {
        self.step = Step::Write;
        let input = self.input.clone();
        let guard = self.guard;
        let seed = self.input.role.role_id.to_bytes();
        let check = Some(self.check());
        let build =
            move || CheckedWrite::new(check.clone(), RoleAddition::new(input.clone(), guard));
        Next::Call(IoCall::retry_with(build, &seed))
    }

    fn check(&self) -> CheckPermissionsConfig {
        CheckPermissionsConfig {
            auth_context: self.input.auth_context.clone(),
            path: format!("/{}/g/{}/admin", self.input.realm_id, self.input.group_id),
            required_permission: Permission::WRITE,
        }
    }

    fn announce(
        &mut self,
        document: DocumentTarget,
        step: Step,
    ) -> Result<Next<(Group, GroupAuthorizationDocument)>, AddRoleError> {
        let announce = crate::realm::announce_call(&self.input.actor, document);
        self.step = step;
        Ok(Next::Call(announce.ok_or(AddRoleError::NotFinished)?))
    }

    fn written(
        &mut self,
        result: IoResult,
    ) -> Result<Next<(Group, GroupAuthorizationDocument)>, AddRoleError> {
        let added = result
            .child::<Option<AddedRole>, AddRoleError>()??
            .ok_or(AddRoleError::Unauthorized)?;
        if added.2 {
            // A failed drain timer leaves the durable outbox retryable.
            let drain = IoCall::Effect(Box::new(schedule_drain_effect()));
            return Ok(self.finish(added, Some(drain)));
        }
        let document = DocumentTarget::Group {
            group_id: added.0.group_id,
        };
        self.added = Some(added);
        self.announce(document, Step::AnnounceGroup)
    }

    fn announced(&mut self, result: IoResult) -> Result<(), AddRoleError> {
        let outcome =
            crate::realm::announced(result).map_err(|got| AddRoleError::UnexpectedEvent {
                state: format!("{:?}", self.step),
                expected: "Event::SubOperation(SubOperationEvent::DocumentSyncResult)",
                got,
            })?;
        outcome.map_err(AddRoleError::TopicAnnouncement)
    }

    /// The group and its document, with the drain wake and the new members' notices made after
    /// it; their failures are only logged, as the change is already durable.
    fn finish(
        &mut self,
        added: AddedRole,
        drain: Option<IoCall>,
    ) -> Next<(Group, GroupAuthorizationDocument)> {
        let (group, auth_doc, _, new_members) = added;
        let mut calls: Vec<IoCall> = drain.into_iter().collect();
        calls.extend(self.added_notice(&auth_doc, &new_members));
        let output = (group, auth_doc);
        if calls.is_empty() {
            return Next::Done(output);
        }
        Next::Then { output, calls }
    }

    /// The notices to the members the role newly added.
    fn added_notice(
        &mut self,
        auth_doc: &GroupAuthorizationDocument,
        new_members: &[UserId],
    ) -> Option<IoCall> {
        let records = (new_members.iter().copied())
            .flat_map(|affected_user| {
                route_resource_event(
                    &ResourceEvent::GroupMemberAdded {
                        group_id: self.input.group_id,
                        affected_user,
                        actor_user_id: self.input.actor.user_id,
                    },
                    RoutingContext {
                        group_auth: Some(auth_doc),
                        realm_auth: None,
                        realm_id: self.input.actor.realm_id,
                    },
                    self.now_ms,
                    &mut self.ids,
                )
            })
            .collect::<Vec<_>>();
        if records.is_empty() {
            return None;
        }
        match emit_notifications_effect(records) {
            Effect::SubOperation(child) => Some(IoCall::Child(child)),
            _ => None,
        }
    }
}

/// Reads the group and its documents, writes the role, takes the bucket fence, and marks the
/// group's key epochs due when the role narrows access, in one write transaction.
#[derive(Debug, PartialEq)]
struct RoleAddition {
    input: AddRoleConfig,
    guard: Option<aruna_core::plugin_installs::InstallGuard>,
    stage: Stage,
    group: Option<Group>,
    /// Bucket the authorization rows publish onto, read inside the write transaction.
    fence: WriteFence,
    narrowed: bool,
    written: Option<AddedRole>,
    deletes: Vec<(KeySpace, Key)>,
    marks: DueMarks,
    ids: IdMint,
    now_ms: u64,
}

/// What the role transaction waits for.
#[derive(Debug, PartialEq)]
enum Stage {
    Group,
    Documents,
    Write,
    Delete,
    Fence,
    Marks,
}

impl Operation for RoleAddition {
    type Output = AddedRole;
    type Error = AddRoleError;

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

    fn first(&mut self) -> Result<Next<AddedRole>, AddRoleError> {
        let key = self.input.group_id.to_bytes().to_vec();
        Ok(Next::Call(read_row(GROUP_KEYSPACE, key)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AddedRole>, AddRoleError> {
        match self.stage {
            Stage::Group => self.read_documents(result),
            Stage::Documents => {
                let [auth_doc, reducer, realm_config] = aruna_core::rows::values::<3>(result)?;
                let group = self.group.take().ok_or(AddRoleError::GroupNotFound)?;
                self.emit_document_write(group, auth_doc, reducer, realm_config)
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
                    return Err(AddRoleError::NotFinished);
                };
                let keys = self.fence.reads().into_iter().map(|(_, key)| key);
                let rows: Vec<_> = keys.zip(values).collect();
                if !self.fence.admits(&rows) {
                    return Err(AddRoleError::PlacementFenced);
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

impl RoleAddition {
    fn new(input: AddRoleConfig, guard: Option<aruna_core::plugin_installs::InstallGuard>) -> Self {
        let marks = DueMarks::new(Some(input.group_id), 0);
        Self {
            input,
            guard,
            stage: Stage::Group,
            group: None,
            fence: Default::default(),
            narrowed: false,
            written: None,
            deletes: Vec::new(),
            marks,
            ids: IdMint::default(),
            now_ms: 0,
        }
    }

    fn read_documents(&mut self, result: IoResult) -> Result<Next<AddedRole>, AddRoleError> {
        let [group] = aruna_core::rows::values::<1>(result)?;
        let group = Group::from_bytes(&group.ok_or(AddRoleError::GroupNotFound)?)?;
        self.group = Some(group);
        self.stage = Stage::Documents;
        Ok(Next::Call(super::member_reads(
            self.input.group_id,
            self.input.actor.realm_id,
        )))
    }

    fn emit_document_write(
        &mut self,
        mut group: Group,
        auth_doc: Option<ByteView>,
        reducer_state_value: Option<ByteView>,
        realm_config_value: Option<ByteView>,
    ) -> Result<Next<AddedRole>, AddRoleError> {
        let mut auth_doc =
            super::parse_auth_record(auth_doc)?.ok_or(AddRoleError::GroupNotFound)?;
        let mut names = auth_doc.roles.values().map(|role| role.name.as_str());
        if self.input.role.name == MEMBER_ROLE && names.any(|name| name == MEMBER_ROLE) {
            return Err(AddRoleError::ReservedRoleName);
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
        let admin_events = create_role(
            &mut reducer_state,
            RoleScope::Group,
            &self.input.actor,
            &self.input.role,
            &mut self.ids,
            self.now_ms,
        )?;
        let members_before = group_members(&auth_doc);
        let roles_before = auth_doc.roles.clone();
        materialize_group_role(&mut group, &mut auth_doc, &self.input.role, &reducer_state);
        self.narrowed = aruna_core::admin_documents::roles_narrowed(&roles_before, &auth_doc.roles);
        let new_members = newly_materialized_members(&members_before, &auth_doc, &self.input.role);

        let conflict_delete_keys =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));
        let mut writes = vec![
            (
                AUTH_KEYSPACE,
                auth_doc.group_id.to_bytes().into(),
                auth_doc.to_bytes(&self.input.actor)?.into(),
            ),
            (
                GROUP_KEYSPACE,
                group.group_id.to_bytes().into(),
                group.to_bytes(&self.input.actor)?.into(),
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
        if (self.guard).is_some_and(|guard| !guard.admits(realm_config.as_ref())) {
            return Err(AddRoleError::Superseded);
        }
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

        self.written = Some((group, auth_doc, !admin_events.is_empty(), new_members));
        self.deletes = conflict_delete_keys;
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// Takes the bucket's fence inside the transaction before committing, so a departing
    /// holder's close rejects or conflicts this write.
    fn after_writes(&mut self) -> Result<Next<AddedRole>, AddRoleError> {
        if self.fence.is_empty() {
            return self.after_fence();
        }
        self.stage = Stage::Fence;
        Ok(Next::Call(IoCall::Read(self.fence.reads())))
    }

    /// A DENY rule or a replaced role can narrow existing READ scopes.
    fn after_fence(&mut self) -> Result<Next<AddedRole>, AddRoleError> {
        let deny = (self.input.role.permissions.values()).any(|p| *p == Permission::DENY);
        if self.narrowed || deny {
            self.stage = Stage::Marks;
            return Ok(Next::Call(self.marks.first()));
        }
        self.finish()
    }

    fn finish(&mut self) -> Result<Next<AddedRole>, AddRoleError> {
        self.written
            .take()
            .map(Next::Done)
            .ok_or(AddRoleError::NotFinished)
    }
}

fn reserved_role_name(name: &str) -> bool {
    GROUP_ROLE_NAMES.contains(&name.trim())
}

fn materialize_group_role(
    group: &mut Group,
    auth_doc: &mut GroupAuthorizationDocument,
    role: &Role,
    reducer_state: &AdminDocumentState,
) {
    if !reducer_state
        .materialized_group_roles()
        .contains(&role.role_id)
    {
        group.roles.remove(&role.role_id);
        auth_doc.roles.remove(&role.role_id);
        return;
    }

    group.roles.insert(role.role_id);
    auth_doc.roles.insert(role.role_id, role.clone());

    let materialized_assignments = reducer_state.materialized_group_assignments();
    let Some(auth_role) = auth_doc.roles.get_mut(&role.role_id) else {
        return;
    };
    for user_id in crate::sorted_user_ids(&role.assigned_users) {
        if materialized_assignments
            .get(&role.role_id)
            .is_some_and(|users| users.contains(&user_id))
        {
            auth_role.assigned_users.insert(user_id);
        } else {
            auth_role.assigned_users.remove(&user_id);
        }
    }
}

fn group_members(auth_doc: &GroupAuthorizationDocument) -> HashSet<UserId> {
    auth_doc
        .roles
        .values()
        .flat_map(|role| role.assigned_users.iter().copied())
        .filter(|user| !user.is_nil())
        .collect()
}

fn newly_materialized_members(
    members_before: &HashSet<UserId>,
    auth_doc: &GroupAuthorizationDocument,
    role: &Role,
) -> Vec<UserId> {
    crate::sorted_user_ids(&role.assigned_users)
        .into_iter()
        .filter(|user| {
            !user.is_nil()
                && !members_before.contains(user)
                && auth_doc
                    .roles
                    .values()
                    .any(|role| role.assigned_users.contains(user))
        })
        .collect()
}

#[cfg(test)]
#[path = "role_addition_tests.rs"]
pub mod test;
