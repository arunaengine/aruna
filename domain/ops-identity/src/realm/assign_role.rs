//! Assigns a set of roles to one user in the realm authorization document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::overlay::settle_administrators;
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use byteview::ByteView;
use std::collections::HashSet;
use thiserror::Error;

use crate::admin_roles::{RoleScope, assign_roles};
use crate::auth::check_permissions::{CheckPermissionsConfig, CheckPermissionsOperation};
use crate::auth::checked_write::CheckedWrite;
use crate::realm::AfterWrite;
use crate::realm::write_stage::{WriteStage, WriteStep};
use crate::sync::outbox::record::{new_identified_record, outbox_write_entry};

/// The written document, and whether admin events reached the outbox.
type AssignedRoles = (RealmAuthorizationDocument, bool);

#[derive(Clone, Debug, PartialEq)]
pub struct AssignRolesInput {
    pub actor: Actor,
    pub realm_id: RealmId,
    pub user_id: UserId,
    pub role_ids: HashSet<RoleId>,
}

#[derive(Debug, Error, PartialEq)]
pub enum AssignRolesError {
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
    #[error("Role not found")]
    RoleNotFound,
    #[error("Invalid user id")]
    InvalidUserId,
    #[error("Authorization document not found")]
    DocNotFound,
    #[error(transparent)]
    CheckPermissionsError(#[from] AuthorizationError),
    #[error("Adding user to realm  did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for AssignRolesError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "AssignRoles".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// Checks the caller, assigns the roles in one write transaction, then wakes the outbox drain or,
/// when nothing reached the outbox, announces the document and waits for the announcement.
#[derive(Debug, PartialEq)]
pub struct AssignRolesOperation {
    input: AssignRolesInput,
    step: Step,
    document: Option<RealmAuthorizationDocument>,
}

/// What the assignment waits for after the caller check.
#[derive(Debug, PartialEq)]
enum Step {
    Check,
    Write,
    Announce,
}

impl Operation for AssignRolesOperation {
    type Output = RealmAuthorizationDocument;
    type Error = AssignRolesError;

    fn first(&mut self) -> Result<Next<RealmAuthorizationDocument>, AssignRolesError> {
        if self.input.user_id.is_nil() {
            return Err(AssignRolesError::InvalidUserId);
        }
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            self.check(),
        ))))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<RealmAuthorizationDocument>, AssignRolesError> {
        match self.step {
            Step::Check => {
                if !result.child::<bool, AuthorizationError>()?? {
                    return Err(AssignRolesError::Unauthorized);
                }
                Ok(Next::Call(self.change()))
            }
            Step::Write => {
                let written = result.child::<Option<AssignedRoles>, AssignRolesError>()??;
                self.written(written.ok_or(AssignRolesError::Unauthorized)?)
            }
            Step::Announce => self.announced(result),
        }
    }
}

impl AssignRolesOperation {
    pub fn new(input: AssignRolesInput) -> Self {
        AssignRolesOperation {
            input,
            step: Step::Check,
            document: None,
        }
    }

    fn change(&mut self) -> IoCall {
        self.step = Step::Write;
        let write = RoleWrite::new(self.input.clone());
        IoCall::child(CheckedWrite::new(Some(self.check()), write))
    }

    fn check(&self) -> CheckPermissionsConfig {
        CheckPermissionsConfig {
            auth_context: AuthContext::from(&self.input.actor),
            path: format!(
                "/{}/admin/roles/{}",
                self.input.realm_id, self.input.user_id
            ),
            required_permission: Permission::WRITE,
        }
    }

    fn written(
        &mut self,
        (document, outbox): AssignedRoles,
    ) -> Result<Next<RealmAuthorizationDocument>, AssignRolesError> {
        match super::after_write(&self.input.actor, document.realm_id, outbox) {
            Some(AfterWrite::Drain(drain)) => Ok(Next::Then {
                output: document,
                calls: vec![drain],
            }),
            Some(AfterWrite::Announce(announce)) => {
                self.document = Some(document);
                self.step = Step::Announce;
                Ok(Next::Call(announce))
            }
            None => Err(AssignRolesError::NotFinished),
        }
    }

    fn announced(
        &mut self,
        result: IoResult,
    ) -> Result<Next<RealmAuthorizationDocument>, AssignRolesError> {
        let outcome =
            super::announced(result).map_err(|got| AssignRolesError::UnexpectedEvent {
                state: "Announce".to_string(),
                expected: "Event::SubOperation(SubOperationEvent::DocumentSyncResult)",
                got,
            })?;
        outcome.map_err(AssignRolesError::TopicAnnouncement)?;
        self.document
            .take()
            .map(Next::Done)
            .ok_or(AssignRolesError::NotFinished)
    }
}

/// Reads the realm authorization and its admin state, writes the assignment, and marks key epochs
/// due when it narrowed access, in one write transaction.
#[derive(Debug, PartialEq)]
struct RoleWrite {
    input: AssignRolesInput,
    write: WriteStage,
    written: Option<AssignedRoles>,
}

impl Operation for RoleWrite {
    type Output = AssignedRoles;
    type Error = AssignRolesError;

    fn seed(&mut self, entropy: u128) {
        self.write.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.write.stamp(now_ms);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<AssignedRoles>, AssignRolesError> {
        Ok(Next::Call(crate::realm::authorization_reads(
            self.input.realm_id,
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<AssignedRoles>, AssignRolesError> {
        match self.write.step(result)? {
            WriteStep::Read([auth_doc, reducer]) => self.emit_auth_write(auth_doc, reducer),
            WriteStep::Call(call) => Ok(Next::Call(call)),
            WriteStep::Done => self.finish(),
        }
    }
}

impl RoleWrite {
    fn new(input: AssignRolesInput) -> Self {
        Self {
            input,
            write: WriteStage::with_clocks(),
            written: None,
        }
    }

    fn emit_auth_write(
        &mut self,
        auth_doc: Option<ByteView>,
        reducer_state_value: Option<ByteView>,
    ) -> Result<Next<AssignedRoles>, AssignRolesError> {
        let mut auth_doc = RealmAuthorizationDocument::from_bytes(
            &auth_doc.ok_or_else(|| AssignRolesError::DocNotFound)?,
        )?;
        let role_ids = sorted_role_ids(&self.input.role_ids);
        for role_id in &role_ids {
            if !auth_doc.roles.contains_key(role_id) {
                return Err(AssignRolesError::RoleNotFound);
            }
        }

        let target = AdminDocumentTarget::Realm {
            realm_id: self.input.realm_id,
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
            RoleScope::Realm,
            &self.input.actor,
            self.input.user_id,
            &role_ids,
            &mut self.write.ids,
            self.write.now_ms,
        )?;

        let roles_before = auth_doc.roles.clone();
        let materialized_assignments = reducer_state.materialized_realm_assignments();
        for role_id in role_ids {
            let role = auth_doc
                .roles
                .get_mut(&role_id)
                .ok_or_else(|| AssignRolesError::RoleNotFound)?;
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
        let narrowed = aruna_core::admin_documents::roles_narrowed(&roles_before, &auth_doc.roles);

        let key = (*auth_doc.realm_id.as_bytes()).into();
        let value = auth_doc.to_bytes(&self.input.actor)?.into();
        let stale_conflict_deletes =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));
        let mut writes = vec![
            (AUTH_KEYSPACE, key, value),
            reducer_state_entry(&reducer_state)?,
        ];
        let document_target = DocumentTarget::RealmAuthorization {
            realm_id: self.input.realm_id,
        };
        for event in &admin_events {
            let record = new_identified_record(
                event.event_id,
                self.input.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::known_admin(event.clone(), &self.write.known_clocks),
                // No realm config in reach here; the stage-2 topic flip resolves
                // the real ref for this target.
                aruna_core::structs::placement::record::PlacementRef::NIL,
                false,
            );
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(conflict_write_entries(&reducer_state)?);

        self.written = Some((auth_doc, !admin_events.is_empty()));
        self.write.written(stale_conflict_deletes, narrowed);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn finish(&mut self) -> Result<Next<AssignedRoles>, AssignRolesError> {
        self.written
            .take()
            .map(Next::Done)
            .ok_or(AssignRolesError::NotFinished)
    }
}

fn sorted_role_ids(role_ids: &HashSet<RoleId>) -> Vec<RoleId> {
    let mut role_ids: Vec<_> = role_ids.iter().copied().collect();
    role_ids.sort();
    role_ids
}

#[cfg(test)]
#[path = "assign_role_tests.rs"]
pub mod test;
