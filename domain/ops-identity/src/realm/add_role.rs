//! Adds a role definition to the realm authorization document and replicates the change.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::AUTH_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission, Role};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use byteview::ByteView;
use thiserror::Error;

use crate::admin_roles::{RoleScope, create_role};
use crate::auth::check_permissions::{CheckPermissionsConfig, CheckPermissionsOperation};
use crate::auth::checked_write::CheckedWrite;
use crate::realm::AfterWrite;
use crate::realm::write_stage::{WriteStage, WriteStep};
use crate::sync::outbox::record::{new_identified_record, outbox_write_entry};

const REALM_ROLE_NAMES: &[&str] = &["realm_admin"];

/// The written document, and whether admin events reached the outbox.
type WrittenRole = (RealmAuthorizationDocument, bool);

#[derive(Clone, Debug, PartialEq)]
pub struct RealmRoleConfig {
    pub actor: Actor,
    pub realm_id: RealmId,
    pub role: Role,
}

impl RealmRoleConfig {
    fn validate(&self) -> Result<(), RealmRoleError> {
        if reserved_role_name(&self.role.name) {
            return Err(RealmRoleError::ReservedRoleName);
        }

        if self
            .role
            .assigned_users
            .iter()
            .any(|user| user.is_nil() && !user.is_nil_in(self.realm_id))
        {
            return Err(RealmRoleError::InvalidAssignedUser);
        }

        if self.role.is_public(self.realm_id)
            && self
                .role
                .permissions
                .values()
                .any(|permission| permission != &Permission::READ)
        {
            return Err(RealmRoleError::InvalidPublicRole);
        }

        Ok(())
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum RealmRoleError {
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
    #[error("No realm authorization document found")]
    RealmDocMissing,
    #[error("Invalid public role")]
    InvalidPublicRole,
    #[error("Invalid assigned user")]
    InvalidAssignedUser,
    #[error("Reserved role name")]
    ReservedRoleName,
    #[error(transparent)]
    CheckPermissionsError(#[from] AuthorizationError),
    #[error("Adding role to realm did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for RealmRoleError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "RealmRole".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// Checks the caller, writes the role in one write transaction, then wakes the outbox drain or,
/// when nothing reached the outbox, announces the document and waits for the announcement.
#[derive(Debug, PartialEq)]
pub struct RealmRoleOperation {
    input: RealmRoleConfig,
    step: Step,
    document: Option<RealmAuthorizationDocument>,
}

/// What the role creation waits for after the caller check.
#[derive(Debug, PartialEq)]
enum Step {
    Check,
    Write,
    Announce,
}

impl Operation for RealmRoleOperation {
    type Output = RealmAuthorizationDocument;
    type Error = RealmRoleError;

    fn first(&mut self) -> Result<Next<RealmAuthorizationDocument>, RealmRoleError> {
        self.input.validate()?;
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            self.check(),
        ))))
    }

    fn next(
        &mut self,
        result: IoResult,
    ) -> Result<Next<RealmAuthorizationDocument>, RealmRoleError> {
        match self.step {
            Step::Check => {
                if !result.child::<bool, AuthorizationError>()?? {
                    return Err(RealmRoleError::Unauthorized);
                }
                Ok(Next::Call(self.change()))
            }
            Step::Write => {
                let written = result.child::<Option<WrittenRole>, RealmRoleError>()??;
                self.written(written.ok_or(RealmRoleError::Unauthorized)?)
            }
            Step::Announce => self.announced(result),
        }
    }
}

impl RealmRoleOperation {
    pub fn new(input: RealmRoleConfig) -> Self {
        RealmRoleOperation {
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
                self.input.realm_id, self.input.role.role_id
            ),
            required_permission: Permission::WRITE,
        }
    }

    fn written(
        &mut self,
        (document, outbox): WrittenRole,
    ) -> Result<Next<RealmAuthorizationDocument>, RealmRoleError> {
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
            None => Err(RealmRoleError::NotFinished),
        }
    }

    fn announced(
        &mut self,
        result: IoResult,
    ) -> Result<Next<RealmAuthorizationDocument>, RealmRoleError> {
        let outcome = super::announced(result).map_err(|got| RealmRoleError::UnexpectedEvent {
            state: "Announce".to_string(),
            expected: "Event::SubOperation(SubOperationEvent::DocumentSyncResult)",
            got,
        })?;
        outcome.map_err(RealmRoleError::TopicAnnouncement)?;
        self.document
            .take()
            .map(Next::Done)
            .ok_or(RealmRoleError::NotFinished)
    }
}

/// Reads the realm authorization and its admin state, writes the role, and marks key epochs due
/// when it narrowed access, in one write transaction.
#[derive(Debug, PartialEq)]
struct RoleWrite {
    input: RealmRoleConfig,
    write: WriteStage,
    written: Option<WrittenRole>,
}

impl Operation for RoleWrite {
    type Output = WrittenRole;
    type Error = RealmRoleError;

    fn seed(&mut self, entropy: u128) {
        self.write.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.write.stamp(now_ms);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<WrittenRole>, RealmRoleError> {
        Ok(Next::Call(crate::realm::authorization_reads(
            self.input.realm_id,
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<WrittenRole>, RealmRoleError> {
        match self.write.step(result)? {
            WriteStep::Read([auth_doc, reducer]) => self.emit_auth_write(auth_doc, reducer),
            WriteStep::Call(call) => Ok(Next::Call(call)),
            WriteStep::Done => self.finish(),
        }
    }
}

impl RoleWrite {
    fn new(input: RealmRoleConfig) -> Self {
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
    ) -> Result<Next<WrittenRole>, RealmRoleError> {
        let mut auth_doc = RealmAuthorizationDocument::from_bytes(
            &auth_doc.ok_or_else(|| RealmRoleError::RealmDocMissing)?,
        )?;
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
        let admin_events = create_role(
            &mut reducer_state,
            RoleScope::Realm,
            &self.input.actor,
            &self.input.role,
            &mut self.write.ids,
            self.write.now_ms,
        )?;
        let roles_before = auth_doc.roles.clone();
        materialize_realm_role(&mut auth_doc, &self.input.role, &reducer_state);
        let narrowed = aruna_core::admin_documents::roles_narrowed(&roles_before, &auth_doc.roles);

        let conflict_delete_keys =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));

        let mut writes = vec![
            (
                AUTH_KEYSPACE,
                (*auth_doc.realm_id.as_bytes()).into(),
                auth_doc.to_bytes(&self.input.actor)?.into(),
            ),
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
        self.write.written(conflict_delete_keys, narrowed);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn finish(&mut self) -> Result<Next<WrittenRole>, RealmRoleError> {
        self.written
            .take()
            .map(Next::Done)
            .ok_or(RealmRoleError::NotFinished)
    }
}

fn reserved_role_name(name: &str) -> bool {
    REALM_ROLE_NAMES.contains(&name.trim())
}

fn materialize_realm_role(
    auth_doc: &mut RealmAuthorizationDocument,
    role: &Role,
    reducer_state: &AdminDocumentState,
) {
    if !reducer_state
        .materialized_realm_roles()
        .contains(&role.role_id)
    {
        auth_doc.roles.remove(&role.role_id);
        return;
    }

    auth_doc.roles.insert(role.role_id, role.clone());

    let materialized_assignments = reducer_state.materialized_realm_assignments();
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

#[cfg(test)]
#[path = "add_role_tests.rs"]
pub mod test;
