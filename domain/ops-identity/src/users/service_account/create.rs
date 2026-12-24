//! Creates a service account: a user without login subjects that one group owns.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget, KnownClocks};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, USER_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState, decode_reducer_state};
use aruna_core::rows::values;
use aruna_core::storage_entries::{reducer_state_entry, reducer_state_key, sync_revision_entry};
use aruna_core::structs::identity::admin_audit::{AdminAuditAction, AdminAuditRecord};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, Value};
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{INSTALL_ATTRIBUTE, SERVICE_GROUP_ATTRIBUTE};
use byteview::ByteView;
use std::collections::HashMap;
use thiserror::Error;

use super::check::{ServiceCheckConfig, ServiceCheckError, ServiceCheckOperation};
use crate::auth::check_permissions::CheckPermissionsConfig;
use crate::auth::checked_write::CheckedWrite;
use crate::auth::known_clocks::{clock_reads, group_read, known_clocks, with_group};
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use crate::users::oidc_user::initial_sync_change;
use aruna_core::placement::target_placement_ref;

const MAX_NAME_LEN: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub struct CreateServiceConfig {
    pub actor: Actor,
    pub auth_context: AuthContext,
    pub group_id: GroupId,
    pub name: String,
    pub user_id: UserId,
    /// The plugin install the account acts for; it is marked with it for good.
    pub install: Option<ulid::Ulid>,
}

#[derive(Debug, Error, PartialEq)]
pub enum CreateServiceError {
    #[error("the plugin install changed meanwhile; this change is stale")]
    Superseded,
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error(transparent)]
    AdminDocument(#[from] AdminDocumentError),
    #[error("caller may not administer this group's service accounts")]
    Unauthorized,
    #[error("service account name must be non-empty and at most {MAX_NAME_LEN} bytes")]
    InvalidName,
    #[error("the account's bucket cut over to a new holder set; retry the creation")]
    PlacementFenced,
    #[error("service account creation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for CreateServiceError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::Storage(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "CreateService".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

type ServiceTurn = Result<Next<User>, CreateServiceError>;

/// Checks that the caller administers the group's service accounts, then writes the account in
/// one write transaction that reruns after a lost conflict.
#[derive(Debug, PartialEq)]
pub struct CreateServiceOperation {
    config: CreateServiceConfig,
    guard: Option<aruna_core::plugin_installs::InstallGuard>,
    authorized: bool,
}

impl Operation for CreateServiceOperation {
    type Output = User;
    type Error = CreateServiceError;

    fn first(&mut self) -> ServiceTurn {
        let name = self.config.name.trim();
        if name.is_empty() || name.len() > MAX_NAME_LEN {
            return Err(CreateServiceError::InvalidName);
        }
        Ok(Next::Call(IoCall::child(ServiceCheckOperation::new(
            ServiceCheckConfig {
                auth_context: self.config.auth_context.clone(),
                group_id: self.config.group_id,
                target: None,
            },
        ))))
    }

    fn next(&mut self, result: IoResult) -> ServiceTurn {
        if self.authorized {
            let created = result.child::<Option<User>, CreateServiceError>()??;
            return created
                .map(Next::Done)
                .ok_or(CreateServiceError::Unauthorized);
        }
        let checked = result.child::<Option<User>, ServiceCheckError>()?;
        if !ServiceCheckError::allowed(checked)? {
            return Err(CreateServiceError::Unauthorized);
        }
        self.authorized = true;
        let (config, guard) = (self.config.clone(), self.guard);
        let seed = self.config.user_id.to_bytes();
        let check = Some(CheckPermissionsConfig {
            auth_context: self.config.auth_context.clone(),
            path: super::group_admin_path(self.config.actor.realm_id, self.config.group_id),
            required_permission: Permission::WRITE,
        });
        let build =
            move || CheckedWrite::new(check.clone(), ServiceWrite::new(config.clone(), guard));
        Ok(Next::Call(IoCall::retry_with(build, &seed)))
    }
}

impl CreateServiceOperation {
    pub fn new(config: CreateServiceConfig) -> Self {
        Self {
            config,
            guard: None,
            authorized: false,
        }
    }

    /// Creates the account only while the install record is still at the guard's revision.
    pub fn guarded(mut self, guard: aruna_core::plugin_installs::InstallGuard) -> Self {
        self.guard = Some(guard);
        self
    }
}

/// Reads the realm config, writes the account, its sync revision and admin events, and checks
/// the bucket fence, all in one write transaction.
#[derive(Debug, PartialEq)]
struct ServiceWrite {
    config: CreateServiceConfig,
    guard: Option<aruna_core::plugin_installs::InstallGuard>,
    fence: aruna_core::placement::fence::WriteFence,
    stage: Stage,
    user: Option<User>,
    now_ms: u64,
    ids: IdMint,
}

/// What the account write transaction waits for.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stage {
    Config,
    Write,
    Fence,
}

impl Operation for ServiceWrite {
    type Output = User;
    type Error = CreateServiceError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> ServiceTurn {
        let realm_id = self.config.actor.realm_id;
        let config = (REALM_CONFIG_KEYSPACE, ByteView::from(*realm_id.as_bytes()));
        let [nodes, rights] = clock_reads(realm_id);
        let group = group_read(self.config.group_id);
        let user_id = self.config.user_id;
        let user = (USER_KEYSPACE, ByteView::from(user_id.to_bytes()));
        let target = AdminDocumentTarget::User { user_id };
        let state = (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target));
        let reads = vec![config, nodes, rights, group, user, state];
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> ServiceTurn {
        match self.stage {
            Stage::Config => {
                let [value, nodes, rights, group, user, state] = values::<6>(result)?;
                let known = known_clocks(nodes, rights)?;
                let known = with_group(known, self.config.group_id, group)?;
                self.handle_config(value, &known, (user, state))
            }
            Stage::Write => {
                result.done()?;
                if self.fence.is_empty() {
                    return self.committed();
                }
                self.stage = Stage::Fence;
                Ok(Next::Call(IoCall::Read(self.fence.reads())))
            }
            Stage::Fence => {
                let IoResult::Values(values) = result else {
                    return Err(CreateServiceError::NotFinished);
                };
                let keys = self.fence.reads().into_iter().map(|(_, key)| key);
                let rows: Vec<_> = keys.zip(values).collect();
                if !self.fence.admits(&rows) {
                    return Err(CreateServiceError::PlacementFenced);
                }
                self.committed()
            }
        }
    }
}

impl ServiceWrite {
    fn new(
        config: CreateServiceConfig,
        guard: Option<aruna_core::plugin_installs::InstallGuard>,
    ) -> Self {
        Self {
            config,
            guard,
            fence: Default::default(),
            stage: Stage::Config,
            user: None,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn handle_config(
        &mut self,
        value: Option<Value>,
        known: &KnownClocks,
        (user, state): (Option<Value>, Option<Value>),
    ) -> ServiceTurn {
        let config = value
            .as_deref()
            .map(RealmConfigDocument::from_bytes)
            .transpose()?;
        if (self.guard).is_some_and(|guard| !guard.admits(config.as_ref())) {
            return Err(CreateServiceError::Superseded);
        }
        // Another node may have created the account meanwhile, and its state must stay. The caller
        // looks again if only a part of that creation is here or the account was switched off.
        if let Some(user) = user.map(|bytes| User::from_bytes(&bytes)).transpose()? {
            let ours = (Some(self.config.group_id), self.config.install);
            let is_ready = (user.service_group(), user.install()) == ours && !user.is_deactivated();
            return match is_ready {
                true => Ok(Next::Done(user)),
                false => Err(IoError::Conflict.into()),
            };
        }
        let state = state.map(|bytes| decode_reducer_state(&bytes)).transpose();
        self.write_user(
            config.as_ref(),
            known,
            state.map_err(ConversionError::from)?,
        )
    }

    /// Writes the record, its sync revision and the admin events other nodes replay.
    fn write_user(
        &mut self,
        config: Option<&RealmConfigDocument>,
        known: &KnownClocks,
        state: Option<AdminDocumentState>,
    ) -> ServiceTurn {
        let group = self.config.group_id.to_string();
        let mut user = User {
            user_id: self.config.user_id,
            name: self.config.name.trim().to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: HashMap::from([(SERVICE_GROUP_ATTRIBUTE.to_string(), group.clone())]),
        };
        let marker = (self.config.install).map(|install| (INSTALL_ATTRIBUTE, install.to_string()));
        user.attributes
            .extend(marker.clone().map(|(key, value)| (key.to_string(), value)));
        let actor = &self.config.actor;
        let document_target = DocumentTarget::User {
            user_id: user.user_id,
        };
        let placement = config
            .map(|config| target_placement_ref(config, &document_target, Default::default()))
            .unwrap_or(PlacementRef::NIL);
        if let Some(config) = config {
            self.fence.add(actor.realm_id, config, [placement]);
        }
        let generation = self.fence.generation(&actor.realm_id, &placement);
        let user_id = user.user_id;
        let mut reducer_state =
            state.unwrap_or_else(|| AdminDocumentState::new(AdminDocumentTarget::User { user_id }));
        let revision =
            initial_sync_change(actor, placement, self.now_ms, self.ids.mint(self.now_ms));
        let mut writes = vec![
            (
                USER_KEYSPACE,
                ByteView::from(user.user_id.to_bytes()),
                ByteView::from(user.to_bytes(actor)?),
            ),
            sync_revision_entry(&document_target, &revision)?,
        ];
        // Ownership first, so receivers admit the name change as the owning group's administrator.
        let marker = marker.map(|(key, value)| AdminDocumentOperation::UserAttributeSet {
            key: key.to_string(),
            value,
        });
        let operations = [
            Some(AdminDocumentOperation::UserAttributeSet {
                key: SERVICE_GROUP_ATTRIBUTE.to_string(),
                value: group.clone(),
            }),
            marker,
            Some(AdminDocumentOperation::UserNameSet {
                name: user.name.clone(),
            }),
        ];
        for operation in operations.into_iter().flatten() {
            let event = reducer_state.apply_operation(
                actor,
                operation,
                self.ids.mint_event(self.now_ms),
            )?;
            let record = new_identified_record(
                event.event_id,
                actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::known_admin(event, known),
                placement,
                true,
            )
            .fenced_at(generation);
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.push(reducer_state_entry(&reducer_state)?);
        let mut audit = AdminAuditRecord::new(
            self.ids.mint(self.now_ms),
            AdminAuditAction::ServiceAccountCreated,
            actor.user_id,
            user.user_id,
        );
        audit.group_id = Some(self.config.group_id);
        writes.extend(audit.entries()?);
        self.user = Some(user);
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// A failed drain timer leaves the durable outbox retryable.
    fn committed(&mut self) -> ServiceTurn {
        let output = self.user.take().ok_or(CreateServiceError::NotFinished)?;
        let calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        Ok(Next::Then { output, calls })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::realm::RealmId;
    use ulid::Ulid;

    #[test]
    fn retries_commit_conflict() {
        // A concurrent sync write that wins the commit reruns the whole write.
        let conflict = CreateServiceError::from(IoError::Conflict);
        assert!(ServiceWrite::is_conflict(&conflict));
        let realm_id = RealmId::from_bytes([2; 32]);
        let user_id = UserId::local(Ulid::from_bytes([4; 16]), realm_id);
        let actor = Actor {
            node_id: iroh::SecretKey::from_bytes(&[3; 32]).public(),
            user_id,
            realm_id,
        };
        let config = CreateServiceConfig {
            auth_context: AuthContext::new(user_id, realm_id),
            actor,
            group_id: Ulid::from_bytes([5; 16]),
            name: "Nightly import".to_string(),
            user_id,
            install: None,
        };
        assert_eq!(
            ServiceWrite::new(config.clone(), None).transaction(),
            TransactionMode::Write
        );
        let mut operation = CreateServiceOperation::new(config);
        assert!(matches!(
            operation.first(),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let checked = ChildOutcome::new(Ok::<_, ServiceCheckError>(None::<User>));
        let Ok(Next::Call(call)) = operation.next(IoResult::Child(checked)) else {
            panic!("an allowed caller starts the write");
        };
        assert!(format!("{call:?}").contains("RetrySubOperation"));
    }
}
