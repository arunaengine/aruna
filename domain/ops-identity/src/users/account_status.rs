//! Deactivates or reactivates an account and cuts off the credentials and devices it held.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::auth::{REVOCATION_GRACE_SECS, user_cutoff_expiry, user_cutoff_hash};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::events::{Event, SubOperationEvent};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::USER_KEYSPACE;
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::structs::identity::admin_audit::{AdminAuditAction, AdminAuditRecord};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmConfigDocument};
use aruna_core::structs::identity::user::User;
use aruna_core::types::{GroupId, Value};
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{DEACTIVATED_ATTRIBUTE, STOPPED_BY_INSTALL};
use byteview::ByteView;
use std::collections::HashMap;
use thiserror::Error;

use crate::auth::check_permissions::{CheckPermissionsConfig, CheckPermissionsOperation};
use crate::auth::revoke_token::{RevokeTokenAdmission, RevokeTokenConfig, RevokeTokenOperation};
use crate::device_node::evict_owner::{EvictOwnerError, EvictOwnerOperation};
use crate::users::update_user::{UpdateUserInput, UpdateUserOperation};

pub const REALM_ADMIN_ROLE: &str = "realm_admin";

#[derive(Clone, Debug, PartialEq)]
pub struct AccountStatusConfig {
    pub actor: Actor,
    pub auth_context: AuthContext,
    pub target: UserId,
    /// `false` deactivates the account, `true` reactivates it.
    pub active: bool,
    pub now: u64,
}

#[derive(Debug, Error, PartialEq)]
pub enum AccountStatusError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error("account not found")]
    NotFound,
    #[error("caller may not change this account")]
    Unauthorized,
    #[error("a realm administrator cannot be deactivated; remove the role first")]
    Administrator,
    #[error("account update failed: {0}")]
    Update(String),
    #[error("credential cutoff failed: {0}")]
    Cutoff(String),
    #[error("device eviction failed: {0}")]
    Eviction(#[from] EvictOwnerError),
    #[error("account status operation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for AccountStatusError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::Storage(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::Storage(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "AccountStatus".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

type Turn = Result<Next<()>, AccountStatusError>;

/// Account status is a reserved user attribute; deactivation first writes a realm-wide cutoff so
/// every credential issued before it is denied on every node, then evicts the account's devices.
#[derive(Debug, PartialEq)]
pub struct AccountStatusOperation {
    config: AccountStatusConfig,
    /// Whether the target holds the realm administrator role, known once the records are read.
    administrator: Option<bool>,
    /// The group owning a service account target, whose administrators may read its audit row.
    owner_group: Option<GroupId>,
    guard: Option<aruna_core::plugin_installs::InstallGuard>,
    /// Marks a deactivation as the plugin install's own, not an administrator's.
    by_install: bool,
    /// Whether a deactivated local target owns enrolled devices, which it loses.
    has_devices: bool,
    /// Whether the grant of the device eviction route was asked for.
    eviction_checked: bool,
    now_ms: u64,
    ids: IdMint,
    /// The id of this run's audit row, minted when the run starts.
    audit_id: ulid::Ulid,
}

impl Operation for AccountStatusOperation {
    type Output = ();
    type Error = AccountStatusError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> Turn {
        self.audit_id = self.ids.mint(self.now_ms);
        // Federated callers never change account status; local admins may cut them off.
        if self.config.auth_context.user_id.realm_id != self.config.actor.realm_id {
            return Err(AccountStatusError::Unauthorized);
        }
        let realm_id = self.config.actor.realm_id;
        let realm_auth = DocumentTarget::RealmAuthorization { realm_id };
        let realm_config = DocumentTarget::RealmConfig { realm_id };
        Ok(Next::Call(IoCall::Read(vec![
            Self::user_read(&self.config.target),
            Self::user_read(&self.config.auth_context.user_id),
            (realm_auth.storage_keyspace(), realm_auth.storage_key()),
            (realm_config.storage_keyspace(), realm_config.storage_key()),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match result {
            IoResult::Values(values) if self.administrator.is_none() => self.authorize(values),
            IoResult::Event(event) => self.answered(*event),
            child @ IoResult::Child(_) if self.has_devices => {
                child.child::<Vec<NodeId>, EvictOwnerError>()??;
                self.mark()
            }
            result => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl AccountStatusOperation {
    pub fn new(config: AccountStatusConfig) -> Self {
        Self {
            config,
            administrator: None,
            owner_group: None,
            guard: None,
            by_install: false,
            has_devices: false,
            eviction_checked: false,
            now_ms: 0,
            ids: IdMint::default(),
            audit_id: ulid::Ulid::nil(),
        }
    }

    fn deactivated_value(&self) -> String {
        match self.by_install {
            true => STOPPED_BY_INSTALL.to_string(),
            false => "true".to_string(),
        }
    }

    /// Records the deactivation as the account's own plugin install stopping it.
    pub fn by_install(mut self) -> Self {
        self.by_install = true;
        self
    }

    /// Marks the account only while the guard admits it, read in the same transaction.
    pub fn guarded(mut self, guard: aruna_core::plugin_installs::InstallGuard) -> Self {
        self.guard = Some(guard);
        self
    }

    fn user_read(user_id: &UserId) -> (&'static str, ByteView) {
        (USER_KEYSPACE, ByteView::from(user_id.to_bytes()))
    }

    fn authorize(&mut self, values: Vec<Option<Value>>) -> Turn {
        let [target, caller, realm_auth, realm_config] =
            <[_; 4]>::try_from(values).map_err(|_| AccountStatusError::NotFound)?;
        // A federated user has no record here; only its credentials can be cut off.
        let target = match target.as_deref().map(User::from_bytes) {
            Some(target) => Some(target?),
            None if self.foreign() => None,
            None => return Err(AccountStatusError::NotFound),
        };
        // Service accounts never manage other accounts, whatever roles they hold.
        let caller = caller.as_deref().map(User::from_bytes).transpose()?;
        if caller.is_some_and(|caller| caller.service_group().is_some()) {
            return Err(AccountStatusError::Unauthorized);
        }
        let realm_auth = (realm_auth.as_deref())
            .map(RealmAuthorizationDocument::from_bytes)
            .transpose()?;
        self.administrator = Some(holds_admin_role(realm_auth.as_ref(), &self.config.target));
        // Only a local account being deactivated loses its devices.
        self.has_devices = !self.config.active
            && !self.foreign()
            && owns_devices(realm_config.as_deref(), &self.config.target)?;
        let realm_id = self.config.actor.realm_id;
        self.owner_group = target.as_ref().and_then(User::service_group);
        let path = match self.owner_group {
            Some(group_id) => format!("/{realm_id}/g/{group_id}/admin"),
            None => format!("/{realm_id}/admin/config"),
        };
        let check = CheckPermissionsOperation::new(CheckPermissionsConfig {
            auth_context: self.config.auth_context.clone(),
            path,
            required_permission: Permission::WRITE,
        });
        let child = boxed_suboperation(check, |allowed| {
            Event::SubOperation(SubOperationEvent::AuthorizationResult { allowed })
        });
        Ok(Next::Call(IoCall::Child(child)))
    }

    fn authorized(&mut self, allowed: Result<bool, AuthorizationError>) -> Turn {
        if !allowed? {
            return Err(AccountStatusError::Unauthorized);
        }
        // No deactivation lowers the administrator count, so no count must agree across nodes.
        if self.administrator == Some(true) && !self.config.active {
            return Err(AccountStatusError::Administrator);
        }
        if self.has_devices {
            return self.check_eviction();
        }
        self.next_write()
    }

    /// Evicting the target's devices also needs the grant of the device eviction route, asked
    /// before anything is written.
    fn check_eviction(&mut self) -> Turn {
        self.eviction_checked = true;
        let check = CheckPermissionsOperation::new(CheckPermissionsConfig {
            auth_context: self.config.auth_context.clone(),
            path: format!("/{}/admin/onboarding", self.config.actor.realm_id),
            required_permission: Permission::WRITE,
        });
        let child = boxed_suboperation(check, |allowed| {
            Event::SubOperation(SubOperationEvent::AuthorizationResult { allowed })
        });
        Ok(Next::Call(IoCall::Child(child)))
    }

    fn eviction_allowed(&mut self, allowed: Result<bool, AuthorizationError>) -> Turn {
        if !allowed? {
            return Err(AccountStatusError::Unauthorized);
        }
        self.next_write()
    }

    /// Deactivation cuts credentials off before it marks the account, so a failure between the
    /// two leaves an active account without old credentials, and a retry completes it.
    fn next_write(&mut self) -> Turn {
        if self.config.active {
            return self.mark();
        }
        // The grace also cuts off tokens another node mints before the status reaches it.
        let cutoff = self.config.now.saturating_add(REVOCATION_GRACE_SECS);
        let revoke = RevokeTokenOperation::new(RevokeTokenConfig {
            actor: self.config.actor.clone(),
            token_hash: user_cutoff_hash(&self.config.target),
            expires_at: user_cutoff_expiry(cutoff),
            token_owner: self.config.target,
            admission: RevokeTokenAdmission::Privileged,
            now: self.config.now,
        });
        let child = boxed_suboperation(revoke, |result| {
            Event::SubOperation(SubOperationEvent::TokenRevoked {
                result: result.map(|_| ()).map_err(|error| error.to_string()),
            })
        });
        Ok(Next::Call(IoCall::Child(child)))
    }

    /// Removes the deactivated target's devices between its cutoff and its status, so a failure
    /// leaves an active account without old credentials, and a retry completes it.
    fn evict(&mut self) -> Turn {
        if !self.has_devices {
            return self.mark();
        }
        let evict = EvictOwnerOperation::new(self.config.actor.clone(), self.config.target);
        Ok(Next::Call(IoCall::child(evict)))
    }

    /// Updates the local account, or writes only the audit row for a federated one.
    fn mark(&mut self) -> Turn {
        if self.foreign() {
            return self.finish();
        }
        let (set_attributes, remove_attributes) = if self.config.active {
            (HashMap::new(), vec![DEACTIVATED_ATTRIBUTE.to_string()])
        } else {
            (
                HashMap::from([(DEACTIVATED_ATTRIBUTE.to_string(), self.deactivated_value())]),
                Vec::new(),
            )
        };
        let update = UpdateUserOperation::new(UpdateUserInput {
            actor: self.config.actor.clone(),
            auth_context: self.config.auth_context.clone(),
            self_realm_id: self.config.actor.realm_id,
            user_id: self.config.target.to_string(),
            name: None,
            set_attributes,
            remove_attributes,
            system: true,
            alias: None,
            subject: None,
        })
        .audited(self.audit_record())
        .guarded(self.guard);
        let child = boxed_suboperation(update, |result| {
            Event::SubOperation(SubOperationEvent::UserUpdated {
                result: result.map(|_| ()).map_err(|error| error.to_string()),
            })
        });
        Ok(Next::Call(IoCall::Child(child)))
    }

    fn foreign(&self) -> bool {
        self.config.target.realm_id != self.config.actor.realm_id
    }

    fn audit_record(&self) -> AdminAuditRecord {
        let action = match self.config.active {
            true => AdminAuditAction::AccountReactivated,
            false => AdminAuditAction::AccountDeactivated,
        };
        let (actor, target) = (self.config.actor.user_id, self.config.target);
        let mut record = AdminAuditRecord::new(self.audit_id, action, actor, target);
        record.group_id = self.owner_group;
        record
    }

    /// A federated target has no local user row to commit the audit row with.
    fn finish(&mut self) -> Turn {
        let writes = self.audit_record().entries()?;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn answered(&mut self, event: Event) -> Turn {
        match event {
            Event::SubOperation(SubOperationEvent::AuthorizationResult { allowed }) => {
                match self.eviction_checked {
                    true => self.eviction_allowed(allowed),
                    false => self.authorized(allowed),
                }
            }
            Event::SubOperation(SubOperationEvent::TokenRevoked { result }) => {
                result.map_err(AccountStatusError::Cutoff)?;
                self.evict()
            }
            Event::SubOperation(SubOperationEvent::UserUpdated { result }) => {
                result.map_err(AccountStatusError::Update)?;
                Ok(Next::Done(()))
            }
            other => Err(AccountStatusError::UnexpectedEvent {
                state: "AccountStatus".to_string(),
                expected: "authorization, token revocation or user update result",
                got: other.label(),
            }),
        }
    }
}

/// Whether the stored realm config lists an enrolled device of `owner`.
fn owns_devices(config: Option<&[u8]>, owner: &UserId) -> Result<bool, ConversionError> {
    let Some(bytes) = config else {
        return Ok(false);
    };
    let config = RealmConfigDocument::from_bytes(bytes)?;
    Ok((config.nodes.iter()).any(|node| node.kind.owner() == Some(*owner)))
}

fn holds_admin_role(realm_auth: Option<&RealmAuthorizationDocument>, target: &UserId) -> bool {
    realm_auth.is_some_and(|realm_auth| {
        realm_auth
            .roles
            .values()
            .any(|role| role.name == REALM_ADMIN_ROLE && role.assigned_users.contains(target))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::identity::auth::Role;
    use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
    use aruna_core::user::validation::SERVICE_GROUP_ATTRIBUTE;
    use std::collections::HashSet;
    use ulid::Ulid;

    struct Fixture {
        actor: Actor,
        target: UserId,
        other: UserId,
    }

    fn fixture() -> Fixture {
        let realm_id = RealmId::from_bytes([5u8; 32]);
        let caller = UserId::local(Ulid::from_bytes([1u8; 16]), realm_id);
        Fixture {
            actor: Actor {
                node_id: iroh::SecretKey::from_bytes(&[5u8; 32]).public(),
                user_id: caller,
                realm_id,
            },
            target: UserId::local(Ulid::from_bytes([2u8; 16]), realm_id),
            other: UserId::local(Ulid::from_bytes([3u8; 16]), realm_id),
        }
    }

    fn operation(fixture: &Fixture, active: bool) -> AccountStatusOperation {
        AccountStatusOperation::new(AccountStatusConfig {
            actor: fixture.actor.clone(),
            auth_context: AuthContext {
                user_id: fixture.actor.user_id,
                realm_id: fixture.actor.realm_id,
                path_restrictions: None,
                session: None,
            },
            target: fixture.target,
            active,
            now: 1_000,
        })
    }

    fn user_bytes(fixture: &Fixture, user_id: UserId, attributes: &[(&str, &str)]) -> ByteView {
        let user = User {
            user_id,
            name: "user".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: attributes
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        };
        ByteView::from(user.to_bytes(&fixture.actor).unwrap())
    }

    fn realm_auth(fixture: &Fixture, admins: &[UserId]) -> ByteView {
        let role_id = Ulid::from_bytes([9u8; 16]);
        let document = RealmAuthorizationDocument {
            realm_id: fixture.actor.realm_id,
            roles: HashMap::from([(
                role_id,
                Role {
                    role_id,
                    name: REALM_ADMIN_ROLE.to_string(),
                    permissions: HashMap::new(),
                    assigned_users: admins.iter().copied().collect::<HashSet<_>>(),
                },
            )]),
            operation_restrictions: HashMap::new(),
        };
        ByteView::from(document.to_bytes(&fixture.actor).unwrap())
    }

    fn records(target: ByteView, caller: Option<ByteView>, realm_auth: ByteView) -> IoResult {
        IoResult::Values(vec![Some(target), caller, Some(realm_auth), None])
    }

    fn device() -> NodeId {
        iroh::SecretKey::from_bytes(&[8u8; 32]).public()
    }

    /// The records of a target that holds no administrator role, in a realm whose config lists
    /// one enrolled device of `owner`.
    fn device_records(fixture: &Fixture, owner: UserId) -> IoResult {
        let mut config = RealmConfigDocument::new(fixture.actor.realm_id, Vec::new(), 3);
        config.ensure_node(fixture.actor.node_id, RealmNodeKind::Management);
        config.ensure_node(device(), RealmNodeKind::User { owner });
        let config = ByteView::from(config.to_bytes(&fixture.actor).unwrap());
        IoResult::Values(vec![
            Some(user_bytes(fixture, fixture.target, &[])),
            None,
            Some(realm_auth(fixture, &[fixture.other])),
            Some(config),
        ])
    }

    fn evicted(result: Result<Vec<NodeId>, EvictOwnerError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    /// The debug form of the child a turn calls, which names its operation and input.
    fn child_debug(turn: Turn) -> String {
        match turn {
            Ok(Next::Call(IoCall::Child(child))) => format!("{child:?}"),
            other => panic!("expected a child, got {other:?}"),
        }
    }

    fn answer(event: SubOperationEvent) -> IoResult {
        IoResult::Event(Box::new(Event::SubOperation(event)))
    }

    fn allowed() -> IoResult {
        answer(SubOperationEvent::AuthorizationResult { allowed: Ok(true) })
    }

    fn revoked() -> IoResult {
        answer(SubOperationEvent::TokenRevoked { result: Ok(()) })
    }

    fn updated() -> IoResult {
        answer(SubOperationEvent::UserUpdated { result: Ok(()) })
    }

    fn is_child(turn: Turn) -> bool {
        matches!(turn, Ok(Next::Call(IoCall::Child(_))))
    }

    /// Checks the audit write, finishes it and returns the row the operation recorded.
    fn audited(operation: &mut AccountStatusOperation, turn: Turn) -> AdminAuditRecord {
        let Ok(Next::Call(IoCall::Write(writes))) = turn else {
            panic!("expected the audit write, got {turn:?}");
        };
        let record = AdminAuditRecord::from_bytes(&writes[0].2).unwrap();
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(())));
        record
    }

    /// Checks that the user update ends the operation and returns the row it committed.
    fn committed(operation: &mut AccountStatusOperation, turn: Turn) -> AdminAuditRecord {
        assert_eq!(turn, Ok(Next::Done(())), "no write follows the update");
        operation.audit_record()
    }

    #[test]
    fn service_caller_refused() {
        let fixture = fixture();
        let mut operation = operation(&fixture, false);
        operation.first().unwrap();
        let caller = user_bytes(
            &fixture,
            fixture.actor.user_id,
            &[(SERVICE_GROUP_ATTRIBUTE, &Ulid::generate().to_string())],
        );
        let refused = operation.next(records(
            user_bytes(&fixture, fixture.target, &[]),
            Some(caller),
            realm_auth(&fixture, &[fixture.actor.user_id]),
        ));
        assert_eq!(refused, Err(AccountStatusError::Unauthorized));
    }

    #[test]
    fn administrator_kept_active() {
        // A realm administrator is refused before anything is written, cutoff included.
        let fixture = fixture();
        let mut operation = operation(&fixture, false);
        operation.first().unwrap();
        operation
            .next(records(
                user_bytes(&fixture, fixture.target, &[]),
                None,
                realm_auth(&fixture, &[fixture.target, fixture.other]),
            ))
            .unwrap();
        let refused = operation.next(allowed());
        assert_eq!(refused, Err(AccountStatusError::Administrator));
    }

    #[test]
    fn deactivation_writes_cutoff() {
        let fixture = fixture();
        let mut operation = operation(&fixture, false);
        operation.first().unwrap();
        operation
            .next(records(
                user_bytes(&fixture, fixture.target, &[]),
                None,
                realm_auth(&fixture, &[fixture.other]),
            ))
            .unwrap();
        assert!(is_child(operation.next(allowed())));
        // The cutoff comes first, so a failed status write never leaves old credentials usable.
        assert!(is_child(operation.next(revoked())));
        let turn = operation.next(updated());
        let record = committed(&mut operation, turn);
        assert_eq!(record.action, AdminAuditAction::AccountDeactivated);
        assert_eq!(
            (record.actor, record.target),
            (fixture.actor.user_id, fixture.target)
        );
        assert_eq!(record.group_id, None);
    }

    #[test]
    fn reactivation_skips_cutoff() {
        // Reactivation removes only the status; the old cutoff keeps older credentials dead.
        let fixture = fixture();
        let mut operation = operation(&fixture, true);
        operation.first().unwrap();
        operation
            .next(records(
                user_bytes(&fixture, fixture.target, &[(DEACTIVATED_ATTRIBUTE, "true")]),
                None,
                realm_auth(&fixture, &[fixture.target]),
            ))
            .unwrap();
        assert!(is_child(operation.next(allowed())));
        let turn = operation.next(updated());
        let record = committed(&mut operation, turn);
        assert_eq!(record.action, AdminAuditAction::AccountReactivated);
    }

    #[test]
    fn service_target_audited() {
        // The owning group's administrators may read the row of a service account change.
        let fixture = fixture();
        let group = Ulid::from_bytes([9u8; 16]);
        let mut operation = operation(&fixture, false);
        operation.first().unwrap();
        operation
            .next(records(
                user_bytes(
                    &fixture,
                    fixture.target,
                    &[(SERVICE_GROUP_ATTRIBUTE, &group.to_string())],
                ),
                None,
                realm_auth(&fixture, &[fixture.other]),
            ))
            .unwrap();
        operation.next(allowed()).unwrap();
        operation.next(revoked()).unwrap();
        let turn = operation.next(updated());
        let record = committed(&mut operation, turn);
        assert_eq!(record.group_id, Some(group));
    }

    #[test]
    fn denied_caller_refused() {
        let fixture = fixture();
        let mut operation = operation(&fixture, false);
        operation.first().unwrap();
        operation
            .next(records(
                user_bytes(&fixture, fixture.target, &[]),
                None,
                realm_auth(&fixture, &[fixture.other]),
            ))
            .unwrap();
        let denied = answer(SubOperationEvent::AuthorizationResult { allowed: Ok(false) });
        assert_eq!(
            operation.next(denied),
            Err(AccountStatusError::Unauthorized)
        );
    }

    #[test]
    fn cuts_federated_user() {
        // A federated user has no record here; deactivation writes only the cutoff.
        let mut fixture = fixture();
        fixture.target = UserId::new(Ulid::from_bytes([2u8; 16]), RealmId::from_bytes([6u8; 32]));
        let mut operation = operation(&fixture, false);
        operation.first().unwrap();
        let rows = IoResult::Values(vec![None, None, Some(realm_auth(&fixture, &[])), None]);
        operation.next(rows).unwrap();
        assert!(is_child(operation.next(allowed())));
        let turn = operation.next(revoked());
        audited(&mut operation, turn);
    }

    #[test]
    fn federated_caller_refused() {
        // Group admin roles of a federated user never reach service-account status changes.
        let mut fixture = fixture();
        fixture.actor.user_id =
            UserId::new(Ulid::from_bytes([1u8; 16]), RealmId::from_bytes([6u8; 32]));
        let mut operation = operation(&fixture, false);
        assert_eq!(operation.first(), Err(AccountStatusError::Unauthorized));
    }

    #[test]
    fn deactivation_evicts_devices() {
        // The device grant is asked before the cutoff, and the eviction runs between the cutoff
        // and the status.
        let fixture = fixture();
        let realm_id = fixture.actor.realm_id;
        let mut deactivation = operation(&fixture, false);
        deactivation.first().unwrap();
        let check = child_debug(deactivation.next(device_records(&fixture, fixture.target)));
        assert!(
            check.contains(&format!("/{realm_id}/admin/config")),
            "{check}"
        );
        let check = child_debug(deactivation.next(allowed()));
        assert!(
            check.contains(&format!("/{realm_id}/admin/onboarding")),
            "{check}"
        );
        let cutoff = child_debug(deactivation.next(allowed()));
        assert!(cutoff.contains("RevokeTokenOperation"), "{cutoff}");
        let evict = EvictOwnerOperation::new(fixture.actor.clone(), fixture.target);
        assert_eq!(
            deactivation.next(revoked()),
            Ok(Next::Call(IoCall::child(evict)))
        );
        let update = child_debug(deactivation.next(evicted(Ok(vec![device()]))));
        assert!(update.contains("UpdateUserOperation"), "{update}");
        let turn = deactivation.next(updated());
        let record = committed(&mut deactivation, turn);
        assert_eq!(record.action, AdminAuditAction::AccountDeactivated);
    }

    #[test]
    fn eviction_needs_grant() {
        // Without the device grant nothing is written: the refusal comes before the cutoff.
        let fixture = fixture();
        let mut deactivation = operation(&fixture, false);
        deactivation.first().unwrap();
        deactivation
            .next(device_records(&fixture, fixture.target))
            .unwrap();
        deactivation.next(allowed()).unwrap();
        let denied = answer(SubOperationEvent::AuthorizationResult { allowed: Ok(false) });
        assert_eq!(
            deactivation.next(denied),
            Err(AccountStatusError::Unauthorized)
        );
    }

    #[test]
    fn eviction_failure_stops() {
        // A failed eviction leaves the status unwritten; the cutoff holds and a retry completes.
        let fixture = fixture();
        let mut deactivation = operation(&fixture, false);
        deactivation.first().unwrap();
        deactivation
            .next(device_records(&fixture, fixture.target))
            .unwrap();
        deactivation.next(allowed()).unwrap();
        deactivation.next(allowed()).unwrap();
        deactivation.next(revoked()).unwrap();
        assert_eq!(
            deactivation.next(evicted(Err(EvictOwnerError::NotManagementNode))),
            Err(AccountStatusError::Eviction(
                EvictOwnerError::NotManagementNode
            ))
        );
    }

    #[test]
    fn other_devices_kept() {
        // Another user's device needs no grant and no eviction.
        let fixture = fixture();
        let mut deactivation = operation(&fixture, false);
        deactivation.first().unwrap();
        deactivation
            .next(device_records(&fixture, fixture.other))
            .unwrap();
        let cutoff = child_debug(deactivation.next(allowed()));
        assert!(cutoff.contains("RevokeTokenOperation"), "{cutoff}");
        let update = child_debug(deactivation.next(revoked()));
        assert!(update.contains("UpdateUserOperation"), "{update}");
    }

    #[test]
    fn reactivation_keeps_devices() {
        // Reactivation restores no device and evicts none; a device enrolls again.
        let fixture = fixture();
        let mut reactivation = operation(&fixture, true);
        reactivation.first().unwrap();
        reactivation
            .next(device_records(&fixture, fixture.target))
            .unwrap();
        let update = child_debug(reactivation.next(allowed()));
        assert!(update.contains("UpdateUserOperation"), "{update}");
    }

    #[test]
    fn missing_target_refused() {
        let fixture = fixture();
        let mut operation = operation(&fixture, false);
        operation.first().unwrap();
        let missing = operation.next(IoResult::Values(vec![None, None, None, None]));
        assert_eq!(missing, Err(AccountStatusError::NotFound));
    }
}
