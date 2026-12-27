//! Linked logins: the confirmation that binds a fresh local login and a fresh login of another
//! realm, the link it allows, and the unlink that cuts the linked login off first.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::auth::{REVOCATION_GRACE_SECS, user_cutoff_expiry, user_cutoff_hash};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::federation::{FederationError, Signed};
use aruna_core::handoff::{HandoffError, LoginHandoff, check_handoff};
use aruna_core::keyspaces::USER_KEYSPACE;
use aruna_core::link::{
    LinkAction, LinkConfirmation, LinkError, MAX_LINK_SECS, check_confirmation, fresh_local,
    link_secret,
};
use aruna_core::operation::Operation;
use aruna_core::rows::values;
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities, Permission};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::identity::user::User;
use aruna_core::user::id::UserId;
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use aruna_ops_identity::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation,
};
use aruna_ops_identity::auth::revoke_token::{
    RevokeTokenAdmission, RevokeTokenConfig, RevokeTokenError, RevokeTokenOperation,
};
use aruna_ops_identity::users::update_user::{
    AliasChange, UpdateUserError, UpdateUserInput, UpdateUserOperation,
};

#[derive(Debug, Error, PartialEq)]
pub enum LinkLoginError {
    #[error("a fresh unrestricted portal login of an active local account is required")]
    LocalRefused,
    #[error("a fresh federated login of an admitted realm is required")]
    ForeignRefused,
    #[error("the linked login was cut off after the confirmation")]
    CutOff,
    #[error("the account has no such linked login")]
    NotLinked,
    #[error("caller may not unlink this login")]
    Unauthorized,
    #[error(transparent)]
    Confirmation(#[from] LinkError),
    #[error(transparent)]
    Handoff(#[from] HandoffError),
    #[error(transparent)]
    Sign(#[from] FederationError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Authorization(#[from] AuthorizationError),
    #[error(transparent)]
    Update(#[from] UpdateUserError),
    #[error(transparent)]
    Revoke(#[from] RevokeTokenError),
    #[error("link operation did not finish")]
    NotFinished,
    #[error("unexpected event for the link operation state")]
    UnexpectedEvent,
}

super::io_failure!(LinkLoginError);

type LinkTurn = Result<Next<User>, LinkLoginError>;

#[derive(Clone, Debug, PartialEq)]
pub struct ConfirmLinkConfig {
    /// The caller's local portal login.
    pub auth_context: AuthContext,
    /// Primary login time from the caller's token claims.
    pub auth_time: Option<u64>,
    /// A login handoff of the other realm made for this link attempt.
    pub handoff: Signed<LoginHandoff>,
    /// The browser secret whose `link_secret` with the caller's session the nonce hashes.
    pub secret: Vec<u8>,
    pub node_capabilities: NodeCapabilities,
    pub now: u64,
    /// The id of the confirmation, minted by the caller.
    pub confirmation_id: Ulid,
}

/// Signs a short-lived confirmation for linking the foreign login to the caller's account.
#[derive(Debug, PartialEq)]
pub struct ConfirmLinkOperation {
    config: ConfirmLinkConfig,
}

impl Operation for ConfirmLinkOperation {
    type Output = Signed<LinkConfirmation>;
    type Error = LinkLoginError;

    fn first(&mut self) -> Result<Next<Self::Output>, LinkLoginError> {
        let config = &self.config;
        if !fresh_local(&config.auth_context, config.auth_time, config.now) {
            return Err(LinkLoginError::LocalRefused);
        }
        let auth = &config.auth_context;
        let reads = vec![user_read(&auth.user_id), config_read(auth)];
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, LinkLoginError> {
        self.sign(result).map(Next::Done)
    }
}

impl ConfirmLinkOperation {
    pub fn new(config: ConfirmLinkConfig) -> Self {
        Self { config }
    }

    fn sign(&self, result: IoResult) -> Result<Signed<LinkConfirmation>, LinkLoginError> {
        let [user, realm] = values::<2>(result)?;
        usable_account(user.as_ref())?;
        let settings = read_config(realm.as_ref())?
            .federation
            .ok_or(LinkLoginError::ForeignRefused)?;
        let config = &self.config;
        let sid = config
            .auth_context
            .session
            .as_ref()
            .map(|session| session.sid.as_str());
        let secret = link_secret(sid.unwrap_or_default(), &config.secret);
        let realm_id = config.auth_context.realm_id;
        check_handoff(&config.handoff, &realm_id, &settings, &secret, config.now)?;
        let handoff = &config.handoff.payload;
        let confirmation = LinkConfirmation {
            realm_id,
            action: LinkAction::Link,
            local_user: config.auth_context.user_id,
            foreign_user: handoff.user,
            foreign_issued_at: handoff.issued_at,
            issued_at: config.now,
            expires_at: config.now.saturating_add(MAX_LINK_SECS),
            confirmation_id: config.confirmation_id,
        };
        Ok(Signed::sign(confirmation, &config.node_capabilities)?)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct LinkLoginConfig {
    pub actor: Actor,
    pub auth_context: AuthContext,
    /// Primary login time from the caller's token claims.
    pub auth_time: Option<u64>,
    pub confirmation: Signed<LinkConfirmation>,
    pub now: u64,
}

/// Links the confirmed foreign login to the caller's account through the replicated user
/// document; the account, the realm's admission and the foreign cutoff are rechecked inside
/// every transaction attempt.
#[derive(Debug, PartialEq)]
pub struct LinkLoginOperation {
    config: LinkLoginConfig,
}

impl Operation for LinkLoginOperation {
    type Output = User;
    type Error = LinkLoginError;

    fn first(&mut self) -> LinkTurn {
        let config = &self.config;
        let auth = &config.auth_context;
        if !fresh_local(auth, config.auth_time, config.now) {
            return Err(LinkLoginError::LocalRefused);
        }
        check_confirmation(
            &config.confirmation,
            &auth.realm_id,
            &auth.user_id,
            config.now,
        )?;
        let update = UpdateUserOperation::new(self.input());
        Ok(Next::Call(IoCall::child(update)))
    }

    fn next(&mut self, result: IoResult) -> LinkTurn {
        // A lost commit conflict ends the run; the runner reruns it so ownership is reread.
        let user = result
            .child::<User, UpdateUserError>()?
            .map_err(link_error)?;
        Ok(Next::Done(user))
    }

    fn is_conflict(error: &LinkLoginError) -> bool {
        lost_conflict(error)
    }
}

impl LinkLoginOperation {
    pub fn new(config: LinkLoginConfig) -> Self {
        Self { config }
    }

    fn input(&self) -> UpdateUserInput {
        let config = &self.config;
        let payload = &config.confirmation.payload;
        UpdateUserInput {
            actor: config.actor.clone(),
            auth_context: config.auth_context.clone(),
            self_realm_id: config.auth_context.realm_id,
            user_id: config.auth_context.user_id.to_string(),
            name: None,
            set_attributes: Default::default(),
            remove_attributes: Vec::new(),
            system: false,
            alias: Some(AliasChange::Add {
                alias: payload.foreign_user,
                issued_at: payload.foreign_issued_at,
                now: config.now,
            }),
            subject: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnlinkLoginConfig {
    pub actor: Actor,
    pub auth_context: AuthContext,
    pub user_id: UserId,
    pub alias: UserId,
    pub now: u64,
}

/// Removes a linked login: the owner or a realm administrator first records the credential
/// cutoff of the foreign login, then removes the alias through the replicated user document.
#[derive(Debug, PartialEq)]
pub struct UnlinkLoginOperation {
    config: UnlinkLoginConfig,
    /// The administrator's right, which the change checks once more in its own transaction.
    check: Option<CheckPermissionsConfig>,
    phase: UnlinkPhase,
}

#[derive(Debug, PartialEq)]
enum UnlinkPhase {
    Read,
    Authorize,
    Cutoff,
    Update,
}

impl Operation for UnlinkLoginOperation {
    type Output = User;
    type Error = LinkLoginError;

    fn first(&mut self) -> LinkTurn {
        let config = &self.config;
        let caller = config.auth_context.user_id;
        if caller.realm_id != config.actor.realm_id
            || config.user_id.realm_id != config.actor.realm_id
            || config.auth_context.path_restrictions.is_some()
        {
            return Err(LinkLoginError::Unauthorized);
        }
        if caller != config.user_id {
            let realm_id = config.actor.realm_id;
            self.phase = UnlinkPhase::Authorize;
            let check = CheckPermissionsConfig {
                auth_context: config.auth_context.clone(),
                path: format!("/{realm_id}/admin/u/{}", config.user_id),
                required_permission: Permission::WRITE,
            };
            self.check = Some(check.clone());
            let check = CheckPermissionsOperation::new(check);
            return Ok(Next::Call(IoCall::child(check)));
        }
        self.phase = UnlinkPhase::Read;
        Ok(Next::Call(IoCall::Read(vec![user_read(&config.user_id)])))
    }

    fn next(&mut self, result: IoResult) -> LinkTurn {
        match self.phase {
            UnlinkPhase::Authorize => match result.child::<bool, AuthorizationError>()? {
                Ok(true) => {
                    self.phase = UnlinkPhase::Read;
                    Ok(Next::Call(IoCall::Read(vec![user_read(
                        &self.config.user_id,
                    )])))
                }
                Ok(false) => Err(LinkLoginError::Unauthorized),
                Err(error) => Err(error.into()),
            },
            UnlinkPhase::Read => {
                self.linked(result)?;
                self.cutoff()
            }
            UnlinkPhase::Cutoff => {
                result.child::<RealmConfigDocument, RevokeTokenError>()??;
                self.update()
            }
            UnlinkPhase::Update => {
                // A lost commit conflict ends the run; the runner reruns it so ownership is reread.
                let user = result
                    .child::<User, UpdateUserError>()?
                    .map_err(link_error)?;
                Ok(Next::Done(user))
            }
        }
    }

    fn is_conflict(error: &LinkLoginError) -> bool {
        lost_conflict(error)
    }
}

impl UnlinkLoginOperation {
    pub fn new(config: UnlinkLoginConfig) -> Self {
        Self {
            config,
            check: None,
            phase: UnlinkPhase::Read,
        }
    }

    fn linked(&self, result: IoResult) -> Result<(), LinkLoginError> {
        let [user] = values::<1>(result)?;
        let user = user.map(|bytes| User::from_bytes(&bytes)).transpose()?;
        let alias = self.config.alias;
        if !user.is_some_and(|user| user.alias_user_ids.contains(&alias))
            || alias.realm_id == self.config.user_id.realm_id
        {
            return Err(LinkLoginError::NotLinked);
        }
        Ok(())
    }

    fn cutoff(&mut self) -> LinkTurn {
        let config = &self.config;
        // The grace also cuts off sessions another node mints before the cutoff reaches it.
        let cutoff = config.now.saturating_add(REVOCATION_GRACE_SECS);
        let revoke = RevokeTokenOperation::new(RevokeTokenConfig {
            actor: config.actor.clone(),
            token_hash: user_cutoff_hash(&config.alias),
            expires_at: user_cutoff_expiry(cutoff),
            token_owner: config.alias,
            admission: RevokeTokenAdmission::Privileged,
            now: config.now,
        });
        self.phase = UnlinkPhase::Cutoff;
        Ok(Next::Call(IoCall::child(revoke)))
    }

    fn update(&mut self) -> LinkTurn {
        let config = &self.config;
        let update = UpdateUserOperation::new(UpdateUserInput {
            actor: config.actor.clone(),
            auth_context: config.auth_context.clone(),
            self_realm_id: config.actor.realm_id,
            user_id: config.user_id.to_string(),
            name: None,
            set_attributes: Default::default(),
            remove_attributes: Vec::new(),
            system: true,
            alias: Some(AliasChange::Remove(config.alias)),
            subject: None,
        })
        .checked(self.check.clone());
        self.phase = UnlinkPhase::Update;
        Ok(Next::Call(IoCall::child(update)))
    }
}

fn user_read(user_id: &UserId) -> (&'static str, ByteView) {
    (USER_KEYSPACE, ByteView::from(user_id.to_bytes()))
}

fn config_read(auth: &AuthContext) -> (&'static str, ByteView) {
    let target = DocumentTarget::RealmConfig {
        realm_id: auth.realm_id,
    };
    (target.storage_keyspace(), target.storage_key())
}

/// An active account that is not a service account.
fn usable_account(value: Option<&ByteView>) -> Result<User, LinkLoginError> {
    let user = value
        .map(|bytes| User::from_bytes(bytes))
        .transpose()?
        .ok_or(LinkLoginError::LocalRefused)?;
    if user.is_deactivated() || user.service_group().is_some() {
        return Err(LinkLoginError::LocalRefused);
    }
    Ok(user)
}

fn read_config(value: Option<&ByteView>) -> Result<RealmConfigDocument, LinkLoginError> {
    value
        .map(|bytes| RealmConfigDocument::from_bytes(bytes))
        .transpose()?
        .ok_or(LinkLoginError::ForeignRefused)
}

/// The link refusal a failed alias change stands for.
fn link_error(error: UpdateUserError) -> LinkLoginError {
    match error {
        UpdateUserError::AliasInactive => LinkLoginError::LocalRefused,
        UpdateUserError::AliasNotAdmitted => LinkLoginError::ForeignRefused,
        UpdateUserError::AliasCutOff => LinkLoginError::CutOff,
        error => error.into(),
    }
}

/// Whether a link change lost a transaction conflict that a fresh run may avoid.
fn lost_conflict(error: &LinkLoginError) -> bool {
    matches!(
        error,
        LinkLoginError::Update(UpdateUserError::StorageError(
            StorageError::TransactionConflict
        )) | LinkLoginError::Storage(StorageError::TransactionConflict)
    )
}

#[cfg(test)]
#[path = "link_tests.rs"]
mod tests;
