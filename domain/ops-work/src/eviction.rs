//! Deactivates an account or ends all its tokens, evicts the devices the user owns and retires the
//! user's enrollment secrets on this node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::user::id::UserId;
use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::device_node::evict_owner::{EvictOwnerError, EvictOwnerOperation};
use aruna_ops_identity::device_node::remove_node::RemoveNodeError;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::mutate_placement::is_management;
use aruna_ops_identity::users::account_status::{
    AccountStatusConfig, AccountStatusError, AccountStatusOperation,
};
use aruna_ops_identity::users::revoke_all::{RevokeAllConfig, RevokeAllError, RevokeAllOperation};
use thiserror::Error;

/// Why a status change or a token revocation with device eviction stopped. Each step keeps its
/// own error, so a refused grant reads differently from a refused removal.
#[derive(Debug, Error, PartialEq)]
pub enum EvictionError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    Config(#[from] GetConfigError),
    #[error("the user owns devices and this node is not a realm management node")]
    NotManagementNode,
    #[error(transparent)]
    Grant(#[from] AuthorizeError),
    #[error(transparent)]
    Status(#[from] AccountStatusError),
    #[error(transparent)]
    Revoke(#[from] RevokeAllError),
    #[error(transparent)]
    Evict(#[from] EvictOwnerError),
}

type Turn = Result<Next<()>, EvictionError>;

/// Deactivates an account and evicts the devices it owns: the grants, then the cutoff, the
/// eviction and the status, so a failure leaves an active account that is cut off and a repeat
/// completes it. An account without devices changes in one run, then loses its secrets here.
#[derive(Debug, PartialEq)]
pub struct StatusEvictOperation {
    config: AccountStatusConfig,
    stage: StatusStage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StatusStage {
    Check,
    /// The whole change in one run, for a reactivation or an account without devices.
    Change,
    Cutoff,
    Evict,
    Mark,
    /// Retires the secrets of a deactivated account without devices.
    Retire,
}

impl Operation for StatusEvictOperation {
    type Output = ();
    type Error = EvictionError;

    fn first(&mut self) -> Turn {
        // Reactivation never brings an evicted device back; the user enrolls it again.
        if self.config.active {
            let status = AccountStatusOperation::new(self.config.clone());
            return Ok(self.status(StatusStage::Change, status));
        }
        let config = &self.config;
        Ok(checking(&config.actor, &config.auth_context, config.target))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.stage {
            StatusStage::Check => self.checked(result),
            StatusStage::Change if !self.config.active => {
                result.child::<(), AccountStatusError>()??;
                self.stage = StatusStage::Retire;
                Ok(retiring(&self.config.actor, self.config.target))
            }
            StatusStage::Change | StatusStage::Mark => {
                result.child::<(), AccountStatusError>()??;
                Ok(Next::Done(()))
            }
            StatusStage::Retire => {
                result.child::<Vec<NodeId>, EvictOwnerError>()??;
                Ok(Next::Done(()))
            }
            StatusStage::Cutoff => {
                result.child::<(), AccountStatusError>()??;
                self.stage = StatusStage::Evict;
                Ok(evicting(&self.config.actor, self.config.target))
            }
            StatusStage::Evict => {
                result.child::<Vec<NodeId>, EvictOwnerError>()??;
                let status = AccountStatusOperation::new(self.config.clone()).status_only();
                Ok(self.status(StatusStage::Mark, status))
            }
        }
    }

    fn expected_error(error: &EvictionError) -> bool {
        refusal(error)
    }
}

impl StatusEvictOperation {
    pub fn new(config: AccountStatusConfig) -> Self {
        Self {
            config,
            stage: StatusStage::Check,
        }
    }

    fn checked(&mut self, result: IoResult) -> Turn {
        let owns_devices = result.child::<bool, EvictionError>()??;
        let status = AccountStatusOperation::new(self.config.clone());
        Ok(match owns_devices {
            true => self.status(StatusStage::Cutoff, status.cutoff_only()),
            false => self.status(StatusStage::Change, status),
        })
    }

    fn status(&mut self, stage: StatusStage, status: AccountStatusOperation) -> Next<()> {
        self.stage = stage;
        Next::Call(IoCall::child(status))
    }
}

/// Ends every token of a user, then evicts the devices the user owns and retires the user's
/// enrollment secrets on this node. A user without devices loses the tokens as through
/// [`RevokeAllOperation`] alone, on any node, and then only has those secrets retired.
#[derive(Debug, PartialEq)]
pub struct RevokeEvictOperation {
    config: RevokeAllConfig,
    stage: RevokeStage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RevokeStage {
    Check,
    /// Ends the tokens; `evict` when the user owns devices.
    Cutoff {
        evict: bool,
    },
    /// Evicts the devices, or only retires the secrets of a user without devices.
    Evict,
}

impl Operation for RevokeEvictOperation {
    type Output = ();
    type Error = EvictionError;

    fn first(&mut self) -> Turn {
        let config = &self.config;
        Ok(checking(&config.actor, &config.auth_context, config.target))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.stage {
            RevokeStage::Check => {
                let evict = result.child::<bool, EvictionError>()??;
                self.stage = RevokeStage::Cutoff { evict };
                let revoke = RevokeAllOperation::new(self.config.clone());
                Ok(Next::Call(IoCall::child(revoke)))
            }
            RevokeStage::Cutoff { evict } => {
                result.child::<(), RevokeAllError>()??;
                self.stage = RevokeStage::Evict;
                let (actor, target) = (&self.config.actor, self.config.target);
                Ok(match evict {
                    true => evicting(actor, target),
                    false => retiring(actor, target),
                })
            }
            RevokeStage::Evict => {
                result.child::<Vec<NodeId>, EvictOwnerError>()??;
                Ok(Next::Done(()))
            }
        }
    }

    fn expected_error(error: &EvictionError) -> bool {
        refusal(error)
    }
}

impl RevokeEvictOperation {
    pub fn new(config: RevokeAllConfig) -> Self {
        Self {
            config,
            stage: RevokeStage::Check,
        }
    }
}

/// Whether `owner` holds devices. When it does, this must be a management node and the caller
/// must hold the grant of the device eviction route, both before anything is written.
#[derive(Debug, PartialEq)]
struct DeviceCheckOperation {
    actor: Actor,
    auth: AuthContext,
    owner: UserId,
    stage: CheckStage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckStage {
    Config,
    Grant,
}

impl Operation for DeviceCheckOperation {
    type Output = bool;
    type Error = EvictionError;

    fn first(&mut self) -> Result<Next<bool>, EvictionError> {
        let config = GetConfigOperation::new(self.actor.realm_id);
        Ok(Next::Call(IoCall::child(config)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, EvictionError> {
        match self.stage {
            CheckStage::Config => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()??;
                self.config_read(&config)
            }
            CheckStage::Grant => {
                result.child::<(), AuthorizeError>()??;
                Ok(Next::Done(true))
            }
        }
    }
}

impl DeviceCheckOperation {
    fn new(actor: Actor, auth: AuthContext, owner: UserId) -> Self {
        Self {
            actor,
            auth,
            owner,
            stage: CheckStage::Config,
        }
    }

    fn config_read(&mut self, config: &RealmConfigDocument) -> Result<Next<bool>, EvictionError> {
        if !config
            .nodes
            .iter()
            .any(|node| node.kind.owner() == Some(self.owner))
        {
            return Ok(Next::Done(false));
        }
        // Peers admit a device removal only from a management node, so refuse before a write.
        if !is_management(config, self.actor.node_id) {
            return Err(EvictionError::NotManagementNode);
        }
        self.stage = CheckStage::Grant;
        let realm_id = self.actor.realm_id;
        let path = format!("/{realm_id}/admin/onboarding");
        let extras = PolicyRequestExtras::rest();
        let grant =
            AuthorizeOperation::new(realm_id, &self.auth, &path, &Permission::WRITE, extras);
        Ok(Next::Call(IoCall::child(grant)))
    }
}

/// A refusal the caller resolves, or a call a management node serves instead of this one.
fn refusal(error: &EvictionError) -> bool {
    matches!(
        error,
        EvictionError::NotManagementNode
            | EvictionError::Grant(
                AuthorizeError::PermissionDenied
                    | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. })
            )
            | EvictionError::Evict(EvictOwnerError::Remove(
                RemoveNodeError::DeletionPending | RemoveNodeError::PublisherRemoval
            ))
    )
}

/// The check of the user's devices and the eviction grant.
fn checking(actor: &Actor, auth: &AuthContext, owner: UserId) -> Next<()> {
    let check = DeviceCheckOperation::new(actor.clone(), auth.clone(), owner);
    Next::Call(IoCall::child(check))
}

/// The eviction of every device `owner` holds.
fn evicting(actor: &Actor, owner: UserId) -> Next<()> {
    Next::Call(IoCall::child(EvictOwnerOperation::new(
        actor.clone(),
        owner,
    )))
}

/// The retirement of the enrollment secrets of `owner`, who holds no devices.
fn retiring(actor: &Actor, owner: UserId) -> Next<()> {
    let retire = EvictOwnerOperation::new(actor.clone(), owner).secrets_only();
    Next::Call(IoCall::child(retire))
}

#[cfg(test)]
#[path = "eviction_tests.rs"]
mod tests;
