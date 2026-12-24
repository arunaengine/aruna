//! Checks that whoever made an onboarding secret may still make one when a node redeems it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::AuthorizationError;
use aruna_core::keyspaces::ONBOARDING_KEYSPACE;
use aruna_core::onboarding::OnboardingSecretRecord;
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use thiserror::Error;

use crate::auth::bearer_token::AccountDeactivatedOperation;
use crate::auth::check_permissions::{CheckPermissionsConfig, CheckPermissionsOperation};
use crate::auth::error::{ArunaBearerError, AuthorizeError, check_error};
use crate::onboarding::create_secret::secret_expiry_key;

type CreatorTurn = Result<Next<()>, CreatorRightError>;

#[derive(Debug, Error, PartialEq)]
pub enum CreatorRightError {
    #[error("the onboarding secret does not name its creator")]
    Unknown,
    #[error("the creator of the onboarding secret lost the right to make one")]
    Lost,
    #[error(transparent)]
    Check(#[from] AuthorizeError),
}

impl From<IoError> for CreatorRightError {
    fn from(error: IoError) -> Self {
        Self::Check(error.into())
    }
}

/// Finishes only while the creator's account is active and its roles hold the right that making a
/// server or management secret needs. The request policies judged the request that made it.
#[derive(Debug, PartialEq)]
pub struct CreatorRightOperation {
    realm_id: RealmId,
    /// The row beside the record whose value names the creator.
    row: Key,
    stage: Stage,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Stage {
    Creator,
    Account(UserId),
    Right,
}

impl CreatorRightOperation {
    pub fn new(realm_id: RealmId, record: &OnboardingSecretRecord) -> Self {
        Self {
            realm_id,
            row: secret_expiry_key(record.expires_at, record.enrollment_id),
            stage: Stage::Creator,
        }
    }

    fn call(&mut self, stage: Stage, call: IoCall) -> CreatorTurn {
        self.stage = stage;
        Ok(Next::Call(call))
    }
}

impl Operation for CreatorRightOperation {
    type Output = ();
    type Error = CreatorRightError;

    fn first(&mut self) -> CreatorTurn {
        let read = read_row(ONBOARDING_KEYSPACE, self.row.clone());
        self.call(Stage::Creator, read)
    }

    fn next(&mut self, result: IoResult) -> CreatorTurn {
        match self.stage {
            Stage::Creator => {
                // Secrets made before their creator was stored have an empty value here.
                let value = result.value()?.ok_or(CreatorRightError::Unknown)?;
                let creator =
                    UserId::from_storage_key(&value).map_err(|_| CreatorRightError::Unknown)?;
                let account = AccountDeactivatedOperation::new(&creator);
                self.call(Stage::Account(creator), IoCall::child(account))
            }
            Stage::Account(creator) => {
                let deactivated = result.child::<bool, ArunaBearerError>()?;
                if deactivated.map_err(|error| AuthorizeError::CheckFailed(error.to_string()))? {
                    return Err(CreatorRightError::Lost);
                }
                let right = CheckPermissionsOperation::new(CheckPermissionsConfig {
                    auth_context: AuthContext::new(creator, self.realm_id),
                    path: format!("/{}/admin/onboarding", self.realm_id),
                    required_permission: Permission::WRITE,
                });
                self.call(Stage::Right, IoCall::child(right))
            }
            Stage::Right => {
                let allowed = result.child::<bool, AuthorizationError>()?;
                match allowed.map_err(check_error) {
                    Ok(true) => Ok(Next::Done(())),
                    Ok(false) | Err(AuthorizeError::PermissionDenied) => {
                        Err(CreatorRightError::Lost)
                    }
                    Err(error) => Err(error.into()),
                }
            }
        }
    }

    fn expected_error(error: &CreatorRightError) -> bool {
        matches!(error, CreatorRightError::Unknown | CreatorRightError::Lost)
    }
}
