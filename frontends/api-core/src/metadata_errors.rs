//! Maps the operation errors of the metadata routes to API errors, beside `ServerError`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::ServerError;
use aruna_core::errors::BlobError;
use aruna_core::errors::StorageError;
use aruna_ops_data::git::GitError;
use aruna_ops_data::s3::object::head::HeadObjectError;
use aruna_ops_identity::realm::set_federation::SetFederationError;
use aruna_ops_work::jobs::import::upload::CreateRoCrateError;
use axum::http::StatusCode;

impl From<SetFederationError> for ServerError {
    fn from(error: SetFederationError) -> Self {
        match error {
            SetFederationError::ConfigMissing => config_missing(),
            SetFederationError::SettingsChanged => ServerError::Refused(
                StatusCode::PRECONDITION_FAILED,
                "settings_changed",
                "the federation settings changed since they were read; reload them".to_string(),
            ),
            SetFederationError::Unauthorized | SetFederationError::NotManagementNode => {
                ServerError::Forbidden
            }
            SetFederationError::InvalidSettings { reason } => ServerError::BadRequestReason(reason),
            SetFederationError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict(
                    "concurrent realm federation update conflict; retry".to_string(),
                )
            }
            SetFederationError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<GitError> for ServerError {
    fn from(error: GitError) -> Self {
        match error {
            GitError::NotFound => ServerError::NotFound,
            GitError::Invalid => ServerError::BadRequest,
            GitError::Conflict => ServerError::Conflict("repository binding differs".into()),
            GitError::Authorization(error) => ServerError::from(error),
            GitError::Unavailable | GitError::Full => ServerError::ServiceUnavailable,
            GitError::NotHolder => ServerError::NotFound,
            GitError::Locked(path) => {
                ServerError::Conflict(format!("{path} is locked by another user"))
            }
            GitError::Stale => ServerError::PreconditionFailed(error.to_string()),
            GitError::Exists | GitError::MergeConflict(_) => {
                ServerError::Conflict(error.to_string())
            }
            GitError::Refused(reason) => ServerError::BadRequestMessage(reason),
            GitError::WriteRefused(reason) => ServerError::Conflict(reason),
            GitError::NotHook => ServerError::Forbidden,
            GitError::BranchMissing => ServerError::NotFound,
        }
    }
}

impl From<CreateRoCrateError> for ServerError {
    fn from(error: CreateRoCrateError) -> Self {
        match error {
            CreateRoCrateError::Blob(BlobError::SizeLimitExceeded { limit }) => {
                ServerError::PayloadTooLarge(format!("upload exceeds limit {limit}"))
            }
            CreateRoCrateError::Blob(BlobError::HandleMissing) => {
                ServerError::ServiceUnavailableReason("blob storage is unavailable".to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

/// A missing object reads as 404 like a missing bucket; anything else is the node's own failure.
impl From<HeadObjectError> for ServerError {
    fn from(error: HeadObjectError) -> Self {
        match error {
            HeadObjectError::NoSuchKey
            | HeadObjectError::NoSuchVersion
            | HeadObjectError::DeleteMarker => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        }
    }
}

pub fn config_missing() -> ServerError {
    ServerError::Refused(
        StatusCode::SERVICE_UNAVAILABLE,
        "realm_config_missing",
        "this node holds no configuration document for its realm".to_string(),
    )
}
