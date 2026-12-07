//! Maps the operation errors of the access routes to API errors, beside `ServerError`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::ServerError;
use aruna_core::errors::AuthorizationError;
use aruna_core::errors::StagingSourceError;
use aruna_core::errors::StorageError;
use aruna_core::structs::identity::user::vault::VaultRecordError;
use aruna_core::structs::identity::user::vault::VaultRefusal;
use aruna_ops_data::device::replica::SelectionError;
use aruna_ops_data::device::sync::actions::ActionError;
use aruna_ops_data::device::sync::folders::FolderError;
use aruna_ops_data::s3::access::tokens::GroupTokensError;
use aruna_ops_data::staging::offered_directory::OfferedDirectoryError;
use aruna_ops_identity::auth::create_token::CreateTokenError;
use aruna_ops_identity::auth::revoke_token::RevokeTokenError;
use aruna_ops_identity::auth::token_subject::SubjectCheckError;
use aruna_ops_identity::document_repository::GetGroupError;
use aruna_ops_identity::forward::routing::HolderWriteError;
use aruna_ops_identity::groups::add_member::AddUserError;
use aruna_ops_identity::groups::add_role::AddRoleError;
use aruna_ops_identity::groups::join_request::GroupJoinError;
use aruna_ops_identity::groups::remove_member::RemoveFromError;
use aruna_ops_identity::groups::update_group::UpdateGroupError;
use aruna_ops_identity::onboarding::consume_secret::ConsumeSecretError;
use aruna_ops_identity::onboarding::create_secret::CreateSecretError;
use aruna_ops_identity::onboarding::delete_secret::DeleteSecretError;
use aruna_ops_identity::onboarding::finalize_bootstrap::BootstrapFinalizeError;
use aruna_ops_identity::onboarding::inspect_secret::InspectSecretError;
use aruna_ops_identity::onboarding::reserve_secret::ReserveSecretError;
use aruna_ops_identity::placement::allocate_handle::HandleAllocationError;
use aruna_ops_identity::realm::ensure_config::EnsureConfigError;
use aruna_ops_identity::realm::mutate_placement::MutatePlacementError;
use aruna_ops_identity::realm::node_name::NodeNameError;
use aruna_ops_identity::realm::promote_node::PromoteNodeError;
use aruna_ops_identity::realm::read_authorization::ReadAuthorizationError;
use aruna_ops_identity::realm::set_admin::SetAdminError;
use aruna_ops_identity::realm::set_email::SetEmailError;
use aruna_ops_identity::realm::set_portal::SetPortalError;
use aruna_ops_identity::realm::set_provider::SetProviderError;
use aruna_ops_identity::realm::set_quota::SetQuotaError;
use aruna_ops_identity::session::create::CreateSessionError;
use aruna_ops_identity::session::revoke::RevokeSessionError;
use aruna_ops_identity::users::account_status::AccountStatusError;
use aruna_ops_identity::users::merge::MergeError;
use aruna_ops_identity::users::read_document::ReadUserError;
use aruna_ops_identity::users::service_account::check::ServiceCheckError;
use aruna_ops_identity::users::vault::read::ReadVaultError;
use aruna_ops_identity::users::vault::route::VaultRouteError;
use aruna_ops_identity::users::vault::write::AppendVaultError;
use aruna_ops_work::notifications::opt_in::EmailError;
use aruna_ops_work::notifications::setting_rows::SettingError;
use aruna_ops_work::notifications::webhook::WebhookError;
use axum::http::StatusCode;

impl From<GroupTokensError> for ServerError {
    fn from(error: GroupTokensError) -> Self {
        match error {
            GroupTokensError::Refused => ServerError::Forbidden,
            GroupTokensError::NotFound => ServerError::NotFound,
            GroupTokensError::NotConfined => ServerError::Conflict(
                "a service account's bearer sessions are not confined to one group; a user \
                 administrator ends them with DELETE /access/users/{id}/tokens"
                    .to_string(),
            ),
            GroupTokensError::Revocation(message) => map_revocation(message),
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<GroupJoinError> for ServerError {
    fn from(error: GroupJoinError) -> Self {
        match error {
            GroupJoinError::Unauthorized => ServerError::Forbidden,
            GroupJoinError::NotFound => ServerError::NotFound,
            GroupJoinError::Conflict => ServerError::Conflict(error.to_string()),
            GroupJoinError::Storage(aruna_core::errors::StorageError::TransactionConflict)
            | GroupJoinError::PlacementFenced => {
                ServerError::Conflict("concurrent membership update; refresh and retry".into())
            }
            GroupJoinError::InvalidMessage | GroupJoinError::InvalidRoles => {
                ServerError::BadRequest
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<GetGroupError> for ServerError {
    fn from(error: GetGroupError) -> Self {
        match error {
            GetGroupError::GroupNotFound | GetGroupError::DocNotFound => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<UpdateGroupError> for ServerError {
    fn from(error: UpdateGroupError) -> Self {
        match error {
            UpdateGroupError::Unauthorized => ServerError::Forbidden,
            UpdateGroupError::GroupNotFound => ServerError::NotFound,
            UpdateGroupError::InvalidDisplayName
            | UpdateGroupError::InvalidLocation
            | UpdateGroupError::ConversionError(_) => ServerError::BadRequest,
            UpdateGroupError::PlacementFenced => {
                ServerError::Conflict("the group moved to a new holder set; retry".to_string())
            }
            UpdateGroupError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict("concurrent group update conflict; retry".to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<AddUserError> for ServerError {
    fn from(error: AddUserError) -> Self {
        match error {
            AddUserError::Unauthorized => ServerError::Forbidden,
            AddUserError::InvalidUserId => ServerError::BadRequest,
            AddUserError::RoleNotFound | AddUserError::DocNotFound => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<AddRoleError> for ServerError {
    fn from(error: AddRoleError) -> Self {
        match error {
            AddRoleError::Unauthorized => ServerError::Forbidden,
            AddRoleError::InvalidPublicRole
            | AddRoleError::InvalidAssignedUser
            | AddRoleError::UnconfinedRolePath
            | AddRoleError::ReservedRoleName => ServerError::BadRequest,
            AddRoleError::GroupNotFound => ServerError::NotFound,
            AddRoleError::CheckPermissionsError(
                AuthorizationError::GroupNotFound | AuthorizationError::DocNotFound,
            ) => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<RemoveFromError> for ServerError {
    fn from(error: RemoveFromError) -> Self {
        match error {
            RemoveFromError::Unauthorized => ServerError::Forbidden,
            RemoveFromError::InvalidUserId => ServerError::BadRequest,
            RemoveFromError::RoleNotFound | RemoveFromError::DocNotFound => ServerError::NotFound,
            RemoveFromError::LastAdmin => {
                ServerError::Conflict("the last admin of a group cannot be removed".to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<ServiceCheckError> for ServerError {
    fn from(error: ServiceCheckError) -> Self {
        match error {
            ServiceCheckError::Refused => ServerError::Forbidden,
            ServiceCheckError::NotFound => ServerError::NotFound,
            ServiceCheckError::Deactivated => {
                ServerError::Conflict("the service account is deactivated".to_string())
            }
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<CreateSessionError> for ServerError {
    fn from(error: CreateSessionError) -> Self {
        match error {
            CreateSessionError::InvalidExpiry => {
                ServerError::BadRequestReason("session expiry is invalid".to_string())
            }
            CreateSessionError::LimitReached { .. } => {
                ServerError::Conflict("active session limit reached".to_string())
            }
            CreateSessionError::Token(CreateTokenError::RestrictionsTooLarge) => {
                ServerError::BadRequestReason(
                    "path restrictions exceed the allowed size".to_string(),
                )
            }
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<RevokeSessionError> for ServerError {
    fn from(error: RevokeSessionError) -> Self {
        match error {
            RevokeSessionError::NotFound => ServerError::NotFound,
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<RevokeTokenError> for ServerError {
    fn from(error: RevokeTokenError) -> Self {
        match error {
            RevokeTokenError::CapacityReached => ServerError::ServiceUnavailableReason(
                "token_revocation_capacity_reached".to_string(),
            ),
            RevokeTokenError::InvalidTokenExpiry => ServerError::BadRequest,
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<MergeError> for ServerError {
    fn from(error: MergeError) -> Self {
        let message = error.to_string();
        match error {
            MergeError::StaleLogin
            | MergeError::TokenInvalid
            | MergeError::SameAccount
            | MergeError::OtherRealm
            | MergeError::Inactive
            | MergeError::ServiceAccount => refused(message),
            MergeError::VaultPresent => {
                ServerError::Refused(StatusCode::CONFLICT, "vault_present", message)
            }
            MergeError::RoleConflict(_) => {
                ServerError::Refused(StatusCode::CONFLICT, "role_conflict", message)
            }
            MergeError::NotFound => ServerError::NotFound,
            MergeError::Unauthorized => ServerError::Forbidden,
            MergeError::InvalidCoordinator => ServerError::BadRequestReason(message),
            MergeError::NotCoordinator => not_coordinator(message),
            MergeError::Storage(_) | MergeError::Vault(_) | MergeError::PlacementFenced => {
                ServerError::ServiceUnavailableReason(message)
            }
            _ => ServerError::InternalError(message.into()),
        }
    }
}

impl From<SubjectCheckError> for ServerError {
    fn from(error: SubjectCheckError) -> Self {
        match error {
            SubjectCheckError::Unauthorized => ServerError::Unauthorized,
            SubjectCheckError::Forbidden => ServerError::Forbidden,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<ReadUserError> for ServerError {
    fn from(error: ReadUserError) -> Self {
        match error {
            ReadUserError::NotFound => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<ReadAuthorizationError> for ServerError {
    fn from(error: ReadAuthorizationError) -> Self {
        ServerError::InternalError(error.into())
    }
}

impl From<AccountStatusError> for ServerError {
    fn from(error: AccountStatusError) -> Self {
        match error {
            AccountStatusError::NotFound => ServerError::NotFound,
            AccountStatusError::Unauthorized => ServerError::Forbidden,
            AccountStatusError::Administrator => ServerError::Conflict(
                "a realm administrator cannot be deactivated; remove the role first".to_string(),
            ),
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<ReadVaultError> for ServerError {
    fn from(error: ReadVaultError) -> Self {
        match error {
            ReadVaultError::Denied => ServerError::Forbidden,
            ReadVaultError::Unavailable(_)
            | ReadVaultError::PlacementResolve(_)
            | ReadVaultError::PlacementUnavailable
            | ReadVaultError::RealmConfigMissing => {
                ServerError::ServiceUnavailableReason("vault_unavailable".to_string())
            }
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<VaultRouteError> for ServerError {
    fn from(error: VaultRouteError) -> Self {
        match error {
            VaultRouteError::Append(AppendVaultError::Record(VaultRecordError::TooLarge)) => {
                ServerError::PayloadTooLarge("a vault payload may hold at most 64 KiB".to_string())
            }
            VaultRouteError::Append(AppendVaultError::Record(error)) => {
                ServerError::BadRequestReason(error.to_string())
            }
            VaultRouteError::Refused(VaultRefusal::Invalid) => {
                ServerError::BadRequestReason("the vault holder refused the record".to_string())
            }
            VaultRouteError::Append(AppendVaultError::TooManyKeys)
            | VaultRouteError::Refused(VaultRefusal::TooManyKeys) => ServerError::Conflict(
                "the user has published the most key records allowed".to_string(),
            ),
            VaultRouteError::Append(AppendVaultError::Storage(
                StorageError::TransactionConflict,
            )) => {
                ServerError::Conflict("the vault is being written concurrently; retry".to_string())
            }
            VaultRouteError::Forward(HolderWriteError::Unauthorized) => ServerError::Unauthorized,
            VaultRouteError::Forward(HolderWriteError::Forbidden) => ServerError::Forbidden,
            VaultRouteError::Forward(_)
            | VaultRouteError::Append(
                AppendVaultError::PlacementResolve(_)
                | AppendVaultError::PlacementUnavailable
                | AppendVaultError::PlacementFenced
                | AppendVaultError::RealmConfigMissing,
            ) => ServerError::ServiceUnavailableReason("vault_unavailable".to_string()),
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<SelectionError> for ServerError {
    fn from(error: SelectionError) -> Self {
        match error {
            SelectionError::NotFound => ServerError::NotFound,
            SelectionError::PendingEdits => ServerError::Conflict(error.to_string()),
            SelectionError::Refused(reason) => ServerError::BadRequestReason(reason),
            SelectionError::Unavailable => ServerError::ServiceUnavailableReason(
                "the realm has not served this document to this device yet".to_string(),
            ),
        }
    }
}

impl From<FolderError> for ServerError {
    fn from(error: FolderError) -> Self {
        match error {
            FolderError::NotFound => ServerError::NotFound,
            FolderError::TooManyFolders(_)
            | FolderError::RootOverlaps(_)
            | FolderError::BucketBound(_)
            | FolderError::RemoteBucketConflict { .. } => ServerError::Conflict(error.to_string()),
            FolderError::NotRealmNode(_) | FolderError::RemoteBucketMissing { .. } => {
                ServerError::BadRequestReason(error.to_string())
            }
            FolderError::RemoteForbidden { .. } => ServerError::Forbidden,
            FolderError::DownloadOnly | FolderError::StillBinding => {
                ServerError::Conflict(error.to_string())
            }
            FolderError::RemoteUnreachable { .. } => {
                ServerError::BadGatewayReason(error.to_string())
            }
            FolderError::BucketExists { .. } => {
                ServerError::Refused(StatusCode::CONFLICT, "bucket_exists", error.to_string())
            }
            FolderError::Unavailable => ServerError::ServiceUnavailableReason(error.to_string()),
            FolderError::Offer(offer) => ServerError::from(offer),
            FolderError::ListVersions(_)
            | FolderError::DeleteObject(_)
            | FolderError::DeleteBucket(_)
            | FolderError::ListUploads(_)
            | FolderError::AbortUpload(_) => ServerError::InternalError(error.into()),
        }
    }
}

/// An unusable directory is the owner's problem, not this node's.
impl From<OfferedDirectoryError> for ServerError {
    fn from(error: OfferedDirectoryError) -> Self {
        match error {
            OfferedDirectoryError::BucketTaken(_) | OfferedDirectoryError::ReadOnly(_) => {
                ServerError::Conflict(error.to_string())
            }
            OfferedDirectoryError::NotOffered(_) => ServerError::NotFound,
            OfferedDirectoryError::TooManyFiles(_) => {
                ServerError::BadRequestReason(error.to_string())
            }
            OfferedDirectoryError::HandleMissing => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            OfferedDirectoryError::Source(
                source @ (StagingSourceError::NotFound
                | StagingSourceError::AccessDenied
                | StagingSourceError::CheckError(_)),
            ) => ServerError::BadRequestReason(format!("the directory is unusable: {source}")),
            other => ServerError::InternalError(other.into()),
        }
    }
}

