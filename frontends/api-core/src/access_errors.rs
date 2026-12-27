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
use aruna_ops_identity::device_node::evict_owner::EvictOwnerError;
use aruna_ops_identity::device_node::remove_node::RemoveNodeError;
use aruna_ops_identity::document_repository::GetGroupError;
use aruna_ops_identity::forward::routing::HolderWriteError;
use aruna_ops_identity::groups::add_member::AddUserError;
use aruna_ops_identity::groups::add_role::AddRoleError;
use aruna_ops_identity::groups::join_request::GroupJoinError;
use aruna_ops_identity::groups::remove_member::RemoveFromError;
use aruna_ops_identity::groups::update_group::UpdateGroupError;
use aruna_ops_identity::onboarding::consume_secret::ConsumeSecretError;
use aruna_ops_identity::onboarding::create_secret::CreateSecretError;
use aruna_ops_identity::onboarding::creator_right::CreatorRightError;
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
use aruna_ops_identity::users::revoke_all::RevokeAllError;
use aruna_ops_identity::users::service_account::check::ServiceCheckError;
use aruna_ops_identity::users::vault::read::ReadVaultError;
use aruna_ops_identity::users::vault::route::VaultRouteError;
use aruna_ops_identity::users::vault::write::AppendVaultError;
use aruna_ops_work::eviction::EvictionError;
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
            AddUserError::PlacementFenced => {
                ServerError::Conflict("the group moved to a new holder set; retry".to_string())
            }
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
            AddRoleError::PlacementFenced => {
                ServerError::Conflict("the group moved to a new holder set; retry".to_string())
            }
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
            RemoveFromError::PlacementFenced => {
                ServerError::Conflict("the group moved to a new holder set; retry".to_string())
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
            MergeError::SecretsPresent => {
                ServerError::Refused(StatusCode::CONFLICT, "secrets_present", message)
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
            AccountStatusError::Cutoff(message) => map_revocation(message),
            error => ServerError::InternalError(error.into()),
        }
    }
}

/// A removal the realm refuses is the caller's to resolve, so it answers 409, never 500.
impl From<EvictionError> for ServerError {
    fn from(error: EvictionError) -> Self {
        let refused = |reason: &str| ServerError::Conflict(reason.to_string());
        match error {
            EvictionError::Grant(error) => error.into(),
            EvictionError::Status(error) => error.into(),
            EvictionError::Revoke(RevokeAllError::Refused) => ServerError::Forbidden,
            EvictionError::Revoke(RevokeAllError::Cutoff(message)) => map_revocation(message),
            EvictionError::NotManagementNode
            | EvictionError::Evict(EvictOwnerError::NotManagementNode)
            | EvictionError::Evict(EvictOwnerError::Remove(RemoveNodeError::NotManagementNode)) => {
                ServerError::NoManagementNode
            }
            EvictionError::Evict(EvictOwnerError::Remove(RemoveNodeError::DeletionPending)) => {
                refused("group deletion is pending; retry the request")
            }
            EvictionError::Evict(EvictOwnerError::Remove(RemoveNodeError::PublisherRemoval)) => {
                refused("a device of the user publishes distributed buckets; move them first")
            }
            EvictionError::Evict(EvictOwnerError::Remove(RemoveNodeError::StorageError(
                StorageError::TransactionConflict,
            )))
            | EvictionError::Evict(EvictOwnerError::Retire(DeleteSecretError::StorageError(
                StorageError::TransactionConflict,
            ))) => ServerError::config_conflict(),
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
            VaultRouteError::Forward(HolderWriteError::Uncertain(_)) => ServerError::RelayFailed,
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

impl From<ActionError> for ServerError {
    fn from(error: ActionError) -> Self {
        match error {
            ActionError::NotFound => ServerError::NotFound,
            ActionError::ExpectedMissing => ServerError::BadRequestReason(error.to_string()),
            ActionError::RemoteUnavailable | ActionError::Unavailable => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            ActionError::Folder(folder) => ServerError::from(folder),
            ActionError::Storage(error) => ServerError::InternalError(error.into()),
        }
    }
}

impl From<SetEmailError> for ServerError {
    fn from(error: SetEmailError) -> Self {
        match error {
            SetEmailError::ConfigMissing => ServerError::NotFound,
            SetEmailError::Unauthorized | SetEmailError::NotManagementNode => {
                ServerError::Forbidden
            }
            SetEmailError::InvalidProfile { .. } | SetEmailError::PasswordRequired => {
                ServerError::BadRequestReason(error.to_string())
            }
            SetEmailError::StorageError(StorageError::TransactionConflict) => {
                ServerError::config_conflict()
            }
            SetEmailError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<EmailError> for ServerError {
    fn from(error: EmailError) -> Self {
        match error {
            EmailError::InvalidCategories | EmailError::NotVerified => {
                ServerError::BadRequestReason(error.to_string())
            }
            EmailError::NotConfigured => ServerError::Conflict(error.to_string()),
            EmailError::Setting(error) => setting_error(error),
            EmailError::Storage(_) | EmailError::Conversion(_) => {
                ServerError::InternalError(error.into())
            }
        }
    }
}

impl From<HandleAllocationError> for ServerError {
    fn from(error: HandleAllocationError) -> Self {
        match error {
            HandleAllocationError::StrategyNotFound(strategy_id) => ServerError::BadRequestReason(
                format!("placement strategy {strategy_id} does not exist"),
            ),
            HandleAllocationError::PlacementHandleExhausted { .. } => {
                ServerError::Conflict("placement handle space is exhausted".to_string())
            }
            HandleAllocationError::Append(error) => ServerError::from(error),
            HandleAllocationError::ReadConfig(
                aruna_ops_identity::document_repository::GetConfigError::DocumentNotFound,
            ) => ServerError::NotFound,
            HandleAllocationError::Storage(StorageError::TransactionConflict) => {
                ServerError::Conflict(
                    "concurrent placement provisioning conflict; retry".to_string(),
                )
            }
            HandleAllocationError::Storage(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<MutatePlacementError> for ServerError {
    fn from(error: MutatePlacementError) -> Self {
        match error {
            MutatePlacementError::ConfigMissing => ServerError::NotFound,
            MutatePlacementError::InvalidInput(reason) => ServerError::BadRequestReason(reason),
            error @ (MutatePlacementError::AdminDocumentError(_)
            | MutatePlacementError::EmptyShardHolders { .. }
            | MutatePlacementError::UnknownTransition { .. }
            | MutatePlacementError::ForceWithoutProof { .. }) => {
                ServerError::BadRequestReason(error.to_string())
            }
            MutatePlacementError::Unauthorized { .. } => ServerError::Forbidden,
            MutatePlacementError::StrategyReferenced { strategy_id } => ServerError::Conflict(
                format!("placement strategy {strategy_id} is currently referenced"),
            ),
            MutatePlacementError::JobFamilyImmutable { strategy_id } => ServerError::Conflict(
                format!("placement strategy {strategy_id} is the immutable job-family strategy"),
            ),
            error @ MutatePlacementError::TransitionInFlight { .. } => {
                ServerError::Conflict(error.to_string())
            }
            MutatePlacementError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict(
                    "concurrent realm placement update conflict; retry".to_string(),
                )
            }
            MutatePlacementError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<SetQuotaError> for ServerError {
    fn from(error: SetQuotaError) -> Self {
        match error {
            SetQuotaError::ConfigMissing => ServerError::NotFound,
            SetQuotaError::Unauthorized | SetQuotaError::NotManagementNode => {
                ServerError::Forbidden
            }
            SetQuotaError::InvalidQuota { reason } => ServerError::BadRequestReason(reason),
            SetQuotaError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict("concurrent realm quota update conflict; retry".to_string())
            }
            SetQuotaError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<NodeNameError> for ServerError {
    fn from(error: NodeNameError) -> Self {
        match error {
            error @ (NodeNameError::InvalidName
            | NodeNameError::InvalidCoordinates
            | NodeNameError::EmptyChange) => ServerError::BadRequestReason(error.to_string()),
            NodeNameError::UnknownNode { .. } | NodeNameError::ConfigMissing => {
                ServerError::NotFound
            }
            NodeNameError::Unauthorized | NodeNameError::NotManagementNode => {
                ServerError::Forbidden
            }
            NodeNameError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict("concurrent realm configuration update; retry".to_string())
            }
            NodeNameError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<SetProviderError> for ServerError {
    fn from(error: SetProviderError) -> Self {
        match error {
            SetProviderError::ConfigMissing | SetProviderError::UnknownProvider => {
                ServerError::NotFound
            }
            SetProviderError::Unauthorized | SetProviderError::NotManagementNode => {
                ServerError::Forbidden
            }
            SetProviderError::InvalidProvider { reason } => ServerError::BadRequestReason(reason),
            SetProviderError::LastProvider => ServerError::Conflict(error.to_string()),
            SetProviderError::StorageError(StorageError::TransactionConflict) => {
                ServerError::config_conflict()
            }
            SetProviderError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<ConsumeSecretError> for ServerError {
    fn from(error: ConsumeSecretError) -> Self {
        match error {
            ConsumeSecretError::NotFound
            | ConsumeSecretError::Expired
            | ConsumeSecretError::AlreadyClaimed
            | ConsumeSecretError::InvalidSecret => ServerError::Unauthorized,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<BootstrapFinalizeError> for ServerError {
    fn from(error: BootstrapFinalizeError) -> Self {
        match error {
            BootstrapFinalizeError::Reserve(
                ReserveSecretError::NotFound
                | ReserveSecretError::Expired
                | ReserveSecretError::AlreadyClaimed
                | ReserveSecretError::InvalidSecret,
            ) => ServerError::Unauthorized,
            BootstrapFinalizeError::Reserve(ReserveSecretError::DeviceCapExceeded { .. }) => {
                ServerError::Conflict(error.to_string())
            }
            // The cap re-check reads a range, so a concurrent mint or redemption on
            // this node can lose the transaction; the joiner may simply retry.
            BootstrapFinalizeError::Reserve(ReserveSecretError::StorageError(
                StorageError::TransactionConflict,
            )) => ServerError::Conflict("concurrent enrollment conflict; retry".to_string()),
            BootstrapFinalizeError::Reserve(ReserveSecretError::StorageError(error)) => {
                error.into()
            }
            BootstrapFinalizeError::Consume(error) => ServerError::from(error),
            BootstrapFinalizeError::EnsureRealmConfig(EnsureConfigError::DeletionPending) => {
                ServerError::Conflict("group deletion is pending; retry enrollment".into())
            }
            BootstrapFinalizeError::EnsureRealmConfig(EnsureConfigError::NodeKindMismatch {
                ..
            }) => ServerError::BadRequest,
            BootstrapFinalizeError::EnsureRealmConfig(EnsureConfigError::HandleSpaceExhausted) => {
                ServerError::Conflict("realm handle space is exhausted".to_string())
            }
            BootstrapFinalizeError::ReservedNodeLabel(label) => ServerError::ReservedLabel(label),
            BootstrapFinalizeError::LongNodeLocation => ServerError::BadRequest,
            BootstrapFinalizeError::InvalidNodeLabels(reason) => {
                ServerError::BadRequestReason(reason)
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<InspectSecretError> for ServerError {
    fn from(error: InspectSecretError) -> Self {
        match error {
            InspectSecretError::NotFound
            | InspectSecretError::Expired
            | InspectSecretError::AlreadyClaimed
            | InspectSecretError::InvalidSecret => ServerError::Unauthorized,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<CreatorRightError> for ServerError {
    fn from(error: CreatorRightError) -> Self {
        let why = match error {
            CreatorRightError::Unknown => "its creator is missing or cannot be read",
            CreatorRightError::Lost => "its creator may no longer make one",
            CreatorRightError::Check(error) => return error.into(),
        };
        ServerError::Refused(
            StatusCode::FORBIDDEN,
            "onboarding_secret_withdrawn",
            format!("the onboarding secret no longer counts, because {why}; make a new one"),
        )
    }
}

impl From<CreateSecretError> for ServerError {
    fn from(error: CreateSecretError) -> Self {
        match error {
            CreateSecretError::DeviceCapExceeded { .. } => ServerError::Conflict(error.to_string()),
            CreateSecretError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict("concurrent enrollment secret conflict; retry".to_string())
            }
            CreateSecretError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<DeleteSecretError> for ServerError {
    fn from(error: DeleteSecretError) -> Self {
        match error {
            DeleteSecretError::NotFound => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<SetPortalError> for ServerError {
    fn from(error: SetPortalError) -> Self {
        match error {
            SetPortalError::ConfigMissing => ServerError::NotFound,
            SetPortalError::Unauthorized | SetPortalError::NotManagementNode => {
                ServerError::Forbidden
            }
            SetPortalError::PolicyChanged => ServerError::Conflict(error.to_string()),
            SetPortalError::InvalidFeatures { reason } => ServerError::BadRequestReason(reason),
            SetPortalError::StorageError(StorageError::TransactionConflict) => {
                ServerError::config_conflict()
            }
            SetPortalError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<PromoteNodeError> for ServerError {
    fn from(error: PromoteNodeError) -> Self {
        match error {
            PromoteNodeError::ConfigMissing | PromoteNodeError::NodeNotFound { .. } => {
                ServerError::NotFound
            }
            PromoteNodeError::NotManagementNode => ServerError::Forbidden,
            PromoteNodeError::Authorize(error) => error.into(),
            PromoteNodeError::NotRecorded => ServerError::Refused(
                StatusCode::FORBIDDEN,
                "promotion_not_recorded",
                "the permission was withdrawn during the promotion: the node may hold the realm key. \
                 This request did not record the promotion."
                    .to_string(),
            ),
            PromoteNodeError::NotServer => {
                ServerError::Conflict("only another server node can be promoted".to_string())
            }
            error @ PromoteNodeError::OwnerChange => ServerError::Conflict(error.to_string()),
            PromoteNodeError::Unreachable(_) | PromoteNodeError::Refused(_) => {
                ServerError::ServiceUnavailableReason(
                    "the node did not take the realm key; the realm is unchanged, retry".to_string(),
                )
            }
            PromoteNodeError::KeyUncertain(_) => ServerError::Refused(
                StatusCode::BAD_GATEWAY,
                "realm_key_uncertain",
                "the node's answer was lost, so it may already hold the realm key, which cannot be taken \
                 back; the realm configuration is unchanged, repeat the call to finish the promotion"
                    .to_string(),
            ),
            PromoteNodeError::Ensure(EnsureConfigError::DeletionPending) => {
                ServerError::Conflict("group deletion is pending; retry the promotion".to_string())
            }
            PromoteNodeError::Ensure(EnsureConfigError::StorageError(
                StorageError::TransactionConflict,
            )) => ServerError::Conflict("concurrent realm configuration update; retry".to_string()),
            PromoteNodeError::Ensure(EnsureConfigError::StorageError(error)) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<SetAdminError> for ServerError {
    fn from(error: SetAdminError) -> Self {
        match error {
            SetAdminError::InvalidUser => ServerError::BadRequest,
            SetAdminError::Unauthorized | SetAdminError::NotManagementNode => {
                ServerError::Forbidden
            }
            SetAdminError::DocumentMissing | SetAdminError::RoleMissing => ServerError::NotFound,
            SetAdminError::LastAdmin => ServerError::Conflict(error.to_string()),
            SetAdminError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict(
                    "concurrent realm authorization update conflict; retry".to_string(),
                )
            }
            SetAdminError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<WebhookError> for ServerError {
    fn from(error: WebhookError) -> Self {
        match error {
            WebhookError::InvalidUrl => ServerError::BadRequestReason(error.to_string()),
            WebhookError::Setting(error) => setting_error(error),
            WebhookError::Conversion(_) => ServerError::InternalError(error.into()),
        }
    }
}

pub fn setting_error(error: SettingError) -> ServerError {
    match error {
        SettingError::Config(_) => ServerError::ServiceUnavailableReason(error.to_string()),
        SettingError::Register(_) => ServerError::Conflict(error.to_string()),
        // The write is one local batch, so a failed one stored nothing.
        SettingError::Build(_) | SettingError::Storage(_) | SettingError::Io(_) => {
            ServerError::InternalError(error.into())
        }
    }
}

pub fn map_revocation(message: String) -> ServerError {
    match message == RevokeTokenError::CapacityReached.to_string() {
        true => ServerError::ServiceUnavailableReason("token_revocation_capacity_reached".into()),
        false => ServerError::InternalError(message.into()),
    }
}

/// A coordinated call that reached a node which does not coordinate merges.
pub fn not_coordinator(message: String) -> ServerError {
    ServerError::Refused(StatusCode::SERVICE_UNAVAILABLE, "not_coordinator", message)
}

pub fn refused(message: String) -> ServerError {
    ServerError::Refused(StatusCode::FORBIDDEN, "merge_refused", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_fenced_group() {
        let expected = ServerError::from(UpdateGroupError::PlacementFenced).status_code();
        assert_eq!(expected, StatusCode::CONFLICT);
        for error in [
            ServerError::from(AddUserError::PlacementFenced),
            ServerError::from(AddRoleError::PlacementFenced),
            ServerError::from(RemoveFromError::PlacementFenced),
        ] {
            assert_eq!(error.status_code(), expected);
        }
    }
}
