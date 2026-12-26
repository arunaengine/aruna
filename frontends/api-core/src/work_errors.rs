//! Maps the operation errors of the work routes to API errors, beside `ServerError`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::ServerError;
use aruna_core::errors::StorageError;
use aruna_core::structs::execution::job::input::CompositionError;
use aruna_core::structs::identity::group_delete::GroupWriteError;
use aruna_core::structs::synced_folder::SyncRefusal;
use aruna_ops_identity::document_repository::GetConfigError;
use aruna_ops_identity::realm::set_compute::SetComputeError;
use aruna_ops_work::assistant::ChatStoreError;
use aruna_ops_work::assistant::central::CentralStoreError;
use aruna_ops_work::assistant::provider::ProviderStoreError;
use aruna_ops_work::jobs::local_run::LocalExecutionError;
use aruna_ops_work::jobs::workflow::publish_run::PublishRunError;
use aruna_ops_work::plugins::artifacts::ArtifactError;
use aruna_ops_work::plugins::grants::GrantError;
use aruna_ops_work::plugins::install::InstallError;
use aruna_ops_work::plugins::publish::EntryError;
use aruna_ops_work::plugins::publish::PublishError;
use aruna_ops_work::plugins::records::RecordError;

impl From<CentralStoreError> for ServerError {
    fn from(error: CentralStoreError) -> Self {
        match error {
            CentralStoreError::Stale => {
                ServerError::Conflict("central assistant changed concurrently".to_string())
            }
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<ChatStoreError> for ServerError {
    fn from(error: ChatStoreError) -> Self {
        match error {
            ChatStoreError::NotFound => ServerError::NotFound,
            ChatStoreError::Deleted => ServerError::Gone("the chat was deleted".to_string()),
            ChatStoreError::Stale => {
                ServerError::Conflict("the chat changed in another browser".to_string())
            }
            ChatStoreError::StaleTurn { .. } => ServerError::Conflict(error.to_string()),
            ChatStoreError::Storage(StorageError::TransactionConflict) => {
                ServerError::Conflict("the chat is being written concurrently; retry".to_string())
            }
            ChatStoreError::TooLarge(cap) => ServerError::PayloadTooLarge(cap.to_string()),
            error => ServerError::InternalError(error.into()),
        }
    }
}

impl From<ProviderStoreError> for ServerError {
    fn from(error: ProviderStoreError) -> Self {
        match error {
            ProviderStoreError::NotFound => ServerError::NotFound,
            ProviderStoreError::IdCollision => {
                ServerError::Conflict("provider id collision".to_string())
            }
            ProviderStoreError::Stale => {
                ServerError::Conflict("provider changed concurrently".to_string())
            }
            error => ServerError::InternalError(error.into()),
        }
    }
}

/// Only a genuinely absent document is a 404; a storage or decode failure must
/// not read as "this realm has no configuration".
impl From<GetConfigError> for ServerError {
    fn from(error: GetConfigError) -> Self {
        match error {
            GetConfigError::DocumentNotFound => ServerError::NotFound,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<SetComputeError> for ServerError {
    fn from(error: SetComputeError) -> Self {
        use aruna_core::errors::StorageError;
        match error {
            SetComputeError::ConfigMissing => ServerError::NotFound,
            SetComputeError::Unauthorized | SetComputeError::NotManagementNode => {
                ServerError::Forbidden
            }
            SetComputeError::ComputeChanged => ServerError::Conflict(error.to_string()),
            SetComputeError::InvalidCompute { reason } => ServerError::BadRequestReason(reason),
            SetComputeError::StorageError(StorageError::TransactionConflict) => {
                ServerError::config_conflict()
            }
            SetComputeError::StorageError(error) => error.into(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<PublishRunError> for ServerError {
    fn from(error: PublishRunError) -> Self {
        match error {
            PublishRunError::NotFound => ServerError::NotFound,
            PublishRunError::NotFinished
            | PublishRunError::Collision(_)
            | PublishRunError::TargetChanged
            | PublishRunError::Refused {
                refusal: SyncRefusal::HeadChanged,
                ..
            } => ServerError::Conflict(error.to_string()),
            PublishRunError::NotRealmNode(_)
            | PublishRunError::Refused {
                refusal: SyncRefusal::NotFound | SyncRefusal::Invalid(_),
                ..
            } => ServerError::BadRequestReason(error.to_string()),
            PublishRunError::Refused {
                refusal: SyncRefusal::Unauthorized | SyncRefusal::Forbidden,
                ..
            } => ServerError::Forbidden,
            PublishRunError::Unreachable(_) => ServerError::BadGatewayReason(error.to_string()),
            PublishRunError::Refused {
                refusal: SyncRefusal::Unavailable | SyncRefusal::Coordinator(_),
                ..
            }
            | PublishRunError::Crate(_)
            | PublishRunError::Unavailable(_) => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
        }
    }
}

impl From<aruna_core::job_request::SubmitJobError> for ServerError {
    fn from(error: aruna_core::job_request::SubmitJobError) -> Self {
        use aruna_core::job_request::SubmitJobError;
        match error {
            SubmitJobError::JobPlanConflict { existing_job_id } => ServerError::JobPlanConflict(
                format!("idempotency key already bound to job {existing_job_id}"),
            ),
            SubmitJobError::ActiveJobLimit { limit } => {
                ServerError::Conflict(format!("active job limit of {limit} reached"))
            }
            SubmitJobError::InvalidWorkspace(reason) => ServerError::BadRequestMessage(reason),
            SubmitJobError::TooManyOutputs { limit } => {
                ServerError::BadRequestMessage(format!("a job may declare at most {limit} outputs"))
            }
            SubmitJobError::Composition(CompositionError::KeyConflict(key)) => {
                ServerError::Conflict(format!("composition key conflict on {key}"))
            }
            SubmitJobError::Composition(other) => ServerError::BadRequestMessage(other.to_string()),
            SubmitJobError::ClockHealth(_) => {
                ServerError::ServiceUnavailableReason("structured_id_clock_unhealthy".to_string())
            }
            SubmitJobError::PlacementUnavailable(_) => {
                ServerError::ServiceUnavailableReason("job_placement_unavailable".to_string())
            }
            SubmitJobError::QuotaDenied(denied) => ServerError::ComputeQuotaDenied(denied),
            SubmitJobError::AuthorityDenied
            | SubmitJobError::InputDenied(_)
            | SubmitJobError::OutputDenied(_)
            | SubmitJobError::RunsOff => ServerError::Forbidden,
            refused @ (SubmitJobError::SourceRunning
            | SubmitJobError::TableBucket(_)
            | SubmitJobError::GroupWrite(
                GroupWriteError::Frozen | GroupWriteError::Deleted,
            )) => ServerError::Conflict(refused.to_string()),
            moving @ SubmitJobError::RangeMoving(_) => {
                ServerError::ServiceUnavailableReason(moving.to_string())
            }
            SubmitJobError::Upload(error) => {
                use aruna_core::job_request::UploadClaimError;
                match error {
                    UploadClaimError::NotFound => ServerError::NotFound,
                    UploadClaimError::WrongOwner => ServerError::Forbidden,
                    UploadClaimError::Expired => ServerError::BadRequestReason(error.to_string()),
                    UploadClaimError::AlreadyClaimed => ServerError::Conflict(error.to_string()),
                    other => ServerError::InternalError(other.into()),
                }
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<LocalExecutionError> for ServerError {
    fn from(error: LocalExecutionError) -> Self {
        match error {
            LocalExecutionError::NotADevice => ServerError::BadRequestMessage(
                "target `local` is served by a user device only".to_string(),
            ),
            LocalExecutionError::NotOwner => ServerError::Forbidden,
            LocalExecutionError::Paused | LocalExecutionError::NoExecutor => {
                ServerError::Conflict(error.to_string())
            }
            LocalExecutionError::Unsupported(_)
            | LocalExecutionError::Refused(_)
            | LocalExecutionError::InputNotLocal { .. }
            | LocalExecutionError::InputRefused { .. } => {
                ServerError::BadRequestMessage(error.to_string())
            }
            LocalExecutionError::Unavailable(_) => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            LocalExecutionError::Submit(error) => ServerError::from(error),
        }
    }
}

impl From<InstallError> for ServerError {
    fn from(error: InstallError) -> Self {
        let message = error.to_string();
        match error {
            InstallError::Unauthorized | InstallError::NotHeld(_) => ServerError::Forbidden,
            InstallError::NotPublished | InstallError::NotFound => ServerError::NotFound,
            InstallError::Grant(GrantError::Unsupported(_))
            | InstallError::Grant(_)
            | InstallError::Setting(_)
            | InstallError::Binding(_) => ServerError::BadRequestReason(message),
            InstallError::Changed | InstallError::State(_) | InstallError::Step { .. } => {
                ServerError::Conflict(message)
            }
            InstallError::Record(RecordError::Unauthorized | RecordError::NotManagementNode) => {
                ServerError::Forbidden
            }
            InstallError::Record(
                RecordError::Stale(_)
                | RecordError::Retired
                | RecordError::Unproven
                | RecordError::StorageError(StorageError::TransactionConflict),
            ) => ServerError::Conflict(message),
            InstallError::Unavailable(_) => ServerError::ServiceUnavailableReason(message),
            InstallError::Manifest(_) | InstallError::Record(_) => {
                ServerError::InternalError(message.into())
            }
        }
    }
}

impl From<PublishError> for ServerError {
    fn from(error: PublishError) -> Self {
        match error {
            PublishError::TooLarge => ServerError::PayloadTooLarge(error.to_string()),
            PublishError::Invalid(_) => ServerError::BadRequestReason(error.to_string()),
            PublishError::Unauthorized | PublishError::NotManagementNode => ServerError::Forbidden,
            PublishError::VersionTaken(_) | PublishError::Entry(EntryError::VersionTaken(_)) => {
                ServerError::Conflict(error.to_string())
            }
            PublishError::Entry(EntryError::StorageError(StorageError::TransactionConflict)) => {
                ServerError::config_conflict()
            }
            PublishError::Entry(EntryError::Unauthorized | EntryError::NotManagementNode) => {
                ServerError::Forbidden
            }
            PublishError::TooFewCopies { .. }
            | PublishError::Entry(EntryError::TooFewCopies { .. })
            | PublishError::Artifact(ArtifactError::Busy)
            | PublishError::Unavailable(_) => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            PublishError::Artifact(ArtifactError::Unavailable(_)) => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}
