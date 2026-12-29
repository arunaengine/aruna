//! Maps the operation errors of the storage routes to API errors, beside `ServerError`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::ServerError;
use aruna_core::errors::BlobError;
use aruna_core::errors::SourceResolutionError;
use aruna_core::errors::StagingSourceError;
use aruna_core::errors::StorageError;
use aruna_core::structs::identity::group_delete::GroupWriteError;
use aruna_core::structs::placement::policy::PlacementPolicyError;
use aruna_core::structs::storage::distribution::request::PublishRefusal;
use aruna_core::structs::storage::routing::RoutingError;
use aruna_ops_data::connectors::create_connector::SourceConnectorError;
use aruna_ops_data::connectors::delete_connector::DeleteSourceError;
use aruna_ops_data::connectors::get_connector::GetSourceError;
use aruna_ops_data::connectors::replace_connector::ReplaceSourceError;
use aruna_ops_data::connectors::secret_config::HasConfigError;
use aruna_ops_data::replication::sync_relationship::SyncRelationshipError;
use aruna_ops_data::s3::bucket::placement::PutPlacementError;
use aruna_ops_data::s3::bucket::rename::RenameError;
use aruna_ops_data::s3::bucket::routing::PutRoutingError;
use aruna_ops_data::s3::imports::ImportRuleError;
use aruna_ops_data::s3::object::head_source::HeadSourceError;
use aruna_ops_data::s3::object::put::PutObjectError;
use aruna_ops_data::s3::object::reference::MaterializeReferenceError;
use aruna_ops_data::s3::policy::bulk::BulkError;
use aruna_ops_data::s3::policy::mutation::PolicyMutationError;
use aruna_ops_data::s3::policy::successor::SuccessorError;
use aruna_ops_data::s3::purge_fence::PurgeFenceError;
use aruna_ops_data::staging::list_source::ListStagingError;
use aruna_ops_data::staging::read_source::ReadSourceError;
use aruna_ops_data::staging::snapshot::MaterializeSnapshotError;
use aruna_ops_data::transfer::create::CreateError;
use aruna_ops_data::transfer::pinned::PinnedError;
use aruna_ops_data::transfer::rename::AuthorizedRenameError;
use aruna_ops_identity::forward::routing::HolderWriteError;
use aruna_ops_identity::groups::backends::create::CreateBackendError;
use aruna_ops_identity::groups::storage_routing::PutGroupError;
use aruna_ops_identity::placement::policy::create::CreatePolicyError;
use aruna_ops_identity::placement::policy::forward::PolicyForwardError;
use aruna_ops_identity::placement::policy::gate::PolicyGateError;
use aruna_ops_identity::placement::policy::read::ReadPolicyError;
use aruna_ops_identity::sync::sync_quarantine::QuarantineAdminError;

impl From<PolicyForwardError> for ServerError {
    fn from(error: PolicyForwardError) -> Self {
        match error {
            PolicyForwardError::Create(CreatePolicyError::Unauthorized) => ServerError::Forbidden,
            PolicyForwardError::Create(CreatePolicyError::Policy(
                PlacementPolicyError::PolicyIdReuse { .. },
            )) => ServerError::Conflict("policy id already carries another definition".to_string()),
            PolicyForwardError::Create(CreatePolicyError::Policy(reason)) => {
                ServerError::BadRequestReason(reason.to_string())
            }
            PolicyForwardError::Forward(HolderWriteError::Unauthorized) => {
                ServerError::Unauthorized
            }
            PolicyForwardError::Forward(HolderWriteError::Forbidden) => ServerError::Forbidden,
            other => ServerError::ServiceUnavailableReason(other.to_string()),
        }
    }
}

impl From<ReadPolicyError> for ServerError {
    fn from(error: ReadPolicyError) -> Self {
        match error {
            ReadPolicyError::NotFound { .. }
            | ReadPolicyError::DigestMismatch
            | ReadPolicyError::RealmMismatch => ServerError::NotFound,
            ReadPolicyError::Unavailable(_) | ReadPolicyError::PlacementUnavailable => {
                ServerError::ServiceUnavailableReason("placement_policy_unavailable".to_string())
            }
            ReadPolicyError::Authority(_) => {
                ServerError::ServiceUnavailableReason("placement_policy_unverified".to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<PutPlacementError> for ServerError {
    fn from(error: PutPlacementError) -> Self {
        match error {
            PutPlacementError::Unauthorized => ServerError::Forbidden,
            PutPlacementError::NoSuchBucket | PutPlacementError::GroupMismatch => {
                ServerError::NotFound
            }
            PutPlacementError::GenerationConflict { .. }
            | PutPlacementError::GenerationExhausted => ServerError::Conflict(error.to_string()),
            PutPlacementError::PolicyUnavailable { .. } => {
                ServerError::ServiceUnavailableReason("placement_policy_unavailable".to_string())
            }
            PutPlacementError::Policy(_) => policy_denied(),
            PutPlacementError::ForeignPolicy { .. } => foreign_policy(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<SuccessorError> for ServerError {
    fn from(error: SuccessorError) -> Self {
        match error {
            SuccessorError::HeadConflict { .. }
            | SuccessorError::BucketChanged
            | SuccessorError::DefaultChanged { .. }
            | SuccessorError::MutationConflict(_)
            | SuccessorError::VersionCollision(_)
            | SuccessorError::IntentConflict
            | SuccessorError::HeadDeleted => ServerError::Conflict(error.to_string()),
            SuccessorError::VersionMissing => ServerError::NotFound,
            SuccessorError::Policy(_) => policy_denied(),
            // The subject moved under the plan, so the evaluation it carries is
            // stale rather than wrong; nothing was written.
            SuccessorError::SubjectDrift => {
                ServerError::ServiceUnavailableReason("placement_subject_drift".to_string())
            }
            SuccessorError::Gate(error) => ServerError::from(error),
            SuccessorError::QuotaExceeded { .. } => ServerError::Refused(
                http::StatusCode::FORBIDDEN,
                "quota_exceeded",
                error.to_string(),
            ),
            SuccessorError::UsageRebuilding => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            SuccessorError::Distribution(error)
            | SuccessorError::Purge(PurgeFenceError::Distribution(error)) => {
                ServerError::from(error)
            }
            SuccessorError::Purge(error @ PurgeFenceError::Suspended) => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<PolicyGateError> for ServerError {
    fn from(error: PolicyGateError) -> Self {
        match error {
            PolicyGateError::ForeignPolicy { .. } => foreign_policy(),
            PolicyGateError::Denied { .. }
            | PolicyGateError::NoSubject
            | PolicyGateError::Invalid
            | PolicyGateError::Policy(_) => policy_denied(),
            PolicyGateError::Unavailable { .. }
            | PolicyGateError::Required { .. }
            | PolicyGateError::Drift
            | PolicyGateError::AdmissionStopped
            | PolicyGateError::Read(_) => {
                ServerError::ServiceUnavailableReason("placement_policy_unavailable".to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<PolicyMutationError> for ServerError {
    fn from(error: PolicyMutationError) -> Self {
        match error {
            PolicyMutationError::Unauthorized => ServerError::Forbidden,
            PolicyMutationError::PolicyUnavailable { .. } => {
                ServerError::ServiceUnavailableReason("placement_policy_unavailable".to_string())
            }
            PolicyMutationError::Successor(error) => ServerError::from(error),
            PolicyMutationError::ForeignPolicy { .. } => foreign_policy(),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<BulkError> for ServerError {
    fn from(error: BulkError) -> Self {
        match error {
            BulkError::Unauthorized => ServerError::Forbidden,
            BulkError::NoSuchBucket => ServerError::NotFound,
            BulkError::BucketChanged => ServerError::Conflict(error.to_string()),
            BulkError::ForeignPolicy { .. } => foreign_policy(),
            BulkError::Distribution(error) => ServerError::from(error),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<MaterializeSnapshotError> for ServerError {
    fn from(error: MaterializeSnapshotError) -> Self {
        match error {
            MaterializeSnapshotError::Read(error) => ServerError::from(error),
            MaterializeSnapshotError::Write(PutObjectError::QuotaExceeded { .. }) => {
                ServerError::Forbidden
            }
            MaterializeSnapshotError::Write(error) => put_server_error(error),
            MaterializeSnapshotError::Storage(error) => ServerError::InternalError(error.into()),
            MaterializeSnapshotError::Conversion(error) => ServerError::InternalError(error.into()),
            MaterializeSnapshotError::Routing(error) => ServerError::InternalError(error.into()),
            // A node revalidating its inventory admits nothing governed; the client
            // learns only that this node is busy, never which rule applies.
            MaterializeSnapshotError::Gate(_) => ServerError::ServiceUnavailable,
        }
    }
}

impl From<MaterializeReferenceError> for ServerError {
    fn from(error: MaterializeReferenceError) -> Self {
        match error {
            MaterializeReferenceError::Head(error) => ServerError::from(error),
            MaterializeReferenceError::Storage(error) => ServerError::InternalError(error.into()),
            MaterializeReferenceError::Conversion(error) => {
                ServerError::InternalError(error.into())
            }
            MaterializeReferenceError::Usage(error) => ServerError::InternalError(error.into()),
            // A policy error names the ids it conflicts on, which a client must
            // never learn: the refusal is reported without them.
            MaterializeReferenceError::Policy(_) => ServerError::Forbidden,
            MaterializeReferenceError::Purge(error @ PurgeFenceError::TableBucket) => {
                ServerError::Refused(
                    http::StatusCode::CONFLICT,
                    "table_bucket",
                    error.to_string(),
                )
            }
            MaterializeReferenceError::Purge(_) => ServerError::ServiceUnavailable,
            MaterializeReferenceError::Distribution(error) => ServerError::from(error),
            MaterializeReferenceError::PreconditionFailed => {
                ServerError::PreconditionFailed("destination object already exists".to_string())
            }
        }
    }
}

impl From<HeadSourceError> for ServerError {
    fn from(error: HeadSourceError) -> Self {
        match error {
            HeadSourceError::Resolve(error) => ServerError::from(error),
            HeadSourceError::Staging(error) => ServerError::from(error),
            _ => ServerError::InternalError(error.into()),
        }
    }
}

impl From<ReadSourceError> for ServerError {
    fn from(error: ReadSourceError) -> Self {
        match error {
            ReadSourceError::Resolve(error) => ServerError::from(error),
            ReadSourceError::Staging(error) => ServerError::from(error),
            _ => ServerError::InternalError(error.into()),
        }
    }
}

impl From<SourceResolutionError> for ServerError {
    fn from(error: SourceResolutionError) -> Self {
        match error {
            SourceResolutionError::NotFound => ServerError::NotFound,
            SourceResolutionError::InvalidSourcePath
            | SourceResolutionError::UnsupportedConnectorKind(_) => ServerError::BadRequest,
            _ => ServerError::InternalError(error.into()),
        }
    }
}

impl From<StagingSourceError> for ServerError {
    fn from(error: StagingSourceError) -> Self {
        match error {
            StagingSourceError::NotFound => ServerError::NotFound,
            _ => ServerError::BadGateway,
        }
    }
}

impl From<ListStagingError> for ServerError {
    fn from(error: ListStagingError) -> Self {
        match error {
            ListStagingError::Resolve(error) => ServerError::from(error),
            ListStagingError::Staging(error) => ServerError::from(error),
            _ => ServerError::InternalError(error.into()),
        }
    }
}

impl From<HasConfigError> for ServerError {
    fn from(error: HasConfigError) -> Self {
        ServerError::InternalError(error.into())
    }
}

impl From<SourceConnectorError> for ServerError {
    fn from(error: SourceConnectorError) -> Self {
        match error {
            SourceConnectorError::ValidationError(_) => ServerError::BadRequest,
            SourceConnectorError::IdTaken => ServerError::Conflict(error.to_string()),
            _ => ServerError::InternalError(error.into()),
        }
    }
}

impl From<aruna_ops_data::connectors::get_connector::GetSourceError> for ServerError {
    fn from(error: aruna_ops_data::connectors::get_connector::GetSourceError) -> Self {
        match error {
            GetSourceError::NotFound => ServerError::NotFound,
            GetSourceError::StorageError(_) | GetSourceError::ConversionError(_) => {
                ServerError::InternalError(error.into())
            }
        }
    }
}

impl From<ReplaceSourceError> for ServerError {
    fn from(error: ReplaceSourceError) -> Self {
        match error {
            ReplaceSourceError::ValidationError(_) => ServerError::BadRequest,
            ReplaceSourceError::NotFound => ServerError::NotFound,
            ReplaceSourceError::ReferencedObjectVersion => ServerError::Conflict(error.to_string()),
            ReplaceSourceError::ReferencesPending => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            _ => ServerError::InternalError(error.into()),
        }
    }
}

impl From<DeleteSourceError> for ServerError {
    fn from(error: DeleteSourceError) -> Self {
        match error {
            DeleteSourceError::NotFound => ServerError::NotFound,
            DeleteSourceError::ReferencedObjectVersion => ServerError::Conflict(error.to_string()),
            DeleteSourceError::ReferencesPending => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            _ => ServerError::InternalError(error.into()),
        }
    }
}

impl From<CreateError> for ServerError {
    fn from(error: CreateError) -> Self {
        match error {
            CreateError::Invalid(message) => ServerError::BadRequestMessage(message),
            CreateError::Distribution(error) => ServerError::BadRequestMessage(error.to_string()),
            CreateError::Publish(PublishRefusal::Unauthorized) => ServerError::Unauthorized,
            CreateError::Publish(PublishRefusal::Forbidden) => ServerError::Forbidden,
            CreateError::Publish(refusal @ PublishRefusal::Unavailable(_)) => {
                ServerError::ServiceUnavailableReason(refusal.to_string())
            }
            CreateError::Publish(refusal) => ServerError::Conflict(refusal.to_string()),
            CreateError::UnknownSet(_) => ServerError::NotFound,
            CreateError::Conflicted => ServerError::Conflict(error.to_string()),
            CreateError::Status(error) => ServerError::InternalError(error.into()),
            CreateError::Blocked(message) => ServerError::ServiceUnavailableReason(message),
        }
    }
}

impl From<CreateBackendError> for ServerError {
    fn from(error: CreateBackendError) -> Self {
        match error {
            CreateBackendError::NotFound => ServerError::NotFound,
            CreateBackendError::Unauthorized => ServerError::Forbidden,
            CreateBackendError::GroupWrite(
                error @ (GroupWriteError::Frozen | GroupWriteError::Deleted),
            ) => ServerError::Conflict(error.to_string()),
            CreateBackendError::Taken => ServerError::Conflict(error.to_string()),
            CreateBackendError::Invalid(error) => ServerError::BadRequestMessage(error.to_string()),
            CreateBackendError::Unreachable(error) => {
                ServerError::BadRequestMessage(error.reason())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<ImportRuleError> for ServerError {
    fn from(error: ImportRuleError) -> Self {
        match error {
            ImportRuleError::Invalid(message) => ServerError::BadRequestMessage(message),
            ImportRuleError::Conflict(message) => ServerError::Conflict(message),
            ImportRuleError::GroupWrite(error) => ServerError::Conflict(error.to_string()),
            ImportRuleError::NotFound => ServerError::NotFound,
            ImportRuleError::Forbidden => ServerError::Forbidden,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<RenameError> for ServerError {
    fn from(error: RenameError) -> Self {
        match error {
            RenameError::Invalid(message) => ServerError::BadRequestMessage(message),
            RenameError::Conflict(message) => ServerError::Conflict(message),
            RenameError::NotFound => ServerError::NotFound,
            RenameError::Forbidden => ServerError::Forbidden,
            RenameError::Storage(StorageError::TransactionConflict) => {
                ServerError::Conflict("the bucket changed during the rename; try again".to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<AuthorizedRenameError> for ServerError {
    fn from(error: AuthorizedRenameError) -> Self {
        match error {
            AuthorizedRenameError::Rename(error) => error.into(),
            AuthorizedRenameError::Pinned(error @ PinnedError::Unchecked(_)) => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            AuthorizedRenameError::Pinned(error) => ServerError::Conflict(error.to_string()),
        }
    }
}

impl From<PutGroupError> for ServerError {
    fn from(error: PutGroupError) -> Self {
        match error {
            PutGroupError::InvalidTarget(reason) => {
                ServerError::BadRequestReason(reason.to_string())
            }
            PutGroupError::Invalid(message) => ServerError::BadRequestMessage(message),
            PutGroupError::Unusable(error) => ServerError::BadRequestMessage(error.reason()),
            PutGroupError::Conflict(message) => ServerError::Conflict(message),
            PutGroupError::Unauthorized => ServerError::Forbidden,
            PutGroupError::GroupWrite(error) => ServerError::Conflict(error.to_string()),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<PutRoutingError> for ServerError {
    fn from(error: PutRoutingError) -> Self {
        match error {
            PutRoutingError::NoSuchBucket | PutRoutingError::GroupMismatch => ServerError::NotFound,
            PutRoutingError::InvalidRules(reason) => {
                ServerError::BadRequestReason(reason.to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<SyncRelationshipError> for ServerError {
    fn from(error: SyncRelationshipError) -> Self {
        match error {
            SyncRelationshipError::Duplicate | SyncRelationshipError::Distributed => {
                ServerError::Conflict(error.to_string())
            }
            // The target's answer was lost and repair rolls the mirror back; the caller may retry.
            SyncRelationshipError::RolledBack => ServerError::BadGatewayReason(
                "the target did not confirm the mirror and it was rolled back".to_string(),
            ),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<QuarantineAdminError> for ServerError {
    fn from(error: QuarantineAdminError) -> Self {
        match error {
            QuarantineAdminError::Storage(error) => ServerError::InternalError(error.into()),
            QuarantineAdminError::Conversion(error) => ServerError::InternalError(error.into()),
            QuarantineAdminError::Io(_) => ServerError::ServiceUnavailable,
        }
    }
}

/// The answer to a refused object write over REST and MCP.
pub fn put_server_error(error: PutObjectError) -> ServerError {
    match error {
        error @ (PutObjectError::MissingBody
        | PutObjectError::IncompleteBody
        | PutObjectError::MissingExpectedChecksum(_)
        | PutObjectError::ChecksumMismatch(_)
        | PutObjectError::Unmapped) => ServerError::BadRequestReason(error.to_string()),
        error @ PutObjectError::QuotaExceeded { .. } => ServerError::Conflict(error.to_string()),
        // Visitors of a share get this answer too, so it does not name the backend.
        PutObjectError::RoutingFailed(RoutingError::BackendFull(_)) => {
            ServerError::Conflict("the storage for this file has reached its quota".to_string())
        }
        error @ PutObjectError::UsageRebuilding => {
            ServerError::ServiceUnavailableReason(error.to_string())
        }
        PutObjectError::Distribution(error)
        | PutObjectError::PurgeFence(PurgeFenceError::Distribution(error)) => {
            ServerError::from(error)
        }
        PutObjectError::PolicyGate(error) => ServerError::from(error),
        PutObjectError::PurgeFence(error @ PurgeFenceError::Suspended) => {
            ServerError::ServiceUnavailableReason(error.to_string())
        }
        PutObjectError::BlobWriteFailed(error @ BlobError::PathTaken) => {
            ServerError::ServiceUnavailableReason(error.to_string())
        }
        PutObjectError::BlobWriteFailed(error @ BlobError::KeyTooLong) => {
            ServerError::BadRequestReason(error.to_string())
        }
        PutObjectError::InvalidOperationState => {
            ServerError::InternalError("invalid object write state".to_string().into())
        }
        PutObjectError::NoTransactionFound => {
            ServerError::InternalError("object write transaction is missing".to_string().into())
        }
        PutObjectError::MissingOutput => {
            ServerError::InternalError("object write output is missing".to_string().into())
        }
        PutObjectError::MissingHash(hash) => {
            ServerError::InternalError(format!("object hash is missing: {hash}").into())
        }
        PutObjectError::InvalidPreassignedVersion => {
            ServerError::InternalError("invalid object version".to_string().into())
        }
        PutObjectError::ObjectExists | PutObjectError::SameObject(_) => ServerError::Refused(
            http::StatusCode::CONFLICT,
            "name_taken",
            "another file took this name during the upload; upload again".to_string(),
        ),
        PutObjectError::PreconditionFailed => ServerError::PreconditionFailed(
            "object ETag did not match If-Match precondition".to_string(),
        ),
        PutObjectError::PutObjectFailed => {
            ServerError::InternalError("object write failed".to_string().into())
        }
        error @ (PutObjectError::HeadChanged | PutObjectError::FenceTaken) => {
            ServerError::Conflict(error.to_string())
        }
        PutObjectError::PurgeFence(PurgeFenceError::TableBucket) => ServerError::Forbidden,
        error @ (PutObjectError::StorageError(_)
        | PutObjectError::WriteFailed(_)
        | PutObjectError::BlobWriteFailed(_)
        | PutObjectError::ConversionError(_)
        | PutObjectError::UsageUpdateError(_)
        | PutObjectError::QuotaGateError(_)
        | PutObjectError::RoutingFailed(_)
        | PutObjectError::BackendFenceError(_)
        | PutObjectError::ManagedCopyError(_)
        | PutObjectError::PolicyError(_)
        | PutObjectError::PurgeFence(_)
        | PutObjectError::ImportRemoved
        | PutObjectError::VersionExists
        | PutObjectError::HistoryDeleted) => ServerError::InternalError(error.into()),
    }
}

/// A refusal never names a policy, a ref or a node; only its retryability is
/// disclosed.
pub fn policy_denied() -> ServerError {
    ServerError::BadRequestReason("placement_policy_denied".to_string())
}

/// A group-owned rule governs only its owner's buckets. The reason is readable
/// because the caller supplied the reference or already reads the default.
pub fn foreign_policy() -> ServerError {
    ServerError::BadRequestReason(
        "a placement policy owned by another group cannot govern this bucket".to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_ops_data::distribution::guard::GuardError;

    // A link into a table bucket is refused with the code of the other routes.
    #[test]
    fn names_table_bucket() {
        let refused = MaterializeReferenceError::Purge(PurgeFenceError::TableBucket);
        let answer = ServerError::from(refused);
        assert!(
            matches!(
                answer,
                ServerError::Refused(http::StatusCode::CONFLICT, "table_bucket", _)
            ),
            "{answer:?}"
        );
        let suspended = MaterializeReferenceError::Purge(PurgeFenceError::Suspended);
        assert_eq!(ServerError::from(suspended).status_code(), 503);
    }

    // A full quota is not a changed file: portals answer a 409 here with "reopen and choose again".
    #[test]
    fn maps_successor_refusals() {
        let quota = ServerError::from(SuccessorError::QuotaExceeded { limit: 1, usage: 2 });
        assert_eq!(quota.status_code(), 403);
        assert!(quota.public_message().contains("2 bytes would exceed"));
        let moved = GuardError::RecordMissing(ulid::Ulid::from_bytes([3; 16]));
        for error in [
            SuccessorError::Purge(PurgeFenceError::Suspended),
            SuccessorError::Purge(PurgeFenceError::Distribution(moved)),
            SuccessorError::Distribution(GuardError::Unreadable("busy".to_string())),
            SuccessorError::UsageRebuilding,
        ] {
            let answer = ServerError::from(error);
            assert_eq!(answer.status_code(), 503, "{answer:?}");
        }
    }
}
