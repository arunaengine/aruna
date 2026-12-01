//! Maps operation errors onto S3 error codes, messages and HTTP statuses.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::s3::checksum::checksum_mismatch_error;
use aruna_core::bucket_read::GetBucketError;
use aruna_core::errors::{
    BlobError, ConversionError, SourceResolutionError, StagingSourceError, StorageError,
};
use aruna_core::managed_copy::ManagedCopyError;
use aruna_core::structs::storage::abe::AbeError;
use aruna_core::structs::storage::distribution::route::RouteError;
use aruna_core::structs::storage::encryption::BucketKeyError;
use aruna_core::structs::storage::routing::RoutingError;
use aruna_ops_data::distribution::guard::GuardError;
use aruna_ops_data::distribution::inventory::InventoryError;
use aruna_ops_data::s3::bucket::cors::{DeleteCorsError, GetCorsError, PutCorsError};
use aruna_ops_data::s3::bucket::create::CreateBucketError;
use aruna_ops_data::s3::bucket::delete::DeleteBucketError;
use aruna_ops_data::s3::bucket::list::ListBucketsError;
use aruna_ops_data::s3::imports::ImportRuleError;
use aruna_ops_data::s3::multipart::abort::AbortUploadError;
use aruna_ops_data::s3::multipart::complete::CompleteUploadError;
use aruna_ops_data::s3::multipart::create::CreateMultipartError;
use aruna_ops_data::s3::multipart::part_upload::UploadPartError;
use aruna_ops_data::s3::multipart::parts::ListPartsError;
use aruna_ops_data::s3::multipart::uploads::ListUploadsError;
use aruna_ops_data::s3::object::attributes::GetAttributesError;
use aruna_ops_data::s3::object::delete::DeleteObjectError;
use aruna_ops_data::s3::object::get::GetObjectError;
use aruna_ops_data::s3::object::head::HeadObjectError;
use aruna_ops_data::s3::object::head_source::HeadSourceError;
use aruna_ops_data::s3::object::list::ListBucketError;
use aruna_ops_data::s3::object::put::PutObjectError;
use aruna_ops_data::s3::object::reference::MaterializeReferenceError;
use aruna_ops_data::s3::object::versions::ListVersionsError;
use aruna_ops_data::s3::purge_fence::PurgeFenceError;
use aruna_ops_data::s3::usage::UsageUpdateError;
use aruna_ops_data::transfer::copy::CopyObjectError;
use aruna_ops_data::transfer::part_copy::PartCopyError;
use aruna_ops_identity::groups::routing::RoutingInputsError;
use aruna_ops_identity::placement::policy::gate::{GateContextError, PolicyGateError};
use s3s::{S3Error, S3ErrorCode, s3_error};
use std::fmt::Display;
use tracing::warn;

fn internal_error<E: Display>(err: E) -> S3Error {
    s3_error!(InternalError, "{}", err)
}

/// A group storage quota rejection. S3 has no standard quota code, so we return a
/// custom `QuotaExceeded` code with an explicit 403 status, matching the
/// convention used by S3-compatible object stores.
fn quota_exceeded_error(limit: u64, usage: u64) -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("QuotaExceeded".into()),
        format!("Group storage quota exceeded: {usage} bytes would exceed limit of {limit} bytes"),
    );
    error.set_status_code(http::StatusCode::FORBIDDEN);
    error
}

/// A write for a group with a quota while this node rebuilds its usage counters: retryable.
fn usage_rebuilding_error() -> S3Error {
    s3_error!(SlowDown, "Usage counters are being rebuilt; retry later")
}

/// Response header that tells a locked bucket apart from other `AccessDenied` refusals.
pub(crate) const LOCKED_HEADER: &str = "x-aruna-bucket-locked";

/// Plaintext of a locked encrypted bucket: 403 `AccessDenied` with the locked header.
pub(crate) fn bucket_locked_error() -> S3Error {
    let mut error = S3Error::with_message(S3ErrorCode::AccessDenied, "Bucket is locked");
    error.set_status_code(http::StatusCode::FORBIDDEN);
    let mut headers = http::HeaderMap::new();
    headers.insert(LOCKED_HEADER, http::HeaderValue::from_static("true"));
    error.set_headers(headers);
    error
}

/// A reference binding at its automatic advance cap. S3 has no standard code
/// for it, so we return a custom code with an explicit 409 and the remedy.
fn reference_exhausted_error() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("ReferenceAdvanceExhausted".into()),
        "The reference binding reached its automatic advance limit; rebind it with an explicit write.".to_string(),
    );
    error.set_status_code(http::StatusCode::CONFLICT);
    error
}

/// A placement-policy refusal. The response never names a policy, a ref, or a
/// node: a public caller must not learn the residency rule from a refusal.
fn placement_denied_error(action: &str) -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("PlacementPolicyDenied".into()),
        format!("{action} is not permitted for this object on this node."),
    );
    error.set_status_code(http::StatusCode::FORBIDDEN);
    error
}

/// A governed copy this node cannot currently answer for. Retryable and equally
/// non-disclosing: an unregistered, quarantined and blocked copy look alike.
fn placement_unavailable_error() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("PlacementUnavailable".into()),
        "The requested object is not currently available from this node.".to_string(),
    );
    error.set_status_code(http::StatusCode::SERVICE_UNAVAILABLE);
    error
}

/// A write a table bucket's layout or incarnation does not admit.
fn table_refusal() -> S3Error {
    s3_error!(AccessDenied, "This table bucket takes no such write")
}

fn purge_progress_error() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("PurgeInProgress".into()),
        "Writes to this object scope are temporarily suspended while a permanent purge is in progress; retry later."
            .to_string(),
    );
    error.set_status_code(http::StatusCode::SERVICE_UNAVAILABLE);
    error
}

/// A distributed bucket refusal under a stable code; 503 when a retry may succeed.
fn distributed_error(code: &'static str, message: String, retry: bool) -> S3Error {
    let mut error = S3Error::with_message(S3ErrorCode::Custom(code.into()), message);
    error.set_status_code(match retry {
        true => http::StatusCode::SERVICE_UNAVAILABLE,
        false => http::StatusCode::CONFLICT,
    });
    error
}

/// A write this member of a distributed bucket may not take now, with the reason as hint.
pub(crate) fn guard_error(error: &GuardError) -> S3Error {
    let message = error.to_string();
    match error {
        GuardError::NotCoordinator { .. } => distributed_error("WrongCoordinator", message, true),
        GuardError::RecordMissing(_)
        | GuardError::Unreadable(_)
        | GuardError::Route(
            RouteError::Pending(_) | RouteError::Moving(_) | RouteError::StaleRange(_),
        ) => distributed_error("DistributedBucketUnavailable", message, true),
        GuardError::Route(
            RouteError::Deleting(_) | RouteError::NotMember(_) | RouteError::NoRange(_),
        )
        | GuardError::Unbound(_) => distributed_error("InvalidBucketState", message, false),
        GuardError::Conversion(_) => internal_error(error),
    }
}

/// Inventory refusals of a distributed bucket are retryable; anything else is an accounting
/// fault.
fn usage_update_error(error: &UsageUpdateError) -> S3Error {
    let UsageUpdateError::Inventory(inventory) = error else {
        return usage_accounting_error();
    };
    inventory_error(inventory)
}

/// The retryable inventory refusals of a distributed bucket; other inventory faults are an
/// accounting failure.
fn inventory_error(inventory: &InventoryError) -> S3Error {
    let message = match inventory {
        InventoryError::RangeMissing { .. } => {
            "This node holds no open range of the distributed bucket for the key yet; retry later."
        }
        InventoryError::RangeRetired(_) => "The key's range was just split; retry the request.",
        InventoryError::Collision(_) => "The new version id was already taken; retry the request.",
        InventoryError::Storage(StorageError::TransactionConflict) => {
            "The key's range changed during the request; retry it."
        }
        _ => return usage_accounting_error(),
    };
    distributed_error("DistributedBucketUnavailable", message.to_string(), true)
}

/// A usage accounting failure. Decrements saturate, so only a real accounting
/// fault reaches here; the caller gets one stable code instead of a Rust error.
fn usage_accounting_error() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("UsageAccountingFailed".into()),
        "The request was not applied because this node could not update its usage counters."
            .to_string(),
    );
    error.set_status_code(http::StatusCode::INTERNAL_SERVER_ERROR);
    error
}

/// One stable mapping for every managed-copy outcome, so a caller cannot tell
/// an absent registration from a quarantined or blocked one.
fn managed_copy_error(error: &ManagedCopyError) -> S3Error {
    match error {
        ManagedCopyError::Unregistered
        | ManagedCopyError::NotServeable(_)
        | ManagedCopyError::Mismatched
        | ManagedCopyError::NoSubject
        | ManagedCopyError::ServingBlocked => placement_unavailable_error(),
        other => internal_error(other),
    }
}

/// A denial and an unresolved rule map apart only by retryability; neither
/// discloses which policy decided.
fn policy_gate_error(error: &PolicyGateError, action: &str) -> S3Error {
    match error {
        PolicyGateError::Denied { .. }
        | PolicyGateError::ForeignPolicy { .. }
        | PolicyGateError::NoSubject => placement_denied_error(action),
        PolicyGateError::Unavailable { .. }
        | PolicyGateError::Required { .. }
        | PolicyGateError::Drift
        | PolicyGateError::AdmissionStopped
        | PolicyGateError::Read(_) => placement_unavailable_error(),
        PolicyGateError::Invalid | PolicyGateError::Policy(_) => placement_denied_error(action),
        PolicyGateError::InvalidEvent | PolicyGateError::Conversion(_) => internal_error(error),
    }
}

/// A bucket key that is locked or does not open answers as the read paths do; an encryption
/// change during the request is a conflict, as `PutBucketEncryption` reports it.
fn bucket_key_error(error: &BucketKeyError) -> S3Error {
    match error {
        BucketKeyError::Locked(_) => bucket_locked_error(),
        BucketKeyError::InvalidToken => s3_error!(
            InvalidToken,
            "The security token does not open the bucket key"
        ),
        BucketKeyError::StaleGeneration { .. } => s3_error!(
            OperationAborted,
            "The bucket encryption changed during the request"
        ),
        other => internal_error(other),
    }
}

/// A reference source that cannot be headed answers as `HeadObject` does.
fn head_source_error(error: HeadSourceError) -> S3Error {
    match error {
        HeadSourceError::Resolve(error) => source_resolution_error(error),
        HeadSourceError::Staging(error) => staging_source_error(error),
        err => internal_error(err),
    }
}

/// A reference source that cannot be resolved now is a retryable 503.
fn source_resolution_error(error: SourceResolutionError) -> S3Error {
    match error {
        SourceResolutionError::ResolveFailed | SourceResolutionError::NotFound => s3_error!(
            ServiceUnavailable,
            "Reference source is currently unavailable"
        ),
        err => internal_error(err),
    }
}

/// A lost reference source is 404, a refused one 403, and any other failure a retryable 503.
fn staging_source_error(error: StagingSourceError) -> S3Error {
    match error {
        StagingSourceError::NotFound => {
            s3_error!(NoSuchKey, "The referenced source object does not exist.")
        }
        StagingSourceError::AccessDenied => {
            s3_error!(AccessDenied, "Access to the referenced source was denied.")
        }
        err => s3_error!(ServiceUnavailable, "{}", err),
    }
}

/// A named backend that has reached its operator quota. Refusing loudly beats
/// hiding exhaustion by writing somewhere the rule did not name.
fn backend_full_error(backend: &str) -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("QuotaExceeded".into()),
        format!("Storage backend {backend} has reached its quota"),
    );
    error.set_status_code(http::StatusCode::FORBIDDEN);
    error
}

/// A write whose routing inputs could not be read is refused: landing it on the
/// node default would permanently record the wrong backend.
pub(crate) fn routing_inputs_error(error: RoutingInputsError) -> S3Error {
    warn!(error = %error, "Refusing write with unreadable routing inputs");
    s3_error!(InternalError, "Storage routing inputs are unavailable")
}

/// A destination gate that could not be built at all. An admission stop is not
/// one: `policy_gate_error` reports that, and only for a write carrying refs.
pub(crate) fn gate_context_error(error: GateContextError) -> S3Error {
    warn!(error = %error, "Refusing write with unreadable routing inputs");
    s3_error!(InternalError, "Storage routing inputs are unavailable")
}

fn missing_upload_error() -> S3Error {
    s3_error!(NoSuchUpload, "The specified upload does not exist.")
}

/// A completion already owns the upload. It must never read as `NoSuchUpload`:
/// the upload exists and the same request succeeds once the holder is done.
fn completion_lease_error() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::OperationAborted,
        "The upload is being completed, retry shortly.".to_string(),
    );
    error.set_status_code(http::StatusCode::CONFLICT);
    error
}

/// Another upload created the same new file of a linked folder first; a retry stores this
/// one next to it.
fn path_taken_error() -> S3Error {
    s3_error!(
        ServiceUnavailable,
        "Another upload created this file first, retry the request."
    )
}

fn long_key_error() -> S3Error {
    s3_error!(
        KeyTooLongError,
        "The path is too long for the group's storage: keys there are at most 1024 bytes."
    )
}

fn incomplete_body_error() -> S3Error {
    s3_error!(
        IncompleteBody,
        "You did not provide the number of bytes specified by the Content-Length HTTP header."
    )
}

fn missing_key_error() -> S3Error {
    s3_error!(NoSuchKey, "The specified key does not exist.")
}

fn missing_version_error() -> S3Error {
    s3_error!(NoSuchVersion, "The specified version does not exist.")
}

fn delete_marker_error() -> S3Error {
    s3_error!(
        MethodNotAllowed,
        "The specified version is a delete marker."
    )
}

fn missing_bucket_error() -> S3Error {
    s3_error!(NoSuchBucket, "The specified bucket does not exist.")
}

fn existing_bucket_error() -> S3Error {
    s3_error!(BucketAlreadyExists, "Bucket already exists")
}

fn nonempty_bucket_error() -> S3Error {
    s3_error!(
        BucketNotEmpty,
        "The bucket you tried to delete is not empty."
    )
}

fn missing_cors_error() -> S3Error {
    s3_error!(NoSuchCORSConfiguration, "CORS configuration not found")
}

fn checksum_mismatch_logged(algorithm: &'static str, operation: &'static str) -> S3Error {
    warn!(algorithm, "Checksum mismatch during {}", operation);
    checksum_mismatch_error()
}

fn missing_checksum_error(algorithm: &'static str, operation: &'static str) -> S3Error {
    warn!(algorithm, "Missing checksum during {}", operation);
    s3_error!(InternalError, "Missing stored checksum")
}

/// A rejected body stream (trailer checksum mismatch or interrupted upload)
/// must surface as a client error so SDKs do not retry it as a server fault.
fn write_failed_error(message: &str, operation: &'static str) -> S3Error {
    warn!(message, "Blob write failed during {}", operation);
    checksum_mismatch_error()
}

/// Names the failed step without backend paths; the parts stay, so the client may retry.
fn compose_failed_error(error: &dyn Display, reading: bool) -> S3Error {
    warn!(%error, "Assembling a multipart object failed");
    let step = if reading {
        "reading a stored part"
    } else {
        "writing the assembled object"
    };
    s3_error!(
        InternalError,
        "The storage backend failed while {step}. The uploaded parts are kept, so the completion can be retried."
    )
}

fn part_store_error(error: &dyn Display) -> S3Error {
    warn!(%error, "Storing a multipart part failed");
    s3_error!(
        InternalError,
        "The storage backend failed to store this part. The part can be uploaded again."
    )
}

pub(crate) trait IntoS3Error {
    fn into_s3_error(self) -> S3Error;
}

impl IntoS3Error for CreateBucketError {
    fn into_s3_error(self) -> S3Error {
        match self {
            CreateBucketError::BucketAlreadyExists => existing_bucket_error(),
            CreateBucketError::ProviderBucket(ImportRuleError::Invalid(reason)) => {
                s3_error!(
                    InvalidRequest,
                    "The provider bucket was not linked: {reason}"
                )
            }
            CreateBucketError::ProviderBucket(ImportRuleError::Conflict(reason)) => {
                s3_error!(
                    OperationAborted,
                    "The provider bucket was not linked: {reason}"
                )
            }
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for ListBucketsError {
    fn into_s3_error(self) -> S3Error {
        internal_error(self)
    }
}

impl IntoS3Error for ListBucketError {
    fn into_s3_error(self) -> S3Error {
        internal_error(self)
    }
}

impl IntoS3Error for ListPartsError {
    fn into_s3_error(self) -> S3Error {
        match self {
            ListPartsError::NoSuchUpload
            | ListPartsError::UploadTargetMismatch
            | ListPartsError::UploadNotOpen => missing_upload_error(),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for ListUploadsError {
    fn into_s3_error(self) -> S3Error {
        internal_error(self)
    }
}

impl IntoS3Error for ListVersionsError {
    fn into_s3_error(self) -> S3Error {
        internal_error(self)
    }
}

impl IntoS3Error for PutObjectError {
    fn into_s3_error(self) -> S3Error {
        match self {
            error @ PutObjectError::Unmapped => s3_error!(InvalidArgument, "{error}"),
            PutObjectError::ChecksumMismatch(algorithm) => {
                checksum_mismatch_logged(algorithm, "PutObject")
            }
            PutObjectError::MissingExpectedChecksum(algorithm) => {
                missing_checksum_error(algorithm, "PutObject")
            }
            PutObjectError::QuotaExceeded { limit, usage } => quota_exceeded_error(limit, usage),
            PutObjectError::UsageRebuilding => usage_rebuilding_error(),
            PutObjectError::RoutingFailed(RoutingError::BackendFull(backend)) => {
                backend_full_error(&backend.to_string())
            }
            PutObjectError::IncompleteBody => incomplete_body_error(),
            PutObjectError::WriteFailed(message) => write_failed_error(&message, "PutObject"),
            PutObjectError::PolicyGate(ref error) => policy_gate_error(error, "PutObject"),
            PutObjectError::ManagedCopyError(ref error) => managed_copy_error(error),
            PutObjectError::PurgeFence(PurgeFenceError::Suspended) => purge_progress_error(),
            PutObjectError::PurgeFence(PurgeFenceError::TableBucket) => table_refusal(),
            PutObjectError::PurgeFence(PurgeFenceError::Distribution(ref error)) => {
                guard_error(error)
            }
            PutObjectError::UsageUpdateError(ref error) => usage_update_error(error),
            PutObjectError::Distribution(ref error) => guard_error(error),
            PutObjectError::BlobWriteFailed(BlobError::PathTaken) => path_taken_error(),
            PutObjectError::BlobWriteFailed(BlobError::KeyTooLong) => long_key_error(),
            PutObjectError::ObjectExists => s3_error!(
                PreconditionFailed,
                "An object exists at this key; If-None-Match: * allows only a new key"
            ),
            PutObjectError::PreconditionFailed => s3_error!(
                PreconditionFailed,
                "At least one of the pre-conditions you specified did not hold"
            ),
            PutObjectError::HeadChanged => s3_error!(
                PreconditionFailed,
                "The key's current version changed or the key is not new"
            ),
            PutObjectError::FenceTaken => s3_error!(
                PreconditionFailed,
                "The write's condition no longer holds; the result expired or was taken"
            ),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for CreateMultipartError {
    fn into_s3_error(self) -> S3Error {
        match self {
            error @ CreateMultipartError::Unmapped => s3_error!(InvalidArgument, "{error}"),
            CreateMultipartError::RoutingFailed(RoutingError::BackendFull(backend)) => {
                backend_full_error(&backend.to_string())
            }
            CreateMultipartError::PurgeFence(PurgeFenceError::Suspended) => purge_progress_error(),
            CreateMultipartError::PurgeFence(PurgeFenceError::Distribution(ref error)) => {
                guard_error(error)
            }
            CreateMultipartError::Distribution(ref error) => guard_error(error),
            CreateMultipartError::PolicyGateError(ref error) => {
                policy_gate_error(error, "CreateMultipartUpload")
            }
            error @ CreateMultipartError::UnsupportedChecksum(_) => {
                s3_error!(InvalidRequest, "{error}")
            }
            CreateMultipartError::BucketKey(ref error) => bucket_key_error(error),
            CreateMultipartError::Inventory(ref error) => inventory_error(error),
            CreateMultipartError::BlobError(BlobError::KeyTooLong) => long_key_error(),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for UploadPartError {
    fn into_s3_error(self) -> S3Error {
        match self {
            UploadPartError::NoSuchUpload
            | UploadPartError::UploadTargetMismatch
            | UploadPartError::UploadNotOpen => missing_upload_error(),
            UploadPartError::ChecksumMismatch(algorithm) => {
                checksum_mismatch_logged(algorithm, "UploadPart")
            }
            UploadPartError::IncompleteBody => incomplete_body_error(),
            UploadPartError::MissingContentLength => {
                s3_error!(
                    MissingContentLength,
                    "You must provide the Content-Length HTTP header."
                )
            }
            UploadPartError::WriteFailed(message) => write_failed_error(&message, "UploadPart"),
            UploadPartError::PolicyGateError(ref error) => policy_gate_error(error, "UploadPart"),
            UploadPartError::PurgeFence(PurgeFenceError::Suspended) => purge_progress_error(),
            UploadPartError::PurgeFence(PurgeFenceError::Distribution(ref error)) => {
                guard_error(error)
            }
            UploadPartError::BlobWriteFailed(ref message) => part_store_error(message),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for PartCopyError {
    fn into_s3_error(self) -> S3Error {
        match self {
            PartCopyError::Get(err) => err.into_s3_error(),
            PartCopyError::UploadPart(err) => err.into_s3_error(),
            PartCopyError::PreconditionFailed => s3_error!(
                PreconditionFailed,
                "At least one of the preconditions you specified did not hold."
            ),
            // A policy error names the ids it conflicts on, which a client must
            // never learn: the refusal is reported without them.
            PartCopyError::Policy(_) => placement_denied_error("UploadPartCopy"),
            PartCopyError::Gate(err) => gate_context_error(err),
        }
    }
}

impl IntoS3Error for CompleteUploadError {
    fn into_s3_error(self) -> S3Error {
        match self {
            error @ CompleteUploadError::Unmapped => s3_error!(InvalidArgument, "{error}"),
            CompleteUploadError::NoSuchUpload
            | CompleteUploadError::UploadTargetMismatch
            | CompleteUploadError::UploadNotOpen => missing_upload_error(),
            CompleteUploadError::CompletionInProgress => completion_lease_error(),
            CompleteUploadError::MissingParts => {
                s3_error!(InvalidRequest, "You must specify at least one part.")
            }
            CompleteUploadError::InvalidObjectSize => s3_error!(
                InvalidRequest,
                "The provided object size does not match the uploaded parts."
            ),
            CompleteUploadError::EntityTooSmall => s3_error!(
                EntityTooSmall,
                "Your proposed upload is smaller than the minimum allowed object size."
            ),
            CompleteUploadError::MissingPartEtag => {
                s3_error!(InvalidPart, "The part ETag could not be validated.")
            }
            CompleteUploadError::InvalidPart => {
                s3_error!(
                    InvalidPart,
                    "One or more of the specified parts could not be found."
                )
            }
            CompleteUploadError::InvalidPartOrder => {
                s3_error!(
                    InvalidPartOrder,
                    "The list of parts was not in ascending order."
                )
            }
            CompleteUploadError::ChecksumMismatch(algorithm) => {
                checksum_mismatch_logged(algorithm, "CompleteMultipartUpload")
            }
            CompleteUploadError::ChecksumContractMismatch => s3_error!(
                InvalidRequest,
                "CompleteMultipartUpload checksum headers do not match the multipart upload initiation."
            ),
            CompleteUploadError::PartEtagMismatch => {
                s3_error!(
                    InvalidPart,
                    "The part ETag did not match the uploaded part."
                )
            }
            CompleteUploadError::QuotaExceeded { limit, usage } => {
                quota_exceeded_error(limit, usage)
            }
            CompleteUploadError::UsageRebuilding => usage_rebuilding_error(),
            CompleteUploadError::ObjectExists => s3_error!(
                PreconditionFailed,
                "An object exists at this key; If-None-Match: * allows only a new key"
            ),
            CompleteUploadError::PreconditionFailed => {
                s3_error!(PreconditionFailed, "The destination ETag did not match")
            }
            CompleteUploadError::ReceiptMismatch => s3_error!(
                PreconditionFailed,
                "This upload was already completed with other parts"
            ),
            CompleteUploadError::HeadChanged => s3_error!(
                PreconditionFailed,
                "The key's current version changed or the key is not new"
            ),
            CompleteUploadError::FenceTaken => s3_error!(
                PreconditionFailed,
                "The write's condition no longer holds; the result expired or was taken"
            ),
            CompleteUploadError::PolicyGate(ref error) => {
                policy_gate_error(error, "CompleteMultipartUpload")
            }
            CompleteUploadError::ManagedCopyError(ref error) => managed_copy_error(error),
            CompleteUploadError::PurgeFence(PurgeFenceError::Suspended) => purge_progress_error(),
            CompleteUploadError::PurgeFence(PurgeFenceError::TableBucket) => table_refusal(),
            CompleteUploadError::PurgeFence(PurgeFenceError::Distribution(ref error)) => {
                guard_error(error)
            }
            CompleteUploadError::Distribution(ref error) => guard_error(error),
            CompleteUploadError::UsageUpdateError(ref error) => usage_update_error(error),
            CompleteUploadError::BucketKey(ref error) => bucket_key_error(error),
            CompleteUploadError::BlobError(BlobError::KeyTooLong) => long_key_error(),
            // The parts cannot move to another path, so only a new upload can succeed.
            CompleteUploadError::BlobError(BlobError::PathTaken) => s3_error!(
                OperationAborted,
                "Another file took this path first. Start a new upload."
            ),
            CompleteUploadError::BlobError(ref error) => {
                compose_failed_error(error, matches!(error, BlobError::ReadError(_)))
            }
            CompleteUploadError::CompleteUploadFailed => {
                compose_failed_error(&CompleteUploadError::CompleteUploadFailed, false)
            }
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for AbortUploadError {
    fn into_s3_error(self) -> S3Error {
        match self {
            AbortUploadError::NoSuchUpload
            | AbortUploadError::UploadTargetMismatch
            | AbortUploadError::UploadNotOpen => missing_upload_error(),
            AbortUploadError::CompletionInProgress => completion_lease_error(),
            AbortUploadError::Inventory(ref error) => inventory_error(error),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for GetObjectError {
    fn into_s3_error(self) -> S3Error {
        match self {
            GetObjectError::ManagedCopyError(ref error) => managed_copy_error(error),
            GetObjectError::ConversionError(ConversionError::BucketKey(
                BucketKeyError::Locked(_),
            ))
            | GetObjectError::PendingContent(_) => bucket_locked_error(),
            GetObjectError::ConversionError(ConversionError::BucketKey(
                BucketKeyError::InvalidToken,
            )) => s3_error!(
                InvalidToken,
                "The security token does not open the bucket key"
            ),
            GetObjectError::NoSuchVersion => missing_version_error(),
            // The gateway follows links before this point; anything else may not read them.
            GetObjectError::Link(_) => {
                s3_error!(NotImplemented, "This read does not follow links")
            }
            GetObjectError::Abe(AbeError::Pending | AbeError::Required) => bucket_locked_error(),
            GetObjectError::Abe(AbeError::WrongKey) => {
                s3_error!(AccessDenied, "The object key does not match this version")
            }
            GetObjectError::Abe(AbeError::Missing) => missing_version_error(),
            GetObjectError::HistoricalReferenceUnavailable => {
                s3_error!(
                    NoSuchVersion,
                    "The requested reference version is no longer available."
                )
            }
            GetObjectError::ReferenceSourceChanged => {
                s3_error!(
                    ServiceUnavailable,
                    "The reference source is changing; retry the request."
                )
            }
            GetObjectError::ReferenceChecksumMismatch => {
                s3_error!(
                    PreconditionFailed,
                    "The reference source no longer matches its recorded checksum."
                )
            }
            GetObjectError::ReferenceAdvanceExhausted => reference_exhausted_error(),
            error @ GetObjectError::ReferenceTooLarge { .. } => {
                s3_error!(NotImplemented, "{}", error)
            }
            GetObjectError::SpoolBudgetExhausted => {
                s3_error!(
                    SlowDown,
                    "Too many unverified reference reads are in progress; retry the request."
                )
            }
            // A device is never a legal destination for governed data, so this
            // is a refusal (403), not a fault: retrying cannot change it.
            GetObjectError::GovernedUnavailable => {
                s3_error!(
                    AccessDenied,
                    "Governed content is not served on a user node."
                )
            }
            GetObjectError::HolderAccessDenied => {
                s3_error!(
                    AccessDenied,
                    "Access to the object was denied by its holder."
                )
            }
            GetObjectError::EncryptedDisallowed => {
                s3_error!(
                    AccessDenied,
                    "Encrypted inputs require a protected workflow run."
                )
            }
            // No holder served and at least one failed: a fault a retry may
            // clear, never object absence.
            GetObjectError::HoldersUnavailable => {
                s3_error!(
                    ServiceUnavailable,
                    "The object bytes are currently unavailable from every holder."
                )
            }
            GetObjectError::HolderIntegrityFailure => {
                s3_error!(
                    InternalError,
                    "A holder returned object bytes that failed integrity verification."
                )
            }
            GetObjectError::DeleteMarker => delete_marker_error(),
            GetObjectError::NoSuchKey => missing_key_error(),
            GetObjectError::InvalidRange => {
                s3_error!(InvalidRange, "The requested range is not satisfiable.")
            }
            GetObjectError::ResolveReferenceError(error) => source_resolution_error(error),
            GetObjectError::StagingSourceError(error) => staging_source_error(error),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for CopyObjectError {
    fn into_s3_error(self) -> S3Error {
        match self {
            CopyObjectError::Get(err) => err.into_s3_error(),
            CopyObjectError::Put(err) => err.into_s3_error(),
            CopyObjectError::Routing(err) => routing_inputs_error(err),
            CopyObjectError::Gate(err) => gate_context_error(err),
            CopyObjectError::Reference(MaterializeReferenceError::Distribution(err)) => {
                guard_error(&err)
            }
            CopyObjectError::Reference(MaterializeReferenceError::Usage(err)) => {
                usage_update_error(&err)
            }
            // A policy refusal names no rule: the rule ids stay out of the answer.
            CopyObjectError::Reference(MaterializeReferenceError::Policy(_)) => {
                placement_denied_error("CopyObject")
            }
            CopyObjectError::Reference(MaterializeReferenceError::Purge(
                PurgeFenceError::Suspended,
            )) => purge_progress_error(),
            CopyObjectError::Reference(MaterializeReferenceError::Purge(
                PurgeFenceError::Distribution(err),
            )) => guard_error(&err),
            CopyObjectError::Reference(MaterializeReferenceError::Head(err)) => {
                head_source_error(err)
            }
            CopyObjectError::Reference(MaterializeReferenceError::PreconditionFailed) => s3_error!(
                PreconditionFailed,
                "At least one of the preconditions you specified did not hold."
            ),
            CopyObjectError::Reference(err) => internal_error(err),
            CopyObjectError::PreconditionFailed => s3_error!(
                PreconditionFailed,
                "At least one of the preconditions you specified did not hold."
            ),
            CopyObjectError::EncryptionDowngrade => s3_error!(
                AccessDenied,
                "Copying from an encrypted bucket into an unencrypted bucket is not allowed."
            ),
        }
    }
}

impl IntoS3Error for HeadObjectError {
    fn into_s3_error(self) -> S3Error {
        match self {
            HeadObjectError::ManagedCopyError(ref error) => managed_copy_error(error),
            HeadObjectError::NoSuchVersion => missing_version_error(),
            HeadObjectError::DeleteMarker => delete_marker_error(),
            HeadObjectError::NoSuchKey => missing_key_error(),
            HeadObjectError::ResolveReferenceError(error) => source_resolution_error(error),
            HeadObjectError::StagingSourceError(error) => staging_source_error(error),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for GetAttributesError {
    fn into_s3_error(self) -> S3Error {
        match self {
            GetAttributesError::ManagedCopyError(ref error) => managed_copy_error(error),
            GetAttributesError::NoSuchVersion => missing_version_error(),
            GetAttributesError::DeleteMarker => delete_marker_error(),
            GetAttributesError::NoSuchKey => missing_key_error(),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for DeleteObjectError {
    fn into_s3_error(self) -> S3Error {
        match self {
            DeleteObjectError::NoSuchVersion => missing_version_error(),
            DeleteObjectError::PurgeFence(PurgeFenceError::Suspended) => purge_progress_error(),
            DeleteObjectError::PurgeFence(PurgeFenceError::TableBucket) => table_refusal(),
            DeleteObjectError::PurgeFence(PurgeFenceError::Distribution(ref error)) => {
                guard_error(error)
            }
            DeleteObjectError::ManagedCopyError(ref error) => managed_copy_error(error),
            DeleteObjectError::UsageUpdateError(ref error) => usage_update_error(error),
            DeleteObjectError::Distribution(ref error) => guard_error(error),
            error @ DeleteObjectError::DistributedVersion => s3_error!(InvalidRequest, "{error}"),
            // A release was added while the delete ran; a retry checks its pins again.
            DeleteObjectError::FenceTaken => s3_error!(
                ServiceUnavailable,
                "a release of the bucket changed during the delete; retry"
            ),
            DeleteObjectError::PreconditionFailed | DeleteObjectError::VersionChanged => s3_error!(
                PreconditionFailed,
                "At least one of the pre-conditions you specified did not hold"
            ),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for GetBucketError {
    fn into_s3_error(self) -> S3Error {
        match self {
            GetBucketError::NotFound => missing_bucket_error(),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for DeleteBucketError {
    fn into_s3_error(self) -> S3Error {
        match self {
            DeleteBucketError::NotFound => missing_bucket_error(),
            DeleteBucketError::NotEmpty => nonempty_bucket_error(),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for PutCorsError {
    fn into_s3_error(self) -> S3Error {
        match self {
            PutCorsError::NotFound => missing_bucket_error(),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for GetCorsError {
    fn into_s3_error(self) -> S3Error {
        match self {
            GetCorsError::BucketNotFound => missing_bucket_error(),
            GetCorsError::CorsNotFound => missing_cors_error(),
            err => internal_error(err),
        }
    }
}

impl IntoS3Error for DeleteCorsError {
    fn into_s3_error(self) -> S3Error {
        match self {
            DeleteCorsError::NotFound => missing_bucket_error(),
            err => internal_error(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::errors::BlobError;

    #[test]
    fn locked_read_denied() {
        let bucket_id = ulid::Ulid::from_bytes([4; 16]);
        let locked = || {
            GetObjectError::ConversionError(ConversionError::BucketKey(BucketKeyError::Locked(
                bucket_id,
            )))
        };
        let error = locked().into_s3_error();
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(error.message(), Some("Bucket is locked"));
        assert_eq!(error.status_code(), Some(http::StatusCode::FORBIDDEN));
        let header = error
            .headers()
            .and_then(|headers| headers.get(LOCKED_HEADER));
        assert_eq!(header.and_then(|value| value.to_str().ok()), Some("true"));
        let copy = CopyObjectError::Get(locked());
        assert!(copy.into_s3_error().headers().is_some());
        let denied = GetObjectError::HolderAccessDenied.into_s3_error();
        assert!(
            denied
                .headers()
                .is_none_or(|headers| !headers.contains_key(LOCKED_HEADER))
        );
    }

    #[test]
    fn distributed_refusals_hint() {
        let set_id = ulid::Ulid::from_bytes([1; 16]);
        let node_id = iroh::SecretKey::from_bytes(&[2; 32]).public();
        let wrong = PutObjectError::Distribution(GuardError::NotCoordinator {
            set_id,
            range_id: ulid::Ulid::from_bytes([3; 16]),
            node_id,
        })
        .into_s3_error();
        assert_eq!(
            wrong.status_code(),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
        assert!(
            wrong
                .message()
                .is_some_and(|text| text.contains(&node_id.to_string()))
        );
        let deleting =
            DeleteObjectError::Distribution(GuardError::Route(RouteError::Deleting(set_id)))
                .into_s3_error();
        assert_eq!(deleting.status_code(), Some(http::StatusCode::CONFLICT));
        let split = PutObjectError::UsageUpdateError(UsageUpdateError::Inventory(
            InventoryError::RangeRetired(set_id),
        ))
        .into_s3_error();
        assert_eq!(
            split.status_code(),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
        let version = DeleteObjectError::DistributedVersion.into_s3_error();
        assert_eq!(*version.code(), S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn maps_incomplete_body() {
        assert_eq!(
            *PutObjectError::IncompleteBody.into_s3_error().code(),
            S3ErrorCode::IncompleteBody
        );
        assert_eq!(
            *UploadPartError::IncompleteBody.into_s3_error().code(),
            S3ErrorCode::IncompleteBody
        );
    }

    #[test]
    fn maps_long_keys() {
        let errors = [
            PutObjectError::BlobWriteFailed(BlobError::KeyTooLong).into_s3_error(),
            CreateMultipartError::BlobError(BlobError::KeyTooLong).into_s3_error(),
            CompleteUploadError::BlobError(BlobError::KeyTooLong).into_s3_error(),
        ];
        for error in errors {
            assert_eq!(*error.code(), S3ErrorCode::KeyTooLongError);
            assert!(
                error
                    .message()
                    .is_some_and(|text| text.contains("1024 bytes"))
            );
        }
    }

    #[test]
    fn maps_taken_path() {
        // A single write may retry; a multipart upload has to start over.
        let put = PutObjectError::BlobWriteFailed(BlobError::PathTaken).into_s3_error();
        assert_eq!(*put.code(), S3ErrorCode::ServiceUnavailable);
        let complete = CompleteUploadError::BlobError(BlobError::PathTaken).into_s3_error();
        assert_eq!(*complete.code(), S3ErrorCode::OperationAborted);
        assert_eq!(complete.status_code(), Some(http::StatusCode::CONFLICT));
    }

    // A failed blob write maps to BadDigest (400) so SDKs do not retry it.
    #[test]
    fn maps_write_failed() {
        assert_eq!(
            *PutObjectError::WriteFailed("mismatch".to_string())
                .into_s3_error()
                .code(),
            S3ErrorCode::BadDigest
        );
        assert_eq!(
            *UploadPartError::WriteFailed("mismatch".to_string())
                .into_s3_error()
                .code(),
            S3ErrorCode::BadDigest
        );
    }

    // A server-side write fault (full or flapping disk) must stay a retryable
    // InternalError; reporting BadDigest would tell SDKs the data was corrupt.
    #[test]
    fn maps_backend_write() {
        for error in [
            PutObjectError::BlobWriteFailed(BlobError::WriteError(
                "No space left on device".to_string(),
            ))
            .into_s3_error(),
            UploadPartError::BlobWriteFailed("No space left on device".to_string()).into_s3_error(),
        ] {
            assert_eq!(*error.code(), S3ErrorCode::InternalError);
        }
    }

    #[test]
    fn explains_backend_failure() {
        // The client learns the failed step and that a retry is safe, never backend addresses.
        let leaked = "s3://ceph.internal/bucket/part timed out";
        let read = CompleteUploadError::BlobError(BlobError::ReadError(leaked.to_string()));
        let write = CompleteUploadError::BlobError(BlobError::WriteError(leaked.to_string()));
        let part = UploadPartError::BlobWriteFailed(leaked.to_string());
        for (error, expected) in [
            (read.into_s3_error(), "reading a stored part"),
            (write.into_s3_error(), "writing the assembled object"),
            (part.into_s3_error(), "uploaded again"),
        ] {
            assert_eq!(*error.code(), S3ErrorCode::InternalError);
            let message = error.message().unwrap_or_default();
            assert!(message.contains(expected), "{message}");
            assert!(!message.contains("ceph.internal"), "{message}");
        }
    }

    #[test]
    fn purge_fence_retryable() {
        for error in [
            PutObjectError::PurgeFence(PurgeFenceError::Suspended).into_s3_error(),
            CompleteUploadError::PurgeFence(PurgeFenceError::Suspended).into_s3_error(),
            DeleteObjectError::PurgeFence(PurgeFenceError::Suspended).into_s3_error(),
        ] {
            assert_eq!(*error.code(), S3ErrorCode::Custom("PurgeInProgress".into()));
            assert_eq!(
                error.status_code(),
                Some(http::StatusCode::SERVICE_UNAVAILABLE)
            );
        }
    }

    // Governed content on a device is refused, not faulted: an honest 403 tells
    // the client the read will never succeed here.
    #[test]
    fn refuses_governed_read() {
        let refused = GetObjectError::GovernedUnavailable.into_s3_error();
        assert_eq!(*refused.code(), S3ErrorCode::AccessDenied);
        assert_eq!(refused.status_code(), Some(http::StatusCode::FORBIDDEN));
    }

    #[test]
    fn maps_holder_failures() {
        let denied = GetObjectError::HolderAccessDenied.into_s3_error();
        assert_eq!(*denied.code(), S3ErrorCode::AccessDenied);

        let unavailable = GetObjectError::HoldersUnavailable.into_s3_error();
        assert_eq!(*unavailable.code(), S3ErrorCode::ServiceUnavailable);

        let integrity = GetObjectError::HolderIntegrityFailure.into_s3_error();
        assert_eq!(*integrity.code(), S3ErrorCode::InternalError);
        assert_eq!(
            integrity.message(),
            Some("A holder returned object bytes that failed integrity verification.")
        );
    }

    // The three reference failures are distinct to a client: gone (404), retry
    // later (503), and rebind required (409). Copy must forward them unchanged.
    #[test]
    fn maps_reference_errors() {
        let historical = GetObjectError::HistoricalReferenceUnavailable.into_s3_error();
        assert_eq!(*historical.code(), S3ErrorCode::NoSuchVersion);

        let changed = GetObjectError::ReferenceSourceChanged.into_s3_error();
        assert_eq!(*changed.code(), S3ErrorCode::ServiceUnavailable);

        // A checksum mismatch never clears on a retry.
        let mismatch = GetObjectError::ReferenceChecksumMismatch.into_s3_error();
        assert_eq!(*mismatch.code(), S3ErrorCode::PreconditionFailed);

        let exhausted = GetObjectError::ReferenceAdvanceExhausted.into_s3_error();
        assert_eq!(
            *exhausted.code(),
            S3ErrorCode::Custom("ReferenceAdvanceExhausted".into())
        );
        assert_eq!(exhausted.status_code(), Some(http::StatusCode::CONFLICT));

        let copied =
            CopyObjectError::Get(GetObjectError::ReferenceAdvanceExhausted).into_s3_error();
        assert_eq!(*copied.code(), *exhausted.code());
        assert_eq!(copied.status_code(), exhausted.status_code());
    }

    // A live completion lease is a retryable 409, never a 404: the upload exists
    // and the same request succeeds once the holder releases it.
    #[test]
    fn maps_completion_lease() {
        for error in [
            CompleteUploadError::CompletionInProgress.into_s3_error(),
            AbortUploadError::CompletionInProgress.into_s3_error(),
        ] {
            assert_eq!(*error.code(), S3ErrorCode::OperationAborted);
            assert_eq!(error.status_code(), Some(http::StatusCode::CONFLICT));
            assert_eq!(
                error.message(),
                Some("The upload is being completed, retry shortly.")
            );
        }
    }

    // UploadNotOpen from upload/complete/abort maps to NoSuchUpload (404).
    #[test]
    fn maps_not_open() {
        for error in [
            UploadPartError::UploadNotOpen.into_s3_error(),
            CompleteUploadError::UploadNotOpen.into_s3_error(),
            AbortUploadError::UploadNotOpen.into_s3_error(),
        ] {
            assert_eq!(*error.code(), S3ErrorCode::NoSuchUpload);
        }
    }

    #[test]
    fn maps_complete_errors() {
        assert_eq!(
            *CompleteUploadError::MissingParts.into_s3_error().code(),
            S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            *CompleteUploadError::InvalidObjectSize
                .into_s3_error()
                .code(),
            S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            *CompleteUploadError::MissingPartEtag.into_s3_error().code(),
            S3ErrorCode::InvalidPart
        );
        let entity_too_small = CompleteUploadError::EntityTooSmall.into_s3_error();
        assert_eq!(*entity_too_small.code(), S3ErrorCode::EntityTooSmall);
        assert_eq!(
            entity_too_small.status_code(),
            Some(http::StatusCode::BAD_REQUEST)
        );
    }

    // HEAD, GET and a reference copy answer a source failure alike: lost is 404, refused is 403,
    // and an outage or a changing source is a retryable 503.
    #[test]
    fn reference_failures_agree() {
        let failures = || {
            [
                StagingSourceError::NotFound,
                StagingSourceError::AccessDenied,
                StagingSourceError::StatError("down".to_string()),
                StagingSourceError::ReadError("down".to_string()),
                StagingSourceError::SourceUnstable,
            ]
        };
        let expected = [
            S3ErrorCode::NoSuchKey,
            S3ErrorCode::AccessDenied,
            S3ErrorCode::ServiceUnavailable,
            S3ErrorCode::ServiceUnavailable,
            S3ErrorCode::ServiceUnavailable,
        ];
        let copied = |error| CopyObjectError::Reference(MaterializeReferenceError::Head(error));
        let pairs = failures().into_iter().zip(failures()).zip(failures());
        for (((get, head), copy), code) in pairs.zip(expected) {
            let get = GetObjectError::StagingSourceError(get).into_s3_error();
            let head = HeadObjectError::StagingSourceError(head).into_s3_error();
            let copy = copied(HeadSourceError::Staging(copy)).into_s3_error();
            assert_eq!(
                (get.code(), head.code(), copy.code()),
                (&code, &code, &code)
            );
            assert_eq!(get.status_code(), head.status_code());
            assert_eq!(get.status_code(), copy.status_code());
        }
        let resolve = || SourceResolutionError::ResolveFailed;
        let get = GetObjectError::ResolveReferenceError(resolve()).into_s3_error();
        let head = HeadObjectError::ResolveReferenceError(resolve()).into_s3_error();
        let copy = copied(HeadSourceError::Resolve(resolve())).into_s3_error();
        assert_eq!(get.code(), &S3ErrorCode::ServiceUnavailable);
        assert_eq!(head.code(), get.code());
        assert_eq!(copy.code(), get.code());
    }

    // An encryption change during create or complete is a conflict as on `PutBucketEncryption`,
    // and an abort refused by the inventory retries like a create; other faults stay internal.
    #[test]
    fn multipart_conflicts_mapped() {
        let stale = || BucketKeyError::StaleGeneration {
            requested: 0,
            current: 1,
        };
        for error in [
            CreateMultipartError::BucketKey(stale()).into_s3_error(),
            CompleteUploadError::from(stale()).into_s3_error(),
        ] {
            assert_eq!(*error.code(), S3ErrorCode::OperationAborted);
            assert_eq!(error.status_code(), Some(http::StatusCode::CONFLICT));
        }
        let retired = || InventoryError::RangeRetired(ulid::Ulid::from_bytes([7; 16]));
        let aborted = AbortUploadError::from(retired()).into_s3_error();
        let created = CreateMultipartError::Inventory(retired()).into_s3_error();
        let unavailable = S3ErrorCode::Custom("DistributedBucketUnavailable".into());
        assert_eq!(
            (aborted.code(), created.code()),
            (&unavailable, &unavailable)
        );
        assert_eq!(
            aborted.status_code(),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
        let fault = CompleteUploadError::from(BucketKeyError::Unsupported).into_s3_error();
        assert_eq!(*fault.code(), S3ErrorCode::InternalError);
        let fault = AbortUploadError::StorageError(StorageError::KeyNotFound).into_s3_error();
        assert_eq!(*fault.code(), S3ErrorCode::InternalError);
    }

    #[test]
    fn maps_head_denial() {
        let error =
            HeadObjectError::StagingSourceError(StagingSourceError::AccessDenied).into_s3_error();

        assert_eq!(*error.code(), S3ErrorCode::AccessDenied);
    }

    #[test]
    fn hides_policy_ids() {
        // A public caller may learn that a write was refused, never which rule
        // refused it or which node the rule names.
        let policy_id = ulid::Ulid::from_bytes([7u8; 16]);
        let denied = PutObjectError::PolicyGate(PolicyGateError::Denied {
            policy_ids: vec![policy_id],
        })
        .into_s3_error();

        assert_eq!(
            *denied.code(),
            S3ErrorCode::Custom("PlacementPolicyDenied".into())
        );
        assert_eq!(denied.status_code(), Some(http::StatusCode::FORBIDDEN));
        let rendered = format!("{denied:?}");
        assert!(!rendered.contains(&policy_id.to_string()));
    }

    #[test]
    fn hides_refusal_ids() {
        // Multipart and copy refusals answer like a refused put and name no policy.
        let policy_id = ulid::Ulid::from_bytes([9u8; 16]);
        let multipart = CreateMultipartError::PolicyGateError(PolicyGateError::Denied {
            policy_ids: vec![policy_id],
        })
        .into_s3_error();
        let copy = CopyObjectError::Reference(MaterializeReferenceError::Policy(
            aruna_core::structs::placement::policy::PlacementPolicyError::ConflictingRefs {
                policy_id,
            },
        ))
        .into_s3_error();
        for refused in [multipart, copy] {
            assert_eq!(
                *refused.code(),
                S3ErrorCode::Custom("PlacementPolicyDenied".into())
            );
            assert_eq!(refused.status_code(), Some(http::StatusCode::FORBIDDEN));
            assert!(!format!("{refused:?}").contains(&policy_id.to_string()));
        }
    }

    #[test]
    fn maps_delete_refusal() {
        // A delete refused by a managed copy answers as the read paths do, not as a 500.
        let error =
            DeleteObjectError::ManagedCopyError(ManagedCopyError::Unregistered).into_s3_error();
        let expected = managed_copy_error(&ManagedCopyError::Unregistered);
        assert_eq!(error.code(), expected.code());
        assert_eq!(error.status_code(), expected.status_code());
    }

    #[test]
    fn maps_usage_failure() {
        // The counter fault must not leak a Rust error string to an S3 client.
        let error = DeleteObjectError::UsageUpdateError(
            aruna_ops_data::s3::usage::UsageUpdateError::UnexpectedEvent(
                aruna_core::events::Event::blob(aruna_core::events::BlobEvent::DeleteFinished)
                    .label(),
            ),
        )
        .into_s3_error();

        assert_eq!(
            *error.code(),
            S3ErrorCode::Custom("UsageAccountingFailed".into())
        );
        assert_eq!(
            error.status_code(),
            Some(http::StatusCode::INTERNAL_SERVER_ERROR)
        );
        assert!(!format!("{error:?}").contains("UnexpectedEvent"));
    }

    #[test]
    fn hides_copy_state() {
        // Unregistered, quarantined and blocked must be indistinguishable, so a
        // caller cannot probe which copies a node holds.
        let codes: Vec<S3ErrorCode> = [
            ManagedCopyError::Unregistered,
            ManagedCopyError::NotServeable(
                aruna_core::structs::storage::blob::ManagedCopyState::Quarantined(
                    aruna_core::structs::storage::blob::ManagedCopyQuarantine::Rejoin,
                ),
            ),
            ManagedCopyError::Mismatched,
            ManagedCopyError::NoSubject,
            ManagedCopyError::ServingBlocked,
        ]
        .into_iter()
        .map(|error| {
            GetObjectError::ManagedCopyError(error)
                .into_s3_error()
                .code()
                .clone()
        })
        .collect();

        assert!(
            codes
                .iter()
                .all(|code| *code == S3ErrorCode::Custom("PlacementUnavailable".into()))
        );
    }

    // Every refusal of a distributed bucket keeps a stable code, and only one a retry may
    // clear is a 503: a wrong or moving coordinator, a missing record, a range just split.
    #[test]
    fn distributed_codes_stable() {
        use aruna_ops_data::s3::multipart::create::CreateMultipartError;
        let set_id = ulid::Ulid::from_bytes([5; 16]);
        let node_id = iroh::SecretKey::from_bytes(&[6; 32]).public();
        let retry = Some(http::StatusCode::SERVICE_UNAVAILABLE);
        let conflict = Some(http::StatusCode::CONFLICT);
        let guards = [
            (
                GuardError::NotCoordinator {
                    set_id,
                    range_id: set_id,
                    node_id,
                },
                "WrongCoordinator",
                retry,
            ),
            (
                GuardError::RecordMissing(set_id),
                "DistributedBucketUnavailable",
                retry,
            ),
            (
                GuardError::Unreadable("down".to_string()),
                "DistributedBucketUnavailable",
                retry,
            ),
            (
                RouteError::Pending(set_id).into(),
                "DistributedBucketUnavailable",
                retry,
            ),
            (
                RouteError::Moving(set_id).into(),
                "DistributedBucketUnavailable",
                retry,
            ),
            (
                RouteError::StaleRange(set_id).into(),
                "DistributedBucketUnavailable",
                retry,
            ),
            (
                RouteError::Deleting(set_id).into(),
                "InvalidBucketState",
                conflict,
            ),
            (
                RouteError::NotMember(set_id).into(),
                "InvalidBucketState",
                conflict,
            ),
            (
                RouteError::NoRange(set_id).into(),
                "InvalidBucketState",
                conflict,
            ),
            (GuardError::Unbound(set_id), "InvalidBucketState", conflict),
        ];
        for (guard, code, status) in guards {
            let error = guard_error(&guard);
            assert_eq!(*error.code(), S3ErrorCode::Custom(code.into()), "{guard}");
            assert_eq!(error.status_code(), status, "{guard}");
            assert_eq!(error.message(), Some(guard.to_string().as_str()));
        }
        let fenced = PurgeFenceError::Distribution(GuardError::RecordMissing(set_id));
        let errors = [
            PutObjectError::PurgeFence(fenced).into_s3_error(),
            CreateMultipartError::Distribution(GuardError::Unbound(set_id)).into_s3_error(),
            CompleteUploadError::Distribution(GuardError::Unbound(set_id)).into_s3_error(),
            CopyObjectError::Reference(MaterializeReferenceError::Distribution(
                GuardError::Unbound(set_id),
            ))
            .into_s3_error(),
        ];
        let codes: Vec<_> = errors.iter().map(|error| error.code().clone()).collect();
        assert_eq!(
            codes[0],
            S3ErrorCode::Custom("DistributedBucketUnavailable".into())
        );
        assert!(
            codes[1..]
                .iter()
                .all(|code| *code == S3ErrorCode::Custom("InvalidBucketState".into()))
        );
        let rebuilding = PutObjectError::UsageRebuilding.into_s3_error();
        assert_eq!(*rebuilding.code(), S3ErrorCode::SlowDown);
        let rebuilding = CompleteUploadError::UsageRebuilding.into_s3_error();
        assert_eq!(*rebuilding.code(), S3ErrorCode::SlowDown);
    }

    // An inventory refusal is a retryable range state; any other usage fault is accounting.
    #[test]
    fn inventory_refusals_retry() {
        let set_id = ulid::Ulid::from_bytes([7; 16]);
        let retryable = [
            InventoryError::RangeMissing {
                set_id,
                key: "a".to_string(),
            },
            InventoryError::RangeRetired(set_id),
            InventoryError::Collision(set_id),
            InventoryError::Storage(StorageError::TransactionConflict),
        ];
        for inventory in retryable {
            let error = usage_update_error(&UsageUpdateError::Inventory(inventory));
            let code = S3ErrorCode::Custom("DistributedBucketUnavailable".into());
            assert_eq!(*error.code(), code);
            assert_eq!(
                error.status_code(),
                Some(http::StatusCode::SERVICE_UNAVAILABLE)
            );
        }
        let accounting = S3ErrorCode::Custom("UsageAccountingFailed".into());
        let other = UsageUpdateError::Inventory(InventoryError::Storage(StorageError::KeyNotFound));
        assert_eq!(*usage_update_error(&other).code(), accounting);
        let event = UsageUpdateError::UnexpectedEvent(aruna_core::events::Event::Delayed.label());
        assert_eq!(*usage_update_error(&event).code(), accounting);
        let deleted = DeleteObjectError::UsageUpdateError(UsageUpdateError::Inventory(
            InventoryError::Collision(set_id),
        ));
        assert_eq!(
            deleted.into_s3_error().status_code(),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
        let copied = CopyObjectError::Reference(MaterializeReferenceError::Usage(
            UsageUpdateError::Inventory(InventoryError::RangeRetired(set_id)),
        ));
        assert_eq!(
            copied.into_s3_error().status_code(),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
    }

    // Reads that cannot be served now say so: a too large reference is unsupported, a full
    // spool asks to slow down.
    #[test]
    fn reference_reads_mapped() {
        let large = GetObjectError::ReferenceTooLarge { limit: 1 }.into_s3_error();
        assert_eq!(*large.code(), S3ErrorCode::NotImplemented);
        let spool = GetObjectError::SpoolBudgetExhausted.into_s3_error();
        assert_eq!(*spool.code(), S3ErrorCode::SlowDown);
        let delete = DeleteObjectError::Distribution(GuardError::RecordMissing(
            ulid::Ulid::from_bytes([8; 16]),
        ));
        assert_eq!(
            delete.into_s3_error().status_code(),
            Some(http::StatusCode::SERVICE_UNAVAILABLE)
        );
    }
}
