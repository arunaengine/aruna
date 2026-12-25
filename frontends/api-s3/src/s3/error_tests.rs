//! Tests the mapping of operation errors to S3 error codes, messages and statuses.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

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
    let deleting = DeleteObjectError::Distribution(GuardError::Route(RouteError::Deleting(set_id)))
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

// A linked file that changed outside Aruna is refused for good and says so, never as a fault
// a client retries.
#[test]
fn refuses_changed_file() {
    let error = GetObjectError::FileChanged.into_s3_error();
    assert_eq!(*error.code(), S3ErrorCode::PreconditionFailed);
    assert_eq!(
        error.status_code(),
        Some(http::StatusCode::PRECONDITION_FAILED)
    );
    assert_eq!(
        error.message(),
        Some("The stored file changed outside Aruna and no longer holds this version's bytes.")
    );
}

// A read from a backend the node no longer configures names it instead of a server fault.
#[test]
fn names_missing_backend() {
    let backend = aruna_core::structs::storage::blob::BackendRef::node_default();
    let error = GetObjectError::BackendMissing(backend).into_s3_error();
    assert_eq!(*error.code(), S3ErrorCode::ServiceUnavailable);
    assert!(error.message().unwrap().contains("node:default"));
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

    let copied = CopyObjectError::Get(GetObjectError::ReferenceAdvanceExhausted).into_s3_error();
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
        aruna_core::structs::placement::policy::PlacementPolicyError::ConflictingRefs { policy_id },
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
    let error = DeleteObjectError::ManagedCopyError(ManagedCopyError::Unregistered).into_s3_error();
    let expected = managed_copy_error(&ManagedCopyError::Unregistered);
    assert_eq!(error.code(), expected.code());
    assert_eq!(error.status_code(), expected.status_code());
}

#[test]
fn maps_usage_failure() {
    // The counter fault must not leak a Rust error string to an S3 client.
    let error = DeleteObjectError::UsageUpdateError(
        aruna_ops_data::s3::usage::UsageUpdateError::UnexpectedEvent(
            aruna_core::events::Event::blob(aruna_core::events::BlobEvent::DeleteFinished).label(),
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
    let delete =
        DeleteObjectError::Distribution(GuardError::RecordMissing(ulid::Ulid::from_bytes([8; 16])));
    assert_eq!(
        delete.into_s3_error().status_code(),
        Some(http::StatusCode::SERVICE_UNAVAILABLE)
    );
}

#[test]
fn hides_internal_error() {
    let error = ListBucketError::StorageError(StorageError::ReadError("secret path".to_string()))
        .into_s3_error();
    assert_eq!(*error.code(), S3ErrorCode::InternalError);
    assert!(!error.message().unwrap_or_default().contains("secret path"));
}

#[test]
fn names_disabled_backends() {
    for error in [
        PutObjectError::RoutingFailed(RoutingError::GroupEgressDisabled).into_s3_error(),
        CreateMultipartError::RoutingFailed(RoutingError::GroupEgressDisabled).into_s3_error(),
    ] {
        assert_eq!(*error.code(), S3ErrorCode::InvalidRequest);
        assert!(error.message().unwrap_or_default().contains("disabled"));
    }
}
