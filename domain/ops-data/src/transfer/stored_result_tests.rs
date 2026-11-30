//! Tests the result target checks step by step: key and lifetime rules before any read, the
//! bucket kinds a result may not go to, the caller's write and the intent of an expiring one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::distribution::{DistributionBinding, DistributionRevision};
use aruna_core::user::id::UserId;

use super::super::readable::tests::{child, info};
use super::*;

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn request(key: Option<&str>, expires_in_secs: Option<Option<u64>>) -> ResultRequest {
    ResultRequest {
        bucket: "data".to_string(),
        key: key.map(str::to_string),
        format: ResultFormat::Parquet,
        expires_in_secs,
        query_id: Ulid(8),
        min_ttl_ms: 90_000,
    }
}

fn operation(request: ResultRequest) -> ResultScopeOperation {
    let auth = AuthContext::new(UserId::local(Ulid(5), realm()), realm());
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let mut scope = ResultScopeOperation::new(&auth, (realm(), node), request);
    scope.stamp(1_000);
    scope
}

/// A target past its bucket read, at the caller's write check.
fn allowing(request: ResultRequest) -> ResultScopeOperation {
    let mut scope = operation(request);
    let read = IoCall::child(ReadableBucketOperation::new("data"));
    assert_eq!(scope.first(), Ok(Next::Call(read)));
    let bucket = child(Ok::<_, ReadableError>((info(), 9u128)));
    assert!(scope.next(bucket).is_ok());
    assert_eq!(scope.step, Step::Allow);
    scope
}

/// A target past its write check, at the guard of its bucket.
fn guarding(request: ResultRequest) -> ResultScopeOperation {
    let mut scope = allowing(request);
    let guard = IoCall::child(BucketGuardOperation::new("data"));
    let allowed = child(Ok::<(), AuthorizeError>(()));
    assert_eq!(scope.next(allowed), Ok(Next::Call(guard)));
    scope
}

#[test]
fn requests_checked_first() {
    // A bad key, a stored JSON result or a too short life refuse before anything is read.
    let bad = operation(request(Some("../x"), None)).first();
    assert!(matches!(bad, Err(ResultScopeError::Invalid(_))));
    let mut json = request(None, None);
    json.format = ResultFormat::Json;
    assert!(matches!(
        operation(json).first(),
        Err(ResultScopeError::Invalid(_))
    ));
    let short = operation(request(None, Some(Some(10)))).first();
    assert!(matches!(short, Err(ResultScopeError::Invalid(_))));
}

#[test]
fn keys_name_formats() {
    // A default result key ends in its format's extension.
    for (format, extension) in [(ResultFormat::Tsv, "tsv"), (ResultFormat::Xlsx, "xlsx")] {
        let mut text = request(None, None);
        text.format = format;
        let mut scope = operation(text);
        scope.first().unwrap();
        assert_eq!(scope.key, format!("{RESULT_PREFIX}{}.{extension}", Ulid(8)));
    }
}

#[test]
fn odd_buckets_refused() {
    // A distributed bucket, a locked one, a table bucket or an offered directory takes none.
    let mut distributed = operation(request(None, None));
    distributed.first().unwrap();
    let mut spread = info();
    spread.distribution = Some(DistributionBinding {
        set_id: Ulid(1),
        member_id: Ulid(2),
        incarnation: 9,
        revision: DistributionRevision {
            number: 1,
            digest: [0; 32],
        },
    });
    let bucket = child(Ok::<_, ReadableError>((spread, 9u128)));
    assert_eq!(distributed.next(bucket), Err(ResultScopeError::Distributed));
    let mut locked = operation(request(None, None));
    locked.first().unwrap();
    let refused = child(Err::<(BucketInfo, u128), _>(ReadableError::Locked));
    assert_eq!(
        locked.next(refused),
        Err(ResultScopeError::Bucket(ReadableError::Locked))
    );
    let refusals: [fn() -> BucketGuardError; 2] = [
        || BucketGuardError::TableBucket("data".into()),
        || BucketGuardError::ReadOnly("data".into()),
    ];
    for refusal in refusals {
        let mut guarded = guarding(request(None, None));
        let turn = guarded.next(child(Err::<(), _>(refusal())));
        assert_eq!(turn, Err(ResultScopeError::Guard(refusal())));
    }
}

#[test]
fn writes_need_permission() {
    // The caller must be allowed to write the result key, before the bucket's kind is read.
    let mut denied = allowing(request(None, None));
    let refused = denied.next(child(Err::<(), _>(AuthorizeError::PermissionDenied)));
    let expected = ResultScopeError::Authorize(AuthorizeError::PermissionDenied);
    assert_eq!(refused, Err(expected));
    assert_eq!(denied.step, Step::Allow);
}

#[test]
fn default_results_expire() {
    // A result under the default key expires after a day, with its intent opened first.
    let mut scope = guarding(request(None, None));
    let turn = scope.next(child(Ok::<(), BucketGuardError>(())));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(scope.step, Step::Intent);
    let Ok(Next::Done(place)) = scope.next(child(Ok::<(), ResultExpiryError>(()))) else {
        panic!("the result is placed once its intent is open");
    };
    assert_eq!(
        place.target.key,
        format!("{RESULT_PREFIX}{}.parquet", Ulid(8))
    );
    assert_eq!(place.expires_at_ms, Some(1_000 + DEFAULT_TTL_MS));
    assert!(place.scope.intent.is_some());
    assert_eq!(place.scope.incarnation, 9);
}

#[test]
fn named_results_stay() {
    // A result under its own key stays unless the request sets a life.
    let mut scope = guarding(request(Some("out/r.parquet"), None));
    let Ok(Next::Done(place)) = scope.next(child(Ok::<(), BucketGuardError>(()))) else {
        panic!("a lasting result opens no intent");
    };
    assert_eq!((place.expires_at_ms, place.scope.intent), (None, None));
    let mut taken = guarding(request(Some("out/r.parquet"), Some(Some(120))));
    taken.next(child(Ok::<(), BucketGuardError>(()))).unwrap();
    let exists = child(Err::<(), _>(ResultExpiryError::IntentExists));
    assert!(matches!(
        taken.next(exists),
        Err(ResultScopeError::Storage(_))
    ));
}
