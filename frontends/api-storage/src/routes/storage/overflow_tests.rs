//! Tests the provider bucket limit routes: access, refused bodies, stored limits and the answer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::extract;
use crate::tests::routes::write_doc;
use crate::tests::storage_routing::{TestState, setup_state};
use aruna_api::openapi::ApiDoc;
use aruna_core::keyspaces::{
    BACKEND_IMPORT_KEYSPACE, IMPORTED_OBJECT_KEYSPACE, TABLE_BUCKET_KEYSPACE,
};
use aruna_core::structs::identity::auth::{PathRestriction, Permission};
use aruna_core::structs::storage::backend_import::{
    BackendImport, ImportedObject, PLAIN_PATTERN, object_key,
};
use aruna_core::structs::storage::blob::bucket_permission_path;
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key};
use aruna_ops_identity::groups::backends::record_writes;
use serde_json::json;

/// Registers an S3 storage of the test group with `config`, for routing and for its reads by id.
pub(crate) async fn register_storage(test: &TestState, config: &[(&str, &str)]) -> Ulid {
    let backend_id = Ulid::from_parts(3, 3);
    let record = GroupStorage {
        backend_id,
        group_id: test.group_id,
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: (config.iter())
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: test.auth.user_id,
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    };
    for (space, key, value) in record_writes(&record).unwrap() {
        write_doc(&test.state.get_ctx(), space, key, value).await;
    }
    backend_id
}

/// Links the whole test bucket to the provider bucket `aruna-routed`.
async fn link_bucket(test: &TestState) -> BackendImport {
    let backend_id = register_storage(test, &[("bucket:aruna-routed", "created")]).await;
    let rule = BackendImport {
        import_id: Ulid::from_parts(2, 2),
        group_id: test.group_id,
        backend_id,
        backend_prefix: "aruna-routed/".to_string(),
        bucket: test.bucket.clone(),
        key_prefix: String::new(),
        schedule: None,
        created_by: test.auth.user_id,
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: PLAIN_PATTERN.to_string(),
    };
    let row = rule.to_bytes().unwrap().into();
    let context = test.state.get_ctx();
    write_doc(&context, BACKEND_IMPORT_KEYSPACE, rule.key(), row).await;
    rule
}

fn limits(max_objects: Option<u64>, max_bytes: Option<u64>) -> BucketLimitsBody {
    BucketLimitsBody {
        max_objects,
        max_bytes,
    }
}

async fn read(test: &TestState) -> BucketOverflowResponse {
    let state = State(test.state.clone());
    let auth = RealmAuth(test.auth.clone());
    let query = Query(OverflowQuery::default());
    let answer = get_bucket_overflow(state, auth, Path(test.bucket.clone()), query).await;
    answer.unwrap().0
}

async fn put(test: &TestState, body: BucketLimitsBody) -> ServerResult<BucketOverflowResponse> {
    let state = State(test.state.clone());
    let auth = RealmAuth(test.auth.clone());
    let path = Path(test.bucket.clone());
    let answer = put_bucket_overflow(state, auth, path, JsonBody(body)).await;
    answer.map(|Json(answer)| answer)
}

async fn clear(test: &TestState) -> ServerResult<StatusCode> {
    let state = State(test.state.clone());
    let auth = RealmAuth(test.auth.clone());
    delete_bucket_overflow(state, auth, Path(test.bucket.clone())).await
}

/// What each route answers `auth` for `bucket`: read, set and clear.
async fn refusals(test: &TestState, auth: &AuthContext, bucket: &str) -> [ServerError; 3] {
    let state = || State(test.state.clone());
    let auth = || RealmAuth(auth.clone());
    let path = || Path(bucket.to_string());
    let body = JsonBody(limits(Some(10), None));
    let query = Query(OverflowQuery::default());
    let read = get_bucket_overflow(state(), auth(), path(), query).await;
    let set = put_bucket_overflow(state(), auth(), path(), body).await;
    let cleared = delete_bucket_overflow(state(), auth(), path()).await;
    [
        read.expect_err("the read is refused"),
        set.expect_err("the new limits are refused"),
        cleared.expect_err("the clearing is refused"),
    ]
}

#[tokio::test]
async fn limits_round_trip() {
    let test = setup_state().await;
    let rule = link_bucket(&test).await;
    let unlimited = read(&test).await;
    assert_eq!((unlimited.limits, &unlimited.blocked), (None, &None));
    assert_eq!(unlimited.provider_buckets[0].objects, None);

    let stored = put(&test, limits(Some(100), None)).await.unwrap();
    assert_eq!(
        serde_json::to_value(&stored).unwrap(),
        json!({
            "bucket": "routed",
            "limits": { "max_objects": 100 },
            "provider_buckets": [{
                "import_id": rule.import_id.to_string(),
                "backend_id": rule.backend_id.to_string(),
                "bucket": "aruna-routed",
                "objects": 0,
                "bytes": 0,
                "open": true
            }]
        })
    );
    assert_eq!(read(&test).await, stored);
    // A later request replaces the limits whole.
    let replaced = put(&test, limits(None, Some(5_000))).await.unwrap();
    assert_eq!(replaced.limits, Some(limits(None, Some(5_000))));

    // Clearing keeps the provider bucket, and clearing again changes nothing.
    for _ in 0..2 {
        assert_eq!(clear(&test).await.unwrap(), StatusCode::NO_CONTENT);
        let cleared = read(&test).await;
        assert_eq!(cleared.limits, None);
        let linked: Vec<_> = (cleared.provider_buckets.iter())
            .map(|found| (found.bucket.as_str(), found.open))
            .collect();
        assert_eq!(linked, [("aruna-routed", true)]);
    }
}

#[tokio::test]
async fn failed_opening_kept() {
    // The test node reaches no provider, so the next provider bucket cannot open.
    let test = setup_state().await;
    let rule = link_bucket(&test).await;
    let file = ImportedObject::written(Ulid::from_parts(4, 4), "a.txt".to_string(), 7, None);
    let key = object_key(rule.import_id, "aruna-routed/a.txt");
    let row = file.to_bytes().unwrap().into();
    write_doc(&test.state.get_ctx(), IMPORTED_OBJECT_KEYSPACE, key, row).await;

    let stored = put(&test, limits(Some(1), None)).await.unwrap();
    assert_eq!(stored.limits, Some(limits(Some(1), None)));
    assert!(stored.failure.is_some(), "{stored:?}");
    let [found] = stored.provider_buckets.as_slice() else {
        panic!("the one provider bucket stays: {stored:?}");
    };
    let counted = (found.objects, found.bytes, found.open);
    assert_eq!(counted, (Some(1), Some(7), true));
}

#[tokio::test]
async fn refuses_bad_limits() {
    let test = setup_state().await;
    link_bucket(&test).await;
    for body in [
        limits(None, None),
        limits(Some(0), None),
        limits(Some(10), Some(0)),
    ] {
        let refused = put(&test, body).await;
        assert!(
            matches!(refused, Err(ServerError::BadRequestMessage(_))),
            "{body:?}"
        );
    }
    assert_eq!(read(&test).await.limits, None);
}

#[tokio::test]
async fn needs_whole_link() {
    // A bucket without a provider bucket of its own cannot open a next one.
    let test = setup_state().await;
    let refused = put(&test, limits(Some(10), None)).await;
    assert!(matches!(refused, Err(ServerError::BadRequestMessage(_))));
    let unlinked = read(&test).await;
    assert!(unlinked.provider_buckets.is_empty() && unlinked.blocked.is_some());
}

#[tokio::test]
async fn refuses_other_callers() {
    let test = setup_state().await;
    link_bucket(&test).await;
    // WRITE on the bucket alone is not enough.
    let (realm_id, node_id) = (test.state.get_realm_id(), test.state.get_node_id());
    let writer = AuthContext {
        path_restrictions: Some(vec![PathRestriction {
            pattern: bucket_permission_path(realm_id, test.group_id, node_id, &test.bucket),
            permission: Permission::WRITE,
        }]),
        ..test.auth.clone()
    };
    for auth in [&test.other_auth, &writer] {
        for refused in refusals(&test, auth, &test.bucket).await {
            assert!(matches!(refused, ServerError::Forbidden), "{refused:?}");
        }
    }
    for refused in refusals(&test, &test.auth, "missing").await {
        assert!(matches!(refused, ServerError::NotFound), "{refused:?}");
    }
    // The routes take `RealmAuth`, so the refusal is the extractor's.
    let anonymous = extract::<RealmAuth>(&test.state, None).await;
    assert_eq!(anonymous.err(), Some(StatusCode::UNAUTHORIZED));
    assert_eq!(read(&test).await.limits, None);
}

#[tokio::test]
async fn refuses_table_bucket() {
    let test = setup_state().await;
    let table = TableBucket {
        incarnation: 1,
        created_at_ms: 0,
        created_by: test.auth.user_id,
    };
    let key = bucket_key(&test.bucket).into();
    let row = table.to_bytes().unwrap().into();
    write_doc(&test.state.get_ctx(), TABLE_BUCKET_KEYSPACE, key, row).await;
    for refused in refusals(&test, &test.auth, &test.bucket).await {
        assert!(
            matches!(
                refused,
                ServerError::Refused(StatusCode::CONFLICT, "table_bucket", _)
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn shows_open_failure() {
    let (import_id, backend_id) = (Ulid::from_parts(2, 2), Ulid::from_parts(3, 3));
    let status = OverflowStatus {
        limits: Some(BucketLimits {
            max_objects: Some(10),
            max_bytes: Some(20),
        }),
        failure: Some(OpenFailure {
            reason: "The storage could not be reached.".to_string(),
            at_ms: 7,
        }),
        blocked: Some("The storage is disabled.".to_string()),
        buckets: vec![ProviderBucket {
            import_id,
            backend_id,
            bucket: "aruna-routed".to_string(),
            objects: Some(10),
            bytes: Some(15),
            open: true,
        }],
    };
    let shown = BucketOverflowResponse::new("routed".to_string(), status);
    assert_eq!(
        serde_json::to_value(shown).unwrap(),
        json!({
            "bucket": "routed",
            "limits": { "max_objects": 10, "max_bytes": 20 },
            "failure": { "reason": "The storage could not be reached.", "at_ms": 7 },
            "blocked": "The storage is disabled.",
            "provider_buckets": [{
                "import_id": import_id.to_string(),
                "backend_id": backend_id.to_string(),
                "bucket": "aruna-routed",
                "objects": 10,
                "bytes": 15,
                "open": true
            }]
        })
    );
}

#[test]
fn openapi_lists_routes() {
    let openapi = serde_json::to_value(ApiDoc::openapi()).unwrap();
    let routes = &openapi["paths"]["/data/buckets/{bucket}/storage/overflow"];
    for (method, status) in [("get", "200"), ("put", "200"), ("delete", "204")] {
        let responses = &routes[method]["responses"];
        for status in [status, "403", "404", "409"] {
            assert!(responses[status].is_object(), "{method} {status}");
        }
    }
    assert!(routes["put"]["responses"]["400"].is_object());
}
