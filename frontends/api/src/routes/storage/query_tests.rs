//! Tests the query routes' request reading and refusals: formats by extension, result expiry
//! presence, the grant's narrow scope and the status of each worker outcome.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;

use super::*;

#[test]
fn unknown_formats_refused() {
    assert!(input_file("data", "runs/a.parquet", None).is_ok());
    assert_eq!(
        input_file("data", "a.csv.gz", None).unwrap().compression,
        FileCompression::Gzip
    );
    for key in ["a.txt", "a.parquet.gz", "noext"] {
        assert!(
            matches!(
                input_file("data", key, None),
                Err(ServerError::BadRequestReason(_))
            ),
            "{key}"
        );
    }
}

#[test]
fn expiry_null_keeps() {
    let parse = |json: &str| {
        serde_json::from_str::<SqlOutput>(json)
            .unwrap()
            .expires_in_seconds
    };
    assert_eq!(parse(r#"{"bucket":"b","format":"parquet"}"#), None);
    assert_eq!(
        parse(r#"{"bucket":"b","format":"parquet","expires_in_seconds":null}"#),
        Some(None)
    );
    assert_eq!(
        parse(r#"{"bucket":"b","format":"csv","expires_in_seconds":600}"#),
        Some(Some(600))
    );
}

#[test]
fn sources_read_untagged() {
    let request: SqlRequest = serde_json::from_str(
        r#"{"sql":"SELECT 1","tables":{"a":{"key":"x.parquet"},"b":{"prefix":"runs/","format":"json_lines"}}}"#,
    )
    .unwrap();
    assert!(matches!(request.tables["a"], TableSource::Key { .. }));
    assert!(matches!(
        request.tables["b"],
        TableSource::Prefix {
            format: SourceFormat::JsonLines,
            ..
        }
    ));
    assert_eq!(request.format, InlineFormat::Json);
}

#[test]
fn grants_stay_narrow() {
    // A worker may read exactly the admitted keys, never past the caller's own token.
    let realm = RealmId::from_bytes([1; 32]);
    let auth = AuthContext::new(UserId::local(Ulid(5), realm), realm);
    let info = BucketInfo {
        group_id: Ulid(3),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: None,
    };
    let token = TokenGrant {
        token_hash: "hash".to_string(),
        issuer: realm,
        issued_at_secs: 0,
        expires_at_secs: u64::MAX / 1000,
        via: None,
    };
    let reach = vec![ReadReach::File("runs/a.csv".to_string())];
    let grant = grant(&auth, token.clone(), (&info, 9), "data", reach);

    assert_eq!(grant.auth, auth);
    assert_eq!(grant.owner, GrantOwner::Caller(token));
    assert!(grant.reads("data", Some("runs/a.csv")).is_some());
    assert!(grant.reads("data", Some("runs/a.csv.bak")).is_none());
    assert!(grant.reads("data", Some("runs/b.csv")).is_none());
    assert!(grant.write.is_none());
    assert!(grant.reads.iter().all(|scope| scope.incarnation == 9));
    assert!(
        grant.expires_at_ms
            <= unix_timestamp_millis() + 2 * INTERACTIVE_DEADLINE.as_millis() as u64
    );
}

#[test]
fn readings_outlast_catalogs() {
    // A table read or job plan may run as long as a maintenance slot, unlike a SQL request.
    let realm = RealmId::from_bytes([1; 32]);
    let auth = AuthContext::new(UserId::local(Ulid(5), realm), realm);
    let info = BucketInfo {
        group_id: Ulid(3),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: None,
    };
    let keys = vec![ReadReach::Folder("_tables/lab/runs/".to_string())];
    let before = unix_timestamp_millis();
    let grant = reading_grant(&auth, GrantOwner::Node, (&info, 9), "tables", keys);
    let lasting = READING_DEADLINE.as_millis() as u64;
    assert!(grant.expires_at_ms >= before + lasting);
    assert!(grant.reads("tables", Some("_tables/lab/runs/x")).is_some());
}

#[test]
fn distributed_results_refused() {
    // A distributed bucket may route the result key to another member, where its fences fail.
    let realm = RealmId::from_bytes([1; 32]);
    let mut info = BucketInfo {
        group_id: Ulid(3),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: UserId::local(Ulid(5), realm),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: None,
    };
    assert!(undistributed(&info).is_ok());
    info.distribution = Some(
        aruna_core::structs::storage::distribution::DistributionBinding {
            set_id: Ulid(1),
            member_id: Ulid(2),
            incarnation: 1,
            revision: Default::default(),
        },
    );
    let refused = undistributed(&info).unwrap_err();
    assert_eq!(refused.status_code(), StatusCode::CONFLICT);
}

#[test]
fn worker_errors_map() {
    let status = |error| query_error(error).status_code();
    assert_eq!(
        status(QueryError::Refused("DDL".into())),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        status(QueryError::Failed("denied".into())),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(status(QueryError::Busy), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(status(QueryError::Deadline), StatusCode::GATEWAY_TIMEOUT);
}
