//! Tests key and cursor validation, error mapping, and time bucketing in the data tools.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::storage_errors::put_server_error;
use aruna_ops_data::s3::object::put::PutObjectError;
use std::sync::Arc;

fn body(result: CallToolResult) -> serde_json::Value {
    assert_eq!(result.is_error, Some(true));
    result
        .structured_content
        .expect("a tool error carries the structured body")
}

#[test]
fn key_rejects_traversal() {
    let text = body(validate_key("../secret").unwrap_err());
    assert_eq!(text["code"], "Bad request");
    assert!(
        text["error"]
            .as_str()
            .unwrap_or_default()
            .contains("relative key")
    );
    assert!(validate_key("reads/sample.fastq.gz").is_ok());
}

#[test]
fn bounded_bytes_range() {
    assert_eq!(bounded_bytes(None).unwrap(), MAX_TEXT_BYTES);
    assert_eq!(bounded_bytes(Some(1024)).unwrap(), 1024);
    assert!(bounded_bytes(Some(0)).is_err());
    assert!(bounded_bytes(Some(MAX_TEXT_BYTES + 1)).is_err());
}

#[test]
fn object_error_forbidden() {
    let forbidden = body(object_error(crate::error::ServerError::Forbidden, "write"));
    assert!(
        forbidden["error"]
            .as_str()
            .unwrap_or_default()
            .contains("write permission")
    );
    assert_eq!(
        body(object_error(crate::error::ServerError::NotFound, "read"))["code"],
        "Not found"
    );
}

#[test]
fn bucket_error_maps() {
    assert!(
        body(map_bucket_error(GetBucketError::NotFound))["error"]
            .as_str()
            .unwrap_or_default()
            .contains("list_buckets")
    );
    assert_eq!(
        body(map_bucket_error(GetBucketError::Incomplete))["code"],
        "Internal error"
    );
}

#[test]
fn get_error_categories() {
    assert_eq!(
        body(map_get_error(GetObjectError::NoSuchKey))["code"],
        "Not found"
    );
    assert_eq!(
        body(map_get_error(GetObjectError::InvalidRange))["code"],
        "Bad request"
    );
    assert_eq!(
        body(map_get_error(GetObjectError::GovernedUnavailable))["code"],
        "Forbidden"
    );
    assert_eq!(
        body(map_get_error(GetObjectError::ReferenceSourceChanged))["code"],
        "Conflict"
    );
}

#[test]
fn put_error_categories() {
    assert_eq!(
        body(server_error(put_server_error(PutObjectError::MissingBody)))["code"],
        "Bad request"
    );
    assert_eq!(
        body(server_error(put_server_error(
            PutObjectError::QuotaExceeded {
                limit: 10,
                usage: 20
            }
        )))["code"],
        "Conflict"
    );
    assert_eq!(
        body(server_error(put_server_error(
            PutObjectError::PutObjectFailed
        )))["code"],
        "Internal error"
    );
}

fn sample(at: &str, bytes: u64) -> ObjectSample {
    ObjectSample {
        at: chrono::DateTime::parse_from_rfc3339(at)
            .expect("fixture timestamp")
            .with_timezone(&chrono::Utc),
        bytes,
    }
}

#[test]
fn weeks_start_monday() {
    // A Sunday belongs to the week that began on the preceding Monday.
    let samples = [
        sample("2026-01-04T23:59:59Z", 10),
        sample("2026-01-05T00:00:00Z", 20),
        sample("2026-01-11T12:00:00Z", 30),
    ];
    let folded = fold_buckets(&samples, BucketUnit::Week, 10);
    assert_eq!(
        folded.buckets,
        vec![
            TimeBucketOutput {
                start: "2025-12-29T00:00:00+00:00".to_string(),
                count: 1,
                bytes: 10,
            },
            TimeBucketOutput {
                start: "2026-01-05T00:00:00+00:00".to_string(),
                count: 2,
                bytes: 50,
            },
        ]
    );
    assert_eq!(folded.total_count, 3);
    assert_eq!(folded.total_bytes, 60);
    assert!(!folded.truncated);
}

#[test]
fn months_and_days() {
    let samples = [
        sample("2026-01-31T23:00:00Z", 1),
        sample("2026-02-01T00:00:00Z", 2),
    ];
    let months = fold_buckets(&samples, BucketUnit::Month, 10);
    assert_eq!(months.buckets.len(), 2);
    assert_eq!(months.buckets[0].start, "2026-01-01T00:00:00+00:00");
    assert_eq!(months.buckets[1].start, "2026-02-01T00:00:00+00:00");
    let days = fold_buckets(&samples, BucketUnit::Day, 10);
    assert_eq!(days.buckets[0].start, "2026-01-31T00:00:00+00:00");
}

#[test]
fn folds_empty_window() {
    let folded = fold_buckets(&[], BucketUnit::Day, 1);
    assert!(folded.buckets.is_empty());
    assert_eq!(folded.total_count, 0);
    assert!(!folded.truncated);
}

#[test]
fn caps_bucket_count() {
    // Beyond the cap the series is cut, but the totals still cover it.
    let samples = [
        sample("2026-01-01T00:00:00Z", 1),
        sample("2026-01-02T00:00:00Z", 2),
        sample("2026-01-03T00:00:00Z", 4),
    ];
    let folded = fold_buckets(&samples, BucketUnit::Day, 2);
    assert_eq!(folded.buckets.len(), 2);
    assert!(folded.truncated);
    assert_eq!(folded.total_count, 3);
    assert_eq!(folded.total_bytes, 7);
}

#[test]
fn bound_rejects_garbage() {
    assert!(parse_bound("since", Some("yesterday")).is_err());
    assert!(parse_bound("since", None).unwrap().is_none());
    assert!(
        parse_bound("until", Some("2026-01-01T00:00:00Z"))
            .unwrap()
            .is_some()
    );
}

#[test]
fn filenames_drop_prefix() {
    assert_eq!(filename_of("results/run-1/chart.png"), "chart.png");
    assert_eq!(filename_of("chart.png"), "chart.png");
    assert_eq!(filename_of("results/"), "results");
}

#[test]
fn head_error_categories() {
    assert_eq!(
        body(map_head_error(HeadObjectError::NoSuchKey))["code"],
        "Not found"
    );
    assert!(
        body(map_head_error(HeadObjectError::NoSuchVersion))["error"]
            .as_str()
            .unwrap_or_default()
            .contains("version_id")
    );
    assert_eq!(
        body(map_head_error(HeadObjectError::HeadObjectFailed))["code"],
        "Internal error"
    );
}

#[test]
fn search_kind_names() {
    assert_eq!(SearchKind::Documents.as_str(), "documents");
    assert_eq!(SearchKind::Buckets.as_str(), "buckets");
    assert_eq!(SearchKind::Groups.as_str(), "groups");
    assert_eq!(SearchKind::Users.as_str(), "users");
}

// A write refusal keeps its meaning for the caller: a bad body is the caller's to fix, a
// quota a conflict, a rebuild or a moved range retryable, everything else this node's fault.
#[test]
fn put_errors_mapped() {
    use crate::error::ServerError;
    use aruna_ops_data::distribution::guard::GuardError;
    for error in [
        PutObjectError::MissingBody,
        PutObjectError::IncompleteBody,
        PutObjectError::Unmapped,
    ] {
        assert!(matches!(
            put_server_error(error),
            ServerError::BadRequestReason(_)
        ));
    }
    let quota = PutObjectError::QuotaExceeded { limit: 1, usage: 2 };
    assert!(matches!(put_server_error(quota), ServerError::Conflict(_)));
    let rebuilding = put_server_error(PutObjectError::UsageRebuilding);
    assert!(matches!(
        rebuilding,
        ServerError::ServiceUnavailableReason(_)
    ));
    let set_id = ulid::Ulid::from_bytes([3; 16]);
    let moved = put_server_error(PutObjectError::Distribution(GuardError::RecordMissing(
        set_id,
    )));
    assert!(!matches!(moved, ServerError::InternalError(_)));
    let taken = put_server_error(PutObjectError::ObjectExists);
    assert!(matches!(
        taken,
        ServerError::Refused(http::StatusCode::CONFLICT, "name_taken", _)
    ));
    for error in [
        PutObjectError::InvalidOperationState,
        PutObjectError::NoTransactionFound,
        PutObjectError::MissingOutput,
        PutObjectError::MissingHash("blake3".to_string()),
        PutObjectError::InvalidPreassignedVersion,
        PutObjectError::PutObjectFailed,
    ] {
        assert!(matches!(
            put_server_error(error),
            ServerError::InternalError(_)
        ));
    }
    // A write that lost its expected head or guard to a concurrent change is a conflict.
    for error in [PutObjectError::HeadChanged, PutObjectError::FenceTaken] {
        assert!(matches!(put_server_error(error), ServerError::Conflict(_)));
    }
}

// A refusal S3 answers clearly is never this node's fault here either, also when a source file
// is staged, and no answer names the storage backend.
#[test]
fn put_refusals_mapped() {
    use aruna_core::errors::BlobError;
    use aruna_core::structs::storage::blob::BackendRef;
    use aruna_core::structs::storage::routing::RoutingError;
    use aruna_ops_data::distribution::guard::GuardError;
    use aruna_ops_data::s3::purge_fence::PurgeFenceError;
    use aruna_ops_data::staging::snapshot::MaterializeSnapshotError;
    use aruna_ops_identity::placement::policy::gate::PolicyGateError;
    let refusals = || {
        let moved = GuardError::RecordMissing(ulid::Ulid::from_bytes([3; 16]));
        let full = RoutingError::BackendFull(BackendRef::Node("cellar".to_string()));
        [
            (PutObjectError::RoutingFailed(full), 409),
            (PutObjectError::PolicyGate(PolicyGateError::NoSubject), 400),
            (PutObjectError::PurgeFence(PurgeFenceError::Suspended), 503),
            (PurgeFenceError::Distribution(moved).into(), 503),
            (PutObjectError::BlobWriteFailed(BlobError::PathTaken), 503),
            (PutObjectError::BlobWriteFailed(BlobError::KeyTooLong), 400),
            (PutObjectError::UsageRebuilding, 503),
        ]
    };
    for (error, status) in refusals() {
        let answer = put_server_error(error);
        assert_eq!(answer.status_code(), status, "{answer:?}");
        assert!(!answer.public_message().contains("cellar"), "{answer:?}");
    }
    for (error, status) in refusals() {
        let answer = ServerError::from(MaterializeSnapshotError::Write(error));
        assert_eq!(answer.status_code(), status, "{answer:?}");
    }
}

// A version held only by other members is this node's failure to read, never a missing key.
#[test]
fn held_read_internal() {
    let held = aruna_ops_data::distribution::held::HeldElsewhere {
        set_id: ulid::Ulid::from_bytes([4; 16]),
        version_id: ulid::Ulid::from_bytes([5; 16]),
        identity: [6; 32],
        blake3: None,
        size: 1,
        metadata: HashMap::new(),
        version_created_at: None,
        source_policies: Vec::new(),
    };
    let error = body(map_get_error(GetObjectError::HeldElsewhere(Box::new(held))));
    assert_eq!(error["code"], "Internal error");
}

// An ordinary bucket's listing shows neither a link to a target the caller cannot read nor
// a key the caller's bearer denies, and no cursor names either of them.
#[tokio::test]
async fn lists_readable_objects() {
    use aruna_core::structs::identity::auth::PathRestriction;
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use rmcp::handler::server::wrapper::Parameters;
    let node = crate::tests::distributed::node_state().await;
    let bucket = crate::tests::distributed::BUCKET;
    let info = crate::lookup::bucket_info(&node.state, bucket)
        .await
        .unwrap();
    for key in ["a.md", "secret.md", "z.md"] {
        let input = WriteObjectInput {
            node_id: None,
            bucket: bucket.to_string(),
            key: key.to_string(),
            text: "x".to_string(),
            content_type: None,
        };
        store_text(&node.state, &node.owner, &info, input, Default::default())
            .await
            .unwrap();
    }
    crate::tests::distributed::hidden_link(&node, "link.md").await;
    let state = &node.state;
    let root = bucket_permission_path(
        state.get_realm_id(),
        node.group_id,
        state.get_node_id(),
        bucket,
    );
    let rule = |pattern: String, permission| PathRestriction {
        pattern,
        permission,
    };
    let auth = AuthContext {
        path_restrictions: Some(vec![
            rule(root.clone(), Permission::READ),
            rule(format!("{root}/**"), Permission::READ),
            rule(format!("{root}/secret.md"), Permission::DENY),
        ]),
        ..node.owner.clone()
    };
    let server = McpServer::new(node.state.clone());
    let (mut cursor, mut keys) = (None, Vec::new());
    for _ in 0..6 {
        let (mut parts, ()) = http::Request::new(()).into_parts();
        parts.extensions.insert(Some(auth.clone()));
        parts
            .extensions
            .insert(None::<crate::auth::ValidatedBearer>);
        let input = ListObjectsInput {
            node_id: None,
            bucket: bucket.to_string(),
            prefix: None,
            cursor: cursor.take(),
            limit: Some(2),
        };
        let listed = server
            .list_objects(Extension(parts), Parameters(input))
            .await
            .unwrap()
            .0;
        keys.extend(listed.objects.iter().map(|object| object.key.clone()));
        cursor = listed.next_cursor;
        let Some(cursor) = &cursor else { break };
        let bytes = URL_SAFE_NO_PAD.decode(cursor).unwrap_or_default();
        for hidden in [&b"secret"[..], b"link"] {
            assert!(!bytes.windows(hidden.len()).any(|window| window == hidden));
        }
    }
    assert_eq!(keys, vec!["a.md", "z.md"]);
}

// While the coordinator of the bucket's one range cannot answer, this node's copy lists it, and
// the answer names the range as stale, as the REST listing does.
#[tokio::test]
async fn stale_copy_named() {
    use crate::tests::distributed::{
        BUCKET, CLOSED_API, PEER, node_id, node_state, publish_api, replicate,
    };
    use rmcp::handler::server::wrapper::Parameters;
    let node = node_state().await;
    let info = crate::lookup::bucket_info(&node.state, BUCKET)
        .await
        .unwrap();
    let input = WriteObjectInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        key: "a.md".to_string(),
        text: "x".to_string(),
        content_type: None,
    };
    store_text(&node.state, &node.owner, &info, input, Default::default())
        .await
        .unwrap();
    let snapshot = replicate(&node.state, node.group_id, BUCKET).await;
    publish_api(&node.state, node_id(PEER), CLOSED_API).await;
    let server = McpServer::new(node.state.clone());
    let input = ListObjectsInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        prefix: None,
        cursor: None,
        limit: None,
    };
    let listed = server.list_objects(Extension(caller(&node.owner)), Parameters(input));
    let listed = listed.await.unwrap().0;
    assert_eq!(listed.objects[0].key, "a.md");
    let range_id = snapshot.config.ranges[0].range_id.to_string();
    assert_eq!(listed.stale_ranges, [range_id]);
}

mod distributed {
    //! The data tools on a member of a distributed bucket.
    use super::*;
    use crate::tests::members::{BUCKET, Members, members};
    use aruna_core::structs::identity::auth::NodeCapabilities;
    use rmcp::handler::server::wrapper::Parameters;

    async fn server(members: &Members, on: usize) -> McpServer {
        let node = &members.nodes[on];
        let capabilities = NodeCapabilities::user_node(members.realm_id).unwrap();
        let state = crate::tests::routes::test_state(
            node.context.clone(),
            members.realm_id,
            node.node_id(),
            capabilities,
        )
        .await;
        McpServer::new(Arc::new(state))
    }

    fn parts(members: &Members) -> http::request::Parts {
        let auth = AuthContext {
            user_id: members.user.user_identity,
            realm_id: members.realm_id,
            path_restrictions: None,
            session: None,
        };
        let (mut parts, ()) = http::Request::new(()).into_parts();
        parts.extensions.insert(Some(auth));
        parts
            .extensions
            .insert(None::<crate::auth::ValidatedBearer>);
        parts
    }

    fn write(key: &str) -> WriteObjectInput {
        WriteObjectInput {
            node_id: None,
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            text: "noted".to_string(),
            content_type: None,
        }
    }

    /// Writes a link at `key` on the first member to a target in a group the user cannot read.
    async fn hidden_link(members: &Members, key: &str) {
        use aruna_core::structs::storage::link::LinkTarget;
        use aruna_core::structs::storage::replication::VersionedObjectArn;
        use aruna_ops_data::s3::object::reference::{ReferenceWrite, WriteReferenceOperation};
        let node = &members.nodes[0];
        let target = LinkTarget {
            arn: VersionedObjectArn {
                realm_id: members.realm_id,
                node_id: node.node_id(),
                bucket: "other".to_string(),
                key: "x".to_string(),
                version: ulid::Ulid::from_parts(5, 5),
            },
            group_id: ulid::Ulid::from_parts(9, 9),
        };
        let write = ReferenceWrite {
            job_id: None,
            preassigned_version_id: None,
            group_id: members.group_id,
            user_id: members.user.user_identity,
            realm_id: members.realm_id,
            node_id: node.node_id(),
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            expected_bucket: None,
            version_source: target.binding(),
            metadata: aruna_core::structs::execution::source_access::SourceMetadata {
                content_length: 1,
                content_type: None,
                etag: Some(target.arn.version.to_string()),
                last_modified: None,
                source_version: None,
                digests: Default::default(),
            },
            inherited_policies: Vec::new(),
            connector_guard: None,
            restrictions: None,
            mirror_guards: Vec::new(),
        };
        aruna_runner::driver::drive(
            WriteReferenceOperation::new(
                write,
                std::time::SystemTime::now(),
                ulid::Ulid::generate(),
            ),
            &node.context,
        )
        .await
        .unwrap();
    }

    // A text write to a key this member coordinates is stored here as a new version, and the
    // listing of the range it keeps shows it.
    #[tokio::test]
    async fn writes_and_lists() {
        let members = members(3, &["h", "p"], 0).await;
        let server = server(&members, 0).await;
        let written = server
            .write_object(Extension(parts(&members)), Parameters(write("a/note")))
            .await
            .unwrap()
            .0;
        assert_eq!((written.key.as_str(), written.size), ("a/note", 5));
        // A link to a target the caller cannot read stays out of the range's listing.
        hidden_link(&members, "a/secret").await;
        let input = ListObjectsInput {
            node_id: None,
            bucket: BUCKET.to_string(),
            prefix: Some("a/".to_string()),
            cursor: None,
            limit: None,
        };
        let listed = server
            .list_objects(Extension(parts(&members)), Parameters(input))
            .await
            .unwrap()
            .0;
        let keys: Vec<&str> = listed
            .objects
            .iter()
            .map(|object| object.key.as_str())
            .collect();
        assert_eq!(keys, ["a/note"]);
        assert_eq!(listed.objects[0].size, Some(5));
    }

    // A text write to a key another member coordinates is relayed under the caller's own
    // bearer token, which that member checks; without a token, or while the member cannot be
    // reached, the write fails and nothing is stored here.
    #[tokio::test]
    async fn relay_needs_coordinator() {
        let members = members(3, &["h", "p"], 0).await;
        let server = server(&members, 0).await;
        let mut bearer = parts(&members);
        let token = crate::auth::ValidatedBearer::new_for_test("caller-token");
        bearer.extensions.insert(Some(token));
        for (parts, code) in [
            (parts(&members), "Not authorized"),
            (bearer, "Service unavailable"),
        ] {
            let written = server
                .write_object(Extension(parts), Parameters(write("k/note")))
                .await;
            let Err(refused) = written else {
                panic!("the write cannot reach its coordinator");
            };
            assert_eq!(super::body(refused)["code"], code);
        }
        let node = &members.nodes[0];
        let input = HeadObjectInput {
            bucket: BUCKET.to_string(),
            key: "k/note".to_string(),
            version_id: None,
        };
        let head = drive(HeadObjectOperation::new(input), &node.context).await;
        assert!(head.is_err(), "nothing is stored on the relaying member");
    }
}

// The bucket list shows what the bucket search shows: a public bucket of another group joins
// the caller's own; a closed bucket or one a deny policy hides, also for MCP only, is left out.
#[tokio::test]
async fn lists_readable_buckets() {
    use crate::tests::distributed::{bucket_info, node_state, write};
    use crate::tests::routes::{open_paths, seed_group_docs};
    use aruna_core::keyspaces::{REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE};
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    use rmcp::handler::server::wrapper::Parameters;
    let node = node_state().await;
    let (state, realm_id) = (&node.state, node.state.get_realm_id());
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: node.owner.user_id,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(state.get_node_id(), RealmNodeKind::Server);
    config.request_policies = vec![
        RequestPolicy {
            policy_id: ulid::Ulid::from_parts(3, 3),
            name: "hide-bucket".to_string(),
            kind: PolicyKind::Deny,
            when: None,
            expression: "path.endsWith('/hidden')".to_string(),
            enabled: true,
        },
        RequestPolicy {
            policy_id: ulid::Ulid::from_parts(3, 4),
            name: "hide-from-mcp".to_string(),
            kind: PolicyKind::Deny,
            when: None,
            expression: "operation == 'mcp:list_buckets' && path.endsWith('/closed-data')"
                .to_string(),
            enabled: true,
        },
    ];
    let config = config.to_bytes(&actor).unwrap();
    write(
        state,
        REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        config,
    )
    .await;
    let other = ulid::Ulid::from_bytes([21; 16]);
    let stranger = Actor {
        user_id: node.stranger.user_id,
        ..actor
    };
    let context = state.get_ctx();
    seed_group_docs(
        &context,
        realm_id,
        &stranger,
        other,
        "other",
        stranger.user_id,
    )
    .await;
    for (bucket, group_id) in [
        ("hidden", node.group_id),
        ("open-data", other),
        ("closed-data", other),
    ] {
        let info = bucket_info(group_id, None).to_bytes().unwrap();
        write(state, S3_BUCKET_KEYSPACE, bucket.as_bytes().to_vec(), info).await;
    }
    let open = bucket_permission_path(realm_id, other, state.get_node_id(), "open-data");
    open_paths(&context, &stranger, other, &[open]).await;
    let server = McpServer::new(state.clone());
    for (auth, expected) in [
        (&node.owner, &["open-data", "routed"][..]),
        (&node.stranger, &["open-data"][..]),
    ] {
        let input = Parameters(ListBucketsInput::default());
        let listed = server.list_buckets(Extension(caller(auth)), input).await;
        let listed = listed.unwrap().0;
        let names: Vec<&str> = listed
            .buckets
            .iter()
            .map(|hit| hit.bucket.as_str())
            .collect();
        assert_eq!(names, expected);
        assert_eq!(listed.buckets[0].node_id, state.get_node_id().to_string());
    }
}

/// Writes `key` as a reference to an external file, which keeps no blob on this node.
async fn external_reference(node: &crate::tests::distributed::Node, key: &str) {
    use aruna_core::structs::execution::source_access::SourceMetadata;
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::execution::staging::{
        PortableSourceDescriptor, StagingStrategy, VersionSourceBinding,
    };
    use aruna_ops_data::s3::object::reference::{ReferenceWrite, WriteReferenceOperation};
    let descriptor = PortableSourceDescriptor {
        kind: SourceConnectorKind::Http,
        public_config: HashMap::new(),
        source_path: "https://ftp.ncbi.nlm.nih.gov/genomes/all/x.fna".to_string(),
        version_selector: None,
        capabilities: Vec::new(),
        origin_node_id: None,
        namespace: None,
        root: None,
    };
    let write = ReferenceWrite {
        job_id: None,
        preassigned_version_id: None,
        group_id: node.group_id,
        user_id: node.owner.user_id,
        realm_id: node.owner.realm_id,
        node_id: node.state.get_node_id(),
        bucket: crate::tests::distributed::BUCKET.to_string(),
        key: key.to_string(),
        expected_bucket: None,
        version_source: VersionSourceBinding {
            strategy: StagingStrategy::Reference,
            descriptor,
            connector_id: None,
            mirrors: Vec::new(),
        },
        metadata: SourceMetadata {
            content_length: 7,
            content_type: Some("text/plain".to_string()),
            etag: Some("ref".to_string()),
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        },
        inherited_policies: Vec::new(),
        connector_guard: None,
        restrictions: None,
        mirror_guards: Vec::new(),
    };
    aruna_runner::driver::drive(
        WriteReferenceOperation::new(write, std::time::SystemTime::now(), ulid::Ulid::generate()),
        &node.state.get_ctx(),
    )
    .await
    .unwrap();
}

// READ that a public role grants on a prefix lists that prefix, external references included,
// as the REST listing does; the bucket root stays refused.
#[tokio::test]
async fn lists_public_prefix() {
    use crate::tests::distributed::{BUCKET, node_state};
    use aruna_core::structs::identity::auth::Actor;
    use rmcp::handler::server::wrapper::Parameters;
    let node = node_state().await;
    let info = crate::lookup::bucket_info(&node.state, BUCKET)
        .await
        .unwrap();
    for key in ["closed.md", "open/b.md"] {
        let input = WriteObjectInput {
            node_id: None,
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            text: "x".to_string(),
            content_type: None,
        };
        store_text(&node.state, &node.owner, &info, input, Default::default())
            .await
            .unwrap();
    }
    external_reference(&node, "open/ref.fna").await;
    let state = &node.state;
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    let open = object_permission_path(realm_id, node.group_id, node_id, BUCKET, "open/**");
    let actor = Actor {
        node_id,
        user_id: node.owner.user_id,
        realm_id,
    };
    crate::tests::routes::open_paths(&state.get_ctx(), &actor, node.group_id, &[open]).await;
    let server = McpServer::new(state.clone());
    let list = |prefix: Option<&str>| ListObjectsInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        prefix: prefix.map(str::to_string),
        cursor: None,
        limit: None,
    };
    let stranger = || Extension(caller(&node.stranger));
    let listed = server.list_objects(stranger(), Parameters(list(Some("open/"))));
    let listed = listed.await.unwrap().0;
    let keys: Vec<&str> = listed
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect();
    assert_eq!(keys, ["open/b.md", "open/ref.fna"]);
    let root = server
        .list_objects(stranger(), Parameters(list(None)))
        .await;
    let Err(root) = root else {
        panic!("the bucket root stays refused");
    };
    assert_eq!(body(root)["code"], "Forbidden");
    let aggregate = AggregateObjectsInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        prefix: Some("open/".to_string()),
        bucket_by: BucketUnit::Day,
        since: None,
        until: None,
        max_buckets: None,
    };
    let counted = server.aggregate_objects(stranger(), Parameters(aggregate));
    assert_eq!(counted.await.unwrap().0.scanned, 2);
    let stat = StatObjectInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        key: "open/ref.fna".to_string(),
        version_id: None,
    };
    let stat = server
        .stat_object(stranger(), Parameters(stat))
        .await
        .unwrap()
        .0;
    assert_eq!((stat.size, stat.content_type.as_str()), (7, "text/plain"));
}

// An exact grant on one key admits that key as a prefix, but the aggregate counts only what the
// caller may read, as the REST listing shows it, not a longer key behind the same prefix.
#[tokio::test]
async fn aggregate_hides_keys() {
    use crate::tests::distributed::{BUCKET, node_state};
    use aruna_core::structs::identity::auth::Actor;
    use rmcp::handler::server::wrapper::Parameters;
    let node = node_state().await;
    let info = crate::lookup::bucket_info(&node.state, BUCKET)
        .await
        .unwrap();
    for key in ["open.txt", "open.txt.secret"] {
        let input = WriteObjectInput {
            node_id: None,
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            text: "x".to_string(),
            content_type: None,
        };
        store_text(&node.state, &node.owner, &info, input, Default::default())
            .await
            .unwrap();
    }
    let state = &node.state;
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    let open = object_permission_path(realm_id, node.group_id, node_id, BUCKET, "open.txt");
    let actor = Actor {
        node_id,
        user_id: node.owner.user_id,
        realm_id,
    };
    crate::tests::routes::open_paths(&state.get_ctx(), &actor, node.group_id, &[open]).await;
    let server = McpServer::new(state.clone());
    let aggregate = AggregateObjectsInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        prefix: Some("open.txt".to_string()),
        bucket_by: BucketUnit::Day,
        since: None,
        until: None,
        max_buckets: None,
    };
    let counted =
        server.aggregate_objects(Extension(caller(&node.stranger)), Parameters(aggregate));
    let counted = counted.await.unwrap().0;
    assert_eq!((counted.scanned, counted.total_count), (1, 1));
}

// A mostly unreadable bucket ends the aggregate after a bounded number of listing pages, hidden
// entries included, and reports it as truncated without saying how many entries were hidden.
#[tokio::test]
async fn aggregate_work_bounded() {
    use crate::tests::distributed::{BUCKET, node_state, write};
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::storage::blob::{BlobHeadKey, CurrentVersionPointer, VersionKey};
    use rmcp::handler::server::wrapper::Parameters;
    let node = node_state().await;
    let state = &node.state;
    let info = crate::lookup::bucket_info(state, BUCKET).await.unwrap();
    let input = WriteObjectInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        key: "a.md".to_string(),
        text: "x".to_string(),
        content_type: None,
    };
    let stored = store_text(state, &node.owner, &info, input, Default::default());
    let version_id = ulid::Ulid::from_string(&stored.await.unwrap().version_id).unwrap();
    let row = VersionKey::new(BUCKET, "a.md", version_id)
        .to_bytes()
        .unwrap();
    let read = StorageEffect::Read {
        key_space: BLOB_VERSIONS_KEYSPACE,
        key: row.into(),
        txn_id: None,
    };
    let event = state
        .get_ctx()
        .storage_handle
        .send_storage_effect(read)
        .await;
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(version),
        ..
    }) = event
    else {
        panic!("the stored version is readable");
    };
    // More hidden keys than the aggregate may examine, each a version of the same stored blob.
    for index in 0..MAX_SCAN_OBJECTS + 1 {
        let key = format!("a.md.{index:06}");
        let version_id = ulid::Ulid::generate();
        let head = BlobHeadKey::new(BUCKET, &key).to_bytes().unwrap();
        let pointer = CurrentVersionPointer::new(version_id).to_bytes().unwrap();
        write(state, BLOB_HEAD_KEYSPACE, head, pointer).await;
        let row = VersionKey::new(BUCKET, &key, version_id)
            .to_bytes()
            .unwrap();
        write(state, BLOB_VERSIONS_KEYSPACE, row, version.to_vec()).await;
    }
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    let open = object_permission_path(realm_id, node.group_id, node_id, BUCKET, "a.md");
    let actor = Actor {
        node_id,
        user_id: node.owner.user_id,
        realm_id,
    };
    crate::tests::routes::open_paths(&state.get_ctx(), &actor, node.group_id, &[open]).await;
    let server = McpServer::new(state.clone());
    let aggregate = AggregateObjectsInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        prefix: Some("a.md".to_string()),
        bucket_by: BucketUnit::Day,
        since: None,
        until: None,
        max_buckets: None,
    };
    let counted =
        server.aggregate_objects(Extension(caller(&node.stranger)), Parameters(aggregate));
    let counted = counted.await.unwrap().0;
    assert_eq!((counted.scanned, counted.truncated), (1, true));
}

// A group policy on the MCP tool's parameters applies to every listed bucket of the group: a
// deny of continuation pages hides the group's buckets there, while the first page lists them.
#[tokio::test]
async fn continuation_policy_applies() {
    use crate::tests::distributed::{bucket_info, node_state, write};
    use aruna_core::keyspaces::{AUTH_KEYSPACE, REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE};
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    use rmcp::handler::server::wrapper::Parameters;
    let node = node_state().await;
    let (state, realm_id) = (&node.state, node.state.get_realm_id());
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: node.owner.user_id,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(state.get_node_id(), RealmNodeKind::Server);
    let config = config.to_bytes(&actor).unwrap();
    write(
        state,
        REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        config,
    )
    .await;
    let owner = node.owner.user_id;
    let mut group = GroupAuthorizationDocument::default_group_doc(owner, realm_id, node.group_id);
    group.policies = vec![RequestPolicy {
        policy_id: ulid::Ulid::from_parts(8, 8),
        name: "first-page-only".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "operation == 'mcp:list_buckets' && 'cursor' in params".to_string(),
        enabled: true,
    }];
    let group = group.to_bytes(&actor).unwrap();
    write(
        state,
        AUTH_KEYSPACE,
        node.group_id.to_bytes().to_vec(),
        group,
    )
    .await;
    // More buckets than one page holds, so the first page ends with a cursor.
    for index in 0..BUCKET_PAGE {
        let info = bucket_info(node.group_id, None).to_bytes().unwrap();
        let name = format!("page-{index:03}");
        write(state, S3_BUCKET_KEYSPACE, name.into_bytes(), info).await;
    }
    let server = McpServer::new(state.clone());
    let first = Parameters(ListBucketsInput::default());
    let first = server
        .list_buckets(Extension(caller(&node.owner)), first)
        .await;
    let first = first.unwrap().0;
    assert_eq!(first.buckets.len(), BUCKET_PAGE);
    let cursor = first.next_cursor.expect("a second page follows");
    let next = Parameters(ListBucketsInput {
        cursor: Some(cursor),
    });
    let next = server
        .list_buckets(Extension(caller(&node.owner)), next)
        .await;
    let names: Vec<String> = next
        .unwrap()
        .0
        .buckets
        .into_iter()
        .map(|hit| hit.bucket)
        .collect();
    assert!(names.is_empty(), "{names:?}");
}
