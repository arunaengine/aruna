//! Tests bucket search paging and the permission filters on its hits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::format::Compression;
use std::collections::{HashMap, HashSet};
use std::time::SystemTime;

use aruna_core::calls::ChildOutcome;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BUCKET_METADATA_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE,
    S3_BUCKET_KEYSPACE,
};
use aruna_core::structs::identity::auth::{Actor, Role};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmConfigDocument};
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::bucket_metadata::BucketMetadata;
use aruna_core::structs::storage::distribution::DistributionBinding;
use aruna_core::user::id::UserId;
use aruna_storage::storage;
use ulid::Ulid;

use super::*;
use crate::s3::bucket::local_search::{LocalBucketSearch, extras_valid};
use aruna_runner::driver::DriverContext;

fn scan_input(query: &str, limit: usize) -> SearchBucketsInput {
    let realm_id = RealmId::from_bytes([9u8; 32]);
    SearchBucketsInput {
        auth: AuthContext {
            user_id: UserId::nil(realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        },
        realm_id,
        node_id: iroh::SecretKey::from_bytes(&[10u8; 32]).public(),
        query: query.to_string(),
        key: None,
        extras: None,
        limit,
        group_id: None,
        start_after: None,
        database: false,
    }
}

fn bucket_entry(bucket: &str, group_id: GroupId) -> (Key, Value) {
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::nil(realm_id),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    (
        bucket.as_bytes().to_vec().into(),
        info.to_bytes().unwrap().into(),
    )
}

/// A bucket without metadata; every hit reads it.
fn searching(input: SearchBucketsInput) -> SearchBucketsOperation {
    SearchBucketsOperation::with_budget(input, SearchBucketsOperation::MAX_SCAN_ROWS)
}

fn allowed() -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<bool, AuthorizationError>(true)))
}

fn row(value: Option<Value>) -> IoResult {
    IoResult::Values(vec![value])
}

fn keyed_rows(values: Vec<(Key, Option<Value>)>) -> IoResult {
    IoResult::Values(values.into_iter().map(|(_, value)| value).collect())
}

fn page(rows: Vec<(Key, Value)>, next: Option<Key>) -> IoResult {
    IoResult::Page { rows, next }
}

/// Answers the running call and keeps the page once the search finished.
fn feed(
    operation: &mut SearchBucketsOperation,
    result: IoResult,
    output: &mut Option<SearchBucketsOutput>,
) {
    if let Next::Done(page) = operation.next(result).unwrap() {
        *output = Some(page);
    }
}

fn no_metadata() -> IoResult {
    keyed_rows(Vec::new())
}

#[test]
fn budget_keeps_position() {
    let mut operation = searching(scan_input("missing", 1));
    operation.first().unwrap();
    let mut output = None;
    let mut remaining = SearchBucketsOperation::MAX_SCAN_ROWS;
    let mut page = 0;
    while remaining > 0 {
        let page_len = SearchBucketsOperation::SCAN_LIMIT.min(remaining);
        let values = (0..page_len)
            .map(|row| {
                (
                    format!("other-{page:02}-{row:04}").into_bytes().into(),
                    Vec::<u8>::new().into(),
                )
            })
            .collect();
        feed(
            &mut operation,
            IoResult::Page {
                rows: values,
                next: Some(format!("cursor-{page}").into()),
            },
            &mut output,
        );
        remaining -= page_len;
        page += 1;
    }

    // The used-up budget ends the page where the scan stopped, not with an error.
    let output = output.expect("the search finished");
    assert!(output.hits.is_empty());
    assert_eq!(output.next_start_after, Some(b"cursor-1".to_vec().into()));
    assert_eq!(output.scanned_rows, SearchBucketsOperation::MAX_SCAN_ROWS);
}

#[test]
fn cursor_after_hit() {
    let group_id = Ulid::from_bytes([11u8; 16]);
    let mut operation = searching(scan_input("data", 1));
    operation.first().unwrap();
    let mut output = None;
    let effects = operation.next(page(
        vec![
            bucket_entry("data-a", group_id),
            bucket_entry("data-b", group_id),
        ],
        Some("data-b".as_bytes().to_vec().into()),
    ));
    assert!(matches!(&effects, Ok(Next::Call(IoCall::Child(_)))));

    feed(&mut operation, allowed(), &mut output);
    feed(&mut operation, row(None), &mut output);
    feed(&mut operation, no_metadata(), &mut output);

    let output = output.expect("the search finished");
    assert_eq!(output.hits.len(), 1);
    assert_eq!(output.hits[0].bucket, "data-a");
    assert_eq!(
        output.next_start_after,
        Some("data-a".as_bytes().to_vec().into())
    );
    assert_eq!(output.scanned_rows, 2);
}

// A role on the files of a whole bucket finds it by name, without a word of its metadata. A folder
// inside it, a search for databases, a visitor without an account and a call that needs the bucket
// itself do not.
#[test]
fn files_role_finds() {
    let refused = || IoResult::Child(ChildOutcome::new(Ok::<bool, AuthorizationError>(false)));
    let group = Ulid::from_bytes([11u8; 16]);
    let realm = RealmId::from_bytes([9u8; 32]);
    let user = UserId::local(Ulid::from_bytes([12u8; 16]), realm);
    let cases = [
        (Some(""), user, false, 1),
        (None, user, false, 0),
        (Some("a/"), user, false, 0),
        (Some(""), user, true, 0),
        (Some(""), UserId::nil(realm), false, 0),
    ];
    for (key, user_id, database, found) in cases {
        let mut input = scan_input("alpha", 10);
        input.key = key.map(str::to_string);
        input.auth.user_id = user_id;
        input.database = database;
        let mut operation = searching(input);
        operation.first().unwrap();
        let mut output = None;
        let rows = page(vec![bucket_entry("alpha", group)], None);
        feed(&mut operation, rows, &mut output);
        feed(&mut operation, refused(), &mut output);
        if found == 1 {
            feed(&mut operation, allowed(), &mut output);
            // The group's row is the last read: no metadata is asked for.
            feed(&mut operation, row(None), &mut output);
        }
        let output = output.expect("the search finished");
        assert_eq!(output.hits.len(), found, "{key:?} {user_id} {database}");
        assert!(output.hits.iter().all(|hit| hit.metadata.is_none()));
    }
}

#[test]
fn lists_group_buckets() {
    // An empty query lists every bucket; the group filter keeps one group's buckets.
    let (mine, other) = (Ulid::from_bytes([11u8; 16]), Ulid::from_bytes([12u8; 16]));
    let mut input = scan_input("", 10);
    input.group_id = Some(mine);
    let mut operation = searching(input);
    operation.first().unwrap();
    let mut output = None;
    feed(
        &mut operation,
        page(
            vec![
                bucket_entry("alpha", mine),
                bucket_entry("beta", other),
                bucket_entry("gamma", mine),
            ],
            None,
        ),
        &mut output,
    );
    for _ in 0..2 {
        feed(&mut operation, allowed(), &mut output);
        feed(&mut operation, row(None), &mut output);
        feed(&mut operation, no_metadata(), &mut output);
    }
    let output = output.expect("the search finished");
    let names: Vec<_> = output.hits.iter().map(|hit| hit.bucket.as_str()).collect();
    assert_eq!(names, ["alpha", "gamma"]);
    assert_eq!(output.next_start_after, None);
}

#[test]
fn names_member_set() {
    // Every member node answers its own hit; the set id tells them apart from ordinary ones.
    let group_id = Ulid::from_bytes([11u8; 16]);
    let set_id = Ulid::from_bytes([13u8; 16]);
    let (key, value) = bucket_entry("shared", group_id);
    let mut info = BucketInfo::from_bytes(&value).unwrap();
    info.distribution = Some(DistributionBinding {
        set_id,
        member_id: Ulid::from_bytes([14u8; 16]),
        incarnation: 1,
        revision: Default::default(),
    });
    let mut operation = searching(scan_input("", 10));
    operation.first().unwrap();
    let mut output = None;
    feed(
        &mut operation,
        page(
            vec![
                (key, info.to_bytes().unwrap().into()),
                bucket_entry("single", group_id),
            ],
            None,
        ),
        &mut output,
    );
    for _ in 0..2 {
        feed(&mut operation, allowed(), &mut output);
        feed(&mut operation, row(None), &mut output);
        feed(&mut operation, no_metadata(), &mut output);
    }
    let output = output.expect("the search finished");
    let sets: Vec<_> = output
        .hits
        .iter()
        .map(|hit| (hit.bucket.as_str(), hit.set_id))
        .collect();
    assert_eq!(sets, [("shared", Some(set_id)), ("single", None)]);
}

async fn write_value(
    context: &DriverContext,
    key_space: &'static str,
    key: Vec<u8>,
    value: Vec<u8>,
) {
    aruna_runner::testing::write_value(&context.storage_handle, key_space, key, value).await;
}

#[tokio::test]
async fn filters_permissions() {
    let storage_handle = storage::memory::MemoryStorage::open();
    let context = DriverContext {
        storage_handle,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let realm_id = RealmId::from_bytes([3u8; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[4u8; 32]).public();
    let owner = UserId::local(Ulid::from_bytes([5u8; 16]), realm_id);
    let outsider = UserId::local(Ulid::from_bytes([6u8; 16]), realm_id);
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    // Bulk policy loading fails closed without the realm config document.
    write_value(
        &context,
        REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        RealmConfigDocument::default_for_realm(realm_id, Vec::new())
            .to_bytes(&actor)
            .unwrap(),
    )
    .await;
    write_value(
        &context,
        AUTH_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        RealmAuthorizationDocument::default_realm_doc(realm_id)
            .to_bytes(&actor)
            .unwrap(),
    )
    .await;

    let public_group = Ulid::from_bytes([7u8; 16]);
    let private_group = Ulid::from_bytes([8u8; 16]);
    for (group_id, name, public_bucket) in [
        (public_group, "Public Group", Some("data-public")),
        (private_group, "Private Group", Some("data-private")),
    ] {
        let mut auth = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
        if let Some(bucket) = public_bucket.filter(|_| group_id == public_group) {
            let role_id = Ulid::generate();
            auth.roles.insert(
                role_id,
                Role {
                    role_id,
                    name: "public-reader".to_string(),
                    permissions: HashMap::from([(
                        bucket_permission_path(realm_id, group_id, node_id, bucket),
                        Permission::READ,
                    )]),
                    assigned_users: HashSet::from([UserId::nil(realm_id)]),
                },
            );
        }
        write_value(
            &context,
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec(),
            auth.to_bytes(&actor).unwrap(),
        )
        .await;
        let group = Group {
            display_name: name.to_string(),
            group_id,
            realm_id,
            roles: auth.roles.keys().copied().collect(),
            owner,
        };
        write_value(
            &context,
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group.to_bytes(&actor).unwrap(),
        )
        .await;
    }

    for (bucket, group_id) in [
        ("data-public", public_group),
        ("data-private", private_group),
        ("ws-data-temporary", public_group),
    ] {
        write_value(
            &context,
            S3_BUCKET_KEYSPACE,
            bucket.as_bytes().to_vec(),
            BucketInfo {
                group_id,
                created_at: SystemTime::UNIX_EPOCH,
                created_by: owner,
                cors_configuration: None,
                storage_routing: Vec::new(),
                placement_policies: Vec::new(),
                placement_policy_generation: 0,
                compression: Compression::Off,
                distribution: None,
            }
            .to_bytes()
            .unwrap(),
        )
        .await;
    }

    let hits = aruna_runner::driver::drive(
        LocalBucketSearch::new(SearchBucketsInput {
            auth: AuthContext {
                user_id: outsider,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            realm_id,
            node_id,
            query: "DATA".to_string(),
            key: None,
            extras: None,
            limit: 50,
            group_id: None,
            start_after: None,
            database: false,
        }),
        &context,
    )
    .await
    .unwrap()
    .hits;

    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].bucket, "data-public");
    assert_eq!(hits[0].group_name.as_deref(), Some("Public Group"));
    assert_eq!(
        hits[0].arn,
        ArunaArn::s3_bucket(realm_id, node_id, "data-public")
            .unwrap()
            .to_string()
    );

    // A database search keeps only buckets whose metadata marks them, and says who reads.
    for (bucket, database) in [("data-public", true), ("data-private", false)] {
        let stored = aruna_core::structs::storage::bucket_metadata::StoredMetadata {
            incarnation: 0,
            metadata: BucketMetadata {
                database,
                dataset: database.then(|| ulid::Ulid::from_bytes([9; 16])),
                ..BucketMetadata::default()
            },
        };
        write_value(
            &context,
            BUCKET_METADATA_KEYSPACE,
            bucket.as_bytes().to_vec(),
            stored.to_bytes().unwrap(),
        )
        .await;
    }
    let databases = aruna_runner::driver::drive(
        LocalBucketSearch::new(SearchBucketsInput {
            auth: AuthContext {
                user_id: owner,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            realm_id,
            node_id,
            query: String::new(),
            key: None,
            extras: None,
            limit: 50,
            group_id: None,
            start_after: None,
            database: true,
        }),
        &context,
    )
    .await
    .unwrap()
    .hits;
    assert_eq!(databases.len(), 1);
    assert_eq!(databases[0].bucket, "data-public");
    assert!(databases[0].public);
    let metadata = databases[0].metadata.as_ref().unwrap();
    assert_eq!(metadata.dataset, Some(ulid::Ulid::from_bytes([9; 16])));

    // A cut scan seals its position, which names the unreadable bucket it stopped at.
    let input = SearchBucketsInput {
        auth: AuthContext {
            user_id: outsider,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        realm_id,
        node_id,
        query: "DATA".to_string(),
        key: None,
        extras: None,
        limit: 50,
        group_id: None,
        start_after: None,
        database: false,
    };
    let cut =
        aruna_runner::driver::drive(LocalBucketSearch::with_budget(input.clone(), 1), &context)
            .await
            .unwrap();
    assert!(cut.hits.is_empty());
    let sealed = cut.scanned_to.expect("the scan was cut");
    assert!(!sealed.windows(12).any(|window| window == b"data-private"));
    let resumed = SearchBucketsInput {
        start_after: Some(sealed.clone().into()),
        ..input.clone()
    };
    let rest = aruna_runner::driver::drive(LocalBucketSearch::new(resumed), &context)
        .await
        .unwrap();
    let names: Vec<_> = rest.hits.iter().map(|hit| hit.bucket.as_str()).collect();
    assert_eq!(names, ["data-public"]);
    let mut forged = sealed;
    *forged.last_mut().unwrap() ^= 1;
    let forged = SearchBucketsInput {
        start_after: Some(forged.into()),
        ..input
    };
    // A position this node cannot open retires its scan instead of failing every page.
    let retired = aruna_runner::driver::drive(LocalBucketSearch::new(forged), &context)
        .await
        .unwrap();
    assert!(retired.retired && retired.hits.is_empty() && retired.scanned_to.is_none());
}

#[test]
fn extras_only_add() {
    // A node takes a caller's policy context only as an MCP tool's; it can never name the
    // mandatory bucket read or carry headers or a body into the check.
    let tool = |operation: &str| PolicyRequestExtras {
        params: [("cursor".to_string(), "c".to_string())].into(),
        ..PolicyRequestExtras::operation(operation)
    };
    assert!(extras_valid(&tool("mcp:list_buckets")));
    for operation in ["s3.ListBuckets", "mcp:", "rest"] {
        assert!(!extras_valid(&tool(operation)), "{operation}");
    }
    let mut headers = tool("mcp:list_buckets");
    headers.headers.insert("x".to_string(), "y".to_string());
    assert!(!extras_valid(&headers));
    let body = PolicyRequestExtras {
        body: Some(serde_json::json!({})),
        ..tool("mcp:list_buckets")
    };
    assert!(!extras_valid(&body));
}
