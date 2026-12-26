//! Tests realm key search: authorization, restrictions, deleted heads, cursors and batches.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::id::NodeId;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::types::GroupId;
use aruna_runner::driver::{DriverContext, drive};

use std::collections::{HashMap, HashSet};
use std::time::{Duration, UNIX_EPOCH};

use aruna_core::keyspaces::{
    AUTH_KEYSPACE, BLOB_HEAD_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::structs::checksum::HASH_BLAKE3;
use aruna_core::structs::identity::auth::{Actor, PathRestriction, Role};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmConfigDocument};
use aruna_core::structs::storage::blob::{BackendRef, BlobLocationKey};
use aruna_core::user::id::UserId;
use aruna_storage::storage;
use byteview::ByteView;
use tempfile::TempDir;
use ulid::Ulid;

pub(super) async fn search_local_objects(
    context: &DriverContext,
    input: SearchObjectsInput,
) -> Result<SearchNodePage, SearchObjectsError> {
    let indexed = context.storage_handle.range_indexes().is_some();
    drive(SearchObjectsOperation::new(input, indexed), context).await
}

pub(super) struct Fixture {
    _directory: TempDir,
    pub(super) context: DriverContext,
    pub(super) realm_id: RealmId,
    pub(super) node_id: NodeId,
    pub(super) owner: UserId,
    pub(super) caller: UserId,
    pub(super) visible_group: GroupId,
    hidden_group: GroupId,
}

pub(super) async fn write_value(
    context: &DriverContext,
    keyspace: &'static str,
    key: Vec<u8>,
    value: Vec<u8>,
) {
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: keyspace,
            key: ByteView::from(key),
            value: ByteView::from(value),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

pub(super) async fn setup() -> Fixture {
    let directory = tempfile::tempdir().unwrap();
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
    let caller = UserId::local(Ulid::from_bytes([6u8; 16]), realm_id);
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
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

    let visible_group = Ulid::from_bytes([7u8; 16]);
    let hidden_group = Ulid::from_bytes([8u8; 16]);
    for (group_id, bucket, readable) in [
        (visible_group, "visible", true),
        (hidden_group, "hidden", false),
    ] {
        let mut auth = GroupAuthorizationDocument::default_group_doc(owner, realm_id, group_id);
        if readable {
            let role_id = Ulid::generate();
            auth.roles.insert(
                role_id,
                Role {
                    role_id,
                    name: "inventory-reader".to_string(),
                    permissions: HashMap::from([(
                        format!("/{realm_id}/g/{group_id}/data/**"),
                        Permission::READ,
                    )]),
                    assigned_users: HashSet::from([caller]),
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
        write_value(
            &context,
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec(),
            Group {
                display_name: bucket.to_string(),
                group_id,
                realm_id,
                roles: auth.roles.keys().copied().collect(),
                owner,
            }
            .to_bytes(&actor)
            .unwrap(),
        )
        .await;
        write_value(
            &context,
            S3_BUCKET_KEYSPACE,
            bucket.as_bytes().to_vec(),
            BucketInfo {
                group_id,
                created_at: UNIX_EPOCH,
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

    Fixture {
        _directory: directory,
        context,
        realm_id,
        node_id,
        owner,
        caller,
        visible_group,
        hidden_group,
    }
}

pub(super) async fn seed_materialized(
    fixture: &Fixture,
    bucket: &str,
    key: &str,
    created_at: SystemTime,
    hash_byte: u8,
) -> Ulid {
    let version_id = Ulid::generate();
    let blob_hash = [hash_byte; 32];
    write_value(
        &fixture.context,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new(bucket, key).to_bytes().unwrap(),
        CurrentVersionPointer::new(version_id).to_bytes().unwrap(),
    )
    .await;
    write_value(
        &fixture.context,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new(bucket, key, version_id).to_bytes().unwrap(),
        BlobVersion::materialized(
            blob_hash,
            BackendRef::node_default(),
            EncodingClass::Raw,
            created_at,
            fixture.owner,
            None,
        )
        .to_bytes()
        .unwrap(),
    )
    .await;
    let location = BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/objects".to_string(),
        storage_bucket: bucket.to_string(),
        backend_path: key.to_string(),
        ulid: Ulid::generate(),
        format: StoredFormat::default(),
        created_by: fixture.owner,
        created_at,
        staging: false,
        partial: false,
        blob_size: 42,
        hashes: HashMap::from([(HASH_BLAKE3.to_string(), blob_hash.to_vec())]),
    };
    write_value(
        &fixture.context,
        BLOB_LOCATIONS_KEYSPACE,
        BlobLocationKey::new(blob_hash, EncodingClass::Raw, BackendRef::node_default()).to_bytes(),
        location.to_bytes().unwrap(),
    )
    .await;
    version_id
}

async fn seed_deleted(fixture: &Fixture, bucket: &str, key: &str, created_at: SystemTime) {
    let version_id = Ulid::generate();
    write_value(
        &fixture.context,
        BLOB_HEAD_KEYSPACE,
        BlobHeadKey::new(bucket, key).to_bytes().unwrap(),
        CurrentVersionPointer::new(version_id).to_bytes().unwrap(),
    )
    .await;
    write_value(
        &fixture.context,
        BLOB_VERSIONS_KEYSPACE,
        VersionKey::new(bucket, key, version_id).to_bytes().unwrap(),
        BlobVersion::deleted(created_at, fixture.owner)
            .to_bytes()
            .unwrap(),
    )
    .await;
}

pub(super) fn input(
    fixture: &Fixture,
    auth: AuthContext,
    query: &str,
    limit: usize,
) -> SearchObjectsInput {
    SearchObjectsInput {
        auth,
        realm_id: fixture.realm_id,
        node_id: fixture.node_id,
        query: query.to_string(),
        key_match: ObjectKeyMatch::Substring,
        bucket: None,
        limit,
        start_after: None,
        as_of: SystemTime::now(),
    }
}

#[tokio::test]
async fn authorization_hides_pages() {
    let fixture = setup().await;
    seed_materialized(&fixture, "hidden", "needle-hidden", UNIX_EPOCH, 1).await;
    seed_materialized(&fixture, "visible", "needle-visible", UNIX_EPOCH, 2).await;

    let page = search_local_objects(
        &fixture.context,
        input(
            &fixture,
            AuthContext {
                user_id: fixture.caller,
                realm_id: fixture.realm_id,
                path_restrictions: None,
                session: None,
            },
            "needle",
            10,
        ),
    )
    .await
    .unwrap();

    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].hit.key, "needle-visible");
    assert_eq!(page.hits[0].hit.group_id, fixture.visible_group);
    assert_eq!(page.next_start_after, None);
    assert_eq!(page.hits[0].hit.size, Some(42));
    let expected_w3id = format!("https://w3id.org/aruna/data/{}", "02".repeat(32));
    assert_eq!(
        page.hits[0].hit.content_w3id.as_deref(),
        Some(expected_w3id.as_str())
    );
    assert_ne!(page.hits[0].hit.group_id, fixture.hidden_group);
}

#[tokio::test]
async fn restrictions_enforced() {
    let fixture = setup().await;
    seed_materialized(&fixture, "visible", "report-allowed", UNIX_EPOCH, 3).await;
    seed_materialized(&fixture, "visible", "report-hidden", UNIX_EPOCH, 4).await;
    let allowed_path = object_permission_path(
        fixture.realm_id,
        fixture.visible_group,
        fixture.node_id,
        "visible",
        "report-allowed",
    );

    let page = search_local_objects(
        &fixture.context,
        input(
            &fixture,
            AuthContext {
                user_id: fixture.owner,
                realm_id: fixture.realm_id,
                path_restrictions: Some(vec![PathRestriction {
                    pattern: allowed_path,
                    permission: Permission::READ,
                }]),
                session: None,
            },
            "report-",
            10,
        ),
    )
    .await
    .unwrap();

    assert_eq!(
        page.hits
            .iter()
            .map(|hit| hit.hit.key.as_str())
            .collect::<Vec<_>>(),
        vec!["report-allowed"]
    );
    assert_eq!(page.next_start_after, None);
}

#[tokio::test]
async fn deleted_heads_excluded() {
    let fixture = setup().await;
    seed_materialized(&fixture, "visible", "state-live", UNIX_EPOCH, 5).await;
    let deleted_at = UNIX_EPOCH + Duration::from_secs(10);
    seed_deleted(&fixture, "visible", "state-deleted", deleted_at).await;

    let page = search_local_objects(
        &fixture.context,
        input(
            &fixture,
            AuthContext {
                user_id: fixture.owner,
                realm_id: fixture.realm_id,
                path_restrictions: None,
                session: None,
            },
            "state-",
            10,
        ),
    )
    .await
    .unwrap();

    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].hit.key, "state-live");
}

#[tokio::test]
async fn cursor_stays_stable() {
    let fixture = setup().await;
    for (key, hash_byte) in [("page-alpha", 6), ("page-charlie", 7), ("page-echo", 8)] {
        seed_materialized(&fixture, "visible", key, UNIX_EPOCH, hash_byte).await;
    }
    let auth = AuthContext {
        user_id: fixture.owner,
        realm_id: fixture.realm_id,
        path_restrictions: None,
        session: None,
    };
    let as_of = SystemTime::now();
    let mut first_input = input(&fixture, auth.clone(), "page-", 2);
    first_input.as_of = as_of;
    let first = search_local_objects(&fixture.context, first_input)
        .await
        .unwrap();
    assert_eq!(
        first
            .hits
            .iter()
            .map(|hit| hit.hit.key.as_str())
            .collect::<Vec<_>>(),
        vec!["page-alpha", "page-charlie"]
    );
    let cursor = first.next_start_after.unwrap();

    let after_snapshot = as_of + Duration::from_secs(1);
    seed_materialized(&fixture, "visible", "page-bravo", after_snapshot, 9).await;
    seed_materialized(&fixture, "visible", "page-delta", after_snapshot, 10).await;
    let mut second_input = input(&fixture, auth, "page-", 2);
    second_input.as_of = as_of;
    second_input.start_after = Some(cursor);
    let second = search_local_objects(&fixture.context, second_input)
        .await
        .unwrap();

    assert_eq!(
        second
            .hits
            .iter()
            .map(|hit| hit.hit.key.as_str())
            .collect::<Vec<_>>(),
        vec!["page-echo"]
    );
    assert_eq!(second.next_start_after, None);
}

#[tokio::test]
async fn counts_changed_keys() {
    // Keys replaced or deleted after the snapshot are counted on the page that passes them.
    let fixture = setup().await;
    for (key, hash_byte) in [
        ("page-alpha", 11),
        ("page-bravo", 12),
        ("page-charlie", 13),
        ("page-delta", 14),
        ("page-echo", 15),
    ] {
        seed_materialized(&fixture, "visible", key, UNIX_EPOCH, hash_byte).await;
    }
    let auth = AuthContext {
        user_id: fixture.owner,
        realm_id: fixture.realm_id,
        path_restrictions: None,
        session: None,
    };
    let as_of = SystemTime::now();
    let later = as_of + Duration::from_secs(1);
    seed_materialized(&fixture, "visible", "page-bravo", later, 16).await;
    seed_deleted(&fixture, "visible", "page-delta", later).await;
    seed_materialized(&fixture, "visible", "page-foxtrot", later, 17).await;
    let keys = |page: &SearchNodePage| {
        let hits = page.hits.iter().map(|hit| hit.hit.key.clone()).collect();
        let changed = page.changed.iter().flatten();
        let changed = changed.map(|key| String::from_utf8(key.clone()).unwrap());
        (hits, changed.collect())
    };

    let mut first_input = input(&fixture, auth.clone(), "page-", 2);
    first_input.as_of = as_of;
    let first = search_local_objects(&fixture.context, first_input)
        .await
        .unwrap();
    let (hits, changed): (Vec<String>, Vec<String>) = keys(&first);
    assert_eq!(hits, ["page-alpha", "page-charlie"]);
    assert_eq!(changed, ["visible/page-bravo"]);

    let mut second_input = input(&fixture, auth, "page-", 2);
    second_input.as_of = as_of;
    second_input.start_after = first.next_start_after;
    let second = search_local_objects(&fixture.context, second_input)
        .await
        .unwrap();
    let (hits, changed): (Vec<String>, Vec<String>) = keys(&second);
    assert_eq!(hits, ["page-echo"]);
    assert_eq!(changed, ["visible/page-delta"]);
    assert_eq!(second.next_start_after, None);
}

#[tokio::test]
async fn recreated_keys_unchanged() {
    // A key deleted before the snapshot and created again after it did not exist then.
    let fixture = setup().await;
    let at = |secs| UNIX_EPOCH + Duration::from_secs(secs);
    seed_materialized(&fixture, "visible", "page-gone", at(0), 21).await;
    seed_deleted(&fixture, "visible", "page-gone", at(10)).await;
    seed_materialized(&fixture, "visible", "page-gone", at(30), 22).await;
    let auth = AuthContext {
        user_id: fixture.owner,
        realm_id: fixture.realm_id,
        path_restrictions: None,
        session: None,
    };
    let mut input = input(&fixture, auth, "page-", 10);
    input.as_of = at(20);

    let page = search_local_objects(&fixture.context, input).await.unwrap();
    assert!(page.hits.is_empty());
    assert_eq!(page.changed, Some(Vec::new()));
}

fn step_input(bucket: Option<&str>) -> SearchObjectsInput {
    let realm_id = RealmId::from_bytes([1; 32]);
    SearchObjectsInput {
        auth: AuthContext::anonymous(realm_id),
        realm_id,
        node_id: iroh::SecretKey::from_bytes(&[2; 32]).public(),
        query: "needle".to_string(),
        key_match: ObjectKeyMatch::Substring,
        bucket: bucket.map(str::to_string),
        limit: 10,
        start_after: None,
        as_of: UNIX_EPOCH,
    }
}

#[test]
fn empty_scan_finishes() {
    let mut scan = ScanBatchOperation::new(step_input(None), None, HashMap::new(), HEAD_SCAN_BATCH);
    assert_eq!(scan.transaction(), TransactionMode::ReadSnapshot);
    assert!(matches!(scan.first(), Ok(Next::Call(IoCall::Effect(_)))));
    let event = Event::Storage(StorageEvent::IterResult {
        values: Vec::new(),
        next_start_after: None,
    });
    let Ok(Next::Done(batch)) = scan.next(IoResult::Event(Box::new(event))) else {
        panic!("an empty scan ends the batch");
    };
    assert!(batch.candidates.is_empty());
    assert_eq!(batch.next_start, None);
}

#[test]
fn batch_sizes_small() {
    let mut req = step_input(None);
    req.limit = 20;
    let mut search = SearchObjectsOperation::new(req.clone(), false);
    assert_eq!(search.batch_limit(), 42);
    let mut scan = ScanBatchOperation::new(req, None, HashMap::new(), search.batch_limit());
    let Ok(Next::Call(IoCall::Effect(effect))) = scan.first() else {
        panic!("expected head scan effect");
    };
    assert!(matches!(
        *effect,
        Effect::Storage(StorageEffect::Iter { limit: 42, .. })
    ));
    search.next_start = Some(IterStart::After(Key::from(b"k".as_slice())));
    let _ = search.walked(WalkTurn::Drained).unwrap();
    assert_eq!(search.batch_limit(), 84);
}

#[test]
fn dedups_bucket_reads() {
    let req = step_input(None);
    let group_a = Ulid::from_parts(1, 1);
    let group_b = Ulid::from_parts(2, 2);
    let bucket_bytes = |group_id| {
        BucketInfo {
            group_id,
            created_at: UNIX_EPOCH,
            created_by: req.auth.user_id,
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: aruna_core::structs::storage::format::Compression::Off,
            distribution: None,
        }
        .to_bytes()
        .unwrap()
        .into()
    };
    let mut builder = HitBuilder::new(req.clone());
    let mut heads = Vec::new();
    let mut versions = Vec::new();
    for index in 0..50usize {
        let bucket = if index % 2 == 0 { "alpha" } else { "beta" };
        let key = format!("needle-{index:02}");
        let version_id = Ulid::from_parts(10, index as u128 + 1);
        let head = BlobHeadKey::new(bucket, &key);
        heads.push(HeadCandidate {
            cursor_key: head.to_bytes().unwrap(),
            head,
            version_id,
        });
        let version = BlobVersion::materialized(
            [index as u8; 32],
            aruna_core::structs::storage::blob::BackendRef::node_default(),
            aruna_core::structs::storage::format::EncodingClass::Raw,
            UNIX_EPOCH,
            req.auth.user_id,
            None,
        );
        versions.push(Some(version.to_bytes().unwrap().into()));
    }
    assert!(matches!(builder.start(heads), Ok(BuildTurn::Call(_))));
    let Ok(BuildTurn::Call(IoCall::Read(reads))) = builder.answer(IoResult::Values(versions))
    else {
        panic!("expected deduplicated bucket read");
    };
    assert_eq!(
        reads,
        vec![
            (S3_BUCKET_KEYSPACE, Key::from("alpha")),
            (S3_BUCKET_KEYSPACE, Key::from("beta")),
        ]
    );
    let Ok(BuildTurn::Call(_)) = builder.answer(IoResult::Values(vec![
        Some(bucket_bytes(group_a)),
        Some(bucket_bytes(group_b)),
    ])) else {
        panic!("expected location reads after bucket hydration");
    };
    let Ok(BuildTurn::Done(candidates)) = builder.answer(IoResult::Values(vec![None; 50])) else {
        panic!("expected hydrated candidates");
    };
    assert_eq!(candidates.len(), 50);
    assert_eq!(candidates[0].hit.hit.group_id, group_a);
    assert_eq!(candidates[1].hit.hit.group_id, group_b);

    // Rules that cannot be read end the page, which would look complete without the hit.
    let mut check = HitCheck::default();
    let hit = &candidates[0].hit;
    assert!(matches!(check.begin(&req, hit), Ok(Checked::Call(_))));
    let error = aruna_core::errors::StorageError::ReadError("read failed".into());
    let failed = Err::<PermissionRules, _>(AuthorizationError::StorageError(error));
    let answer = IoResult::Child(aruna_core::calls::ChildOutcome::new(failed));
    assert!(check.answer(&req, hit, answer).is_err());
}

#[test]
fn empty_batch_ends() {
    let mut search = SearchObjectsOperation::new(step_input(None), false);
    search.stamp(5);
    search.first().unwrap();
    let batch = CandidateBatch {
        candidates: Vec::new(),
        next_start: None,
        distributed: HashMap::from([("bound".to_string(), true)]),
    };
    let done: Result<CandidateBatch, SearchObjectsError> = Ok(batch);
    let outcome = aruna_core::calls::ChildOutcome::new(done);
    let Ok(Next::Done(page)) = search.next(IoResult::Child(outcome)) else {
        panic!("an empty batch ends the page");
    };
    assert_eq!(page.skipped_buckets, ["bound"]);
    assert_eq!(page.observed_at, UNIX_EPOCH + Duration::from_millis(5));
}

#[test]
fn missing_bucket_scans() {
    let mut search = SearchObjectsOperation::new(step_input(Some("gone")), false);
    search.first().unwrap();
    let missing: Result<BucketInfo, GetBucketError> = Err(GetBucketError::NotFound);
    let outcome = aruna_core::calls::ChildOutcome::new(missing);
    assert!(matches!(
        search.next(IoResult::Child(outcome)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(search.step, SearchStep::Batch);
}
