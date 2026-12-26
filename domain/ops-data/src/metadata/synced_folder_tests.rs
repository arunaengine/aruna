//! Tests for the realm side of a device's synced folders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::storage::format::Compression;

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::structs::execution::source_access::SourceMetadata;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId,
};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::user::id::UserId;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::memory::MemoryStorage;
use std::sync::Arc;
use std::time::SystemTime;

async fn guard_target(context: &DriverContext, bucket: &str) -> Result<(), SyncRefusal> {
    let guard = drive(BucketGuardOperation::new(bucket), context).await;
    guard.map_err(|error| guard_refusal(error, bucket))
}

async fn read_bucket(context: &DriverContext, bucket: &str) -> Result<BucketInfo, SyncRefusal> {
    let read = drive(GetBucketOperation::new(bucket.to_string()), context).await;
    read.map_err(bucket_refusal)
}

async fn coordinates(
    context: &DriverContext,
    bucket: &BucketInfo,
    key: &str,
) -> Result<(), SyncRefusal> {
    let Some(binding) = bucket.distribution.as_ref() else {
        return Ok(());
    };
    route_refusal(drive(route_write(binding, key), context).await)
}

async fn ensure_write(
    context: &DriverContext,
    auth: &AuthContext,
    node_id: NodeId,
    bucket: &BucketInfo,
    request: &SyncPull,
) -> Result<(), SyncRefusal> {
    let check = write_authorization(auth, node_id, bucket, request);
    drive(check, context).await.map_err(pull_refusal)
}

async fn ensure_read(
    context: &DriverContext,
    auth: &AuthContext,
    node_id: NodeId,
    group_id: GroupId,
    bucket: &str,
) -> Result<(), SyncRefusal> {
    let check = read_authorization(auth, node_id, group_id, bucket);
    drive(check, context).await.map_err(pull_refusal)
}

async fn applied_version(context: &DriverContext, request: &SyncPull) -> Option<Ulid> {
    drive(ReceiptOperation::new(request), context)
        .await
        .ok()
        .flatten()
}

async fn replayed(context: &DriverContext, request: &SyncPull) -> Option<SyncPullAck> {
    applied_version(context, request).await.map(replay_ack)
}

async fn bucket_access(
    context: &DriverContext,
    auth: &AuthContext,
    place: (RealmId, GroupId, NodeId),
    bucket: &str,
) -> BucketAccess {
    let access = BucketAccessOperation::new(auth, place, bucket);
    drive(access, context).await.unwrap()
}

async fn set_heads(
    context: &DriverContext,
    (peer, auth): (NodeId, &AuthContext),
    binding: &DistributionBinding,
    listing: SetListing,
) -> Result<SyncVersionPage, SyncRefusal> {
    let node = (peer, (peer, auth.realm_id));
    let place = (auth.realm_id, Ulid::from_bytes([6; 16]), peer);
    let access = bucket_access(context, auth, place, &listing.bucket).await;
    let set = SetHeadsOperation::new(node, (auth.clone(), access), binding.clone(), listing);
    drive(set, context).await.map_err(PullError::refusal)
}

fn deny_policy(expression: &str) -> RequestPolicy {
    RequestPolicy {
        policy_id: Ulid::from_bytes([7; 16]),
        name: "sync-pull-test".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: expression.to_string(),
        enabled: true,
    }
}

struct PolicyFixture {
    context: Arc<DriverContext>,
    auth: AuthContext,
    node_id: NodeId,
    group_id: GroupId,
    _dir: tempfile::TempDir,
}

/// A realm whose owner may write everywhere, optionally under one deny
/// policy: the same state an S3 request of the same shape is judged against.
async fn policy_fixture(expression: Option<&str>) -> PolicyFixture {
    let dir = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    let realm_id = RealmId::from_bytes([4u8; 32]);
    let user_id = UserId::local(Ulid::from_bytes([5; 16]), realm_id);
    let group_id = Ulid::from_bytes([6; 16]);
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let actor = Actor {
        node_id,
        user_id,
        realm_id,
    };
    let auth_doc = GroupAuthorizationDocument::default_group_doc(user_id, realm_id, group_id);
    let group = Group {
        display_name: "sync".to_string(),
        group_id,
        realm_id,
        roles: auth_doc.roles.keys().copied().collect(),
        owner: user_id,
    };
    let mut realm = RealmConfigDocument::new(realm_id, Vec::new(), 1);
    realm.request_policies = expression.map(deny_policy).into_iter().collect();
    let _ = storage
        .send_storage_effect(StorageEffect::BatchWrite {
            writes: vec![
                (
                    REALM_CONFIG_KEYSPACE,
                    realm_id.as_bytes().to_vec().into(),
                    realm.to_bytes(&actor).unwrap().into(),
                ),
                (
                    GROUP_KEYSPACE,
                    group_id.to_bytes().to_vec().into(),
                    group.to_bytes(&actor).unwrap().into(),
                ),
                (
                    AUTH_KEYSPACE,
                    realm_id.as_bytes().to_vec().into(),
                    RealmAuthorizationDocument::default_realm_doc(realm_id)
                        .to_bytes(&actor)
                        .unwrap()
                        .into(),
                ),
                (
                    AUTH_KEYSPACE,
                    group_id.to_bytes().to_vec().into(),
                    auth_doc.to_bytes(&actor).unwrap().into(),
                ),
            ],
            txn_id: None,
        })
        .await;
    PolicyFixture {
        context: Arc::new(DriverContext {
            storage_handle: storage,
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        }),
        auth: AuthContext {
            user_id,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        node_id,
        group_id,
        _dir: dir,
    }
}

fn bucket_info(group_id: GroupId, user_id: UserId) -> BucketInfo {
    BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

fn pull_request(deleted: bool) -> SyncPull {
    SyncPull {
        source: VersionedObjectArn::new(
            RealmId::from_bytes([4u8; 32]),
            iroh::SecretKey::from_bytes(&[9; 32]).public(),
            "folder-x".to_string(),
            "note.txt".to_string(),
            Ulid::from_bytes([2; 16]),
        )
        .unwrap(),
        blake3: None,
        size: 4,
        target_bucket: "lab".to_string(),
        target_key: "note.txt".to_string(),
        deleted,
        expected_head: None,
    }
}

#[tokio::test]
async fn policy_denies_pull() {
    // A deny policy that would refuse the owner's own S3 put must refuse the
    // forwarded pull that performs the same write.
    let fixture = policy_fixture(Some("operation == 's3.PutObject'")).await;
    let bucket = bucket_info(fixture.group_id, fixture.auth.user_id);
    assert_eq!(
        ensure_write(
            &fixture.context,
            &fixture.auth,
            fixture.node_id,
            &bucket,
            &pull_request(false),
        )
        .await,
        Err(SyncRefusal::Forbidden)
    );
    // The same request passes once the policy is gone.
    let allowed = policy_fixture(None).await;
    assert!(
        ensure_write(
            &allowed.context,
            &allowed.auth,
            allowed.node_id,
            &bucket_info(allowed.group_id, allowed.auth.user_id),
            &pull_request(false),
        )
        .await
        .is_ok()
    );
}

async fn store_receipt(context: &Arc<DriverContext>, request: &SyncPull, version_id: Ulid) {
    let stored = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: SYNC_RECEIPT_KEYSPACE,
            key: receipt_of(request).unwrap(),
            value: version_id.to_bytes().to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        stored,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

// A pull into an offered folder bucket is refused, and so is one into the bucket of a folder
// being unbound after its offer is gone. The cleanup on this node still deletes the bucket.
#[tokio::test]
async fn guards_folder_pull() {
    use crate::device::sync::folders::unbind::finish_unbind;
    use crate::staging::offer::run::{offer_directory, withdraw_offer};
    use crate::staging::offered_directory::{OfferDirectoryInput, WithdrawOfferInput};
    use crate::tests::device::store_folder;
    use aruna_core::structs::synced_folder::{
        FolderMode, FolderState, RemoteBinding, SyncedFolder, folder_bucket,
    };

    let fixture = aruna_test_harness::staging::setup_driver_context().await;
    let context = Arc::new(fixture.driver_context);
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("note.txt"), b"note").unwrap();
    let realm_id = RealmId::from_bytes([4u8; 32]);
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let folder_id = Ulid::generate();
    let bucket = folder_bucket(folder_id);
    let offer = OfferDirectoryInput {
        bucket: bucket.clone(),
        root: root.path().to_string_lossy().to_string(),
        group_id: Ulid::generate(),
        realm_id,
        node_id,
        user_id,
    };
    drive(offer_directory(offer.clone()), &context)
        .await
        .unwrap();
    assert_eq!(
        guard_target(&context, &bucket).await,
        Err(SyncRefusal::Forbidden)
    );

    let folder = SyncedFolder {
        folder_id,
        root: offer.root.clone(),
        local_bucket: bucket.clone(),
        group_id: offer.group_id,
        remote: RemoteBinding {
            node_id,
            bucket: "lab".to_string(),
            prefix: String::new(),
        },
        mode: FolderMode::TwoWay,
        propagate_deletes: true,
        state: FolderState::Deleting,
        created_by: user_id,
        created_at_ms: 1,
        last_reconcile_ms: None,
        last_error: None,
        last_error_ms: None,
        observed_files: 0,
        list_cursor: None,
    };
    store_folder(&context, &folder).await.unwrap();
    let withdrawal = WithdrawOfferInput {
        bucket: bucket.clone(),
        realm_id,
        node_id,
        user_id,
    };
    assert_eq!(drive(withdraw_offer(withdrawal), &context).await, Ok(1));
    assert_eq!(
        guard_target(&context, &bucket).await,
        Err(SyncRefusal::Forbidden)
    );

    assert_eq!(
        drive(
            finish_unbind(context.node_and_realm(), folder_id, node_id),
            &context
        )
        .await,
        Ok(())
    );
    assert!(matches!(
        read_bucket(&context, &bucket).await,
        Err(SyncRefusal::NotFound)
    ));
    assert_eq!(guard_target(&context, &bucket).await, Ok(()));
}

#[tokio::test]
async fn delete_follows_upload() {
    // A delete must not treat the preceding upload's receipt as its own replay.
    let fixture = policy_fixture(None).await;
    let upload = Ulid::from_bytes([6; 16]);
    store_receipt(&fixture.context, &pull_request(false), upload).await;

    assert_eq!(
        applied_version(&fixture.context, &pull_request(true)).await,
        None
    );
    // The upload itself still replays as the version it produced.
    assert_eq!(
        applied_version(&fixture.context, &pull_request(false)).await,
        Some(upload)
    );
}

#[tokio::test]
async fn replayed_delete_settles() {
    // A retried delete answers with the marker its receipt names, and only for the
    // device version that receipt was written for.
    let fixture = policy_fixture(None).await;
    let request = pull_request(true);
    let marker = Ulid::from_bytes([7; 16]);
    store_receipt(&fixture.context, &request, marker).await;

    assert_eq!(
        replayed(&fixture.context, &request).await,
        Some(SyncPullAck {
            version_id: marker,
            already_applied: true,
        })
    );
    let newer = SyncPull {
        source: VersionedObjectArn::new(
            request.source.realm_id,
            request.source.node_id,
            request.source.bucket.clone(),
            request.source.key.clone(),
            Ulid::from_bytes([8; 16]),
        )
        .unwrap(),
        ..pull_request(true)
    };
    assert_eq!(applied_version(&fixture.context, &newer).await, None);
}

#[tokio::test]
async fn policy_denies_listing() {
    // The listing runs the boundary too, under the operation an S3 client
    // would be judged by.
    let fixture = policy_fixture(Some("operation == 's3.ListObjectVersions'")).await;
    assert_eq!(
        ensure_read(
            &fixture.context,
            &fixture.auth,
            fixture.node_id,
            fixture.group_id,
            "lab",
        )
        .await,
        Err(SyncRefusal::Forbidden)
    );
    let allowed = policy_fixture(None).await;
    assert!(
        ensure_read(
            &allowed.context,
            &allowed.auth,
            allowed.node_id,
            allowed.group_id,
            "lab",
        )
        .await
        .is_ok()
    );
}

#[tokio::test]
async fn policy_denies_delete() {
    // A delete pull is judged as the delete it performs, not as a put.
    let fixture = policy_fixture(Some("operation == 's3.DeleteObject'")).await;
    assert_eq!(
        ensure_write(
            &fixture.context,
            &fixture.auth,
            fixture.node_id,
            &bucket_info(fixture.group_id, fixture.auth.user_id),
            &pull_request(true),
        )
        .await,
        Err(SyncRefusal::Forbidden)
    );
}

fn version(key: &str, latest: bool) -> ListVersionsItem {
    ListVersionsItem::Version {
        key: key.to_string(),
        version_id: Ulid::from_bytes([1u8; 16]),
        is_latest: latest,
        location: None,
        source_metadata: Some(SourceMetadata {
            content_length: 7,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        }),
        created_at: SystemTime::UNIX_EPOCH,
        link: None,
    }
}

// A pulled version names the device it came from in its origin, within the size budget.
#[test]
fn origin_names_device() {
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let request = pull_request(false);
    let origin = pull_origin(node_id, &request);
    let device = Some(request.source.node_id.to_string());
    let client = Some(UploadClient::Device);
    let expected = VersionOrigin::Upload {
        node_id,
        device,
        client,
    };
    assert_eq!(origin, expected);
    assert!(origin.bounded());
}

#[tokio::test]
async fn names_heads_relatively() {
    // The device binds a prefix, so the answer is relative to that prefix. A file below a folder
    // that is closed for the owner is not named at all, as in a listing over S3.
    let closed = "path.contains('/notes/closed/')";
    let fixture = policy_fixture(Some(closed)).await;
    let place = (fixture.auth.realm_id, fixture.group_id, fixture.node_id);
    let access = bucket_access(&fixture.context, &fixture.auth, place, "lab").await;
    let head = |key, latest| head_of(&version(key, latest), "notes", &access);
    let named = head("notes/a/b.txt", true).expect("a head");
    assert_eq!(named.relative, "a/b.txt");
    assert_eq!(named.size, 7);
    assert!(!named.deleted);
    assert!(head("notes/a/b.txt", false).is_none());
    assert!(head("other/b.txt", true).is_none());
    assert!(head("notes/closed/b.txt", true).is_none());
    // The next page starts after the last file that was named, as the device judges only up to it.
    let after = |keys: &[&str]| {
        let page = ListVersionsResult {
            items: keys.iter().map(|key| version(key, true)).collect(),
            common_prefixes: Vec::new(),
            is_truncated: true,
            next_key_marker: keys.last().map(ToString::to_string),
            next_version_marker: Some(Ulid::nil()),
        };
        next_cursor(page, &access).map(|cursor| (cursor.key, cursor.version_id))
    };
    let (open, closed) = ("notes/a.txt".to_string(), "notes/closed/z".to_string());
    let marker = Some(Ulid::nil());
    assert_eq!(after(&[&open, "notes/b"]), Some(("notes/b".into(), marker)));
    assert_eq!(
        after(&[&open, "notes/closed/a", &closed]),
        Some((open, None))
    );
    assert_eq!(after(&["notes/closed/a", &closed]), Some((closed, marker)));
}

#[test]
fn parks_hash_mismatch() {
    // A missing source file parks the row, while transport failures remain retryable.
    assert_eq!(
        read_refusal(&BaoReadError::Refused(BaoReadRefusal::HashMismatch)),
        SyncRefusal::Invalid(
            "the device version no longer carries the bytes this pull named".to_string()
        )
    );
    assert_eq!(
        read_refusal(&BaoReadError::Refused(BaoReadRefusal::BackendFailure)),
        SyncRefusal::Unavailable
    );
    assert_eq!(
        read_refusal(&BaoReadError::NotFinished),
        SyncRefusal::Unavailable
    );
}

#[test]
fn keeps_reads_retryable() {
    // The drain parks a NotFound for good, so only a bucket that is really
    // absent may answer it; a storage fault must stay retryable.
    assert_eq!(
        bucket_refusal(GetBucketError::NotFound),
        SyncRefusal::NotFound
    );
    assert_eq!(
        bucket_refusal(GetBucketError::StorageError(StorageError::KeyspaceError(
            "unavailable".to_string()
        ))),
        SyncRefusal::Unavailable
    );
    assert_eq!(
        bucket_refusal(GetBucketError::ConversionError(
            ConversionError::FromStrError("broken".to_string())
        )),
        SyncRefusal::Unavailable
    );
    assert_eq!(
        bucket_refusal(GetBucketError::Incomplete),
        SyncRefusal::Unavailable
    );
}

#[test]
fn bounds_listing_prefix() {
    // `notes` must not list `notesbook`.
    assert_eq!(listing_prefix("notes"), "notes/");
    assert_eq!(listing_prefix("notes/"), "notes/");
    assert_eq!(relative_key("notesbook/x", "notes"), None);
    assert_eq!(relative_key("x", "").as_deref(), Some("x"));
}

// A distributed bucket lists range by range: the page ends where a range this member keeps
// no records of begins, and a forwarded listing that starts there is refused, not passed on.
#[tokio::test]
async fn lists_set_ranges() {
    use crate::distribution::test_record::{binding, record};
    let fixture = policy_fixture(None).await;
    let (snapshot, bytes) = record(true);
    aruna_runner::testing::write_value(
        &fixture.context.storage_handle,
        aruna_core::keyspaces::DISTRIBUTION_KEYSPACE,
        snapshot.set_id().to_bytes().to_vec(),
        bytes,
    )
    .await;
    let binding = binding(&snapshot, 1, 5);
    let listing = |cursor| SetListing {
        bucket: "spire".to_string(),
        prefix: String::new(),
        cursor,
        limit: SyncPageLimit::default(),
    };
    let peer = (fixture.node_id, &fixture.auth);
    let page = set_heads(&fixture.context, peer, &binding, listing(None))
        .await
        .unwrap();
    let (heads, next) = page.into_parts();
    assert!(heads.is_empty());
    let next = next.expect("the upper range follows");
    assert_eq!(
        (next.key.as_str(), next.version_id),
        ("m", Some(Ulid::nil()))
    );
    let forwarded = set_heads(&fixture.context, peer, &binding, listing(Some(next))).await;
    assert_eq!(forwarded, Err(SyncRefusal::Unavailable));
}

#[tokio::test]
async fn pulls_follow_coordinator() {
    use crate::distribution::test_record::{binding, record, secret};
    let fixture = policy_fixture(None).await;
    let (snapshot, bytes) = record(true);
    aruna_runner::testing::write_value(
        &fixture.context.storage_handle,
        aruna_core::keyspaces::DISTRIBUTION_KEYSPACE,
        snapshot.set_id().to_bytes().to_vec(),
        bytes,
    )
    .await;
    let mut bucket = bucket_info(fixture.group_id, fixture.auth.user_id);
    bucket.distribution = Some(binding(&snapshot, 1, 5));
    assert_eq!(coordinates(&fixture.context, &bucket, "a").await, Ok(()));
    assert_eq!(
        coordinates(&fixture.context, &bucket, "x").await,
        Err(SyncRefusal::Coordinator(secret(2).public())),
        "member 2 coordinates the upper range"
    );
    let ordinary = bucket_info(fixture.group_id, fixture.auth.user_id);
    assert_eq!(coordinates(&fixture.context, &ordinary, "x").await, Ok(()));
}
