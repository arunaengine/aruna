//! Tests bulk policy passes: successor mints, own ranges, fences, conflicts and superseded runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    BULK_PAGE_LIMIT, BulkConfig, BulkError, BulkState, CaptureRun, CloseRun, PolicyBulkOperation,
};
use crate::s3::bucket::placement::{PutPlacementInput, PutPlacementOperation};
use crate::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use crate::tests::policy::{seed_gate, subject};
use aruna_blob::blob::BlobHandler;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, MANAGED_COPY_KEYSPACE, POLICY_CACHE_KEYSPACE,
    S3_BUCKET_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::stream::BackendStream;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::attachment::{
    BULK_INTENT_KEYSPACE, PolicyBlockedReason, PolicyIntent, PolicyIntentKey, PolicyIntentOutcome,
    PolicyStatus,
};
use aruna_core::structs::placement::policy::{
    PlacementPolicy, PlacementPolicyRef, PlacementSelector, VerifiedPolicy,
};
use aruna_core::structs::storage::blob::{
    Backend, BackendConfig, BackendRef, BlobHeadKey, BlobVersion, BucketInfo,
    CurrentVersionPointer, ManagedCopyKey, ManagedCopyRecord, VersionKey,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_core::types::{GroupId, Key, Value};
use aruna_core::user::id::UserId;
use aruna_ops_identity::placement::policy::cache::cache_key;
use aruna_ops_identity::placement::policy::gate::GateOperation;
use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

const BUCKET: &str = "governed";
const OBJECT: &str = "object.txt";
const BODY: &[u8] = b"payload";

struct Fixture {
    realm_id: RealmId,
    group_id: GroupId,
    node_id: NodeId,
    user_id: UserId,
}

/// A realm with a claimed administrator, an advertised subject and the rule
/// these tests attach already resolved, which is what production wiring
/// establishes before a governed write is possible.
async fn full_context() -> (TempDir, DriverContext, Fixture) {
    let temp_handle = tempdir().expect("temp dir");
    let temp_root = temp_handle.path().to_str().expect("utf8 path");
    let blob_root = format!("{temp_root}/blobstore");
    std::fs::create_dir_all(&blob_root).expect("blob root");
    let storage_handle = storage::memory::MemoryStorage::open();
    let secret = iroh::SecretKey::from_bytes(&[3u8; 32]);
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let net_handle = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("bind addr"),
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            secret_key: Some(secret.clone()),
            realm_id,
            ..NetConfig::default()
        },
        storage_handle.clone(),
    )
    .await
    .expect("net handle");
    let blob_handle = BlobHandler::new(
        BackendConfig {
            backend_type: Backend::FileSystem,
            bucket_prefix: Some("aruna_".to_string()),
            max_bucket_size: Some(100_000),
            multipart_bucket: Some("multipart".to_string()),
            root: blob_root,
            service_config: HashMap::new(),
            timeouts: Default::default(),
        },
        storage_handle.clone(),
        net_handle.clone(),
    )
    .await
    .expect("blob handle");
    let fixture = Fixture {
        realm_id,
        group_id: Ulid::generate(),
        node_id: net_handle.node_id(),
        user_id: UserId::local(Ulid::from_bytes([4u8; 16]), realm_id),
    };
    let context = DriverContext {
        storage_handle,
        net_handle: Some(net_handle),
        blob_handle: Some(blob_handle),
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    let actor = Actor {
        node_id: fixture.node_id,
        user_id: fixture.user_id,
        realm_id,
    };
    drive(
        CreateRealmOperation::new(CreateRealmConfig {
            actor: actor.clone(),
            realm_description: "policy realm".to_string(),
            oidc_providers: Vec::new(),
            node_location: None,
            node_weight: None,
            node_labels: Default::default(),
        }),
        &context,
    )
    .await
    .expect("realm is created");
    drive(
        ClaimInitialOperation::new(ClaimInitialInput { actor }),
        &context,
    )
    .await
    .expect("admin is claimed");
    seed_gate(
        &context,
        realm_id,
        fixture.user_id,
        subject(fixture.node_id, "eu-west"),
        &[policy(fixture.node_id)],
    )
    .await;
    (temp_handle, context, fixture)
}

async fn write_bucket(context: &DriverContext, fixture: &Fixture) {
    let bucket = BucketInfo {
        group_id: fixture.group_id,
        created_at: UNIX_EPOCH,
        created_by: fixture.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: BUCKET.as_bytes().to_vec().into(),
            value: bucket.to_bytes().expect("bucket encodes").into(),
            txn_id: None,
        })
        .await;
}

async fn put_object(context: &DriverContext, fixture: &Fixture, key: &str) -> Ulid {
    let gate = drive(GateOperation::new(fixture.realm_id, 1_000), context)
        .await
        .expect("subject reads");
    let mut operation = PutObjectOperation::new(PutObjectConfig {
        user_id: fixture.user_id,
        group_id: fixture.group_id,
        realm_id: fixture.realm_id,
        node_id: fixture.node_id,
        request: PutObjectInput {
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            content_length: Some(BODY.len() as u64),
            body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(BODY))),
        },
        expected_checksums: vec![],
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(fixture.group_id),
    });
    if let Some(gate) = gate {
        operation = operation.with_gate(gate);
    }
    drive(operation, context)
        .await
        .expect("put drives")
        .version_id
}

fn policy(node_id: NodeId) -> VerifiedPolicy {
    let policy = PlacementPolicy::new(
        Ulid::from_bytes([5u8; 16]),
        "residency".to_string(),
        vec![PlacementSelector {
            node_id: Some(node_id),
            location: None,
            labels: Vec::new(),
            executor_kind: None,
        }],
    )
    .expect("policy is valid");
    VerifiedPolicy::verify(policy).expect("policy verifies")
}

fn second_policy(node_id: NodeId) -> VerifiedPolicy {
    let policy = PlacementPolicy::new(
        Ulid::from_bytes([6u8; 16]),
        "second".to_string(),
        vec![PlacementSelector {
            node_id: Some(node_id),
            location: None,
            labels: Vec::new(),
            executor_kind: None,
        }],
    )
    .expect("policy is valid");
    VerifiedPolicy::verify(policy).expect("policy verifies")
}

async fn set_default(context: &DriverContext, fixture: &Fixture, refs: Vec<PlacementPolicyRef>) {
    drive(
        PutPlacementOperation::new(PutPlacementInput {
            bucket: BUCKET.to_string(),
            group_id: fixture.group_id,
            policies: refs,
            expected_generation: None,
            auth_context: auth(fixture),
            local_node_id: fixture.node_id,
            now_ms: 1_000,
        }),
        context,
    )
    .await
    .expect("default is set");
}

fn auth(fixture: &Fixture) -> AuthContext {
    AuthContext {
        user_id: fixture.user_id,
        realm_id: fixture.realm_id,
        path_restrictions: None,
        session: None,
    }
}

fn config(fixture: &Fixture, operation_id: Ulid) -> BulkConfig {
    BulkConfig {
        operation_id,
        bucket: BUCKET.to_string(),
        group_id: fixture.group_id,
        auth_context: auth(fixture),
        subject: subject(fixture.node_id, "eu-west"),
        start_after: None,
        limit: BULK_PAGE_LIMIT,
        now_ms: 1_000,
        created_at: SystemTime::now(),
    }
}

async fn read_head(context: &DriverContext, key: &str) -> CurrentVersionPointer {
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BLOB_HEAD_KEYSPACE,
            key: BlobHeadKey::new(BUCKET, key)
                .to_bytes()
                .expect("key encodes")
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage read result");
    };
    CurrentVersionPointer::from_bytes(value.expect("head exists").as_ref())
        .expect("pointer decodes")
}

async fn read_version(context: &DriverContext, key: &str, version_id: Ulid) -> BlobVersion {
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new(BUCKET, key, version_id)
                .to_bytes()
                .expect("key encodes")
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage read result");
    };
    BlobVersion::from_bytes(value.expect("version exists").as_ref()).expect("version decodes")
}

/// Every stored version of one object, so a pass can be shown to mint at
/// most one successor however often it runs.
async fn count_versions(context: &DriverContext, key: &str) -> usize {
    let prefix: Key = VersionKey::object_prefix(BUCKET, key)
        .expect("prefix encodes")
        .into();
    let Event::Storage(StorageEvent::IterResult { values, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: BLOB_VERSIONS_KEYSPACE,
            prefix: Some(prefix),
            start: None,
            limit: 64,
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage iter result");
    };
    values.len()
}

async fn copy_key(key: &str, version_id: Ulid) -> ManagedCopyKey {
    ManagedCopyKey::new(
        VersionKey::new(BUCKET, key, version_id),
        BackendRef::node_default(),
    )
}

async fn read_copy(
    context: &DriverContext,
    key: &str,
    version_id: Ulid,
) -> Option<ManagedCopyRecord> {
    let managed_key = copy_key(key, version_id).await;
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: MANAGED_COPY_KEYSPACE,
            key: managed_key.to_bytes().expect("key encodes").into(),
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage read result");
    };
    value.map(|value| ManagedCopyRecord::from_bytes(value.as_ref()).expect("record decodes"))
}

async fn take_copy(context: &DriverContext, key: &str, version_id: Ulid) -> ManagedCopyRecord {
    let record = read_copy(context, key, version_id)
        .await
        .expect("copy row exists");
    let managed_key = copy_key(key, version_id).await;
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: MANAGED_COPY_KEYSPACE,
            key: managed_key.to_bytes().expect("key encodes").into(),
            txn_id: None,
        })
        .await;
    record
}

async fn restore_copy(context: &DriverContext, record: &ManagedCopyRecord) {
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: MANAGED_COPY_KEYSPACE,
            key: record.key().to_bytes().expect("key encodes").into(),
            value: record.to_bytes().expect("record encodes").into(),
            txn_id: None,
        })
        .await;
}

async fn read_intent(
    context: &DriverContext,
    operation_id: Ulid,
    key: &str,
) -> Option<PolicyIntent> {
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: BULK_INTENT_KEYSPACE,
            key: PolicyIntentKey::new(operation_id, key)
                .to_bytes()
                .expect("key encodes")
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("unexpected storage read result");
    };
    value.map(|value| PolicyIntent::from_bytes(value.as_ref()).expect("intent decodes"))
}

fn bulk_config(group_id: GroupId) -> BulkConfig {
    let realm_id = RealmId::from_bytes([1u8; 32]);
    BulkConfig {
        operation_id: Ulid::generate(),
        bucket: BUCKET.to_string(),
        group_id,
        auth_context: AuthContext {
            user_id: UserId::local(Ulid::generate(), realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        },
        subject: subject(iroh::SecretKey::from_bytes(&[7u8; 32]).public(), "eu-west"),
        start_after: None,
        limit: BULK_PAGE_LIMIT,
        now_ms: 1_000,
        created_at: SystemTime::now(),
    }
}

fn stored_bucket(group_id: GroupId) -> Value {
    let bucket = BucketInfo {
        group_id,
        created_at: UNIX_EPOCH,
        created_by: UserId::local(Ulid::generate(), RealmId::from_bytes([1u8; 32])),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    Value::from(bucket.to_bytes().expect("bucket encodes"))
}

fn capture(group_id: GroupId) -> CaptureRun {
    CaptureRun {
        operation_id: Ulid::from_bytes([3u8; 16]),
        bucket: BUCKET.to_string(),
        group_id,
        written: None,
    }
}

#[test]
fn rejects_regrouped_bucket() {
    // A bucket deleted and recreated for another group must not stay under
    // the authority of the group this run authorized.
    let mut capture = capture(Ulid::generate());
    assert_eq!(capture.transaction(), TransactionMode::Write);
    assert!(matches!(capture.first(), Ok(Next::Call(IoCall::Read(_)))));
    let rows = IoResult::Values(vec![Some(stored_bucket(Ulid::generate())), None]);
    assert_eq!(capture.next(rows), Err(BulkError::BucketChanged));
}

#[test]
fn first_pass_stores() {
    let group_id = Ulid::generate();
    let mut capture = capture(group_id);
    capture.first().unwrap();
    let rows = IoResult::Values(vec![Some(stored_bucket(group_id)), None]);
    assert!(matches!(
        capture.next(rows),
        Ok(Next::Call(IoCall::Write(_)))
    ));
    let Ok(Next::Done(captured)) = capture.next(IoResult::Done) else {
        panic!("the captured run is returned");
    };
    assert_eq!(captured.run.status, PolicyStatus::Active);
}

#[test]
fn finished_run_stays() {
    // A pass never revives or downgrades a run another pass finished.
    use aruna_core::structs::placement::policy::attachment::PolicyBulkRun;
    let operation_id = Ulid::from_bytes([3u8; 16]);
    let run = PolicyBulkRun {
        operation_id,
        bucket: BUCKET.to_string(),
        bucket_identity: (Ulid::generate(), UNIX_EPOCH, UserId::default()),
        generation: 1,
        target_refs: Vec::new(),
        status: PolicyStatus::Superseded,
    };
    let mut close = CloseRun {
        operation_id,
        status: PolicyStatus::Completed,
        written: None,
    };
    close.first().unwrap();
    let stored = IoResult::Values(vec![Some(run.to_bytes().unwrap().into())]);
    assert_eq!(close.next(stored), Ok(Next::Done(Some(run))));
}

#[tokio::test]
async fn bulk_mints_successor() {
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let predecessor = put_object(&context, &fixture, OBJECT).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;
    let operation_id = Ulid::generate();

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("pass runs");

    assert_eq!(report.minted, 1);
    assert!(report.blocked.is_empty());
    let head = read_head(&context, OBJECT).await;
    assert_ne!(head.version_id, predecessor);
    let successor = read_version(&context, OBJECT, head.version_id).await;
    assert_eq!(successor.placement_policies, vec![policy.policy_ref()]);
    assert_eq!(
        successor.state,
        read_version(&context, OBJECT, predecessor).await.state
    );
    // The predecessor keeps its own refs until retention retires it.
    assert!(
        read_version(&context, OBJECT, predecessor)
            .await
            .placement_policies
            .is_empty()
    );
    assert!(read_copy(&context, OBJECT, head.version_id).await.is_some());
    assert!(matches!(
        read_intent(&context, operation_id, OBJECT).await,
        Some(PolicyIntent {
            outcome: PolicyIntentOutcome::Completed { .. },
            ..
        })
    ));

    // A second pass observes no gap and converges.
    let second = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("second pass runs");
    assert_eq!(second.minted, 0);
    assert_eq!(second.covered, 1);
    assert_eq!(second.status, PolicyStatus::Completed);
}

/// Binds the bucket to member 1 of the two-shard test set: it coordinates the keys below "m".
async fn distribute(context: &DriverContext) -> Ulid {
    use crate::distribution::test_record::{binding, record};
    let (snapshot, bytes) = record(true);
    aruna_runner::testing::write_value(
        &context.storage_handle,
        aruna_core::keyspaces::DISTRIBUTION_KEYSPACE,
        snapshot.set_id().to_bytes().to_vec(),
        bytes,
    )
    .await;
    // The inventory a mint keeps current needs the set's ranges opened on this member.
    crate::distribution::test_store::install(
        &context.storage_handle,
        snapshot.set_id(),
        &snapshot.config.ranges,
    )
    .await;
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(stored),
        ..
    }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: S3_BUCKET_KEYSPACE,
            key: BUCKET.as_bytes().to_vec().into(),
            txn_id: None,
        })
        .await
    else {
        panic!("the bucket is stored");
    };
    let mut bucket = BucketInfo::from_bytes(&stored).expect("bucket decodes");
    bucket.distribution = Some(binding(&snapshot, 1, 5));
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: BUCKET.as_bytes().to_vec().into(),
            value: bucket.to_bytes().expect("bucket encodes").into(),
            txn_id: None,
        })
        .await;
    snapshot.set_id()
}

#[tokio::test]
async fn mints_own_ranges() {
    // Member 1 coordinates "a" but not "x": only the coordinator of a range mints there.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let own = put_object(&context, &fixture, "a").await;
    let other = put_object(&context, &fixture, "x").await;
    distribute(&context).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, Ulid::generate())),
        &context,
    )
    .await
    .expect("pass runs");

    assert_eq!(
        (report.minted, report.elsewhere, report.observed),
        (1, 1, 1)
    );
    assert_ne!(read_head(&context, "a").await.version_id, own);
    assert_eq!(read_head(&context, "x").await.version_id, other);
    assert_eq!(count_versions(&context, "x").await, 1);
    assert_eq!(report.status, PolicyStatus::Active);
}

#[tokio::test]
async fn fenced_range_waits() {
    // A range fenced for a transfer is not minted; the run stays open for a later pass.
    use aruna_core::keyspaces::DISTRIBUTION_FENCE_KEYSPACE;
    use aruna_core::structs::storage::distribution::fence::{LocalFence, RangeFence};
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let own = put_object(&context, &fixture, "a").await;
    let set_id = distribute(&context).await;
    let (snapshot, _) = crate::distribution::test_record::record(true);
    let mut fence = LocalFence::default();
    fence.fence_range(RangeFence {
        range_id: snapshot.config.ranges[0].range_id,
        transfer_id: Ulid::from_bytes([3; 16]),
        epoch: 1,
        since_ms: 0,
        uploads_open: false,
    });
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: DISTRIBUTION_FENCE_KEYSPACE,
            key: set_id.to_bytes().to_vec().into(),
            value: fence.to_bytes().expect("fence encodes").into(),
            txn_id: None,
        })
        .await;
    set_default(
        &context,
        &fixture,
        vec![policy(fixture.node_id).policy_ref()],
    )
    .await;

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, Ulid::generate())),
        &context,
    )
    .await
    .expect("pass runs");

    assert_eq!((report.minted, report.replanned), (0, 1));
    assert_eq!(read_head(&context, "a").await.version_id, own);
    assert_eq!(report.status, PolicyStatus::Active);
}

#[test]
fn moved_range_replans() {
    // A mint the range authority refused inside its transaction wrote nothing; the next
    // key goes on and a later pass decides the refused key again.
    use crate::distribution::guard::GuardError;
    use crate::s3::policy::successor::SuccessorError;
    use aruna_core::structs::storage::distribution::route::RouteError;
    let range_id = Ulid::from_bytes([7; 16]);
    for refusal in [
        GuardError::Route(RouteError::StaleRange(range_id)),
        GuardError::Route(RouteError::Moving(range_id)),
    ] {
        let mut operation = PolicyBulkOperation::new(bulk_config(Ulid::generate()));
        operation.state = BulkState::Mint;
        let turn = operation.record_outcome(Err(SuccessorError::Distribution(refusal)));
        assert_eq!(operation.report.replanned, 1);
        assert!(turn.is_ok());
    }
}

#[tokio::test]
async fn denies_non_admin() {
    // Applying a bucket default is a realm-configuration change.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    put_object(&context, &fixture, OBJECT).await;
    let mut config = config(&fixture, Ulid::generate());
    config.auth_context.user_id = UserId::local(Ulid::from_bytes([9u8; 16]), fixture.realm_id);

    let denied = drive(PolicyBulkOperation::new(config), &context).await;

    assert_eq!(denied, Err(BulkError::Unauthorized));
}

/// Drops the durable cache entry, leaving a ref this node can no longer
/// authenticate because no holder answers in a single-node realm.
async fn evict_policy(context: &DriverContext, policy: &VerifiedPolicy) {
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: POLICY_CACHE_KEYSPACE,
            key: cache_key(&policy.policy_ref()),
            txn_id: None,
        })
        .await;
}

#[tokio::test]
async fn bulk_blocks_unresolved() {
    // A ref the node can no longer obtain leaves the object a resumable gap
    // instead of granting anything.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let predecessor = put_object(&context, &fixture, OBJECT).await;
    let unknown = second_policy(fixture.node_id);
    seed_gate(
        &context,
        fixture.realm_id,
        fixture.user_id,
        subject(fixture.node_id, "eu-west"),
        std::slice::from_ref(&unknown),
    )
    .await;
    set_default(&context, &fixture, vec![unknown.policy_ref()]).await;
    evict_policy(&context, &unknown).await;
    let operation_id = Ulid::generate();

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("pass runs");

    assert_eq!(report.minted, 0);
    assert_eq!(
        report.blocked.first().map(|gap| gap.reason),
        Some(PolicyBlockedReason::PolicyUnresolved)
    );
    assert_eq!(read_head(&context, OBJECT).await.version_id, predecessor);
    assert_eq!(report.status, PolicyStatus::Active);
    assert!(matches!(
        read_intent(&context, operation_id, OBJECT).await,
        Some(PolicyIntent {
            outcome: PolicyIntentOutcome::Blocked(PolicyBlockedReason::PolicyUnresolved),
            ..
        })
    ));
}

#[tokio::test]
async fn blocked_copy_resumes() {
    // No compliant local copy blocks the mint; once the ordinary movement
    // path has registered verified bytes again the same run completes it.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let predecessor = put_object(&context, &fixture, OBJECT).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;
    let operation_id = Ulid::generate();
    let copy = take_copy(&context, OBJECT, predecessor).await;

    let blocked = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("first pass runs");

    assert_eq!(
        blocked.blocked.first().map(|gap| gap.reason),
        Some(PolicyBlockedReason::SourceUnavailable)
    );
    assert_eq!(read_head(&context, OBJECT).await.version_id, predecessor);
    let intent = read_intent(&context, operation_id, OBJECT)
        .await
        .expect("blocked intent is durable");
    assert_eq!(
        intent.outcome,
        PolicyIntentOutcome::Blocked(PolicyBlockedReason::SourceUnavailable)
    );

    restore_copy(&context, &copy).await;
    let resumed = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("second pass runs");

    assert_eq!(resumed.minted, 1);
    // The blocked intent kept its successor id, so resuming mints exactly
    // the version the first pass had planned.
    assert_eq!(
        read_head(&context, OBJECT).await.version_id,
        intent.successor_version_id
    );
    assert_eq!(count_versions(&context, OBJECT).await, 2);
}

async fn write_intent(context: &DriverContext, intent: &PolicyIntent) {
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BULK_INTENT_KEYSPACE,
            key: intent.key().to_bytes().expect("key encodes").into(),
            value: intent.to_bytes().expect("intent encodes").into(),
            txn_id: None,
        })
        .await;
}

async fn write_version(
    context: &DriverContext,
    key: &str,
    version_id: Ulid,
    version: &BlobVersion,
) {
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: BLOB_VERSIONS_KEYSPACE,
            key: VersionKey::new(BUCKET, key, version_id)
                .to_bytes()
                .expect("key encodes")
                .into(),
            value: version.to_bytes().expect("version encodes").into(),
            txn_id: None,
        })
        .await;
}

#[tokio::test]
async fn conflict_keeps_page() {
    // A collision on the first object must neither overwrite it nor abandon
    // the rest of the page.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let first = put_object(&context, &fixture, "a.txt").await;
    put_object(&context, &fixture, "b.txt").await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;
    let operation_id = Ulid::generate();
    let taken = Ulid::generate();
    write_intent(
        &context,
        &PolicyIntent {
            operation_id,
            key: "a.txt".to_string(),
            observed_head: read_head(&context, "a.txt").await,
            successor_version_id: taken,
            outcome: PolicyIntentOutcome::Planned,
        },
    )
    .await;
    let stored = read_version(&context, "a.txt", first).await;
    write_version(&context, "a.txt", taken, &stored).await;

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("pass runs");

    assert_eq!(report.replanned, 1);
    assert_eq!(report.minted, 1);
    assert_eq!(read_head(&context, "a.txt").await.version_id, first);
    let head = read_head(&context, "b.txt").await;
    assert_eq!(
        read_version(&context, "b.txt", head.version_id)
            .await
            .placement_policies,
        vec![policy.policy_ref()]
    );
}

#[tokio::test]
async fn bulk_stops_superseded() {
    // A changed default supersedes the run instead of mixing two policies.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    put_object(&context, &fixture, OBJECT).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;
    let operation_id = Ulid::generate();
    drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("first pass runs");

    set_default(&context, &fixture, Vec::new()).await;
    let report = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("second pass runs");

    assert_eq!(report.status, PolicyStatus::Superseded);
    assert_eq!(report.observed, 0);
}

#[tokio::test]
async fn bulk_reuses_successor() {
    // A lost response must reuse the assigned VersionId, not mint another.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    put_object(&context, &fixture, OBJECT).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;
    let operation_id = Ulid::generate();
    drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("first pass runs");
    let successor = read_head(&context, OBJECT).await;

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, operation_id)),
        &context,
    )
    .await
    .expect("second pass runs");

    assert_eq!(report.minted, 0);
    assert_eq!(read_head(&context, OBJECT).await, successor);
    assert_eq!(count_versions(&context, OBJECT).await, 2);
}

#[tokio::test]
async fn concurrent_passes_agree() {
    // Two runs applying the same default may race, but only one successor
    // can exist: the loser sees a changed head and replans.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    put_object(&context, &fixture, OBJECT).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;

    let (first, second) = tokio::join!(
        drive(
            PolicyBulkOperation::new(config(&fixture, Ulid::generate())),
            &context
        ),
        drive(
            PolicyBulkOperation::new(config(&fixture, Ulid::generate())),
            &context
        ),
    );

    let minted = first.expect("first pass runs").minted + second.expect("second pass runs").minted;
    assert!(minted <= 1, "at most one successor may be minted");
    assert_eq!(count_versions(&context, OBJECT).await, 1 + minted);
    let head = read_head(&context, OBJECT).await;
    if minted == 1 {
        assert_eq!(
            read_version(&context, OBJECT, head.version_id)
                .await
                .placement_policies,
            vec![policy.policy_ref()]
        );
    }
}

#[tokio::test]
async fn bulk_unions_existing() {
    // Applying a default may only add refs to the head it re-reads.
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let first = policy(fixture.node_id);
    set_default(&context, &fixture, vec![first.policy_ref()]).await;
    put_object(&context, &fixture, OBJECT).await;

    let second = second_policy(fixture.node_id);
    seed_gate(
        &context,
        fixture.realm_id,
        fixture.user_id,
        subject(fixture.node_id, "eu-west"),
        std::slice::from_ref(&second),
    )
    .await;
    set_default(&context, &fixture, vec![second.policy_ref()]).await;

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, Ulid::generate())),
        &context,
    )
    .await
    .expect("pass runs");

    assert_eq!(report.minted, 1);
    let head = read_head(&context, OBJECT).await;
    let successor = read_version(&context, OBJECT, head.version_id).await;
    assert!(successor.placement_policies.contains(&first.policy_ref()));
    assert!(successor.placement_policies.contains(&second.policy_ref()));
}

#[tokio::test]
async fn bulk_skips_covered() {
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;
    let version_id = put_object(&context, &fixture, OBJECT).await;

    let report = drive(
        PolicyBulkOperation::new(config(&fixture, Ulid::generate())),
        &context,
    )
    .await
    .expect("pass runs");

    assert_eq!(report.covered, 1);
    assert_eq!(report.minted, 0);
    assert_eq!(read_head(&context, OBJECT).await.version_id, version_id);
    assert_eq!(report.status, PolicyStatus::Completed);
}

// A run over several pages completes once every page of one scan found nothing to do; a page
// with a gap keeps the run open to its end.
#[tokio::test]
async fn paged_scan_completes() {
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;
    for key in ["a", "b", "c"] {
        put_object(&context, &fixture, key).await;
    }
    let run = Ulid::generate();
    let pass = async |start_after| {
        let config = BulkConfig {
            start_after,
            limit: 1,
            ..config(&fixture, run)
        };
        let report = drive(PolicyBulkOperation::new(config), &context).await;
        report.expect("pass runs")
    };
    let first = pass(None).await;
    let gap = first.cursor.as_ref().map(|cursor| cursor.as_ref());
    let gap = gap.and_then(|cursor| cursor.strip_suffix(&[super::CLEAN_MARK]));
    let gap = gap.expect("a clean page marks its cursor").to_vec();
    for (mut cursor, status) in [
        (Some(gap.into()), PolicyStatus::Active),
        (first.cursor, PolicyStatus::Completed),
    ] {
        let mut keys = 1;
        let last = loop {
            let report = pass(cursor).await;
            keys += report.observed;
            if report.cursor.is_none() {
                break report;
            }
            cursor = report.cursor;
        };
        assert_eq!((keys, last.status), (3, status));
    }
}

#[test]
fn mint_slices_resolutions() {
    // A bucket whose heads reference more policies than one evaluation may
    // resolve must still mint: each object only carries its own refs.
    use aruna_core::structs::placement::policy::{
        MAX_REF_INPUT, PlacementDecision, PolicyResolution, evaluate_placement,
    };
    use std::collections::BTreeMap;

    let node_id = iroh::SecretKey::from_bytes(&[3u8; 32]).public();
    let refs = (1..=MAX_REF_INPUT as u8 + 5)
        .map(|seed| PlacementPolicyRef {
            policy_id: Ulid::from_bytes([seed; 16]),
            digest: [seed; 32],
        })
        .collect::<Vec<_>>();
    let resolved = refs
        .iter()
        .map(|policy_ref| (policy_ref.policy_id, PolicyResolution::Unresolved))
        .collect::<BTreeMap<_, _>>();
    let object = vec![refs[0], refs[1]];
    let target = vec![refs[9]];

    let sliced = super::mint_resolutions(&resolved, &object, &target);

    assert_eq!(sliced.len(), 3);
    let mut union = object.clone();
    union.extend(target);
    assert!(!matches!(
        evaluate_placement(&union, &sliced, &subject(node_id, "eu-west")),
        PlacementDecision::InvalidInput { .. }
    ));
    assert!(matches!(
        evaluate_placement(&union, &resolved, &subject(node_id, "eu-west")),
        PlacementDecision::InvalidInput { .. }
    ));
}

#[tokio::test]
async fn successor_is_fresh() {
    let (_temp, context, fixture) = full_context().await;
    write_bucket(&context, &fixture).await;
    let predecessor = put_object(&context, &fixture, OBJECT).await;
    let policy = policy(fixture.node_id);
    set_default(&context, &fixture, vec![policy.policy_ref()]).await;

    drive(
        PolicyBulkOperation::new(config(&fixture, Ulid::generate())),
        &context,
    )
    .await
    .expect("pass runs");

    let head = read_head(&context, OBJECT).await;
    let successor = read_version(&context, OBJECT, head.version_id).await;
    let before = read_version(&context, OBJECT, predecessor).await;
    assert!(successor.created_at >= before.created_at);
    assert!(successor.created_at <= SystemTime::now());
}
