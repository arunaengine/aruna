//! Tests part copies: missing uploads, range copies, stored and forwarded policies and denials.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
use crate::tests::policy::{seed_gate, subject};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{UPLOAD_KEYSPACE, UPLOAD_PART_KEYSPACE};
use aruna_core::stream::BackendStream;
use aruna_core::structs::checksum::{HASH_MD5, Hasher};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::multipart::{
    MultipartPart, MultipartPartKey, MultipartUpload, MultipartUploadStatus,
};
use aruna_core::structs::storage::routing::RoutingSnapshot;
use aruna_runner::driver::{DriverContext, drive};
use std::collections::HashMap;
use tempfile::TempDir;

fn test_node_id() -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[7; 32]).public()
}

async fn upload_part_copy(
    context: &DriverContext,
    input: PartCopyInput,
) -> Result<PartCopyResult, PartCopyError> {
    drive(PartCopyOperation::new(input, None), context).await
}

async fn keep_part_policies(
    context: &DriverContext,
    upload: (RealmId, Ulid),
    target: (&str, &str),
    policies: &[PlacementPolicyRef],
) -> Result<(), PartCopyError> {
    let kept = (policies.to_vec(), false);
    drive(KeepPoliciesOperation::new(upload, target, kept), context).await
}

async fn stored_upload(context: &DriverContext, upload_id: Ulid) -> MultipartUpload {
    let read = StorageEffect::Read {
        key_space: UPLOAD_KEYSPACE,
        key: upload_id.to_bytes().to_vec().into(),
        txn_id: None,
    };
    let Event::Storage(StorageEvent::ReadResult {
        value: Some(value), ..
    }) = context.storage_handle.send_storage_effect(read).await
    else {
        panic!("the upload record is stored");
    };
    MultipartUpload::from_bytes(value.as_ref()).unwrap()
}

fn step_input() -> PartCopyInput {
    let realm_id = RealmId::from_bytes([1; 32]);
    PartCopyInput {
        source_bucket: "source".to_string(),
        source_key: "a".to_string(),
        source_version_id: None,
        source_group_id: Ulid::from_bytes([2; 16]),
        dest_bucket: "dest".to_string(),
        dest_key: "b".to_string(),
        upload_id: Ulid::from_bytes([3; 16]),
        part_number: 1,
        range: None,
        user_id: UserId::local(Ulid::from_bytes([4; 16]), realm_id),
        node_id: test_node_id(),
        source_auth_context: AuthContext::anonymous(realm_id),
        conditions: CopySourceConditions::default(),
    }
}

#[test]
fn missing_upload_refused() {
    let mut copy = PartCopyOperation::new(step_input(), None);
    copy.first().unwrap();
    let fenced: Result<(), PurgeFenceError> = Ok(());
    let outcome = aruna_core::calls::ChildOutcome::new(fenced);
    assert!(matches!(
        copy.next(IoResult::Child(outcome)),
        Ok(Next::Call(IoCall::Read(_)))
    ));
    let answer = copy.next(IoResult::Values(vec![None]));
    assert_eq!(
        answer,
        Err(PartCopyError::UploadPart(UploadPartError::NoSuchUpload))
    );
}

#[test]
fn no_policies_finish() {
    let upload = (RealmId::from_bytes([1; 32]), Ulid::from_bytes([3; 16]));
    let mut keep = KeepPoliciesOperation::new(upload, ("dest", "b"), (Vec::new(), false));
    assert_eq!(keep.first(), Ok(Next::Done(())));
}

#[test]
fn store_uses_transaction() {
    let store = StorePoliciesOperation::new(("dest", "b"), Ulid::from_bytes([3; 16]), (&[], 0));
    assert_eq!(store.transaction(), TransactionMode::Write);
}

async fn full_context() -> (TempDir, DriverContext) {
    aruna_test_harness::s3::full_context().await
}

async fn put_source(
    context: &DriverContext,
    realm_id: RealmId,
    group_id: GroupId,
    node_id: aruna_core::id::NodeId,
    bucket: &str,
    key: &str,
    data: &'static [u8],
) {
    let gate = drive(GateOperation::new(realm_id, 1_000), context)
        .await
        .expect("subject reads");
    let mut operation = PutObjectOperation::new(PutObjectConfig {
        user_id: UserId::local(Ulid::generate(), realm_id),
        group_id,
        realm_id,
        node_id,
        request: PutObjectInput {
            bucket: bucket.to_string(),
            key: key.to_string(),
            content_length: Some(data.len() as u64),
            body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(data))),
        },
        expected_checksums: vec![],
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: RoutingSnapshot::single(group_id),
    });
    if let Some(gate) = gate {
        operation = operation.with_gate(gate);
    }
    drive(operation, context).await.unwrap();
}

async fn seed_multipart_upload(
    context: &DriverContext,
    upload_id: Ulid,
    bucket: &str,
    key: &str,
    group_id: GroupId,
    user_id: UserId,
) {
    seed_upload_policies(
        context,
        upload_id,
        bucket,
        key,
        group_id,
        user_id,
        Vec::new(),
    )
    .await
}

async fn seed_upload_policies(
    context: &DriverContext,
    upload_id: Ulid,
    bucket: &str,
    key: &str,
    group_id: GroupId,
    user_id: UserId,
    policies: Vec<PlacementPolicyRef>,
) {
    let record = MultipartUpload {
        backend: BackendRef::node_default(),
        storage_class: None,
        upload_id,
        bucket: bucket.to_string(),
        key: key.to_string(),
        group_id,
        created_by: user_id,
        created_at: SystemTime::now(),
        status: MultipartUploadStatus::Open,
        checksum_hint: None,
        metadata: HashMap::new(),
        subject_generation: u64::from(!policies.is_empty()),
        placement_policies: policies,
        completing_since_ms: None,
        backend_upload: None,
        encryption: None,
    };
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: UPLOAD_KEYSPACE,
            key: upload_id.to_bytes().to_vec().into(),
            value: record.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

#[tokio::test]
async fn range_copy_persists() {
    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let group_id = Ulid::generate();
    let node_id = context.net_handle.as_ref().unwrap().node_id();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let upload_id = Ulid::generate();

    put_source(
        &context,
        realm_id,
        group_id,
        node_id,
        "bucket",
        "source.txt",
        b"0123456789",
    )
    .await;
    seed_multipart_upload(&context, upload_id, "bucket", "dest.txt", group_id, user_id).await;

    let result = upload_part_copy(
        &context,
        PartCopyInput {
            source_bucket: "bucket".to_string(),
            source_key: "source.txt".to_string(),
            source_version_id: None,
            source_group_id: group_id,
            dest_bucket: "bucket".to_string(),
            dest_key: "dest.txt".to_string(),
            upload_id,
            part_number: 1,
            range: Some(ObjectRangeRequest::StartEnd { start: 2, end: 5 }),
            user_id,
            node_id: test_node_id(),
            source_auth_context: AuthContext::anonymous(realm_id),
            conditions: CopySourceConditions::default(),
        },
    )
    .await
    .unwrap();

    assert_eq!(result.part_location.blob_size, 4);
    let expected = Hasher::new_with_bytes(b"2345").to_map();
    assert_eq!(
        result.part_location.hashes.get(HASH_MD5),
        expected.get(HASH_MD5)
    );

    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: UPLOAD_PART_KEYSPACE,
            key: MultipartPartKey::new(upload_id, 1)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing part record");
    };
    let part = MultipartPart::from_bytes(value.expect("missing part record").as_ref()).unwrap();
    assert_eq!(part.part_number, 1);
    assert_eq!(part.location.blob_size, 4);
    assert_eq!(part.location.created_by, user_id);
}

#[tokio::test]
async fn copy_stores_policies() {
    // A part copied from a governed source stores its refs on the upload, so
    // the composed object cannot be less constrained than what it copied.
    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([3u8; 32]);
    let group_id = Ulid::generate();
    let node_id = context.net_handle.as_ref().unwrap().node_id();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let upload_id = Ulid::generate();
    let rule = aruna_core::structs::placement::policy::VerifiedPolicy::verify(
        aruna_core::structs::placement::policy::PlacementPolicy::new(
            Ulid::from_bytes([4u8; 16]),
            "residency".to_string(),
            vec![aruna_core::structs::placement::policy::PlacementSelector {
                node_id: Some(node_id),
                location: None,
                labels: Vec::new(),
                executor_kind: None,
            }],
        )
        .expect("policy is valid"),
    )
    .expect("policy verifies");
    let policy = rule.policy_ref();
    seed_gate(
        &context,
        realm_id,
        user_id,
        subject(node_id, "eu-west"),
        &[rule],
    )
    .await;
    seed_governed_bucket(&context, group_id, user_id, vec![policy]).await;

    put_source(
        &context,
        realm_id,
        group_id,
        node_id,
        "bucket",
        "source.txt",
        b"0123456789",
    )
    .await;
    seed_multipart_upload(&context, upload_id, "bucket", "dest.txt", group_id, user_id).await;

    upload_part_copy(
        &context,
        PartCopyInput {
            source_bucket: "bucket".to_string(),
            source_key: "source.txt".to_string(),
            source_version_id: None,
            source_group_id: group_id,
            dest_bucket: "bucket".to_string(),
            dest_key: "dest.txt".to_string(),
            upload_id,
            part_number: 1,
            range: None,
            user_id,
            node_id,
            source_auth_context: AuthContext::anonymous(realm_id),
            conditions: CopySourceConditions::default(),
        },
    )
    .await
    .unwrap();

    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: UPLOAD_KEYSPACE,
            key: upload_id.to_bytes().to_vec().into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing upload record");
    };
    let record =
        MultipartUpload::from_bytes(value.expect("missing upload record").as_ref()).unwrap();
    assert_eq!(record.placement_policies, vec![policy]);
    // Later parts are checked against the generation that admitted the first rules.
    assert_eq!(record.subject_generation, 1);
}

#[tokio::test]
async fn refuses_denied_part() {
    // A part may only land after the destination is admitted for every ref
    // the finished object carries; the stored refs alone are not a gate.
    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([5u8; 32]);
    let group_id = Ulid::generate();
    let node_id = context.net_handle.as_ref().unwrap().node_id();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let upload_id = Ulid::generate();
    let elsewhere = iroh::SecretKey::from_bytes(&[9u8; 32]).public();
    let rule = aruna_core::structs::placement::policy::VerifiedPolicy::verify(
        aruna_core::structs::placement::policy::PlacementPolicy::new(
            Ulid::from_bytes([7u8; 16]),
            "residency".to_string(),
            vec![aruna_core::structs::placement::policy::PlacementSelector {
                node_id: Some(elsewhere),
                location: None,
                labels: Vec::new(),
                executor_kind: None,
            }],
        )
        .expect("policy is valid"),
    )
    .expect("policy verifies");
    let policy = rule.policy_ref();
    seed_gate(
        &context,
        realm_id,
        user_id,
        subject(node_id, "eu-west"),
        &[rule],
    )
    .await;

    put_source(
        &context,
        realm_id,
        group_id,
        node_id,
        "bucket",
        "source.txt",
        b"0123456789",
    )
    .await;
    seed_upload_policies(
        &context,
        upload_id,
        "bucket",
        "dest.txt",
        group_id,
        user_id,
        vec![policy],
    )
    .await;

    let error = upload_part_copy(
        &context,
        PartCopyInput {
            source_bucket: "bucket".to_string(),
            source_key: "source.txt".to_string(),
            source_version_id: None,
            source_group_id: group_id,
            dest_bucket: "bucket".to_string(),
            dest_key: "dest.txt".to_string(),
            upload_id,
            part_number: 1,
            range: None,
            user_id,
            node_id,
            source_auth_context: AuthContext::anonymous(realm_id),
            conditions: CopySourceConditions::default(),
        },
    )
    .await
    .unwrap_err();

    assert_eq!(
        error,
        PartCopyError::UploadPart(UploadPartError::PolicyGateError(PolicyGateError::Denied {
            policy_ids: vec![policy.policy_id]
        }))
    );
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: UPLOAD_PART_KEYSPACE,
            key: MultipartPartKey::new(upload_id, 1)
                .to_bytes()
                .unwrap()
                .into(),
            txn_id: None,
        })
        .await
    else {
        panic!("missing part read");
    };
    assert!(value.is_none(), "a refused part must write no bytes");
}

// A part copied on another member keeps its source's refs on the upload once this node is
// admitted for them, and is refused when it is not.
#[tokio::test]
async fn keeps_forwarded_policies() {
    use aruna_core::structs::placement::policy::{
        PlacementPolicy, PlacementSelector, VerifiedPolicy,
    };
    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let group_id = Ulid::generate();
    let node_id = context.net_handle.as_ref().unwrap().node_id();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let rule = |seed: u8, node| {
        let selector = PlacementSelector {
            node_id: Some(node),
            location: None,
            labels: Vec::new(),
            executor_kind: None,
        };
        let policy = PlacementPolicy::new(
            Ulid::from_bytes([seed; 16]),
            "residency".to_string(),
            vec![selector],
        );
        VerifiedPolicy::verify(policy.expect("policy is valid")).expect("policy verifies")
    };
    let here = rule(8, node_id);
    let elsewhere = rule(9, iroh::SecretKey::from_bytes(&[9u8; 32]).public());
    let (allowed, denied) = (here.policy_ref(), elsewhere.policy_ref());
    let subject = subject(node_id, "eu-west");
    seed_gate(&context, realm_id, user_id, subject, &[here, elsewhere]).await;
    let upload_id = Ulid::generate();
    seed_multipart_upload(&context, upload_id, "bucket", "dest.txt", group_id, user_id).await;

    let target = ("bucket", "dest.txt");
    keep_part_policies(&context, (realm_id, upload_id), target, &[allowed])
        .await
        .unwrap();
    let record = stored_upload(&context, upload_id).await;
    assert_eq!(record.placement_policies, vec![allowed]);
    let error = keep_part_policies(&context, (realm_id, upload_id), target, &[denied])
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        PartCopyError::UploadPart(UploadPartError::PolicyGateError(_))
    ));
    let missing = (realm_id, Ulid::generate());
    assert_eq!(
        keep_part_policies(&context, missing, target, &[]).await,
        Ok(())
    );
}

// An upload id of another bucket or key is refused before its refs change, also inside
// the merge transaction itself.
#[tokio::test]
async fn merge_checks_target() {
    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([6u8; 32]);
    let group_id = Ulid::generate();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let upload_id = Ulid::generate();
    seed_multipart_upload(&context, upload_id, "bucket", "dest.txt", group_id, user_id).await;
    let policy = PlacementPolicyRef {
        policy_id: Ulid::from_bytes([8; 16]),
        digest: [8; 32],
    };
    let mismatch = Err(PartCopyError::UploadPart(
        UploadPartError::UploadTargetMismatch,
    ));

    let other = ("bucket", "other.txt");
    let kept = keep_part_policies(&context, (realm_id, upload_id), other, &[policy]).await;
    assert_eq!(kept, mismatch);
    let other = ("other", "dest.txt");
    let store = StorePoliciesOperation::new(other, upload_id, (&[policy], 1));
    let stored = drive(store, &context).await;
    assert_eq!(stored, mismatch);
    let record = stored_upload(&context, upload_id).await;
    assert!(record.placement_policies.is_empty());
}

async fn seed_governed_bucket(
    context: &DriverContext,
    group_id: GroupId,
    user_id: UserId,
    policies: Vec<aruna_core::structs::placement::policy::PlacementPolicyRef>,
) {
    let bucket = aruna_core::structs::storage::blob::BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: policies,
        placement_policy_generation: 1,
        compression: Compression::Off,
        distribution: None,
    };
    let _ = context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: aruna_core::keyspaces::S3_BUCKET_KEYSPACE,
            key: b"bucket".to_vec().into(),
            value: bucket.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
}

#[tokio::test]
async fn upload_precedes_lookup() {
    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let group_id = Ulid::generate();
    let user_id = UserId::local(Ulid::generate(), realm_id);

    let error = upload_part_copy(
        &context,
        PartCopyInput {
            source_bucket: "missing-source".to_string(),
            source_key: "missing.txt".to_string(),
            source_version_id: None,
            source_group_id: group_id,
            dest_bucket: "dest".to_string(),
            dest_key: "object.txt".to_string(),
            upload_id: Ulid::generate(),
            part_number: 1,
            range: None,
            user_id,
            node_id: test_node_id(),
            source_auth_context: AuthContext {
                user_id,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            conditions: CopySourceConditions::default(),
        },
    )
    .await
    .unwrap_err();

    assert_eq!(
        error,
        PartCopyError::UploadPart(UploadPartError::NoSuchUpload)
    );
}

#[tokio::test]
async fn unsatisfiable_range_errors() {
    let (_temp, context) = full_context().await;
    let realm_id = RealmId::from_bytes([2u8; 32]);
    let group_id = Ulid::generate();
    let node_id = context.net_handle.as_ref().unwrap().node_id();
    let user_id = UserId::local(Ulid::generate(), realm_id);
    let upload_id = Ulid::generate();

    put_source(
        &context,
        realm_id,
        group_id,
        node_id,
        "bucket",
        "source.txt",
        b"0123456789",
    )
    .await;
    seed_multipart_upload(&context, upload_id, "bucket", "dest.txt", group_id, user_id).await;

    // Behind the end, and over the end: a shorter part than asked for is refused too.
    for start in [100, 5] {
        let error = upload_part_copy(
            &context,
            PartCopyInput {
                source_bucket: "bucket".to_string(),
                source_key: "source.txt".to_string(),
                source_version_id: None,
                source_group_id: group_id,
                dest_bucket: "bucket".to_string(),
                dest_key: "dest.txt".to_string(),
                upload_id,
                part_number: 1,
                range: Some(ObjectRangeRequest::StartEnd { start, end: 200 }),
                user_id,
                node_id: test_node_id(),
                source_auth_context: AuthContext {
                    user_id,
                    realm_id,
                    path_restrictions: None,
                    session: None,
                },
                conditions: CopySourceConditions::default(),
            },
        )
        .await
        .unwrap_err();

        assert_eq!(error, PartCopyError::Get(GetObjectError::InvalidRange));
    }
}
