//! Tests successor minting: fences, mutation replay, stale heads and intent handling.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    CapturedDefault, MintState, MintSuccessorOperation, SuccessorError, SuccessorMint,
    SuccessorOutcome, SuccessorPlan, successor_version,
};
use crate::s3::abe_copies::{RekeyProgress, copy_row as envelope_row};
use crate::s3::purge_fence::PurgeFenceError;
use crate::s3::usage::QuotaGate;
use aruna_core::blob_records::HeadAliasContext;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::compute::SecretBytes;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    ABE_COPY_KEYSPACE, ABE_REKEY_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
    BLOB_VERSIONS_KEYSPACE, COPY_OWNER_KEYSPACE, MANAGED_COPY_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::structs::checksum::HASH_BLAKE3;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::placement::node_subject::NodeSubjectRecord;
use aruna_core::structs::placement::policy::attachment::{
    BULK_INTENT_KEYSPACE, PolicyBlockedReason, PolicyIntent, PolicyIntentOutcome,
    PolicyMutationRecord, PolicyRefMode,
};
use aruna_core::structs::placement::policy::{
    PlacementPolicy, PlacementPolicyRef, PlacementSelector, PlacementSubject, PolicyResolution,
    VerifiedPolicy,
};
use aruna_core::structs::storage::abe::{
    EnvelopePlan, PendingCopy, create_envelope, create_parameters,
};
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BackendRef, BlobVersion, BucketInfo, CopyOwner,
    CurrentVersionPointer, ManagedCopyRecord, ManagedCopyState, VersionKey,
};
use aruna_core::structs::storage::distribution::OriginalEpoch;
use aruna_core::structs::storage::encryption::{BucketKeyRef, public_key_of};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::format::EncodingClass;
use aruna_core::structs::storage::format::{PithosLayout, StoredFormat};
use aruna_core::structs::storage::storage_purge::{StoragePurgeFence, StoragePurgeScope};
use aruna_core::structs::storage::usage::{UsageCounters, usage_group_key};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use std::collections::{BTreeMap, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};
use ulid::Ulid;

const BUCKET: &str = "bucket";
const OBJECT: &str = "path/file.txt";
const CONTENT: [u8; 32] = [6u8; 32];

fn node_id() -> NodeId {
    iroh::SecretKey::from_bytes(&[3u8; 32]).public()
}

fn realm_id() -> RealmId {
    RealmId::from_bytes([1u8; 32])
}

fn user_id() -> UserId {
    UserId::nil(realm_id())
}

fn context() -> HeadAliasContext {
    HeadAliasContext::new(
        realm_id(),
        Ulid::from_bytes([2u8; 16]),
        node_id(),
        BUCKET,
        OBJECT,
    )
}

fn bucket() -> BucketInfo {
    BucketInfo {
        group_id: Ulid::from_bytes([2u8; 16]),
        created_at: UNIX_EPOCH,
        created_by: user_id(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 3,
        compression: Compression::Off,
        distribution: None,
    }
}

fn subject() -> PlacementSubject {
    PlacementSubject {
        node_id: node_id(),
        generation: 1,
        location: "eu-west".to_string(),
        labels: BTreeMap::new(),
        executor_kind: None,
        local_to_controller: true,
    }
}

fn verified(seed: u8, allowed_node: Option<NodeId>) -> VerifiedPolicy {
    let policy = PlacementPolicy::new(
        Ulid::from_bytes([seed; 16]),
        "residency".to_string(),
        vec![PlacementSelector {
            node_id: allowed_node,
            location: allowed_node.is_none().then(|| "eu-west".to_string()),
            labels: Vec::new(),
            executor_kind: None,
        }],
    )
    .expect("policy is valid");
    VerifiedPolicy::verify(policy).expect("policy verifies")
}

fn resolution(policy: &VerifiedPolicy) -> BTreeMap<Ulid, PolicyResolution> {
    BTreeMap::from([(
        policy.policy().policy_id,
        PolicyResolution::Known(policy.clone()),
    )])
}

fn head() -> CurrentVersionPointer {
    CurrentVersionPointer::new_with_generation(Ulid::from_bytes([7u8; 16]), 4)
}

fn plan(target: Vec<PlacementPolicyRef>, mode: PolicyRefMode) -> SuccessorPlan {
    SuccessorPlan {
        context: context(),
        mutation_id: Ulid::from_bytes([8u8; 16]),
        expected_head: head(),
        bucket_identity: bucket().identity(),
        target_refs: target,
        mode,
        successor_version_id: Ulid::from_bytes([9u8; 16]),
        created_at: UNIX_EPOCH,
        auth_context: AuthContext {
            user_id: user_id(),
            realm_id: realm_id(),
            path_restrictions: None,
            session: None,
        },
        subject: subject(),
        resolved: BTreeMap::new(),
        intent: None,
        captured_default: None,
    }
}

fn intent() -> PolicyIntent {
    PolicyIntent {
        operation_id: Ulid::from_bytes([3u8; 16]),
        key: OBJECT.to_string(),
        observed_head: head(),
        successor_version_id: Ulid::from_bytes([9u8; 16]),
        outcome: PolicyIntentOutcome::Planned,
    }
}

#[test]
fn successor_obeys_fence() {
    let mut operation = MintSuccessorOperation::new(plan(Vec::new(), PolicyRefMode::Replace));
    operation.first().unwrap();
    let fence = StoragePurgeFence {
        job_id: JobId::from_bytes([12; 16]),
        scope: StoragePurgeScope::File {
            bucket: BUCKET.to_string(),
            key: OBJECT.to_string(),
        },
    };

    let turn = operation.next(read(Some(fence.to_bytes().unwrap())));

    assert_eq!(
        turn.err(),
        Some(SuccessorError::Purge(PurgeFenceError::Suspended))
    );
}

#[test]
fn operation_commits_outcome() {
    // A replayed mutation ends the run; the runner commits its read transaction.
    let mut operation = MintSuccessorOperation::new(plan(Vec::new(), PolicyRefMode::Replace));
    operation.first().unwrap();
    operation.next(read(None)).unwrap();
    let record = PolicyMutationRecord {
        mutation_id: Ulid::from_bytes([8u8; 16]),
        params: plan(Vec::new(), PolicyRefMode::Replace).params(),
        successor_version_id: Ulid::from_bytes([4u8; 16]),
        effective_refs: Vec::new(),
        materialized: true,
    };
    let turn = operation.next(read(Some(record.to_bytes().unwrap())));
    assert!(matches!(
        turn,
        Ok(Next::Done(SuccessorOutcome::Replayed { .. }))
    ));
}

fn location() -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "aruna".to_string(),
        backend_path: "objects/one".to_string(),
        ulid: Ulid::from_bytes([5u8; 16]),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 3,
        hashes: HashMap::from([(HASH_BLAKE3.to_string(), CONTENT.to_vec())]),
    }
}

fn materialized(refs: Vec<PlacementPolicyRef>) -> BlobVersion {
    BlobVersion::materialized(
        CONTENT,
        BackendRef::node_default(),
        EncodingClass::Raw,
        UNIX_EPOCH,
        user_id(),
        None,
    )
    .with_policies(refs)
    .expect("refs stored")
}

/// One registered local copy of the predecessor, as the write path leaves it.
fn copy_row(refs: Vec<PlacementPolicyRef>, state: ManagedCopyState) -> (Key, Value) {
    let record = ManagedCopyRecord::new(
        VersionKey::new(BUCKET, OBJECT, head().version_id),
        node_id(),
        location(),
        refs,
        7,
        state,
    )
    .expect("record builds");
    (
        Key::from(record.key().to_bytes().expect("key encodes")),
        Value::from(record.to_bytes().expect("record encodes")),
    )
}

fn read(value: Option<Vec<u8>>) -> IoResult {
    IoResult::Values(vec![value.map(Into::into)])
}

fn head_read(value: Option<Vec<u8>>) -> IoResult {
    IoResult::Values(vec![value.map(Into::into), None])
}

/// The bucket and the live subject the exposing transaction re-reads.
fn drift(bucket: Option<Vec<u8>>, record: NodeSubjectRecord) -> IoResult {
    IoResult::Values(vec![
        bucket.map(Into::into),
        Some(Value::from(record.to_bytes().expect("record encodes"))),
    ])
}

fn advertised() -> NodeSubjectRecord {
    NodeSubjectRecord::seed(subject()).expect("subject is valid")
}

fn copies(rows: Vec<(Key, Value)>) -> IoResult {
    IoResult::Page { rows, next: None }
}

/// Drives the mint through mutation, head, bucket, version and the free
/// successor id, up to the copy scan.
fn drive_to_copy(mint: &mut SuccessorMint, version: &BlobVersion) -> Option<IoCall> {
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    if mint.plan.intent.is_some() {
        mint.step_calls(read(None)).expect("intent absent");
    }
    mint.step_calls(head_read(Some(head().to_bytes().unwrap())))
        .expect("head matches");
    mint.step_calls(drift(Some(bucket().to_bytes().unwrap()), advertised()))
        .expect("bucket matches");
    let effects = mint
        .step_calls(read(Some(version.to_bytes().unwrap())))
        .expect("version decodes");
    match effects {
        Some(_) => mint.step_calls(read(None)).expect("successor id is free"),
        None => None,
    }
}

fn batch_writes(call: IoCall) -> Vec<(&'static str, Vec<u8>, Vec<u8>)> {
    let IoCall::Write(writes) = call else {
        panic!("expected a batch write");
    };
    writes
        .into_iter()
        .map(|(key_space, key, value)| (key_space, key.to_vec(), value.to_vec()))
        .collect()
}

/// Runs the embedded counter update from the record batch to its deltas
/// and returns the counters the owning group would commit from zero.
fn group_counters(mint: &mut SuccessorMint) -> UsageCounters {
    let mut effect = first_effect(
        mint.step_calls(IoResult::Done)
            .expect("the usage update starts"),
    );
    // A materialized mint reads the realm config first; without one the
    // group is unlimited and the counter update starts right after.
    if mint.state == MintState::ReadQuota {
        effect = first_effect(mint.step_calls(read(None)).expect("no ceiling applies"));
    }
    let IoCall::AddUsage { deltas, .. } = effect else {
        panic!("expected the counter deltas");
    };
    let group_key = usage_group_key(bucket().group_id);
    let (_, delta) = deltas
        .into_iter()
        .find(|(key, _)| key.as_ref() == group_key.as_slice())
        .expect("the group counter is charged");
    let mut counters = UsageCounters::default();
    counters.apply(&delta).expect("the delta applies");
    counters
}

fn first_effect(call: Option<IoCall>) -> IoCall {
    call.expect("a call follows")
}

#[test]
fn replays_recorded_mutation() {
    // A lost response must resolve to the recorded successor, not a new one.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Replace));
    let record = PolicyMutationRecord {
        mutation_id: Ulid::from_bytes([8u8; 16]),
        params: plan(Vec::new(), PolicyRefMode::Replace).params(),
        successor_version_id: Ulid::from_bytes([4u8; 16]),
        effective_refs: Vec::new(),
        materialized: true,
    };
    mint.start_calls().expect("start builds");

    assert_eq!(
        mint.step_calls(read(Some(record.to_bytes().unwrap())))
            .expect("replay decides"),
        None
    );
    assert_eq!(
        mint.outcome(),
        Some(&SuccessorOutcome::Replayed {
            version_id: Ulid::from_bytes([4u8; 16]),
            refs: Vec::new(),
            materialized: true,
        })
    );
}

#[test]
fn rejects_reused_mutation() {
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    let record = PolicyMutationRecord {
        mutation_id: Ulid::from_bytes([8u8; 16]),
        params: plan(Vec::new(), PolicyRefMode::Replace).params(),
        successor_version_id: Ulid::from_bytes([4u8; 16]),
        effective_refs: Vec::new(),
        materialized: true,
    };
    mint.start_calls().expect("start builds");

    assert_eq!(
        mint.step_calls(read(Some(record.to_bytes().unwrap()))),
        Err(SuccessorError::MutationConflict(Ulid::from_bytes(
            [8u8; 16]
        )))
    );
}

#[test]
fn rejects_stale_head() {
    // A concurrent write advanced the head, so the successor must not roll it
    // back to the version this mutation was planned against.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Replace));
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    let moved = CurrentVersionPointer::new_with_generation(Ulid::from_bytes([1u8; 16]), 5);

    assert_eq!(
        mint.step_calls(head_read(Some(moved.to_bytes().unwrap()))),
        Err(SuccessorError::HeadConflict {
            current: Some(moved)
        })
    );
}

// A request for one file names no epoch, so it fits a head of a distributed bucket too; a run names
// the whole head.
#[test]
fn epoch_left_open() {
    let stored = head().with_epoch(OriginalEpoch(3));
    for (named, fits) in [(0, true), (3, true), (2, false)] {
        let mut plan = plan(Vec::new(), PolicyRefMode::Replace);
        plan.expected_head = head().with_epoch(OriginalEpoch(named));
        let mut mint = SuccessorMint::new(plan);
        mint.start_calls().expect("start builds");
        mint.step_calls(read(None)).expect("mutation absent");
        let step = mint.step_calls(head_read(Some(stored.to_bytes().unwrap())));
        assert_eq!(step.is_ok(), fits, "{named}");
        assert_eq!(mint.head_epoch.0, if fits { 3 } else { 0 });
    }
}

#[test]
fn rejects_changed_bucket() {
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Replace));
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    mint.step_calls(head_read(Some(head().to_bytes().unwrap())))
        .expect("head matches");
    let mut recreated = bucket();
    recreated.created_at = UNIX_EPOCH + std::time::Duration::from_secs(9);

    assert_eq!(
        mint.step_calls(drift(Some(recreated.to_bytes().unwrap()), advertised())),
        Err(SuccessorError::BucketChanged)
    );
}

#[test]
fn needs_set_hint() {
    // A successor id planned without the set hint is refused in a distributed bucket.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Replace));
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    mint.step_calls(head_read(Some(head().to_bytes().unwrap())))
        .expect("head matches");
    let mut bound = bucket();
    bound.distribution = Some(super::DistributionBinding {
        set_id: Ulid::from_bytes([5; 16]),
        member_id: Ulid::from_bytes([6; 16]),
        incarnation: 1,
        revision: Default::default(),
    });
    assert_eq!(
        mint.step_calls(drift(Some(bound.to_bytes().unwrap()), advertised())),
        Err(SuccessorError::BucketChanged)
    );
}

#[test]
fn reuses_empty_object() {
    // A zero-length governed object still gets a successor: the hash, not
    // the size, proves the registered bytes are the predecessor's.
    let policy = verified(1, Some(node_id()));
    let refs = vec![policy.policy_ref()];
    let version = VersionKey::new(BUCKET, OBJECT, head().version_id);
    let mut empty = location();
    empty.blob_size = 0;
    let record = ManagedCopyRecord::new(
        version.clone(),
        node_id(),
        empty,
        refs.clone(),
        7,
        ManagedCopyState::Registered,
    )
    .expect("record builds")
    .stored_under(subject().generation);

    assert!(
        super::reusable_copy(&record.key(), &record, &version, &subject(), CONTENT, &refs)
            .is_some()
    );
}

#[test]
fn rejects_moved_subject() {
    // The plan was evaluated against the subject this node advertised then;
    // a drift before the commit must not expose bytes nothing evaluated.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Union));
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    mint.step_calls(head_read(Some(head().to_bytes().unwrap())))
        .expect("head matches");
    let mut moved = advertised();
    moved.subject.generation = 9;

    assert_eq!(
        mint.step_calls(drift(Some(bucket().to_bytes().unwrap()), moved)),
        Err(SuccessorError::SubjectDrift)
    );

    // A node that stopped serving is refused under the same generation.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Union));
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    mint.step_calls(head_read(Some(head().to_bytes().unwrap())))
        .expect("head matches");
    let mut blocked = advertised();
    blocked.serving_blocked = true;

    assert_eq!(
        mint.step_calls(drift(Some(bucket().to_bytes().unwrap()), blocked)),
        Err(SuccessorError::SubjectDrift)
    );
}

#[test]
fn rejects_changed_default() {
    // A run's target is bound into its own transaction: a default that moved
    // on supersedes the run before any old target commits.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Union));
    mint.plan.captured_default = Some(CapturedDefault {
        generation: 2,
        refs: Vec::new(),
    });
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    mint.step_calls(head_read(Some(head().to_bytes().unwrap())))
        .expect("head matches");

    assert_eq!(
        mint.step_calls(drift(Some(bucket().to_bytes().unwrap()), advertised())),
        Err(SuccessorError::DefaultChanged { current: 3 })
    );
}

#[test]
fn rejects_taken_version() {
    // The assigned successor id must be free; existing bytes are never
    // overwritten.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");
    mint.step_calls(head_read(Some(head().to_bytes().unwrap())))
        .expect("head matches");
    mint.step_calls(drift(Some(bucket().to_bytes().unwrap()), advertised()))
        .expect("bucket matches");
    mint.step_calls(read(Some(materialized(Vec::new()).to_bytes().unwrap())))
        .expect("version decodes");

    assert_eq!(
        mint.step_calls(read(Some(materialized(Vec::new()).to_bytes().unwrap()))),
        Err(SuccessorError::VersionCollision(Ulid::from_bytes(
            [9u8; 16]
        )))
    );
}

#[test]
fn rejects_foreign_intent() {
    // Another pass owns this object's intent, so this one may not write.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Union));
    mint.plan.intent = Some(intent());
    let mut stored = intent();
    stored.successor_version_id = Ulid::from_bytes([4u8; 16]);
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");

    assert_eq!(
        mint.step_calls(read(Some(stored.to_bytes().unwrap()))),
        Err(SuccessorError::IntentConflict)
    );
}

#[test]
fn keeps_completed_intent() {
    // Completed evidence never regresses to a replanned or blocked outcome.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Union));
    mint.plan.intent = Some(intent());
    let mut stored = intent();
    stored.outcome = PolicyIntentOutcome::Completed {
        version_id: Ulid::from_bytes([9u8; 16]),
        materialized: true,
    };
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");

    assert_eq!(
        mint.step_calls(read(Some(stored.to_bytes().unwrap()))),
        Err(SuccessorError::IntentConflict)
    );
}

#[test]
fn replans_stale_intent() {
    // An intent planned against an older head is replaced by this pass, not
    // treated as a competing one.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Union));
    mint.plan.intent = Some(intent());
    let mut stored = intent();
    stored.observed_head =
        CurrentVersionPointer::new_with_generation(Ulid::from_bytes([1u8; 16]), 2);
    stored.successor_version_id = Ulid::from_bytes([4u8; 16]);
    mint.start_calls().expect("start builds");
    mint.step_calls(read(None)).expect("mutation absent");

    assert!(
        mint.step_calls(read(Some(stored.to_bytes().unwrap())))
            .expect("stale intent is replanned")
            .is_some()
    );
}

#[test]
fn union_keeps_existing() {
    // A bucket-default application may only add refs.
    let existing = verified(1, Some(node_id()));
    let added = verified(2, None);
    let mut mint = SuccessorMint::new(plan(vec![added.policy_ref()], PolicyRefMode::Union));
    mint.plan.resolved = resolution(&existing);
    mint.plan.resolved.extend(resolution(&added));
    let effect = drive_to_copy(&mut mint, &materialized(vec![existing.policy_ref()]))
        .expect("copy scan follows");

    let IoCall::Page { space, .. } = effect else {
        panic!("expected the managed-copy scan");
    };
    assert_eq!(space, MANAGED_COPY_KEYSPACE);
    assert!(mint.effective_refs.contains(&existing.policy_ref()));
    assert!(mint.effective_refs.contains(&added.policy_ref()));
}

#[test]
fn replace_can_relax() {
    // The realm-admin mutation is an exact replacement, unlike the bulk union.
    let existing = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Replace));
    drive_to_copy(&mut mint, &materialized(vec![existing.policy_ref()]));

    assert!(mint.effective_refs.is_empty());
}

#[test]
fn blocks_unresolved_policy() {
    // Without the referenced document nothing is granted.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    assert_eq!(drive_to_copy(&mut mint, &materialized(Vec::new())), None);

    assert_eq!(
        mint.outcome(),
        Some(&SuccessorOutcome::Blocked(
            PolicyBlockedReason::PolicyUnresolved
        ))
    );
}

#[test]
fn blocks_denied_destination() {
    let elsewhere = iroh::SecretKey::from_bytes(&[4u8; 32]).public();
    let policy = verified(1, Some(elsewhere));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    assert_eq!(drive_to_copy(&mut mint, &materialized(Vec::new())), None);

    assert_eq!(
        mint.outcome(),
        Some(&SuccessorOutcome::Blocked(
            PolicyBlockedReason::DestinationDenied
        ))
    );
}

#[test]
fn blocks_missing_copy() {
    // A materialized successor cannot complete without verified local bytes.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");

    // A blocked mutation without a run writes nothing.
    assert_eq!(
        mint.step_calls(copies(Vec::new())).expect("scan decides"),
        None
    );
    assert_eq!(
        mint.outcome(),
        Some(&SuccessorOutcome::Blocked(
            PolicyBlockedReason::SourceUnavailable
        ))
    );
}

#[test]
fn blocks_quarantined_copy() {
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");
    let row = copy_row(Vec::new(), ManagedCopyState::UnresolvedDeparted);

    assert_eq!(
        mint.step_calls(copies(vec![row])).expect("scan decides"),
        None
    );
    assert_eq!(
        mint.outcome(),
        Some(&SuccessorOutcome::Blocked(
            PolicyBlockedReason::SourceUnavailable
        ))
    );
}

#[test]
fn rejects_mismatched_copy() {
    // A registration that does not describe exactly the predecessor's own
    // registered bytes is no evidence for reusing them.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");
    // The predecessor carries no refs, so a row registered under one is not
    // its registration.
    let row = copy_row(vec![policy.policy_ref()], ManagedCopyState::Registered);

    assert_eq!(
        mint.step_calls(copies(vec![row])).expect("scan decides"),
        None
    );
    assert_eq!(
        mint.outcome(),
        Some(&SuccessorOutcome::Blocked(
            PolicyBlockedReason::SourceUnavailable
        ))
    );
}

#[test]
fn blocked_persists_intent() {
    // Inside a run the reason is durable, so a later pass resumes it.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Union));
    mint.plan.resolved = resolution(&policy);
    mint.plan.intent = Some(intent());
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");
    let effect = first_effect(mint.step_calls(copies(Vec::new())).expect("scan decides"));
    let writes = batch_writes(effect);

    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].0, BULK_INTENT_KEYSPACE);
    let stored = PolicyIntent::from_bytes(&writes[0].2).expect("intent decodes");
    assert_eq!(
        stored.outcome,
        PolicyIntentOutcome::Blocked(PolicyBlockedReason::SourceUnavailable)
    );
}

#[test]
fn mints_from_copy() {
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");
    let row = copy_row(Vec::new(), ManagedCopyState::Registered);

    let effect = first_effect(mint.step_calls(copies(vec![row])).expect("scan decides"));
    let writes = batch_writes(effect);

    let spaces: Vec<&str> = writes.iter().map(|(space, ..)| *space).collect();
    assert!(spaces.contains(&BLOB_VERSIONS_KEYSPACE));
    assert!(spaces.contains(&BLOB_HEAD_KEYSPACE));
    assert!(spaces.contains(&MANAGED_COPY_KEYSPACE));
    let (_, _, value) = writes
        .iter()
        .find(|(space, ..)| *space == BLOB_VERSIONS_KEYSPACE)
        .expect("successor write");
    let successor = BlobVersion::from_bytes(value).expect("successor decodes");
    assert_eq!(successor.placement_policies, vec![policy.policy_ref()]);
    let (_, _, value) = writes
        .iter()
        .find(|(space, ..)| *space == BLOB_HEAD_KEYSPACE)
        .expect("head write");
    let pointer = CurrentVersionPointer::from_bytes(value).expect("pointer decodes");
    assert_eq!(pointer.version_id, mint.plan.successor_version_id);
    // The head is read and written under one exact expected pointer.
    assert_eq!(pointer.generation, head().generation + 1);
}

#[test]
fn books_successor_bytes() {
    // The successor stores a second version of the same bytes, so its size
    // is booked while the head only moves between two live versions.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");
    let row = copy_row(Vec::new(), ManagedCopyState::Registered);
    mint.step_calls(copies(vec![row])).expect("scan decides");

    let counters = group_counters(&mut mint);
    assert_eq!(counters.logical_bytes, location().blob_size);
    assert_eq!(counters.objects, 0);
    assert_eq!(counters.stored_bytes, 0);
    assert_eq!(counters.referenced_bytes, 0);
}

#[test]
fn refuses_over_ceiling() {
    // Successor bytes must fit the group ceiling before counters commit.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");
    let row = copy_row(Vec::new(), ManagedCopyState::Registered);
    mint.step_calls(copies(vec![row])).expect("scan decides");
    mint.step_calls(IoResult::Done)
        .expect("the quota read follows");

    let mut config = RealmConfigDocument::new(realm_id(), Vec::new(), 3);
    config.quota.default_quota_bytes = Some(1);
    config.quota.grace_factor_percent = 100;
    let actor = Actor {
        node_id: node_id(),
        user_id: user_id(),
        realm_id: realm_id(),
    };
    mint.step_calls(read(Some(config.to_bytes(&actor).expect("config encodes"))))
        .expect("the gate starts");
    mint.step_calls(read(None)).expect("no usage rebuild runs");
    mint.step_calls(read(None))
        .expect("the gate reads its own realm config");
    mint.step_calls(read(None))
        .expect("the group holds no counters yet");

    let error = mint
        .step_calls(copies(Vec::new()))
        .expect_err("the mint is refused");

    assert_eq!(
        error,
        SuccessorError::QuotaExceeded {
            limit: 1,
            usage: location().blob_size,
        }
    );
}

#[test]
fn rebuild_is_retryable() {
    // Counters that are being rebuilt prove no full quota, so the caller is told to come back.
    let mut mint = SuccessorMint::new(plan(Vec::new(), PolicyRefMode::Replace));
    let mut gate = QuotaGate::new(10, 1, Ulid::from_bytes([2; 16]), node_id());
    gate.start_calls();
    mint.quota_gate = Some(gate);
    mint.state = MintState::EnforceQuota;
    mint.step_calls(read(Some(Vec::new())))
        .expect("a usage rebuild runs");
    let error = mint
        .step_calls(read(None))
        .expect_err("no earlier rebuild completed the counters");
    assert_eq!(
        error.to_string(),
        "usage counters are being rebuilt; retry later"
    );
}

#[test]
fn blocked_skips_usage() {
    // Nothing was minted, so the blocked receipt moves no counter.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Union));
    mint.plan.resolved = resolution(&policy);
    mint.plan.intent = Some(intent());
    drive_to_copy(&mut mint, &materialized(Vec::new())).expect("copy scan follows");
    mint.step_calls(copies(Vec::new())).expect("scan decides");

    let effects = mint.step_calls(IoResult::Done).expect("the mint settles");
    assert_eq!(effects, None);
    assert_eq!(mint.state, MintState::Done);
}

const REFERENCE_BYTES: u64 = 1;

fn reference() -> BlobVersion {
    BlobVersion::reference(
        aruna_core::structs::execution::staging::VersionSourceBinding {
            strategy: aruna_core::structs::execution::staging::StagingStrategy::Reference,
            descriptor: aruna_core::structs::execution::staging::PortableSourceDescriptor {
                kind: aruna_core::structs::execution::source_connector::SourceConnectorKind::Http,
                public_config: HashMap::new(),
                source_path: "source".to_string(),
                version_selector: None,
                capabilities: Vec::new(),
                origin_node_id: None,
                namespace: None,
                root: None,
            },
            connector_id: None,
            mirrors: Vec::new(),
        },
        aruna_core::structs::execution::source_access::SourceMetadata {
            content_length: REFERENCE_BYTES,
            content_type: None,
            etag: None,
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        },
        UNIX_EPOCH,
        user_id(),
        UNIX_EPOCH,
    )
}

#[test]
fn books_reference_bytes() {
    // A reference successor carries no local bytes, so it books the source
    // size against the referenced counter instead of the logical one.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &reference()).expect("writes follow");

    let counters = group_counters(&mut mint);
    assert_eq!(counters.referenced_bytes, REFERENCE_BYTES);
    assert_eq!(counters.logical_bytes, 0);
    assert_eq!(counters.objects, 0);
}

#[test]
fn offered_successor_uncharged() {
    // The successor of a head observation takes over its charge, so the
    // group is charged once and no group counter moves.
    let mut observation = reference();
    if let aruna_core::structs::storage::blob::BlobVersionState::Reference { source, .. } =
        &mut observation.state
    {
        source.descriptor.kind =
            aruna_core::structs::execution::source_connector::SourceConnectorKind::LocalDirectory;
        source.descriptor.source_path = OBJECT.to_string();
        source.descriptor.public_config.insert(
            aruna_core::structs::execution::offered_directory::OFFERED_DIRECTORY_BUCKET.to_string(),
            BUCKET.to_string(),
        );
    }
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(&mut mint, &observation).expect("writes follow");

    let written = || IoResult::Done;
    let effects = mint.step_calls(written()).expect("the write settles");
    // No group counter moves; only the bucket counts the successor's row.
    let Some(IoCall::AddUsage {
        deltas, buckets, ..
    }) = &effects
    else {
        panic!("expected the bucket row update, got {effects:?}");
    };
    assert!(deltas.iter().all(|(_, delta)| delta.is_zero()));
    let versions: Vec<_> = buckets.iter().map(|(_, delta)| delta.versions).collect();
    assert_eq!(versions, [1]);
    // The counter rows, then the dirty markers, are written.
    mint.step_calls(written()).expect("the counters settle");
    let done = mint.step_calls(written()).expect("the markers settle");
    assert!(done.is_none());
    assert_eq!(mint.state, MintState::Done);
}

#[test]
fn reference_skips_registration() {
    // A reference claims no managed copy, so it registers nothing.
    let policy = verified(1, Some(node_id()));
    let mut mint = SuccessorMint::new(plan(vec![policy.policy_ref()], PolicyRefMode::Replace));
    mint.plan.resolved = resolution(&policy);
    let effect = drive_to_copy(&mut mint, &reference()).expect("writes follow");
    let writes = batch_writes(effect);

    assert!(
        writes
            .iter()
            .all(|(space, ..)| *space != MANAGED_COPY_KEYSPACE)
    );
    assert_eq!(
        mint.outcome(),
        Some(&SuccessorOutcome::Minted {
            version_id: mint.plan.successor_version_id,
            refs: vec![policy.policy_ref()],
            materialized: false,
        })
    );
    assert_eq!(mint.state, MintState::WriteRecords);
}

#[test]
fn successor_keeps_content() {
    let source = materialized(Vec::new());
    let successor = successor_version(&source, SystemTime::UNIX_EPOCH, user_id());

    assert_eq!(successor.state, source.state);
    assert_eq!(successor.published_by, None);
}

// A successor of a sealed copy owns the archive too, carries the envelope on as a pending copy
// that is completed after the commit, and is seen by a running re-key pass.
#[test]
fn sealed_keeps_envelope() {
    let secret = SecretBytes::new(vec![9; 32]);
    let key = BucketKeyRef::new(Ulid::from_bytes([5; 16]), 1);
    let parameters = create_parameters(&secret, realm_id(), node_id(), key).expect("parameters");
    let envelope = EnvelopePlan {
        parameters,
        epoch: 1,
        write_id: Ulid::from_bytes([6; 16]),
        object_key: OBJECT.to_string(),
        bucket_public: public_key_of(&secret).expect("public key"),
    };
    let mut random = aruna_core::key_seal::SeedRng::new(&[7; 32]);
    let (envelope, _) = create_envelope(envelope, &mut random).expect("envelope");
    let layout = PithosLayout {
        stored_size: 130,
        metadata_digest: [4; 32],
        storage_generation: 0,
    };
    let mut sealed = location();
    sealed.format = StoredFormat::pithos(layout, key);
    let predecessor = BlobVersion::materialized(
        CONTENT,
        BackendRef::node_default(),
        sealed.format.encoding(),
        UNIX_EPOCH,
        user_id(),
        None,
    );
    let version = VersionKey::new(BUCKET, OBJECT, head().version_id);
    let registered = ManagedCopyState::Registered;
    // The registration still names the archive from before a rewrite.
    let mut former = sealed.clone();
    former.ulid = Ulid::from_bytes([8; 16]);
    former.backend_path = "objects/former".to_string();
    let record = ManagedCopyRecord::new(version, node_id(), former, Vec::new(), 7, registered);
    let record = record.expect("record builds");
    let row: (Key, Value) = (
        record.key().to_bytes().expect("key encodes").into(),
        record.to_bytes().expect("record encodes").into(),
    );
    let policy = verified(1, Some(node_id()));
    let plan = plan(vec![policy.policy_ref()], PolicyRefMode::Replace);
    let successor = plan.version_key(plan.successor_version_id);
    let mut operation = MintSuccessorOperation::new(plan);
    let mint = &mut operation.mint;
    mint.plan.resolved = resolution(&policy);
    drive_to_copy(mint, &predecessor).expect("copy scan follows");
    let located = first_effect(mint.step_calls(copies(vec![row])).expect("scan decides"));
    assert!(matches!(located, IoCall::Read(rows) if rows[0].0 == BLOB_LOCATIONS_KEYSPACE));
    let current = sealed.to_bytes().expect("location encodes");
    let reads = first_effect(
        mint.step_calls(read(Some(current)))
            .expect("the archive is known"),
    );
    assert!(matches!(reads, IoCall::Read(rows) if rows.len() == 3));

    let pass = RekeyProgress {
        prefix: String::new(),
        epoch: 1,
        cursor: vec![9],
        rekeyed: 4,
        revision: 2,
    };
    let pass = postcard::to_allocvec(&pass).expect("pass encodes");
    let id = envelope.context.write_id.to_bytes().to_vec();
    let rows = vec![Some(id.into()), None, Some(pass.into())];
    let sealed_rows = mint.step_calls(IoResult::Values(rows));
    assert!(matches!(sealed_rows, Ok(Some(IoCall::Read(_)))));
    let stored = envelope.to_bytes().expect("envelope encodes");
    let write = mint.step_calls(read(Some(stored)));
    let writes = batch_writes(first_effect(write.expect("the records follow")));
    let row_of = |space| {
        let mut rows = writes.iter().filter(|(found, ..)| *found == space);
        rows.next().expect("the row is written")
    };
    let archive = ArchiveKey::of(&sealed);
    let owner = CopyOwner::new(archive.clone(), successor.clone());
    let owner = owner.key().expect("owner encodes");
    assert_eq!(row_of(COPY_OWNER_KEYSPACE).1, owner);
    let (_, key_row, pending) = row_of(ABE_COPY_KEYSPACE);
    assert_eq!(
        *key_row,
        envelope_row(key.bucket_id, &successor).expect("key")
    );
    let source = envelope;
    let copy = PendingCopy { source, archive };
    assert_eq!(PendingCopy::from_bytes(pending), Ok(copy));
    let pass = RekeyProgress::decode(&row_of(ABE_REKEY_KEYSPACE).2).expect("pass decodes");
    assert_eq!((pass.cursor.len(), pass.rekeyed, pass.revision), (0, 0, 3));

    let charged = pending.len() as u64;
    let counters = group_counters(mint);
    assert_eq!(counters.logical_bytes, sealed.blob_size + charged);
    let Ok(Next::Then { calls, .. }) = operation.minted(None) else {
        panic!("the envelope follows the commit");
    };
    assert!(matches!(calls.last(), Some(IoCall::Child(_))));
}
