//! Tests local admission: replayed claims, conflict reporting and the reads by alias after it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::{JobRecordFrame, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{
    ADMISSION_QUOTA_KEYSPACE, DEADLINE_INDEX_KEYSPACE, FAMILY_OUTBOX_KEYSPACE,
    WITNESS_DEADLINE_KEYSPACE,
};
use aruna_core::structs::execution::job::family::{
    JobFamilyRecord, LogicalJobSpec, SubmissionClaim, SubmissionId,
};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{
    CapturedInput, InputMode, InputSelection, InputSource,
};
use aruna_core::structs::execution::job::local::WorkspaceMode;
use aruna_core::structs::execution::job::record_rows::from_bytes;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use tempfile::TempDir;
use ulid::Ulid;

use super::{family_status, submit_external_job};
use crate::jobs::lifecycle::LifecycleError;
use crate::jobs::lifecycle::admit::{
    AdmissionCandidate, AdmitSubmissionConfig, AdmitSubmissionOperation,
};
use crate::jobs::lifecycle::alias::AliasFamilyOperation;
use crate::jobs::lifecycle::submit_external::KeyedJobOperation;
use crate::jobs::lifecycle::witness::arm::{WitnessDeadline, deadline_key};
use crate::tests::records::{Family, REALM, context, node, payload, secret, store_config, user};
use aruna_core::job_request::{
    SubmissionRequest, SubmissionScope, SubmitJobError, store_workspace,
};
use aruna_core::metadata::AuthToken;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::scan::iter_prefix_page;

fn frame(record: JobFamilyRecord, family: &Family) -> JobRecordFrame {
    JobRecordFrame::new(family.sign(&family.holder, record)).expect("bounded record")
}

fn candidate(family: &Family, spec: LogicalJobSpec, claim: SubmissionClaim) -> AdmissionCandidate {
    AdmissionCandidate {
        job_id: spec.job_id,
        spec: frame(JobFamilyRecord::Spec(Box::new(spec)), family),
        claim: frame(JobFamilyRecord::Claim(claim), family),
    }
}

pub(super) async fn admit(
    context: &DriverContext,
    family: &Family,
    job_id: JobId,
) -> Result<(JobId, bool), LifecycleError> {
    let spec = family.spec_for(job_id, family.holder.public());
    let claim = family.claim(&spec);
    drive(
        AdmitSubmissionOperation::new(AdmitSubmissionConfig {
            realm_id: REALM,
            local_node_id: family.holder.public(),
            submission_id: family.submission_id,
            request_digest: family.request_digest,
            candidate: Box::new(candidate(family, spec, claim)),
            now_ms: 3_000,
            quota_refusal: None,
            quota_revision: None,
            admit_by: None,
        }),
        context,
    )
    .await
    .map(|admitted| (admitted.job_id, admitted.created))
}

#[tokio::test]
async fn rejects_stale_quota() {
    // A concurrent fresh admission invalidates the allow decision.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let spec = family.spec();
    let claim = family.claim(&spec);
    let event = ctx
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: ADMISSION_QUOTA_KEYSPACE,
            key: spec.group_id.to_bytes().as_slice().into(),
            value: postcard::to_allocvec(&1u64)
                .expect("revision encodes")
                .into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));

    let error = drive(
        AdmitSubmissionOperation::new(AdmitSubmissionConfig {
            realm_id: REALM,
            local_node_id: family.holder.public(),
            submission_id: family.submission_id,
            request_digest: family.request_digest,
            candidate: Box::new(candidate(&family, spec, claim)),
            now_ms: 3_000,
            quota_refusal: None,
            quota_revision: Some(0),
            admit_by: None,
        }),
        &ctx,
    )
    .await
    .expect_err("stale quota check is refused");

    assert_eq!(
        error,
        LifecycleError::Storage(StorageError::TransactionConflict)
    );
    assert_eq!(
        drive(AliasFamilyOperation::new(family.job_id), &ctx).await,
        Ok(None)
    );
}

#[tokio::test]
async fn admits_local_claim() {
    // A holder commits the spec, the claim, the alias, and both replication
    // entries in one transaction before it may answer success.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;

    let (job_id, created) = admit(&ctx, &family, family.job_id).await.expect("admitted");

    assert!(created);
    assert_eq!(job_id, family.job_id);
    assert_eq!(
        drive(AliasFamilyOperation::new(job_id), &ctx).await,
        Ok(Some(family.family()))
    );
    let record = aruna_test_harness::jobs::read_job_record(&ctx, job_id, None)
        .await
        .expect("logical row read")
        .expect("logical row exists");
    assert_eq!(record.state, JobState::Queued);
    assert_eq!(record.retention_ms, family.spec().retention_ms);
    let (queued, _) = iter_prefix_page(
        &ctx.storage_handle,
        FAMILY_OUTBOX_KEYSPACE,
        None,
        None,
        8,
        None,
    )
    .await
    .expect("outbox scan");
    assert_eq!(queued.len(), 2);
}

#[tokio::test]
async fn commits_first_deadline() {
    // The admission transaction holds the first witness deadline, due at once, so the accepted
    // family is scheduled even when no arm runs after the commit.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;

    admit(&ctx, &family, family.job_id).await.expect("admitted");

    let scan = |space| iter_prefix_page(&ctx.storage_handle, space, None, None, 8, None);
    let (index, _) = scan(DEADLINE_INDEX_KEYSPACE).await.expect("index scan");
    let (rows, _) = scan(WITNESS_DEADLINE_KEYSPACE).await.expect("row scan");
    assert_eq!(index.len(), 1);
    let first = from_bytes::<WitnessDeadline>(&index[0].1).expect("deadline decodes");
    assert_eq!(first.rank, 0);
    assert!(first.due_at_ms >= 3_000);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, deadline_key(&family.family(), first.due_at_ms));
}

#[tokio::test]
async fn row_keeps_session() {
    // The logical row keeps the session of its spec, the one its inputs were read with.
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};

    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let session = SessionRef {
        sid: "portal-session".to_string(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    };
    let mut spec = family.spec();
    spec.session = Some(session.clone());
    let spec = spec.store_digest().expect("spec digest stored");
    let claim = family.claim(&spec);
    let admitted = drive(
        AdmitSubmissionOperation::new(AdmitSubmissionConfig {
            realm_id: REALM,
            local_node_id: family.holder.public(),
            submission_id: family.submission_id,
            request_digest: family.request_digest,
            candidate: Box::new(candidate(&family, spec, claim)),
            now_ms: 3_000,
            quota_refusal: None,
            quota_revision: None,
            admit_by: None,
        }),
        &ctx,
    )
    .await
    .expect("admitted");

    let record = aruna_test_harness::jobs::read_job_record(&ctx, admitted.job_id, None)
        .await
        .expect("logical row read")
        .expect("logical row exists");
    assert_eq!(record.session, Some(session));
}

#[tokio::test]
async fn replays_matching_claim() {
    // A second admission of the same request returns the canonical alias and
    // commits nothing new, whichever alias the replay would have minted.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let (first, _) = admit(&ctx, &family, family.job_id).await.expect("admitted");

    let (second, created) = admit(&ctx, &family, JobId::from_bytes([4u8; 16]))
        .await
        .expect("replay admitted");

    assert!(!created);
    assert_eq!(second, first);
    assert_eq!(
        drive(
            AliasFamilyOperation::new(JobId::from_bytes([4u8; 16])),
            &ctx
        )
        .await,
        Ok(None)
    );
}

#[tokio::test]
async fn reports_key_conflict() {
    // The same idempotency key with a different request is a visible conflict,
    // and the already admitted job stays untouched.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let (first, _) = admit(&ctx, &family, family.job_id).await.expect("admitted");

    let other = Family::new([2u8; 32]);
    let error = admit(&ctx, &other, JobId::from_bytes([5u8; 16]))
        .await
        .expect_err("different request conflicts");

    assert_eq!(
        error,
        LifecycleError::IdempotencyConflict {
            existing_job_id: first
        }
    );
    assert_eq!(
        drive(AliasFamilyOperation::new(first), &ctx).await,
        Ok(Some(family.family()))
    );
}

#[tokio::test]
async fn refuses_undeliverable_submit() {
    // Without a reachable holder the ingress accepts nothing: no alias, no
    // queued record, and an availability error rather than a queued success.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;

    let error = submit_external_job(&ctx, payload(), "idempotency", None)
        .await
        .expect_err("no holder is reachable");

    assert!(matches!(
        error,
        aruna_core::job_request::SubmitJobError::PlacementUnavailable(_)
    ));
    let (queued, _) = iter_prefix_page(
        &ctx.storage_handle,
        FAMILY_OUTBOX_KEYSPACE,
        None,
        None,
        8,
        None,
    )
    .await
    .expect("outbox scan");
    assert!(queued.is_empty());
}

#[tokio::test]
async fn answers_by_alias() {
    // Status is reduced from the family, so any node holding the records
    // answers for the alias, and another submitter's job stays absent.
    let family = Family::new([1u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    admit(&ctx, &family, family.job_id).await.expect("admitted");
    let auth = AuthContext {
        user_id: user(),
        realm_id: REALM,
        path_restrictions: None,
        session: None,
    };

    let status = family_status(&ctx, &auth, family.job_id)
        .await
        .expect("alias names a family")
        .expect("status is readable");
    assert_eq!(status.job.state, JobState::Queued);
    assert_eq!(status.job.job_id, family.job_id);

    let stranger = AuthContext {
        user_id: aruna_core::user::id::UserId::new(Ulid::from_bytes([12u8; 16]), REALM),
        realm_id: REALM,
        path_restrictions: None,
        session: None,
    };
    assert!(matches!(
        family_status(&ctx, &stranger, family.job_id).await,
        Some(Err(crate::jobs::route::JobRouteError::NotFound))
    ));
}

// The key of a submission names its job when nobody kept the id, also under the variant of the key
// that its family choice took.
#[tokio::test]
async fn finds_by_key() {
    for submitted in ["task", "task/3"] {
        let mut family = Family::new([1u8; 32]);
        family.submission_id = SubmissionId::keyed(user(), submitted.as_bytes());
        family.placement = (family.config.family_placement(family.submission_id)).expect("placed");
        let (_dir, ctx) = context(&family.config, family.holder.public()).await;
        store_config(&ctx.storage_handle, &family.config).await;
        admit(&ctx, &family, family.job_id).await.expect("admitted");
        for (key, expected) in [("task", Some(family.job_id)), ("other", None)] {
            let find = KeyedJobOperation::new(REALM, user(), key.to_owned());
            assert_eq!(drive(find, &ctx).await, Ok(expected), "{submitted} {key}");
        }
    }
}

#[test]
fn identity_is_deterministic() {
    // The same normalized request yields one identity everywhere, and the
    // stored workspace choice is part of the digest it commits to.
    let mut spec = payload();
    store_workspace(&mut spec, WorkspaceMode::None, None).expect("workspace stored");
    let request = SubmissionRequest {
        created_by: user(),
        spec: spec.clone(),
        scope: SubmissionScope::Keyed("idempotency".to_string()),
        retention_ms: 60_000,
        ingress_node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
        captured_inputs: Vec::new(),
        output_policies: Vec::new(),
        input_pages: None,
        admit_by: None,
    };
    let identity = request.identity().expect("identity derives");

    assert_eq!(identity, request.identity().expect("identity derives"));
    let mut other = spec.clone();
    other
        .tags
        .insert("aruna-engine.org/label/zone".to_string(), "eu".to_string());
    let changed = SubmissionRequest {
        spec: other,
        ..request.clone()
    }
    .identity()
    .expect("identity derives");
    assert_eq!(changed.submission_id, identity.submission_id);
    assert_ne!(changed.request_digest, identity.request_digest);

    let mut moved = request.clone();
    moved.ingress_node_id = iroh::SecretKey::from_bytes(&[10u8; 32]).public();
    assert_ne!(moved.identity().expect("identity derives"), identity);

    let mut pinned = request;
    pinned.captured_inputs.push(CapturedInput {
        destination_key: "reads.fastq".to_string(),
        source_node_id: iroh::SecretKey::from_bytes(&[9u8; 32]).public(),
        version_id: Ulid::from_bytes([1u8; 16]),
        content: aruna_core::structs::execution::job::input::InputContent::Blake3([2u8; 32]),
        bytes: 3,
        policies: Vec::new(),
        source_group_id: Default::default(),
        public: false,
        link: None,
        source_pin: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
        served_by: None,
    });
    let pinned_identity = pinned.identity().expect("identity derives");
    assert_ne!(pinned_identity, identity);
    // A keyed retry re-reads metadata and gets new grants; only the pins identify it.
    let mut retried = pinned.clone();
    retried.captured_inputs[0].public = true;
    retried.captured_inputs[0].releases_complete = true;
    retried.captured_inputs[0].source_group_id = Ulid::from_bytes([3u8; 16]);
    assert_eq!(
        retried.identity().expect("identity derives"),
        pinned_identity
    );
    retried.captured_inputs[0].version_id = Ulid::from_bytes([4u8; 16]);
    assert_ne!(
        retried.identity().expect("identity derives"),
        pinned_identity
    );
}

/// One local node of `kind` in a five node realm, with a live net handle so the
/// ingress can read its own identity and kind.
async fn kind_context(seed: u8, kind: RealmNodeKind) -> (TempDir, DriverContext) {
    let mut config = RealmConfigDocument::new(REALM, Vec::new(), 5);
    for server in 1..=4u8 {
        config.ensure_node(node(server), RealmNodeKind::Server);
    }
    config.ensure_node(node(seed), kind);
    config.seed_default_placement();
    config.snapshot_candidate_map();
    let (dir, ctx) = context(&config, node(1)).await;
    let net_handle = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("loopback address"),
            secret_key: Some(secret(seed)),
            realm_id: REALM,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        ctx.storage_handle.clone(),
    )
    .await
    .expect("net handle starts");
    (
        dir,
        DriverContext {
            net_handle: Some(net_handle),
            ..ctx
        },
    )
}

fn absent_input() -> InputSelection {
    InputSelection {
        source: InputSource::S3 {
            bucket: "reads".to_string(),
            key: "input.fastq".to_string(),
            version_id: None,
        },
        source_node_id: None,
        dest_key: "input.fastq".to_string(),
        mode: InputMode::Snapshot,
        container_path: Some("/inputs/input.fastq".to_string()),
        name: None,
        description: None,
    }
}

#[tokio::test]
async fn device_skips_materialization() {
    // A device references inputs instead of resolving them: an absent object still
    // reaches forwarding. A realm node refuses because it must hold the input.
    let mut spec = payload();
    spec.inputs.push(absent_input());

    let (_device_dir, device) = kind_context(9, RealmNodeKind::User { owner: user() }).await;
    let error = submit_external_job(
        &device,
        spec.clone(),
        "device",
        Some(AuthToken::bearer("token").expect("bearer fits")),
    )
    .await
    .expect_err("a device admits nothing locally");

    assert!(matches!(error, SubmitJobError::PlacementUnavailable(_)));
    let (queued, _) = iter_prefix_page(
        &device.storage_handle,
        FAMILY_OUTBOX_KEYSPACE,
        None,
        None,
        8,
        None,
    )
    .await
    .expect("outbox scan");
    assert!(queued.is_empty());

    let (_server_dir, server) = kind_context(8, RealmNodeKind::Server).await;
    let refused = submit_external_job(
        &server,
        spec,
        "server",
        Some(AuthToken::bearer("token").expect("bearer fits")),
    )
    .await
    .expect_err("the input is not materialized here");

    // The realm node resolves against its own objects and stops at the absent one;
    // a definitive miss is the submitter's error, not a retryable placement one.
    let SubmitJobError::InvalidWorkspace(reason) = refused else {
        panic!("a realm node must refuse an input it does not hold");
    };
    assert!(
        reason.contains("reads"),
        "the refusal must name the input this node does not hold: {reason}"
    );
}

#[tokio::test]
async fn device_needs_bearer() {
    // A device may not assert an auth context for the realm, so a submission it
    // cannot back with the caller's own bearer token is refused, not forwarded.
    let (_dir, device) = kind_context(7, RealmNodeKind::User { owner: user() }).await;

    let error = submit_external_job(&device, payload(), "device", None)
        .await
        .expect_err("an asserted context is not forwardable");

    assert!(matches!(error, SubmitJobError::AuthorityDenied));
}

#[test]
fn refuses_reserved_tags() {
    // A caller may not preset the reserved scheduling tags and steer another
    // workspace than the one the ingress stored.
    let mut spec = payload();
    store_workspace(&mut spec, WorkspaceMode::None, None).expect("workspace stored");
    assert!(store_workspace(&mut spec, WorkspaceMode::None, None).is_err());
}

// A keyed submission whose family is still being deleted here gets a retryable error and writes
// nothing; it is admitted as a new incarnation once the deletion finished.
#[tokio::test]
async fn waits_for_pruning() {
    use aruna_core::keyspaces::FAMILY_TOMBSTONE_KEYSPACE;
    use aruna_core::structs::execution::job::prune::FamilyTombstone;
    use aruna_core::structs::execution::job::record_keys::family_prefix;
    let family = Family::new([5u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let store = |finished| {
        let tombstone = FamilyTombstone {
            pruned_at_ms: 600,
            last_record_ms: 500,
            finished,
            created_by: None,
            aliases: Vec::new(),
        };
        StorageEffect::Write {
            key_space: FAMILY_TOMBSTONE_KEYSPACE,
            key: family_prefix(&family.family()),
            value: postcard::to_allocvec(&tombstone).unwrap().into(),
            txn_id: None,
        }
    };
    ctx.storage_handle.send_storage_effect(store(false)).await;

    let refused = admit(&ctx, &family, family.job_id).await;
    assert_eq!(refused, Err(LifecycleError::Pruning));
    let alias = drive(AliasFamilyOperation::new(family.job_id), &ctx).await;
    assert_eq!(alias, Ok(None));
    ctx.storage_handle.send_storage_effect(store(true)).await;
    let admitted = admit(&ctx, &family, family.job_id).await;
    assert!(
        admitted.expect("new incarnation").1,
        "the keyed family starts again"
    );
}

// A keyed replay while the family is being deleted gets the retryable error, although its old
// claim is still stored, instead of the old alias that already reads as pruned.
#[tokio::test]
async fn replay_waits_pruning() {
    use aruna_core::keyspaces::FAMILY_TOMBSTONE_KEYSPACE;
    use aruna_core::structs::execution::job::prune::FamilyTombstone;
    use aruna_core::structs::execution::job::record_keys::family_prefix;
    let family = Family::new([6u8; 32]);
    let (_dir, ctx) = context(&family.config, family.holder.public()).await;
    let first = admit(&ctx, &family, family.job_id).await;
    assert!(first.expect("first admission").1);
    let deleting = FamilyTombstone {
        pruned_at_ms: 600,
        last_record_ms: 500,
        finished: false,
        created_by: None,
        aliases: Vec::new(),
    };
    let store = StorageEffect::Write {
        key_space: FAMILY_TOMBSTONE_KEYSPACE,
        key: family_prefix(&family.family()),
        value: postcard::to_allocvec(&deleting).unwrap().into(),
        txn_id: None,
    };
    ctx.storage_handle.send_storage_effect(store).await;

    let replay = admit(&ctx, &family, family.job_id).await;
    assert_eq!(replay, Err(LifecycleError::Pruning));
}
