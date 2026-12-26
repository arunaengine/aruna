//! Tests multipart upload creation: backend pinning, fences, sealed uploads and provider aborts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    CreateMultipartError, CreateMultipartInput, CreateMultipartOperation, CreateMultipartState,
    Turn,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect, StorageEffect};
use aruna_core::errors::BlobError;
use aruna_core::events::{BlobEvent, Event};
use aruna_core::keyspaces::{
    ABE_PENDING_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE, BUCKET_KEY_KEYSPACE, PURGE_FENCE_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::structs::checksum::ChecksumAlgorithm;
use aruna_core::structs::storage::abe::ObjectEnvelope;
use aruna_core::structs::storage::backend_import::{PlainPath, tagged_path};
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::encryption::{
    BucketEncryption, BucketKeyRecord, EncryptionMode, SealPlan,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
use aruna_core::structs::storage::multipart::{BackendUpload, MultipartUpload};
use aruna_core::structs::storage::multipart::{MultipartChecksumHint, MultipartChecksumType};
use aruna_core::structs::storage::overflow::{BucketLimits, BucketOverflow};
use aruna_core::structs::storage::routing::{
    BackendCatalog, GroupRoutingInputs, RoutingError, RoutingSnapshot, RoutingTarget,
    StorageRoutingRule,
};
use aruna_core::types::Effects;
use aruna_ops_identity::groups::backends::BackendFenceError;
use aruna_ops_identity::placement::policy::gate::PolicyGateError;
use std::collections::BTreeSet;
use ulid::Ulid;

fn input(snapshot: RoutingSnapshot) -> CreateMultipartInput {
    CreateMultipartInput {
        bucket: "bucket".to_string(),
        key: "archive/one".to_string(),
        group_id: snapshot.group_id,
        created_by: aruna_core::user::id::UserId::default(),
        checksum_hint: None,
        routing: snapshot,
    }
}

fn values(values: Vec<Option<Vec<u8>>>) -> IoResult {
    crate::tests::calls::values_of(values)
}

fn event(event: Event) -> IoResult {
    IoResult::Event(Box::new(event))
}

/// A bucket with no default refs, so the gate is skipped entirely.
fn ungoverned_bucket() -> IoResult {
    bucket_read(None, None)
}

/// Answers the bucket and settings read.
fn bucket_read(bucket: Option<Vec<u8>>, settings: Option<Vec<u8>>) -> IoResult {
    values(vec![bucket, settings])
}

/// Answers the purge fence read with no fence held.
fn fence_clear() -> IoResult {
    values(vec![None])
}

/// The settings and bucket reread inside the record transaction, for a bucket without encryption.
fn plain_settings() -> IoResult {
    values(vec![None, None])
}

fn opened(backend_upload: Option<BackendUpload>) -> IoResult {
    event(Event::blob(BlobEvent::UploadOpened { backend_upload }))
}

fn call(turn: Turn) -> IoCall {
    match turn {
        Ok(Next::Call(call)) => call,
        other => panic!("expected a call, got {other:?}"),
    }
}

/// The effect a step asks the adapter for.
fn asked(turn: &Turn) -> &Effect {
    match turn {
        Ok(Next::Call(IoCall::Effect(effect))) => effect,
        other => panic!("expected an effect, got {other:?}"),
    }
}

/// The key space of the first row a step reads in the transaction.
fn space(turn: &Turn) -> &str {
    match turn {
        Ok(Next::Call(IoCall::Read(rows))) => rows[0].0,
        other => panic!("expected a read, got {other:?}"),
    }
}

/// The reads of a step that reads outside the transaction, as a child run.
fn outside(turn: &mut Turn) -> Effects {
    match turn {
        Ok(Next::Call(IoCall::Child(child))) => child.start(),
        other => panic!("expected a read outside the transaction, got {other:?}"),
    }
}

fn written(
    turn: Turn,
) -> Vec<(
    &'static str,
    aruna_core::types::Key,
    aruna_core::types::Value,
)> {
    match call(turn) {
        IoCall::Write(rows) => rows,
        other => panic!("expected a write, got {other:?}"),
    }
}

fn snapshot() -> RoutingSnapshot {
    RoutingSnapshot::new(
        Ulid::from_parts(1, 1),
        BackendCatalog::new("default")
            .with_backend("default", None)
            .with_backend("tape", Some("archive".to_string())),
    )
}

fn rule(class: &str) -> StorageRoutingRule {
    StorageRoutingRule {
        key_prefix: String::new(),
        exact: false,
        target: RoutingTarget::Class(class.to_string()),
    }
}

/// Runs an ungoverned upload on a node backend up to its record write.
fn record_write(snapshot: RoutingSnapshot) -> MultipartUpload {
    let mut operation = CreateMultipartOperation::new(input(snapshot));
    operation.first().unwrap();
    operation.next(ungoverned_bucket()).unwrap();
    operation.next(fence_clear()).unwrap();
    operation.next(opened(None)).unwrap();
    let turn = operation.next(fence_clear());
    assert_eq!(space(&turn), BUCKET_ENCRYPTION_KEYSPACE);
    let rows = written(operation.next(plain_settings()));
    let [(_, _, value)] = rows.as_slice() else {
        panic!("expected one record write, got {rows:?}")
    };
    MultipartUpload::from_bytes(value.as_ref()).unwrap()
}

#[test]
fn pins_record_backend() {
    let record = record_write(snapshot().with_bucket_rules(vec![rule("archive")]));
    assert_eq!(record.backend, BackendRef::Node("tape".to_string()));
    assert_eq!(record.storage_class.as_deref(), Some("archive"));
}

#[test]
fn mapped_refuses_layout() {
    use aruna_core::structs::storage::backend_import::{BackendImport, PLAIN_PATTERN};
    let backend_id = Ulid::from_parts(6, 6);
    let rule = BackendImport {
        import_id: Ulid::from_parts(5, 5),
        group_id: snapshot().group_id,
        backend_id,
        backend_prefix: "team-a-bucket/".to_string(),
        bucket: "bucket".to_string(),
        key_prefix: String::new(),
        schedule: None,
        created_by: Default::default(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: PLAIN_PATTERN.to_string(),
    };
    // The upload resolves to the mapped storage itself, as a real mapped bucket does.
    let created = |rule: &BackendImport, key: &str| {
        let snapshot = snapshot().with_group_inputs(GroupRoutingInputs {
            default_target: Some(RoutingTarget::Backend(BackendRef::Group(backend_id))),
            backend_ids: BTreeSet::from([backend_id]),
            imports: vec![rule.clone()],
            ..Default::default()
        });
        let mut input = input(snapshot);
        input.key = key.to_string();
        let mut operation = CreateMultipartOperation::new(input);
        operation.first().unwrap();
        operation.next(ungoverned_bucket()).unwrap();
        let turn = operation.next(fence_clear());
        (operation, turn)
    };
    // A plain key checks its exact key before the provider upload opens there.
    let (mut operation, _) = created(&rule, "data/a.csv");
    let turn = owner_answer(&mut operation, None);
    assert!(
        matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path, .. }) if path == "team-a-bucket/data/a.csv")
    );
    // A folder key or a key without a plain path never opens an upload.
    for key in ["reports/", "reports//a.csv"] {
        let (_, turn) = created(&rule, key);
        assert_eq!(turn.err(), Some(CreateMultipartError::Unmapped), "{key}");
    }
    // The same holds where only a folder of the bucket is linked.
    let folder = BackendImport {
        backend_prefix: "team-a-bucket/in/".to_string(),
        key_prefix: "reports/".to_string(),
        ..rule.clone()
    };
    let (_, turn) = created(&folder, "reports/sub/");
    assert_eq!(turn.err(), Some(CreateMultipartError::Unmapped));
}

#[test]
fn passes_bucket_compression() {
    // The blob side opens no provider upload for a compressed bucket, so the parts are
    // composed into frames.
    let mut operation = CreateMultipartOperation::new(input(snapshot()));
    operation.first().unwrap();
    let bucket = aruna_core::structs::storage::blob::BucketInfo {
        group_id: Ulid::from_parts(1, 1),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: aruna_core::user::id::UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Zstd { level: 3 },
        distribution: None,
    };
    operation
        .next(bucket_read(Some(bucket.to_bytes().unwrap()), None))
        .unwrap();

    let turn = operation.next(fence_clear());

    let Some(BlobEffect::OpenUpload { resolved, .. }) = asked(&turn).as_blob() else {
        panic!("expected the upload to open, got {turn:?}")
    };
    assert_eq!(resolved.compression, Compression::Zstd { level: 3 });
}

/// Opens an upload of a distributed bucket up to its transactional authority read.
fn distributed_until_check(bucket: &[u8], record: &[u8]) -> CreateMultipartOperation {
    let mut operation = CreateMultipartOperation::new(input(snapshot()));
    operation.first().unwrap();
    operation
        .next(bucket_read(Some(bucket.to_vec()), None))
        .unwrap();
    operation
        .next(values(vec![Some(record.to_vec()), None]))
        .unwrap();
    operation.next(fence_clear()).unwrap();
    operation.next(opened(None)).unwrap();
    let turn = operation.next(fence_clear());
    assert!(
        matches!(&turn, Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 3),
        "the transaction rereads bucket, record and fence: {turn:?}"
    );
    operation
}

#[test]
fn upload_rechecks_fence() {
    use aruna_core::structs::storage::distribution::fence::{LocalFence, RangeFence};
    let (record, bytes) = crate::distribution::test_record::record(true);
    let binding = crate::distribution::test_record::binding(&record, 1, 5);
    let bucket = aruna_core::structs::storage::blob::BucketInfo {
        group_id: Ulid::from_parts(1, 1),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: aruna_core::user::id::UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: Some(binding),
    };
    let bucket = bucket.to_bytes().unwrap();
    let rows =
        |fence: Option<Vec<u8>>| values(vec![Some(bucket.clone()), Some(bytes.clone()), fence]);
    let mut open = distributed_until_check(&bucket, &bytes);
    let turn = open.next(rows(None));
    assert!(turn.is_ok(), "{turn:?}");
    // A transfer fence set after the first check refuses the upload in its transaction.
    let fence = LocalFence {
        ranges: vec![RangeFence {
            range_id: record.config.ranges[0].range_id,
            transfer_id: Ulid::from_parts(2, 2),
            epoch: record.config.ranges[0].epoch,
            since_ms: 0,
            uploads_open: true,
        }],
        ..LocalFence::default()
    };
    let mut fenced = distributed_until_check(&bucket, &bytes);
    let turn = fenced.next(rows(Some(fence.to_bytes().unwrap())));
    assert!(matches!(
        turn,
        Err(CreateMultipartError::Distribution(
            crate::distribution::guard::GuardError::Route(
                aruna_core::structs::storage::distribution::route::RouteError::Moving(_)
            )
        ))
    ));
}

fn sealed_settings() -> (BucketEncryption, BucketKeyRecord) {
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(Ulid::from_bytes([7; 16])),
        key_generation: 2,
        storage_generation: 4,
        ..Default::default()
    };
    let key = settings.active_key().unwrap();
    (
        settings,
        BucketKeyRecord::new(key, Ulid::from_bytes([8; 16]), [5; 32], 0),
    )
}

/// Runs a sealed upload up to its key record and returns the step after it.
fn sealed_create(hint: Option<MultipartChecksumHint>) -> (CreateMultipartOperation, Turn) {
    let (settings, record) = sealed_settings();
    let mut input = input(snapshot());
    input.checksum_hint = hint;
    let mut operation = CreateMultipartOperation::new(input);
    operation.first().unwrap();
    let mut turn = operation.next(bucket_read(None, Some(settings.to_bytes().unwrap())));
    let effects = outside(&mut turn);
    let [Effect::Storage(StorageEffect::BatchRead { reads, .. })] = effects.as_slice() else {
        panic!("expected the key record read, got {effects:?}")
    };
    assert_eq!(reads[0].0, BUCKET_KEY_KEYSPACE);
    assert_eq!(reads[0].1.as_ref(), settings.active_key().unwrap().key());
    let turn = operation.next(values(vec![Some(record.to_bytes().unwrap())]));
    (operation, turn)
}

/// Clears the open fence of a sealed upload and answers its ABE read and envelope effect.
fn open_sealed(operation: &mut CreateMultipartOperation) -> Turn {
    use aruna_core::structs::storage::abe::{
        AbeEffect, AbeEvent, create_envelope, create_parameters,
    };
    let mut turn = operation.next(fence_clear());
    let effects = outside(&mut turn);
    let [
        Effect::Storage(StorageEffect::BatchRead {
            reads,
            txn_id: None,
        }),
    ] = effects.as_slice()
    else {
        panic!("expected the ABE read, got {effects:?}")
    };
    assert_eq!(reads.len(), 2);
    let key = sealed_settings().0.active_key().unwrap();
    let secret = aruna_core::compute::SecretBytes::new(vec![9; 32]);
    let realm = aruna_core::structs::identity::realm::RealmId::from_bytes([3; 32]);
    let node = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let parameters = create_parameters(&secret, realm, node, key).unwrap();
    let answer = values(vec![
        Some(parameters.to_bytes().unwrap()),
        Some(1u64.to_be_bytes().to_vec()),
    ]);
    let turn = operation.next(answer);
    let Some(BlobEffect::Abe(effect)) = asked(&turn).as_blob() else {
        panic!("expected the envelope effect, got {turn:?}")
    };
    let AbeEffect::Envelope(plan) = effect.as_ref() else {
        panic!("expected an envelope plan, got {effect:?}")
    };
    assert_eq!(plan.bucket_public, [5; 32]);
    let (envelope, _) = create_envelope(
        plan.clone(),
        &mut aruna_core::key_seal::SeedRng::new(&[7; 32]),
    )
    .unwrap();
    let created = AbeEvent::Envelope(envelope);
    operation.next(event(Event::blob(BlobEvent::Abe(Box::new(created)))))
}

#[test]
fn sealed_upload_snapshot() {
    // An encrypted upload opens no provider upload and records its plan after a reread.
    // Its pending envelope commits beside the record.
    let (settings, record) = sealed_settings();
    let (mut operation, _) = sealed_create(None);
    let turn = open_sealed(&mut operation);
    assert_eq!(space(&turn), PURGE_FENCE_KEYSPACE);
    let turn = operation.next(fence_clear());
    assert_eq!(space(&turn), BUCKET_ENCRYPTION_KEYSPACE);
    let rows = written(operation.next(values(vec![Some(settings.to_bytes().unwrap()), None])));
    let [(_, _, value)] = rows.as_slice() else {
        panic!("expected the upload record, got {rows:?}")
    };
    let upload = MultipartUpload::from_bytes(value.as_ref()).unwrap();
    let plan = SealPlan::capture(&settings, &record).unwrap().unwrap();
    assert_eq!(
        upload.encryption.map(|encryption| encryption.plan),
        Some(plan)
    );
    assert_eq!(upload.backend_upload, None);
    operation.next(IoResult::Done).unwrap();
    let rows = written(counted(&mut operation));
    let [(key_space, key, value)] = rows.as_slice() else {
        panic!("expected the pending envelope, got {rows:?}")
    };
    assert_eq!(*key_space, ABE_PENDING_KEYSPACE);
    assert_eq!(key.as_ref(), upload.upload_id.to_bytes());
    let envelope = ObjectEnvelope::from_bytes(value.as_ref()).unwrap();
    assert_eq!(envelope.context.object_key, upload.key);
    assert_eq!(envelope.context.epoch, 1);
    assert!(matches!(operation.next(IoResult::Done), Ok(Next::Done(_))));
}

#[test]
fn bucket_only_upload() {
    // A generation without admitted parameters commits its record without an envelope.
    let (settings, _) = sealed_settings();
    let (mut operation, _) = sealed_create(None);
    let mut turn = operation.next(fence_clear());
    assert_eq!(outside(&mut turn).len(), 1);
    let turn = operation.next(values(vec![None, None]));
    assert_eq!(space(&turn), PURGE_FENCE_KEYSPACE);
    operation.next(fence_clear()).unwrap();
    operation
        .next(values(vec![Some(settings.to_bytes().unwrap()), None]))
        .unwrap();
    let turn = operation.next(IoResult::Done);
    assert_eq!(operation.state, CreateMultipartState::CountUpload);
    let Ok(Next::Call(IoCall::AddUsage { buckets, .. })) = turn else {
        panic!("expected the upload count, got {turn:?}")
    };
    let uploads: Vec<_> = buckets
        .iter()
        .map(|(_, delta)| delta.open_uploads)
        .collect();
    assert_eq!(uploads, [1]);
    assert!(matches!(counted(&mut operation), Ok(Next::Done(_))));
}

/// Settles the open upload count the record write books.
fn counted(operation: &mut CreateMultipartOperation) -> Turn {
    assert_eq!(operation.state, CreateMultipartState::CountUpload);
    operation.next(IoResult::Done)
}

#[test]
fn sealed_rotation_conflicts() {
    // A key generation that moved before the record commits fails the upload.
    let (mut settings, _) = sealed_settings();
    let (mut operation, _) = sealed_create(None);
    open_sealed(&mut operation).unwrap();
    operation.next(fence_clear()).unwrap();
    settings.key_generation = 3;
    let turn = operation.next(values(vec![Some(settings.to_bytes().unwrap()), None]));
    assert!(matches!(turn, Err(CreateMultipartError::BucketKey(_))));
}

#[test]
fn sealed_refuses_digest() {
    // Full-object SHA and MD5 cannot be checked without the plaintext; CRCs combine.
    let hint = |algorithm| MultipartChecksumHint {
        algorithm: Some(algorithm),
        checksum_type: MultipartChecksumType::FullObject,
    };
    let (_, turn) = sealed_create(Some(hint(ChecksumAlgorithm::Sha256)));
    assert_eq!(
        turn.err(),
        Some(CreateMultipartError::UnsupportedChecksum("SHA256"))
    );
    let (mut operation, _) = sealed_create(Some(hint(ChecksumAlgorithm::Crc64Nvme)));
    let turn = open_sealed(&mut operation);
    assert_eq!(space(&turn), PURGE_FENCE_KEYSPACE);
}

#[test]
fn missing_class_pins() {
    // The pin records where the parts actually land, not what was asked.
    let record = record_write(snapshot().with_bucket_rules(vec![rule("glacier")]));
    assert_eq!(record.backend, BackendRef::Node("default".to_string()));
    assert_eq!(record.storage_class, None);
}

/// Runs an upload on the group backend `backend_id` up to its backend fence.
fn group_create(backend_id: Ulid, upload: Option<BackendUpload>) -> CreateMultipartOperation {
    let snapshot = snapshot().with_group_inputs(GroupRoutingInputs {
        default_target: Some(RoutingTarget::Backend(BackendRef::Group(backend_id))),
        backend_ids: BTreeSet::from([backend_id]),
        ..Default::default()
    });
    let mut operation = CreateMultipartOperation::new(input(snapshot));
    operation.first().unwrap();
    operation.next(ungoverned_bucket()).unwrap();
    let turn = operation.next(fence_clear());
    assert!(matches!(
        (asked(&turn)).as_blob(),
        Some(BlobEffect::OpenUpload { .. })
    ));
    operation.next(opened(upload)).unwrap();
    operation.next(fence_clear()).unwrap();
    operation
}

#[test]
fn refuses_disabled_backend() {
    // The pinned backend must not outlive the tenant disabling it.
    let backend_id = Ulid::from_bytes([5u8; 16]);
    let mut operation = group_create(backend_id, None);

    let turn = operation.next(values(vec![Some(disabled(backend_id).to_bytes().unwrap())]));

    assert_eq!(
        turn.err(),
        Some(CreateMultipartError::BackendFenceError(
            BackendFenceError::Unavailable
        ))
    );
    assert!(operation.abort().is_empty());
}

fn provider_upload(backend: BackendRef, storage_bucket: &str) -> BackendUpload {
    BackendUpload {
        location: aruna_core::structs::storage::blob::BackendLocation {
            backend,
            storage_class: None,
            root: "/".to_string(),
            storage_bucket: storage_bucket.to_string(),
            backend_path: "bucket/key".to_string(),
            ulid: Ulid::from_bytes([6u8; 16]),
            format: aruna_core::structs::storage::format::StoredFormat::default(),
            created_by: aruna_core::user::id::UserId::default(),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 0,
            hashes: std::collections::HashMap::new(),
        },
        upload_id: "provider".to_string(),
        record_id: Ulid::from_bytes([9u8; 16]),
    }
}

/// The provider upload `calls` abort.
fn aborted(calls: &[IoCall]) -> Option<&BackendUpload> {
    match calls {
        [IoCall::Effect(effect)] => match effect.as_blob() {
            Some(BlobEffect::AbortUpload { backend_upload }) => Some(&**backend_upload),
            _ => None,
        },
        _ => None,
    }
}

#[test]
fn plain_create_refused() {
    // Encryption enabled while the provider upload opened, before any upload row existed:
    // the plain upload never records and its provider upload is aborted.
    let mut operation = CreateMultipartOperation::new(input(snapshot()));
    operation.first().unwrap();
    operation.next(ungoverned_bucket()).unwrap();
    operation.next(fence_clear()).unwrap();
    let upload = provider_upload(BackendRef::node_default(), "bucket");
    operation.next(opened(Some(upload.clone()))).unwrap();
    operation.next(fence_clear()).unwrap();
    let (settings, _) = sealed_settings();
    let turn = operation.next(values(vec![Some(settings.to_bytes().unwrap()), None]));

    assert!(matches!(turn, Err(CreateMultipartError::BucketKey(_))));
    assert_eq!(aborted(&operation.abort()), Some(&upload));
}

#[test]
fn deleted_bucket_refused() {
    // The bucket went, or another one took its name, while the provider opened the upload. A
    // record would show the old upload in the next bucket of the name.
    let bucket = |group: u64| aruna_core::structs::storage::blob::BucketInfo {
        group_id: Ulid::from_parts(group, 1),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: aruna_core::user::id::UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let stored = |group: u64| Some(bucket(group).to_bytes().unwrap());
    for (now, records) in [(stored(1), true), (None, false), (stored(2), false)] {
        let mut operation = CreateMultipartOperation::new(input(snapshot()));
        operation.first().unwrap();
        operation.next(bucket_read(stored(1), None)).unwrap();
        operation.next(fence_clear()).unwrap();
        let upload = provider_upload(BackendRef::node_default(), "bucket");
        operation.next(opened(Some(upload.clone()))).unwrap();
        operation.next(fence_clear()).unwrap();
        let turn = operation.next(values(vec![None, now]));
        assert_eq!(turn.is_ok(), records);
        if !records {
            let drift = PolicyGateError::Drift;
            assert_eq!(
                turn.err(),
                Some(CreateMultipartError::PolicyGateError(drift))
            );
            assert_eq!(aborted(&operation.abort()), Some(&upload));
        }
    }
    // The bucket whose rules allowed the upload may also be gone before the first read.
    let allowed = Some(bucket(1).identity());
    for (found, opens) in [(stored(1), true), (None, false), (stored(2), false)] {
        let operation = CreateMultipartOperation::new(input(snapshot()));
        let mut operation = operation.in_bucket(allowed.clone());
        operation.first().unwrap();
        assert_eq!(operation.next(bucket_read(found, None)).is_ok(), opens);
    }
}

#[test]
fn refusal_aborts_provider() {
    // A record that never commits must not strand the provider upload it opened.
    let backend_id = Ulid::from_bytes([5u8; 16]);
    let upload = provider_upload(BackendRef::Group(backend_id), "tenant");
    let mut operation = group_create(backend_id, Some(upload.clone()));

    let turn = operation.next(values(vec![Some(disabled(backend_id).to_bytes().unwrap())]));

    assert_eq!(
        turn.err(),
        Some(CreateMultipartError::BackendFenceError(
            BackendFenceError::Unavailable
        ))
    );
    assert_eq!(aborted(&operation.abort()), Some(&upload));
}

#[test]
fn commit_keeps_provider() {
    // A commit that was sent may have recorded the upload, which then owns its provider upload.
    let mut operation = CreateMultipartOperation::new(input(snapshot()));
    operation.first().unwrap();
    operation.next(ungoverned_bucket()).unwrap();
    operation.next(fence_clear()).unwrap();
    let upload = provider_upload(BackendRef::node_default(), "bucket");
    operation.next(opened(Some(upload))).unwrap();
    operation.next(fence_clear()).unwrap();
    operation.next(plain_settings()).unwrap();
    operation.next(IoResult::Done).unwrap();
    assert!(matches!(operation.next(IoResult::Done), Ok(Next::Done(_))));
    assert!(operation.abort().is_empty());
}

#[test]
fn refused_commit_aborts() {
    // A commit refused for certain recorded nothing, so the provider upload is aborted.
    let mut operation = CreateMultipartOperation::new(input(snapshot()));
    operation.first().unwrap();
    operation.next(ungoverned_bucket()).unwrap();
    operation.next(fence_clear()).unwrap();
    let upload = provider_upload(BackendRef::node_default(), "bucket");
    operation.next(opened(Some(upload.clone()))).unwrap();
    operation.next(fence_clear()).unwrap();
    operation.next(plain_settings()).unwrap();
    operation.next(IoResult::Done).unwrap();
    assert!(matches!(operation.next(IoResult::Done), Ok(Next::Done(_))));
    operation.rolled_back();
    assert_eq!(aborted(&operation.abort()), Some(&upload));
}

/// An import rule writing `archive/` keys of `bucket` to `raw/` with `pattern`.
fn plain_create(pattern: &str) -> (CreateMultipartOperation, Turn) {
    plain_create_at(pattern, None)
}

fn plain_create_at(pattern: &str, folder: Option<&str>) -> (CreateMultipartOperation, Turn) {
    let backend_id = Ulid::from_bytes([5u8; 16]);
    let rule = aruna_core::structs::storage::backend_import::BackendImport {
        import_id: Ulid::from_bytes([4u8; 16]),
        group_id: Ulid::from_parts(1, 1),
        backend_id,
        backend_prefix: "raw/".to_string(),
        bucket: "bucket".to_string(),
        key_prefix: "archive/".to_string(),
        schedule: None,
        created_by: aruna_core::user::id::UserId::default(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: folder.map(str::to_string),
        write_pattern: pattern.to_string(),
    };
    let snapshot = snapshot().with_group_inputs(GroupRoutingInputs {
        default_target: Some(RoutingTarget::Backend(BackendRef::Group(backend_id))),
        backend_ids: BTreeSet::from([backend_id]),
        imports: vec![rule],
        ..Default::default()
    });
    let mut operation = CreateMultipartOperation::new(input(snapshot));
    operation.first().unwrap();
    operation.next(ungoverned_bucket()).unwrap();
    let turn = operation.next(fence_clear());
    (operation, turn)
}

/// Answers the read of the rule's record at the plain path with a row for `key`.
fn owner_answer(operation: &mut CreateMultipartOperation, key: Option<&str>) -> Turn {
    let row = key.map(|key| {
        let id = Ulid::from_parts(8, 8);
        let row = aruna_core::structs::storage::backend_import::ImportedObject::written(
            id,
            key.to_string(),
            1,
            None,
        );
        row.to_bytes().unwrap()
    });
    operation.next(values(vec![row]))
}

fn opened_plain(turn: &Turn) -> PlainPath {
    match asked(turn).as_blob() {
        Some(BlobEffect::OpenUpload {
            plain: Some(plain), ..
        }) => plain.clone(),
        other => panic!("expected a plain provider upload, got {other:?}"),
    }
}

#[test]
fn opens_plain_path() {
    // A same-name upload opens where a single write would go. A file the rule did not record
    // for this key keeps its path, with or without versions; the upload takes its tagged path.
    let own = Some("archive/one");
    let cases = [
        (own, false, None, false, true),
        (own, true, Some("v1".to_string()), false, false),
        (own, true, None, true, true),
        (Some("other/one"), true, Some("v1".to_string()), true, true),
        (None, true, Some("v1".to_string()), true, true),
    ];
    for (owner, exists, version, tagged, if_not_exists) in cases {
        let (mut operation, mut turn) = plain_create("{dir}{name}");
        assert_eq!(outside(&mut turn).len(), 1, "expected the owner read");
        let turn = owner_answer(&mut operation, owner);
        assert!(
            matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path, .. }) if path == "raw/one"),
            "expected the path stat, got {turn:?}"
        );
        let stat = BlobEvent::PlainStat { exists, version };
        let plain = opened_plain(&operation.next(event(Event::blob(stat))));
        let expected = match tagged {
            true => tagged_path("raw/one", plain.ulid),
            false => "raw/one".to_string(),
        };
        assert_eq!(plain.path, expected);
        assert_eq!(plain.if_not_exists, if_not_exists);
    }
}

#[test]
fn picks_provider_bucket() {
    // The upload opens in the provider bucket that holds the key, a new key in the open one.
    use aruna_core::keyspaces::{IMPORT_COUNT_KEYSPACE, IMPORTED_OBJECT_KEYSPACE};
    use aruna_core::structs::storage::backend_import::{ImportedObject, PLAIN_PATTERN};
    for (held, path) in [(true, "lab/archive/one"), (false, "lab-2/archive/one")] {
        let (operation, _) = plain_create(PLAIN_PATTERN);
        let mut input = operation.input;
        let mut link = input.routing.imports.remove(0);
        link.key_prefix = String::new();
        for (id, folder) in [(4, "lab/"), (6, "lab-2/")] {
            link.import_id = Ulid::from_bytes([id; 16]);
            link.backend_prefix = folder.to_string();
            input.routing.imports.push(link.clone());
        }
        let overflow = BucketOverflow {
            limits: Some(BucketLimits {
                max_objects: Some(10),
                max_bytes: None,
            }),
            open: link.import_id,
            failure: None,
        };
        let overflows = &mut input.routing.overflows;
        overflows.insert("bucket".to_string(), overflow);
        let mut operation = CreateMultipartOperation::new(input);
        operation.first().unwrap();
        operation.next(ungoverned_bucket()).unwrap();
        let mut turn = operation.next(fence_clear());
        let effects = outside(&mut turn);
        let [Effect::Storage(StorageEffect::BatchRead { reads, .. })] = effects.as_slice() else {
            panic!("expected the records of the paths, got {effects:?}")
        };
        let spaces: Vec<_> = reads.iter().map(|(space, _)| *space).collect();
        let records = IMPORTED_OBJECT_KEYSPACE;
        assert_eq!(spaces, [records, records, IMPORT_COUNT_KEYSPACE]);
        let id = Ulid::from_parts(8, 8);
        let row = ImportedObject::written(id, "archive/one".to_string(), 1, None);
        let row = held.then(|| row.to_bytes().unwrap());
        operation.next(values(vec![None, row, None])).unwrap();
        let stat = BlobEvent::PlainStat {
            exists: held,
            version: held.then(|| "v1".to_string()),
        };
        let plain = opened_plain(&operation.next(event(Event::blob(stat))));
        assert_eq!((plain.path.as_str(), plain.if_not_exists), (path, !held));
    }
}

#[test]
fn tags_unrecorded_path() {
    // A separate write folder has no record to prove the file there the upload's own.
    let (mut operation, turn) = plain_create_at("{dir}{name}", Some("out/"));
    assert!(
        matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path, .. }) if path == "out/one"),
        "expected the path stat, got {turn:?}"
    );
    let stat = BlobEvent::PlainStat {
        exists: true,
        version: Some("v1".to_string()),
    };
    let plain = opened_plain(&operation.next(event(Event::blob(stat))));
    assert_eq!(plain.path, tagged_path("out/one", plain.ulid));
}

#[test]
fn opens_versioned_path() {
    // An `{id}` pattern names a path of its own, fixed by the version id picked now.
    let (_, turn) = plain_create("{id}_{name}");
    let plain = opened_plain(&turn);
    assert_eq!(plain.path, format!("raw/{}_one", plain.ulid));
}

#[test]
fn plain_stat_fails() {
    let (mut operation, _) = plain_create("{dir}{name}");
    owner_answer(&mut operation, None).unwrap();
    let failed = BlobEvent::Error(BlobError::KeyTooLong);
    let turn = operation.next(event(Event::blob(failed)));
    assert_eq!(
        turn.err(),
        Some(CreateMultipartError::BlobError(BlobError::KeyTooLong))
    );
    assert!(operation.abort().is_empty(), "nothing was opened yet");
}

fn disabled(backend_id: Ulid) -> GroupStorage {
    GroupStorage {
        backend_id,
        group_id: Ulid::from_bytes([7u8; 16]),
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: std::collections::HashMap::new(),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        updated_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: aruna_core::user::id::UserId::default(),
        disabled: true,
        cleanup: aruna_core::structs::storage::cleanup::CleanupStrategy::Retain,
    }
}

#[test]
fn unknown_backend_aborts() {
    // A refused backend must fail before a transaction exists to leak.
    let snapshot = snapshot().with_bucket_rules(vec![StorageRoutingRule {
        key_prefix: String::new(),
        exact: false,
        target: RoutingTarget::Backend(BackendRef::Node("ghost".to_string())),
    }]);
    let mut operation = CreateMultipartOperation::new(input(snapshot));

    let turn = operation.first();

    assert!(matches!(
        turn,
        Err(CreateMultipartError::RoutingFailed(
            RoutingError::UnknownBackend(_)
        ))
    ));
}
