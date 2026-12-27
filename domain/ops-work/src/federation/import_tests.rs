//! Tests the destination side of realm exports: confirmations, paths, uploads and bindings.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::effects::StorageEffect;
use aruna_core::federation::RealmDescriptor;
use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
use aruna_core::structs::execution::job::input::{
    ImportMetadataTarget, ImportRoCrateTarget, RoCrateLimits,
};
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::transfer::MAX_TRANSFER_SECS;
use aruna_runner::driver::{DriverContext, drive};
use ed25519_dalek::SigningKey;
use std::time::SystemTime;
use tempfile::TempDir;
use url::Url;

async fn write_import(
    context: &DriverContext,
    import_key: &str,
    upload_id: Ulid,
    record: &ImportRecord,
) -> Result<Ulid, ImportError> {
    let write = WriteImportOperation::new(import_key, upload_id, record.clone());
    drive(write, context).await
}

async fn read_import(
    context: &DriverContext,
    upload_id: Ulid,
) -> Result<Option<ImportRecord>, ImportError> {
    drive(ReadImportOperation::new(upload_id), context).await
}

async fn confirm_source(
    context: &DriverContext,
    spec: &ImportRoCrateSpec,
    timeout: Duration,
) -> Result<(), ImportError> {
    drive(ConfirmSourceOperation::new(spec, timeout), context).await
}

async fn recheck_import(
    context: &DriverContext,
    spec: &ImportRoCrateSpec,
    node_id: NodeId,
    now: u64,
) -> Result<(), ImportError> {
    drive(
        RecheckImportOperation::new(spec.clone(), node_id, now),
        context,
    )
    .await
}

async fn bound_upload(
    context: &DriverContext,
    principal: UserId,
    import_key: &str,
) -> Result<Option<Ulid>, ImportError> {
    drive(BoundUploadOperation::new(principal, import_key), context).await
}

fn child<T, E>(result: Result<T, E>) -> IoResult
where
    T: Send + std::fmt::Debug + PartialEq + 'static,
    E: Send + std::fmt::Debug + PartialEq + 'static,
{
    IoResult::Child(aruna_core::calls::ChildOutcome::new(result))
}

fn row<T: Serialize>(value: &T) -> IoResult {
    IoResult::Values(vec![Some(postcard::to_allocvec(value).unwrap().into())])
}

fn absent() -> IoResult {
    IoResult::Values(vec![None])
}

fn answered(result: Result<u16, aruna_core::outbound::OutboundError>) -> IoResult {
    let event = Event::Outbound(OutboundEvent::Answered { result });
    IoResult::Event(Box::new(event))
}

const TIMEOUT: Duration = Duration::from_secs(1);

fn confirming() -> ConfirmSourceOperation {
    let upload_id = Ulid::from_bytes([9; 16]);
    let mut operation = ConfirmSourceOperation::new(&spec(upload_id), TIMEOUT);
    let read = read_row(FEDERATION_KEYSPACE, record_key(upload_id));
    assert_eq!(operation.first(), Ok(Next::Call(read)));
    let consume = change_call(RecordChange::ConsumeConfirmation {
        record_key: record_key(upload_id),
    });
    assert_eq!(operation.next(row(&record())), Ok(Next::Call(consume)));
    operation
}

fn consumed(confirmed: bool) -> IoResult {
    child::<_, RecordError>(Ok(RecordOutcome::Confirmed(confirmed)))
}

#[test]
fn stored_confirmation_suffices() {
    let mut operation = confirming();
    assert_eq!(operation.next(consumed(true)), Ok(Next::Done(())));
}

#[test]
fn source_confirms_again() {
    let mut operation = confirming();
    let Ok(Next::Call(IoCall::Effect(effect))) = operation.next(consumed(false)) else {
        panic!("expected the source request");
    };
    let Effect::Outbound(OutboundEffect::Request(request)) = *effect else {
        panic!("expected an outbound request");
    };
    assert_eq!(request.method, HttpMethod::Head);
    assert_eq!(request.headers[0].0, GRANT_HEADER);
    assert_eq!(operation.next(answered(Ok(204))), Ok(Next::Done(())));
}

#[test]
fn source_answers_map() {
    let answer = |result| {
        let mut operation = confirming();
        operation.next(consumed(false)).unwrap();
        operation.next(answered(result))
    };
    let refused = http::StatusCode::FORBIDDEN;
    assert_eq!(answer(Ok(403)), Err(ImportError::Refused(refused)));
    assert!(matches!(answer(Ok(503)), Err(ImportError::Unreachable(_))));
    let down = aruna_core::outbound::OutboundError::Retryable("down".to_string());
    assert!(matches!(
        answer(Err(down)),
        Err(ImportError::Unreachable(_))
    ));
}

#[test]
fn plain_import_unconfirmed() {
    let mut plain = spec(Ulid::nil());
    plain.source = ImportRoCrateSource::Object {
        bucket: "lab".to_string(),
        key: "crate.zip".to_string(),
        version: None,
    };
    let mut operation = ConfirmSourceOperation::new(&plain, TIMEOUT);
    assert_eq!(operation.first(), Ok(Next::Done(())));
}

fn authorizing() -> AuthorizeImportOperation {
    let auth = spec(Ulid::nil()).auth_context;
    let destination = record().intent.payload.destination;
    AuthorizeImportOperation::new(auth, destination, Some(realm(1)), node())
}

fn bucket() -> BucketInfo {
    BucketInfo {
        group_id: Ulid::from_bytes([5; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: aruna_core::structs::storage::format::Compression::Off,
        distribution: None,
    }
}

#[test]
fn import_checks_paths() {
    let mut operation = authorizing();
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let found = child::<_, GetBucketError>(Ok(bucket()));
    assert!(matches!(
        operation.next(found),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let granted = || child::<_, IoError>(Ok(true));
    assert!(matches!(
        operation.next(granted()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(operation.next(granted()), Ok(Next::Done(())));
}

#[test]
fn other_node_refused() {
    // A push or import that reached another node of the realm stops before any read.
    let auth = spec(Ulid::nil()).auth_context;
    let destination = record().intent.payload.destination;
    let other = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let mut operation = AuthorizeImportOperation::new(auth, destination, None, other);
    assert_eq!(operation.first(), Err(ImportError::OtherNode));
}

#[test]
fn import_refusals_map() {
    let mut missing = authorizing();
    let answer = missing.next(child::<BucketInfo, _>(Err(GetBucketError::NotFound)));
    assert_eq!(answer, Err(ImportError::NoBucket));
    let mut denied = authorizing();
    denied
        .next(child::<_, GetBucketError>(Ok(bucket())))
        .unwrap();
    let answer = denied.next(child::<_, IoError>(Ok(false)));
    assert_eq!(answer, Err(ImportError::Denied));
}

fn stale_check() -> StaleUploadOperation {
    StaleUploadOperation::new(principal(), "key", Ulid::from_bytes([7; 16]), 10)
}

#[test]
fn gone_upload_stale() {
    let mut operation = stale_check();
    let read = read_row(
        ROCRATE_UPLOAD_KEYSPACE,
        stored_upload_key(Ulid::from_bytes([7; 16])),
    );
    assert_eq!(operation.first(), Ok(Next::Call(read)));
    let dedup = dedup_index_key(principal(), &user_dedup_key(principal(), "key"));
    let read = read_row(DEDUP_INDEX_KEYSPACE, dedup);
    assert_eq!(operation.next(absent()), Ok(Next::Call(read)));
    let expected = upload_stale(None, false, 10);
    assert_eq!(operation.next(absent()), Ok(Next::Done(expected)));
}

#[test]
fn stored_upload_decides() {
    let stored = upload(5);
    let mut operation = stale_check();
    let expected = upload_stale(Some(&stored), false, 10);
    assert_eq!(operation.next(row(&stored)), Ok(Next::Done(expected)));
}

fn writing() -> WriteImportOperation {
    let mut operation = WriteImportOperation::new("key", Ulid::from_bytes([1; 16]), record());
    operation.stamp(10);
    operation
}

fn bound_to(upload_id: Ulid) -> IoResult {
    child::<_, RecordError>(Ok(RecordOutcome::Bound(upload_id)))
}

#[test]
fn own_binding_done() {
    let mut operation = writing();
    let id = Ulid::from_bytes([1; 16]);
    assert!(matches!(
        operation.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(operation.next(bound_to(id)), Ok(Next::Done(id)));
}

#[test]
fn stale_winner_rebound() {
    let (own, winner) = (Ulid::from_bytes([1; 16]), Ulid::from_bytes([2; 16]));
    let mut operation = writing();
    let stale = StaleUploadOperation::new(principal(), "key", winner, 10);
    let answer = operation.next(bound_to(winner));
    assert_eq!(answer, Ok(Next::Call(IoCall::child(stale))));
    let dedup_key = user_dedup_key(principal(), "key");
    let rebind = operation.bind_call(Some(StaleUpload {
        upload_id: winner,
        dedup_key: dedup_index_key(principal(), &dedup_key).to_vec(),
        now_ms: 10,
    }));
    let answer = operation.next(child::<_, ImportError>(Ok(true)));
    assert_eq!(answer, Ok(Next::Call(rebind)));
    assert_eq!(operation.next(bound_to(own)), Ok(Next::Done(own)));
}

#[test]
fn live_winner_checked() {
    let winner = Ulid::from_bytes([2; 16]);
    let mut operation = writing();
    operation.next(bound_to(winner)).unwrap();
    let (intent, grant) = (record().intent.payload, record().grant.payload);
    let check = check_bound_call(winner, &intent, &grant);
    let answer = operation.next(child::<_, ImportError>(Ok(false)));
    assert_eq!(answer, Ok(Next::Call(check)));
    let refused = child::<(), _>(Err(ImportError::Conflict));
    assert_eq!(operation.next(refused), Err(ImportError::Conflict));
}

#[test]
fn bound_transfer_compared() {
    let (intent, grant) = (record().intent.payload, record().grant.payload);
    let mut check = CheckBoundOperation {
        upload_id: Ulid::from_bytes([2; 16]),
        intent: intent.clone(),
        grant: grant.clone(),
    };
    assert!(matches!(check.first(), Ok(Next::Call(IoCall::Read(_)))));
    let stored = postcard::to_allocvec(&record()).unwrap();
    let same = IoResult::Values(vec![Some(stored.into()), None]);
    assert_eq!(check.next(same), Ok(Next::Done(())));
    let missing = IoResult::Values(vec![None, None]);
    assert!(matches!(check.next(missing), Err(ImportError::Storage(_))));
}

fn reusing() -> ReusableUploadOperation {
    let (intent, grant) = (record().intent.payload, record().grant.payload);
    ReusableUploadOperation::new(intent, grant, "key")
}

#[test]
fn unbound_key_unused() {
    let mut operation = reusing();
    let key = binding_key(principal(), "key");
    let read = read_row(FEDERATION_KEYSPACE, key);
    assert_eq!(operation.first(), Ok(Next::Call(read)));
    assert_eq!(operation.next(absent()), Ok(Next::Done(None)));
}

#[test]
fn live_upload_reused() {
    let id = Ulid::from_bytes([2; 16]);
    let binding = IoResult::Values(vec![Some(id.to_bytes().to_vec().into())]);
    let mut operation = reusing();
    assert!(matches!(
        operation.next(binding),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    operation.next(child::<_, ImportError>(Ok(false))).unwrap();
    let answer = operation.next(child::<_, ImportError>(Ok(())));
    assert_eq!(answer, Ok(Next::Done(Some(id))));
}

#[test]
fn binding_row_checked() {
    let mut read = BoundUploadOperation::new(principal(), "key");
    read.first().unwrap();
    let garbled = IoResult::Values(vec![Some(vec![1, 2].into())]);
    assert!(matches!(read.next(garbled), Err(ImportError::Storage(_))));
    let mut imported = ReadImportOperation::new(Ulid::from_bytes([2; 16]));
    imported.first().unwrap();
    assert_eq!(
        imported.next(row(&record())),
        Ok(Next::Done(Some(record())))
    );
}

#[test]
fn foreign_import_rechecked() {
    let upload_id = Ulid::from_bytes([9; 16]);
    let mut recheck = RecheckImportOperation::new(spec(upload_id), node(), 100);
    let read = read_row(FEDERATION_KEYSPACE, record_key(upload_id));
    assert_eq!(recheck.first(), Ok(Next::Call(read)));
    let config = IoCall::child(GetConfigOperation::new(realm(2)));
    assert_eq!(recheck.next(row(&record())), Ok(Next::Call(config)));
    let failed = child::<RealmConfigDocument, _>(Err(GetConfigError::DocumentNotFound));
    assert!(matches!(recheck.next(failed), Err(ImportError::Storage(_))));
    let mut unrecorded = RecheckImportOperation::new(spec(upload_id), node(), 100);
    assert_eq!(unrecorded.next(absent()), Ok(Next::Done(())));
}

pub(crate) fn context() -> (TempDir, DriverContext) {
    aruna_runner::testing::temp_context()
}

pub(crate) fn realm(seed: u8) -> RealmId {
    RealmId::from_bytes(
        SigningKey::from_bytes(&[seed; 32])
            .verifying_key()
            .to_bytes(),
    )
}

pub(crate) fn signer(seed: u8) -> NodeCapabilities {
    NodeCapabilities::management_node(SigningKey::from_bytes(&[seed; 32])).unwrap()
}

pub(crate) fn principal() -> UserId {
    UserId::new(Ulid::from_bytes([3; 16]), realm(1))
}

pub(crate) fn descriptor() -> Signed<RealmDescriptor> {
    let descriptor = RealmDescriptor {
        realm_id: realm(2),
        name: "B".to_string(),
        description: String::new(),
        api_url: Url::parse("https://b.example.org/api/v1").unwrap(),
        portal_url: Url::parse("https://b.example.org/").unwrap(),
        contact: None,
        login_providers: Vec::new(),
        issued_at: 1,
    };
    Signed::sign(descriptor, &signer(2)).unwrap()
}

/// Stores realm 2's federation settings with `descriptor`.
async fn seed_config(context: &DriverContext, descriptor: Signed<RealmDescriptor>) {
    seed_cutoff(context, descriptor, None).await;
}

pub(crate) async fn seed_cutoff(
    context: &DriverContext,
    descriptor: Signed<RealmDescriptor>,
    cutoff: Option<aruna_core::structs::identity::realm::TokenRevocation>,
) {
    use aruna_core::document::DocumentTarget;
    use aruna_core::federation::{AcceptedRealms, FederationSettings, RegistrationMode};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::RealmConfigDocument;
    let mut config = RealmConfigDocument::default_for_realm(realm(2), Vec::new());
    config.revoked_tokens.extend(cutoff);
    config.federation = Some(FederationSettings {
        name: "B".to_string(),
        description: String::new(),
        contact: None,
        login_providers: Vec::new(),
        api_url: descriptor.payload.api_url.clone(),
        portal_url: descriptor.payload.portal_url.clone(),
        registry_url: None,
        registration: RegistrationMode::Enabled,
        accepted_realms: AcceptedRealms::None,
        descriptor,
    });
    let actor = Actor {
        node_id: node(),
        user_id: UserId::new(Ulid::from_bytes([2; 16]), realm(2)),
        realm_id: realm(2),
    };
    let target = DocumentTarget::RealmConfig { realm_id: realm(2) };
    let effect = StorageEffect::Write {
        key_space: target.storage_keyspace(),
        key: target.storage_key().to_vec().into(),
        value: config.to_bytes(&actor).unwrap().into(),
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(effect).await;
}

pub(crate) fn record() -> ImportRecord {
    let intent = ImportIntent {
        realm_id: realm(2),
        descriptor_digest: aruna_core::handoff::descriptor_digest(&descriptor()).unwrap(),
        principal: principal(),
        destination: ImportDestination {
            node_id: node(),
            group_id: Ulid::from_bytes([1; 16]),
            bucket: "lab".to_string(),
            prefix: "imports".to_string(),
            metadata_path: "datasets/run".to_string(),
        },
        max_bytes: 100,
        nonce: String::new(),
        issued_at: 1,
        expires_at: 1 + MAX_TRANSFER_SECS,
        intent_id: Ulid::from_bytes([4; 16]),
    };
    let intent = Signed::sign(intent, &signer(2)).unwrap();
    let grant = ExportGrant {
        source: realm(1),
        audience: realm(2),
        intent_digest: aruna_core::transfer::intent_digest(&intent).unwrap(),
        export_job_id: Ulid::from_bytes([5; 16]),
        document_id: Ulid::from_bytes([6; 16]),
        source_revision: Ulid::from_bytes([7; 16]),
        dataset_digest: String::new(),
        selection_digest: String::new(),
        artifact_url: Url::parse("https://a.example.org/artifact").unwrap(),
        artifact_blake3: String::new(),
        artifact_size: 10,
        issued_at: 1,
        expires_at: 1 + MAX_TRANSFER_SECS,
    };
    ImportRecord {
        intent,
        grant: Signed::sign(grant, &signer(1)).unwrap(),
        confirmed: false,
    }
}

fn spec(upload_id: Ulid) -> ImportRoCrateSpec {
    ImportRoCrateSpec {
        auth_context: AuthContext {
            user_id: principal(),
            realm_id: realm(2),
            path_restrictions: None,
            session: None,
        },
        source: ImportRoCrateSource::Upload { upload_id },
        target: ImportRoCrateTarget {
            bucket: "lab".to_string(),
            prefix: "imports".to_string(),
        },
        metadata: ImportMetadataTarget {
            group_id: Ulid::from_bytes([1; 16]),
            path: "datasets/run".to_string(),
            public: false,
        },
        limits: RoCrateLimits::default(),
        document_id: Ulid::nil(),
    }
}

const NOW: u64 = 100;

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[8; 32]).public()
}

#[tokio::test]
async fn destination_binding_kept() {
    let (_dir, context) = context();
    let upload_id = Ulid::from_bytes([9; 16]);
    // An ordinary upload import has no record and is not rechecked here.
    assert_eq!(
        recheck_import(&context, &spec(upload_id), node(), NOW).await,
        Ok(())
    );
    write_import(&context, "key", upload_id, &record())
        .await
        .unwrap();
    let bound = bound_upload(&context, principal(), "key").await;
    assert_eq!(bound, Ok(Some(upload_id)));
    // Another principal's binding of the same import key is separate.
    let other = UserId::new(Ulid::from_bytes([4; 16]), realm(2));
    assert_eq!(bound_upload(&context, other, "key").await, Ok(None));
    let mut moved = spec(upload_id);
    moved.target.prefix = "elsewhere".to_string();
    let checked = recheck_import(&context, &moved, node(), NOW).await;
    assert_eq!(checked, Err(ImportError::Unbound));
    let mut other = spec(upload_id);
    other.auth_context.user_id = UserId::new(Ulid::from_bytes([4; 16]), realm(2));
    let checked = recheck_import(&context, &other, node(), NOW).await;
    assert_eq!(checked, Err(ImportError::Unbound));
}

#[test]
fn conflicting_reuse_refused() {
    // A binding is reused only for the same transfer, owner and artifact.
    let stored = record();
    let (intent, grant) = (&stored.intent.payload, &stored.grant.payload);
    assert!(same_transfer(&stored, None, intent, grant));
    let mut other = grant.clone();
    other.artifact_blake3 = "ee".repeat(32);
    assert!(!same_transfer(&stored, None, intent, &other));
    let mut moved = intent.clone();
    moved.destination.prefix = "elsewhere".to_string();
    assert!(!same_transfer(&stored, None, &moved, grant));
    let mut upload = upload(0);
    let mut matching = grant.clone();
    matching.artifact_blake3 = hex::encode([0; 32]);
    let mut bound = stored.clone();
    bound.grant.payload = matching.clone();
    assert!(same_transfer(&bound, Some(&upload), intent, &matching));
    upload.owner = UserId::new(Ulid::from_bytes([4; 16]), realm(2));
    assert!(!same_transfer(&bound, Some(&upload), intent, &matching));
}

#[tokio::test]
async fn resumed_import_denied() {
    // A principal without WRITE on the destination is refused when the job resumes.
    let (_dir, context) = context();
    let upload_id = Ulid::from_bytes([9; 16]);
    write_import(&context, "key", upload_id, &record())
        .await
        .unwrap();
    let info = BucketInfo {
        group_id: Ulid::from_bytes([1; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: principal(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let effect = StorageEffect::Write {
        key_space: S3_BUCKET_KEYSPACE,
        key: b"lab".to_vec().into(),
        value: info.to_bytes().unwrap().into(),
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(effect).await;
    seed_config(&context, descriptor()).await;
    let checked = recheck_import(&context, &spec(upload_id), node(), NOW).await;
    assert_eq!(checked, Err(ImportError::Denied));
}

#[tokio::test]
async fn expired_consent_pauses() {
    // An expired consent or a superseded descriptor waits for fresh consent.
    let (_dir, context) = context();
    let upload_id = Ulid::from_bytes([9; 16]);
    write_import(&context, "key", upload_id, &record())
        .await
        .unwrap();
    seed_config(&context, descriptor()).await;
    let late = 1 + MAX_TRANSFER_SECS;
    let checked = recheck_import(&context, &spec(upload_id), node(), late).await;
    assert_eq!(checked, Err(ImportError::Expired));
    let mut newer = descriptor().payload;
    newer.issued_at = 2;
    seed_config(&context, Signed::sign(newer, &signer(2)).unwrap()).await;
    let checked = recheck_import(&context, &spec(upload_id), node(), NOW).await;
    assert_eq!(checked, Err(ImportError::Expired));
}

#[tokio::test]
async fn cutoff_ends_intent() {
    // A credential cutoff of the principal after issuance pauses the import.
    let (_dir, context) = context();
    let upload_id = Ulid::from_bytes([9; 16]);
    let record = record();
    write_import(&context, "key", upload_id, &record)
        .await
        .unwrap();
    let cutoff = aruna_core::structs::identity::realm::TokenRevocation {
        token_hash: aruna_core::auth::user_cutoff_hash(&principal()),
        expires_at: aruna_core::auth::user_cutoff_expiry(aruna_core::time::unix_timestamp_secs()),
    };
    seed_cutoff(&context, descriptor(), Some(cutoff)).await;
    let checked = recheck_import(&context, &spec(upload_id), node(), NOW).await;
    assert_eq!(checked, Err(ImportError::Expired));
}

#[tokio::test]
async fn source_confirms_once() {
    // A pull or push confirmation serves one start; a resume asks the source again.
    let (_dir, context) = context();
    let upload_id = Ulid::from_bytes([9; 16]);
    let confirmed = ImportRecord {
        confirmed: true,
        ..record()
    };
    write_import(&context, "key", upload_id, &confirmed)
        .await
        .unwrap();
    let timeout = std::time::Duration::from_secs(1);
    let started = confirm_source(&context, &spec(upload_id), timeout).await;
    assert_eq!(started, Ok(()));
    let stored = read_import(&context, upload_id).await.unwrap().unwrap();
    assert!(!stored.confirmed);
    // The resume asks the source again; this context has no egress, so it cannot.
    let resumed = confirm_source(&context, &spec(upload_id), timeout).await;
    assert!(matches!(resumed, Err(ImportError::Unreachable(_))));
}

#[test]
fn busy_source_waits() {
    // Source infrastructure and throttling defer the import; refusals of the grant end it.
    for code in [500, 502, 503, 504, 429, 408] {
        let status = http::StatusCode::from_u16(code).unwrap();
        assert!(matches!(answer_error(status), ImportError::Unreachable(_)));
    }
    for code in [400, 401, 403, 404, 410] {
        let status = http::StatusCode::from_u16(code).unwrap();
        assert_eq!(answer_error(status), ImportError::Refused(status));
    }
}

/// Upload `[9; 16]` of the principal with the size of `record`'s grant.
fn upload(expires_at_ms: u64) -> RoCrateUploadRecord {
    RoCrateUploadRecord {
        upload_id: Ulid::from_bytes([9; 16]),
        owner: principal(),
        location: aruna_core::structs::storage::blob::BackendLocation {
            backend: aruna_core::structs::storage::blob::BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "storage".to_string(),
            backend_path: "input".to_string(),
            ulid: Ulid::nil(),
            format: Default::default(),
            created_by: principal(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 1,
            hashes: Default::default(),
        },
        blake3: [0; 32],
        size: record().grant.payload.artifact_size,
        media_type: aruna_core::structs::execution::job::input::RoCrateMediaType::Zip,
        expires_at_ms,
        claimed_by: None,
    }
}

#[tokio::test]
async fn racing_binding_checked() {
    // The live winner of a racing binding serves only the same transfer; another one is
    // refused. Once that upload is gone without an import job, a new upload replaces it.
    let (_dir, context) = context();
    let (first, second) = (Ulid::from_bytes([9; 16]), Ulid::from_bytes([10; 16]));
    let live = upload(u64::MAX);
    let storage = &context.storage_handle;
    aruna_runner::driver::drive(
        crate::jobs::import::upload_store::WriteUploadOperation::new(live.clone()),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    let mut record = record();
    record.grant.payload.artifact_blake3 = hex::encode(live.blake3);
    write_import(&context, "key", first, &record).await.unwrap();
    let same = write_import(&context, "key", second, &record).await;
    assert_eq!(same, Ok(first));
    let mut other = record.clone();
    other.grant.payload.artifact_size += 1;
    let conflict = write_import(&context, "key", second, &other).await;
    assert_eq!(conflict, Err(ImportError::Conflict));
    let swept = StorageEffect::Delete {
        key_space: aruna_core::keyspaces::ROCRATE_UPLOAD_KEYSPACE,
        key: first.to_bytes().to_vec().into(),
        txn_id: None,
    };
    storage.send_storage_effect(swept).await;
    let replaced = write_import(&context, "key", second, &record).await;
    assert_eq!(replaced, Ok(second));
}

#[tokio::test]
async fn older_consent_ignored() {
    // Rebinding a bound upload keeps a newer consent when an older retry arrives later, while
    // re-confirming the same consent or writing an even newer consent updates it.
    let (_dir, context) = context();
    let upload_id = Ulid::from_bytes([9; 16]);
    let consent = |issued: u64, id: u8, confirmed: bool| {
        let mut base = record();
        let mut intent = base.intent.payload;
        intent.issued_at = issued;
        intent.expires_at = issued + MAX_TRANSFER_SECS;
        intent.intent_id = Ulid::from_bytes([id; 16]);
        let signed = Signed::sign(intent, &signer(2)).unwrap();
        let mut grant = base.grant.payload;
        grant.intent_digest = aruna_core::transfer::intent_digest(&signed).unwrap();
        grant.issued_at = issued;
        grant.expires_at = issued + MAX_TRANSFER_SECS;
        base.intent = signed;
        base.grant = Signed::sign(grant, &signer(1)).unwrap();
        base.confirmed = confirmed;
        base
    };
    let older = consent(10, 4, true);
    let newer = consent(50, 5, true);
    let newest = consent(100, 6, true);

    assert_eq!(
        write_import(&context, "key", upload_id, &newer).await,
        Ok(upload_id)
    );
    assert_eq!(
        write_import(&context, "key", upload_id, &older).await,
        Ok(upload_id)
    );
    assert_eq!(
        read_import(&context, upload_id).await,
        Ok(Some(newer.clone()))
    );

    confirm_source(&context, &spec(upload_id), TIMEOUT)
        .await
        .unwrap();
    assert_eq!(
        write_import(&context, "key", upload_id, &older).await,
        Ok(upload_id)
    );
    let unconfirmed = ImportRecord {
        confirmed: false,
        ..newer.clone()
    };
    assert_eq!(
        read_import(&context, upload_id).await,
        Ok(Some(unconfirmed))
    );

    assert_eq!(
        write_import(&context, "key", upload_id, &newer).await,
        Ok(upload_id)
    );
    assert_eq!(read_import(&context, upload_id).await, Ok(Some(newer)));

    assert_eq!(
        write_import(&context, "key", upload_id, &newest).await,
        Ok(upload_id)
    );
    assert_eq!(read_import(&context, upload_id).await, Ok(Some(newest)));
}
