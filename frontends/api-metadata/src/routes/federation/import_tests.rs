//! Tests of the destination realm's import intent, pushed upload and import routes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::UnrestrictedAuth;
use crate::routes::federation::export::encode_header;
use crate::routes::rocrate_import::{UploadRoCrateResponse, upload_rocrate};
use aruna_blob::blob::BlobHandler;
use aruna_core::document::DocumentTarget;
use aruna_core::effects::StorageEffect;
use aruna_core::federation::RealmDescriptor;
use aruna_core::federation::{AcceptedRealms, FederationSettings, RegistrationMode};
use aruna_core::handoff::descriptor_digest;
use aruna_core::handoff::secret_nonce;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, GROUP_KEYSPACE, ROCRATE_UPLOAD_KEYSPACE, S3_BUCKET_KEYSPACE,
};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::storage::blob::{
    Backend, BackendConfig, BackendLocation, BackendRef, BucketInfo,
};
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::transfer::{MAX_TRANSFER_SECS, import_key, intent_digest};
use aruna_core::user::id::UserId;
use aruna_ops_work::federation::import::{
    BoundUploadOperation, GRANT_HEADER, ReadImportOperation, WriteImportOperation,
};
use aruna_ops_work::jobs::import::upload_store::ReadUploadOperation;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::DriverContext;
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::memory::MemoryStorage;
use axum::Extension;
use axum::body::Body;
use axum::http::HeaderValue;
use axum::http::header::CONTENT_TYPE;
use ed25519_dalek::SigningKey;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::SystemTime;
use tempfile::TempDir;
use url::Url;

const SECRET: [u8; SECRET_LEN] = [4; SECRET_LEN];
const BODY: &[u8] = b"pushed export artifact";

fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

fn realm(seed: u8) -> RealmId {
    RealmId::from_bytes(key(seed).verifying_key().to_bytes())
}

struct Fixture {
    _dirs: Vec<TempDir>,
    state: Arc<ServerState>,
    user: UserId,
    group: Ulid,
    descriptor: Signed<RealmDescriptor>,
}

async fn write(state: &ServerState, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    let effect = StorageEffect::Write {
        key_space,
        key: key.into(),
        value: value.into(),
        txn_id: None,
    };
    state
        .get_ctx()
        .storage_handle
        .send_storage_effect(effect)
        .await;
}

/// Destination realm 21 with federation settings, a group the user owns and its bucket `lab`.
async fn fixture(with_blob: bool) -> Fixture {
    let (storage_dir, blob_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let storage = MemoryStorage::open();
    let realm_id = realm(21);
    let (mut node_id, mut net_handle, mut blob_handle) =
        (iroh::SecretKey::from_bytes(&[7; 32]).public(), None, None);
    if with_blob {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        };
        let net = NetHandle::new(config, storage.clone()).await.unwrap();
        let backend = BackendConfig {
            backend_type: Backend::FileSystem,
            root: blob_dir.path().to_str().unwrap().to_string(),
            service_config: HashMap::new(),
            bucket_prefix: Some("aruna-upload-".to_string()),
            max_bucket_size: Some(1_000_000),
            multipart_bucket: Some("multipart".to_string()),
            timeouts: Default::default(),
        };
        let blob = BlobHandler::new(backend, storage.clone(), net.clone());
        blob_handle = Some(blob.await.unwrap());
        node_id = net.node_id();
        net_handle = Some(net);
    }
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle,
        blob_handle,
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let capabilities = NodeCapabilities::management_node(key(21)).unwrap();
    let limits = RoCrateLimits {
        direct_upload_bytes: 1024,
        import_source_bytes: 1024,
        ..RoCrateLimits::default()
    };
    let state = ServerState::new(
        context,
        realm_id,
        node_id,
        capabilities,
        false,
        None,
        JobsRuntime::new(),
    );
    let state = Arc::new(state.await.with_rocrate_limits(limits));
    let public = Some("https://b.example.org/");
    state
        .register_rest_public("127.0.0.1:3000".parse().unwrap(), public)
        .await;
    let user = UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id: user,
        realm_id,
    };
    let url = |value: &str| Url::parse(value).unwrap();
    let descriptor = RealmDescriptor {
        realm_id,
        name: "B".to_string(),
        description: String::new(),
        api_url: url("https://b.example.org/api/v1"),
        portal_url: url("https://b.example.org"),
        contact: None,
        login_providers: Vec::new(),
        issued_at: 1,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    config.ensure_node(node_id, RealmNodeKind::Server);
    config.seed_job_control(node_id, 0);
    let signed = Signed::sign(descriptor.clone(), state.node_capabilities()).unwrap();
    config.federation = Some(FederationSettings {
        name: "B".to_string(),
        description: String::new(),
        contact: None,
        login_providers: Vec::new(),
        api_url: descriptor.api_url,
        portal_url: descriptor.portal_url,
        registry_url: None,
        registration: RegistrationMode::Enabled,
        accepted_realms: AcceptedRealms::None,
        descriptor: signed.clone(),
    });
    let target = DocumentTarget::RealmConfig { realm_id };
    let config = config.to_bytes(&actor).unwrap();
    write(
        &state,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
        config,
    )
    .await;
    let group = Ulid::generate();
    let group_auth = GroupAuthorizationDocument::default_group_doc(user, realm_id, group);
    let group_doc = Group {
        display_name: "lab".to_string(),
        group_id: group,
        realm_id,
        roles: group_auth.roles.keys().copied().collect(),
        owner: user,
    };
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(realm_id);
    let realm_key = realm_id.as_bytes().to_vec();
    write(
        &state,
        AUTH_KEYSPACE,
        realm_key,
        realm_auth.to_bytes(&actor).unwrap(),
    )
    .await;
    let group_key = group.to_bytes().to_vec();
    let auth_doc = group_auth.to_bytes(&actor).unwrap();
    write(&state, AUTH_KEYSPACE, group_key.clone(), auth_doc).await;
    write(
        &state,
        GROUP_KEYSPACE,
        group_key,
        group_doc.to_bytes(&actor).unwrap(),
    )
    .await;
    let info = BucketInfo {
        group_id: group,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    write(
        &state,
        S3_BUCKET_KEYSPACE,
        b"lab".to_vec(),
        info.to_bytes().unwrap(),
    )
    .await;
    Fixture {
        _dirs: vec![storage_dir, blob_dir],
        state,
        user,
        group,
        descriptor: signed,
    }
}

fn intent(fixture: &Fixture, principal: UserId) -> Signed<ImportIntent> {
    let state = &fixture.state;
    let descriptor = &fixture.descriptor;
    let now = unix_timestamp_secs();
    let intent = ImportIntent {
        realm_id: state.get_realm_id(),
        descriptor_digest: descriptor_digest(descriptor).unwrap(),
        principal,
        destination: ImportDestination {
            node_id: state.get_node_id(),
            group_id: fixture.group,
            bucket: "lab".to_string(),
            prefix: "imports".to_string(),
            metadata_path: "datasets/run".to_string(),
        },
        max_bytes: 1024,
        nonce: secret_nonce(&SECRET),
        issued_at: now,
        expires_at: now + MAX_TRANSFER_SECS,
        intent_id: Ulid::generate(),
    };
    Signed::sign(intent, state.node_capabilities()).unwrap()
}

/// Source realm 22's grant for `intent` over `body`.
fn grant(intent: &Signed<ImportIntent>, body: &[u8]) -> Signed<ExportGrant> {
    let now = unix_timestamp_secs();
    let grant = ExportGrant {
        source: realm(22),
        audience: intent.payload.realm_id,
        intent_digest: intent_digest(intent).unwrap(),
        export_job_id: Ulid::from_bytes([5; 16]),
        document_id: Ulid::from_bytes([6; 16]),
        source_revision: Ulid::from_bytes([7; 16]),
        dataset_digest: "aa".repeat(32),
        selection_digest: "bb".repeat(32),
        artifact_url: Url::parse("https://a.example.org/artifact").unwrap(),
        artifact_blake3: hex::encode(blake3::hash(body).as_bytes()),
        artifact_size: body.len() as u64,
        issued_at: now,
        expires_at: now + MAX_TRANSFER_SECS,
    };
    let source = NodeCapabilities::management_node(key(22)).unwrap();
    Signed::sign(grant, &source).unwrap()
}

async fn push(
    fixture: &Fixture,
    intent: &Signed<ImportIntent>,
    grant: &Signed<ExportGrant>,
) -> ServerResult<UploadRoCrateResponse> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/zip"));
    let value = |text: String| HeaderValue::from_str(&text).unwrap();
    headers.insert(INTENT_HEADER, value(encode_header(intent).unwrap()));
    headers.insert(GRANT_HEADER, value(encode_header(grant).unwrap()));
    let state = State(fixture.state.clone());
    let (_, Json(response)) =
        upload_rocrate(state, Extension(None), headers, Body::from(BODY)).await?;
    Ok::<UploadRoCrateResponse, ServerError>(response)
}

#[tokio::test]
async fn push_binds_principal() {
    // The upload belongs to the intent's principal; a repeated push returns the same upload.
    let fixture = fixture(true).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    let first = push(&fixture, &intent, &grant).await.unwrap();
    let upload_id = Ulid::from_string(&first.upload_id).unwrap();
    let context = fixture.state.get_ctx();
    let record = aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(upload_id),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap()
    .unwrap();
    assert_eq!(record.owner, fixture.user);
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let bound = drive(
        BoundUploadOperation::new(fixture.user, &key),
        context.as_ref(),
    )
    .await;
    assert_eq!(bound, Ok(Some(upload_id)));
    let again = push(&fixture, &intent, &grant).await.unwrap();
    assert_eq!(again.upload_id, first.upload_id);
    // A push with fresh consent to the same transfer rebinds the upload, so a paused job resumes.
    let fresh = self::intent(&fixture, fixture.user);
    let renewed = self::grant(&fresh, BODY);
    let resumed = push(&fixture, &fresh, &renewed).await.unwrap();
    assert_eq!(resumed.upload_id, first.upload_id);
    let stored = drive(ReadImportOperation::new(upload_id), context.as_ref())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.intent, fresh);
    // Another artifact under the same import key is never handed the bound upload.
    let other = self::grant(&intent, b"another export body");
    let error = push(&fixture, &intent, &other).await.unwrap_err();
    assert!(matches!(
        error,
        ServerError::Refused(_, "import_conflict", _)
    ));
}

#[tokio::test]
async fn push_checks_artifact() {
    // Another artifact than the grant names is neither kept bound nor importable.
    let fixture = fixture(true).await;
    let intent = intent(&fixture, fixture.user);
    let mismatch = grant(&intent, b"other export artifact!");
    let error = push(&fixture, &intent, &mismatch).await.unwrap_err();
    assert!(matches!(
        error,
        ServerError::Refused(_, "artifact_mismatch", _)
    ));
    let key = import_key(&mismatch.payload, &intent.payload.destination).unwrap();
    let bound = drive(
        BoundUploadOperation::new(fixture.user, &key),
        fixture.state.get_ctx().as_ref(),
    )
    .await;
    assert_eq!(bound, Ok(None));
    // A body above the granted size is cut off as too large.
    let small = grant(&intent, &BODY[..4]);
    let error = push(&fixture, &intent, &small).await.unwrap_err();
    assert!(matches!(error, ServerError::PayloadTooLarge(_)));
}

#[tokio::test]
async fn push_needs_binding() {
    let fixture = fixture(true).await;
    let intent_a = intent(&fixture, fixture.user);
    let intent_b = intent(&fixture, fixture.user);
    // A grant for another intent is refused before any byte is stored.
    let error = push(&fixture, &intent_a, &grant(&intent_b, BODY))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ServerError::Refused(_, "transfer_rejected", _)
    ));
    // A principal without WRITE on the destination is refused.
    let stranger = UserId::local(Ulid::generate(), fixture.state.get_realm_id());
    let intent = intent(&fixture, stranger);
    let error = push(&fixture, &intent, &grant(&intent, BODY))
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Refused(_, "import_denied", _)));
}

async fn seed_upload(fixture: &Fixture, upload_id: Ulid) {
    let record = RoCrateUploadRecord {
        upload_id,
        owner: fixture.user,
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "storage".to_string(),
            backend_path: format!("_jobs/{upload_id}/input"),
            ulid: upload_id,
            format: StoredFormat::default(),
            created_by: fixture.user,
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 1,
            hashes: HashMap::new(),
        },
        blake3: *blake3::hash(BODY).as_bytes(),
        size: BODY.len() as u64,
        media_type: RoCrateMediaType::Zip,
        expires_at_ms: unix_timestamp_millis() + 60_000,
        claimed_by: None,
    };
    aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::WriteUploadOperation::new(record.clone()),
        &fixture.state.get_ctx(),
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
}

async fn import(
    fixture: &Fixture,
    user: UserId,
    intent: &Signed<ImportIntent>,
    grant: &Signed<ExportGrant>,
    secret: [u8; SECRET_LEN],
) -> ServerResult<SubmitImportResponse> {
    let auth = AuthContext {
        user_id: user,
        realm_id: fixture.state.get_realm_id(),
        path_restrictions: None,
        session: None,
    };
    let request = FederatedImportRequest {
        intent: intent.clone(),
        grant: grant.clone(),
        secret: hex::encode(secret),
    };
    let state = State(fixture.state.clone());
    let (_, Json(response)) =
        create_import(state, UnrestrictedAuth(auth), JsonBody(request)).await?;
    Ok(response)
}

/// Starts the import of `upload_id` under `key` from the user's portal session `sid`.
async fn submit(
    fixture: &Fixture,
    upload_id: Ulid,
    key: &str,
    sid: &str,
) -> ServerResult<SubmitImportResponse> {
    let auth = AuthContext {
        user_id: fixture.user,
        realm_id: fixture.state.get_realm_id(),
        path_restrictions: None,
        session: Some(aruna_core::structs::identity::auth::SessionRef {
            sid: sid.to_string(),
            kind: aruna_core::structs::identity::auth::SessionKind::Portal,
            name: None,
            via: None,
        }),
    };
    let request = SubmitImportRequest {
        source: ImportSourceRequest::Upload {
            upload_id: upload_id.to_string(),
        },
        target: ImportTargetRequest {
            bucket: "lab".to_string(),
            prefix: "imports".to_string(),
        },
        metadata: ImportMetadataRequest {
            group_id: fixture.group.to_string(),
            path: "datasets/run".to_string(),
            public: false,
        },
        idempotency_key: Some(key.to_string()),
    };
    let state = State(fixture.state.clone());
    let (_, Json(response)) =
        submit_import(state, UnrestrictedAuth(auth), JsonBody(request)).await?;
    Ok(response)
}

#[tokio::test]
async fn bound_upload_confirmed() {
    // A bound upload is used only after the source confirms its grant; a later upload never
    // replaces the binding.
    let fixture = fixture(false).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let binding = ImportRecord {
        intent: intent.clone(),
        grant: grant.clone(),
        confirmed: false,
    };
    let (first, second) = (Ulid::generate(), Ulid::generate());
    seed_upload(&fixture, first).await;
    let context = fixture.state.get_ctx();
    drive(
        WriteImportOperation::new(&key, first, binding.clone()),
        context.as_ref(),
    )
    .await
    .unwrap();
    let user = fixture.user;
    let error = import(&fixture, user, &intent, &grant, SECRET).await;
    assert!(matches!(
        error,
        Err(ServerError::ServiceUnavailableReason(_))
    ));
    seed_upload(&fixture, second).await;
    let bound = drive(
        WriteImportOperation::new(&key, second, binding.clone()),
        context.as_ref(),
    )
    .await;
    assert_eq!(bound, Ok(first));
}

#[tokio::test]
async fn other_node_refused() {
    // Another node of the realm with a bucket of the same name stores and imports nothing.
    let fixture = fixture(true).await;
    let mut payload = intent(&fixture, fixture.user).payload;
    payload.destination.node_id = iroh::SecretKey::from_bytes(&[44; 32]).public();
    let elsewhere = Signed::sign(payload, fixture.state.node_capabilities()).unwrap();
    let grant_elsewhere = grant(&elsewhere, BODY);
    let other = |error: Option<&ServerError>| {
        matches!(
            error,
            Some(ServerError::Refused(
                StatusCode::CONFLICT,
                "import_other_node",
                _
            ))
        )
    };
    let pushed = push(&fixture, &elsewhere, &grant_elsewhere).await;
    let pushed = pushed.as_ref().err();
    assert!(other(pushed), "{pushed:?}");
    let key = import_key(&grant_elsewhere.payload, &elsewhere.payload.destination).unwrap();
    let context = fixture.state.get_ctx();
    let bound = drive(
        BoundUploadOperation::new(fixture.user, &key),
        context.as_ref(),
    );
    assert_eq!(bound.await, Ok(None), "no upload was bound");
    let user = fixture.user;
    let imported = import(&fixture, user, &elsewhere, &grant_elsewhere, SECRET).await;
    let imported = imported.as_ref().err();
    assert!(other(imported), "{imported:?}");

    // The node the intent names accepts the same push.
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    assert!(push(&fixture, &intent, &grant).await.is_ok());
}

#[tokio::test]
async fn import_needs_principal() {
    let fixture = fixture(false).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    let other = UserId::local(Ulid::generate(), fixture.state.get_realm_id());
    let error = import(&fixture, other, &intent, &grant, SECRET)
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Forbidden));
    let wrong = import(&fixture, fixture.user, &intent, &grant, [9; SECRET_LEN]).await;
    assert!(matches!(
        wrong,
        Err(ServerError::Refused(_, "transfer_rejected", _))
    ));
}

#[tokio::test]
async fn losing_spool_discarded() {
    // A transfer that loses the binding race gets the winner and its own spool expires.
    let fixture = fixture(false).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let (first, second) = (Ulid::generate(), Ulid::generate());
    seed_upload(&fixture, first).await;
    seed_upload(&fixture, second).await;
    let context = fixture.state.get_ctx();
    let binding = ImportRecord {
        intent: intent.clone(),
        grant: grant.clone(),
        confirmed: false,
    };
    drive(
        WriteImportOperation::new(&key, first, binding.clone()),
        context.as_ref(),
    )
    .await
    .unwrap();
    let losing = aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(second),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap()
    .unwrap();
    let bound = bind_upload(&fixture.state, &intent, &grant, &key, &losing)
        .await
        .unwrap();
    assert_eq!(bound.upload_id, first);
    let discarded = aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(second),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap()
    .unwrap();
    assert_eq!(discarded.expires_at_ms, 0);
}

#[tokio::test]
async fn mismatched_spool_discarded() {
    // A transfer that sent another artifact than its grant names leaves no file behind.
    let fixture = fixture(false).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, b"another artifact");
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let upload = Ulid::generate();
    seed_upload(&fixture, upload).await;
    let context = fixture.state.get_ctx();
    let read = || drive(ReadUploadOperation::new(upload), context.as_ref());
    let sent = read().await.unwrap().unwrap();
    let refused = bind_upload(&fixture.state, &intent, &grant, &key, &sent).await;
    assert!(matches!(
        refused,
        Err(ServerError::Refused(_, "artifact_mismatch", _))
    ));
    assert_eq!(read().await.unwrap().unwrap().expires_at_ms, 0);
}

#[test]
fn broken_pull_reported() {
    let code = |error: BlobError| match pull_failed(CreateRoCrateError::Blob(error)) {
        ServerError::Refused(StatusCode::BAD_GATEWAY, code, _) => Some(code),
        _ => None,
    };
    let broken = BlobError::StreamFailed("connection closed".into());
    assert_eq!(code(broken), Some("pull_unreachable"));
    let longer = BlobError::SizeLimitExceeded { limit: 4 };
    assert_eq!(code(longer), Some("artifact_mismatch"));
    assert_eq!(code(BlobError::HandleMissing), None);
}

#[tokio::test]
async fn conflicting_winner_refused() {
    // A racing winner of another transfer is never reused; the loser gets a 409.
    let fixture = fixture(false).await;
    let intent = intent(&fixture, fixture.user);
    let other = grant(&intent, b"another artifact");
    let grant = grant(&intent, BODY);
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let (first, second) = (Ulid::generate(), Ulid::generate());
    seed_upload(&fixture, first).await;
    seed_upload(&fixture, second).await;
    let context = fixture.state.get_ctx();
    let winner = ImportRecord {
        intent: intent.clone(),
        grant: other,
        confirmed: false,
    };
    drive(
        WriteImportOperation::new(&key, first, winner.clone()),
        context.as_ref(),
    )
    .await
    .unwrap();
    let losing = aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(second),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap()
    .unwrap();
    let refused = bind_upload(&fixture.state, &intent, &grant, &key, &losing).await;
    let status = axum::response::IntoResponse::into_response(refused.unwrap_err()).status();
    assert_eq!(status, StatusCode::CONFLICT);
    let discarded = aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(second),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap()
    .unwrap();
    assert_eq!(discarded.expires_at_ms, 0);
}

#[tokio::test]
async fn retry_keeps_plan() {
    // A federation-bound import retried from another session is the same job, not a conflict.
    let fixture = fixture(false).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let binding = ImportRecord {
        intent: intent.clone(),
        grant: grant.clone(),
        confirmed: false,
    };
    let upload_id = Ulid::generate();
    seed_upload(&fixture, upload_id).await;
    let context = fixture.state.get_ctx();
    drive(
        WriteImportOperation::new(&key, upload_id, binding.clone()),
        context.as_ref(),
    )
    .await
    .unwrap();
    let first = submit(&fixture, upload_id, &key, "first").await.unwrap();
    let second = submit(&fixture, upload_id, &key, "second").await.unwrap();
    assert!(first.created && !second.created);
    assert_eq!(first.job_id, second.job_id);
}

#[tokio::test]
async fn push_after_import() {
    // A push repeated after the import used its upload names that upload again, so the import
    // key returns the same job instead of a 404 or a second job.
    let fixture = fixture(true).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let first = push(&fixture, &intent, &grant).await.unwrap();
    let upload_id = Ulid::from_string(&first.upload_id).unwrap();
    let job = submit(&fixture, upload_id, &key, "first").await.unwrap();
    // The import job claims the upload and deletes it when it ends.
    let job_id = JobId::from_str(&job.job_id).unwrap();
    let now = unix_timestamp_millis();
    aruna_runner::driver::drive_retry(
        || {
            aruna_ops_work::jobs::import::upload::ClaimUploadOperation::new(
                upload_id,
                fixture.user,
                job_id,
                now,
            )
        },
        &fixture.state.get_ctx(),
        &upload_id.to_bytes(),
    )
    .await
    .unwrap();
    aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::DeleteUploadOperation::new(upload_id, job_id),
        &fixture.state.get_ctx(),
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    let again = push(&fixture, &intent, &grant).await.unwrap();
    assert_eq!(again.upload_id, first.upload_id);
    let retry = submit(&fixture, upload_id, &key, "second").await.unwrap();
    assert!(job.created && !retry.created);
    assert_eq!(retry.job_id, job.job_id);
}

#[tokio::test]
async fn push_replaces_expired() {
    // A bound upload that expired unused, swept or not, gives way to a new push of the same
    // transfer, and the import key then starts an import of the new upload.
    let fixture = fixture(true).await;
    let intent = intent(&fixture, fixture.user);
    let grant = grant(&intent, BODY);
    let key = import_key(&grant.payload, &intent.payload.destination).unwrap();
    let context = fixture.state.get_ctx();
    let first = push(&fixture, &intent, &grant).await.unwrap();
    let first_id = Ulid::from_string(&first.upload_id).unwrap();
    let mut record = aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::ReadUploadOperation::new(first_id),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap()
    .unwrap();
    record.expires_at_ms = 0;
    let storage = &context.storage_handle;
    aruna_runner::driver::drive(
        aruna_ops_work::jobs::import::upload_store::WriteUploadOperation::new(record.clone()),
        &context,
    )
    .await
    .map_err(|error| error.0)
    .unwrap();
    let second = push(&fixture, &intent, &grant).await.unwrap();
    let second_id = Ulid::from_string(&second.upload_id).unwrap();
    assert_ne!(second_id, first_id);
    let bound = drive(
        BoundUploadOperation::new(fixture.user, &key),
        context.as_ref(),
    )
    .await;
    assert_eq!(bound, Ok(Some(second_id)));
    // The sweep removes the second upload unused as well.
    let swept = storage
        .send_storage_effect(StorageEffect::Delete {
            key_space: ROCRATE_UPLOAD_KEYSPACE,
            key: second_id.to_bytes().to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        swept,
        aruna_core::events::Event::Storage(aruna_core::events::StorageEvent::DeleteResult { .. })
    ));
    let third = push(&fixture, &intent, &grant).await.unwrap();
    let third_id = Ulid::from_string(&third.upload_id).unwrap();
    assert!(third_id != first_id && third_id != second_id);
    let job = submit(&fixture, third_id, &key, "first").await.unwrap();
    assert!(job.created);
}
