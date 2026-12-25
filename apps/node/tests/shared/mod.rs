//! Shared test harness: spawns seed and joiner nodes and builds tokens, groups and S3 clients.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![allow(dead_code)]

pub(crate) mod oidc;

use aruna::bootstrap::{
    fetch_core_documents, prepare_core_documents, publish_core_documents, realm_bootstrap_exists,
    wait_for_placement,
};
use aruna::inbound::{IncomingFixture, initialize_incoming_fixture};
use aruna::startup::resources::{resolve_settings, sync_runtime};
use aruna::tasks::incoming::restore::{install_task_queues, start_task_queues};
use aruna::tasks::runner::{recover_stale_jobs, shutdown_jobs};
use aruna_api::cors::CorsConfig;
use aruna_api::monitoring::{MonitoringState, Readiness, serve_ops};
use aruna_api::routes::access::credentials::{
    CreatePathRestriction, CreateS3Request, CreateS3Response,
};
use aruna_api::routes::access::groups::{
    CreateGroupRequest, CreateGroupResponse, GroupInfoResponse,
};
use aruna_api::s3::server::{S3Server, S3ServerHandle, S3Settings};
use aruna_api::server::state::ServerState;
use aruna_api::server::{Server, ServerConfig};
use aruna_blob::blob::BlobHandler;
use aruna_blob::blob::registry::BackendRegistry;
use aruna_clock::testing::poll_until;
use aruna_compute::registry::ExecutorRegistry;
use aruna_config::Config;
use aruna_config::identity::{mark_onboarding_phase, mark_state_complete};
use aruna_config::settings::read_settings_from;
use aruna_core::egress::EgressPolicy;
use aruna_core::handle::Handle;
use aruna_core::keys::generate_signing_key;
use aruna_core::listener::S3ServerTimeouts;
use aruna_core::metrics::NodeMetrics;
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::onboarding::{
    CreateSecretRequest, CreateSecretResponse, OnboardingMode, OnboardingPhase,
};
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, PathRestriction, TokenClaims};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{
    Backend, BackendConfig, BlobTimeoutConfig, ManagedCopyQuarantine, UserAccess,
};
use aruna_core::structs::storage::node_info::NodeUrls;
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::user::id::UserId;
use aruna_ops_data::s3::access::get::GetAccessOperation;
use aruna_ops_data::vfs::recovery::ColdStartOperation;
use aruna_ops_identity::auth::create_token::{CreateTokenConfig, CreateTokenOperation};
use aruna_ops_identity::placement::policy::reconcile::{SubjectSyncOperation, SubjectTrigger};
use aruna_ops_identity::placement::policy::subject::SubjectScanMode;
use aruna_ops_identity::realm::announce_presence::{
    AnnouncePresenceConfig, AnnouncePresenceOperation,
};
use aruna_ops_identity::realm::claim_admin::{ClaimInitialInput, ClaimInitialOperation};
use aruna_ops_identity::realm::create_realm::{CreateRealmConfig, CreateRealmOperation};
use aruna_ops_identity::realm::get_nodes::GetNodesOperation;
use aruna_ops_work::node::info::flows::SeedInfoOperation;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::node_facts;
use aruna_runner::driver::{DriverContext, drive};
use aruna_scheduler::TaskHandle;
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::worker::FjallStorage;
use aruna_vfs::{VfsConfig, VfsHandle};
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use reqwest::StatusCode;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout as time_limit;
use ulid::Ulid;

pub(crate) type TestResult<T> = Result<T, Box<dyn std::error::Error>>;
pub(crate) const AWS_REGION: &str = "eu-central-1";
pub(crate) const WAIT_CAP: Duration = Duration::from_secs(300);
const CONDITION_CAP: Duration = Duration::from_secs(30);
/// Deadlock cap for one shutdown phase: far above any honest shutdown, so a
/// stuck child is reported by name instead of hanging until the job timeout.
const SHUTDOWN_CAP: Duration = Duration::from_secs(120);
/// Generous S3 listener deadlines: a loaded or instrumented run must not have
/// its bodies cancelled for slowness, only for a genuine stall.
const TEST_S3_TIMEOUTS: S3ServerTimeouts = S3ServerTimeouts {
    initial_request: Duration::from_secs(120),
    connection_idle: Duration::from_secs(300),
    stream_lifetime: Duration::from_secs(60 * 60),
};

#[allow(dead_code)]
#[derive(Clone)]
pub(crate) struct S3Endpoint {
    pub(crate) endpoint_url: String,
    pub(crate) host: String,
}

#[derive(Clone)]
pub(crate) struct S3Credentials {
    pub(crate) access_key_id: String,
    pub(crate) access_secret: String,
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NodeServiceMode {
    Minimal,
    Full,
}

#[derive(Clone, Debug)]
struct FullStorageConfig {
    metadata_storage_path: String,
    blob_root: String,
    blob_bucket_prefix: Option<String>,
    blob_bucket_size: Option<u64>,
    blob_multipart_bucket: Option<String>,
    blob_timeouts: BlobTimeoutConfig,
}

impl FullStorageConfig {
    fn for_root(root: &Path) -> Self {
        Self {
            metadata_storage_path: root.join("craqle").display().to_string(),
            blob_root: root.join("blobstore").display().to_string(),
            blob_bucket_prefix: None,
            blob_bucket_size: Some(100_000),
            blob_multipart_bucket: Some("uploaded-parts".to_string()),
            blob_timeouts: BlobTimeoutConfig::default(),
        }
    }

    fn from_config(config: &Config) -> Self {
        Self {
            metadata_storage_path: config.metadata_storage_path.clone(),
            blob_root: config.blob_root.clone(),
            blob_bucket_prefix: config.blob_bucket_prefix.clone(),
            blob_bucket_size: config.blob_bucket_size,
            blob_multipart_bucket: config.blob_multipart_bucket.clone(),
            blob_timeouts: config.blob_timeout_config(),
        }
    }

    fn blob_backend_config(&self) -> BackendConfig {
        BackendConfig {
            backend_type: Backend::FileSystem,
            root: self.blob_root.clone(),
            service_config: HashMap::new(),
            bucket_prefix: self.blob_bucket_prefix.clone(),
            max_bucket_size: self.blob_bucket_size,
            multipart_bucket: self.blob_multipart_bucket.clone(),
            timeouts: self.blob_timeouts,
        }
    }

    fn ensure_directories(&self) -> TestResult<()> {
        std::fs::create_dir_all(PathBuf::from(&self.metadata_storage_path))?;
        std::fs::create_dir_all(PathBuf::from(&self.blob_root))?;
        Ok(())
    }
}

#[allow(dead_code)]
pub(crate) struct SeedNode {
    _temp_dir: Option<TempDir>,
    pub(crate) net: NetHandle,
    pub(crate) context: Arc<DriverContext>,
    pub(crate) realm_id: RealmId,
    pub(crate) user_id: UserId,
    pub(crate) capabilities: NodeCapabilities,
    pub(crate) base_url: String,
    pub(crate) ops_url: String,
    pub(crate) readiness: Readiness,
    pub(crate) s3: Option<S3Endpoint>,
    /// The file server stage folder of a seed from `spawn_vfs_seed`.
    pub(crate) vfs_stage: Option<PathBuf>,
    /// The REST server state, for node work a test runs directly.
    pub(crate) api: Arc<ServerState>,
    server_task: JoinHandle<()>,
    s3_task: Option<S3ServerHandle>,
    ops_task: JoinHandle<()>,
    /// Keeps the test inbound handler installed while the node lives.
    _incoming: Option<IncomingFixture>,
    /// The loopback listener and credentials of this node's query workers.
    query: Option<QueryWorkers>,
    pub(crate) jobs_runtime: Arc<aruna_runner::jobs::runtime::JobsRuntime>,
    workflow: Option<Arc<aruna_workflow::WorkflowRuntime>>,
    shutdown: aruna_scheduler::shutdown::Shutdown,
}

/// The query workers of a test node: the real `aruna` binary re-executed as `query-worker`.
#[allow(dead_code)]
pub(crate) struct QueryWorkers {
    pub(crate) keys: aruna_api::s3::query_keys::QueryKeys,
    pub(crate) endpoint: S3Endpoint,
    handle: S3ServerHandle,
    _spill: TempDir,
}

/// Binds the loopback S3 listener of query workers and their supervisor.
#[cfg(feature = "query")]
async fn spawn_query_workers(
    context: Arc<DriverContext>,
    realm_id: RealmId,
    node_id: iroh::PublicKey,
) -> TestResult<(Arc<dyn aruna_core::query::QueryRunner>, QueryWorkers)> {
    let keys = aruna_api::s3::query_keys::QueryKeys::default();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let encryption_key = context
        .net_handle
        .as_ref()
        .map(|net| net.credential_encryption_key())
        .unwrap_or_else(aruna_core::credential_encryption::CredentialEncryptionKey::random);
    let server = S3Server::new(
        address.to_string().as_str(),
        "localhost",
        context,
        S3Settings {
            realm_id,
            node_id,
            encryption_key,
            rocrate_limits: Default::default(),
            cors: test_cors_config(),
        },
        Arc::new(NodeMetrics::new()),
    )
    .await?
    .with_query_keys(keys.clone(), true)?;
    let (_, handle) =
        server.run_with_listener(listener, tokio_util::sync::CancellationToken::new())?;
    let endpoint = format!("http://{address}");
    let spill = tempfile::tempdir()?;
    let config = aruna_query::supervisor::SupervisorConfig::server(
        std::path::PathBuf::from(env!("CARGO_BIN_EXE_aruna")),
        endpoint.clone(),
        spill.path().join("spill"),
    );
    let registrar = Arc::new(keys.clone());
    let runner = Arc::new(aruna_query::supervisor::QuerySupervisor::new(
        config, registrar,
    ));
    let workers = QueryWorkers {
        keys,
        endpoint: S3Endpoint {
            endpoint_url: endpoint,
            host: address.to_string(),
        },
        handle,
        _spill: spill,
    };
    Ok((runner, workers))
}

impl SeedNode {
    /// This node's query workers; absent without the `query` feature.
    #[allow(dead_code)]
    pub(crate) fn query(&self) -> TestResult<&QueryWorkers> {
        Ok(self
            .query
            .as_ref()
            .ok_or("the node runs no query workers")?)
    }

    pub(crate) async fn shutdown(self) {
        stop_timers(self.context.as_ref()).await;
        self.server_task.abort();
        self.ops_task.abort();
        if let Some(s3_task) = &self.s3_task {
            s3_task.abort();
        }
        let _ = self.server_task.await;
        let _ = self.ops_task.await;
        if let Some(s3_task) = self.s3_task {
            s3_task.wait().await;
        }
        if let Some(query) = self.query {
            query.handle.abort();
            query.handle.wait().await;
        }
        hang_cap("seed net shutdown", self.net.shutdown()).await;
    }

    /// Runs the node's ordered shutdown: ingress, tasks, jobs, workflow coordinators, net, stores.
    #[allow(dead_code)]
    pub(crate) async fn clean_shutdown(self) {
        self.shutdown.trigger();
        self.server_task.abort();
        self.ops_task.abort();
        if let Some(s3_task) = &self.s3_task {
            s3_task.abort();
        }
        let _ = self.server_task.await;
        let _ = self.ops_task.await;
        if let Some(s3_task) = self.s3_task {
            s3_task.wait().await;
        }
        if let Some(query) = self.query {
            query.handle.abort();
            query.handle.wait().await;
        }
        if let Some(task_handle) = self.context.task_handle.as_ref() {
            task_handle.close_admission();
            hang_cap("task drain", task_handle.shutdown(Duration::from_secs(5))).await;
        }
        self.jobs_runtime.close_admission();
        self.shutdown.close_admission();
        hang_cap(
            "jobs drain",
            shutdown_jobs(
                &self.jobs_runtime,
                self.context.as_ref(),
                Duration::from_secs(5),
            ),
        )
        .await;
        if let Some(workflow) = self.workflow {
            hang_cap("workflow shutdown", workflow.shutdown()).await;
        }
        let _ = self.shutdown.drain(Duration::from_secs(5)).await;
        hang_cap("seed net shutdown", self.net.shutdown()).await;
        if let Some(graph) = self.context.graph_handle.as_ref() {
            let _ = graph.flush_persistence().await;
        }
        if let Some(blob) = self.context.blob_handle.as_ref() {
            blob.close_writes();
            let _ = blob.drain_writes(Duration::from_secs(5)).await;
        }
        self.context.storage_handle.close_writes();
        let _ = self
            .context
            .storage_handle
            .drain_accepted(Duration::from_secs(5))
            .await;
        let _ = self.context.storage_handle.sync_all().await;
    }
}

#[allow(dead_code)]
pub(crate) struct JoinerNode {
    _temp_dir: TempDir,
    pub(crate) net: NetHandle,
    pub(crate) context: Arc<DriverContext>,
    pub(crate) config: Config,
    pub(crate) base_url: String,
    pub(crate) s3: Option<S3Endpoint>,
    server_task: JoinHandle<()>,
    s3_task: Option<S3ServerHandle>,
    /// Keeps the test inbound handler installed while the node lives.
    _incoming: Option<IncomingFixture>,
}

impl JoinerNode {
    pub(crate) async fn shutdown(self) {
        stop_timers(self.context.as_ref()).await;
        self.server_task.abort();
        if let Some(s3_task) = &self.s3_task {
            s3_task.abort();
        }
        let _ = self.server_task.await;
        if let Some(s3_task) = self.s3_task {
            s3_task.wait().await;
        }
        hang_cap("joiner net shutdown", self.net.shutdown()).await;
    }
}

/// Stops the node's timer runtime before its network, so no refresh timer
/// outlives the node it announces for.
async fn stop_timers(context: &DriverContext) {
    if let Some(task_handle) = &context.task_handle {
        hang_cap("task shutdown", task_handle.shutdown(Duration::ZERO)).await;
    }
}

/// Bounds one shutdown phase and names it on elapse; this detects a deadlock,
/// it is not a deadline for a slow machine.
async fn hang_cap<F, T>(phase: &str, op: F) -> T
where
    F: Future<Output = T>,
{
    match time_limit(SHUTDOWN_CAP, op).await {
        Ok(value) => value,
        Err(_) => panic!("shutdown phase `{phase}` did not finish within {SHUTDOWN_CAP:?}"),
    }
}

/// Shuts both nodes down at once: a test that owns both should not pay two
/// sequential network shutdowns.
pub(crate) async fn shutdown_pair(joiner: JoinerNode, seed: SeedNode) {
    tokio::join!(joiner.shutdown(), seed.shutdown());
}

/// Asks `condition` until it holds, each ask capped at `CONDITION_CAP`, through the shared
/// bounded poll; fails once `timeout` has passed.
pub(crate) async fn wait_until<F, Fut>(
    description: &str,
    timeout: Duration,
    mut condition: F,
) -> TestResult<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let cap = timeout.min(CONDITION_CAP);
    let held = poll_until(timeout, || {
        let ask = condition();
        async move {
            time_limit(cap, ask)
                .await
                .is_ok_and(|ready| ready)
                .then_some(())
        }
    })
    .await;
    match held {
        Some(()) => Ok(()),
        None => Err(std::io::Error::other(format!("timed out waiting for {description}")).into()),
    }
}

pub(crate) async fn wait_realm_nodes(
    contexts: &[&DriverContext],
    realm_id: &RealmId,
    expected: usize,
) -> TestResult<()> {
    wait_until("realm node convergence", WAIT_CAP, || async {
        for context in contexts {
            match drive(GetNodesOperation::new(*realm_id), context).await {
                Ok(nodes) if nodes.len() == expected => {}
                _ => return false,
            }
        }
        true
    })
    .await
}

pub(crate) async fn create_bearer_token(
    context: &DriverContext,
    user_id: UserId,
    realm_id: RealmId,
    node_capabilities: NodeCapabilities,
) -> TestResult<String> {
    Ok(drive(
        CreateTokenOperation::new(CreateTokenConfig {
            time: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_secs(),
            expiry: None,
            user_id,
            realm_id,
            node_capabilities,

            session: None,
            restrictions: None,
        })?,
        context,
    )
    .await?
    .expose()
    .to_string())
}

/// Stores the user row registration writes; grants wait while a recipient has none.
pub(crate) async fn add_user(context: &DriverContext, user_id: UserId) -> TestResult<()> {
    let user = aruna_core::structs::identity::user::User {
        user_id,
        name: "user".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: Default::default(),
    };
    let row = (
        aruna_core::keyspaces::USER_KEYSPACE,
        user_id.to_bytes().into(),
        postcard::to_allocvec(&user)?.into(),
    );
    let write = aruna_core::effects::StorageEffect::BatchWrite {
        writes: vec![row],
        txn_id: None,
    };
    match context.storage_handle.send_storage_effect(write).await {
        aruna_core::events::Event::Storage(
            aruna_core::events::StorageEvent::BatchWriteResult { .. },
        ) => Ok(()),
        other => Err(format!("user row not written: {other:?}").into()),
    }
}

pub(crate) fn sign_scoped_token(
    seed: &SeedNode,
    user_id: UserId,
    path_restrictions: Vec<PathRestriction>,
) -> TestResult<String> {
    sign_token(seed, user_id, Some(path_restrictions), 600)
}

/// Signs a bearer token that expires `lifetime_secs` after now.
pub(crate) fn sign_token(
    seed: &SeedNode,
    user_id: UserId,
    restrictions: Option<Vec<PathRestriction>>,
    lifetime_secs: u64,
) -> TestResult<String> {
    let now = chrono::Utc::now().timestamp() as u64;
    let claims = TokenClaims {
        sub: user_id.to_string(),
        iss: seed.realm_id.to_string(),
        iat: now,
        exp: now + lifetime_secs,
        jti: Ulid::generate().to_string(),
        sid: None,
        session_kind: None,
        restrictions,
        issuer_pubkey: None,
        delegation_signature: None,
        name: None,
        via: None,
        auth_time: None,
    };
    let NodeCapabilities::Management {
        realm_encoding_key, ..
    } = &seed.capabilities
    else {
        return Err(std::io::Error::other("seed node must use management capabilities").into());
    };

    Ok(encode(
        &Header::new(Algorithm::EdDSA),
        &claims,
        &EncodingKey::from_ed_pem(realm_encoding_key)?,
    )?)
}

pub(crate) async fn get_user_access(
    context: &DriverContext,
    access_key_id: &str,
) -> TestResult<UserAccess> {
    let access = drive(GetAccessOperation::new(access_key_id.to_string()), context).await?;

    Ok(access)
}

pub(crate) async fn create_group_http(
    base_url: &str,
    bearer_token: &str,
    name: &str,
) -> TestResult<CreateGroupResponse> {
    // One request must succeed: the operation retries storage conflicts itself.
    let response = reqwest::Client::new()
        .post(format!("{base_url}/api/v1/access/groups"))
        .bearer_auth(bearer_token)
        .json(&CreateGroupRequest {
            name: name.to_string(),
        })
        .send()
        .await?;
    if response.status() != StatusCode::CREATED {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(std::io::Error::other(format!(
            "unexpected create group status: {status} body={body}"
        ))
        .into());
    }
    Ok(response.json().await?)
}

pub(crate) async fn get_group_http(
    base_url: &str,
    bearer_token: &str,
    group_id: &str,
) -> TestResult<GroupInfoResponse> {
    let response = reqwest::Client::new()
        .get(format!("{base_url}/api/v1/access/groups/{group_id}"))
        .bearer_auth(bearer_token)
        .send()
        .await?;

    if response.status() != StatusCode::OK {
        return Err(std::io::Error::other(format!(
            "unexpected get group status: {}",
            response.status()
        ))
        .into());
    }

    Ok(response.json().await?)
}

pub(crate) async fn wait_group_http(
    base_url: &str,
    bearer_token: &str,
    group_id: &str,
) -> TestResult<GroupInfoResponse> {
    wait_until("group visibility over REST", WAIT_CAP, || async {
        get_group_http(base_url, bearer_token, group_id)
            .await
            .is_ok()
    })
    .await?;

    get_group_http(base_url, bearer_token, group_id).await
}

/// Waits until the caller's membership reached the node; the group itself syncs first.
pub(crate) async fn wait_group_member(
    base_url: &str,
    bearer_token: &str,
    group_id: &str,
) -> TestResult<()> {
    wait_until("group membership over REST", WAIT_CAP, || async {
        get_group_http(base_url, bearer_token, group_id)
            .await
            .is_ok_and(|group| group.dataset_location.is_some())
    })
    .await
}

pub(crate) async fn create_s3_credentials(
    base_url: &str,
    bearer_token: &str,
    group_id: &str,
) -> TestResult<S3Credentials> {
    create_restricted_credentials(base_url, bearer_token, group_id, None).await
}

pub(crate) async fn create_restricted_credentials(
    base_url: &str,
    bearer_token: &str,
    group_id: &str,
    path_restrictions: Option<Vec<CreatePathRestriction>>,
) -> TestResult<S3Credentials> {
    wait_group_http(base_url, bearer_token, group_id).await?;
    request_credentials(base_url, bearer_token, group_id, path_restrictions).await
}

/// Creates a service account of the group and makes it a member with the group's `user` role.
pub(crate) async fn create_account(
    base_url: &str,
    token: &str,
    group_id: &str,
) -> TestResult<String> {
    let client = reqwest::Client::new();
    let response = client
        .post(format!(
            "{base_url}/api/v1/access/groups/{group_id}/service-accounts"
        ))
        .bearer_auth(token)
        .json(&serde_json::json!({ "name": "eLabFTW" }))
        .send()
        .await?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        let message = format!("unexpected create account status: {status} body={body}");
        return Err(std::io::Error::other(message).into());
    }
    let created: serde_json::Value = response.json().await?;
    let account = created["id"].as_str().ok_or("no account id")?.to_string();
    client
        .post(format!(
            "{base_url}/api/v1/access/groups/{group_id}/members"
        ))
        .bearer_auth(token)
        .json(&serde_json::json!({ "user_id": account }))
        .send()
        .await?
        .error_for_status()?;
    Ok(account)
}

pub(crate) async fn issue(
    base_url: &str,
    token: &str,
    group_id: &str,
    account: &str,
    body: &serde_json::Value,
) -> TestResult<reqwest::Response> {
    Ok(reqwest::Client::new()
        .post(format!(
            "{base_url}/api/v1/access/groups/{group_id}/service-accounts/{account}/credentials"
        ))
        .bearer_auth(token)
        .json(body)
        .send()
        .await?)
}

pub(crate) fn as_credentials(created: CreateS3Response) -> S3Credentials {
    S3Credentials {
        access_key_id: created.access_key_id,
        access_secret: created.access_secret,
    }
}

/// Requests credentials without the group wait, for path-restricted tokens the group route refuses.
pub(crate) async fn request_credentials(
    base_url: &str,
    bearer_token: &str,
    group_id: &str,
    path_restrictions: Option<Vec<CreatePathRestriction>>,
) -> TestResult<S3Credentials> {
    let (client, path_restrictions) = (&reqwest::Client::new(), &path_restrictions);
    let answered = poll_until(WAIT_CAP, move || async move {
        let sent = client
            .post(format!("{base_url}/api/v1/access/credentials"))
            .bearer_auth(bearer_token)
            .json(&CreateS3Request {
                group_id: group_id.to_string(),
                expires_in_seconds: Some(600),
                path_restrictions: path_restrictions.clone(),
                encrypted_buckets: None,
                token_public_key: None,
            })
            .send()
            .await;
        match sent {
            Ok(response) if response.status() == StatusCode::SERVICE_UNAVAILABLE => None,
            sent => Some(sent),
        }
    })
    .await;
    let Some(response) = answered else {
        return Err(std::io::Error::other("create credentials stayed unavailable").into());
    };
    let response = response?;
    if response.status() == StatusCode::CREATED {
        let response: CreateS3Response = response.json().await?;
        return Ok(S3Credentials {
            access_key_id: response.access_key_id,
            access_secret: response.access_secret,
        });
    }
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    Err(std::io::Error::other(format!(
        "unexpected create credentials status: {} body={}",
        status, body
    ))
    .into())
}

#[allow(dead_code)]
pub(crate) async fn revoke_s3_credentials(
    base_url: &str,
    bearer_token: &str,
    access_key_id: &str,
) -> TestResult<()> {
    let response = reqwest::Client::new()
        .delete(format!(
            "{base_url}/api/v1/access/credentials/{access_key_id}"
        ))
        .bearer_auth(bearer_token)
        .send()
        .await?;
    if response.status() != StatusCode::NO_CONTENT {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(std::io::Error::other(format!(
            "unexpected revoke status: {status} body={body}"
        ))
        .into());
    }
    Ok(())
}

pub(crate) fn s3_client(endpoint: &S3Endpoint, credentials: &S3Credentials) -> S3Client {
    s3_client_retries(endpoint, credentials, true)
}

/// Builds a client with SDK retries disabled so deterministic rejections (for
/// example a 501 for unsupported SSE) surface immediately instead of retrying.
#[allow(dead_code)]
pub(crate) fn s3_client_once(endpoint: &S3Endpoint, credentials: &S3Credentials) -> S3Client {
    s3_client_retries(endpoint, credentials, false)
}

fn s3_client_retries(
    endpoint: &S3Endpoint,
    credentials: &S3Credentials,
    retries: bool,
) -> S3Client {
    let credentials = Credentials::new(
        credentials.access_key_id.clone(),
        credentials.access_secret.clone(),
        None,
        None,
        "aruna-e2e-test",
    );
    let mut builder = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(AWS_REGION))
        .credentials_provider(credentials)
        .endpoint_url(endpoint.endpoint_url.clone())
        .force_path_style(true);
    if !retries {
        builder = builder.retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled());
    }
    S3Client::from_conf(builder.build())
}

pub(crate) fn bucket_arn(realm_id: &RealmId, node_id: iroh::PublicKey, bucket: &str) -> String {
    ArunaArn::s3_bucket(*realm_id, node_id, bucket.to_string())
        .expect("bucket arn should be valid")
        .to_string()
}

#[allow(dead_code)]
pub(crate) async fn spawn_seed_node() -> TestResult<SeedNode> {
    spawn_seed_mode(NodeServiceMode::Minimal, None).await
}

#[allow(dead_code)]
pub(crate) async fn spawn_complete_seed() -> TestResult<SeedNode> {
    spawn_seed_mode(NodeServiceMode::Full, None).await
}

/// A full node whose own runtime can launch and run executions: the registry is
/// bound before the node info document is seeded, so the document advertises the
/// backend a launch is admitted against.
#[allow(dead_code)]
pub(crate) async fn spawn_compute_seed(compute: Arc<ExecutorRegistry>) -> TestResult<SeedNode> {
    spawn_seed_mode(NodeServiceMode::Full, Some(compute)).await
}

/// A full seed in `root` with fixed keys; `reopen` starts it again on the state a process left.
#[allow(dead_code)]
pub(crate) async fn spawn_fixed_seed(root: &Path, reopen: bool) -> TestResult<SeedNode> {
    spawn_seed_at(
        NodeServiceMode::Full,
        None,
        None,
        Some((root, reopen)),
        None,
        false,
    )
    .await
}

/// A full fixed-key compute seed in `root`; `reopen` recovers stale jobs before admitting work.
#[allow(dead_code)]
pub(crate) async fn spawn_fixed_compute(
    root: &Path,
    reopen: bool,
    compute: Arc<ExecutorRegistry>,
    workflow: Option<Arc<aruna_workflow::WorkflowRuntime>>,
) -> TestResult<SeedNode> {
    spawn_seed_at(
        NodeServiceMode::Full,
        Some(compute),
        workflow,
        Some((root, reopen)),
        None,
        false,
    )
    .await
}

/// Its node id starts with three zero bytes, so a random joiner sorts above it.
const LOW_SEED_KEY: [u8; 32] = {
    let mut key = [0; 32];
    key[0] = 165;
    key[24] = 183;
    key[25] = 8;
    key[26] = 13;
    key
};

/// A full seed whose node id sorts below a joiner's, so it keeps the database requests.
#[allow(dead_code)]
pub(crate) async fn spawn_low_seed() -> TestResult<SeedNode> {
    spawn_seed_at(
        NodeServiceMode::Full,
        None,
        None,
        None,
        Some(LOW_SEED_KEY),
        false,
    )
    .await
}

/// A full seed with file server state: a stage folder, its head observer and a cold start.
#[allow(dead_code)]
pub(crate) async fn spawn_vfs_seed() -> TestResult<SeedNode> {
    spawn_seed_at(NodeServiceMode::Full, None, None, None, None, true).await
}

pub(crate) async fn create_onboarding_secret(
    seed: &SeedNode,
    mode: OnboardingMode,
) -> TestResult<String> {
    let token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;

    let response = reqwest::Client::new()
        .post(format!(
            "{}/api/v1/access/onboarding/secrets",
            seed.base_url
        ))
        .bearer_auth(token)
        .json(&CreateSecretRequest {
            seed_url: seed.base_url.clone(),
            mode: mode.into(),
            expires_in_seconds: Some(600),
        })
        .send()
        .await?;
    if response.status() != StatusCode::CREATED {
        return Err(std::io::Error::other(format!(
            "unexpected onboarding secret status: {}",
            response.status()
        ))
        .into());
    }
    let response: CreateSecretResponse = response.json().await?;
    Ok(response.onboarding_secret)
}

#[allow(dead_code)]
pub(crate) async fn spawn_complete_joiner(
    seed: &SeedNode,
    onboarding_secret: String,
) -> TestResult<JoinerNode> {
    spawn_joiner_mode(seed, onboarding_secret, NodeServiceMode::Full, None).await
}

#[allow(dead_code)]
pub(crate) async fn spawn_joiner_node(
    seed: &SeedNode,
    onboarding_secret: String,
) -> TestResult<JoinerNode> {
    spawn_joiner_mode(seed, onboarding_secret, NodeServiceMode::Minimal, None).await
}

/// A full server joiner with the node key `net_key`, so its node id is known before it joins.
#[allow(dead_code)]
pub(crate) async fn spawn_keyed_joiner(
    seed: &SeedNode,
    onboarding_secret: String,
    net_key: [u8; 32],
) -> TestResult<JoinerNode> {
    spawn_joiner_mode(
        seed,
        onboarding_secret,
        NodeServiceMode::Full,
        Some(net_key),
    )
    .await
}

/// Stores a pending server identity with a chosen node key and a delegation the seed's realm key
/// signs. Startup then refreshes the enrollment with it, as after a restart during onboarding.
async fn store_pending_joiner(dir: &TempDir, seed: &SeedNode, net_key: [u8; 32]) -> TestResult<()> {
    use aruna_config::identity::IdentityStore;
    use aruna_core::structs::identity::node_state::{
        BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
    };
    use base64::Engine;
    use ed25519_dalek::Signer;
    use ed25519_dalek::pkcs8::EncodePrivateKey;
    use ed25519_dalek::pkcs8::spki::der::pem::LineEnding;

    let NodeCapabilities::Management {
        realm_signing_key, ..
    } = &seed.capabilities
    else {
        return Err(std::io::Error::other("the seed holds no realm key").into());
    };
    let issuer = generate_signing_key();
    let issuer_public =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(issuer.verifying_key().to_bytes());
    let state = PersistedNodeState {
        boot_origin: BootOrigin::Onboarded,
        status: PersistedNodeStatus::PendingOnboarding,
        realm_id: seed.realm_id,
        net_secret_key: net_key,
        onboarding_phase: Some(OnboardingPhase::Bootstrapped),
        onboarding_sync_ticket: None,
        identity: PersistedNodeIdentity::Server {
            private_key_pem: issuer.to_pkcs8_pem(LineEnding::default())?.to_string(),
            delegation_signature: realm_signing_key.sign(issuer_public.as_bytes()).to_string(),
        },
    };
    let path = dir
        .path()
        .to_str()
        .ok_or_else(|| std::io::Error::other("invalid temp path"))?;
    let storage = FjallStorage::open(path)?;
    IdentityStore::from_storage(storage.clone())
        .persist(&state)
        .await?;
    storage.close().await;
    Ok(())
}

async fn spawn_seed_mode(
    mode: NodeServiceMode,
    compute: Option<Arc<ExecutorRegistry>>,
) -> TestResult<SeedNode> {
    spawn_seed_at(mode, compute, None, None, None, false).await
}

async fn spawn_seed_at(
    mode: NodeServiceMode,
    compute: Option<Arc<ExecutorRegistry>>,
    workflow: Option<Arc<aruna_workflow::WorkflowRuntime>>,
    fixed: Option<(&Path, bool)>,
    net_key: Option<[u8; 32]>,
    vfs: bool,
) -> TestResult<SeedNode> {
    let temp_dir = fixed.is_none().then(tempfile::tempdir).transpose()?;
    let root = match (fixed, temp_dir.as_ref()) {
        (Some((root, _)), _) => root.to_path_buf(),
        (None, Some(temp_dir)) => temp_dir.path().to_path_buf(),
        (None, None) => return Err(std::io::Error::other("no seed root").into()),
    };
    let reopen = fixed.is_some_and(|(_, reopen)| reopen);
    let storage_path = root
        .to_str()
        .ok_or_else(|| std::io::Error::other("invalid temp path"))?;
    let storage = FjallStorage::open(storage_path)?;
    // A fixed seed keeps its realm, user, node and vault keys across processes.
    let realm_signing_key = match fixed {
        Some(_) => ed25519_dalek::SigningKey::from_bytes(&[11; 32]),
        None => generate_signing_key(),
    };
    let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
    let user = fixed.map_or_else(Ulid::generate, |_| Ulid::from_bytes([12; 16]));
    let user_id = UserId::new(user, realm_id);
    let net = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("valid bind addr"),
            secret_key: net_key
                .or(fixed.map(|_| [13; 32]))
                .map(|key| iroh::SecretKey::from_bytes(&key)),
            realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            sync_storage_path: fixed.map(|(root, _)| root.join("document-sync")),
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await?;
    let full_storage_config =
        (mode == NodeServiceMode::Full).then(|| FullStorageConfig::for_root(&root));
    let compute_enabled = compute.is_some();
    let vault = match fixed {
        Some(_) => NodeVaultKey::derive(&[13; 32]),
        None => NodeVaultKey::random(),
    };
    let vfs_stage = vfs.then(|| root.join("vfs-stage"));
    let defer_start = reopen && compute_enabled;
    let (context, incoming, jobs_runtime, shutdown, deferred_queues) = initialize_context(
        storage,
        net.clone(),
        full_storage_config.as_ref(),
        compute,
        vault,
        vfs_stage.clone(),
        defer_start,
    )
    .await?;

    if !reopen {
        drive(
            CreateRealmOperation::new(CreateRealmConfig {
                actor: Actor {
                    node_id: net.node_id(),
                    user_id,
                    realm_id,
                },
                realm_description: "Test Realm".to_string(),
                oidc_providers: Vec::new(),
                node_location: None,
                node_weight: None,
                node_labels: Default::default(),
            }),
            context.as_ref(),
        )
        .await?;
    }
    // Advertised executors need this node's placement subject, which main.rs
    // reconciles before it seeds the document.
    if compute_enabled {
        let mode = SubjectScanMode::Revalidate(ManagedCopyQuarantine::Rejoin);
        let sync = SubjectSyncOperation::new(
            realm_id,
            net.node_id(),
            SubjectTrigger::Reconcile(mode),
            aruna_clock::unix_timestamp_millis(),
        );
        drive(sync, context.as_ref())
            .await
            .map_err(std::io::Error::other)?;
    }
    let seed = SeedInfoOperation::new(
        realm_id,
        net.node_id(),
        NodeUrls {
            api: None,
            s3: None,
        },
        node_facts(context.as_ref()),
        false,
    );
    drive(seed, context.as_ref())
        .await
        .map_err(std::io::Error::other)?;
    let documents =
        prepare_core_documents(context.as_ref(), net.node_id(), realm_id, true, true).await?;
    publish_core_documents(context.as_ref(), net.node_id(), realm_id, true, documents).await?;
    // The single-node seed owns rank zero and creates shard geneses before writes.
    aruna_runner::driver::drive(
        aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation::new(
            realm_id,
            net.node_id(),
            true,
        ),
        &context,
    )
    .await
    .unwrap_or_else(|_| {
        aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome::storage_failure()
    });
    if !reopen {
        drive(
            ClaimInitialOperation::new(ClaimInitialInput {
                actor: Actor {
                    node_id: net.node_id(),
                    user_id,
                    realm_id,
                },
            }),
            context.as_ref(),
        )
        .await?;
    }
    announce_realm_presence(context.as_ref(), &realm_id, net.node_id()).await?;
    if let Some(queues) = deferred_queues {
        start_recovered(&jobs_runtime, &context, queues, &shutdown).await?;
    }

    let capabilities = NodeCapabilities::management_node(realm_signing_key)?;
    // The REST state and every later run reach the workers through the driver context.
    #[cfg(feature = "query")]
    let (context, query) = {
        let (runner, query) = spawn_query_workers(context.clone(), realm_id, net.node_id()).await?;
        let context = DriverContext {
            query_handle: Some(runner),
            ..context.as_ref().clone()
        };
        (Arc::new(context), Some(query))
    };
    #[cfg(not(feature = "query"))]
    let query = None;
    let (base_url, state, server_task) = rest_server(
        context.clone(),
        realm_id,
        net.node_id(),
        capabilities.clone(),
        jobs_runtime.clone(),
    )
    .await?;
    let metrics = state.metrics();
    let (s3, s3_task) = spawn_optional_s3(
        mode,
        context.clone(),
        realm_id,
        net.node_id(),
        metrics.clone(),
    )
    .await?;
    let (ops_url, readiness, ops_task) = spawn_ops_server(context.clone(), metrics).await?;

    Ok(SeedNode {
        _temp_dir: temp_dir,
        net,
        context,
        realm_id,
        user_id,
        capabilities,
        base_url,
        ops_url,
        readiness,
        s3,
        vfs_stage,
        server_task,
        s3_task,
        ops_task,
        _incoming: incoming,
        query,
        api: state,
        jobs_runtime,
        workflow,
        shutdown,
    })
}

async fn spawn_joiner_mode(
    seed: &SeedNode,
    onboarding_secret: String,
    mode: NodeServiceMode,
    net_key: Option<[u8; 32]>,
) -> TestResult<JoinerNode> {
    let joiner_dir = tempfile::tempdir()?;
    if let Some(net_key) = net_key {
        store_pending_joiner(&joiner_dir, seed, net_key).await?;
    }
    let (config, storage_handle) = load_env_config(&joiner_dir, onboarding_secret).await?;

    let joiner_net = NetHandle::new(
        NetConfig {
            bind_addr: config.p2p_addr,
            secret_key: Some(config.net_secret_key.clone()),
            realm_id: config.realm_id,
            peer_nodes: config.peer_nodes.clone(),
            peer_endpoints: config.peer_endpoints.clone(),
            temporary_bootstrap_active: config.temporary_bootstrap_active,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            max_uni_streams: config.max_uni_streams,
            max_bidi_streams: config.max_bidi_streams,
            sync_storage_path: Some(config.sync_storage_path.clone()),
            document_sync_runtime: Some(sync_runtime(config.document_sync_runtime)),
            fjall_persist_policy: config.fjall_persist_policy,
            extra_roots: config.extra_roots.clone(),
        },
        storage_handle.clone(),
    )
    .await?;
    let full_storage_config =
        (mode == NodeServiceMode::Full).then(|| FullStorageConfig::from_config(&config));
    let (joiner_context, joiner_incoming, ..) = initialize_context(
        storage_handle,
        joiner_net.clone(),
        full_storage_config.as_ref(),
        None,
        NodeVaultKey::random(),
        None,
        false,
    )
    .await?;
    seed.net.add_peer_addr(joiner_net.endpoint_addr()).await;
    announce_realm_presence(seed.context.as_ref(), &seed.realm_id, seed.net.node_id()).await?;

    fetch_core_documents(
        &joiner_context,
        &config.node_state,
        &config.realm_id,
        config.peer_endpoints.first().map(|endpoint| endpoint.id),
        config.onboarding_sync_timeout(),
    )
    .await?;
    assert!(realm_bootstrap_exists(joiner_context.as_ref(), &config.realm_id).await?);
    wait_for_placement(
        &joiner_context,
        config.realm_id,
        config.node_id,
        config.device_owner(),
        config.peer_endpoints.first().map(|endpoint| endpoint.id),
        config.onboarding_sync_timeout(),
    )
    .await?;
    mark_onboarding_phase(
        &joiner_context.storage_handle,
        &config.node_state,
        OnboardingPhase::CoreDocumentsFetched,
    )
    .await?;
    let seed = SeedInfoOperation::new(
        config.realm_id,
        config.node_id,
        NodeUrls {
            api: config.api_public_url.clone(),
            s3: config.s3_public_url.clone(),
        },
        node_facts(joiner_context.as_ref()),
        false,
    );
    drive(seed, joiner_context.as_ref())
        .await
        .map_err(std::io::Error::other)?;
    let documents = prepare_core_documents(
        joiner_context.as_ref(),
        config.node_id,
        config.realm_id,
        false,
        true,
    )
    .await?;
    publish_core_documents(
        joiner_context.as_ref(),
        config.node_id,
        config.realm_id,
        false,
        documents,
    )
    .await?;
    mark_state_complete(&joiner_context.storage_handle, &config.node_state).await?;
    // Join co-holder shard topics before creating rank-zero geneses.
    // This ordering adopts geneses already created by the seed.
    aruna_runner::driver::drive(
        aruna_ops_identity::shard::restore::RestoreTopicsOperation::new(
            config.node_id,
            config.realm_id,
        ),
        &joiner_context,
    )
    .await
    .expect("shard topics restore");
    aruna_runner::driver::drive(
        aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation::new(
            config.realm_id,
            config.node_id,
            false,
        ),
        &joiner_context,
    )
    .await
    .unwrap_or_else(|_| {
        aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome::storage_failure()
    });
    announce_realm_presence(joiner_context.as_ref(), &config.realm_id, config.node_id).await?;

    let (base_url, state, server_task) = spawn_rest_server(
        joiner_context.clone(),
        config.realm_id,
        config.node_id,
        config.node_capabilities.clone(),
    )
    .await?;
    let (s3, s3_task) = spawn_optional_s3(
        mode,
        joiner_context.clone(),
        config.realm_id,
        config.node_id,
        state.metrics(),
    )
    .await?;

    Ok(JoinerNode {
        _temp_dir: joiner_dir,
        net: joiner_net,
        context: joiner_context,
        config,
        base_url,
        s3,
        server_task,
        s3_task,
        _incoming: joiner_incoming,
    })
}

async fn initialize_context(
    storage_handle: StorageHandle,
    net: NetHandle,
    full_storage_config: Option<&FullStorageConfig>,
    compute: Option<Arc<ExecutorRegistry>>,
    vault: NodeVaultKey,
    vfs_stage: Option<PathBuf>,
    defer_start: bool,
) -> TestResult<(
    Arc<DriverContext>,
    Option<IncomingFixture>,
    Arc<aruna_runner::jobs::runtime::JobsRuntime>,
    aruna_scheduler::shutdown::Shutdown,
    Option<aruna::tasks::incoming::TaskQueues>,
)> {
    storage_handle.open_vault(vault);
    let vfs_handle = vfs_stage.map(open_vfs).transpose()?;
    let task_handle = TaskHandle::new();
    let jobs_runtime = if defer_start {
        aruna_runner::jobs::runtime::JobsRuntime::new_paused()
    } else {
        aruna_runner::jobs::runtime::JobsRuntime::new()
    };
    let graph_handle = if let Some(config) = full_storage_config {
        config.ensure_directories()?;
        let graph = aruna_rdf_graph::GraphHandle::open(
            &config.metadata_storage_path,
            net.node_id(),
            Some(net.document_sync_node()),
            Some(net.document_sync_database()),
            Default::default(),
        )?;
        storage_handle.install_metadata_indexes(&config.metadata_storage_path);
        Some(graph)
    } else {
        None
    };
    let blob_handle = if let Some(config) = full_storage_config {
        Some(
            BlobHandler::with_registry(
                BackendRegistry::single(config.blob_backend_config()),
                storage_handle.clone(),
                net.clone(),
                EgressPolicy::strict(),
                Some(Path::new(&config.blob_root).with_file_name("spool")),
            )
            .await?,
        )
    } else {
        None
    };
    let context = Arc::new(DriverContext {
        storage_handle,
        net_handle: Some(net),
        blob_handle,
        graph_handle,
        task_handle: Some(task_handle.clone()),
        compute_handle: compute,
        outbound_handle: None,
        vfs_handle,
        jobs_runtime: Some(jobs_runtime.clone()),
        query_handle: None,
    });
    // As at startup, the file servers recover their durable state before any task runs.
    if context.vfs_handle.is_some() {
        let report = drive(ColdStartOperation::new(), context.as_ref()).await?;
        if !report.corrupt.is_empty() {
            return Err(format!("corrupt file server stages: {:?}", report.corrupt).into());
        }
    }
    let incoming = initialize_incoming_fixture(context.clone());
    let shutdown = aruna_scheduler::shutdown::Shutdown::new();
    let deferred = if defer_start {
        Some(
            install_task_queues(
                context.clone(),
                task_handle,
                jobs_runtime.clone(),
                Default::default(),
            )
            .await,
        )
    } else {
        start_task_queues(
            context.clone(),
            task_handle,
            jobs_runtime.clone(),
            &shutdown,
        )
        .await;
        None
    };
    Ok((context, incoming, jobs_runtime, shutdown, deferred))
}

/// Runs startup stale-job recovery before opening job admission, matching production boot.
async fn start_recovered(
    jobs_runtime: &Arc<aruna_runner::jobs::runtime::JobsRuntime>,
    context: &Arc<DriverContext>,
    queues: aruna::tasks::incoming::TaskQueues,
    shutdown: &aruna_scheduler::shutdown::Shutdown,
) -> TestResult<()> {
    recover_stale_jobs(jobs_runtime, context.as_ref())
        .await
        .map_err(std::io::Error::other)?;
    jobs_runtime.start();
    queues.restore_and_start(shutdown).await;
    let drain =
        aruna_ops_work::jobs::drain::DrainTimerOperation::new(aruna_clock::unix_timestamp_millis());
    let _ = drive(drain, context.as_ref()).await;
    if let Ok(timers) = drive(
        aruna_ops_work::jobs::lifecycle::outbox::timers::LifecycleTimersOperation,
        context.as_ref(),
    )
    .await
        && let Some(task_handle) = context.task_handle.as_ref()
    {
        for timer in timers {
            let _ = task_handle.send_effect(timer).await;
        }
    }
    Ok(())
}

/// Opens the file server state in `stage_dir`.
fn open_vfs(stage_dir: PathBuf) -> TestResult<VfsHandle> {
    let vfs = VfsHandle::open(VfsConfig {
        stage_dir,
        node_stage_bytes: 1 << 30,
        group_stage_bytes: 1 << 28,
    })?;
    Ok(vfs)
}

async fn announce_realm_presence(
    context: &DriverContext,
    realm_id: &RealmId,
    node_id: iroh::PublicKey,
) -> TestResult<()> {
    drive(
        AnnouncePresenceOperation::new(AnnouncePresenceConfig {
            realm_id: *realm_id,
            node_id,
            schedule_refresh: true,
        }),
        context,
    )
    .await?;
    Ok(())
}

pub const TEST_CORS_ORIGIN: &str = "http://portal.test";

fn test_cors_config() -> CorsConfig {
    CorsConfig::new(vec![TEST_CORS_ORIGIN.to_string()])
}

pub(crate) async fn spawn_rest_server(
    context: Arc<DriverContext>,
    realm_id: RealmId,
    node_id: iroh::PublicKey,
    capabilities: NodeCapabilities,
) -> TestResult<(String, Arc<ServerState>, JoinHandle<()>)> {
    rest_server(
        context,
        realm_id,
        node_id,
        capabilities,
        aruna_runner::jobs::runtime::JobsRuntime::new(),
    )
    .await
}

async fn rest_server(
    context: Arc<DriverContext>,
    realm_id: RealmId,
    node_id: iroh::PublicKey,
    capabilities: NodeCapabilities,
    jobs_runtime: Arc<aruna_runner::jobs::runtime::JobsRuntime>,
) -> TestResult<(String, Arc<ServerState>, JoinHandle<()>)> {
    let state = ServerState::new(
        context,
        realm_id,
        node_id,
        capabilities,
        false,
        None,
        jobs_runtime,
    )
    .await;
    let state = Arc::new(state);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    state.register_rest_interface(addr).await;
    let server = Server::new(
        state.clone(),
        ServerConfig {
            http_addr: addr,
            max_body_size: aruna_core::listener::MAX_BODY_SIZE,
            cors: test_cors_config(),
        },
    );
    let router = server.build_router();
    let server_task = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        .unwrap();
    });
    Ok((format!("http://{}", addr), state, server_task))
}

async fn spawn_ops_server(
    context: Arc<DriverContext>,
    metrics: Arc<NodeMetrics>,
) -> TestResult<(String, Readiness, JoinHandle<()>)> {
    let readiness = Readiness::new();
    let ops_state = MonitoringState::new(context, metrics, readiness.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let _ = serve_ops(listener, ops_state).await;
    });
    Ok((format!("http://{addr}"), readiness, task))
}

async fn spawn_optional_s3(
    mode: NodeServiceMode,
    context: Arc<DriverContext>,
    realm_id: RealmId,
    node_id: iroh::PublicKey,
    metrics: Arc<NodeMetrics>,
) -> TestResult<(Option<S3Endpoint>, Option<S3ServerHandle>)> {
    if mode != NodeServiceMode::Full {
        return Ok((None, None));
    }

    let (s3, task) = spawn_s3_server(context, realm_id, node_id, metrics, TEST_S3_TIMEOUTS).await?;
    Ok((Some(s3), Some(task)))
}

/// A second S3 listener on the seed's storage, for tests of the listener's own timeouts.
pub(crate) async fn spawn_s3_with(
    seed: &SeedNode,
    timeouts: S3ServerTimeouts,
) -> TestResult<(S3Endpoint, S3ServerHandle)> {
    let metrics = Arc::new(NodeMetrics::new());
    spawn_s3_server(
        seed.context.clone(),
        seed.realm_id,
        seed.net.node_id(),
        metrics,
        timeouts,
    )
    .await
}

async fn spawn_s3_server(
    context: Arc<DriverContext>,
    realm_id: RealmId,
    node_id: iroh::PublicKey,
    metrics: Arc<NodeMetrics>,
    timeouts: S3ServerTimeouts,
) -> TestResult<(S3Endpoint, S3ServerHandle)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let bind_addr = listener.local_addr()?;
    let address = bind_addr.to_string();
    let host = format!("localhost:{}", bind_addr.port());
    let encryption_key = context
        .net_handle
        .as_ref()
        .map(|net| net.credential_encryption_key())
        .unwrap_or_else(aruna_core::credential_encryption::CredentialEncryptionKey::random);
    let s3_server = S3Server::new(
        address.as_str(),
        host.clone(),
        context,
        S3Settings {
            realm_id,
            node_id,
            encryption_key,
            rocrate_limits: Default::default(),
            cors: test_cors_config(),
        },
        metrics,
    )
    .await?;
    let (_addr, task) = s3_server
        .with_timeouts(timeouts)
        .run_with_listener(listener, tokio_util::sync::CancellationToken::new())?;
    Ok((
        S3Endpoint {
            endpoint_url: format!("http://{host}"),
            host,
        },
        task,
    ))
}

async fn load_env_config(
    joiner_dir: &TempDir,
    onboarding_secret: String,
) -> TestResult<(Config, StorageHandle)> {
    let env: std::collections::BTreeMap<String, String> = [
        (
            "DATABASE_DIR".to_string(),
            joiner_dir.path().to_str().unwrap().to_string(),
        ),
        ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("S3_HOST".to_string(), "127.0.0.1:0".to_string()),
        (
            "API_PUBLIC_URL".to_string(),
            "https://api.joiner.example.test".to_string(),
        ),
        (
            "S3_PUBLIC_URL".to_string(),
            "https://s3.joiner.example.test".to_string(),
        ),
        ("S3_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("ONBOARDING_SECRET".to_string(), onboarding_secret),
        (
            "ARUNA_NODE_LABELS".to_string(),
            "fixture=joiner".to_string(),
        ),
        (
            "ONBOARDING_BOOTSTRAP_TIMEOUT_SECS".to_string(),
            "600".to_string(),
        ),
        (
            "ONBOARDING_DOCUMENT_SYNC_TIMEOUT_SECS".to_string(),
            "600".to_string(),
        ),
    ]
    .into_iter()
    .collect();

    let settings = read_settings_from(&env)?;
    Ok(resolve_settings(settings).await?)
}

/// Creates the group `group_name` on a running seed and an S3 client with its admin credentials.
pub(crate) async fn s3_group(seed: &SeedNode, group_name: &str) -> TestResult<S3Client> {
    let admin_token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    let group = create_group_http(&seed.base_url, &admin_token, group_name).await?;
    let credentials = create_s3_credentials(&seed.base_url, &admin_token, &group.group_id).await?;
    let endpoint = seed
        .s3
        .as_ref()
        .ok_or_else(|| std::io::Error::other("seed node did not start S3 server"))?;
    Ok(s3_client(endpoint, &credentials))
}

/// Runs one step of a scenario on a shared node and names the step in its error.
pub(crate) async fn run_step(
    name: &str,
    step: impl Future<Output = TestResult<()>>,
) -> TestResult<()> {
    step.await
        .map_err(|error| format!("step {name} failed: {error}").into())
}

/// Sends an authenticated GET or POST to `/api/v1{path}` and parses the JSON body.
pub(crate) async fn api_json(
    http: &reqwest::Client,
    base: &str,
    bearer: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> TestResult<serde_json::Value> {
    let url = format!("{base}/api/v1{path}");
    let req = match body {
        Some(value) => http.post(url).json(&value),
        None => http.get(url),
    };
    let response = req.bearer_auth(bearer).send().await?;
    let (status, text) = (response.status(), response.text().await?);
    if !status.is_success() {
        return Err(format!("{path} -> {status}: {text}").into());
    }
    Ok(serde_json::from_str(&text)?)
}

/// Reads one S3 object as trimmed UTF-8 text.
pub(crate) async fn read_s3_text(s3: &S3Client, bucket: &str, key: &str) -> TestResult<String> {
    let output = s3.get_object().bucket(bucket).key(key).send().await?;
    let bytes = output.body.collect().await?.into_bytes().to_vec();
    Ok(String::from_utf8(bytes)?.trim().to_owned())
}

/// Starts or reopens a fixed-key compute seed wired to the real `aruna-coordinator` binary.
pub(crate) async fn spawn_workflow_node(
    root: &Path,
    reopen: bool,
    backend: Arc<dyn aruna_compute::executor::ExecutorBackend>,
) -> TestResult<(SeedNode, String)> {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let built = manifest.join("../coordinator/target/debug/aruna-coordinator");
    let staged = manifest.join("../coordinator/aruna-coordinator");
    let binary = std::env::var_os("ARUNA_WORKFLOW_COORDINATOR_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| if built.exists() { built } else { staged });
    let settings = aruna_workflow::WorkflowSettings {
        binary: Some(binary),
        ..Default::default()
    };
    let workflow = Arc::new(
        aruna_workflow::WorkflowRuntime::configured(&settings, None)
            .ok_or("aruna-coordinator runtime unavailable")?,
    );
    let registry = Arc::new(
        ExecutorRegistry::new()
            .with_backend("default", backend)
            .with_workflow(workflow.clone()),
    );
    let seed = spawn_fixed_compute(root, reopen, registry, Some(workflow)).await?;
    let bearer = create_bearer_token(
        &seed.context,
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    Ok((seed, bearer))
}

/// Manages one test node running inside a child test process so tests can kill or stop it.
pub(crate) struct ChildNode {
    pub(crate) dir: TempDir,
    child: Option<std::process::Child>,
    http: reqwest::Client,
    info: [String; 5],
    test_name: &'static str,
}

impl ChildNode {
    pub(crate) async fn spawn(test_name: &'static str) -> TestResult<Self> {
        let dir = TempDir::new()?;
        let mut node = Self {
            dir,
            child: None,
            http: reqwest::Client::new(),
            info: Default::default(),
            test_name,
        };
        node.open(false).await?;
        Ok(node)
    }

    pub(crate) async fn open(&mut self, reopen: bool) -> TestResult<()> {
        let (ip, sp) = (self.dir.path().join("info"), self.dir.path().join("stop"));
        let _ = (std::fs::remove_file(&ip), std::fs::remove_file(&sp));
        let cfg = format!("{}|{}", self.dir.path().display(), usize::from(reopen));
        let args = ["--ignored", "--exact", self.test_name, "--nocapture"];
        let mut child = std::process::Command::new(std::env::current_exe()?)
            .args(args)
            .env("ARUNA_CHILD_NODE", cfg)
            .spawn()?;
        let started = poll_until(WAIT_CAP, || {
            let state = match child.try_wait() {
                Ok(None) => ip.exists().then_some(Ok(())),
                Ok(Some(status)) => Some(Err(format!("child node exited early: {status}"))),
                Err(error) => Some(Err(error.to_string())),
            };
            async move { state }
        })
        .await;
        if started.is_none() {
            let _ = (child.kill(), child.wait());
        }
        started.ok_or("timed out waiting for child node")??;
        self.info = serde_json::from_str(&std::fs::read_to_string(&ip)?)?;
        self.child = Some(child);
        Ok(())
    }

    pub(crate) fn base_url(&self) -> &str {
        &self.info[0]
    }

    pub(crate) fn bearer(&self) -> &str {
        &self.info[3]
    }

    pub(crate) fn pid(&self) -> TestResult<u32> {
        Ok(self.info[4].parse()?)
    }

    pub(crate) async fn api(
        &self,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> TestResult<serde_json::Value> {
        api_json(&self.http, &self.info[0], &self.info[3], path, body).await
    }

    pub(crate) async fn s3(&self, group_id: &str) -> TestResult<S3Client> {
        let creds = create_s3_credentials(&self.info[0], &self.info[3], group_id).await?;
        let ep = S3Endpoint {
            endpoint_url: self.info[1].clone(),
            host: self.info[2].clone(),
        };
        Ok(s3_client(&ep, &creds))
    }

    pub(crate) fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            let kids = child_coord_pids(child.id());
            let _ = (child.kill(), child.wait());
            for kid in kids {
                let _ = std::process::Command::new("kill")
                    .args(["-KILL", &kid.to_string()])
                    .status();
            }
        }
    }

    pub(crate) async fn stop(&mut self) -> TestResult<()> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        std::fs::write(self.dir.path().join("stop"), b"stop")?;
        let ended = poll_until(Duration::from_secs(45), || {
            let ended = child.try_wait().transpose();
            async move { ended }
        })
        .await;
        let Some(status) = ended.transpose()? else {
            let _ = (child.kill(), child.wait());
            return Err("child node clean stop timed out".into());
        };
        assert!(status.success(), "child node clean stop failed: {status}");
        Ok(())
    }
}

impl Drop for ChildNode {
    fn drop(&mut self) {
        self.kill();
    }
}

/// Runs the child side of [`ChildNode`]: starts a workflow seed, writes `info`, waits for `stop`.
pub(crate) async fn serve_child_node(
    build: impl FnOnce(&Path) -> TestResult<Arc<dyn aruna_compute::executor::ExecutorBackend>>,
) -> TestResult<()> {
    let Ok(cfg) = std::env::var("ARUNA_CHILD_NODE") else {
        return Ok(());
    };
    let (dir_str, reopen) = cfg.split_once('|').ok_or("ARUNA_CHILD_NODE")?;
    let dir = PathBuf::from(dir_str);
    let backend = build(&dir)?;
    let (seed, bearer) = spawn_workflow_node(&dir.join("node"), reopen == "1", backend).await?;
    let s3 = seed.s3.clone().ok_or("s3 endpoint missing")?;
    let info = [
        seed.base_url.clone(),
        s3.endpoint_url,
        s3.host,
        bearer,
        std::process::id().to_string(),
    ];
    let ip = dir.join("info");
    std::fs::write(ip.with_extension("t"), serde_json::to_string(&info)?)?;
    std::fs::rename(ip.with_extension("t"), ip)?;
    // The test that started this process ends it long before.
    let stop = dir.join("stop");
    let asked = || async { stop.exists().then_some(()) };
    poll_until(Duration::from_secs(3600), asked).await;
    seed.clean_shutdown().await;
    Ok(())
}

/// Lists direct `aruna-coordinator` child PIDs of `parent`.
pub(crate) fn child_coord_pids(parent: u32) -> Vec<u32> {
    let out = std::process::Command::new("ps")
        .args(["--ppid", &parent.to_string(), "-o", "pid=,args="])
        .output();
    String::from_utf8_lossy(&out.map(|o| o.stdout).unwrap_or_default())
        .lines()
        .filter(|line| line.contains("aruna-coordinator"))
        .filter_map(|line| line.split_whitespace().next()?.parse().ok())
        .collect()
}

/// A healthy Docker daemon with its own state root, so tests that run at once never contend for
/// one owner lock. The tests that need it are ignored by default, so a missing daemon fails them.
#[cfg(feature = "docker")]
pub async fn docker_backend() -> aruna_compute::executor::docker::DockerBackend {
    use aruna_compute::executor::ExecutorBackend;
    use aruna_compute::executor::docker::DockerBackend;
    let config = aruna_compute::executor::config::DockerConfig {
        keep_failed: std::env::var("ARUNA_KEEP_FAILED").is_ok(),
        state_root: std::env::temp_dir()
            .join("aruna-compute-tests")
            .join(ulid::Ulid::generate().to_string()),
        ..aruna_compute::executor::config::DockerConfig::default()
    };
    let backend = DockerBackend::with_config(config)
        .unwrap_or_else(|error| panic!("no reachable docker daemon: {error}"));
    if let Err(error) = backend.health().await {
        panic!("docker daemon unhealthy: {error}");
    }
    backend
}
