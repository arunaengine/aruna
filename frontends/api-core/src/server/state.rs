//! Holds the shared server state: identity, realm config, interface runtimes and caches.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::{OidcTokenSelector, OidcValidator};
use crate::egress::outbound_client;
use crate::error::OidcError;
use crate::routes::management_relay::ManagementUrlCache;
use aruna_core::auth::{ADMIN_CLAIMED_KEY, REALMS_LIST_KEY};
use aruna_core::credential_encryption::CredentialEncryptionKey;
use aruna_core::device_wipe::DeviceWipe;
use aruna_core::egress::EgressPolicy;
use aruna_core::errors::StorageError;
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::id::NodeId;
use aruna_core::metrics::NodeMetrics;
use aruna_core::network_config::EndpointAddr;
use aruna_core::onboarding::{OnboardingSecretError, OnboardingTicket};
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::TokenClaims;
use aruna_core::structs::identity::auth::{Actor, AuthContext, NodeCapabilities};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::{OidcProviderConfig, RealmId};
use aruna_core::structs::storage::backends::ImportRoot;
use aruna_ops_data::metadata::api::node_fanout::DiscoveryOperation;
use aruna_ops_identity::auth::bearer_token::{
    DecodeTokenOperation, IssuerKeys, IssuerTrust, RevocationCheck, TokenChecks,
};
use aruna_ops_identity::auth::error::ArunaBearerError;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::onboarding::issue_ticket::{
    IssueSyncInput, IssueSyncOperation, TICKET_TTL_SECS,
};
use aruna_ops_identity::realm::claim_admin::{
    ClaimInitialError, ClaimInitialInput, ClaimInitialOperation, ClaimInitialResult,
};
use aruna_ops_work::node::api_state::{LoadStateOperation, SaveStateOperation, StateError};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_wire::address::client_host_url;
use aruna_wire::info::PortalStatus;
use ed25519_dalek::Signer;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use ed25519_dalek::pkcs8::spki::der::pem::LineEnding;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Instant, SystemTime};
use tokio::sync::{Mutex, OwnedSemaphorePermit, RwLock, Semaphore};
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub const ROCRATE_UPLOAD_SLOTS: usize = 32;

/// The one server-state entry point. Cloning it shares every underlying owner
/// (driver context, semaphores, locks, caches) rather than duplicating them.
#[derive(Clone, Debug)]
pub struct ServerState {
    // Contains necessary drivers for request handling.
    driver_ctx: Arc<DriverContext>,
    jobs_runtime: Arc<JobsRuntime>,
    // Per-node Prometheus registry shared with the S3 server and ops listener.
    metrics: Arc<NodeMetrics>,
    identity: IdentityState,
    limits: RequestLimits,
    interfaces: Interfaces,
    assistant: AssistantConnections,
    /// The operator's import roots that groups may use on this node.
    import_roots: Arc<BTreeMap<String, ImportRoot>>,
    /// Features the operator turned off on this node.
    disabled_features: Arc<BTreeSet<Feature>>,
    /// Applet hosting and building on this node; both off unless configured.
    applets: Arc<aruna_core::applet::settings::AppletSettings>,
    started: (SystemTime, Instant),
    archive_links: Arc<crate::download::ArchiveLinks>,
    signin_codes: Arc<SigninCodes>,
    /// The digest-pinned node image `aruna query-job` runs from; query jobs need it.
    query_image: Option<String>,
    extra_roots: ExtraRoots,
}

impl ServerState {
    pub async fn new(
        driver_ctx: Arc<DriverContext>,
        realm_id: RealmId,
        node_id: NodeId,
        node_capabilities: NodeCapabilities,
        claim_initial_admin: bool,
        oidc_validator: Option<Arc<OidcValidator>>,
        jobs_runtime: Arc<JobsRuntime>,
    ) -> Self {
        let realms =
            LoadStateOperation::<HashSet<RealmId, ahash::RandomState>>::new(REALMS_LIST_KEY);
        let mut trusted_realms =
            loaded(drive(realms, driver_ctx.as_ref()).await).unwrap_or_default();
        let initial_admin_claim = if claim_initial_admin {
            Some(Arc::new(AtomicBool::new(
                loaded(
                    drive(
                        LoadStateOperation::new(ADMIN_CLAIMED_KEY),
                        driver_ctx.as_ref(),
                    )
                    .await,
                )
                .unwrap_or(false),
            )))
        } else {
            None
        };
        trusted_realms.insert(realm_id);
        let credential_encryption_key = driver_ctx
            .net_handle
            .as_ref()
            .map(|net| net.credential_encryption_key())
            .unwrap_or_else(|| CredentialEncryptionKey::derive(&rand::random()));
        let assistant_client = outbound_client(
            &node_capabilities,
            &ExtraRoots::default(),
            &EgressPolicy::strict(),
        );
        let download_slots = driver_ctx
            .net_handle
            .as_ref()
            .map_or_else(Default::default, |net| net.download_gauge().clone());
        let driver_ctx = if driver_ctx.jobs_runtime.is_none() {
            let mut ctx = (*driver_ctx).clone();
            ctx.jobs_runtime = Some(jobs_runtime.clone());
            Arc::new(ctx)
        } else {
            driver_ctx
        };
        let state = Self {
            driver_ctx,
            jobs_runtime,
            metrics: Arc::new(NodeMetrics::new()),
            identity: IdentityState {
                realm_id,
                node_id,
                node_capabilities,
                credential_encryption_key,
                oidc_validator,
                trusted_realms_list: Arc::new(RwLock::new(trusted_realms)),
                initial_admin_claim,
            },
            limits: RequestLimits {
                rocrate_limits: RoCrateLimits::default(),
                trusted_proxies: Vec::new(),
                rate_limits: Arc::new(crate::rate_limit::ApiRateLimits::default()),
                rocrate_upload_slots: Arc::new(Semaphore::new(ROCRATE_UPLOAD_SLOTS)),
                download_slots,
            },
            interfaces: Interfaces {
                interface_state: Arc::new(RwLock::new(InterfaceRuntimeState::default())),
                portal: Arc::new(RwLock::new(PortalRuntimeState::default())),
                management_urls: Arc::new(RwLock::new(ManagementUrlCache::default())),
                shutdown_token: CancellationToken::new(),
                device_wipe: None,
                smb_tunnel: None,
            },
            assistant: AssistantConnections {
                proxy_enabled: true,
                egress: EgressPolicy::strict(),
                client: assistant_client,
                chatgpt_refresh_locks: Arc::new(Mutex::new(HashMap::new())),
                chatgpt_issuer: "https://auth.openai.com".to_string(),
                chatgpt_base_url: "https://chatgpt.com/backend-api/codex".to_string(),
            },
            import_roots: Arc::default(),
            disabled_features: Arc::default(),
            applets: Arc::default(),
            started: (SystemTime::now(), Instant::now()),
            archive_links: Arc::default(),
            signin_codes: Arc::default(),
            query_image: None,
            extra_roots: ExtraRoots::default(),
        };
        state
            .identity
            .persist_trusted_realms(state.driver_ctx.as_ref())
            .await;
        state
    }

    /// Sets the certificates that the outgoing API clients trust beside the system list and
    /// builds the assistant client again with them. Call before serving.
    pub fn with_extra_roots(mut self, roots: ExtraRoots) -> Self {
        self.assistant.client = outbound_client(
            &self.identity.node_capabilities,
            &roots,
            &self.assistant.egress,
        );
        self.extra_roots = roots;
        self
    }

    /// Sets the screen of the assistant's outgoing connections on a server node and builds the
    /// client again with it. Call before serving.
    pub fn with_egress_policy(mut self, policy: EgressPolicy) -> Self {
        self.assistant.client =
            outbound_client(&self.identity.node_capabilities, &self.extra_roots, &policy);
        self.assistant.egress = policy;
        self
    }

    pub fn egress_policy(&self) -> &EgressPolicy {
        &self.assistant.egress
    }

    pub fn extra_roots(&self) -> &ExtraRoots {
        &self.extra_roots
    }

    pub fn with_shutdown_token(mut self, token: CancellationToken) -> Self {
        self.interfaces.shutdown_token = token;
        self
    }

    /// Hands the device plane the wipe latch the process erases through. Only a
    /// user node is given one; without it `POST /device/wipe` is unavailable.
    pub fn with_device_wipe(mut self, wipe: Arc<DeviceWipe>) -> Self {
        self.interfaces.device_wipe = Some(wipe);
        self
    }

    pub fn device_wipe(&self) -> Option<&Arc<DeviceWipe>> {
        self.interfaces.device_wipe.as_ref()
    }

    pub fn with_smb_tunnel(mut self, tunnel: Arc<dyn SmbTunnel>) -> Self {
        self.interfaces.smb_tunnel = Some(tunnel);
        self
    }

    pub fn smb_tunnel(&self) -> Option<&Arc<dyn SmbTunnel>> {
        self.interfaces.smb_tunnel.as_ref()
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.interfaces.shutdown_token.clone()
    }

    pub fn get_ctx(&self) -> Arc<DriverContext> {
        self.driver_ctx.clone()
    }

    pub fn metrics(&self) -> Arc<NodeMetrics> {
        self.metrics.clone()
    }

    /// Replaces the metrics registry so the REST interface, the S3 server and
    /// the ops listener share one per-node instance. Call before serving.
    pub fn with_metrics(mut self, metrics: Arc<NodeMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn with_rocrate_limits(mut self, limits: RoCrateLimits) -> Self {
        self.limits.rocrate_limits = limits;
        self
    }

    pub fn rocrate_limits(&self) -> &RoCrateLimits {
        &self.limits.rocrate_limits
    }

    pub fn with_trusted_proxies(mut self, proxies: Vec<ipnet::IpNet>) -> Self {
        self.limits.trusted_proxies = proxies;
        self
    }

    pub fn trusted_proxies(&self) -> &[ipnet::IpNet] {
        &self.limits.trusted_proxies
    }

    /// Installs operator-configured request limiters. Call before serving.
    pub fn with_rate_limits(mut self, limits: crate::rate_limit::ApiRateLimits) -> Self {
        self.limits.rate_limits = Arc::new(limits);
        self
    }

    /// The unredeemed archive download links of this node.
    pub fn signin_codes(&self) -> &SigninCodes {
        &self.signin_codes
    }

    pub fn archive_links(&self) -> &crate::download::ArchiveLinks {
        &self.archive_links
    }

    pub fn rate_limits(&self) -> &crate::rate_limit::ApiRateLimits {
        &self.limits.rate_limits
    }

    pub fn try_rocrate_slot(&self) -> Option<OwnedSemaphorePermit> {
        self.limits
            .rocrate_upload_slots
            .clone()
            .try_acquire_owned()
            .ok()
    }

    pub(crate) fn try_acquire_download(&self) -> Option<aruna_core::download_slots::SlotPermit> {
        self.limits.download_slots.try_acquire()
    }

    pub fn jobs_runtime(&self) -> Arc<JobsRuntime> {
        self.jobs_runtime.clone()
    }
    pub fn get_realm_id(&self) -> RealmId {
        self.identity.realm_id
    }

    pub fn get_node_id(&self) -> NodeId {
        self.identity.node_id
    }

    pub fn credential_encryption_key(&self) -> &CredentialEncryptionKey {
        &self.identity.credential_encryption_key
    }

    pub fn with_applets(mut self, settings: aruna_core::applet::settings::AppletSettings) -> Self {
        self.applets = Arc::new(settings);
        self
    }

    pub fn applet_settings(&self) -> &aruna_core::applet::settings::AppletSettings {
        &self.applets
    }

    /// Sets the digest-pinned image query jobs run, as the configuration checked it.
    pub fn with_query_image(mut self, image: Option<String>) -> Self {
        self.query_image = image;
        self
    }

    pub fn query_image(&self) -> Option<&str> {
        self.query_image.as_deref()
    }

    pub fn with_import_roots(mut self, roots: BTreeMap<String, ImportRoot>) -> Self {
        self.import_roots = Arc::new(roots);
        self
    }

    pub fn import_roots(&self) -> &BTreeMap<String, ImportRoot> {
        &self.import_roots
    }

    pub fn with_disabled_features(mut self, features: BTreeSet<Feature>) -> Self {
        self.disabled_features = Arc::new(features);
        self
    }

    /// Features off on this node: the operator's list, `workflows` without a workflow runtime
    /// and `applets` when this node is not configured to host applets.
    pub fn disabled_features(&self) -> BTreeSet<Feature> {
        let mut off = (*self.disabled_features).clone();
        let context = self.get_ctx();
        let compute = context.compute_handle.as_ref();
        if !compute.is_some_and(|registry| registry.workflow().is_some()) {
            off.insert(Feature::Workflows);
        }
        if self.applets.hosting.is_none() {
            off.insert(Feature::Applets);
        }
        off
    }

    pub fn with_assistant_proxy(mut self, enabled: bool) -> Self {
        self.assistant.proxy_enabled = enabled;
        self
    }

    pub fn assistant_proxy(&self) -> bool {
        self.assistant.proxy_enabled
    }

    pub fn assistant_client(&self) -> Option<&reqwest::Client> {
        self.assistant.client.as_ref()
    }

    pub async fn chatgpt_lock(&self, provider_id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.assistant.chatgpt_refresh_locks.lock().await;
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(provider_id).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(provider_id.to_string(), Arc::downgrade(&lock));
        lock
    }

    pub fn chatgpt_issuer(&self) -> &str {
        &self.assistant.chatgpt_issuer
    }

    pub fn chatgpt_base_url(&self) -> &str {
        &self.assistant.chatgpt_base_url
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn with_chatgpt_urls(mut self, issuer: String, base_url: String) -> Self {
        self.assistant.chatgpt_issuer = issuer;
        self.assistant.chatgpt_base_url = base_url;
        self
    }

    pub fn node_capabilities(&self) -> &NodeCapabilities {
        &self.identity.node_capabilities
    }

    /// Wall-clock time this node's API state was created.
    pub fn started_at(&self) -> SystemTime {
        self.started.0
    }

    /// Monotonic time since this node's API state was created.
    pub fn uptime(&self) -> std::time::Duration {
        self.started.1.elapsed()
    }

    pub fn oidc_validator(&self) -> Result<&OidcValidator, OidcError> {
        self.identity
            .oidc_validator
            .as_deref()
            .ok_or(OidcError::NotConfigured)
    }

    pub async fn register_rest_interface(&self, bind_address: SocketAddr) {
        self.register_rest_public(bind_address, None).await;
    }

    pub async fn register_rest_public(&self, bind_address: SocketAddr, public_url: Option<&str>) {
        let mut interface_state = self.interfaces.interface_state.write().await;
        interface_state.rest = Some(RestInterfaceRuntime::from_bind_address(
            bind_address,
            public_url,
        ));
    }

    pub async fn register_s3_interface(&self, bind_address: SocketAddr, advertised_host: &str) {
        let mut interface_state = self.interfaces.interface_state.write().await;
        interface_state.s3 = Some(S3InterfaceRuntime {
            bind_address,
            base_url: client_host_url(advertised_host, bind_address),
        });
    }

    pub async fn register_mcp_interface(&self) {
        let mut interface_state = self.interfaces.interface_state.write().await;
        interface_state.mcp = interface_state
            .rest
            .as_ref()
            .map(|rest| McpInterfaceRuntime {
                bind_address: rest.bind_address,
                url: format!("{}/mcp", rest.base_url),
            });
    }

    pub async fn interface_state(&self) -> InterfaceRuntimeState {
        self.interfaces.interface_state.read().await.clone()
    }

    pub async fn portal_status(&self) -> PortalStatus {
        self.interfaces.portal.read().await.status.clone()
    }

    pub async fn portal_runtime_state(&self) -> PortalRuntimeState {
        self.interfaces.portal.read().await.clone()
    }

    pub async fn set_portal_status(&self, status: PortalStatus) {
        let mut portal = self.interfaces.portal.write().await;
        if !status.installed {
            portal.portal_dir = None;
        }
        portal.status = status;
    }

    pub async fn set_portal_dir(&self, status: PortalStatus, portal_dir: PathBuf) {
        let mut portal = self.interfaces.portal.write().await;
        portal.portal_dir = status.installed.then_some(portal_dir);
        portal.status = status;
    }

    pub async fn load_realm_nodes(&self) -> Vec<NodeId> {
        let (realm_id, node_id) = (self.identity.realm_id, self.identity.node_id);
        let discovery = DiscoveryOperation::new(realm_id, node_id);
        match drive(discovery, self.driver_ctx.as_ref()).await {
            Ok(discovery) => discovery.nodes,
            Err(_) => vec![node_id],
        }
    }

    pub async fn get_oidc_provider(
        &self,
        selector: &OidcTokenSelector,
    ) -> Result<OidcProviderConfig, OidcError> {
        let config = drive(
            GetConfigOperation::new(self.identity.realm_id),
            &self.driver_ctx,
        )
        .await
        .map_err(|error| OidcError::Internal(error.to_string()))?;
        selector
            .select_provider(&config.oidc_providers)
            .cloned()
            .ok_or(OidcError::ProviderNotFound)
    }

    pub fn is_management_node(&self) -> bool {
        matches!(
            self.identity.node_capabilities,
            NodeCapabilities::Management { .. }
        )
    }

    pub fn is_user_node(&self) -> bool {
        matches!(
            self.identity.node_capabilities,
            NodeCapabilities::User { .. }
        )
    }

    pub fn management_url_cache(&self) -> &Arc<RwLock<ManagementUrlCache>> {
        &self.interfaces.management_urls
    }

    pub fn bootstrap_endpoint(&self) -> Option<EndpointAddr> {
        self.driver_ctx
            .net_handle
            .as_ref()
            .map(|net_handle| net_handle.endpoint_addr())
    }

    pub fn realm_key_pem(&self) -> Option<String> {
        match &self.identity.node_capabilities {
            NodeCapabilities::Management {
                realm_signing_key, ..
            } => realm_signing_key
                .to_pkcs8_pem(LineEnding::default())
                .ok()
                .map(|pem| pem.to_string()),
            _ => None,
        }
    }

    pub fn sign_server_delegation(&self, issuer_public_key: &str) -> Option<String> {
        match &self.identity.node_capabilities {
            NodeCapabilities::Management {
                realm_signing_key, ..
            } => Some(
                realm_signing_key
                    .sign(issuer_public_key.as_bytes())
                    .to_string(),
            ),
            _ => None,
        }
    }

    pub async fn issue_sync_ticket(
        &self,
        node_id: NodeId,
    ) -> Result<OnboardingTicket, OnboardingSecretError> {
        match &self.identity.node_capabilities {
            NodeCapabilities::Management {
                realm_signing_key, ..
            } => drive(
                IssueSyncOperation::new(IssueSyncInput {
                    realm_signing_key: realm_signing_key.clone(),
                    realm_id: self.identity.realm_id,
                    node_id,
                    issuer_node_id: self.identity.node_id,
                    now: chrono::Utc::now().timestamp().max(0) as u64,
                    ttl_secs: TICKET_TTL_SECS,
                }),
                &self.driver_ctx,
            )
            .await
            .map_err(|_| OnboardingSecretError::InvalidSecret),
            _ => Err(OnboardingSecretError::InvalidSecret),
        }
    }

    async fn token_checks(&self, revocation: RevocationCheck) -> TokenChecks {
        let trusted = self.identity.trusted_realms_list.read().await;
        TokenChecks {
            trust: IssuerTrust::Listed(trusted.iter().copied().collect()),
            revocation,
            linked_realm: Some(self.get_realm_id()),
            keys: IssuerKeys::Net,
        }
    }

    /// Verifies a bearer token against this node's realms and the issuer's revocations.
    pub async fn decode_token(&self, token: &str) -> Result<TokenClaims, ArunaBearerError> {
        let checks = self.token_checks(RevocationCheck::Realm).await;
        drive(DecodeTokenOperation::new(token, checks), &self.driver_ctx).await
    }

    /// Verifies a token that may already be revoked, so revoking it again is authorized.
    pub async fn decode_revoked(&self, token: &str) -> Result<TokenClaims, ArunaBearerError> {
        let checks = self.token_checks(RevocationCheck::Skipped).await;
        drive(DecodeTokenOperation::new(token, checks), &self.driver_ctx).await
    }

    pub async fn add_trusted_realm(&self, realm_id: RealmId) {
        self.identity
            .add_trusted_realm(self.driver_ctx.as_ref(), realm_id)
            .await;
    }

    pub async fn is_trusted_realm(&self, realm_id: &RealmId) -> bool {
        self.identity
            .trusted_realms_list
            .read()
            .await
            .get(realm_id)
            .is_some()
    }

    pub fn admin_claim_blocked(&self) -> Option<ClaimInitialOutcome> {
        match &self.identity.initial_admin_claim {
            None => Some(ClaimInitialOutcome::NotClaimable),
            Some(claimed) if claimed.load(Ordering::Acquire) => {
                Some(ClaimInitialOutcome::AlreadyClaimed)
            }
            Some(_) => None,
        }
    }

    pub async fn claim_initial_admin(
        &self,
        auth: &AuthContext,
    ) -> Result<ClaimInitialOutcome, ClaimInitialError> {
        self.identity
            .claim_initial_admin(self.driver_ctx.as_ref(), auth)
            .await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimInitialOutcome {
    Claimed,
    AlreadyClaimed,
    NotClaimable,
}

#[derive(Clone, Debug, Default)]
pub struct PortalRuntimeState {
    pub status: PortalStatus,
    pub portal_dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default)]
pub struct InterfaceRuntimeState {
    pub rest: Option<RestInterfaceRuntime>,
    pub s3: Option<S3InterfaceRuntime>,
    pub mcp: Option<McpInterfaceRuntime>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestInterfaceRuntime {
    pub bind_address: SocketAddr,
    pub base_url: String,
    pub api_base_url: String,
    pub info_url: String,
    pub swagger_ui_url: String,
}

impl RestInterfaceRuntime {
    pub fn from_bind_address(bind_address: SocketAddr, public_url: Option<&str>) -> Self {
        let base_url = client_host_url(public_url.unwrap_or_default(), bind_address);
        Self {
            bind_address,
            api_base_url: format!("{base_url}/api/v1"),
            info_url: format!("{base_url}/api/v1/system/info"),
            swagger_ui_url: format!("{base_url}/swagger-ui"),
            base_url,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3InterfaceRuntime {
    pub bind_address: SocketAddr,
    pub base_url: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpInterfaceRuntime {
    pub bind_address: SocketAddr,
    pub url: String,
}

/// Refusal of a tunneled SMB stream before the WebSocket upgrade completes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmbTunnelError {
    Limit,
    Stopped,
}

/// Accepts one upgraded byte stream into the node's embedded SMB server.
pub trait SmbTunnel: Send + Sync + std::fmt::Debug {
    fn try_serve(
        &self,
        stream: tokio::io::DuplexStream,
        peer: std::net::IpAddr,
        read_only: bool,
    ) -> Result<tokio::task::JoinHandle<()>, SmbTunnelError>;
}

/// Codes minted on this node, redeemed here once; a restart drops them, which only means
/// signing in again.
#[derive(Default)]
pub struct SigninCodes {
    table: std::sync::Mutex<HashMap<String, PendingCode>>,
}

// Shows only how many codes wait, never a code.
impl std::fmt::Debug for SigninCodes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let waiting = self
            .table
            .lock()
            .map(|table| table.len())
            .unwrap_or_default();
        formatter
            .debug_struct("SigninCodes")
            .field("waiting", &waiting)
            .finish()
    }
}

impl SigninCodes {
    pub fn insert(&self, code: String, pending: PendingCode) {
        if let Ok(mut table) = self.table.lock() {
            let now = Instant::now();
            table.retain(|_, entry| entry.expires > now);
            table.insert(code, pending);
        }
    }

    pub fn take(&self, code: &str) -> Option<PendingCode> {
        let entry = self.table.lock().ok()?.remove(code)?;
        (entry.expires > Instant::now()).then_some(entry)
    }
}

/// A minted sign-in code waiting for its one redemption.
pub struct PendingCode {
    pub applet_id: ulid::Ulid,
    pub host: String,
    pub user: AuthContext,
    pub preview: bool,
    pub expires: Instant,
}

/// Identity and realm trust roots. The `Arc`
/// fields are the node's shared owners: cloning the state clones these handles
/// and never recreates the guarded contents.
#[derive(Clone, Debug)]
struct IdentityState {
    // Realm membership.
    realm_id: RealmId,
    // Realm membership.
    node_id: NodeId,
    // Capabilities defined as in spec: Management, Server and User node capabilities.
    node_capabilities: NodeCapabilities,
    // Issuer-local key that encrypts S3 credential secrets at rest, derived from
    // this node's secret so it matches the S3 verifier on the same node.
    credential_encryption_key: CredentialEncryptionKey,
    // Contains OIDC config and Client.
    oidc_validator: Option<Arc<OidcValidator>>,
    // Contains trusted realms. A mutation inserts under the write guard and
    // persists the snapshot after the guard drops, so no lock crosses I/O.
    trusted_realms_list: Arc<RwLock<HashSet<RealmId, ahash::RandomState>>>,
    // One-time initial-admin latch. The claim is persisted after the flag is
    // set, so a durable claim always implies a latched flag.
    initial_admin_claim: Option<Arc<AtomicBool>>,
}

impl IdentityState {
    async fn add_trusted_realm(&self, driver_ctx: &DriverContext, realm_id: RealmId) {
        self.trusted_realms_list.write().await.insert(realm_id);
        self.persist_trusted_realms(driver_ctx).await;
    }

    async fn persist_trusted_realms(&self, driver_ctx: &DriverContext) {
        let trusted_realms = self.trusted_realms_list.read().await.clone();
        save_state(driver_ctx, REALMS_LIST_KEY, &trusted_realms).await;
    }

    async fn claim_initial_admin(
        &self,
        driver_ctx: &DriverContext,
        auth: &AuthContext,
    ) -> Result<ClaimInitialOutcome, ClaimInitialError> {
        let Some(initial_admin_claim) = &self.initial_admin_claim else {
            return Ok(ClaimInitialOutcome::NotClaimable);
        };

        if auth.realm_id != self.realm_id {
            return Ok(ClaimInitialOutcome::NotClaimable);
        }

        if initial_admin_claim.load(Ordering::Acquire) {
            return Ok(ClaimInitialOutcome::AlreadyClaimed);
        }

        for _ in 0..3 {
            let result = drive(
                ClaimInitialOperation::new(ClaimInitialInput {
                    actor: Actor {
                        node_id: self.node_id,
                        user_id: auth.user_id,
                        realm_id: auth.realm_id,
                    },
                }),
                driver_ctx,
            )
            .await;

            let outcome = match result {
                Ok(ClaimInitialResult::Claimed(_)) => ClaimInitialOutcome::Claimed,
                Ok(ClaimInitialResult::AlreadyClaimed) => ClaimInitialOutcome::AlreadyClaimed,
                Err(ClaimInitialError::StorageError(StorageError::TransactionConflict)) => {
                    if initial_admin_claim.load(Ordering::Acquire) {
                        return Ok(ClaimInitialOutcome::AlreadyClaimed);
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            initial_admin_claim.store(true, Ordering::Release);
            self.persist_admin_claim(driver_ctx).await;
            return Ok(outcome);
        }

        Err(ClaimInitialError::StorageError(
            StorageError::TransactionConflict,
        ))
    }

    async fn persist_admin_claim(&self, driver_ctx: &DriverContext) {
        let Some(initial_admin_claim) = &self.initial_admin_claim else {
            return;
        };
        let claimed = initial_admin_claim.load(Ordering::Acquire);
        save_state(driver_ctx, ADMIN_CLAIMED_KEY, &claimed).await;
    }
}

/// Request admission limits: bounded operation slots, proxy trust, and the
/// operator-configured rate limiter.
#[derive(Clone, Debug)]
struct RequestLimits {
    rocrate_limits: RoCrateLimits,
    // Peers allowed to set `x-forwarded-*`; empty means no proxy is trusted.
    trusted_proxies: Vec<ipnet::IpNet>,
    rate_limits: Arc<crate::rate_limit::ApiRateLimits>,
    // Semaphore owners are moved into the state, never recreated per clone.
    rocrate_upload_slots: Arc<Semaphore>,
    /// Shared with the node's heartbeat, which reports the slot use.
    download_slots: Arc<aruna_core::download_slots::DownloadGauge>,
}

/// Interface and portal runtime state, the process shutdown token, and the
/// user-node wipe latch.
#[derive(Clone, Debug)]
struct Interfaces {
    // One lock guards the rest/s3/mcp tuple: the MCP entry is derived from the
    // registered REST entry, so the three must change together.
    interface_state: Arc<RwLock<InterfaceRuntimeState>>,
    // One lock guards `status` and `portal_dir` together: a non-installed
    // status always clears the directory.
    portal: Arc<RwLock<PortalRuntimeState>>,
    // Cached management urls the management-route relay re-issues against.
    management_urls: Arc<RwLock<ManagementUrlCache>>,
    // Long-lived response streams end when this fires, so the ingress drain
    // does not have to wait for client disconnects.
    shutdown_token: CancellationToken,
    // Present only on a user node: the owner's local wipe latch.
    device_wipe: Option<Arc<DeviceWipe>>,
    // Present when ARUNA_VFS_SMB_TUNNEL is enabled on this node.
    smb_tunnel: Option<Arc<dyn SmbTunnel>>,
}

/// Outbound assistant provider connections. The client is built once with its
/// egress policy by the route that uses it and shared by every state clone.
#[derive(Clone, Debug)]
struct AssistantConnections {
    proxy_enabled: bool,
    egress: EgressPolicy,
    // `None` when the platform client cannot be built; the proxy answers 500.
    client: Option<reqwest::Client>,
    // Guarded map of live per-provider refresh locks. The guard protects only
    // the map; a refresh runs under the per-provider lock, never under it.
    chatgpt_refresh_locks: Arc<Mutex<HashMap<String, Weak<Mutex<()>>>>>,
    chatgpt_issuer: String,
    chatgpt_base_url: String,
}

/// A loaded API state row; a failed load counts as absent.
fn loaded<T>(result: Result<Option<T>, StateError>) -> Option<T> {
    result.unwrap_or_else(|error| {
        warn!(error = %error, "Failed to load persisted API state");
        None
    })
}

/// Saves one API state row; a failure only warns, as the state is rebuilt on change.
async fn save_state<T: Serialize>(driver_ctx: &DriverContext, key: &[u8], value: &T) {
    let saved = match SaveStateOperation::new(key, value) {
        Ok(operation) => drive(operation, driver_ctx).await,
        Err(error) => Err(error),
    };
    if let Err(error) = saved {
        warn!(error = %error, "Failed to persist API state");
    }
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod pure_tests;
