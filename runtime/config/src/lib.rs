//! Builds the node config from operator settings and the realm config in an open store.
//! The node and the doctor share it, with the settings and the node identity it reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The proof that a storage handle may cross threads exceeds the default limit.
#![recursion_limit = "256"]

pub mod identity;
pub mod portal;
pub mod settings;

use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::handle::Handle;
use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
use aruna_core::listener::S3ServerTimeouts;
use aruna_core::network_config::{DiscoveryMethod, RelayMethod, parse_endpoint_config};
use aruna_core::onboarding::{OnboardingPhase, OnboardingSecret};
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::realm::{
    DynamicDiscoveryMethod, OidcProviderConfig, RealmConfigDocument, RealmDiscoveryConfig, RealmId,
    RelayPolicy, default_discovery_config,
};
use aruna_core::structs::storage::backends::NodeBackendsConfig;
use aruna_core::structs::storage::blob::BlobTimeoutConfig;
use aruna_core::user::id::UserId;

use crate::identity::enrollment::{
    EnrollmentPlan, bootstrap_node_state, onboarding_realm_endpoints, plan_enrollment,
    refresh_onboarding_bootstrap,
};
use crate::identity::{IdentityError, IdentityStore};
use crate::settings::{
    DocumentSyncSettings, Settings, invalid_config_value, normalize_env_value, validate_relay_urls,
};
use aruna_core::persistence::FjallPersistPolicy;
use aruna_core::search::MetadataSearchStorage;
use aruna_core::structs::identity::node_state::{
    BootOrigin, PersistedNodeState, PersistedNodeStatus,
};
use byteview::ByteView;
use commonstorage::DatabaseKind;
use iroh::EndpointAddr;
use iroh::KeyParsingError;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;
use thiserror::Error;

pub struct Config {
    pub storage_path: String,
    pub metadata_storage_path: String,
    pub metadata_search_storage: MetadataSearchStorage,
    /// The database of every store of the node.
    pub database: DatabaseKind,
    pub fjall_persist_policy: FjallPersistPolicy,
    pub spool_path: PathBuf,
    pub blob_root: String,
    pub blob_backends: NodeBackendsConfig,
    pub blob_bucket_prefix: Option<String>,
    pub blob_bucket_size: Option<u64>,
    pub blob_multipart_bucket: Option<String>,
    pub connect_timeout_secs: u64,
    pub io_timeout_secs: u64,
    pub transfer_idle_secs: u64,
    pub bootstrap_timeout_secs: u64,
    pub sync_timeout_secs: u64,
    pub request_timeout_secs: u64,
    pub connection_idle_secs: u64,
    pub stream_lifetime_secs: u64,
    pub http_socket_addr: SocketAddr,
    pub ops_socket_addr: SocketAddr,
    pub max_body_size: usize,
    pub cors_allowed_origins: Vec<String>,
    pub desktop_cors: bool,
    pub mcp_enabled: bool,
    pub portal_csp_origins: Vec<String>,
    pub p2p_addr: SocketAddr,
    pub max_uni_streams: Option<u64>,
    pub max_bidi_streams: Option<u64>,
    pub node_capabilities: NodeCapabilities,
    pub realm_id: RealmId,
    pub node_id: iroh::PublicKey,
    pub net_secret_key: iroh::SecretKey,
    pub peer_nodes: Vec<iroh::PublicKey>,
    pub peer_endpoints: Vec<EndpointAddr>,
    pub document_sync_runtime: DocumentSyncSettings,
    pub temporary_bootstrap_active: bool,
    pub discovery_method: DiscoveryMethod,
    pub relay_method: RelayMethod,
    pub metadata_replication_factor: u32,
    /// `None` when `S3_HOST`/`S3_ADDRESS` are unset or empty: no S3 listener.
    pub s3_host: Option<String>,
    pub api_public_url: Option<String>,
    pub s3_public_url: Option<String>,
    pub portal_public_url: Option<String>,
    /// `None` when the operator turned the default registry off.
    pub registry_url: Option<reqwest::Url>,
    pub trusted_proxies: Vec<ipnet::IpNet>,
    pub rocrate_limits: RoCrateLimits,
    pub applets: aruna_core::applet::settings::AppletSettings,
    pub rate_limits: RateLimitSettings,
    pub s3_address: Option<String>,
    pub onboarding_secret: Option<String>,
    pub oidc_providers: Vec<OidcProviderConfig>,
    pub realm_description: String,
    pub portal: PortalConfig,
    pub assistant_proxy: bool,
    /// Features the operator turned off on this node.
    pub disabled_features:
        std::collections::BTreeSet<aruna_core::structs::identity::features::Feature>,
    /// The digest-pinned node image query jobs run `aruna query-job` from.
    pub query_job_image: Option<String>,
    pub startup_mode: StartupMode,
    pub node_state: PersistedNodeState,
    pub node_labels: BTreeMap<String, String>,
    pub node_location: Option<String>,
    pub node_weight: Option<u32>,
    pub https: Option<crate::settings::HttpsSettings>,
    /// The certificates that every outgoing connection trusts beside the system list.
    pub extra_roots: ExtraRoots,
}

/// Operator-configurable request admission limits for the REST and S3 planes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimitSettings {
    pub ip_per_minute: u32,
    pub ip_burst: u32,
    pub principal_per_minute: u32,
    pub principal_burst: u32,
    pub s3_max_connections: u32,
    pub s3_max_requests: u32,
}

impl Default for RateLimitSettings {
    fn default() -> Self {
        // Mirrors the api-layer defaults: generous and identical for every caller.
        Self {
            ip_per_minute: 24_000,
            ip_burst: 4_000,
            principal_per_minute: 12_000,
            principal_burst: 2_000,
            s3_max_connections: 4_096,
            s3_max_requests: 2_048,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PortalConfig {
    Disabled,
    /// The portal serves the SPA on its own listener, so an enabled portal
    /// without an address is a configuration error rather than a default.
    Artifact {
        artifact: PortalArtifactConfig,
        socket_addr: SocketAddr,
        login: Option<aruna_wire::portal::PortalLogin>,
        landing: bool,
        legal: Vec<aruna_wire::portal::LegalDocument>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortalArtifactConfig {
    pub artifact_url: Option<String>,
    pub artifact_sha256: Option<String>,
    pub portal_dir: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupMode {
    InitializeRealm { realm_description: String },
    JoinRealm { phase: OnboardingPhase },
    Provisioned,
}

#[derive(Error, Debug)]
pub enum SetupError {
    #[error(transparent)]
    SocketParsingError(#[from] std::net::AddrParseError),
    #[error(transparent)]
    KeyPairError(#[from] ConversionError),
    #[error(transparent)]
    IrohKeyError(#[from] KeyParsingError),
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error("persisted node state does not match derived realm id")]
    NodeStateMismatch,
    #[error(transparent)]
    Identity(#[from] IdentityError),
    #[error("failed to read the backends file: {0}")]
    BackendsFileError(#[from] std::io::Error),
    #[error("missing required config value {0}")]
    MissingConfigValue(&'static str),
    /// A value whose key holds the id of a login provider.
    #[error("missing required config value {0}")]
    MissingProviderValue(String),
    #[error("unexpected storage event while loading node state: {0}")]
    UnexpectedStorageEvent(String),
    /// The message leaves the value out, since it may be a misplaced credential.
    #[error("invalid {key} value: {message}")]
    InvalidConfigValue {
        key: &'static str,
        value: String,
        message: String,
    },
}

impl Config {
    pub fn is_initial_node(&self) -> bool {
        matches!(self.node_state.boot_origin, BootOrigin::InitializedRealm)
    }

    pub fn blob_timeout_config(&self) -> BlobTimeoutConfig {
        BlobTimeoutConfig {
            control_connect_timeout: std::time::Duration::from_secs(self.connect_timeout_secs),
            control_io_timeout: std::time::Duration::from_secs(self.io_timeout_secs),
            transfer_idle_timeout: std::time::Duration::from_secs(self.transfer_idle_secs),
        }
    }

    /// Owner this node is enrolled for when it is a device; `None` otherwise.
    pub fn device_owner(&self) -> Option<UserId> {
        self.node_state.identity.owner()
    }

    /// Budget for the onboarding document sync and the placement wait built on
    /// it, both driven from `main.rs` and the integration harness.
    pub fn onboarding_sync_timeout(&self) -> Duration {
        Duration::from_secs(self.sync_timeout_secs)
    }

    pub fn s3_timeouts(&self) -> S3ServerTimeouts {
        S3ServerTimeouts {
            initial_request: Duration::from_secs(self.request_timeout_secs),
            connection_idle: Duration::from_secs(self.connection_idle_secs),
            stream_lifetime: Duration::from_secs(self.stream_lifetime_secs),
        }
    }
}

/// Resolves or bootstraps the persisted node state on an already-open store and
/// derives the realm network configuration from it. `Ok(None)` means a stop was
/// accepted before an identity mutation or enrollment request.
pub async fn resolve_config<H: Handle>(
    settings: Settings,
    storage_handle: H,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<Config>, SetupError> {
    let Settings {
        event_recording: _,
        hang_limits: _,
        storage_path,
        metadata_storage_path,
        metadata_search_storage,
        database,
        fjall_persist_policy,
        old_sync_path: _,
        spool_path,
        blob_root,
        blob_backends,
        blob_bucket_prefix,
        blob_bucket_size,
        blob_multipart_bucket,
        connect_timeout_secs,
        io_timeout_secs,
        transfer_idle_secs,
        bootstrap_timeout_secs,
        sync_timeout_secs,
        request_timeout_secs,
        connection_idle_secs,
        stream_lifetime_secs,
        http_socket_addr,
        ops_socket_addr,
        max_body_size,
        cors_allowed_origins,
        desktop_cors,
        mcp_enabled,
        portal_csp_origins,
        p2p_addr,
        additional_relay_urls,
        max_uni_streams,
        max_bidi_streams,
        document_sync_runtime,
        metadata_replication_factor,
        s3_host,
        api_public_url,
        s3_public_url,
        portal_public_url,
        registry_url,
        trusted_proxies,
        rocrate_limits,
        applets,
        rate_limits,
        s3_address,
        onboarding_secret,
        oidc_providers,
        realm_description,
        portal,
        assistant_proxy,
        disabled_features,
        query_job_image,
        node_labels,
        node_location,
        node_weight,
        https,
        extra_roots,
        fjall_cache_bytes: _,
        fjall_slow_call: _,
        vfs: _,
    } = settings;
    let bootstrap_timeout = Duration::from_secs(bootstrap_timeout_secs);
    // The store arrived already open and owned; the identity store owns every read and
    // write of the persisted identity record.
    let identity = IdentityStore::from_storage(storage_handle.clone());
    let loaded = identity.load().await?;
    let plan = plan_enrollment(loaded.as_ref(), onboarding_secret.is_some())?;
    // A stop accepted before the identity decision must not mint, persist, or
    // enroll a new identity.
    if stop.is_cancelled() {
        return Ok(None);
    }
    let (mut node_state, mut temporary_bootstrap_endpoint, mut enrollment_endpoints) = match plan {
        EnrollmentPlan::Generate => {
            let state = identity.generate()?;
            identity.persist(&state).await?;
            (state, None, Vec::new())
        }
        EnrollmentPlan::Bootstrap => {
            let secret = onboarding_secret
                .as_deref()
                .expect("the bootstrap plan requires an onboarding secret");
            let decoded = OnboardingSecret::decode(secret).map_err(IdentityError::from)?;
            let keys = identity.enrollment_keys(&decoded).await?;
            let call = bootstrap_node_state(
                secret,
                keys,
                node_location.clone(),
                node_weight,
                node_labels.clone(),
                bootstrap_timeout,
                &extra_roots,
            );
            // The keys are kept, so the next start repeats this enrollment as the same node.
            let Some(bootstrapped) = stop.run_until_cancelled(call).await else {
                return Ok(None);
            };
            let bootstrapped = bootstrapped?;
            identity.persist(&bootstrapped.node_state).await?;
            identity.drop_enrollment(&decoded).await?;
            (
                bootstrapped.node_state,
                Some(bootstrapped.temporary_bootstrap_endpoint),
                bootstrapped.realm_endpoints,
            )
        }
        EnrollmentPlan::Refresh | EnrollmentPlan::Ready => (
            loaded.expect("a refresh or ready plan has persisted identity"),
            None,
            Vec::new(),
        ),
    };

    let net_secret_key = iroh::SecretKey::from_bytes(&node_state.net_secret_key);
    let node_id = net_secret_key.public();
    node_state = identity.apply_promotion(node_state, node_id).await?;
    let (realm_id, node_capabilities) = identity.capabilities(&node_state)?;
    if realm_id != node_state.realm_id {
        return Err(SetupError::NodeStateMismatch);
    }
    validate_s3_profile(s3_address.as_deref(), &node_capabilities)?;

    // A stop accepted before the refresh must not send an enrollment request or
    // persist refreshed bootstrap material.
    if stop.is_cancelled() {
        return Ok(None);
    }
    // A pending bootstrapped enrollment refreshes after the local checks, so a
    // bad local configuration never sends an enrollment request.
    if matches!(plan, EnrollmentPlan::Refresh) {
        let secret = onboarding_secret
            .as_deref()
            .expect("the refresh plan requires an onboarding secret");
        let call = refresh_onboarding_bootstrap(
            secret,
            &node_state,
            node_location.clone(),
            node_weight,
            node_labels.clone(),
            bootstrap_timeout,
            &extra_roots,
        );
        let Some(response) = stop.run_until_cancelled(call).await else {
            return Ok(None);
        };
        let response = response?;
        temporary_bootstrap_endpoint = Some(response.temporary_bootstrap_endpoint);
        enrollment_endpoints = onboarding_realm_endpoints(&response.realm_endpoints);
        node_state.onboarding_sync_ticket = Some(response.onboarding_sync_ticket);
        identity.persist(&node_state).await?;
    }

    let startup_mode = match node_state.status {
        PersistedNodeStatus::PendingInitialization => StartupMode::InitializeRealm {
            realm_description: realm_description.clone(),
        },
        PersistedNodeStatus::PendingOnboarding => StartupMode::JoinRealm {
            phase: node_state
                .onboarding_phase
                .unwrap_or(OnboardingPhase::Bootstrapped),
        },
        PersistedNodeStatus::Complete => StartupMode::Provisioned,
    };

    let realm_config = load_realm_config(&storage_handle, &realm_id).await?;
    let (peer_nodes, mut peer_endpoints, discovery_method, relay_method) =
        realm_network_config(realm_config.as_ref(), node_id)?;
    let relay_method = relay_method.with_additional_relays(additional_relay_urls);
    let temporary_bootstrap_active = temporary_bootstrap_endpoint.is_some();
    if let Some(endpoint) = temporary_bootstrap_endpoint {
        peer_endpoints.insert(0, endpoint);
    }
    // Keep the bootstrap endpoint first for onboarding reads. Enrollment endpoints retain
    // realm reachability after it disappears and before discovery completes.
    peer_endpoints.extend(enrollment_endpoints);

    Ok(Some(Config {
        storage_path,
        metadata_storage_path,
        metadata_search_storage,
        database,
        fjall_persist_policy,
        spool_path,
        blob_root,
        blob_backends,
        blob_bucket_prefix,
        blob_bucket_size,
        blob_multipart_bucket,
        connect_timeout_secs,
        io_timeout_secs,
        transfer_idle_secs,
        bootstrap_timeout_secs,
        sync_timeout_secs,
        request_timeout_secs,
        connection_idle_secs,
        stream_lifetime_secs,
        http_socket_addr,
        ops_socket_addr,
        max_body_size,
        cors_allowed_origins,
        desktop_cors,
        mcp_enabled,
        portal_csp_origins,
        p2p_addr,
        max_uni_streams,
        max_bidi_streams,
        node_capabilities,
        realm_id,
        node_id,
        net_secret_key,
        peer_nodes,
        peer_endpoints,
        document_sync_runtime,
        temporary_bootstrap_active,
        discovery_method,
        relay_method,
        metadata_replication_factor,
        s3_host,
        api_public_url,
        s3_public_url,
        portal_public_url,
        registry_url,
        trusted_proxies,
        rocrate_limits,
        applets,
        rate_limits,
        s3_address,
        onboarding_secret,
        oidc_providers,
        realm_description,
        portal,
        assistant_proxy,
        disabled_features,
        query_job_image,
        startup_mode,
        node_state,
        node_labels,
        node_location,
        node_weight,
        https,
        extra_roots,
    }))
}

/// Only a device may run without an S3 listener. An infrastructure node whose
/// `S3_HOST`/`S3_ADDRESS` pair is accidentally absent must fail its start
/// instead of coming up silently serving no S3 endpoint at all.
fn validate_s3_profile(
    s3_address: Option<&str>,
    capabilities: &NodeCapabilities,
) -> Result<(), SetupError> {
    if s3_address.is_some() || matches!(capabilities, NodeCapabilities::User { .. }) {
        return Ok(());
    }
    Err(SetupError::MissingConfigValue("S3_ADDRESS"))
}

/// Refuses a device profile whose wipe would take more than this node's own
/// storage: the filesystem root, the owner's home, or the parent of another
/// root is a configuration mistake this node must not start with.
pub fn validate_wipe_roots(
    roots: &[std::path::PathBuf],
    home: Option<&std::path::Path>,
) -> Result<Vec<std::path::PathBuf>, SetupError> {
    // Without a home to compare against, no root can be shown to be safe.
    let home = normalize_root(home.ok_or(SetupError::MissingConfigValue("HOME"))?);
    let roots: Vec<std::path::PathBuf> = roots.iter().map(|root| normalize_root(root)).collect();
    for root in &roots {
        let refuse = |message: &str| SetupError::InvalidConfigValue {
            key: "DATABASE_DIR",
            value: root.display().to_string(),
            message: message.to_string(),
        };
        if root.parent().is_none() {
            return Err(refuse("a wipe root may not be the filesystem root"));
        }
        if home.starts_with(root) {
            return Err(refuse("a wipe root may not contain a home directory"));
        }
        if roots
            .iter()
            .any(|other| other != root && other.starts_with(root))
        {
            return Err(refuse("a wipe root may not contain another wipe root"));
        }
    }
    Ok(roots)
}

/// Drops every root that lies inside another: erasing the outer one takes it
/// along, and the default layout keeps the blob store under the storage path.
pub fn outermost_roots(roots: &[std::path::PathBuf]) -> Vec<std::path::PathBuf> {
    let normalized: Vec<std::path::PathBuf> =
        roots.iter().map(|root| normalize_root(root)).collect();
    let mut kept: Vec<std::path::PathBuf> = normalized
        .iter()
        .filter(|root| {
            !normalized
                .iter()
                .any(|other| other != *root && root.starts_with(other))
        })
        .cloned()
        .collect();
    kept.sort();
    kept.dedup();
    kept
}

/// The path a wipe would really erase: absolute, and resolved where it exists,
/// so a relative root or a link cannot hide what it covers.
fn normalize_root(path: &std::path::Path) -> std::path::PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    // POSIX absolute paths retain `..`, and nonexistent paths cannot be canonicalized.
    // Fold components first so a root cannot hide the parent it would erase.
    let folded = fold_components(&absolute);
    std::fs::canonicalize(&folded).unwrap_or(folded)
}

/// Resolves `.` and `..` lexically. It is not link-aware, which is why the
/// canonical form still wins wherever the path exists.
fn fold_components(path: &std::path::Path) -> std::path::PathBuf {
    let mut folded = std::path::PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if matches!(
                    folded.components().next_back(),
                    Some(std::path::Component::Normal(_))
                ) {
                    folded.pop();
                } else if !folded.has_root() {
                    folded.push(component.as_os_str());
                }
            }
            other => folded.push(other.as_os_str()),
        }
    }
    folded
}

async fn load_realm_config(
    storage: &impl Handle,
    realm_id: &RealmId,
) -> Result<Option<RealmConfigDocument>, SetupError> {
    match storage
        .send_effect(Effect::Storage(StorageEffect::Read {
            key_space: REALM_CONFIG_KEYSPACE,
            key: ByteView::from(*realm_id.as_bytes()),
            txn_id: None,
        }))
        .await
    {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) => Ok(Some(RealmConfigDocument::from_bytes(&bytes)?)),
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => Ok(None),
        Event::Storage(StorageEvent::Error { error }) => Err(error.into()),
        other => Err(SetupError::UnexpectedStorageEvent(format!("{other:?}"))),
    }
}

fn realm_network_config(
    realm_config: Option<&RealmConfigDocument>,
    local_node_id: iroh::PublicKey,
) -> Result<
    (
        Vec<iroh::PublicKey>,
        Vec<EndpointAddr>,
        DiscoveryMethod,
        RelayMethod,
    ),
    SetupError,
> {
    // A node that joins has no settings of its realm before its next start. With the usual ones it
    // publishes its address in the realm too, so its peers don't depend on the public service.
    let usual = default_discovery_config();
    let nodes = realm_config
        .map_or(&[][..], |config| &config.nodes)
        .iter()
        .map(|node| iroh::PublicKey::from_str(&node.node_id))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|node_id| *node_id != local_node_id)
        .collect::<Vec<_>>();

    match realm_config.map_or(&usual, |config| &config.discovery) {
        RealmDiscoveryConfig::Static { endpoints } => {
            let mut endpoint_addrs = Vec::new();
            for endpoint in endpoints {
                let declared_node_id =
                    iroh::PublicKey::from_str(&endpoint.node_id).map_err(|error| {
                        invalid_config_value(
                            "realm_static_endpoint_node_id",
                            endpoint.node_id.as_str(),
                            error,
                        )
                    })?;
                let endpoint_addr =
                    parse_endpoint_config(&endpoint.endpoint_addr).map_err(|message| {
                        invalid_config_value(
                            "realm_static_endpoint",
                            endpoint.endpoint_addr.as_str(),
                            message,
                        )
                    })?;
                if endpoint_addr.id != declared_node_id {
                    return Err(invalid_config_value(
                        "realm_static_endpoint",
                        endpoint.endpoint_addr.as_str(),
                        "endpoint_addr id does not match node_id",
                    ));
                }
                if endpoint_addr.id != local_node_id {
                    endpoint_addrs.push(endpoint_addr);
                }
            }
            Ok((
                nodes,
                endpoint_addrs,
                DiscoveryMethod::None,
                RelayMethod::None,
            ))
        }
        RealmDiscoveryConfig::Dynamic { methods } => {
            let discovery_methods = methods
                .iter()
                .map(|method| -> Result<DiscoveryMethod, SetupError> {
                    Ok(match method {
                        DynamicDiscoveryMethod::IrohDns { origins, .. } => {
                            dns_discovery_method(origins)?
                        }
                        DynamicDiscoveryMethod::DhtSigned {
                            ttl_secs,
                            refresh_after_secs,
                        } => DiscoveryMethod::DhtSigned {
                            ttl: std::time::Duration::from_secs(*ttl_secs),
                            refresh_after: std::time::Duration::from_secs(*refresh_after_secs),
                        },
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let discovery_method = DiscoveryMethod::ordered(discovery_methods);
            let mut relay_method = RelayMethod::None;
            for method in methods {
                if let DynamicDiscoveryMethod::IrohDns { relay_policy, .. } = method {
                    relay_method = policy_relay_method(relay_policy)?;
                    break;
                }
            }
            Ok((nodes, Vec::new(), discovery_method, relay_method))
        }
    }
}

fn dns_discovery_method(origins: &[String]) -> Result<DiscoveryMethod, SetupError> {
    if origins.is_empty() {
        return Err(invalid_config_value(
            "realm_discovery_origins",
            "[]",
            "at least one DNS origin is required",
        ));
    }

    let mut custom = Vec::new();
    let mut has_n0 = false;
    for origin in origins {
        let trimmed = origin.trim();
        if trimmed.is_empty() {
            return Err(invalid_config_value(
                "realm_discovery_origin",
                origin.as_str(),
                "origin must not be empty",
            ));
        }
        if normalize_env_value(trimmed) == "n0" {
            has_n0 = true;
        } else {
            custom.push(trimmed.to_string());
        }
    }

    if has_n0 && custom.is_empty() && origins.len() == 1 {
        return Ok(DiscoveryMethod::N0Dns);
    }
    if has_n0 {
        return Err(invalid_config_value(
            "realm_discovery_origins",
            origins.join(","),
            "n0 cannot be mixed with custom DNS origins",
        ));
    }

    Ok(DiscoveryMethod::CustomDns(custom))
}

fn policy_relay_method(policy: &RelayPolicy) -> Result<RelayMethod, SetupError> {
    match policy {
        RelayPolicy::Disabled => Ok(RelayMethod::None),
        RelayPolicy::Default => Ok(RelayMethod::N0),
        RelayPolicy::Custom { relays } => {
            validate_relay_urls("realm_relay", relays)?;
            Ok(RelayMethod::Custom(relays.clone()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Config, SetupError, normalize_root, outermost_roots, validate_s3_profile,
        validate_wipe_roots,
    };
    use crate::identity::enrollment::onboarding_realm_endpoints;
    use crate::identity::persist_node_state;
    use crate::settings::read_settings_from;
    use aruna_core::keys::generate_signing_key;
    use aruna_core::network_config::{RelayMethod, format_endpoint_config};
    use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose, OnboardingSecret};
    use aruna_core::structs::identity::auth::NodeCapabilities;
    use aruna_core::structs::identity::node_state::{
        BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
    };
    use aruna_core::structs::identity::realm::{
        DynamicDiscoveryMethod, RealmConfigDocument, RealmDiscoveryConfig, RealmId, RelayPolicy,
        StaticRealmEndpoint,
    };
    use aruna_storage::storage::handle::StorageHandle;
    use aruna_storage::storage::memory::MemoryStorage;
    use std::collections::BTreeMap;
    use std::time::Duration;

    /// Operator inputs for resolution tests: a minimal valid environment plus
    /// the case's overrides.
    fn settings_env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        let mut env = BTreeMap::from([
            ("DATABASE_DIR".to_string(), "/tmp/aruna-none".to_string()),
            ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("S3_HOST".to_string(), "127.0.0.1:0".to_string()),
            ("S3_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("PORTAL_MODE".to_string(), "disabled".to_string()),
            ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
        ]);
        for (key, value) in pairs {
            env.insert((*key).to_string(), (*value).to_string());
        }
        env
    }

    /// Resolves the configuration from `env` on an already-open store.
    async fn resolve(env: &BTreeMap<String, String>, storage: StorageHandle) -> Config {
        let stop = tokio_util::sync::CancellationToken::new();
        super::resolve_config(read_settings_from(env).unwrap(), storage, &stop)
            .await
            .unwrap()
            .expect("a fresh stop token always resolves")
    }

    // Wipe roots cannot contain the owner's home, another root, or the filesystem.
    // These paths deliberately do not exist because safety must not depend on presence.
    #[test]
    fn folds_nested_roots() {
        // The blob store defaults to a directory under the storage path; the
        // wipe visits the storage path once and never lists the nested one.
        let home = std::env::temp_dir().join("aruna-wipe-home");
        let store = home.join("data");
        let blobs = store.join("blobstore");
        let folded = outermost_roots(&[blobs.clone(), store.clone(), store.clone()]);
        assert_eq!(folded, vec![normalize_root(&store)]);
        assert!(validate_wipe_roots(&folded, Some(&home)).is_ok());
    }

    #[test]
    fn refuses_unsafe_roots() {
        let home = std::path::PathBuf::from("/nonexistent-aruna-test/ada");
        let store = home.join(".aruna/store");
        let blobs = home.join(".aruna/blobs");
        assert_eq!(
            validate_wipe_roots(&[store.clone(), blobs.clone()], Some(&home)).unwrap(),
            vec![store.clone(), blobs.clone()]
        );

        for unsafe_root in [
            std::path::PathBuf::from("/"),
            home.clone(),
            std::path::PathBuf::from("/nonexistent-aruna-test"),
            home.join(".aruna"),
            // The same directories, reached through paths that hide them.
            home.join(".aruna/store/../.."),
            home.join("./.aruna/./store/../../"),
        ] {
            assert!(
                validate_wipe_roots(
                    &[store.clone(), blobs.clone(), unsafe_root.clone()],
                    Some(&home)
                )
                .is_err(),
                "{} must be refused",
                unsafe_root.display()
            );
        }
        // A device that cannot say where its owner's home is cannot be judged.
        assert!(matches!(
            validate_wipe_roots(&[store], None),
            Err(SetupError::MissingConfigValue("HOME"))
        ));
    }

    // Only a device serves no S3 endpoint. An infrastructure node whose pair is
    // accidentally absent must fail its start instead of coming up without one.
    #[test]
    fn devices_skip_s3() {
        // A realm id is a verifying key, so it has to be one a device can hold.
        let realm_id = RealmId::from_bytes(generate_signing_key().verifying_key().to_bytes());
        let device = NodeCapabilities::user_node(realm_id).expect("device capabilities");
        let management =
            NodeCapabilities::management_node(generate_signing_key()).expect("management");

        assert!(validate_s3_profile(None, &device).is_ok());
        assert!(validate_s3_profile(Some("0.0.0.0:9000"), &management).is_ok());
        assert!(matches!(
            validate_s3_profile(None, &management),
            Err(SetupError::MissingConfigValue("S3_ADDRESS"))
        ));
    }

    #[test]
    fn realm_discovery() {
        let realm_id = RealmId::from_bytes([41u8; 32]);
        let local_node_id = iroh::SecretKey::from_bytes(&[42u8; 32]).public();
        let realm_config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        let (_, _, discovery_method, relay_method) =
            super::realm_network_config(Some(&realm_config), local_node_id).unwrap();

        assert_eq!(
            discovery_method.enabled_methods(),
            vec!["n0_dns".to_string(), "dht_signed".to_string()]
        );
        assert_eq!(relay_method, RelayMethod::N0);
    }

    // A joining node publishes and finds signed addresses on its first start already.
    #[test]
    fn first_start_discovery() {
        let local_node_id = iroh::SecretKey::from_bytes(&[42u8; 32]).public();
        let (nodes, _, discovery, relay) =
            super::realm_network_config(None, local_node_id).unwrap();
        assert!(nodes.is_empty());
        assert_eq!(discovery.enabled_methods(), ["n0_dns", "dht_signed"]);
        assert!(discovery.dht_signed_config().is_some());
        assert_eq!(relay, RelayMethod::N0);
    }

    #[test]
    fn discovery_rejects_origins() {
        let realm_id = RealmId::from_bytes([43u8; 32]);
        let local_node_id = iroh::SecretKey::from_bytes(&[44u8; 32]).public();
        let mut realm_config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());

        realm_config.discovery = RealmDiscoveryConfig::Dynamic {
            methods: vec![DynamicDiscoveryMethod::IrohDns {
                origins: Vec::new(),
                relay_policy: RelayPolicy::Default,
            }],
        };
        assert!(super::realm_network_config(Some(&realm_config), local_node_id).is_err());

        realm_config.discovery = RealmDiscoveryConfig::Dynamic {
            methods: vec![DynamicDiscoveryMethod::IrohDns {
                origins: vec!["n0".to_string(), "https://dns.example".to_string()],
                relay_policy: RelayPolicy::Default,
            }],
        };
        assert!(super::realm_network_config(Some(&realm_config), local_node_id).is_err());
    }

    #[test]
    fn endpoint_validates_node() {
        let realm_id = RealmId::from_bytes([45u8; 32]);
        let local_node_id = iroh::SecretKey::from_bytes(&[46u8; 32]).public();
        let declared_node = iroh::SecretKey::from_bytes(&[47u8; 32]).public();
        let endpoint_node = iroh::SecretKey::from_bytes(&[48u8; 32]).public();
        let endpoint_addr =
            iroh::EndpointAddr::new(endpoint_node).with_ip_addr("127.0.0.1:3001".parse().unwrap());
        let mut realm_config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        realm_config.discovery = RealmDiscoveryConfig::Static {
            endpoints: vec![StaticRealmEndpoint {
                node_id: declared_node.to_string(),
                endpoint_addr: format_endpoint_config(&endpoint_addr),
            }],
        };

        assert!(super::realm_network_config(Some(&realm_config), local_node_id).is_err());
    }

    #[test]
    fn filters_enrollment_endpoints() {
        // A malformed or mismatched hand-over entry is dropped, never fatal:
        // the joiner still dials the endpoints that do parse.
        let endpoint_node = iroh::SecretKey::from_bytes(&[51u8; 32]).public();
        let other_node = iroh::SecretKey::from_bytes(&[52u8; 32]).public();
        let endpoint_addr =
            iroh::EndpointAddr::new(endpoint_node).with_ip_addr("127.0.0.1:3001".parse().unwrap());
        let endpoints = vec![
            StaticRealmEndpoint {
                node_id: endpoint_node.to_string(),
                endpoint_addr: format_endpoint_config(&endpoint_addr),
            },
            StaticRealmEndpoint {
                node_id: other_node.to_string(),
                endpoint_addr: format_endpoint_config(&endpoint_addr),
            },
            StaticRealmEndpoint {
                node_id: endpoint_node.to_string(),
                endpoint_addr: "not-an-endpoint".to_string(),
            },
        ];

        let parsed = onboarding_realm_endpoints(&endpoints);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].id, endpoint_node);
    }

    #[tokio::test]
    async fn extra_relays() {
        let env = settings_env(&[(
            "P2P_ADDITIONAL_RELAY_URLS",
            "https://relay-a.example, https://relay-b.example",
        )]);

        let config = resolve(&env, MemoryStorage::open()).await;

        assert_eq!(
            config.relay_method,
            RelayMethod::N0WithCustom(vec![
                "https://relay-a.example".to_string(),
                "https://relay-b.example".to_string(),
            ])
        );
    }

    #[tokio::test]
    async fn existing_ignores_secret() {
        let storage = MemoryStorage::open();

        let realm_signing_key = generate_signing_key();
        let net_signing_key = generate_signing_key();
        let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
        let node_state = PersistedNodeState {
            boot_origin: BootOrigin::Onboarded,
            status: PersistedNodeStatus::Complete,
            realm_id,
            net_secret_key: net_signing_key.to_bytes(),
            onboarding_phase: None,
            onboarding_sync_ticket: None,
            identity: PersistedNodeIdentity::User {
                owner: aruna_core::user::id::UserId::nil(realm_id),
            },
        };
        persist_node_state(&storage, &node_state).await.unwrap();

        let env = settings_env(&[("ONBOARDING_SECRET", "definitely-not-a-valid-secret")]);

        let config = resolve(&env, storage).await;
        assert!(!config.is_initial_node());
        assert!(matches!(
            config.startup_mode,
            super::StartupMode::Provisioned
        ));
    }

    #[tokio::test]
    async fn pending_ignores_secret() {
        let storage = MemoryStorage::open();

        let realm_signing_key = generate_signing_key();
        let net_signing_key = generate_signing_key();
        let realm_id = RealmId::from_bytes(realm_signing_key.verifying_key().to_bytes());
        let node_state = PersistedNodeState {
            boot_origin: BootOrigin::Onboarded,
            status: PersistedNodeStatus::PendingOnboarding,
            realm_id,
            net_secret_key: net_signing_key.to_bytes(),
            onboarding_phase: Some(aruna_core::onboarding::OnboardingPhase::CoreDocumentsFetched),
            onboarding_sync_ticket: Some("already-fetched".to_string()),
            identity: PersistedNodeIdentity::User {
                owner: aruna_core::user::id::UserId::nil(realm_id),
            },
        };
        persist_node_state(&storage, &node_state).await.unwrap();

        // No ONBOARDING_SECRET: a phase past the bootstrap refresh must not
        // require one.
        let config = resolve(&settings_env(&[]), storage).await;
        assert!(matches!(
            config.startup_mode,
            super::StartupMode::JoinRealm {
                phase: aruna_core::onboarding::OnboardingPhase::CoreDocumentsFetched
            }
        ));
        assert!(!config.temporary_bootstrap_active);
    }

    // A stop accepted before the identity decision resolves no configuration
    // and leaves the store without a generated identity.
    #[tokio::test]
    async fn cancel_skips_identity() {
        let storage = MemoryStorage::open();
        let env = settings_env(&[]);
        let stop = tokio_util::sync::CancellationToken::new();
        stop.cancel();

        let resolved =
            super::resolve_config(read_settings_from(&env).unwrap(), storage.clone(), &stop)
                .await
                .unwrap();

        assert!(
            resolved.is_none(),
            "a cancelled stop resolves no configuration"
        );
        let identity = crate::identity::IdentityStore::from_storage(storage);
        assert!(identity.load().await.unwrap().is_none());
    }

    #[test]
    fn folds_root_parents() {
        let root = std::path::Path::new("/");
        assert_eq!(super::fold_components(std::path::Path::new("/..")), root);
        assert_eq!(
            super::fold_components(std::path::Path::new("/a/../..")),
            root
        );
        assert_eq!(
            super::fold_components(std::path::Path::new("../..")),
            std::path::Path::new("../..")
        );
    }

    /// Reads one enrollment call whole and closes the connection without an answer.
    async fn lost_answer(listener: &tokio::net::TcpListener) -> serde_json::Value {
        use tokio::io::AsyncReadExt;
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        loop {
            assert!(stream.read_buf(&mut request).await.unwrap() > 0);
            let text = String::from_utf8_lossy(&request);
            let body = text.split_once("\r\n\r\n").map(|(_, body)| body);
            if let Some(body) = body.and_then(|body| serde_json::from_str(body).ok()) {
                return body;
            }
        }
    }

    /// A secret whose seed is `listener`.
    fn seed_secret(listener: &tokio::net::TcpListener) -> OnboardingSecret {
        OnboardingSecret {
            seed_url: format!("http://{}", listener.local_addr().unwrap()),
            enrollment_id: Default::default(),
            secret: [2; 32],
            mode: OnboardingMode::Server,
            realm_id: RealmId::from_bytes([3; 32]),
            purpose: OnboardingPurpose::NodeEnrollment,
        }
    }

    // A stop ends the enrollment at a seed that takes the call and never answers it.
    #[tokio::test]
    async fn stop_ends_enrollment() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secret = seed_secret(&listener).encode().unwrap();
        let settings = read_settings_from(&settings_env(&[("ONBOARDING_SECRET", &secret)]));
        let stop = tokio_util::sync::CancellationToken::new();
        let start = super::resolve_config(settings.unwrap(), MemoryStorage::open(), &stop);
        let silent = async {
            let call = listener.accept().await;
            stop.cancel();
            call
        };

        let both = async { tokio::join!(start, silent) };
        let ended = tokio::time::timeout(Duration::from_secs(20), both).await;

        let (started, _call) = ended.expect("the enrollment went on after the stop");
        assert!(matches!(started, Ok(None)));
    }

    // The realm may already list the node of a call whose answer was lost, so the next start
    // has to name the same node and issuer key again.
    #[tokio::test]
    async fn lost_answer_repeats() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut secret = seed_secret(&listener);
        let storage = MemoryStorage::open();
        let mut calls = Vec::new();
        for enrollment in [1, 1, 4] {
            secret.enrollment_id.0 = enrollment;
            let env = settings_env(&[("ONBOARDING_SECRET", &secret.encode().unwrap())]);
            let stop = tokio_util::sync::CancellationToken::new();
            let settings = read_settings_from(&env).unwrap();
            let start = super::resolve_config(settings, storage.clone(), &stop);
            let (started, call) = tokio::join!(start, lost_answer(&listener));
            assert!(started.is_err(), "a start without an answer ends");
            calls.push((call["node_id"].clone(), call["issuer_public_key"].clone()));
        }
        assert_eq!(
            calls[0], calls[1],
            "the same enrollment names the same node"
        );
        assert_ne!(calls[0].0, calls[2].0, "another enrollment is another node");
    }
}
