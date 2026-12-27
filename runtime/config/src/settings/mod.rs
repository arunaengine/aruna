//! Parses operator settings from one explicit environment source without any other input.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

mod applets;
mod backends;
mod env;
mod extra_ca;
mod https;
mod names;
mod portal;
mod vfs;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use aruna_core::calls::HangLimits;
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::listener::{MAX_BODY_SIZE, S3ServerTimeouts};
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::search::MetadataSearchStorage;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::OidcProviderConfig;
use aruna_core::structs::storage::backends::NodeBackendsConfig;
use aruna_core::structs::storage::blob::{Backend, BackendConfig, BlobTimeoutConfig};
use aruna_core::telemetry::duration_ms;
use commonstorage::DatabaseKind;

use crate::{PortalConfig, RateLimitSettings, SetupError};
use applets::{applets_env, check_applets};
use backends::load_backends_config;
use env::{
    assistant_proxy_env, database_env, desktop_cors_env, disabled_features_env,
    event_recording_env, hang_limits_env, load_oidc_providers, load_sync_config, mcp_env,
    number_env, optional_nonempty_env, optional_public_url, parse_list_env, parse_node_labels,
    parse_number, persist_policy_env, positive_u64_env, query_image_env, rate_limits_env,
    registry_url_env, renamed_env, required_nonempty_env, required_var, rocrate_limits_env,
    search_storage_env, trusted_proxies_env,
};
use https::https_env;
use portal::portal_config_env;
use vfs::vfs_env;

pub use extra_ca::{EXTRA_CA_PATH, extra_ca_env};
pub use https::HttpsSettings;
pub use names::{UnknownName, is_known, unknown_env};
pub use vfs::VfsSettings;

pub(crate) use env::{invalid_config_value, normalize_env_value, validate_relay_urls};

const OPS_SOCKET_ADDR: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 3002);
const BOOTSTRAP_TIMEOUT_SECS: u64 = 120;
const SYNC_TIMEOUT_SECS: u64 = 60;

/// The operator-input source. Production reads the process environment (with
/// any `.env` already loaded into it); tests pass an explicit map.
pub trait SettingsEnv {
    fn var(&self, key: &str) -> Option<String>;
}

pub struct ProcessEnv;

impl SettingsEnv for ProcessEnv {
    fn var(&self, key: &str) -> Option<String> {
        dotenvy::var(key).ok()
    }
}

impl SettingsEnv for BTreeMap<String, String> {
    fn var(&self, key: &str) -> Option<String> {
        self.get(key).cloned()
    }
}

impl SettingsEnv for HashMap<String, String> {
    fn var(&self, key: &str) -> Option<String> {
        self.get(key).cloned()
    }
}

/// Environment-derived configuration. Reading it performs no network or storage
/// I/O and touches no global state, so a test can parse an explicit map.
pub struct Settings {
    pub storage_path: String,
    pub metadata_storage_path: String,
    pub metadata_search_storage: MetadataSearchStorage,
    /// The database of every store of the node, from `ARUNA_DATABASE`.
    pub database: DatabaseKind,
    pub fjall_persist_policy: FjallPersistPolicy,
    /// Block cache of the node database, from `ARUNA_FJALL_CACHE_MIB`.
    pub fjall_cache_bytes: u64,
    /// When a database call is reported as slow, from `ARUNA_FJALL_SLOW_CALL_MS`.
    pub fjall_slow_call: Duration,
    /// Where an earlier release kept its own document sync database, from
    /// `DOCUMENT_SYNC_STORAGE_PATH`. Nothing is stored there any more.
    pub old_sync_path: Option<PathBuf>,
    /// Writable disk directory of unnamed temporary spool files.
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
    /// Records every operation run and its events for replay, from `EVENT_RECORDING`; off by
    /// default.
    pub event_recording: bool,
    /// How long the runner waits for each adapter kind, from the `HANG_LIMIT_*_SECS` keys.
    pub hang_limits: HangLimits,
    pub portal_csp_origins: Vec<String>,
    pub p2p_addr: SocketAddr,
    pub additional_relay_urls: Vec<String>,
    pub max_uni_streams: Option<u64>,
    pub max_bidi_streams: Option<u64>,
    pub document_sync_runtime: DocumentSyncSettings,
    pub metadata_replication_factor: u32,
    /// `None` when `S3_HOST`/`S3_ADDRESS` are unset or empty: no S3 listener.
    pub s3_host: Option<String>,
    pub api_public_url: Option<String>,
    pub s3_public_url: Option<String>,
    /// Public URL of this node's portal, for the default federation settings.
    pub portal_public_url: Option<String>,
    /// `None` when `FEDERATION_REGISTRY_URL` is empty: no default registry.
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
    /// Features `ARUNA_DISABLED_FEATURES` turns off on this node; nothing turns them on here.
    pub disabled_features: BTreeSet<Feature>,
    /// `ARUNA_QUERY_JOB_IMAGE`: the node image query jobs run, pinned by its digest.
    pub query_job_image: Option<String>,
    pub node_labels: BTreeMap<String, String>,
    pub node_location: Option<String>,
    pub node_weight: Option<u32>,
    /// `None` unless `HTTPS_SOCKET_ADDRESS` turns native HTTPS on.
    pub https: Option<HttpsSettings>,
    /// The certificates that every outgoing connection trusts beside the system list.
    pub extra_roots: ExtraRoots,
    pub vfs: VfsSettings,
}

/// Document sync timings from the `DOCUMENT_SYNC_*_SECS` keys; `None` keeps the sync default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DocumentSyncSettings {
    pub connect_timeout: Option<Duration>,
    pub sync_io_timeout: Option<Duration>,
    pub resync_interval: Option<Duration>,
    pub resync_initial_backoff: Option<Duration>,
    pub resync_max_backoff: Option<Duration>,
    pub full_sweep_interval: Option<Duration>,
    /// Seconds after midnight of the full sweep.
    pub full_sweep_time: Option<Duration>,
}

impl std::fmt::Debug for Settings {
    /// Redacts the onboarding secret: parsed settings may be printed in an
    /// error path, and the secret is not diagnostic output.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Settings")
            .field("storage_path", &self.storage_path)
            .field("http_socket_addr", &self.http_socket_addr)
            .field("onboarding_secret", &self.onboarding_secret.is_some())
            .finish_non_exhaustive()
    }
}

/// Parses the process environment.
pub fn read_settings() -> Result<Settings, SetupError> {
    read_settings_from(&ProcessEnv)
}

/// Parses one explicit operator-input source.
pub fn read_settings_from(env: &dyn SettingsEnv) -> Result<Settings, SetupError> {
    let storage_path = match renamed_env(env, "DATABASE_DIR", "STORAGE_PATH") {
        Some(path) => path,
        None => required_nonempty_env(env, "DATABASE_DIR")?,
    };
    let metadata_storage_path = optional_nonempty_env(env, "CRAQLE_STORAGE_PATH")?
        .unwrap_or_else(|| format!("{storage_path}/craqle"));
    let metadata_search_storage = search_storage_env(env)?;
    let database = database_env(env)?;
    let fjall_persist_policy = persist_policy_env(env)?;
    let fjall_cache_mib = positive_u64_env(env, "ARUNA_FJALL_CACHE_MIB", CACHE_BYTES >> 20)?;
    let fjall_cache_bytes = fjall_cache_mib.saturating_mul(1 << 20);
    let slow_call_ms = duration_ms(SLOW_CALL);
    let slow_call_ms = positive_u64_env(env, "ARUNA_FJALL_SLOW_CALL_MS", slow_call_ms)?;
    let fjall_slow_call = Duration::from_millis(slow_call_ms);
    let old_sync_path =
        optional_nonempty_env(env, "DOCUMENT_SYNC_STORAGE_PATH")?.map(PathBuf::from);
    let document_sync_runtime = load_sync_config(env)?;
    let spool_path = optional_nonempty_env(env, "SPOOL_PATH")?
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(format!("{storage_path}/spool")));
    let blob_root = renamed_env(env, "CONTENT_DIR", "BLOB_ROOT")
        .unwrap_or_else(|| format!("{storage_path}/blobstore"));
    let blob_bucket_prefix = env.var("BLOB_BUCKET_PREFIX");

    let max_uni_streams = number_env(env, "MAX_CONCURRENT_UNI_STREAMS")?;
    let max_bidi_streams = number_env(env, "MAX_CONCURRENT_BIDI_STREAMS")?;

    let blob_bucket_size = number_env(env, "BLOB_MAX_BUCKET_SIZE")?.or(Some(100_000));
    let blob_multipart_bucket = env
        .var("BLOB_MULTIPART_BUCKET")
        .filter(|value| !value.trim().is_empty())
        .or(Some("uploaded-parts".to_string()));
    let connect_timeout_secs =
        number_env(env, "BLOB_CONTROL_PLANE_CONNECT_TIMEOUT_SECS")?.unwrap_or(30);
    let io_timeout_secs = number_env(env, "BLOB_CONTROL_PLANE_IO_TIMEOUT_SECS")?.unwrap_or(30);
    let transfer_idle_secs = number_env(env, "BLOB_TRANSFER_IDLE_TIMEOUT_SECS")?.unwrap_or(30 * 60);
    let bootstrap_timeout_secs = positive_u64_env(
        env,
        "ONBOARDING_BOOTSTRAP_TIMEOUT_SECS",
        BOOTSTRAP_TIMEOUT_SECS,
    )?;
    let sync_timeout_secs = positive_u64_env(
        env,
        "ONBOARDING_DOCUMENT_SYNC_TIMEOUT_SECS",
        SYNC_TIMEOUT_SECS,
    )?;
    let s3_timeouts = S3ServerTimeouts::default();
    let request_timeout_secs = positive_u64_env(
        env,
        "S3_INITIAL_REQUEST_TIMEOUT_SECS",
        s3_timeouts.initial_request.as_secs(),
    )?;
    let connection_idle_secs = positive_u64_env(
        env,
        "S3_CONNECTION_IDLE_TIMEOUT_SECS",
        s3_timeouts.connection_idle.as_secs(),
    )?;
    let stream_lifetime_secs = positive_u64_env(
        env,
        "S3_STREAM_LIFETIME_TIMEOUT_SECS",
        s3_timeouts.stream_lifetime.as_secs(),
    )?;
    let blob_timeouts = BlobTimeoutConfig {
        control_connect_timeout: Duration::from_secs(connect_timeout_secs),
        control_io_timeout: Duration::from_secs(io_timeout_secs),
        transfer_idle_timeout: Duration::from_secs(transfer_idle_secs),
    };
    let blob_backends = load_backends_config(
        env,
        BackendConfig {
            backend_type: Backend::FileSystem,
            root: blob_root.clone(),
            service_config: HashMap::new(),
            bucket_prefix: blob_bucket_prefix.clone(),
            max_bucket_size: blob_bucket_size,
            multipart_bucket: blob_multipart_bucket.clone(),
            timeouts: blob_timeouts,
        },
        blob_timeouts,
    )?;
    let http_socket_addr = SocketAddr::from_str(&required_var(env, "SOCKET_ADDRESS")?)?;
    let ops_socket_addr = env
        .var("OPS_SOCKET_ADDRESS")
        .filter(|value| !value.trim().is_empty())
        .map(|value| SocketAddr::from_str(value.trim()))
        .transpose()?
        .unwrap_or(OPS_SOCKET_ADDR);
    let max_body_size = number_env(env, "MAX_HTTP_BODY_SIZE")?.unwrap_or(MAX_BODY_SIZE);
    let cors_allowed_origins = parse_list_env(env, "CORS_ALLOWED_ORIGINS");
    let desktop_cors = desktop_cors_env(env);
    let mcp_enabled = mcp_env(env)?;
    let event_recording = event_recording_env(env)?;
    let hang_limits = hang_limits_env(env)?;
    let portal_csp_origins = parse_list_env(env, "PORTAL_CSP_EXTRA_ORIGINS");
    let p2p_addr = SocketAddr::from_str(
        &env.var("P2P_SOCKET_ADDRESS")
            .unwrap_or_else(|| http_socket_addr.to_string()),
    )?;
    let additional_relay_urls = parse_list_env(env, "P2P_ADDITIONAL_RELAY_URLS");
    validate_relay_urls("P2P_ADDITIONAL_RELAY_URLS", &additional_relay_urls)?;
    let metadata_replication_factor = number_env::<u32>(env, "METADATA_REPLICATION_FACTOR")?
        .unwrap_or(3)
        .max(1);
    let api_public_url = optional_public_url(env, "API_PUBLIC_URL")?;
    let s3_public_url = optional_public_url(env, "S3_PUBLIC_URL")?;
    let portal_public_url = optional_public_url(env, "PORTAL_PUBLIC_URL")?;
    let registry_url = registry_url_env(env)?;
    let trusted_proxies = trusted_proxies_env(env)?;
    let rocrate_limits = rocrate_limits_env(env)?;
    let applets = applets_env(env)?;
    let rate_limits = rate_limits_env(env)?;
    // Devices may omit both S3 values, but supplying only one is always invalid.
    // The node identity later decides whether the listener is required.
    let (s3_host, s3_address) = match (
        optional_nonempty_env(env, "S3_HOST")?,
        optional_nonempty_env(env, "S3_ADDRESS")?,
    ) {
        (Some(host), Some(address)) => {
            SocketAddr::from_str(&address)?;
            (Some(host), Some(address))
        }
        (None, None) => (None, None),
        (Some(_), None) => return Err(SetupError::MissingConfigValue("S3_ADDRESS")),
        (None, Some(_)) => return Err(SetupError::MissingConfigValue("S3_HOST")),
    };
    let node_labels = parse_node_labels(env)?;
    let node_location = env
        .var("ARUNA_NODE_LOCATION")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let node_weight = optional_nonempty_env(env, "ARUNA_NODE_WEIGHT")?
        .map(|value| parse_number("ARUNA_NODE_WEIGHT", value.trim()))
        .transpose()?;
    let realm_description = env
        .var("REALM_DESCRIPTION")
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "Aruna Realm".to_string());
    let onboarding_secret = env
        .var("ONBOARDING_SECRET")
        .filter(|value| !value.trim().is_empty());
    let oidc_providers = load_oidc_providers(env)?;
    let portal = portal_config_env(env)?;
    let assistant_proxy = assistant_proxy_env(env)?;
    let disabled_features = disabled_features_env(env)?;
    let query_job_image = query_image_env(env)?;
    let vfs = vfs_env(env, &storage_path)?;
    // The SPA is served from another origin than the API, so it cannot reach a
    // relative API path and needs the advertised one.
    if matches!(portal, PortalConfig::Artifact { .. }) && api_public_url.is_none() {
        return Err(SetupError::MissingConfigValue("API_PUBLIC_URL"));
    }

    let mut settings = Settings {
        storage_path,
        metadata_storage_path,
        metadata_search_storage,
        database,
        fjall_persist_policy,
        fjall_cache_bytes,
        fjall_slow_call,
        old_sync_path,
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
        event_recording,
        hang_limits,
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
        https: None,
        extra_roots: extra_ca_env(env)?,
        vfs,
    };
    settings.https = https_env(env, &mut settings)?;
    check_applets(&mut settings)?;
    Ok(settings)
}
