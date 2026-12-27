//! Environment variable parsers and validators shared across node settings modules.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::num::ParseIntError;
use std::str::FromStr;
use std::time::Duration;

use aruna_core::calls::HangLimits;
use aruna_core::federation::valid_federation_url;
use aruna_core::persistence::FjallPersistPolicy;
use aruna_core::search::MetadataSearchStorage;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::OidcProviderConfig;
use aruna_core::structs::storage::node_info::{
    CLASS_LABEL_PREFIX, KIND_LABEL_KEY, LOCATION_LABEL_KEY,
};

use commonstorage::DatabaseKind;

use super::{DocumentSyncSettings, SettingsEnv};
use crate::{RateLimitSettings, SetupError};

/// The global registry every realm uses unless `FEDERATION_REGISTRY_URL` replaces it.
const DEFAULT_REGISTRY_URL: &str = "https://registry.aruna-engine.org";

pub(super) fn required_var(env: &dyn SettingsEnv, key: &'static str) -> Result<String, SetupError> {
    env.var(key).ok_or(SetupError::MissingConfigValue(key))
}

pub(crate) fn normalize_env_value(value: &str) -> String {
    value.trim().to_ascii_lowercase().replace('-', "_")
}

pub(crate) fn invalid_config_value(
    key: &'static str,
    value: impl Into<String>,
    message: impl std::fmt::Display,
) -> SetupError {
    SetupError::InvalidConfigValue {
        key,
        value: value.into(),
        message: message.to_string(),
    }
}

pub(super) fn search_storage_env(
    env: &dyn SettingsEnv,
) -> Result<MetadataSearchStorage, SetupError> {
    const KEY: &str = "CRAQLE_SEARCH_STORAGE";
    let Some(value) = env.var(KEY) else {
        return Ok(MetadataSearchStorage::Disk);
    };

    match normalize_env_value(&value).as_str() {
        "disk" => Ok(MetadataSearchStorage::Disk),
        "memory" | "in_memory" | "ram" => Ok(MetadataSearchStorage::Memory),
        _ => Err(invalid_config_value(
            KEY,
            value,
            "expected one of: disk, memory",
        )),
    }
}

/// The database of every store of the node; only a durable one can be named.
pub(super) fn database_env(env: &dyn SettingsEnv) -> Result<DatabaseKind, SetupError> {
    const KEY: &str = "ARUNA_DATABASE";
    let Some(value) = env.var(KEY) else {
        return Ok(DatabaseKind::default());
    };
    value.parse::<DatabaseKind>().map_err(|_| {
        let known: Vec<_> = DatabaseKind::DURABLE
            .iter()
            .map(|kind| kind.label())
            .collect();
        let message = format!("expected one of: {}", known.join(", "));
        invalid_config_value(KEY, value, message)
    })
}

pub(super) fn persist_policy_env(env: &dyn SettingsEnv) -> Result<FjallPersistPolicy, SetupError> {
    const KEY: &str = "ARUNA_FJALL_PERSIST_MODE";
    let Some(value) = env.var(KEY) else {
        return Ok(FjallPersistPolicy::default());
    };

    value
        .parse::<FjallPersistPolicy>()
        .map_err(|_| invalid_config_value(KEY, value, "expected one of: buffer, sync_all"))
}

/// An integer setting whose error names the key; unset keeps the caller's default.
pub(super) fn number_env<T: FromStr<Err = ParseIntError>>(
    env: &dyn SettingsEnv,
    key: &'static str,
) -> Result<Option<T>, SetupError> {
    env.var(key)
        .map(|value| parse_number(key, &value))
        .transpose()
}

pub(super) fn parse_number<T: FromStr<Err = ParseIntError>>(
    key: &'static str,
    value: &str,
) -> Result<T, SetupError> {
    value
        .parse()
        .map_err(|error| invalid_config_value(key, value, error))
}

pub(super) fn positive_u64_env(
    env: &dyn SettingsEnv,
    key: &'static str,
    default: u64,
) -> Result<u64, SetupError> {
    let Some(value) = optional_nonempty_env(env, key)? else {
        return Ok(default);
    };
    let parsed = value
        .parse::<u64>()
        .map_err(|error| invalid_config_value(key, &value, error))?;
    if parsed == 0 {
        return Err(invalid_config_value(
            key,
            value,
            "must be greater than zero",
        ));
    }
    Ok(parsed)
}

pub(super) fn positive_u32_env(
    env: &dyn SettingsEnv,
    key: &'static str,
    default: u32,
) -> Result<u32, SetupError> {
    let Some(value) = optional_nonempty_env(env, key)? else {
        return Ok(default);
    };
    let parsed = value
        .parse::<u32>()
        .map_err(|error| invalid_config_value(key, &value, error))?;
    if parsed == 0 {
        return Err(invalid_config_value(
            key,
            value,
            "must be greater than zero",
        ));
    }
    Ok(parsed)
}

pub(super) fn rocrate_limits_env(env: &dyn SettingsEnv) -> Result<RoCrateLimits, SetupError> {
    let defaults = RoCrateLimits::default();
    let limits = RoCrateLimits {
        direct_upload_bytes: positive_u64_env(
            env,
            "ROCRATE_DIRECT_UPLOAD_BYTES",
            defaults.direct_upload_bytes,
        )?,
        import_source_bytes: positive_u64_env(
            env,
            "ROCRATE_IMPORT_SOURCE_BYTES",
            defaults.import_source_bytes,
        )?,
        expanded_import_bytes: positive_u64_env(
            env,
            "ROCRATE_EXPANDED_IMPORT_BYTES",
            defaults.expanded_import_bytes,
        )?,
        export_artifact_bytes: positive_u64_env(
            env,
            "ROCRATE_EXPORT_ARTIFACT_BYTES",
            defaults.export_artifact_bytes,
        )?,
        max_entries: positive_u64_env(env, "ROCRATE_MAX_ENTRIES", defaults.max_entries)?,
        metadata_bytes: positive_u64_env(env, "ROCRATE_METADATA_BYTES", defaults.metadata_bytes)?,
        key_bytes: positive_u64_env(env, "ROCRATE_KEY_BYTES", defaults.key_bytes)?,
        upload_retention_ms: positive_u64_env(
            env,
            "ROCRATE_UPLOAD_RETENTION_MS",
            defaults.upload_retention_ms,
        )?,
        artifact_retention_ms: positive_u64_env(
            env,
            "ROCRATE_JOB_RETENTION_MS",
            defaults.artifact_retention_ms,
        )?,
        max_active_jobs: positive_u32_env(
            env,
            "ROCRATE_MAX_ACTIVE_JOBS",
            defaults.max_active_jobs,
        )?,
        holder_ttl_ms: positive_u64_env(env, "ROCRATE_HOLDER_TTL_MS", defaults.holder_ttl_ms)?,
        holder_refresh_ms: positive_u64_env(
            env,
            "ROCRATE_HOLDER_REFRESH_MS",
            defaults.holder_refresh_ms,
        )?,
    };
    if limits.holder_refresh_ms >= limits.holder_ttl_ms {
        return Err(invalid_config_value(
            "ROCRATE_HOLDER_REFRESH_MS",
            limits.holder_refresh_ms.to_string(),
            "must be less than ROCRATE_HOLDER_TTL_MS",
        ));
    }
    Ok(limits)
}

pub(super) fn rate_limits_env(env: &dyn SettingsEnv) -> Result<RateLimitSettings, SetupError> {
    let defaults = RateLimitSettings::default();
    Ok(RateLimitSettings {
        ip_per_minute: positive_u32_env(env, "RATE_LIMIT_IP_PER_MINUTE", defaults.ip_per_minute)?,
        ip_burst: positive_u32_env(env, "RATE_LIMIT_IP_BURST", defaults.ip_burst)?,
        principal_per_minute: positive_u32_env(
            env,
            "RATE_LIMIT_PRINCIPAL_PER_MINUTE",
            defaults.principal_per_minute,
        )?,
        principal_burst: positive_u32_env(
            env,
            "RATE_LIMIT_PRINCIPAL_BURST",
            defaults.principal_burst,
        )?,
        s3_max_connections: positive_u32_env(
            env,
            "S3_MAX_CONNECTIONS",
            defaults.s3_max_connections,
        )?,
        s3_max_requests: positive_u32_env(
            env,
            "S3_MAX_CONCURRENT_REQUESTS",
            defaults.s3_max_requests,
        )?,
    })
}

pub(super) fn optional_nonempty_env(
    env: &dyn SettingsEnv,
    key: &'static str,
) -> Result<Option<String>, SetupError> {
    match env.var(key) {
        Some(value) if value.trim().is_empty() => Ok(None),
        Some(value) => Ok(Some(value)),
        None => Ok(None),
    }
}

/// The value of `key`, or that of `old`, the name of this setting in release 3.0.0-alpha.159.
pub(super) fn renamed_env(
    env: &dyn SettingsEnv,
    key: &'static str,
    old: &'static str,
) -> Option<String> {
    let value = |key| env.var(key).filter(|value| !value.trim().is_empty());
    value(key).or_else(|| {
        let value = value(old)?;
        tracing::warn!("{old} is named {key} now. The old name still works");
        Some(value)
    })
}

pub(super) fn required_nonempty_env(
    env: &dyn SettingsEnv,
    key: &'static str,
) -> Result<String, SetupError> {
    match env.var(key) {
        Some(value) if !value.trim().is_empty() => Ok(value),
        Some(value) => Err(invalid_config_value(key, value, "must not be empty")),
        None => Err(SetupError::MissingConfigValue(key)),
    }
}

/// `TRUSTED_PROXIES` is a comma-separated list of CIDR networks or bare IPs
/// whose `x-forwarded-*` headers the node honors. Empty trusts no proxy.
pub(super) fn trusted_proxies_env(env: &dyn SettingsEnv) -> Result<Vec<ipnet::IpNet>, SetupError> {
    let Some(value) = optional_nonempty_env(env, "TRUSTED_PROXIES")? else {
        return Ok(Vec::new());
    };
    value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            entry
                .parse::<ipnet::IpNet>()
                .or_else(|_| entry.parse::<std::net::IpAddr>().map(ipnet::IpNet::from))
                .map_err(|error| invalid_config_value("TRUSTED_PROXIES", entry, error))
        })
        .collect()
}

pub(super) fn optional_public_url(
    env: &dyn SettingsEnv,
    key: &'static str,
) -> Result<Option<String>, SetupError> {
    let value = optional_nonempty_env(env, key)?;
    if let Some(url) = &value {
        validate_public_url(key, url)?;
    }
    Ok(value)
}

fn validate_public_url(key: &'static str, value: &str) -> Result<(), SetupError> {
    let url =
        reqwest::Url::parse(value).map_err(|error| invalid_config_value(key, value, error))?;
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(invalid_config_value(
            key,
            value,
            "expected an absolute HTTP or HTTPS URL with a host",
        ));
    }
    Ok(())
}

/// An empty `FEDERATION_REGISTRY_URL` turns the registry off; unset keeps the global default.
pub(super) fn registry_url_env(env: &dyn SettingsEnv) -> Result<Option<reqwest::Url>, SetupError> {
    const KEY: &str = "FEDERATION_REGISTRY_URL";
    let value = env
        .var(KEY)
        .unwrap_or_else(|| DEFAULT_REGISTRY_URL.to_string());
    if value.trim().is_empty() {
        return Ok(None);
    }
    let url = reqwest::Url::parse(value.trim())
        .map_err(|error| invalid_config_value(KEY, &value, error))?;
    if !valid_federation_url(&url) {
        return Err(invalid_config_value(
            KEY,
            value,
            "expected an HTTPS URL, or HTTP to a loopback host",
        ));
    }
    Ok(Some(url))
}

pub(super) fn normalize_sha256_env(key: &'static str, value: &str) -> Result<String, SetupError> {
    let trimmed = value.trim();
    if trimmed.len() != 64 || !trimmed.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(invalid_config_value(
            key,
            value,
            "expected 64 hex characters",
        ));
    }
    Ok(trimmed.to_ascii_lowercase())
}

pub(super) fn parse_list_env(env: &dyn SettingsEnv, key: &str) -> Vec<String> {
    env.var(key)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
        .collect()
}

/// `DESKTOP_CORS` opts out of the always-on desktop origin admission.
pub(super) fn desktop_cors_env(env: &dyn SettingsEnv) -> bool {
    !matches!(
        env.var("DESKTOP_CORS")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "off" | "false" | "0" | "no"
    )
}

pub(super) fn assistant_proxy_env(env: &dyn SettingsEnv) -> Result<bool, SetupError> {
    let Some(value) = optional_nonempty_env(env, "ASSISTANT_PROXY")? else {
        return Ok(true);
    };
    match normalize_env_value(&value).as_str() {
        "enabled" => Ok(true),
        "disabled" => Ok(false),
        _ => Err(invalid_config_value(
            "ASSISTANT_PROXY",
            value,
            "expected enabled or disabled",
        )),
    }
}

/// Query jobs run the node image by digest, so every attempt runs the same build.
pub(super) fn query_image_env(env: &dyn SettingsEnv) -> Result<Option<String>, SetupError> {
    const KEY: &str = "ARUNA_QUERY_JOB_IMAGE";
    let Some(image) = optional_nonempty_env(env, KEY)? else {
        return Ok(None);
    };
    match aruna_core::applet::settings::image_pinned(&image) {
        true => Ok(Some(image)),
        false => Err(invalid_config_value(
            KEY,
            image,
            "expected an image@sha256:digest",
        )),
    }
}

/// A comma-separated list of feature keys; an unknown key fails the start.
pub(super) fn disabled_features_env(
    env: &dyn SettingsEnv,
) -> Result<BTreeSet<Feature>, SetupError> {
    const KEY: &str = "ARUNA_DISABLED_FEATURES";
    let Some(value) = optional_nonempty_env(env, KEY)? else {
        return Ok(BTreeSet::new());
    };
    (value.split(',').map(str::trim))
        .filter(|name| !name.is_empty())
        .map(|name| {
            Feature::from_name(name)
                .ok_or_else(|| invalid_config_value(KEY, name, "expected a feature key"))
        })
        .collect()
}

pub(super) fn mcp_env(env: &dyn SettingsEnv) -> Result<bool, SetupError> {
    const KEY: &str = "MCP";
    match env.var(KEY).as_deref().map(normalize_env_value) {
        None => Ok(true),
        Some(value) if value == "enabled" => Ok(true),
        Some(value) if value == "disabled" => Ok(false),
        Some(value) => Err(invalid_config_value(
            KEY,
            value,
            "expected one of: enabled, disabled",
        )),
    }
}

/// The runner's hang limits; each key takes seconds or `off`, unset keys keep the defaults.
pub(super) fn hang_limits_env(env: &dyn SettingsEnv) -> Result<HangLimits, SetupError> {
    let defaults = HangLimits::DEFAULT;
    Ok(HangLimits {
        storage: hang_limit_env(env, "HANG_LIMIT_STORAGE_SECS", defaults.storage)?,
        net: hang_limit_env(env, "HANG_LIMIT_NET_SECS", defaults.net)?,
        metadata: hang_limit_env(env, "HANG_LIMIT_METADATA_SECS", defaults.metadata)?,
        task: hang_limit_env(env, "HANG_LIMIT_TASK_SECS", defaults.task)?,
        staging_source: hang_limit_env(env, "HANG_LIMIT_STAGING_SECS", defaults.staging_source)?,
    })
}

fn hang_limit_env(
    env: &dyn SettingsEnv,
    key: &'static str,
    default: Option<Duration>,
) -> Result<Option<Duration>, SetupError> {
    let Some(value) = optional_nonempty_env(env, key)? else {
        return Ok(default);
    };
    if normalize_env_value(&value) == "off" {
        return Ok(None);
    }
    match value.parse::<u64>() {
        Ok(0) => Err(invalid_config_value(
            key,
            value,
            "must be greater than zero or off",
        )),
        Ok(seconds) => Ok(Some(Duration::from_secs(seconds))),
        Err(error) => Err(invalid_config_value(key, value, error)),
    }
}

pub(super) fn event_recording_env(env: &dyn SettingsEnv) -> Result<bool, SetupError> {
    const KEY: &str = "EVENT_RECORDING";
    match env.var(KEY).as_deref().map(normalize_env_value) {
        None => Ok(false),
        Some(value) if value == "enabled" => Ok(true),
        Some(value) if value == "disabled" => Ok(false),
        Some(value) => Err(invalid_config_value(
            KEY,
            value,
            "expected one of: enabled, disabled",
        )),
    }
}

pub(super) fn socket_env(
    env: &dyn SettingsEnv,
    key: &'static str,
) -> Result<Option<SocketAddr>, SetupError> {
    optional_nonempty_env(env, key)?
        .map(|value| {
            SocketAddr::from_str(value.trim())
                .map_err(|error| invalid_config_value(key, &value, error))
        })
        .transpose()
}

pub(super) fn toggle_env(env: &dyn SettingsEnv, key: &'static str) -> Result<bool, SetupError> {
    let Some(value) = optional_nonempty_env(env, key)? else {
        return Ok(false);
    };
    match normalize_env_value(&value).as_str() {
        "enabled" => Ok(true),
        "disabled" => Ok(false),
        _ => Err(invalid_config_value(
            key,
            value,
            "expected one of: enabled, disabled",
        )),
    }
}

/// Parses the placement-map initialization/onboarding input `ARUNA_NODE_LABELS`
/// in `k=v,k2=v2` form. Rejects malformed pairs and every derived-only label,
/// which the owning node stamps for itself.
pub(super) fn parse_node_labels(
    env: &dyn SettingsEnv,
) -> Result<BTreeMap<String, String>, SetupError> {
    const KEY: &str = "ARUNA_NODE_LABELS";
    let raw = env.var(KEY).unwrap_or_default();
    let mut labels = BTreeMap::new();
    for pair in raw
        .split(',')
        .map(str::trim)
        .filter(|pair| !pair.is_empty())
    {
        let (label_key, label_value) = pair
            .split_once('=')
            .ok_or_else(|| invalid_config_value(KEY, pair, "expected key=value"))?;
        let label_key = label_key.trim();
        let label_value = label_value.trim();
        if label_key.is_empty() {
            return Err(invalid_config_value(KEY, pair, "empty label key"));
        }
        if label_key == KIND_LABEL_KEY {
            return Err(invalid_config_value(
                KEY,
                pair,
                format!("{KIND_LABEL_KEY} is a reserved derived label"),
            ));
        }
        if label_key == LOCATION_LABEL_KEY {
            return Err(invalid_config_value(
                KEY,
                pair,
                format!("{LOCATION_LABEL_KEY} is derived from ARUNA_NODE_LOCATION"),
            ));
        }
        if label_key.starts_with(CLASS_LABEL_PREFIX) {
            return Err(invalid_config_value(
                KEY,
                pair,
                format!("{CLASS_LABEL_PREFIX}* labels are derived from the backends file"),
            ));
        }
        labels.insert(label_key.to_string(), label_value.to_string());
    }
    Ok(labels)
}

pub(super) fn load_sync_config(env: &dyn SettingsEnv) -> Result<DocumentSyncSettings, SetupError> {
    Ok(DocumentSyncSettings {
        connect_timeout: duration_secs_env(env, "DOCUMENT_SYNC_CONNECT_TIMEOUT_SECS")?,
        sync_io_timeout: duration_secs_env(env, "DOCUMENT_SYNC_IO_TIMEOUT_SECS")?,
        resync_interval: duration_secs_env(env, "DOCUMENT_SYNC_RESYNC_INTERVAL_SECS")?,
        resync_initial_backoff: duration_secs_env(
            env,
            "DOCUMENT_SYNC_RESYNC_INITIAL_BACKOFF_SECS",
        )?,
        resync_max_backoff: duration_secs_env(env, "DOCUMENT_SYNC_RESYNC_MAX_BACKOFF_SECS")?,
        full_sweep_interval: duration_secs_env(env, "DOCUMENT_SYNC_FULL_SWEEP_INTERVAL_SECS")?,
        full_sweep_time: duration_secs_env(env, "DOCUMENT_SYNC_FULL_SWEEP_TIME_OF_DAY_SECS")?,
    })
}

fn duration_secs_env(
    env: &dyn SettingsEnv,
    key: &'static str,
) -> Result<Option<Duration>, SetupError> {
    let Some(value) = env.var(key) else {
        return Ok(None);
    };
    let seconds = value
        .parse::<u64>()
        .map_err(|error| invalid_config_value(key, value, error))?;
    Ok(Some(Duration::from_secs(seconds)))
}

pub(super) fn load_oidc_providers(
    env: &dyn SettingsEnv,
) -> Result<Vec<OidcProviderConfig>, SetupError> {
    let Some(provider_ids) = env.var("OIDC_PROVIDER_IDS") else {
        return Ok(Vec::new());
    };

    let mut seen = BTreeSet::new();
    provider_ids
        .split(',')
        .map(str::trim)
        .filter(|provider_id| !provider_id.is_empty() && seen.insert(*provider_id))
        .map(|provider_id| {
            let env_prefix = provider_id.to_ascii_uppercase().replace('-', "_");
            Ok(OidcProviderConfig {
                id: provider_id.to_string(),
                issuer: required_dynamic_var(env, &format!("OIDC_{env_prefix}_ISSUER"))?,
                audience: required_dynamic_var(env, &format!("OIDC_{env_prefix}_AUDIENCE"))?,
                discovery_url: required_dynamic_var(
                    env,
                    &format!("OIDC_{env_prefix}_DISCOVERY_URL"),
                )?,
            })
        })
        .collect()
}

fn required_dynamic_var(env: &dyn SettingsEnv, key: &str) -> Result<String, SetupError> {
    env.var(key)
        .ok_or_else(|| SetupError::MissingProviderValue(key.to_string()))
}

/// Rejects a relay list entry that is not a valid relay URL.
/// Accepts what iroh accepts as a relay: stored realm configs are read with the
/// same check, so a stricter one could stop a node from starting on its own config.
pub(crate) fn validate_relay_urls(key: &'static str, urls: &[String]) -> Result<(), SetupError> {
    for url in urls {
        url.parse::<iroh::RelayUrl>()
            .map_err(|error| invalid_config_value(key, url, error))?;
    }
    Ok(())
}
