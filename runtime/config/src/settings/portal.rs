//! Portal serving, login chooser, landing page and legal document settings.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;

use aruna_wire::portal::{LegalDocument, LegalSource, PortalLogin};

use super::SettingsEnv;
use super::env::{
    invalid_config_value, normalize_env_value, normalize_sha256_env, optional_nonempty_env,
    required_nonempty_env,
};
use crate::{PortalArtifactConfig, PortalConfig, SetupError};

pub(super) fn portal_config_env(env: &dyn SettingsEnv) -> Result<PortalConfig, SetupError> {
    const MODE_KEY: &str = "PORTAL_MODE";
    let Some(mode) = env.var(MODE_KEY) else {
        return Ok(PortalConfig::Disabled);
    };

    match normalize_env_value(&mode).as_str() {
        "disabled" => Ok(PortalConfig::Disabled),
        "artifact" => {
            let artifact_url = optional_nonempty_env(env, "PORTAL_ARTIFACT_URL")?;
            if let Some(artifact_url) = &artifact_url {
                reqwest::Url::parse(artifact_url).map_err(|error| {
                    invalid_config_value("PORTAL_ARTIFACT_URL", artifact_url, error)
                })?;
            }
            let artifact_sha256 = optional_nonempty_env(env, "PORTAL_ARTIFACT_SHA256")?
                .map(|value| normalize_sha256_env("PORTAL_ARTIFACT_SHA256", &value))
                .transpose()?;
            let portal_dir = PathBuf::from(required_nonempty_env(env, "PORTAL_DIR")?);
            const ADDRESS_KEY: &str = "PORTAL_SOCKET_ADDRESS";
            let address = required_nonempty_env(env, ADDRESS_KEY)?;
            let socket_addr = SocketAddr::from_str(address.trim())
                .map_err(|error| invalid_config_value(ADDRESS_KEY, address, error))?;
            Ok(PortalConfig::Artifact {
                artifact: PortalArtifactConfig {
                    artifact_url,
                    artifact_sha256,
                    portal_dir,
                },
                socket_addr,
                login: portal_login_env(env)?,
                landing: portal_landing_env(env)?,
                legal: portal_legal_env(env)?,
            })
        }
        _ => Err(invalid_config_value(
            MODE_KEY,
            mode,
            "expected one of: disabled, artifact",
        )),
    }
}

/// `PORTAL_LOGIN` is the portal's login chooser as JSON; unset keeps the plain realm sign-in.
fn portal_login_env(env: &dyn SettingsEnv) -> Result<Option<PortalLogin>, SetupError> {
    const KEY: &str = "PORTAL_LOGIN";
    let Some(value) = optional_nonempty_env(env, KEY)? else {
        return Ok(None);
    };
    let login: PortalLogin = serde_json::from_str(&value)
        .map_err(|error| invalid_config_value(KEY, value.clone(), error))?;
    if login
        .options
        .iter()
        .any(|option| option.name.trim().is_empty())
    {
        return Err(invalid_config_value(
            KEY,
            value,
            "every option needs a name",
        ));
    }
    for option in &login.options {
        if option
            .provider
            .as_ref()
            .is_some_and(|id| id.trim().is_empty())
        {
            return Err(invalid_config_value(
                KEY,
                value,
                "provider must not be empty",
            ));
        }
        let bridge = option.bridge.as_deref().map(reqwest::Url::parse);
        if bridge.is_some_and(|url| !url.is_ok_and(|url| url.scheme() == "https")) {
            return Err(invalid_config_value(
                KEY,
                value,
                "bridge must be an HTTPS URL",
            ));
        }
    }
    Ok(Some(login))
}

/// `PORTAL_LANDING` keeps (`enabled`, the default) or hides (`disabled`) the landing page.
fn portal_landing_env(env: &dyn SettingsEnv) -> Result<bool, SetupError> {
    const KEY: &str = "PORTAL_LANDING";
    let Some(value) = optional_nonempty_env(env, KEY)? else {
        return Ok(true);
    };
    match normalize_env_value(&value).as_str() {
        "enabled" => Ok(true),
        "disabled" => Ok(false),
        _ => Err(invalid_config_value(
            KEY,
            value,
            "expected enabled or disabled",
        )),
    }
}

/// One `PORTAL_LEGAL` entry as the operator writes it.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LegalEntry {
    label: String,
    url: Option<String>,
    file: Option<PathBuf>,
}

/// `PORTAL_LEGAL` lists the legal documents as JSON; each `file` is read once, at startup.
fn portal_legal_env(env: &dyn SettingsEnv) -> Result<Vec<LegalDocument>, SetupError> {
    const KEY: &str = "PORTAL_LEGAL";
    let Some(value) = optional_nonempty_env(env, KEY)? else {
        return Ok(Vec::new());
    };
    let entries: Vec<LegalEntry> = serde_json::from_str(&value)
        .map_err(|error| invalid_config_value(KEY, value.clone(), error))?;
    entries
        .into_iter()
        .map(|entry| {
            legal_document(entry).map_err(|error| invalid_config_value(KEY, value.clone(), error))
        })
        .collect()
}

fn legal_document(entry: LegalEntry) -> Result<LegalDocument, String> {
    if entry.label.trim().is_empty() {
        return Err("every document needs a label".to_string());
    }
    let source = match (entry.url, entry.file) {
        // The parser repairs input such as `https:/host`; serve its canonical form, not the input.
        (Some(url), None) => match reqwest::Url::parse(&url) {
            Ok(parsed) if parsed.scheme() == "https" => LegalSource::Url(parsed.into()),
            _ => return Err(format!("the url of {} must be an HTTPS URL", entry.label)),
        },
        (None, Some(file)) => match std::fs::read_to_string(&file) {
            Ok(text) => LegalSource::Markdown(text),
            Err(error) => return Err(format!("cannot read {}: {error}", file.display())),
        },
        _ => return Err(format!("{} needs exactly one of url and file", entry.label)),
    };
    Ok(LegalDocument {
        label: entry.label,
        source,
    })
}
