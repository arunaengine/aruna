//! Native HTTPS listener settings and routed public origin validation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;

use aruna_core::listener::{HostRoutes, cors_allows};

use super::env::{invalid_config_value, optional_nonempty_env, required_nonempty_env};
use super::{Settings, SettingsEnv};
use crate::{PortalConfig, SetupError};

/// Native HTTPS: the listener, the certificate files and the routed public origins.
#[derive(Clone, Debug)]
pub struct HttpsSettings {
    pub address: SocketAddr,
    pub certificate: PathBuf,
    pub key: PathBuf,
    pub ca: Option<PathBuf>,
    pub redirect: Option<SocketAddr>,
    pub routes: HostRoutes,
}

/// Settings that only native HTTPS reads; each needs `HTTPS_SOCKET_ADDRESS`.
pub(super) const HTTPS_KEYS: [&str; 4] = [
    "HTTPS_CERTIFICATE_PATH",
    "HTTPS_KEY_PATH",
    "HTTPS_CA_PATH",
    "REDIRECT_SOCKET_ADDRESS",
];

/// Native HTTPS settings, checked against the public URLs they route. In native
/// mode `S3_HOST` is stored in lower case, as the S3 parser compares it exactly.
pub(super) fn https_env(
    env: &dyn SettingsEnv,
    settings: &mut Settings,
) -> Result<Option<HttpsSettings>, SetupError> {
    const ADDRESS_KEY: &str = "HTTPS_SOCKET_ADDRESS";
    let Some(address) = optional_nonempty_env(env, ADDRESS_KEY)? else {
        for key in HTTPS_KEYS {
            if let Some(value) = optional_nonempty_env(env, key)? {
                return Err(invalid_config_value(
                    key,
                    value,
                    "needs HTTPS_SOCKET_ADDRESS",
                ));
            }
        }
        return Ok(None);
    };
    let address = SocketAddr::from_str(address.trim())
        .map_err(|error| invalid_config_value(ADDRESS_KEY, &address, error))?;
    let certificate = PathBuf::from(required_nonempty_env(env, "HTTPS_CERTIFICATE_PATH")?);
    let key = PathBuf::from(required_nonempty_env(env, "HTTPS_KEY_PATH")?);
    let ca = optional_nonempty_env(env, "HTTPS_CA_PATH")?.map(PathBuf::from);
    let redirect = match optional_nonempty_env(env, "REDIRECT_SOCKET_ADDRESS")? {
        Some(value) => Some(
            SocketAddr::from_str(value.trim())
                .map_err(|error| invalid_config_value("REDIRECT_SOCKET_ADDRESS", &value, error))?,
        ),
        None => None,
    };
    if redirect == Some(address) {
        return Err(invalid_config_value(
            "REDIRECT_SOCKET_ADDRESS",
            address.to_string(),
            "must differ from HTTPS_SOCKET_ADDRESS",
        ));
    }
    let api = https_origin("API_PUBLIC_URL", settings.api_public_url.as_deref())?;
    let s3 = match settings.s3_host {
        Some(_) => Some(https_origin(
            "S3_PUBLIC_URL",
            settings.s3_public_url.as_deref(),
        )?),
        None => None,
    };
    let portal = match settings.portal {
        PortalConfig::Artifact { .. } => Some(https_origin(
            "PORTAL_PUBLIC_URL",
            settings.portal_public_url.as_deref(),
        )?),
        PortalConfig::Disabled => None,
    };
    if let (Some(s3), Some(s3_host)) = (&s3, settings.s3_host.as_mut()) {
        let lowered = s3_host.to_ascii_lowercase();
        let host = lowered.split(':').next().unwrap_or_default();
        if Some(host) != s3.host_str() {
            return Err(invalid_config_value(
                "S3_HOST",
                s3_host.as_str(),
                "must name the host of S3_PUBLIC_URL with native HTTPS",
            ));
        }
        *s3_host = lowered;
    }
    check_hosts(&api, s3.as_ref(), portal.as_ref())?;
    if let Some(portal) = &portal {
        let origin = portal.origin().ascii_serialization();
        let allowed = settings.cors_allowed_origins.iter().map(String::as_str);
        if !cors_allows(allowed, &origin) {
            return Err(invalid_config_value(
                "CORS_ALLOWED_ORIGINS",
                settings.cors_allowed_origins.join(","),
                format!("must allow the portal origin {origin}"),
            ));
        }
    }
    Ok(Some(HttpsSettings {
        address,
        certificate,
        key,
        ca,
        redirect,
        routes: HostRoutes::new(&api, s3.as_ref(), portal.as_ref()),
    }))
}

/// A routed public URL must be an HTTPS origin with a DNS host: no user, path,
/// query or fragment, so URLs built from it match what native HTTPS serves.
fn https_origin(key: &'static str, value: Option<&str>) -> Result<reqwest::Url, SetupError> {
    let value = value.ok_or(SetupError::MissingConfigValue(key))?;
    let url =
        reqwest::Url::parse(value).map_err(|error| invalid_config_value(key, value, error))?;
    let origin = url.scheme() == "https"
        && url.domain().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(url.path(), "" | "/")
        && url.query().is_none()
        && url.fragment().is_none();
    match origin {
        true => Ok(url),
        false => Err(invalid_config_value(
            key,
            value,
            "native HTTPS needs an https origin with a DNS host and no path, query or user",
        )),
    }
}

/// Every route needs its own host, and S3 owns the subdomains of its host.
fn check_hosts(
    api: &reqwest::Url,
    s3: Option<&reqwest::Url>,
    portal: Option<&reqwest::Url>,
) -> Result<(), SetupError> {
    let host = |url: &reqwest::Url| url.host_str().unwrap_or_default().to_string();
    let s3_host = s3.map(host);
    let named = [("API_PUBLIC_URL", Some(api)), ("PORTAL_PUBLIC_URL", portal)];
    for (key, url) in named {
        let Some(url) = url else { continue };
        let own = host(url);
        let clashes = s3_host
            .as_deref()
            .is_some_and(|s3| own == s3 || own.ends_with(&format!(".{s3}")))
            || (key == "PORTAL_PUBLIC_URL" && own == host(api));
        if clashes {
            return Err(invalid_config_value(
                key,
                url.as_str(),
                "shares its host with another native HTTPS route",
            ));
        }
    }
    Ok(())
}
