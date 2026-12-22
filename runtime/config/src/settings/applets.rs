//! Applet hosting and build settings, including host isolation checks against core origins.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::applet::settings::{
    AppletSettings, BuildingSettings, DEFAULT_DRAFT_HOURS, DEFAULT_DRAFTS, DEFAULT_ORIGINS,
    HostingSettings, default_catalogue, image_pinned,
};

use super::env::{invalid_config_value, optional_nonempty_env, parse_number};
use super::{Settings, SettingsEnv};
use crate::SetupError;

/// Applet hosting from `APPLETS_DOMAIN` and building from `APPLETS_BUILD_BACKEND` with
/// `APPLETS_BUILD_IMAGE`; each stays off while its main variable is unset.
pub(super) fn applets_env(env: &dyn SettingsEnv) -> Result<AppletSettings, SetupError> {
    let flag = |name: &'static str| {
        env.var(name)
            .map(|value| value.trim().parse::<bool>())
            .transpose()
            .map_err(|_| invalid_config_value(name, String::new(), "must be true or false"))
            .map(Option::unwrap_or_default)
    };
    let hosting = match optional_nonempty_env(env, "APPLETS_DOMAIN")? {
        Some(domain) => {
            let applet_domain =
                aruna_core::applet::hosts::normalize_host(&domain).map_err(|error| {
                    invalid_config_value("APPLETS_DOMAIN", domain.clone(), error.to_string())
                })?;
            let key_hash = optional_nonempty_env(env, "APPLETS_EDGE_KEY_SHA256")?
                .ok_or(SetupError::MissingConfigValue("APPLETS_EDGE_KEY_SHA256"))?;
            let edge_key_sha256 = hex::decode(key_hash.trim())
                .ok()
                .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                .ok_or_else(|| {
                    let reason = "must be 64 hex characters".to_string();
                    invalid_config_value("APPLETS_EDGE_KEY_SHA256", String::new(), reason)
                })?;
            let max_origins = env
                .var("APPLETS_MAX_ORIGINS")
                .map(|value| parse_number("APPLETS_MAX_ORIGINS", value.trim()))
                .transpose()?
                .unwrap_or(DEFAULT_ORIGINS);
            let portal_origin = optional_nonempty_env(env, "APPLETS_PORTAL_ORIGIN")?
                .map(|raw| applet_portal_origin(&raw))
                .transpose()?;
            Some(HostingSettings {
                applet_domain,
                edge_key_sha256,
                custom_domains: flag("APPLETS_CUSTOM_DOMAINS")?,
                guests: flag("APPLETS_GUESTS")?,
                embedding: flag("APPLETS_EMBEDDING")?,
                max_origins,
                portal_origin,
                protected_hosts: Vec::new(),
            })
        }
        None => None,
    };
    let building = match optional_nonempty_env(env, "APPLETS_BUILD_BACKEND")? {
        Some(backend) => {
            let image = optional_nonempty_env(env, "APPLETS_BUILD_IMAGE")?
                .ok_or(SetupError::MissingConfigValue("APPLETS_BUILD_IMAGE"))?;
            if !image_pinned(&image) {
                let reason = "must be pinned by @sha256 digest".to_string();
                return Err(invalid_config_value("APPLETS_BUILD_IMAGE", image, reason));
            }
            let mirror = optional_nonempty_env(env, "APPLETS_BUILD_MIRROR")?;
            let max_drafts = env
                .var("APPLETS_MAX_DRAFTS")
                .map(|value| parse_number("APPLETS_MAX_DRAFTS", value.trim()))
                .transpose()?
                .unwrap_or(DEFAULT_DRAFTS);
            let draft_ttl_hours = env
                .var("APPLETS_DRAFT_TTL_HOURS")
                .map(|value| parse_number("APPLETS_DRAFT_TTL_HOURS", value.trim()))
                .transpose()?
                .unwrap_or(DEFAULT_DRAFT_HOURS);
            // A JSON list of `{name, version, role, license, license_source}` overrides defaults.
            let catalogue = match optional_nonempty_env(env, "APPLETS_CATALOGUE")? {
                Some(text) => serde_json::from_str(&text).map_err(|error| {
                    invalid_config_value("APPLETS_CATALOGUE", String::new(), error)
                })?,
                None => default_catalogue(),
            };
            Some(BuildingSettings {
                backend,
                image,
                mirror,
                max_drafts,
                draft_ttl_hours,
                catalogue,
            })
        }
        None => None,
    };
    Ok(AppletSettings { hosting, building })
}

/// Exact HTTPS origin (or loopback HTTP for local development) for `APPLETS_PORTAL_ORIGIN`.
fn applet_portal_origin(raw: &str) -> Result<String, SetupError> {
    const KEY: &str = "APPLETS_PORTAL_ORIGIN";
    let trimmed = raw.trim();
    let url =
        reqwest::Url::parse(trimmed).map_err(|error| invalid_config_value(KEY, trimmed, error))?;
    let loopback = url.host_str().is_some_and(|host| {
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        bare.eq_ignore_ascii_case("localhost")
            || bare
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    let secure = url.scheme() == "https" || (url.scheme() == "http" && loopback);
    let exact = secure
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(url.path(), "" | "/")
        && url.query().is_none()
        && url.fragment().is_none();
    if !exact {
        return Err(invalid_config_value(
            KEY,
            trimmed,
            "expected an HTTPS origin (or loopback HTTP) with no path, query or user",
        ));
    }
    Ok(url.origin().ascii_serialization())
}

/// Refuses startup when `APPLETS_DOMAIN` shares a registered domain with the portal, API, S3 or
/// OIDC hosts, and records those normalized hosts for custom-domain checks.
pub(super) fn check_applets(settings: &mut Settings) -> Result<(), SetupError> {
    let Some(hosting) = settings.applets.hosting.as_mut() else {
        return Ok(());
    };
    let mut named: Vec<(&str, String)> = Vec::new();
    let mut add_url = |label: &'static str, raw: Option<&str>| {
        let Some(host) = raw
            .and_then(|value| reqwest::Url::parse(value.trim()).ok())
            .and_then(|url| url.host_str().map(str::to_string))
        else {
            return;
        };
        if let Ok(host) = aruna_core::applet::hosts::normalize_host(&host) {
            named.push((label, host));
        }
    };
    add_url("APPLETS_PORTAL_ORIGIN", hosting.portal_origin.as_deref());
    add_url("PORTAL_PUBLIC_URL", settings.portal_public_url.as_deref());
    add_url("API_PUBLIC_URL", settings.api_public_url.as_deref());
    add_url("S3_PUBLIC_URL", settings.s3_public_url.as_deref());
    for provider in &settings.oidc_providers {
        add_url("OIDC issuer", Some(provider.issuer.as_str()));
        add_url("OIDC discovery URL", Some(provider.discovery_url.as_str()));
    }
    if let Some(s3_host) = settings.s3_host.as_deref() {
        let bare = s3_host.split(':').next().unwrap_or_default();
        if let Ok(host) = aruna_core::applet::hosts::normalize_host(bare) {
            named.push(("S3_HOST", host));
        }
    }
    for (label, host) in &named {
        if aruna_core::applet::hosts::same_site(&hosting.applet_domain, host) {
            return Err(invalid_config_value(
                "APPLETS_DOMAIN",
                hosting.applet_domain.as_str(),
                format!("must use its own registered domain separate from {label} ({host})"),
            ));
        }
    }
    let mut protected: Vec<String> = named.into_iter().map(|(_, host)| host).collect();
    protected.sort();
    protected.dedup();
    hosting.protected_hosts = protected;
    Ok(())
}
