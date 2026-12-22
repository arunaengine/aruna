//! Reads the gateway settings from the environment: node URLs, the edge key and the listeners.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;

use crate::GatewayError;

/// Hosts the decision cache keeps when the operator sets no other number.
const DEFAULT_HOSTS: usize = 10_000;
/// The listener when the operator names none; a pod sets `0.0.0.0:8090`.
const DEFAULT_LISTEN: &str = "127.0.0.1:8090";

/// Everything the gateway holds: it keeps no applet state of its own.
#[derive(Clone)]
pub struct Settings {
    /// The key the node expects in `X-Aruna-Edge-Key`.
    pub edge_key: String,
    /// Node URLs, asked in order for a host decision. A bare origin gets `/api/v1`; any other
    /// path is kept as given. A query or fragment is refused.
    pub upstreams: Vec<String>,
    pub listen: SocketAddr,
    /// A proxy in front whose `X-Forwarded-For` names the client.
    pub trusted_proxy: Option<IpAddr>,
    /// Hosts the decision cache keeps at most.
    pub host_cache: NonZeroUsize,
    /// The loopback address that serves `/metrics`; none serves no metrics.
    pub metrics: Option<SocketAddr>,
    /// Certificates the node client trusts beside the system list. The caller sets them, since
    /// the process that runs the gateway loads them.
    pub extra_roots: Vec<reqwest::Certificate>,
}

// Shows everything except the edge key.
impl fmt::Debug for Settings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Settings")
            .field("upstreams", &self.upstreams)
            .field("listen", &self.listen)
            .field("trusted_proxy", &self.trusted_proxy)
            .field("host_cache", &self.host_cache)
            .field("metrics", &self.metrics)
            .finish_non_exhaustive()
    }
}

impl Settings {
    pub fn from_env() -> Result<Self, GatewayError> {
        Self::read(|name| std::env::var(name).ok())
    }

    /// Parses the settings from `lookup`, which returns one environment value by name.
    pub fn read(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, GatewayError> {
        let invalid = |reason: &str| GatewayError::Settings(reason.to_string());
        let edge_key = lookup("APPLETS_EDGE_KEY")
            .filter(|key| !key.is_empty())
            .ok_or_else(|| invalid("APPLETS_EDGE_KEY is not set"))?;
        let upstreams: Vec<String> = (lookup("ARUNA_GATEWAY_UPSTREAMS").unwrap_or_default())
            .split(',')
            .map(|base| base.trim().trim_end_matches('/').to_string())
            .filter(|base| !base.is_empty())
            .collect();
        if upstreams.is_empty() {
            return Err(invalid("ARUNA_GATEWAY_UPSTREAMS names no node URL"));
        }
        for base in &upstreams {
            let url = url::Url::parse(base)
                .map_err(|_| invalid(&format!("upstream {base} is not a URL")))?;
            if url.query().is_some() || url.fragment().is_some() {
                return Err(invalid(&format!("upstream {base} has a query or fragment")));
            }
        }
        let listen = (lookup("ARUNA_GATEWAY_LISTEN").unwrap_or(DEFAULT_LISTEN.to_string()))
            .parse()
            .map_err(|_| invalid("ARUNA_GATEWAY_LISTEN is not an address and port"))?;
        let trusted_proxy = match lookup("ARUNA_GATEWAY_TRUSTED_PROXY") {
            Some(proxy) => Some(
                proxy
                    .parse()
                    .map_err(|_| invalid("ARUNA_GATEWAY_TRUSTED_PROXY is not an IP address"))?,
            ),
            None => None,
        };
        let host_cache = match lookup("ARUNA_GATEWAY_HOST_CACHE") {
            Some(count) => count
                .parse()
                .map_err(|_| invalid("ARUNA_GATEWAY_HOST_CACHE is not a positive number"))?,
            None => NonZeroUsize::new(DEFAULT_HOSTS).unwrap_or(NonZeroUsize::MIN),
        };
        let metrics = match lookup("ARUNA_GATEWAY_METRICS").filter(|value| !value.is_empty()) {
            Some(address) => Some(loopback(&address).ok_or_else(|| {
                invalid("ARUNA_GATEWAY_METRICS is not a loopback address and port")
            })?),
            None => None,
        };
        Ok(Self {
            edge_key,
            upstreams,
            listen,
            trusted_proxy,
            host_cache,
            metrics,
            extra_roots: Vec::new(),
        })
    }
}

/// An address and port on a loopback interface, so the unauthenticated scrape stays on the
/// host and never shares the public listener.
fn loopback(value: &str) -> Option<SocketAddr> {
    let address: SocketAddr = value.parse().ok()?;
    address.ip().is_loopback().then_some(address)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(pairs: &[(&str, &str)]) -> Result<Settings, GatewayError> {
        Settings::read(|name| {
            (pairs.iter())
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        })
    }

    #[test]
    fn reads_required_values() {
        let settings = read(&[
            ("APPLETS_EDGE_KEY", "secret"),
            (
                "ARUNA_GATEWAY_UPSTREAMS",
                "http://node-1:8080/, http://node-2:8080",
            ),
        ])
        .expect("valid settings");
        assert_eq!(
            settings.upstreams,
            ["http://node-1:8080", "http://node-2:8080"]
        );
        assert_eq!(settings.listen.to_string(), DEFAULT_LISTEN);
        assert!(!format!("{settings:?}").contains("secret"));
        assert!(read(&[("ARUNA_GATEWAY_UPSTREAMS", "http://node:8080")]).is_err());
        assert!(read(&[("APPLETS_EDGE_KEY", "secret")]).is_err());
        for base in ["http://node:8080/?a=b", "http://node:8080#top"] {
            let pairs = [
                ("APPLETS_EDGE_KEY", "secret"),
                ("ARUNA_GATEWAY_UPSTREAMS", base),
            ];
            assert!(read(&pairs).is_err(), "{base}");
        }
        let bad_cache = [
            ("APPLETS_EDGE_KEY", "secret"),
            ("ARUNA_GATEWAY_UPSTREAMS", "http://node:8080"),
            ("ARUNA_GATEWAY_HOST_CACHE", "0"),
        ];
        assert!(read(&bad_cache).is_err());
    }

    #[test]
    fn metrics_loopback_only() {
        let with = |metrics: &str| {
            read(&[
                ("APPLETS_EDGE_KEY", "secret"),
                ("ARUNA_GATEWAY_UPSTREAMS", "http://node:8080"),
                ("ARUNA_GATEWAY_METRICS", metrics),
            ])
        };
        let settings = with("127.0.0.1:8091").expect("loopback address");
        let expected: SocketAddr = "127.0.0.1:8091".parse().expect("address");
        assert_eq!(settings.metrics, Some(expected));
        assert!(with("[::1]:8091").is_ok_and(|settings| settings.metrics.is_some()));
        assert!(with("").is_ok_and(|settings| settings.metrics.is_none()));
        for refused in ["0.0.0.0:8091", "192.0.2.7:8091", "[::]:8091", "127.0.0.1"] {
            assert!(with(refused).is_err(), "{refused}");
        }
        let unset = [
            ("APPLETS_EDGE_KEY", "secret"),
            ("ARUNA_GATEWAY_UPSTREAMS", "http://node:8080"),
        ];
        assert!(read(&unset).is_ok_and(|settings| settings.metrics.is_none()));
    }
}
