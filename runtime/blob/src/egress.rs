//! Builds http clients that screen every connection against the egress policy.
//! A URL check alone is defeated by redirects and DNS rebinding, so checks run at connect time.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::error::BlobLibError;
use aruna_core::egress::{EgressError, EgressPolicy};
use aruna_core::extra_roots::ExtraRoots;
use aws_smithy_http_client::ConnectorBuilder;
use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::tls::{Provider, TlsContext, TrustStore, rustls_provider::CryptoMode};
use aws_smithy_runtime_api::client::dns::{DnsFuture, ResolveDns, ResolveDnsError};
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use opendal::{
    Buffer, ErrorKind, HttpBody, HttpRedirect, HttpTransport, HttpTransporter, OperationContext,
};
use opendal_http_transport_reqwest::ReqwestTransport;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::{Url, redirect};
use std::fmt;
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Idle bound, not a deadline: it resets on every byte, so a stalled tenant
/// endpoint is dropped while a multi-gigabyte transfer keeps running.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) const REDIRECT_HOPS: usize = 5;

type LookupFuture = Pin<Box<dyn Future<Output = io::Result<Vec<SocketAddr>>> + Send>>;

type Lookup = Arc<dyn Fn(String) -> LookupFuture + Send + Sync>;

type BoxedError = Box<dyn std::error::Error + Send + Sync>;

/// Bundles the egress policy with the clients that enforce it.
#[derive(Clone)]
pub struct EgressGuard {
    policy: EgressPolicy,
    opendal: reqwest::Client,
    plain: reqwest::Client,
    /// Unscreened client of operator backends, owned here instead of opendal's process default.
    direct: reqwest::Client,
    /// AWS SDK clients share these pools, so a provider request reuses an open connection
    /// instead of paying DNS, TCP and a TLS handshake each time.
    sdk_screened: SharedHttpClient,
    sdk_direct: SharedHttpClient,
}

impl EgressGuard {
    pub fn new(policy: EgressPolicy) -> Result<Self, BlobLibError> {
        Self::with_roots(policy, &ExtraRoots::default())
    }

    /// Like [`EgressGuard::new`], with every client also trusting `roots`.
    pub fn with_roots(policy: EgressPolicy, roots: &ExtraRoots) -> Result<Self, BlobLibError> {
        Self::assemble(policy, system_lookup(), roots)
    }

    #[cfg(test)]
    fn build(policy: EgressPolicy, lookup: Lookup) -> Result<Self, BlobLibError> {
        Self::assemble(policy, lookup, &ExtraRoots::default())
    }

    fn assemble(
        policy: EgressPolicy,
        lookup: Lookup,
        roots: &ExtraRoots,
    ) -> Result<Self, BlobLibError> {
        let certificates = roots.parsed(reqwest::Certificate::from_der)?;
        let trusted = || reqwest::Client::builder().tls_certs_merge(certificates.clone());
        let trust = sdk_trust(roots)?;
        Ok(Self {
            opendal: guarded_client(
                trusted(),
                policy.clone(),
                lookup.clone(),
                None,
                READ_TIMEOUT,
            )?,
            plain: guarded_client(
                trusted(),
                policy.clone(),
                lookup.clone(),
                Some(REDIRECT_HOPS),
                READ_TIMEOUT,
            )?,
            direct: trusted().build()?,
            sdk_screened: screened_sdk(
                ScreenedDns {
                    policy: policy.clone(),
                    lookup,
                },
                trust.clone(),
            ),
            sdk_direct: direct_sdk(trust),
            policy,
        })
    }

    /// An AWS SDK http client for `endpoint`, whose names resolve through the screen. The SDK
    /// follows no redirects, so a literal host is screened once here.
    pub fn sdk_client(&self, endpoint: &str) -> Result<SharedHttpClient, EgressError> {
        let host = Url::parse(endpoint)
            .ok()
            .and_then(|url| url.host_str().map(str::to_string))
            .ok_or_else(|| EgressError::MissingHost(endpoint.to_string()))?;
        self.policy.check_host(&host)?;
        Ok(self.sdk_screened.clone())
    }

    /// The unscreened AWS SDK http client of operator backends, pooled like `direct`.
    pub fn direct_sdk_client(&self) -> SharedHttpClient {
        self.sdk_direct.clone()
    }

    /// Replaces the transport opendal uses for data-plane requests *and* for the
    /// credential fetches every service signs through the operation context.
    pub fn context(&self) -> OperationContext {
        OperationContext::new().with_http_transport(HttpTransporter::new(ScreenedFetch {
            client: ReqwestTransport::new(self.opendal.clone()),
            policy: self.policy.clone(),
        }))
    }

    /// The transport of operator backends. Its pool belongs to this guard, so a connection never
    /// outlives the runtime that opened it, as opendal's process wide client can in tests.
    pub(crate) fn direct_context(&self) -> OperationContext {
        let client = ReqwestTransport::new(self.direct.clone());
        OperationContext::new().with_http_transport(HttpTransporter::new(client))
    }

    /// Screened GET builder for plain HTTP fetches that are not opendal calls.
    pub fn request(&self, url: Url) -> Result<reqwest::RequestBuilder, EgressError> {
        let host = url
            .host_str()
            .ok_or_else(|| EgressError::MissingHost(url.to_string()))?;
        self.policy.check_host(host)?;
        Ok(self.plain.get(url))
    }

    /// Screened GET builder that follows no redirect, for callers that follow each hop
    /// themselves; `visited` are the earlier hops, and a hop may not leave HTTPS. Errors name
    /// the hop's host only, never its path or query, which may hold credentials.
    pub fn hop_request(
        &self,
        url: Url,
        visited: &[Url],
    ) -> Result<reqwest::RequestBuilder, EgressError> {
        let host = url
            .host_str()
            .ok_or_else(|| EgressError::MissingHost(format!("{}:", url.scheme())))?;
        self.policy.check_host(host)?;
        if scheme_downgraded(visited, &url) {
            return Err(EgressError::SchemeDowngrade(host.to_string()));
        }
        Ok(self.opendal.get(url))
    }

    /// The client of repository requests with its policy, which screens a literal host before
    /// a request; the client screens resolved addresses and follows no redirect.
    pub fn repository_client(&self) -> (reqwest::Client, EgressPolicy) {
        (self.opendal.clone(), self.policy.clone())
    }

    /// Screens repository requests and refuses redirects for authenticated writes.
    pub fn repository_request(
        &self,
        method: reqwest::Method,
        url: Url,
    ) -> Result<reqwest::RequestBuilder, EgressError> {
        let host = url
            .host_str()
            .ok_or_else(|| EgressError::MissingHost(url.to_string()))?;
        self.policy.check_host(host)?;
        Ok(self.opendal.request(method, url))
    }
}

impl fmt::Debug for EgressGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EgressGuard")
            .field("policy", &self.policy)
            .finish()
    }
}

struct ScreenedResolver {
    policy: EgressPolicy,
    lookup: Lookup,
}

impl Resolve for ScreenedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let policy = self.policy.clone();
        let lookup = self.lookup.clone();
        let host = name.as_str().to_string();
        Box::pin(async move {
            let resolved = lookup(host.clone()).await.map_err(|error| {
                Box::new(EgressError::ResolveFailed {
                    host: host.clone(),
                    reason: error.to_string(),
                }) as BoxedError
            })?;
            let allowed: Vec<SocketAddr> = resolved
                .into_iter()
                .filter(|address| policy.check(address.ip()).is_ok())
                .collect();
            if allowed.is_empty() {
                return Err(Box::new(EgressError::NoAllowedAddress(host)) as BoxedError);
            }
            Ok(Box::new(allowed.into_iter()) as Addrs)
        })
    }
}

/// The same screen for AWS SDK connections, which resolve names through their own client.
#[derive(Clone)]
struct ScreenedDns {
    policy: EgressPolicy,
    lookup: Lookup,
}

impl fmt::Debug for ScreenedDns {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ScreenedDns")
            .field("policy", &self.policy)
            .finish()
    }
}

impl ResolveDns for ScreenedDns {
    fn resolve_dns<'a>(&'a self, name: &'a str) -> DnsFuture<'a> {
        DnsFuture::new(async move {
            let resolved = (self.lookup)(name.to_string()).await.map_err(|error| {
                ResolveDnsError::new(EgressError::ResolveFailed {
                    host: name.to_string(),
                    reason: error.to_string(),
                })
            })?;
            let allowed: Vec<IpAddr> = resolved
                .into_iter()
                .map(|address| address.ip())
                .filter(|address| self.policy.check(*address).is_ok())
                .collect();
            if allowed.is_empty() {
                return Err(ResolveDnsError::new(EgressError::NoAllowedAddress(
                    name.to_string(),
                )));
            }
            Ok(allowed)
        })
    }
}

/// Screens opendal's own request targets, which include IP-literal credential
/// endpoints that hyper connects to without consulting the DNS resolver.
#[derive(Clone)]
struct ScreenedFetch {
    client: ReqwestTransport,
    policy: EgressPolicy,
}

impl HttpTransport for ScreenedFetch {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        // reqwest's URL parser reads `2852039166` and `127.1` as addresses the
        // raw substring never shows, so the screen runs on the parsed host.
        // A reused redirect is sent to its destination, not to the request URI.
        let uri = request.extensions().get::<HttpRedirect>().map_or_else(
            || request.uri().to_string(),
            |redirect| redirect.uri().original_uri().to_string(),
        );
        let Some(host) = Url::parse(&uri)
            .ok()
            .and_then(|url| url.host_str().map(str::to_string))
        else {
            return Err(denied(EgressError::MissingHost(uri)));
        };
        self.policy.check_host(&host).map_err(denied)?;
        // Each request opendal sends, its own retries included, takes a token of a paced task.
        crate::pace::turn().await.map_err(unpaced)?;
        let response = self.client.fetch(request).await?;
        crate::pace::answered(response.status(), response.headers()).map_err(unpaced)?;
        Ok(response)
    }
}

fn guarded_client(
    builder: reqwest::ClientBuilder,
    policy: EgressPolicy,
    lookup: Lookup,
    hops: Option<usize>,
    read_timeout: Duration,
) -> Result<reqwest::Client, BlobLibError> {
    let screen_policy = policy.clone();
    let redirect = match hops {
        None => redirect::Policy::none(),
        Some(hops) => redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= hops {
                return attempt.stop();
            }
            if scheme_downgraded(attempt.previous(), attempt.url()) {
                let target = attempt.url().to_string();
                return attempt.error(EgressError::SchemeDowngrade(target));
            }
            let verdict = match attempt.url().host_str() {
                Some(host) => screen_policy.check_host(host),
                None => Err(EgressError::MissingHost(attempt.url().to_string())),
            };
            match verdict {
                Ok(()) => attempt.follow(),
                Err(error) => attempt.error(error),
            }
        }),
    };

    // Some repositories, such as Zenodo, refuse requests without a user agent.
    Ok(builder
        .user_agent(concat!("aruna/", env!("CARGO_PKG_VERSION")))
        .dns_resolver(Arc::new(ScreenedResolver { policy, lookup }))
        .redirect(redirect)
        .no_proxy()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(read_timeout)
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build()?)
}

/// A pooled AWS SDK http client whose names resolve through the screen. It uses no proxy: a
/// proxy would connect on its behalf and skip the screen.
fn screened_sdk(screen: ScreenedDns, trust: TlsContext) -> SharedHttpClient {
    aws_smithy_http_client::Builder::new()
        .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
        .tls_context(trust)
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build_with_resolver(screen)
}

/// The SDK's default client for operator backends, built once so its pool is reused. Like the
/// default, it takes the proxy from `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY`.
fn direct_sdk(trust: TlsContext) -> SharedHttpClient {
    aws_smithy_http_client::Builder::new().build_with_connector_fn(move |settings, components| {
        let mut builder = ConnectorBuilder::default()
            .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
            .tls_context(trust.clone())
            .pool_idle_timeout(POOL_IDLE_TIMEOUT);
        builder.set_connector_settings(settings.cloned());
        if let Some(components) = components {
            builder.set_sleep_impl(components.sleep_impl());
        }
        builder.set_proxy_config(Some(ProxyConfig::from_env()));
        builder.build()
    })
}

/// The system roots and `roots`, as the AWS SDK clients take them: PEM text.
fn sdk_trust(roots: &ExtraRoots) -> Result<TlsContext, BlobLibError> {
    let store = roots.iter().fold(TrustStore::default(), |store, der| {
        let body = STANDARD.encode(der);
        store.with_pem_certificate(format!(
            "-----BEGIN CERTIFICATE-----\n{body}\n-----END CERTIFICATE-----\n"
        ))
    });
    (TlsContext::builder().with_trust_store(store).build())
        .map_err(|error| std::io::Error::other(error).into())
}

/// A hop may never weaken the transport the caller chose: once the original
/// request was HTTPS, an HTTP target is refused. reqwest keeps sensitive
/// headers on same-host-and-port hops, so a downgrade would leak credentials.
fn scheme_downgraded(previous: &[Url], next: &Url) -> bool {
    previous.first().is_some_and(|url| url.scheme() == "https") && next.scheme() != "https"
}

fn system_lookup() -> Lookup {
    Arc::new(|host: String| {
        Box::pin(async move { Ok(tokio::net::lookup_host((host.as_str(), 0)).await?.collect()) })
    })
}

fn denied(error: EgressError) -> opendal::Error {
    opendal::Error::new(
        ErrorKind::PermissionDenied,
        "egress policy denied the target",
    )
    .set_source(error)
}

/// A request a paced task did not send, or whose answer it cannot honour.
fn unpaced(error: crate::pace::PaceError) -> opendal::Error {
    opendal::Error::new(ErrorKind::Unexpected, error.to_string())
}

#[cfg(test)]
#[path = "egress_tests.rs"]
mod tests;
