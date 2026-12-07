//! Builds the CORS layers and preflight headers for the REST and S3 interfaces.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::listener::{cors_allows, cors_origin};
use aruna_ops_work::federation::import::GRANT_HEADER;
use axum::http::Method;
use http::HeaderMap;
use http::HeaderName;
use http::HeaderValue;
use http::header;
use std::time::Duration;
use tower_http::cors::{AllowOrigin, CorsLayer};

/// Header carrying a signed import intent as unpadded base64url JSON.
pub const INTENT_HEADER: &str = "x-aruna-import-intent";
const CORS_MAX_AGE: Duration = Duration::from_secs(3600);
const S3_ALLOWED_METHODS: &str = "GET,HEAD,PUT,POST,DELETE,OPTIONS";
const S3_ALLOWED_HEADERS: &str = "authorization,content-type,content-md5,range,\
     x-amz-content-sha256,x-amz-date,x-amz-security-token,x-amz-user-agent";
const S3_EXPOSED_HEADERS: &str = "etag,content-range,accept-ranges,content-length,last-modified,\
     x-amz-request-id,x-amz-version-id,x-amz-delete-marker,aruna-source-content-type,\
     aruna-source-etag,aruna-source-last-modified,aruna-last-refresh,x-aruna-bucket-locked,\
     x-amz-server-side-encryption,x-aruna-stale";
pub const S3_PREFLIGHT_VARY: &[HeaderName] = &[
    header::ORIGIN,
    header::ACCESS_CONTROL_REQUEST_METHOD,
    header::ACCESS_CONTROL_REQUEST_HEADERS,
];

/// Origins of the first-party Aruna Desktop shell, which serves the portal
/// build from its own fixed origin. Which of the two a request carries depends
/// on the platform webview.
pub const DESKTOP_ORIGINS: [&str; 2] = ["tauri://localhost", "http://tauri.localhost"];

/// Cross-origin origins shared by REST and S3; `*` allows all.
/// Both also admit desktop origins, as tokens and signed keys, not cookies, authorize requests.
/// Operators can disable the desktop exception with `DESKTOP_CORS=off`.
#[derive(Clone, Debug)]
pub struct CorsConfig {
    allowed_origins: Vec<String>,
    allow_any: bool,
    allow_desktop: bool,
}

impl Default for CorsConfig {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl CorsConfig {
    pub fn new(origins: impl IntoIterator<Item = String>) -> Self {
        let mut allowed_origins = Vec::new();
        let mut allow_any = false;
        for origin in origins {
            let origin = cors_origin(&origin);
            if origin.is_empty() {
                continue;
            }
            if origin == "*" {
                allow_any = true;
            } else {
                allowed_origins.push(origin.to_string());
            }
        }
        Self {
            allowed_origins,
            allow_any,
            allow_desktop: true,
        }
    }

    /// Operator escape hatch for the desktop admission (`DESKTOP_CORS=off`).
    pub fn with_desktop(mut self, allow_desktop: bool) -> Self {
        self.allow_desktop = allow_desktop;
        self
    }

    /// Whether any origin is configured, not counting the desktop origins.
    pub fn is_enabled(&self) -> bool {
        self.allow_any || !self.allowed_origins.is_empty()
    }

    pub fn allows(&self, origin: &HeaderValue) -> bool {
        if self.allow_any {
            return true;
        }
        origin
            .to_str()
            .map(|origin| {
                let allowed = self.allowed_origins.iter().map(String::as_str);
                cors_allows(allowed, origin)
                    || (self.allow_desktop && DESKTOP_ORIGINS.contains(&cors_origin(origin)))
            })
            .unwrap_or(false)
    }

    fn rest_origins(&self) -> Vec<HeaderValue> {
        let desktop: &[&str] = if self.allow_desktop {
            &DESKTOP_ORIGINS
        } else {
            &[]
        };
        self.allowed_origins
            .iter()
            .map(String::as_str)
            .chain(desktop.iter().copied())
            .filter_map(|origin| HeaderValue::from_str(origin).ok())
            .collect()
    }

    pub fn mcp_origins(&self) -> Vec<String> {
        if self.allow_any {
            return Vec::new();
        }
        let desktop: &[&str] = if self.allow_desktop {
            &DESKTOP_ORIGINS
        } else {
            &[]
        };
        self.allowed_origins
            .iter()
            .cloned()
            .chain(desktop.iter().map(|origin| (*origin).to_string()))
            .collect()
    }

    pub fn rest_layer(&self) -> Option<CorsLayer> {
        let allow_origin = if self.allow_any {
            AllowOrigin::any()
        } else {
            let origins = self.rest_origins();
            if origins.is_empty() {
                return None;
            }
            AllowOrigin::list(origins)
        };
        Some(
            CorsLayer::new()
                .allow_origin(allow_origin)
                .allow_methods([
                    Method::GET,
                    Method::POST,
                    Method::PUT,
                    Method::PATCH,
                    Method::DELETE,
                    Method::HEAD,
                    Method::OPTIONS,
                ])
                .allow_headers([
                    header::AUTHORIZATION,
                    header::RANGE,
                    HeaderName::from_static("x-aruna-object-key"),
                    header::CONTENT_TYPE,
                    HeaderName::from_static("mcp-method"),
                    HeaderName::from_static("mcp-name"),
                    HeaderName::from_static("mcp-protocol-version"),
                    HeaderName::from_static("mcp-session-id"),
                    HeaderName::from_static(aruna_core::structs::central_assistant::SESSION_HEADER),
                    HeaderName::from_static(GRANT_HEADER),
                    HeaderName::from_static(INTENT_HEADER),
                    header::IF_MATCH,
                    header::IF_NONE_MATCH,
                    HeaderName::from_static("idempotency-key"),
                    HeaderName::from_static("last-event-id"),
                ])
                // The portal is always cross-origin now, so its retry backoff
                // and download filenames depend on these being readable.
                .expose_headers([
                    header::CONTENT_DISPOSITION,
                    header::RETRY_AFTER,
                    header::CONTENT_RANGE,
                    header::ACCEPT_RANGES,
                    header::ETAG,
                ])
                .max_age(CORS_MAX_AGE),
        )
    }

    fn allow_origin_value(&self, origin: &HeaderValue) -> HeaderValue {
        if self.allow_any {
            HeaderValue::from_static("*")
        } else {
            origin.clone()
        }
    }

    /// Headers for an S3 preflight response. Returns `None` when the origin is
    /// not allowed; the preflight is then answered without CORS headers.
    pub fn s3_preflight_headers(
        &self,
        origin: &HeaderValue,
        requested_headers: Option<&HeaderValue>,
    ) -> Option<HeaderMap> {
        if !self.allows(origin) {
            return None;
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            self.allow_origin_value(origin),
        );
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static(S3_ALLOWED_METHODS),
        );
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            requested_headers
                .cloned()
                .unwrap_or_else(|| HeaderValue::from_static(S3_ALLOWED_HEADERS)),
        );
        headers.insert(
            header::ACCESS_CONTROL_MAX_AGE,
            HeaderValue::from(CORS_MAX_AGE.as_secs()),
        );
        append_vary_headers(&mut headers, S3_PREFLIGHT_VARY);
        Some(headers)
    }

    /// Adds CORS headers to a normal (non-preflight) S3 response when the
    /// request origin is allowed.
    pub fn apply_s3_headers(&self, origin: Option<&HeaderValue>, headers: &mut HeaderMap) {
        let Some(origin) = origin else {
            return;
        };
        if !self.allows(origin) {
            return;
        }
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            self.allow_origin_value(origin),
        );
        headers.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static(S3_EXPOSED_HEADERS),
        );
        append_vary_headers(headers, &[header::ORIGIN]);
    }
}

pub fn append_vary_headers(headers: &mut HeaderMap, values: &[HeaderName]) {
    let mut vary_values = headers
        .get(header::VARY)
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|entry| !entry.is_empty())
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    for value in values {
        if !vary_values
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(value.as_str()))
        {
            vary_values.push(value.as_str().to_string());
        }
    }

    if !vary_values.is_empty()
        && let Ok(value) = HeaderValue::from_str(&vary_values.join(", "))
    {
        headers.insert(header::VARY, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rest_exposes_disposition() {
        use axum::{Router, body::Body, http::Request, routing::get};
        use tower::ServiceExt;

        let config = CorsConfig::new(vec!["http://portal.test".to_string()]);
        let app = Router::new()
            .route("/", get(|| async {}))
            .layer(config.rest_layer().unwrap());
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::ORIGIN, "http://portal.test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
                .unwrap(),
            "content-disposition,retry-after,content-range,accept-ranges,etag"
        );
    }

    #[tokio::test]
    async fn preflight_allows_resume() {
        use axum::{Router, body::Body, http::Request, routing::post};
        use tower::ServiceExt;

        let config = CorsConfig::new(vec!["http://portal.test".to_string()]);
        let app = Router::new()
            .route("/", post(|| async {}))
            .layer(config.rest_layer().unwrap());
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::OPTIONS)
                    .uri("/")
                    .header(header::ORIGIN, "http://portal.test")
                    .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .header(
                        header::ACCESS_CONTROL_REQUEST_HEADERS,
                        "idempotency-key,last-event-id",
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let allowed = response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
            .unwrap()
            .to_str()
            .unwrap();
        let allowed: Vec<&str> = allowed.split(',').map(str::trim).collect();
        assert!(allowed.contains(&"idempotency-key"));
        assert!(allowed.contains(&"last-event-id"));
    }

    async fn rest_allow_origin(config: &CorsConfig, origin: &'static str) -> Option<String> {
        use axum::{Router, body::Body, http::Request, routing::get};
        use tower::ServiceExt;

        let app = Router::new()
            .route("/", get(|| async {}))
            .layer(config.rest_layer()?);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header(header::ORIGIN, origin)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .map(|value| value.to_str().unwrap().to_string())
    }

    #[tokio::test]
    async fn empty_admits_desktop() {
        // Realms that configured no portal origin must still serve the app.
        let config = CorsConfig::default();
        for origin in DESKTOP_ORIGINS {
            assert_eq!(
                rest_allow_origin(&config, origin).await.as_deref(),
                Some(origin)
            );
        }
        assert!(
            rest_allow_origin(&config, "http://evil.test")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn list_admits_desktop() {
        let config = CorsConfig::new(vec!["http://portal.test".to_string()]);
        assert_eq!(
            rest_allow_origin(&config, "http://portal.test")
                .await
                .as_deref(),
            Some("http://portal.test")
        );
        assert_eq!(
            rest_allow_origin(&config, "tauri://localhost")
                .await
                .as_deref(),
            Some("tauri://localhost")
        );
        assert!(
            rest_allow_origin(&config, "http://evil.test")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn desktop_hatch_off() {
        let config = CorsConfig::new(vec!["http://portal.test".to_string()]).with_desktop(false);
        assert!(
            rest_allow_origin(&config, "tauri://localhost")
                .await
                .is_none()
        );
        assert_eq!(
            rest_allow_origin(&config, "http://portal.test")
                .await
                .as_deref(),
            Some("http://portal.test")
        );
        assert!(
            CorsConfig::default()
                .with_desktop(false)
                .rest_layer()
                .is_none()
        );
    }

    #[test]
    fn s3_admits_desktop() {
        for config in [
            CorsConfig::new(vec!["http://portal.test".to_string()]),
            CorsConfig::default(),
        ] {
            for name in DESKTOP_ORIGINS {
                let origin = HeaderValue::from_static(name);
                assert!(config.allows(&origin));
                let headers = config.s3_preflight_headers(&origin, None).unwrap();
                assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], name);
                let mut headers = HeaderMap::new();
                config.apply_s3_headers(Some(&origin), &mut headers);
                assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], name);
            }
            assert!(!config.allows(&HeaderValue::from_static("http://evil.test")));
        }
    }

    #[tokio::test]
    async fn desktop_off_denied() {
        let config = CorsConfig::default().with_desktop(false);
        for name in DESKTOP_ORIGINS {
            let origin = HeaderValue::from_static(name);
            assert!(!config.allows(&origin));
            assert!(config.s3_preflight_headers(&origin, None).is_none());
            let mut headers = HeaderMap::new();
            config.apply_s3_headers(Some(&origin), &mut headers);
            assert!(headers.is_empty());
            assert!(rest_allow_origin(&config, name).await.is_none());
        }
    }

    #[test]
    fn empty_denies_foreign() {
        let config = CorsConfig::default();
        assert!(!config.is_enabled());
        assert!(!config.allows(&HeaderValue::from_static("http://portal.test")));
        assert!(
            config
                .s3_preflight_headers(&HeaderValue::from_static("http://portal.test"), None)
                .is_none()
        );
        let mut headers = HeaderMap::new();
        config.apply_s3_headers(
            Some(&HeaderValue::from_static("http://portal.test")),
            &mut headers,
        );
        assert!(headers.is_empty());
    }

    #[test]
    fn listed_origin_reflected() {
        let config = CorsConfig::new(vec!["http://portal.test".to_string()]);
        let origin = HeaderValue::from_static("http://portal.test");
        assert!(config.allows(&origin));
        assert!(!config.allows(&HeaderValue::from_static("http://evil.test")));

        let headers = config.s3_preflight_headers(&origin, None).unwrap();
        assert_eq!(
            headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
            &origin
        );

        let mut response_headers = HeaderMap::new();
        config.apply_s3_headers(Some(&origin), &mut response_headers);
        assert_eq!(
            response_headers
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            &origin
        );
        let exposed = response_headers
            .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(exposed.contains("etag"));
        assert!(exposed.contains("x-aruna-stale"));
    }

    #[test]
    fn wildcard_allows_origin() {
        let config = CorsConfig::new(vec!["*".to_string()]);
        let origin = HeaderValue::from_static("http://anywhere.test");
        assert!(config.allows(&origin));
        let headers = config.s3_preflight_headers(&origin, None).unwrap();
        assert_eq!(
            headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
            "*"
        );
    }

    #[test]
    fn preflight_echoes_headers() {
        let config = CorsConfig::new(vec!["http://portal.test".to_string()]);
        let requested = HeaderValue::from_static("authorization,x-amz-meta-custom");
        let headers = config
            .s3_preflight_headers(
                &HeaderValue::from_static("http://portal.test"),
                Some(&requested),
            )
            .unwrap();
        assert_eq!(
            headers.get(header::ACCESS_CONTROL_ALLOW_HEADERS).unwrap(),
            &requested
        );
        assert_eq!(
            headers.get(header::VARY).unwrap(),
            "origin, access-control-request-method, access-control-request-headers"
        );
    }
}
