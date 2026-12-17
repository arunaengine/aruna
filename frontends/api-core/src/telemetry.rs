//! Wraps each HTTP request in a span, records its latency and reports the slow ones.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{Duration, Instant};

use crate::server::state::ServerState;
use aruna_core::metrics::{RequestLabels, RouteLabels, method_label};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::telemetry::{LatencyAggregator, RequestStages, duration_ms};
use axum::extract::{MatchedPath, Request, State};
use axum::middleware::Next;
use axum::response::Response;
use http::{HeaderMap, Method};
use opentelemetry::global;
use opentelemetry::propagation::Extractor;
use tracing::{Instrument, Span, error, field, info_span, trace, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use ulid::Ulid;

const REQUEST_THRESHOLD_MS: u64 = 300;
const REQUEST_THRESHOLD_ENV: &str = "ARUNA_SLOW_REQUEST_THRESHOLD_MS";

// Unbiased per-route request latency histograms flushed as `latency.summary`.
static HTTP_LATENCY: LazyLock<LatencyAggregator> = LazyLock::new(|| LatencyAggregator::new("http"));

fn slow_request_threshold() -> Duration {
    static THRESHOLD: OnceLock<Duration> = OnceLock::new();
    *THRESHOLD
        .get_or_init(|| parse_slow_threshold(std::env::var(REQUEST_THRESHOLD_ENV).ok().as_deref()))
}

fn parse_slow_threshold(value: Option<&str>) -> Duration {
    Duration::from_millis(
        value
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(REQUEST_THRESHOLD_MS),
    )
}

/// Long-poll and event-stream routes stay open by design, so their duration is no slowness.
const STREAMING_ROUTES: &[&str] = &[
    "/edge/v1/notices",
    "/system/notifications/stream",
    "/compute/workflow-runs/{run_id}/events",
];

fn is_slow_request(elapsed: Duration, threshold: Duration) -> bool {
    elapsed >= threshold
}

/// Whether the matched route template, with or without the `/api/v1` prefix, is a streaming one.
fn is_streaming_route(matched: &str) -> bool {
    let route = matched.strip_prefix("/api/v1").unwrap_or(matched);
    STREAMING_ROUTES.contains(&route)
}

struct HeaderExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(http::HeaderName::as_str).collect()
    }
}

/// Warns when a request future is dropped before it produced a response, which
/// is otherwise invisible: a cancelled handler emits no completion record.
pub struct RequestCancelGuard {
    span: Span,
    method: String,
    path: String,
    completed: bool,
}

impl RequestCancelGuard {
    pub fn new(span: Span, method: &Method, path: &str) -> Self {
        Self {
            span,
            method: method.to_string(),
            path: path.to_string(),
            completed: false,
        }
    }

    pub fn disarm(&mut self) {
        self.completed = true;
    }
}

impl Drop for RequestCancelGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let _guard = self.span.enter();
        warn!(
            event = "request.cancelled",
            method = %self.method,
            path = %self.path,
            "Request cancelled before it produced a response"
        );
    }
}

pub async fn request_tracing_middleware(request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let query = request.uri().query().map(str::to_string);
    // Router::layer middleware runs after route matching, so the matched
    // route template is available and keeps the latency key cardinality low.
    let metric_op = request.extensions().get::<MatchedPath>().map_or_else(
        || "unmatched".to_string(),
        |matched| matched.as_str().to_string(),
    );
    let span = make_request_span("http", request.headers(), &method, &path);
    let started = Instant::now();

    {
        let _guard = span.enter();
        trace_received(&method, &path, query.as_deref());
    }

    let stages = RequestStages::default();
    let mut cancel_guard = RequestCancelGuard::new(span.clone(), &method, &path);
    let response = stages
        .clone()
        .scope(next.run(request).instrument(span.clone()))
        .await;
    cancel_guard.disarm();
    let elapsed = started.elapsed();
    let status_code = response.status().as_u16();
    emit_request_completed(&span, "http", status_code, started);
    let route_key = format!("{method} {metric_op}");
    let streaming = is_streaming_route(&metric_op);
    HTTP_LATENCY.record(&route_key, elapsed, Instant::now());
    if is_slow_request(elapsed, slow_request_threshold()) && !streaming {
        let _guard = span.enter();
        warn!(
            event = "request.slow",
            method = %method,
            route = %route_key,
            status_code = response.status().as_u16(),
            total_ms = duration_ms(elapsed),
            threshold_ms = duration_ms(slow_request_threshold()),
            stages = %stages.render(),
            "Slow HTTP request"
        );
    }
    response
}

/// Counts every final answer once. As the outermost layer it also sees the answers of the
/// address limiter, CORS, redirects and the request deadline, which the tracing layer misses.
pub async fn request_metrics_middleware(
    State(state): State<Arc<ServerState>>,
    request: Request,
    next: Next,
) -> Response {
    let method = method_label(request.method().as_str());
    let op = request.extensions().get::<MatchedPath>().map_or_else(
        || "unmatched".to_string(),
        |matched| matched.as_str().to_string(),
    );
    let started = Instant::now();
    let response = next.run(request).await;
    let metrics = state.metrics();
    metrics
        .http_requests
        .get_or_create(&RequestLabels {
            interface: "rest",
            method,
            code: response.status().as_u16(),
        })
        .inc();
    metrics
        .http_request_duration
        .get_or_create(&RouteLabels {
            interface: "rest",
            op,
        })
        .observe(started.elapsed().as_secs_f64());
    response
}

/// Query names whose values are credentials: download tickets, tokens and S3 presign values.
const SECRET_QUERY_NAMES: &[&str] = &[
    "ticket",
    "token",
    "signature",
    "credential",
    "secret",
    "password",
    "session",
];

/// The query with every credential value replaced, so tickets and tokens never reach a log,
/// malformed or not. A name matches case-insensitively, also inside a longer name.
pub fn redact_query(query: &str) -> String {
    query
        .split('&')
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let decoded: String = url::form_urlencoded::parse(name.as_bytes())
                .map(|(name, _)| name.into_owned())
                .collect();
            let decoded = decoded.to_ascii_lowercase();
            let secret = decoded == "code"
                || SECRET_QUERY_NAMES
                    .iter()
                    .any(|secret| decoded.contains(secret));
            match secret && !value.is_empty() {
                true => format!("{name}=[redacted]"),
                false => pair.to_string(),
            }
        })
        .collect::<Vec<_>>()
        .join("&")
}

fn trace_received(method: &Method, path: &str, query: Option<&str>) {
    trace!(
        event = "request.received",
        protocol = "http",
        method = %method,
        path = %path,
        query = %query.map(redact_query).unwrap_or_default(),
        "Received HTTP request"
    );
}

pub fn make_request_span(
    protocol: &'static str,
    headers: &HeaderMap,
    method: &Method,
    path: &str,
) -> Span {
    let request_id = Ulid::generate().to_string();
    let span = info_span!(
        "request",
        "otel.kind" = "server",
        "otel.status_code" = field::Empty,
        "otel.status_description" = field::Empty,
        "http.request.method" = %method,
        "url.path" = %path,
        protocol = protocol,
        request_id = %request_id,
        method = %method,
        path = %path,
        status_code = field::Empty,
        user_id = field::Empty,
        realm_id = field::Empty,
        session_id = field::Empty,
        session_kind = field::Empty,
        group_id = field::Empty,
        group_name = field::Empty,
    );

    let parent =
        global::get_text_map_propagator(|propagator| propagator.extract(&HeaderExtractor(headers)));
    let _ = span.set_parent(parent);
    span
}

pub fn record_auth_context(auth_ctx: Option<&AuthContext>) {
    let span = Span::current();
    if let Some(auth_ctx) = auth_ctx {
        span.record("user_id", field::display(auth_ctx.user_id));
        span.record("realm_id", field::display(&auth_ctx.realm_id));
        if let Some(session) = &auth_ctx.session {
            span.record("session_id", field::display(&session.sid));
            span.record("session_kind", field::display(session.kind));
        }
        trace!(
            event = "request.authenticated",
            user_id = %auth_ctx.user_id,
            realm_id = %auth_ctx.realm_id,
            session_id = auth_ctx.session.as_ref().map_or("", |session| session.sid.as_str()),
            session_kind = %auth_ctx
                .session
                .as_ref()
                .map(|session| session.kind.to_string())
                .unwrap_or_default(),
            "Resolved request authentication"
        );
    } else {
        trace!(
            event = "request.authentication_missing",
            "Request did not include authentication"
        );
    }
}

pub fn emit_request_completed(
    span: &Span,
    protocol: &'static str,
    status_code: u16,
    started: Instant,
) {
    span.record("status_code", status_code);
    if status_code >= 500 {
        span.record("otel.status_code", "ERROR");
        span.record(
            "otel.status_description",
            field::display(format!("HTTP {status_code}")),
        );
    }
    let _guard = span.enter();
    let latency_ms = duration_ms(started.elapsed());
    match status_code {
        500.. => error!(
            event = "request.failed",
            protocol = protocol,
            status_code,
            latency_ms,
            "Request failed"
        ),
        400..=499 => warn!(
            event = "request.rejected",
            protocol = protocol,
            status_code,
            latency_ms,
            "Request completed with client error"
        ),
        _ => trace!(
            event = "request.completed",
            protocol = protocol,
            status_code,
            latency_ms,
            "Completed request"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_credential_values() {
        let redacted = redact_query("object_id=a%2Fb&ticket=t1&X-Amz-Signature=s&code=c&%74oken=x");
        assert_eq!(
            redacted,
            "object_id=a%2Fb&ticket=[redacted]&X-Amz-Signature=[redacted]&code=[redacted]\
             &%74oken=[redacted]"
        );
        // A pair without `=` keeps no value to leak.
        assert_eq!(redact_query("ticket&here=true"), "ticket&here=true");
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// An encoded, signed download ticket whose object id carries `marker`.
    fn canary_ticket(marker: &str) -> String {
        use aruna_core::structs::identity::realm::RealmId;
        use aruna_core::structs::storage::backend_import::TokenGrant;
        use aruna_core::structs::storage::distribution::ticket::{SignedTicket, Ticket};
        let realm_id = RealmId::from_bytes([1; 32]);
        let issuer = iroh::SecretKey::from_bytes(&[2; 32]);
        let ticket = Ticket {
            realm_id,
            issuer: issuer.public(),
            target: iroh::SecretKey::from_bytes(&[3; 32]).public(),
            user_id: aruna_core::user::id::UserId::local(Ulid::from_bytes([4; 16]), realm_id),
            grant: TokenGrant {
                token_hash: marker.to_string(),
                issuer: realm_id,
                issued_at_secs: 1,
                expires_at_secs: 20,
                via: None,
            },
            restrictions: None,
            session: None,
            object_id: marker.to_string(),
            nonce: [5; 16],
            issued_at: 10,
            expires_at: 20,
        };
        let signature = issuer.sign(&ticket.signing_bytes().unwrap());
        SignedTicket { ticket, signature }.encode().unwrap()
    }

    #[test]
    fn ticket_canary_unlogged() {
        // An issued ticket with a known marker must not appear in any log line.
        let marker = canary_ticket("CANARY0TICKET0MARKER");
        let marker = marker.as_str();
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let query = format!("object_id=x&ticket={marker}&here=true");
            trace_received(&Method::GET, "/api/v1/ga4gh/drs/v1/download", Some(&query));
            trace_received(
                &Method::GET,
                "/api/v1/data/x",
                Some(&format!("ticket={marker}")),
            );
        });
        let output = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(
            output.contains("here=true"),
            "the log line was written: {output}"
        );
        assert!(
            !output.contains(marker),
            "the ticket leaked into the log: {output}"
        );
    }

    #[test]
    fn slow_threshold_defaults() {
        assert_eq!(parse_slow_threshold(None), Duration::from_millis(300));
        assert_eq!(
            parse_slow_threshold(Some("garbage")),
            Duration::from_millis(300)
        );
        assert_eq!(parse_slow_threshold(Some("")), Duration::from_millis(300));
    }

    #[test]
    fn slow_threshold_override() {
        assert_eq!(
            parse_slow_threshold(Some("250")),
            Duration::from_millis(250)
        );
        assert_eq!(
            parse_slow_threshold(Some(" 1000 ")),
            Duration::from_millis(1000)
        );
    }

    #[test]
    fn slow_threshold_inclusive() {
        let threshold = parse_slow_threshold(Some("500"));
        assert!(!is_slow_request(Duration::from_millis(499), threshold));
        assert!(is_slow_request(Duration::from_millis(500), threshold));
        assert!(is_slow_request(Duration::from_millis(750), threshold));
    }

    // The middleware sees nested route templates; only the streaming ones skip the slow warning.
    #[tokio::test]
    async fn streaming_routes_skipped() {
        use axum::Router;
        use axum::body::Body;
        use axum::routing::get;
        use tower::ServiceExt;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = seen.clone();
        let inner = Router::new()
            .route("/edge/v1/notices", get(|| async {}))
            .route("/system/notifications/stream", get(|| async {}))
            .route("/compute/workflow-runs/{run_id}/events", get(|| async {}))
            .route("/compute/workflow-runs/{run_id}", get(|| async {}))
            .layer(axum::middleware::from_fn(
                move |request: Request, next: Next| {
                    let matched = request.extensions().get::<MatchedPath>();
                    let matched = matched.map(|matched| matched.as_str().to_string());
                    record.lock().unwrap().push(matched.unwrap_or_default());
                    next.run(request)
                },
            ));
        let app = Router::new().nest("/api/v1", inner);
        let uris = [
            "/api/v1/edge/v1/notices",
            "/api/v1/system/notifications/stream",
            "/api/v1/compute/workflow-runs/r1/events",
            "/api/v1/compute/workflow-runs/r1",
        ];
        for uri in uris {
            let request = http::Request::get(uri).body(Body::empty()).unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert!(response.status().is_success(), "{uri}");
        }
        let seen = seen.lock().unwrap().clone();
        let streaming: Vec<bool> = seen.iter().map(|route| is_streaming_route(route)).collect();
        assert_eq!(streaming, [true, true, true, false], "{seen:?}");
    }
}
