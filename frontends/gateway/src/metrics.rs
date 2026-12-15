//! Counts applet requests by status class and outcome in the gateway's own registry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use axum::http::StatusCode;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::{Registry, Unit};

/// Upper bounds of the duration buckets in seconds, from a cached decision to a slow node.
const DURATION_BUCKETS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// The request metrics of one gateway process. Every label value comes from a fixed set,
/// never from a host name.
#[derive(Debug)]
pub(crate) struct Metrics {
    registry: Registry,
    requests: Family<RequestLabels, Counter>,
    duration: Family<OutcomeLabels, Histogram>,
}

impl Metrics {
    pub(crate) fn new() -> Self {
        let mut registry = Registry::with_prefix("aruna_gateway");
        let requests = Family::<RequestLabels, Counter>::default();
        registry.register(
            "requests",
            "Applet requests by status class and outcome",
            requests.clone(),
        );
        let duration = Family::<OutcomeLabels, Histogram>::new_with_constructor(|| {
            Histogram::new(DURATION_BUCKETS)
        });
        registry.register_with_unit(
            "request_duration",
            "Time from an applet request to its response headers, by outcome",
            Unit::Seconds,
            duration.clone(),
        );
        Self {
            registry,
            requests,
            duration,
        }
    }

    pub(crate) fn record(&self, outcome: Outcome, status: StatusCode, elapsed: Duration) {
        self.requests
            .get_or_create(&RequestLabels {
                status: status_class(status),
                outcome: outcome.as_str(),
            })
            .inc();
        self.duration
            .get_or_create(&OutcomeLabels {
                outcome: outcome.as_str(),
            })
            .observe(elapsed.as_secs_f64());
    }

    /// The OpenMetrics text of every series.
    pub(crate) fn render(&self) -> Result<String, std::fmt::Error> {
        let mut body = String::new();
        encode(&mut body, &self.registry)?;
        Ok(body)
    }
}

/// Where an applet request ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The request reached the files or the runtime routes of an applet.
    Served,
    /// The request named no valid host, or no applet serves the host.
    UnknownHost,
    /// The gateway refused the request by policy, such as a service worker script.
    Refused,
    /// No node answered for the host, so the gateway could not decide.
    Unavailable,
}

impl Outcome {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Served => "served",
            Self::UnknownHost => "unknown_host",
            Self::Refused => "refused",
            Self::Unavailable => "unavailable",
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RequestLabels {
    status: &'static str,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OutcomeLabels {
    outcome: &'static str,
}

fn status_class(status: StatusCode) -> &'static str {
    match status.as_u16() / 100 {
        1 => "1xx",
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        5 => "5xx",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Durations are passed in, so the sums are fixed numbers.
    #[test]
    fn requests_rendered() {
        let metrics = Metrics::new();
        metrics.record(Outcome::Served, StatusCode::OK, Duration::from_millis(250));
        let not_modified = StatusCode::NOT_MODIFIED;
        metrics.record(Outcome::Served, not_modified, Duration::from_millis(500));
        let not_found = StatusCode::NOT_FOUND;
        metrics.record(Outcome::UnknownHost, not_found, Duration::from_millis(1));
        let forbidden = StatusCode::FORBIDDEN;
        metrics.record(Outcome::Refused, forbidden, Duration::from_millis(1));
        let busy = StatusCode::SERVICE_UNAVAILABLE;
        metrics.record(Outcome::Unavailable, busy, Duration::from_secs(5));

        let body = metrics.render().expect("render");
        for line in [
            "# TYPE aruna_gateway_requests counter",
            "aruna_gateway_requests_total{status=\"2xx\",outcome=\"served\"} 1",
            "aruna_gateway_requests_total{status=\"3xx\",outcome=\"served\"} 1",
            "aruna_gateway_requests_total{status=\"4xx\",outcome=\"unknown_host\"} 1",
            "aruna_gateway_requests_total{status=\"4xx\",outcome=\"refused\"} 1",
            "aruna_gateway_requests_total{status=\"5xx\",outcome=\"unavailable\"} 1",
            "# TYPE aruna_gateway_request_duration_seconds histogram",
            "aruna_gateway_request_duration_seconds_sum{outcome=\"served\"} 0.75",
            "aruna_gateway_request_duration_seconds_count{outcome=\"served\"} 2",
            "aruna_gateway_request_duration_seconds_bucket{le=\"0.25\",outcome=\"served\"} 1",
            "aruna_gateway_request_duration_seconds_bucket{le=\"0.5\",outcome=\"served\"} 2",
            "aruna_gateway_request_duration_seconds_bucket{le=\"5.0\",outcome=\"unavailable\"} 1",
            "# EOF",
        ] {
            assert!(
                body.lines().any(|row| row == line),
                "missing {line} in {body}"
            );
        }
        assert_eq!(status_class(StatusCode::CONTINUE), "1xx");
    }
}
