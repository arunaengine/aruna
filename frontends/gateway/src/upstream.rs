//! Calls the node's edge routes with the edge key: host decisions, files and runtime calls.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use reqwest::{Method, RequestBuilder, StatusCode};
use serde::Deserialize;

use crate::GatewayError;

/// How long the gateway waits for a node to start answering.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// What the edge serves now for an applet host.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Serving {
    Live,
    Preview,
    FeaturePaused,
    Paused,
    Gone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    Private,
    GroupMembers,
    Public,
}

/// The node's answer for one host, read from `GET /api/v1/edge/v1/hosts/{host}`.
#[derive(Clone, Debug, Deserialize)]
pub struct Decision {
    pub applet_id: String,
    #[serde(default)]
    pub host_node: String,
    pub custom_domain: bool,
    pub serving: Serving,
    pub version: Option<u32>,
    pub access: Access,
    #[serde(default)]
    pub frame_ancestors: Vec<String>,
    #[serde(default)]
    pub guests: bool,
    #[serde(default)]
    pub guests_in_frames: bool,
    pub portal_origin: Option<String>,
    pub max_age_s: u32,
}

/// A host decision with the node that gave it; that node also serves the applet's files.
#[derive(Clone, Debug)]
pub struct Answer {
    pub decision: Decision,
    pub node: usize,
}

/// The node API client of the gateway.
#[derive(Clone)]
pub struct Upstream {
    client: reqwest::Client,
    bases: Vec<String>,
    key: String,
}

impl Upstream {
    pub fn new(
        mut bases: Vec<String>,
        key: String,
        roots: Vec<reqwest::Certificate>,
    ) -> Result<Self, GatewayError> {
        let client = reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .tls_certs_merge(roots)
            .build()
            .map_err(|error| GatewayError::Settings(error.to_string()))?;
        for base in &mut bases {
            base.truncate(base.trim_end_matches('/').len());
            if url::Url::parse(base).is_ok_and(|url| url.path() == "/") {
                base.push_str("/api/v1");
            }
        }
        Ok(Self { client, bases, key })
    }

    pub fn nodes(&self) -> usize {
        self.bases.len()
    }

    /// A request to `path` on node `node`, carrying the edge key.
    pub fn request(&self, node: usize, method: Method, path: &str) -> RequestBuilder {
        let base = self.bases.get(node).map(String::as_str).unwrap_or_default();
        self.client
            .request(method, format!("{base}{path}"))
            .header("x-aruna-edge-key", &self.key)
    }

    /// `path` with the encoded query `pairs`.
    pub fn with_query(path: &str, pairs: &[(&str, &str)]) -> String {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query.extend_pairs(pairs);
        format!("{path}?{}", query.finish())
    }

    /// Asks each node in order; the first that knows the host answers. `None` means every node
    /// said it serves no such host, and an error means at least one node could not say.
    pub async fn decide(&self, host: &str) -> Result<Option<Answer>, String> {
        let mut failure = None;
        for node in 0..self.bases.len() {
            let sent = self.request(node, Method::GET, &format!("/edge/v1/hosts/{host}"));
            let response = match sent.timeout(CONNECT_TIMEOUT).send().await {
                Ok(response) => response,
                Err(error) => {
                    failure = Some(error.to_string());
                    continue;
                }
            };
            match response.status() {
                StatusCode::NOT_FOUND => {}
                status if status.is_success() => match response.json::<Decision>().await {
                    Ok(decision) => return Ok(Some(Answer { decision, node })),
                    Err(error) => failure = Some(error.to_string()),
                },
                status => failure = Some(format!("unexpected status {status}")),
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mounts_edge_requests() {
        let bases = vec![
            "http://aruna:3000/".into(),
            "https://node.example/api/v1/".into(),
        ];
        let upstream = Upstream::new(bases, "test".into(), Vec::new()).unwrap();
        let path = Upstream::with_query("/edge/v1/notices", &[("after", "a+b")]);
        for (node, origin) in ["http://aruna:3000", "https://node.example"]
            .into_iter()
            .enumerate()
        {
            let request = upstream.request(node, Method::GET, &path).build().unwrap();
            assert_eq!(
                request.url().as_str(),
                format!("{origin}/api/v1/edge/v1/notices?after=a%2Bb")
            );
            assert_eq!(request.headers()["x-aruna-edge-key"], "test");
        }
    }
}
