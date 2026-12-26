//! Transfers Invenio JSON and file bodies through the node's screened HTTP client.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::errors::StagingSourceError;
use aruna_core::repository::invenio::{REFERENCE_FILE, REFERENCE_RECORD};
use aruna_core::repository::remote::{InvenioAccess, InvenioError};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::source_access::{ResolvedSourceAccess, SourceMetadata};
use bytes::Bytes;
use reqwest::{Method, Response, Url};
use serde_json::Value;

use crate::egress::EgressGuard;

const REDIRECT_HOPS: usize = 5;
const JSON_ACCEPT: &str = "application/vnd.inveniordm.v1+json, application/json;q=0.9";

pub struct InvenioClient<'a> {
    egress: &'a EgressGuard,
    access: InvenioAccess,
}

impl<'a> InvenioClient<'a> {
    pub(crate) fn new(egress: &'a EgressGuard, access: InvenioAccess) -> Self {
        Self { egress, access }
    }

    pub(crate) fn with_guard(
        egress: &'a EgressGuard,
        endpoint: &str,
        token: Option<String>,
        metadata_limit: u64,
    ) -> Result<Self, InvenioError> {
        let access = InvenioAccess::new(endpoint, token, metadata_limit)?;
        Ok(Self::new(egress, access))
    }

    pub fn url(&self, segments: &[&str]) -> Result<Url, InvenioError> {
        self.access.url(segments)
    }

    pub fn link(&self, link: &str) -> Result<Url, InvenioError> {
        self.access.link(link)
    }

    // File bodies rely on the egress idle timeout; only metadata calls set a total deadline.
    fn request(&self, method: Method, url: Url) -> Result<reqwest::RequestBuilder, InvenioError> {
        self.link(url.as_str())?;
        let mut request = self
            .egress
            .repository_request(method, url)
            .map_err(|_| InvenioError::Egress)?;
        if let Some(token) = self.access.token() {
            request = request.bearer_auth(token);
        }
        Ok(request)
    }

    pub async fn json(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
    ) -> Result<Value, InvenioError> {
        let get = method == Method::GET;
        let mut request = self
            .request(method, url)?
            .header("Accept", JSON_ACCEPT)
            .timeout(Duration::from_secs(120));
        if let Some(body) = body {
            request = request.json(body);
        }
        let mut response = request.send().await.map_err(|_| InvenioError::Transport)?;
        // A GET follows redirects that stay on the repository API, such as a parent to its latest.
        let mut hops = 0;
        while get && is_redirect(&response) {
            hops += 1;
            if hops > REDIRECT_HOPS {
                return Err(InvenioError::Redirects);
            }
            let next = response
                .headers()
                .get("location")
                .and_then(|location| location.to_str().ok())
                .and_then(|location| response.url().join(location).ok())
                .ok_or(InvenioError::InvalidUrl)?;
            response = self
                .request(Method::GET, self.link(next.as_str())?)?
                .header("Accept", JSON_ACCEPT)
                .timeout(Duration::from_secs(120))
                .send()
                .await
                .map_err(|_| InvenioError::Transport)?;
        }
        self.read_json(response).await
    }

    async fn read_json(&self, mut response: Response) -> Result<Value, InvenioError> {
        check_status(&response)?;
        if response
            .content_length()
            .is_some_and(|size| size > self.access.metadata_limit())
        {
            return Err(InvenioError::Limit);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| InvenioError::Transport)?
        {
            let left = self
                .access
                .metadata_limit()
                .saturating_sub(body.len() as u64);
            if chunk.len() as u64 > left {
                return Err(InvenioError::Limit);
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| InvenioError::Json)
    }

    pub async fn update(
        &self,
        url: Url,
        body: &Value,
        revision: u64,
    ) -> Result<Value, InvenioError> {
        let response = self
            .request(Method::PUT, url)?
            .header("Accept", JSON_ACCEPT)
            .header("If-Match", revision.to_string())
            .json(body)
            .timeout(Duration::from_secs(120))
            .send()
            .await
            .map_err(|_| InvenioError::Transport)?;
        self.read_json(response).await
    }

    /// Deletes a repository resource; a missing one counts as deleted.
    pub async fn delete(&self, url: Url) -> Result<(), InvenioError> {
        let response = self
            .request(Method::DELETE, url)?
            .header("Accept", JSON_ACCEPT)
            .timeout(Duration::from_secs(120))
            .send()
            .await
            .map_err(|_| InvenioError::Transport)?;
        match response.status().as_u16() {
            404 => Ok(()),
            _ => check_status(&response),
        }
    }

    pub async fn download(&self, url: Url) -> Result<Response, InvenioError> {
        self.content(Method::GET, url, None, None).await
    }

    /// Follows storage redirects for file content only and screens every hop.
    /// The token is sent only while the target stays on the repository origin.
    async fn content(
        &self,
        method: Method,
        url: Url,
        timeout: Option<Duration>,
        range: Option<&std::ops::Range<u64>>,
    ) -> Result<Response, InvenioError> {
        let mut url = self.link(url.as_str())?;
        let mut authorized = true;
        for _ in 0..=REDIRECT_HOPS {
            authorized &= url.origin() == self.access.endpoint_url().origin();
            let mut request = self
                .egress
                .repository_request(method.clone(), url.clone())
                .map_err(|_| InvenioError::Egress)?
                .header("Accept", "*/*");
            if let Some(timeout) = timeout {
                request = request.timeout(timeout);
            }
            if let Some(range) = range {
                let last = range.end.saturating_sub(1);
                request = request.header("Range", format!("bytes={}-{last}", range.start));
            }
            if let Some(token) = self.access.token().filter(|_| authorized) {
                request = request.bearer_auth(token);
            }
            let response = request.send().await.map_err(|_| InvenioError::Transport)?;
            if !matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                check_status(&response)?;
                return Ok(response);
            }
            let next = response
                .headers()
                .get("location")
                .and_then(|location| location.to_str().ok())
                .and_then(|location| url.join(location).ok())
                .ok_or(InvenioError::InvalidUrl)?;
            if !matches!(next.scheme(), "https" | "http")
                || (url.scheme() == "https" && next.scheme() != "https")
                || !next.username().is_empty()
                || next.password().is_some()
            {
                return Err(InvenioError::InvalidUrl);
            }
            url = next;
        }
        Err(InvenioError::Redirects)
    }

    pub async fn head(
        &self,
        url: Url,
    ) -> Result<aruna_core::structs::execution::source_access::SourceMetadata, InvenioError> {
        let response = self
            .content(Method::HEAD, url, Some(Duration::from_secs(120)), None)
            .await?;
        let headers = response.headers();
        let text = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        Ok(
            aruna_core::structs::execution::source_access::SourceMetadata {
                content_length: text("content-length")
                    .and_then(|value| value.parse().ok())
                    .ok_or(InvenioError::Json)?,
                content_type: text("content-type").map(str::to_string),
                etag: text("etag").map(str::to_string),
                last_modified: text("last-modified")
                    .and_then(|value| chrono::DateTime::parse_from_rfc2822(value).ok())
                    .map(Into::into),
                source_version: None,
                digests: Default::default(),
            },
        )
    }

    pub async fn upload(
        &self,
        url: Url,
        size: u64,
        stream: BackendStream<Result<Bytes, StreamError>>,
    ) -> Result<(), InvenioError> {
        let response = self
            .request(Method::PUT, url)?
            .header("Accept", JSON_ACCEPT)
            .header("Content-Type", "application/octet-stream")
            .header("Content-Length", size)
            .body(reqwest::Body::wrap_stream(stream))
            .send()
            .await
            .map_err(|_| InvenioError::Transport)?;
        check_status(&response)
    }
}

/// Reads a referenced record file with the connector token, following screened storage redirects.
pub(crate) async fn head_reference(
    guard: &EgressGuard,
    access: &ResolvedSourceAccess,
) -> Result<SourceMetadata, StagingSourceError> {
    let (client, url) = reference_client(guard, access)?;
    client.head(url).await.map_err(reference_error)
}

pub(crate) async fn read_reference(
    guard: &EgressGuard,
    access: &ResolvedSourceAccess,
    range: Option<std::ops::Range<u64>>,
) -> Result<(SourceMetadata, BackendStream<Result<Bytes, StreamError>>), StagingSourceError> {
    let (client, url) = reference_client(guard, access)?;
    let metadata = client.head(url.clone()).await.map_err(reference_error)?;
    if range.as_ref().is_some_and(|range| range.start >= range.end) {
        return Err(StagingSourceError::ReadError("empty range".into()));
    }
    let response = client
        .content(Method::GET, url, None, range.as_ref())
        .await
        .map_err(reference_error)?;
    // A server that ignores the range would return the whole file at the wrong offset.
    if range.is_some() && response.status().as_u16() != 206 {
        return Err(StagingSourceError::ReadError(
            "repository ignored the byte range".into(),
        ));
    }
    if !matches_observation(&response, &metadata, range.as_ref()) {
        return Err(StagingSourceError::SourceUnstable);
    }
    let length = range.map_or(metadata.content_length, |range| range.end - range.start);
    let body = BackendStream::new(response.bytes_stream()).exactly(length);
    Ok((metadata, body))
}

/// Whether the body answers the observed file: same size and, when both carry one, same ETag.
/// A file that changed between the HEAD and the GET must fail, never serve other bytes.
fn matches_observation(
    response: &Response,
    metadata: &SourceMetadata,
    range: Option<&std::ops::Range<u64>>,
) -> bool {
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    let expected = range.map_or(metadata.content_length, |range| range.end - range.start);
    let total = metadata.content_length;
    // Another range of the same file would have the right length and total, and a whole file
    // comes without a range.
    let wanted = range.map(|range| format!("bytes {}-{}/{total}", range.start, range.end - 1));
    let served = header("content-range") == wanted.as_deref();
    response
        .content_length()
        .is_none_or(|length| length == expected)
        && served
        && header("etag")
            .zip(metadata.etag.as_deref())
            .is_none_or(|(served, observed)| served == observed)
}

fn reference_client<'a>(
    guard: &'a EgressGuard,
    access: &ResolvedSourceAccess,
) -> Result<(InvenioClient<'a>, Url), StagingSourceError> {
    let ResolvedSourceAccess::OpenDal { config, .. } = access;
    let value = |key: &str| {
        config
            .get(key)
            .ok_or_else(|| StagingSourceError::OperatorCreationFailed(format!("missing {key}")))
    };
    let client =
        InvenioClient::with_guard(guard, value("endpoint")?, config.get("token").cloned(), 0)
            .map_err(|error| StagingSourceError::OperatorCreationFailed(error.to_string()))?;
    let url = client
        .url(&[
            "records",
            value(REFERENCE_RECORD)?,
            "files",
            value(REFERENCE_FILE)?,
            "content",
        ])
        .map_err(|error| StagingSourceError::OperatorCreationFailed(error.to_string()))?;
    Ok((client, url))
}

fn reference_error(error: InvenioError) -> StagingSourceError {
    match error {
        InvenioError::Status(404 | 410) => StagingSourceError::NotFound,
        InvenioError::Status(401 | 403) => StagingSourceError::AccessDenied,
        error => StagingSourceError::ReadError(error.to_string()),
    }
}

fn is_redirect(response: &Response) -> bool {
    matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308)
}

fn check_status(response: &Response) -> Result<(), InvenioError> {
    if response.status().is_success() {
        Ok(())
    } else {
        Err(InvenioError::Status(response.status().as_u16()))
    }
}

#[cfg(test)]
#[path = "invenio_tests.rs"]
mod tests;
