//! Fetches files from a public HTTPS Git repository over Smart HTTP through the egress screen,
//! then unpacks regular files offline from a bare repository without ever creating a work tree.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::egress::{EgressError, EgressPolicy};
use aruna_core::outbound::{GitFetchError, GitFetchRequest, GitFetchResult};
use reqwest::{Method, StatusCode, Url};
use tokio::sync::Semaphore;

use crate::pack_unpack::{check_subpath, ensure_supported, extract_pack};
use crate::smart_http::{MAX_PACK_BYTES, demux_pack, parse_refs, resolve_oid, upload_body};

/// Maximum concurrent Git fetches buffered and unpacked per node.
const MAX_CONCURRENT_FETCHES: usize = 2;
/// Maximum screened HTTPS redirects followed per Smart HTTP exchange.
const MAX_REDIRECTS: usize = 3;
/// Maximum bytes read from `info/refs?service=git-upload-pack`.
const MAX_REFS_BYTES: usize = 4 * 1024 * 1024;

static FETCH_PERMITS: Semaphore = Semaphore::const_new(MAX_CONCURRENT_FETCHES);

/// Fetches a Git revision over egress-screened HTTPS Smart HTTP and extracts regular files.
pub(crate) async fn fetch_git(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    request: GitFetchRequest,
) -> Result<GitFetchResult, GitFetchError> {
    ensure_supported()?;
    let base_url = check_url(&request.url, policy)?;
    check_revision(request.revision.as_deref())?;
    let subpath = check_subpath(request.path.as_deref())?;
    let deadline = request.deadline;
    tokio::time::timeout(deadline, async move {
        let _permit = FETCH_PERMITS
            .acquire()
            .await
            .map_err(|_| GitFetchError::Unavailable("Git fetch queue closed".into()))?;
        let (canonical, refs_body) = fetch_refs(http, policy, base_url).await?;
        let refs = parse_refs(&refs_body)?;
        let oid = resolve_oid(&refs, request.revision.as_deref())?;
        let (want_body, sideband) = upload_body(&oid, &refs);
        let upload_body = fetch_pack(http, policy, canonical, want_body).await?;
        let demuxed = demux_pack(&upload_body, sideband, refs.object_format.as_deref())?;
        extract_pack(
            &demuxed.pack,
            &demuxed.shallows,
            &oid,
            refs.object_format.as_deref(),
            subpath.as_deref(),
            request.max_files,
            request.max_bytes,
        )
        .await
    })
    .await
    .map_err(|_| GitFetchError::Unavailable("Git fetch timed out".into()))?
}

fn check_url(raw: &str, policy: &EgressPolicy) -> Result<Url, GitFetchError> {
    let url =
        Url::parse(raw).map_err(|error| GitFetchError::Invalid(format!("Git URL: {error}")))?;
    screen_url(&url, policy)?;
    Ok(url)
}

fn screen_url(url: &Url, policy: &EgressPolicy) -> Result<(), GitFetchError> {
    if url.scheme() != "https" {
        return Err(GitFetchError::Invalid("the Git URL must use https".into()));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(GitFetchError::Invalid(
            "the Git URL must not embed credentials".into(),
        ));
    }
    let host = url
        .host_str()
        .ok_or_else(|| GitFetchError::Invalid("the Git URL has no host".into()))?;
    policy
        .check_host(host)
        .map_err(|error| GitFetchError::Blocked(error.to_string()))
}

fn check_revision(revision: Option<&str>) -> Result<(), GitFetchError> {
    let Some(revision) = revision else {
        return Ok(());
    };
    let invalid = revision.is_empty()
        || revision.starts_with('-')
        || revision.contains("..")
        || revision
            .chars()
            .any(|character| character.is_whitespace() || character.is_control());
    if invalid {
        return Err(GitFetchError::Invalid(
            "the Git revision is not valid".into(),
        ));
    }
    Ok(())
}

fn append_path(base: &Url, suffix: &str) -> Url {
    let mut next = base.clone();
    next.set_query(None);
    next.set_fragment(None);
    let path = next.path().trim_end_matches('/');
    next.set_path(&format!("{path}/{suffix}"));
    next
}

async fn fetch_refs(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    base: Url,
) -> Result<(Url, Vec<u8>), GitFetchError> {
    let mut url = append_path(&base, "info/refs");
    url.set_query(Some("service=git-upload-pack"));
    let (final_url, body) = send_screened(
        http,
        policy,
        Method::GET,
        url,
        None,
        &[("Accept", "application/x-git-upload-pack-advertisement")],
        MAX_REFS_BYTES,
    )
    .await?;
    let mut canonical = final_url;
    canonical.set_query(None);
    canonical.set_fragment(None);
    let trimmed = canonical.path().trim_end_matches('/');
    let repo_path = trimmed
        .strip_suffix("/info/refs")
        .unwrap_or(trimmed)
        .to_owned();
    canonical.set_path(&repo_path);
    Ok((canonical, body))
}

async fn fetch_pack(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    base: Url,
    body: Vec<u8>,
) -> Result<Vec<u8>, GitFetchError> {
    let url = append_path(&base, "git-upload-pack");
    let (_, response) = send_screened(
        http,
        policy,
        Method::POST,
        url,
        Some(body),
        &[
            ("Content-Type", "application/x-git-upload-pack-request"),
            ("Accept", "application/x-git-upload-pack-result"),
        ],
        MAX_PACK_BYTES,
    )
    .await?;
    Ok(response)
}

async fn send_screened(
    http: &reqwest::Client,
    policy: &EgressPolicy,
    method: Method,
    mut url: Url,
    body: Option<Vec<u8>>,
    headers: &[(&str, &str)],
    max_bytes: usize,
) -> Result<(Url, Vec<u8>), GitFetchError> {
    for hops in 0..=MAX_REDIRECTS {
        if let Err(error) = screen_url(&url, policy) {
            return Err(match hops {
                0 => error,
                _ => GitFetchError::Blocked(error.to_string()),
            });
        }
        let mut builder = http
            .request(method.clone(), url.clone())
            .header("User-Agent", "git/aruna");
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        if let Some(payload) = &body {
            builder = builder.body(payload.clone());
        }
        let mut response = builder.send().await.map_err(map_send_error)?;
        let status = response.status();
        if is_redirect(status) {
            if hops == MAX_REDIRECTS {
                return Err(GitFetchError::Blocked("too many redirects".into()));
            }
            if method == Method::POST
                && !matches!(
                    status,
                    StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT
                )
            {
                return Err(GitFetchError::Blocked(
                    "Git server redirected upload-pack with non-preserving status".into(),
                ));
            }
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| GitFetchError::Blocked("redirect missing location header".into()))?;
            url = url
                .join(location)
                .map_err(|error| GitFetchError::Blocked(format!("invalid redirect: {error}")))?;
            continue;
        }
        if !status.is_success() {
            return Err(map_status(status));
        }
        let mut collected = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            GitFetchError::Unavailable(format!("Git response: {}", error.without_url()))
        })? {
            if collected.len() + chunk.len() > max_bytes {
                return Err(GitFetchError::Invalid(format!(
                    "Git response exceeds limit of {max_bytes} bytes"
                )));
            }
            collected.extend_from_slice(&chunk);
        }
        return Ok((url, collected));
    }
    Err(GitFetchError::Blocked("too many redirects".into()))
}

fn map_send_error(error: reqwest::Error) -> GitFetchError {
    if let Some(denial) = egress_denial(&error) {
        return GitFetchError::Blocked(denial.to_string());
    }
    GitFetchError::Unavailable(format!("Git request: {}", error.without_url()))
}

fn egress_denial<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a EgressError> {
    let mut current = Some(error);
    while let Some(source) = current {
        if let Some(egress) = source.downcast_ref::<EgressError>() {
            return match egress {
                EgressError::BlockedAddress(_)
                | EgressError::NoAllowedAddress(_)
                | EgressError::MissingHost(_)
                | EgressError::SchemeDowngrade(_) => Some(egress),
                EgressError::ResolveFailed { .. } => None,
            };
        }
        current = source.source();
    }
    None
}

fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

fn map_status(status: StatusCode) -> GitFetchError {
    if status == StatusCode::NOT_FOUND {
        return GitFetchError::Invalid("Git repository was not found".into());
    }
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        return GitFetchError::Invalid("Git repository requires authentication".into());
    }
    if status.is_client_error() {
        return GitFetchError::Invalid(format!("Git server returned HTTP {}", status.as_u16()));
    }
    GitFetchError::Unavailable(format!("Git server returned HTTP {}", status.as_u16()))
}

#[cfg(all(test, target_os = "linux"))]
#[path = "git_tests.rs"]
mod tests;

#[cfg(all(test, not(target_os = "linux")))]
mod host_tests {
    use std::time::Duration;

    use aruna_core::egress::EgressPolicy;
    use aruna_core::outbound::{GitFetchError, GitFetchRequest};

    use super::fetch_git;

    #[tokio::test]
    async fn refuses_unsupported_host() {
        let client = reqwest::Client::new();
        let request = GitFetchRequest {
            url: "https://example.org/repo.git".into(),
            revision: None,
            path: None,
            max_files: 16,
            max_bytes: 1024,
            deadline: Duration::from_secs(5),
        };
        assert!(matches!(
            fetch_git(&client, &EgressPolicy::strict(), request).await,
            Err(GitFetchError::Invalid(_))
        ));
    }
}
