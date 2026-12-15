//! Tests egress-screened HTTPS Git Smart HTTP fetch against a local TLS Git server.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use aruna_core::egress::EgressPolicy;
use aruna_core::outbound::{GitFetchError, GitFetchRequest};
use proptest::prelude::{TestCaseError, prop_assert, prop_assert_eq, proptest};
use proptest::sample::select;
use rcgen::{CertificateParams, KeyPair, SanType};
use rustls::pki_types::PrivateKeyDer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use super::{check_url, fetch_git, screen_url};
use crate::connection::tests::{decision, ip_address, seeded};

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Tester")
        .env("GIT_AUTHOR_EMAIL", "test@example.org")
        .env("GIT_COMMITTER_NAME", "Tester")
        .env("GIT_COMMITTER_EMAIL", "test@example.org")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(args)
        .output()
        .expect("git command runs");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

struct SampleRepo {
    _dir: tempfile::TempDir,
    bare: PathBuf,
    main_commit: String,
    feature_commit: String,
}

fn sample_repo() -> SampleRepo {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    let bare = dir.path().join("repo.git");
    std::fs::create_dir_all(work.join("sub")).unwrap();
    git(&work, &["init", "-b", "main"]);
    std::fs::write(work.join("main.nf"), "workflow { println 'main' }\n").unwrap();
    std::fs::write(work.join("sub/hello.cwl"), "cwlVersion: v1.2\n").unwrap();
    let script = work.join("run.sh");
    std::fs::write(&script, "#!/bin/sh\necho hi\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::os::unix::fs::symlink("/etc/passwd", work.join("escape.link")).unwrap();
    }
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "initial"]);
    let main_commit = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["tag", "-a", "v1.0", "-m", "release v1.0"]);

    git(&work, &["checkout", "-b", "feature"]);
    std::fs::write(work.join("main.nf"), "workflow { println 'feature' }\n").unwrap();
    git(&work, &["add", "main.nf"]);
    git(&work, &["commit", "-m", "feature change"]);
    let feature_commit = git(&work, &["rev-parse", "HEAD"]);

    git(
        dir.path(),
        &[
            "clone",
            "--bare",
            work.to_str().unwrap(),
            bare.to_str().unwrap(),
        ],
    );
    git(&bare, &["symbolic-ref", "HEAD", "refs/heads/main"]);
    SampleRepo {
        _dir: dir,
        bare,
        main_commit,
        feature_commit,
    }
}

enum RouteMode {
    Repo(PathBuf),
    Redirect(String, u16),
}

// rustls deprecates ring and the implicit-provider builder; the test keeps both.
#[allow(deprecated)]
async fn start_tls_server(mode: RouteMode) -> (String, reqwest::Client) {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params
        .subject_alt_names
        .push(SanType::IpAddress(std::net::IpAddr::V4(
            std::net::Ipv4Addr::LOCALHOST,
        )));
    let cert = params.self_signed(&key).unwrap();
    let cert_der = cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(key.serialize_der().into());
    let server_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server_config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mode = Arc::new(mode);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            let mode = mode.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(stream).await else {
                    return;
                };
                let Some((method, target, body)) = read_http_request(&mut tls).await else {
                    return;
                };
                let response = handle_request(&mode, &method, &target, &body);
                let _ = tls.write_all(&response).await;
                let _ = tls.shutdown().await;
            });
        }
    });
    let root = reqwest::Certificate::from_der(cert_der.as_ref()).unwrap();
    let client = reqwest::Client::builder()
        .add_root_certificate(root)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    (format!("https://{addr}"), client)
}

async fn read_http_request<S: AsyncReadExt + Unpin>(
    stream: &mut S,
) -> Option<(String, String, Vec<u8>)> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(index) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let head = std::str::from_utf8(&buffer[..header_end]).ok()?;
    let mut lines = head.split("\r\n");
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    let content_length: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let mut body = buffer[header_end..].to_vec();
    while body.len() < content_length {
        let read = stream.read(&mut chunk).await.ok()?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);
    Some((method, target, body))
}

fn http_reply(status: &str, content_type: &str, extra_headers: &str, body: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

fn handle_request(mode: &RouteMode, method: &str, target: &str, body: &[u8]) -> Vec<u8> {
    match mode {
        RouteMode::Redirect(location, code) => {
            let status = format!("{code} Redirect");
            let header = format!("Location: {location}\r\n");
            http_reply(&status, "text/plain", &header, b"")
        }
        RouteMode::Repo(bare) => {
            if method == "GET" && target == "/short/info/refs?service=git-upload-pack" {
                return http_reply(
                    "301 Moved Permanently",
                    "text/plain",
                    "Location: /repo.git/info/refs?service=git-upload-pack\r\n",
                    b"",
                );
            }
            if method == "GET" && target == "/repo.git/info/refs?service=git-upload-pack" {
                let out = Command::new("git")
                    .args(["upload-pack", "--stateless-rpc", "--advertise-refs"])
                    .arg(bare)
                    .output()
                    .unwrap();
                assert!(out.status.success());
                let mut payload = b"001e# service=git-upload-pack\n0000".to_vec();
                payload.extend_from_slice(&out.stdout);
                return http_reply(
                    "200 OK",
                    "application/x-git-upload-pack-advertisement",
                    "",
                    &payload,
                );
            }
            if method == "POST" && target == "/repo.git/git-upload-pack" {
                let mut child = Command::new("git")
                    .args(["upload-pack", "--stateless-rpc"])
                    .arg(bare)
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap();
                std::io::Write::write_all(&mut child.stdin.take().unwrap(), body).unwrap();
                let out = child.wait_with_output().unwrap();
                assert!(
                    out.status.success(),
                    "upload-pack stderr: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                return http_reply(
                    "200 OK",
                    "application/x-git-upload-pack-result",
                    "",
                    &out.stdout,
                );
            }
            http_reply("404 Not Found", "text/plain", "", b"not found")
        }
    }
}

fn request(url: String) -> GitFetchRequest {
    GitFetchRequest {
        url,
        revision: None,
        path: None,
        max_files: 64,
        max_bytes: 1024 * 1024,
        deadline: Duration::from_secs(15),
    }
}

#[tokio::test]
async fn fetches_repository_files() {
    let repo = sample_repo();
    let (base, client) = start_tls_server(RouteMode::Repo(repo.bare.clone())).await;
    let policy = EgressPolicy::loopback();

    // Default HEAD via canonical redirect `/short` -> `/repo.git`.
    let head = fetch_git(&client, &policy, request(format!("{base}/short")))
        .await
        .unwrap();
    assert_eq!(head.commit, repo.main_commit);
    let paths: Vec<&str> = head.files.iter().map(|file| file.path.as_str()).collect();
    assert_eq!(paths, vec!["main.nf", "run.sh", "sub/hello.cwl"]);
    #[cfg(unix)]
    assert!(
        head.files
            .iter()
            .find(|file| file.path == "run.sh")
            .unwrap()
            .executable
    );

    // Feature branch + subdirectory extraction.
    let mut branch = request(format!("{base}/repo.git"));
    branch.revision = Some("feature".into());
    let fetched = fetch_git(&client, &policy, branch).await.unwrap();
    assert_eq!(fetched.commit, repo.feature_commit);
    let main_nf = fetched
        .files
        .iter()
        .find(|file| file.path == "main.nf")
        .unwrap();
    assert_eq!(main_nf.content, b"workflow { println 'feature' }\n");

    // Annotated tag peels to commit and subdir strips prefix.
    let mut tag_subpath = request(format!("{base}/repo.git"));
    tag_subpath.revision = Some("v1.0".into());
    tag_subpath.path = Some("sub".into());
    let sub = fetch_git(&client, &policy, tag_subpath).await.unwrap();
    assert_eq!(sub.commit, repo.main_commit);
    assert_eq!(sub.files.len(), 1);
    assert_eq!(sub.files[0].path, "hello.cwl");

    // A regular file path is rejected as not a directory.
    let mut file_path = request(format!("{base}/repo.git"));
    file_path.path = Some("main.nf".into());
    assert!(matches!(
        fetch_git(&client, &policy, file_path).await,
        Err(GitFetchError::Invalid(_))
    ));
}

#[tokio::test]
async fn enforces_egress_policy() {
    let repo = sample_repo();
    let (base, client) = start_tls_server(RouteMode::Repo(repo.bare.clone())).await;

    // Strict production egress policy refuses loopback immediately.
    let blocked = fetch_git(
        &client,
        &EgressPolicy::strict(),
        request(format!("{base}/repo.git")),
    )
    .await
    .unwrap_err();
    assert!(matches!(blocked, GitFetchError::Blocked(_)), "{blocked:?}");

    // Plain HTTP and embedded credentials are refused before any request.
    let http_error = fetch_git(
        &client,
        &EgressPolicy::loopback(),
        request("http://127.0.0.1/repo.git".into()),
    )
    .await
    .unwrap_err();
    assert!(matches!(http_error, GitFetchError::Invalid(_)));

    let credentials_error = fetch_git(
        &client,
        &EgressPolicy::loopback(),
        request("https://user:pass@127.0.0.1/repo.git".into()),
    )
    .await
    .unwrap_err();
    assert!(matches!(credentials_error, GitFetchError::Invalid(_)));

    // File count and byte caps reject oversized trees.
    let mut tiny_files = request(format!("{base}/repo.git"));
    tiny_files.max_files = 1;
    assert!(matches!(
        fetch_git(&client, &EgressPolicy::loopback(), tiny_files).await,
        Err(GitFetchError::Invalid(_))
    ));
    let mut tiny_bytes = request(format!("{base}/repo.git"));
    tiny_bytes.max_bytes = 5;
    assert!(matches!(
        fetch_git(&client, &EgressPolicy::loopback(), tiny_bytes).await,
        Err(GitFetchError::Invalid(_))
    ));

    // Redirect downgrading to HTTP or targeting private IP is blocked.
    let (downgrade_base, downgrade_client) =
        start_tls_server(RouteMode::Redirect("http://127.0.0.1/repo.git".into(), 302)).await;
    let error = fetch_git(
        &downgrade_client,
        &EgressPolicy::loopback(),
        request(format!("{downgrade_base}/repo.git")),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, GitFetchError::Blocked(_)), "{error:?}");

    let (ssrf_base, ssrf_client) = start_tls_server(RouteMode::Redirect(
        "https://169.254.169.254/latest".into(),
        302,
    ))
    .await;
    let error = fetch_git(
        &ssrf_client,
        &EgressPolicy::loopback(),
        request(format!("{ssrf_base}/repo.git")),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, GitFetchError::Blocked(_)), "{error:?}");
}

struct StubResolver {
    denial: bool,
}

impl reqwest::dns::Resolve for StubResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_owned();
        let denial = self.denial;
        Box::pin(async move {
            let error: Box<dyn std::error::Error + Send + Sync> = match denial {
                true => Box::new(aruna_core::egress::EgressError::NoAllowedAddress(host)),
                false => Box::new(aruna_core::egress::EgressError::ResolveFailed {
                    host,
                    reason: "temporary dns failure".into(),
                }),
            };
            Err(error)
        })
    }
}

#[tokio::test]
async fn pins_sha256_denials() {
    // 1. A branch literally named after `main_commit` must not hijack a full commit pin.
    let repo = sample_repo();
    git(
        &repo.bare,
        &[
            "update-ref",
            &format!("refs/heads/{}", repo.main_commit),
            &repo.feature_commit,
        ],
    );
    let decoy_oid = "a".repeat(40);
    git(
        &repo.bare,
        &[
            "update-ref",
            &format!("refs/heads/{decoy_oid}"),
            &repo.feature_commit,
        ],
    );
    // A colliding tag named `refs/tags/refs/heads/main` must not shadow explicit `refs/heads/main`.
    git(
        &repo.bare,
        &[
            "update-ref",
            "refs/tags/refs/heads/main",
            &repo.feature_commit,
        ],
    );
    let (base, client) = start_tls_server(RouteMode::Repo(repo.bare.clone())).await;
    let policy = EgressPolicy::loopback();

    let mut pinned = request(format!("{base}/repo.git"));
    pinned.revision = Some(repo.main_commit.clone());
    let fetched = fetch_git(&client, &policy, pinned).await.unwrap();
    assert_eq!(fetched.commit, repo.main_commit);
    let main_nf = fetched
        .files
        .iter()
        .find(|file| file.path == "main.nf")
        .unwrap();
    assert_eq!(main_nf.content, b"workflow { println 'main' }\n");

    // Explicit `refs/heads/main` resolves directly instead of `refs/tags/refs/heads/main`.
    let mut qualified_head = request(format!("{base}/repo.git"));
    qualified_head.revision = Some("refs/heads/main".into());
    let from_qualified = fetch_git(&client, &policy, qualified_head).await.unwrap();
    assert_eq!(from_qualified.commit, repo.main_commit);

    // Explicit `refs/tags/v1.0` peels an annotated tag to its commit.
    let mut qualified_tag = request(format!("{base}/repo.git"));
    qualified_tag.revision = Some("refs/tags/v1.0".into());
    let from_tag = fetch_git(&client, &policy, qualified_tag).await.unwrap();
    assert_eq!(from_tag.commit, repo.main_commit);

    // Explicit `refs/heads/<oid>` still resolves the named branch.
    let mut explicit_ref = request(format!("{base}/repo.git"));
    explicit_ref.revision = Some(format!("refs/heads/{}", repo.main_commit));
    let from_ref = fetch_git(&client, &policy, explicit_ref).await.unwrap();
    assert_eq!(from_ref.commit, repo.feature_commit);

    // An unknown 40-hex commit pin is rejected instead of falling back to the matching branch.
    let mut unknown_pin = request(format!("{base}/repo.git"));
    unknown_pin.revision = Some(decoy_oid);
    assert!(matches!(
        fetch_git(&client, &policy, unknown_pin).await,
        Err(GitFetchError::Invalid(_))
    ));

    // 2. SHA-256 repository negotiates `object-format=sha256` and rejects SHA-1-width pins.
    let sha256_dir = tempfile::tempdir().unwrap();
    let work = sha256_dir.path().join("work");
    let bare = sha256_dir.path().join("repo.git");
    std::fs::create_dir_all(&work).unwrap();
    git(&work, &["init", "--object-format=sha256", "-b", "main"]);
    std::fs::write(work.join("main.nf"), "workflow { println 'sha256' }\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "sha256 initial"]);
    let sha256_commit = git(&work, &["rev-parse", "HEAD"]);
    assert_eq!(sha256_commit.len(), 64);
    git(
        sha256_dir.path(),
        &[
            "clone",
            "--bare",
            work.to_str().unwrap(),
            bare.to_str().unwrap(),
        ],
    );
    git(&bare, &["symbolic-ref", "HEAD", "refs/heads/main"]);
    let (sha256_base, sha256_client) = start_tls_server(RouteMode::Repo(bare)).await;
    let mut sha256_req = request(format!("{sha256_base}/repo.git"));
    sha256_req.revision = Some(sha256_commit.clone());
    let sha256_fetched = fetch_git(&sha256_client, &policy, sha256_req)
        .await
        .unwrap();
    assert_eq!(sha256_fetched.commit, sha256_commit);
    assert_eq!(sha256_fetched.files.len(), 1);
    assert_eq!(sha256_fetched.files[0].path, "main.nf");

    let mut wrong_width = request(format!("{sha256_base}/repo.git"));
    wrong_width.revision = Some("b".repeat(40));
    assert!(matches!(
        fetch_git(&sha256_client, &policy, wrong_width).await,
        Err(GitFetchError::Invalid(_))
    ));

    // 3. DNS policy denial maps to Blocked (400), while lookup errors stay Unavailable (503).
    let blocked_client = reqwest::Client::builder()
        .dns_resolver(Arc::new(StubResolver { denial: true }))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let blocked = fetch_git(
        &blocked_client,
        &EgressPolicy::strict(),
        request("https://blocked.example.test/repo.git".into()),
    )
    .await
    .unwrap_err();
    assert!(matches!(blocked, GitFetchError::Blocked(_)), "{blocked:?}");

    let failed_client = reqwest::Client::builder()
        .dns_resolver(Arc::new(StubResolver { denial: false }))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let failed = fetch_git(
        &failed_client,
        &EgressPolicy::strict(),
        request("https://broken.example.test/repo.git".into()),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(failed, GitFetchError::Unavailable(_)),
        "{failed:?}"
    );
}

proptest! {
    #![proptest_config(seeded(512))]

    // A redirect target is screened like a first request: HTTPS only, no credentials, and every
    // relative spelling that leads to a forbidden address is refused.
    #[test]
    fn hops_screened_alike(
        address in ip_address(),
        user in select(vec!["", "user@", "user:secret@", ":secret@"]),
    ) {
        let policy = EgressPolicy::strict();
        let base = "https://example.org/repo.git/info/refs?service=git-upload-pack";
        let base = reqwest::Url::parse(base)
            .map_err(|error| TestCaseError::fail(error.to_string()))?;
        let host = match address {
            IpAddr::V4(v4) => v4.to_string(),
            IpAddr::V6(v6) => format!("[{v6}]"),
        };
        let judged = decision(address);
        prop_assert!(judged.is_some(), "{} is not judged", address);
        let verdict = (judged.unwrap_or(Ok(())))
            .map_err(|error| GitFetchError::Blocked(error.to_string()));
        let https = match user {
            "" => verdict,
            _ => Err(GitFetchError::Invalid("the Git URL must not embed credentials".into())),
        };
        let plain = Err(GitFetchError::Invalid("the Git URL must use https".into()));
        let hops = [
            (format!("https://{user}{host}/x.git"), https.clone()),
            (format!("//{user}{host}/x.git"), https.clone()),
            (format!("\\\\{user}{host}/x.git"), https.clone()),
            (format!("/\\{user}{host}/x.git"), https),
            (format!("http://{host}/x.git"), plain),
            ("../../other.git".to_string(), Ok(())),
        ];
        for (location, expected) in hops {
            let next = (base.join(&location))
                .map_err(|error| TestCaseError::fail(format!("{location}: {error}")))?;
            let hop = screen_url(&next, &policy);
            prop_assert_eq!(&hop, &expected, "{}", location);
            prop_assert_eq!(check_url(next.as_str(), &policy), hop.map(|()| next.clone()));
        }
    }
}
