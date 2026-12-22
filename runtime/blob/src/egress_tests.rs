//! Tests that the egress guard blocks denied addresses, rebinding, redirects and stalled peers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::invenio::{InvenioClient, head_reference, read_reference};
use crate::s3::{NativeMultipart, Transport};
use aruna_core::repository::remote::InvenioError;
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::source_access::ResolvedSourceAccess;
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use bytes::Bytes;
use opendal::{Operator, services};
use reqwest::Method;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// The origin a proxied child run reaches directly; set only for that child.
const PROXY_ORIGIN: &str = "ARUNA_BLOB_PROXY_ORIGIN";

/// Loopback server that counts accepted connections and records the raw
/// request bytes, so both "did it connect" and "what did it send" are testable.
struct TestServer {
    address: SocketAddr,
    hits: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn spawn(response: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let counter = hits.clone();
        let recorder = seen.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let response = response.clone();
                let recorder = recorder.clone();
                tokio::spawn(async move {
                    let mut buffer = vec![0u8; 4096];
                    let mut request = Vec::new();
                    loop {
                        let Ok(read) = socket.read(&mut buffer).await else {
                            return;
                        };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..read]);
                        if request.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    recorder
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&request).into_owned());
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Self {
            address,
            hits,
            seen,
            task,
        }
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }

    fn url(&self, path: &str) -> Url {
        Url::parse(&format!(
            "http://backend.test:{}{path}",
            self.address.port()
        ))
        .unwrap()
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn denial(error: reqwest::Error) -> String {
    let mut reason = String::new();
    let mut source: Option<&dyn std::error::Error> = Some(&error);
    while let Some(current) = source {
        reason = current.to_string();
        source = current.source();
    }
    reason
}

fn ok_body(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn redirect_to(location: &str) -> String {
    format!(
        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
}

fn fixed_lookup(address: SocketAddr) -> Lookup {
    Arc::new(move |_host| Box::pin(async move { Ok(vec![address]) }))
}

/// Answers a different address on the second call, so a screen that ran only
/// before the connect would be bypassed.
fn rebinding_lookup(first: SocketAddr, second: SocketAddr) -> Lookup {
    let calls = Arc::new(AtomicUsize::new(0));
    Arc::new(move |_host| {
        let index = calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(vec![if index == 0 { first } else { second }]) })
    })
}

fn host_lookup(routes: Vec<(&'static str, SocketAddr)>) -> Lookup {
    Arc::new(move |host: String| {
        let found = routes
            .iter()
            .find(|(name, _)| *name == host)
            .map(|(_, address)| *address);
        Box::pin(async move {
            found
                .map(|address| vec![address])
                .ok_or(io::ErrorKind::NotFound.into())
        })
    })
}

/// Answers the first lookup and leaves every later one pending, so no second connection opens.
fn once_lookup(address: SocketAddr) -> Lookup {
    let calls = Arc::new(AtomicUsize::new(0));
    Arc::new(move |_host| {
        let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
        Box::pin(async move {
            if !first {
                std::future::pending::<()>().await;
            }
            Ok(vec![address])
        })
    })
}

/// A loopback S3 fake on kept-alive connections: a PUT stores, anything else is missing. It
/// records the first line of every request and counts accepted connections.
struct S3Fake {
    address: SocketAddr,
    lines: Arc<Mutex<Vec<String>>>,
    accepted: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl S3Fake {
    async fn spawn() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (lines, accepted) = (
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(AtomicUsize::new(0)),
        );
        let (recorder, counter) = (lines.clone(), accepted.clone());
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(keep_answering(socket, recorder.clone()));
            }
        });
        Self {
            address,
            lines,
            accepted,
            task,
        }
    }

    fn lines(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }
}

impl Drop for S3Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn keep_answering(mut socket: tokio::net::TcpStream, lines: Arc<Mutex<Vec<String>>>) {
    let (mut request, mut buffer) = (Vec::new(), vec![0u8; 4096]);
    while let Ok(read) = socket.read(&mut buffer).await
        && read > 0
    {
        request.extend_from_slice(&buffer[..read]);
        while let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&request[..end]).into_owned();
            request.drain(..end + 4);
            let line = head.lines().next().unwrap_or_default().to_string();
            let answer = match line.starts_with("PUT ") {
                true => "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
                false => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n",
            };
            lines.lock().unwrap().push(line);
            if socket.write_all(answer.as_bytes()).await.is_err() {
                return;
            }
        }
    }
}

/// Builds a native S3 client for `endpoint` with its own keys.
fn native_client(endpoint: &str, key: &str, transport: Transport<'_>) -> NativeMultipart {
    let config = HashMap::from([
        ("endpoint".to_string(), endpoint.to_string()),
        ("region".to_string(), "us-east-1".to_string()),
        ("access_key_id".to_string(), key.to_string()),
        ("secret_access_key".to_string(), key.to_string()),
    ]);
    let limit = Duration::from_secs(10);
    NativeMultipart::from_config(&config, "bucket", "", transport, limit).unwrap()
}

#[tokio::test]
async fn strict_blocks_connect() {
    // Zero accepts is the proof; the loopback fixture is the counterfactual.
    let server = TestServer::spawn(ok_body("data")).await;
    let url = server.url("/probe");

    let strict = EgressGuard::build(EgressPolicy::strict(), fixed_lookup(server.address)).unwrap();
    strict
        .request(url.clone())
        .unwrap()
        .send()
        .await
        .unwrap_err();
    assert_eq!(server.hits(), 0);

    let fixture =
        EgressGuard::build(EgressPolicy::loopback(), fixed_lookup(server.address)).unwrap();
    let response = fixture.request(url).unwrap().send().await.unwrap();

    assert!(response.status().is_success());
    assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn blocks_rebound_host() {
    // The name passes once, then resolves to a denied address.
    let server = TestServer::spawn(ok_body("data")).await;
    let denied: SocketAddr = "169.254.169.254:80".parse().unwrap();
    let guard = EgressGuard::build(
        EgressPolicy::loopback(),
        rebinding_lookup(server.address, denied),
    )
    .unwrap();

    guard
        .request(server.url("/probe"))
        .unwrap()
        .send()
        .await
        .unwrap();
    guard
        .request(server.url("/probe"))
        .unwrap()
        .send()
        .await
        .unwrap_err();

    assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn refuses_denied_redirect() {
    let server = TestServer::spawn(redirect_to("http://169.254.169.254/latest")).await;
    let guard = EgressGuard::build(EgressPolicy::loopback(), fixed_lookup(server.address)).unwrap();

    let error = guard
        .request(server.url("/probe"))
        .unwrap()
        .send()
        .await
        .unwrap_err();

    assert!(denial(error).contains("not a public unicast destination"));
    assert_eq!(server.hits(), 1);
}

#[test]
fn refuses_scheme_downgrade() {
    // Only the original scheme matters: an https start pins https hops.
    let https = Url::parse("https://backend.test/start").unwrap();
    let http = Url::parse("http://backend.test/start").unwrap();
    assert!(scheme_downgraded(
        std::slice::from_ref(&https),
        &Url::parse("http://backend.test/next").unwrap()
    ));
    assert!(!scheme_downgraded(
        std::slice::from_ref(&https),
        &Url::parse("https://other.test/next").unwrap()
    ));
    assert!(!scheme_downgraded(
        std::slice::from_ref(&http),
        &Url::parse("http://backend.test/next").unwrap()
    ));
    assert!(!scheme_downgraded(
        std::slice::from_ref(&http),
        &Url::parse("https://backend.test/next").unwrap()
    ));
}

#[tokio::test]
async fn sends_user_agent() {
    let server = TestServer::spawn(ok_body("data")).await;
    let guard = EgressGuard::build(EgressPolicy::loopback(), fixed_lookup(server.address)).unwrap();

    let response = guard
        .request(server.url("/"))
        .unwrap()
        .send()
        .await
        .unwrap();

    assert!(response.status().is_success());
    let request = server.seen()[0].to_ascii_lowercase();
    assert!(request.contains("user-agent: aruna/"), "{request}");
}

#[tokio::test]
async fn strips_redirect_auth() {
    // reqwest drops Authorization across hosts; pin it instead of assuming it.
    let target = TestServer::spawn(ok_body("data")).await;
    let entry = TestServer::spawn(redirect_to(&format!(
        "http://second.test:{}/next",
        target.address.port()
    )))
    .await;
    let guard = EgressGuard::build(
        EgressPolicy::loopback(),
        host_lookup(vec![
            ("first.test", entry.address),
            ("second.test", target.address),
        ]),
    )
    .unwrap();
    let url = Url::parse(&format!("http://first.test:{}/start", entry.address.port())).unwrap();

    let response = guard
        .request(url)
        .unwrap()
        .bearer_auth("node-token")
        .send()
        .await
        .unwrap();

    assert!(response.status().is_success());
    assert!(entry.seen()[0].contains("node-token"));
    assert!(
        !target.seen()[0]
            .to_ascii_lowercase()
            .contains("authorization")
    );
}

#[tokio::test]
async fn blocks_literal_target() {
    // hyper connects to IP literals without the resolver, so the opendal
    // fetcher is what screens them.
    let server = TestServer::spawn(ok_body("data")).await;
    let guard = EgressGuard::build(EgressPolicy::loopback(), fixed_lookup(server.address)).unwrap();
    let operator = Operator::from_iter::<services::Http>(HashMap::from([(
        "endpoint".to_string(),
        "http://169.254.169.254".to_string(),
    )]))
    .unwrap()
    .with_context(guard.context());

    let error = operator.stat("token").await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert_eq!(server.hits(), 0);
}

#[tokio::test]
async fn drops_stalled_peer() {
    // The peer accepts and then never answers, so only a read bound ends it.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let client = guarded_client(
        reqwest::Client::builder(),
        EgressPolicy::loopback(),
        fixed_lookup(address),
        None,
        Duration::from_millis(50),
    )
    .unwrap();

    let error = client
        .get(Url::parse(&format!("http://backend.test:{}/probe", address.port())).unwrap())
        .send()
        .await
        .unwrap_err();

    assert!(error.is_timeout(), "expected a timeout, got {error:?}");
    task.abort();
}

fn invenio_access(endpoint: &str) -> ResolvedSourceAccess {
    ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Invenio,
        config: HashMap::from([
            ("endpoint".to_string(), endpoint.to_string()),
            ("record_id".to_string(), "abcde-12345".to_string()),
            ("file_key".to_string(), "data.txt".to_string()),
        ]),
        path: "content".to_string(),
        version: None,
    }
}

#[tokio::test]
async fn invenio_paths_screened() {
    // Search, import, reference reads and pushes all go through the guard (#346).
    let server = TestServer::spawn(ok_body("{}")).await;
    let strict = EgressGuard::build(EgressPolicy::strict(), fixed_lookup(server.address)).unwrap();
    let endpoint = format!("https://repo.test:{}/api/", server.address.port());
    let token = Some("repository-token".to_string());
    let client = InvenioClient::with_guard(&strict, &endpoint, token, 1024).unwrap();
    let file = client
        .url(&["records", "abcde-12345", "files", "data.txt", "content"])
        .unwrap();
    let search = client.url(&["records"]).unwrap();
    assert!(client.json(Method::GET, search, None).await.is_err());
    assert!(client.download(file.clone()).await.is_err());
    assert!(client.head(file).await.is_err());
    let draft = client
        .url(&[
            "records",
            "abcde-12345",
            "draft",
            "files",
            "data.txt",
            "content",
        ])
        .unwrap();
    let body = futures::stream::iter([Ok::<_, aruna_core::stream::StreamError>(
        Bytes::from_static(b"data"),
    )]);
    assert!(
        client
            .upload(draft, 4, BackendStream::new(body))
            .await
            .is_err()
    );
    let access = invenio_access(&endpoint);
    assert!(head_reference(&strict, &access).await.is_err());
    assert!(read_reference(&strict, &access, None).await.is_err());
    assert_eq!(server.hits(), 0);

    // A literal private host is refused before any request is sent.
    let literal = InvenioClient::with_guard(&strict, "http://169.254.169.254/api/", None, 1024);
    let literal = literal.unwrap();
    let url = literal.url(&["records"]).unwrap();
    assert!(matches!(
        literal.json(Method::GET, url, None).await,
        Err(InvenioError::Egress)
    ));

    // Counterfactual: the fixture policy lets the same search through.
    let open = EgressGuard::build(EgressPolicy::loopback(), fixed_lookup(server.address)).unwrap();
    let endpoint = format!("http://repo.test:{}/api/", server.address.port());
    let client = InvenioClient::with_guard(&open, &endpoint, None, 1024).unwrap();
    let search = client.url(&["records"]).unwrap();
    assert!(client.json(Method::GET, search, None).await.is_ok());
    assert_eq!(server.hits(), 1);
}

#[tokio::test]
async fn invenio_redirect_refused() {
    // A file redirect to a denied address is refused, whether literal or resolved from a name.
    let denied: SocketAddr = "169.254.169.254:80".parse().unwrap();
    for location in ["http://169.254.169.254/file", "http://blocked.test/file"] {
        let entry = TestServer::spawn(redirect_to(location)).await;
        let guard = EgressGuard::build(
            EgressPolicy::loopback(),
            host_lookup(vec![("repo.test", entry.address), ("blocked.test", denied)]),
        )
        .unwrap();
        let endpoint = format!("http://repo.test:{}/api/", entry.address.port());
        let client = InvenioClient::with_guard(&guard, &endpoint, None, 1024).unwrap();
        let file = client
            .url(&["records", "abcde-12345", "files", "data.txt", "content"])
            .unwrap();
        assert!(client.download(file).await.is_err(), "{location}");
        let access = invenio_access(&endpoint);
        assert!(
            read_reference(&guard, &access, None).await.is_err(),
            "{location}"
        );
        assert_eq!(entry.hits(), 2, "only the repository answered: {location}");
    }
}

#[tokio::test]
async fn sdk_client_screens() {
    // The SDK client screens a literal endpoint at once and a name when it resolves.
    let loopback: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let strict = EgressGuard::build(EgressPolicy::strict(), fixed_lookup(loopback)).unwrap();
    assert!(matches!(
        strict.sdk_client("http://127.0.0.1:9"),
        Err(EgressError::BlockedAddress(_))
    ));
    assert!(strict.sdk_client("http://storage.test:9").is_ok());

    let screened = |policy| ScreenedDns {
        policy,
        lookup: fixed_lookup(loopback),
    };
    assert!(
        screened(EgressPolicy::strict())
            .resolve_dns("storage.test")
            .await
            .is_err()
    );
    assert_eq!(
        screened(EgressPolicy::loopback())
            .resolve_dns("storage.test")
            .await
            .unwrap(),
        vec![loopback.ip()]
    );
}

#[tokio::test]
async fn sdk_pool_shared() {
    // Each write builds its own SDK client with its own keys. The name resolves only once, so
    // every later request can finish only on the one pooled connection.
    let server = S3Fake::spawn().await;
    let guard = EgressGuard::build(EgressPolicy::loopback(), once_lookup(server.address)).unwrap();
    let endpoint = format!("http://storage.test:{}", server.address.port());
    let cap = Duration::from_secs(10);
    for key in ["first", "second", "third"] {
        let native = native_client(&endpoint, key, Transport::Screened(&guard));
        let reserved = tokio::time::timeout(cap, native.reserve("a", key)).await;
        assert_eq!(reserved.expect("the pooled connection answers"), Ok(()));
        let held = tokio::time::timeout(cap, native.holds("a", key)).await;
        assert_eq!(held.expect("the pooled connection answers"), Ok(false));
    }
    assert_eq!(server.accepted.load(Ordering::SeqCst), 1);
    assert_eq!(server.lines().len(), 6);
}

#[tokio::test]
async fn direct_sdk_proxied() {
    // The proxy variables are set only for a child run of this binary, so no test running
    // beside this one sees them.
    let (proxy, origin) = (S3Fake::spawn().await, S3Fake::spawn().await);
    let proxy_url = format!("http://{}", proxy.address);
    let child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "egress::tests::proxied_child"])
        .env(PROXY_ORIGIN, format!("http://{}", origin.address))
        .env("HTTP_PROXY", &proxy_url)
        .env("http_proxy", &proxy_url)
        .env("NO_PROXY", "")
        .env("no_proxy", "")
        // hyper-util ignores the proxy variables while a CGI `REQUEST_METHOD` is set.
        .env_remove("REQUEST_METHOD")
        .kill_on_drop(true)
        .output();
    let ended = tokio::time::timeout(Duration::from_secs(60), child).await;
    let output = ended.expect("the child run ends").unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "child failed: {stderr}");

    // The operator's backend goes through the proxy; a tenant storage never does.
    let proxied = proxy.lines();
    assert_eq!(proxied.len(), 1, "{proxied:?}");
    assert!(
        proxied[0].starts_with("HEAD http://storage.test:9/bucket/a"),
        "{proxied:?}"
    );
    let reached = origin.lines();
    assert_eq!(reached.len(), 1, "{reached:?}");
    assert!(reached[0].starts_with("HEAD /bucket/a"), "{reached:?}");
}

#[tokio::test]
#[ignore = "runs only as the child of direct_sdk_proxied, which sets the proxy variables"]
async fn proxied_child() {
    let Ok(origin) = std::env::var(PROXY_ORIGIN) else {
        return;
    };
    let guard = EgressGuard::new(EgressPolicy::loopback()).unwrap();
    let cap = Duration::from_secs(10);
    let direct = native_client("http://storage.test:9", "key", Transport::Direct(&guard));
    let held = tokio::time::timeout(cap, direct.holds("a", "v")).await;
    assert_eq!(held.expect("the proxy answers"), Ok(false));
    let screened = native_client(&origin, "key", Transport::Screened(&guard));
    let held = tokio::time::timeout(cap, screened.holds("a", "v")).await;
    assert_eq!(held.expect("the origin answers"), Ok(false));
}

// A refused redirect hop names its host, never the path or query it was sent to.
#[test]
fn hop_hides_paths() {
    let guard = EgressGuard::new(EgressPolicy::loopback()).unwrap();
    let visited = [Url::parse("https://127.0.0.1/index/").unwrap()];
    let hop = Url::parse("http://127.0.0.1/moved/?token=secret-canary").unwrap();
    let refused = guard.hop_request(hop, &visited).unwrap_err().to_string();
    assert!(refused.contains("127.0.0.1"));
    assert!(!refused.contains("secret-canary") && !refused.contains("moved"));
    let hostless = Url::parse("data:text/plain,secret-canary").unwrap();
    let refused = guard.hop_request(hostless, &[]).unwrap_err().to_string();
    assert!(!refused.contains("secret-canary"));
}
