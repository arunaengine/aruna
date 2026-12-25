//! Tests operator building, ambient credential blocking, denied hosts and staging source reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::egress::EgressPolicy;
use aruna_core::testing::EnvGuard;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

fn test_guard() -> EgressGuard {
    EgressGuard::new(EgressPolicy::loopback()).unwrap()
}

/// Ambient AWS inputs cleared before a zero-connect proof, so no provider
/// ahead of the metadata slot can short-circuit the chain.
const AWS_ENV_KEYS: [&str; 11] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_ROLE_ARN",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_EC2_METADATA_DISABLED",
];

fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn swap_env(entries: &[(&str, Option<String>)]) -> EnvGuard {
    EnvGuard::swap(entries)
}

/// Loopback endpoint that counts inbound connections and answers 404, so a
/// credential fetch that escapes hardening is observable as an accept.
struct CountingListener {
    endpoint: String,
    hits: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl CountingListener {
    async fn bind() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                // Answering before the request is read resets the connection, which a client
                // retries; a real server reads the head first.
                let mut head = Vec::new();
                let mut buf = [0u8; 4096];
                while !head.windows(4).any(|window| window == b"\r\n\r\n") && head.len() < 65536 {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => head.extend_from_slice(&buf[..read]),
                    }
                }
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = socket.shutdown().await;
            }
        });
        Self {
            endpoint,
            hits,
            task,
        }
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

impl Drop for CountingListener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct SourceListener {
    endpoint: String,
    requests: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl SourceListener {
    async fn bind(etag: Option<&'static str>, reject: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let received = requests.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                loop {
                    let mut chunk = [0; 1024];
                    let Ok(read) = socket.read(&mut chunk).await else {
                        break;
                    };
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..read]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }
                let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
                received.lock().await.push(request.clone());
                let response = if request.starts_with("head ") {
                    match etag {
                        Some(etag) => format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: {etag}\r\nConnection: close\r\n\r\n"
                        ),
                        None => "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\n"
                            .to_string(),
                    }
                } else {
                    if reject {
                        "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                    } else if request.contains("range: bytes=1-3") {
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\nContent-Range: bytes 1-3/5\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nell".to_string()
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"v1\"\r\nConnection: close\r\n\r\nhello".to_string()
                    }
                };
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
        });
        Self {
            endpoint,
            requests,
            task,
        }
    }

    fn access(&self) -> ResolvedSourceAccess {
        ResolvedSourceAccess::OpenDal {
            kind: SourceConnectorKind::Http,
            config: HashMap::from([("endpoint".to_string(), self.endpoint.clone())]),
            path: "file.txt".to_string(),
            version: None,
        }
    }
}

impl Drop for SourceListener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn source_read_drift() {
    let source = SourceListener::bind(Some("\"v1\""), true).await;

    let (_, mut stream) = read_staging_source(&test_guard(), &source.access(), None, None)
        .await
        .unwrap();

    assert!(stream.try_next().await.is_err());
    let requests = source.requests.lock().await;
    assert_eq!(requests.len(), 2);
    assert!(requests[1].contains("if-match: \"v1\""));
}

#[tokio::test]
async fn source_read_unpinned() {
    // Preferred pinning: a source without a strong validator still reads,
    // unpinned and without an If-Match header, and reports the GET's own validators.
    for etag in [None, Some("W/\"v1\"")] {
        let source = SourceListener::bind(etag, false).await;

        let (metadata, stream) = read_staging_source(&test_guard(), &source.access(), None, None)
            .await
            .unwrap();
        assert_eq!(metadata.etag.as_deref(), Some("\"v1\""));
        assert_eq!(metadata.content_length, 5);
        let chunks: Vec<Bytes> = stream.try_collect().await.unwrap();

        assert_eq!(chunks.concat(), b"hello");
        let requests = source.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert!(!requests[1].contains("if-match"));
    }
}

// An unpinned read of a paced task sends its HEAD and its GET each with its own token.
#[tokio::test]
async fn paced_read_spaced() {
    use crate::pace::{Pace, paced};
    let source = SourceListener::bind(None, false).await;
    let pace = Pace::new(ulid::Ulid::from_bytes([3; 16]), 4);
    let start = std::time::Instant::now();
    let read = paced(pace, async {
        let (_, stream) = read_staging_source(&test_guard(), &source.access(), None, None)
            .await
            .unwrap();
        stream.try_collect::<Vec<Bytes>>().await.unwrap()
    })
    .await;
    assert_eq!(read.concat(), b"hello");
    assert_eq!(source.requests.lock().await.len(), 2);
    assert!(start.elapsed() >= std::time::Duration::from_millis(250));
}

#[tokio::test]
async fn source_read_range() {
    let source = SourceListener::bind(Some("\"v1\""), false).await;

    let (_, stream) = read_staging_source(&test_guard(), &source.access(), Some(1..4), None)
        .await
        .unwrap();
    let chunks: Vec<Bytes> = stream.try_collect().await.unwrap();

    assert_eq!(chunks.concat(), b"ell");
    let requests = source.requests.lock().await;
    assert!(requests[1].contains("if-match: \"v1\""));
    assert!(requests[1].contains("range: bytes=1-3"));
}

fn recorded(etag: &str) -> SourceMetadata {
    SourceMetadata {
        content_length: 5,
        content_type: None,
        etag: Some(etag.to_string()),
        last_modified: None,
        source_version: None,
        digests: Default::default(),
    }
}

#[tokio::test]
async fn bound_read_direct() {
    let source = SourceListener::bind(Some("\"v2\""), false).await;
    let expected = recorded("\"v1\"");

    let (metadata, stream) =
        read_staging_source(&test_guard(), &source.access(), Some(1..4), Some(&expected))
            .await
            .unwrap();
    let chunks: Vec<Bytes> = stream.try_collect().await.unwrap();

    assert_eq!(chunks.concat(), b"ell");
    assert_eq!(metadata, expected);
    let requests = source.requests.lock().await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].starts_with("get "));
    assert!(requests[0].contains("if-match: \"v1\""));
}

#[tokio::test]
async fn bound_read_changed() {
    let source = SourceListener::bind(Some("\"v2\""), true).await;

    let result = read_staging_source(
        &test_guard(),
        &source.access(),
        None,
        Some(&recorded("\"v1\"")),
    )
    .await;

    assert!(matches!(result, Err(StagingSourceError::ConditionFailed)));
}

#[tokio::test]
async fn s3_skips_imds() {
    // Counterfactual: without the lockdown keys the metadata port accepts.
    let _guard = env_lock().lock().await;
    let metadata = CountingListener::bind().await;
    let data = CountingListener::bind().await;
    let empty = tempdir().unwrap();
    let missing = empty.path().join("absent").to_string_lossy().into_owned();

    let mut entries: Vec<(&str, Option<String>)> =
        AWS_ENV_KEYS.iter().map(|key| (*key, None)).collect();
    entries.push(("AWS_CONFIG_FILE", Some(missing.clone())));
    entries.push(("AWS_SHARED_CREDENTIALS_FILE", Some(missing)));
    entries.push((
        "AWS_EC2_METADATA_SERVICE_ENDPOINT",
        Some(metadata.endpoint.clone()),
    ));
    let _env = swap_env(&entries);

    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::S3,
        config: HashMap::from([
            ("bucket".to_string(), "reads".to_string()),
            ("endpoint".to_string(), data.endpoint.clone()),
            ("region".to_string(), "eu-central-1".to_string()),
        ]),
        path: "file.txt".to_string(),
        version: None,
    };
    let (operator, path, ..) = build_source_operator(&test_guard(), &access).await.unwrap();
    let _ = operator.stat(path).await;

    assert_eq!(metadata.hits(), 0);
}

const AZURE_ENV_KEYS: [&str; 8] = [
    "AZURE_STORAGE_ACCOUNT_NAME",
    "AZURE_STORAGE_ACCOUNT_KEY",
    "AZURE_STORAGE_SAS_TOKEN",
    "AZURE_TENANT_ID",
    "AZURE_CLIENT_ID",
    "AZURE_CLIENT_SECRET",
    "AZURE_CLIENT_CERTIFICATE_PATH",
    "AZURE_AUTHORITY_HOST",
];

fn group_config(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

#[tokio::test]
async fn gcs_skips_metadata() {
    // Counterfactual: the same build without the two forced kill-switches
    // walks the VM metadata service, which the hardened build never does.
    let _guard = env_lock().lock().await;
    let metadata = CountingListener::bind().await;
    let data = CountingListener::bind().await;
    let host = metadata.endpoint.trim_start_matches("http://").to_string();
    // APPDATA short-circuits the well-known-file lookup onto an empty dir,
    // so no gcloud credential on the machine can pre-empt the chain.
    let empty = tempdir().unwrap();
    let _env = swap_env(&[
        ("GCE_METADATA_HOST", Some(host)),
        ("GOOGLE_APPLICATION_CREDENTIALS", None),
        ("APPDATA", Some(empty.path().to_string_lossy().into_owned())),
    ]);
    let config = group_config(&[("bucket", "data"), ("endpoint", &data.endpoint)]);

    let unhardened =
        build_service::<services::Gcs>(config.clone(), Some(test_guard().context())).unwrap();
    let _ = unhardened.stat("probe").await;
    let ambient = metadata.hits();

    let hardened = build_group_service(GroupBackendKind::Gcs, config, &test_guard()).unwrap();
    let _ = hardened.stat("probe").await;

    assert!(
        ambient > 0,
        "counterfactual never reached the metadata host"
    );
    assert_eq!(metadata.hits(), ambient);
}

#[tokio::test]
async fn azblob_skips_ambient() {
    // Azure has no kill-switch: the static key is what keeps the ambient
    // chain unreachable, because it is pushed ahead of every provider.
    let _guard = env_lock().lock().await;
    let authority = CountingListener::bind().await;
    let data = CountingListener::bind().await;
    let mut entries: Vec<(&str, Option<String>)> =
        AZURE_ENV_KEYS.iter().map(|key| (*key, None)).collect();
    entries.push(("AZURE_TENANT_ID", Some("tenant".to_string())));
    entries.push(("AZURE_CLIENT_ID", Some("client".to_string())));
    entries.push(("AZURE_CLIENT_SECRET", Some("secret".to_string())));
    entries.push(("AZURE_AUTHORITY_HOST", Some(authority.endpoint.clone())));
    let _env = swap_env(&entries);
    let base = [
        ("container", "data"),
        ("endpoint", data.endpoint.as_str()),
        ("account_name", "acct"),
    ];

    let ambient_only =
        build_group_service(GroupBackendKind::Azblob, group_config(&base), &test_guard()).unwrap();
    let _ = ambient_only.stat("probe").await;
    let ambient = authority.hits();

    let mut with_key = group_config(&base);
    with_key.insert("account_key".to_string(), "a2V5c2VjcmV0".to_string());
    let hardened = build_group_service(GroupBackendKind::Azblob, with_key, &test_guard()).unwrap();
    let _ = hardened.stat("probe").await;

    assert!(
        ambient > 0,
        "counterfactual never reached the authority host"
    );
    assert_eq!(authority.hits(), ambient);
}

#[tokio::test]
async fn azdls_fetches_nothing() {
    // azdls cannot be pointed at a local authority host, so the proof is
    // that a signed request opens exactly one connection and no other.
    let _guard = env_lock().lock().await;
    let data = CountingListener::bind().await;
    let _env = swap_env(&AZURE_ENV_KEYS.map(|key| (key, None)));
    let config = group_config(&[
        ("filesystem", "data"),
        ("endpoint", data.endpoint.as_str()),
        ("account_name", "acct"),
        ("account_key", "a2V5c2VjcmV0"),
    ]);

    let operator = build_group_service(GroupBackendKind::Azdls, config, &test_guard()).unwrap();
    let _ = operator.stat("probe").await;

    assert_eq!(data.hits(), 1);
}

#[tokio::test]
async fn staging_refuses_denied() {
    // Every http-family kind must fail before a socket is opened.
    let listener = CountingListener::bind().await;
    let guard = EgressGuard::new(EgressPolicy::strict()).unwrap();

    for kind in [
        SourceConnectorKind::Http,
        SourceConnectorKind::S3,
        SourceConnectorKind::Webdav,
    ] {
        let mut config = HashMap::from([("endpoint".to_string(), listener.endpoint.clone())]);
        if kind == SourceConnectorKind::S3 {
            config.insert("bucket".to_string(), "reads".to_string());
            config.insert("region".to_string(), "eu-central-1".to_string());
            config.insert("access_key_id".to_string(), "AKIA".to_string());
            config.insert("secret_access_key".to_string(), "secret".to_string());
        }
        let access = ResolvedSourceAccess::OpenDal {
            kind,
            config,
            path: "file.txt".to_string(),
            version: None,
        };

        let (operator, path, ..) = build_source_operator(&guard, &access).await.unwrap();
        let error = operator.stat(path).await.unwrap_err();

        assert!(
            error
                .to_string()
                .contains("egress policy denied the target"),
            "{kind}: {error}"
        );
    }

    assert_eq!(listener.hits(), 0);
}

/// Hosts `std` refuses to read as addresses and the parser opendal re-runs
/// turns into denied ones. `127.1` reaches the fixture listener, so a screen
/// that missed it would be observable as an accept.
const RESPELLINGS: [&str; 6] = [
    "2852039166",
    "0xa9fea9fe",
    "169.254.169.254.",
    "127.1",
    "2851995650",
    "0251.0376.0251.0376",
];

fn assert_denied(error: opendal::Error, label: &str) {
    assert_eq!(
        error.kind(),
        opendal::ErrorKind::PermissionDenied,
        "{label}"
    );
}

#[tokio::test]
async fn refuses_respelled_hosts() {
    // Both tenant surfaces, every spelling, no socket opened.
    let listener = CountingListener::bind().await;
    let guard = EgressGuard::new(EgressPolicy::strict()).unwrap();
    let port = listener.endpoint.rsplit(':').next().unwrap().to_string();

    for host in RESPELLINGS {
        let endpoint = format!("http://{host}:{port}");
        for kind in [
            SourceConnectorKind::Http,
            SourceConnectorKind::S3,
            SourceConnectorKind::Webdav,
        ] {
            let mut config = HashMap::from([("endpoint".to_string(), endpoint.clone())]);
            if kind == SourceConnectorKind::S3 {
                config.insert("bucket".to_string(), "reads".to_string());
                config.insert("region".to_string(), "eu-central-1".to_string());
                config.insert("access_key_id".to_string(), "AKIA".to_string());
                config.insert("secret_access_key".to_string(), "secret".to_string());
            }
            let access = ResolvedSourceAccess::OpenDal {
                kind,
                config,
                path: "file.txt".to_string(),
                version: None,
            };

            let (operator, path, ..) = build_source_operator(&guard, &access).await.unwrap();
            assert_denied(
                operator.stat(path).await.unwrap_err(),
                &format!("{kind} {host}"),
            );
        }

        let s3 = build_group_service(
            GroupBackendKind::S3,
            group_config(&[
                ("bucket", "data"),
                ("endpoint", &endpoint),
                ("region", "eu-central-1"),
                ("access_key_id", "AKIA"),
                ("secret_access_key", "secret"),
            ]),
            &guard,
        )
        .unwrap();
        assert_denied(s3.stat("probe").await.unwrap_err(), &format!("s3 {host}"));

        let azblob = build_group_service(
            GroupBackendKind::Azblob,
            group_config(&[
                ("container", "data"),
                ("endpoint", &endpoint),
                ("account_name", "acct"),
                ("account_key", "a2V5c2VjcmV0"),
            ]),
            &guard,
        )
        .unwrap();
        assert_denied(
            azblob.stat("probe").await.unwrap_err(),
            &format!("azblob {host}"),
        );
    }

    assert_eq!(listener.hits(), 0);
}

#[tokio::test]
async fn refuses_spliced_bucket() {
    // Virtual-host style splices the bucket into the authority after the
    // endpoint was parsed, so only the outgoing uri carries the real host.
    let listener = CountingListener::bind().await;
    let guard = EgressGuard::new(EgressPolicy::strict()).unwrap();
    let port = listener.endpoint.rsplit(':').next().unwrap().to_string();

    // Opendal refuses a dotted bucket here, so both spellings are decimal:
    // the second normalizes onto the fixture listener and would accept.
    for bucket in ["2852039166/", &format!("2130706433:{port}/")] {
        let operator = build_group_service(
            GroupBackendKind::S3,
            group_config(&[
                ("bucket", bucket),
                ("endpoint", &listener.endpoint),
                ("region", "eu-central-1"),
                ("access_key_id", "AKIA"),
                ("secret_access_key", "secret"),
                ("force_path_style", "false"),
            ]),
            &guard,
        )
        .unwrap();

        assert_denied(operator.stat("probe").await.unwrap_err(), bucket);
    }

    assert_eq!(listener.hits(), 0);
}

#[tokio::test]
async fn refuses_ftp_kind() {
    // A stored ftp record must never reach a socket: the passive data
    // address is server-chosen and cannot be screened.
    let listener = CountingListener::bind().await;
    let endpoint = listener.endpoint.replace("http://", "ftp://");
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Ftp,
        config: HashMap::from([("endpoint".to_string(), endpoint)]),
        path: "file.txt".to_string(),
        version: None,
    };

    let error = build_source_operator(&test_guard(), &access)
        .await
        .unwrap_err();

    assert!(matches!(error, StagingSourceError::UnsupportedKind(kind) if kind == "ftp"));
    assert_eq!(listener.hits(), 0);
}

#[tokio::test]
async fn builds_sparse_config() {
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::Http,
        config: HashMap::from([("endpoint".to_string(), "https://example.org".to_string())]),
        path: "file.txt".to_string(),
        version: Some("v42".to_string()),
    };

    let (.., path, version) = build_source_operator(&test_guard(), &access).await.unwrap();
    assert_eq!(path, "file.txt");
    assert_eq!(version, Some("v42"));
}

#[tokio::test]
async fn builds_fs_operator() {
    let dir = tempdir().unwrap();
    let root = dir.path().to_str().unwrap().to_string();
    tokio::fs::write(dir.path().join("hello.txt"), b"hello world")
        .await
        .unwrap();

    let operator =
        build_service::<services::Fs>(HashMap::from([("root".to_string(), root)]), None).unwrap();
    let metadata = operator.stat("hello.txt").await.unwrap();
    assert_eq!(metadata.content_length(), 11);
}

#[tokio::test]
async fn builds_unsigned_s3() {
    // `skip_signature` must stay a valid S3 config key across opendal upgrades.
    build_service::<services::S3>(
        HashMap::from([
            ("bucket".to_string(), "public-data".to_string()),
            ("endpoint".to_string(), "https://s3.example.org".to_string()),
            ("region".to_string(), "eu-central-1".to_string()),
            ("skip_signature".to_string(), "true".to_string()),
        ]),
        None,
    )
    .unwrap();

    build_service::<services::S3>(
        HashMap::from([
            ("bucket".to_string(), "public-data".to_string()),
            ("endpoint".to_string(), "https://s3.example.org".to_string()),
            ("region".to_string(), "eu-central-1".to_string()),
            ("skip_signature".to_string(), "nope".to_string()),
        ]),
        None,
    )
    .unwrap_err();
}

#[tokio::test]
async fn hardens_s3_config() {
    // Lockdown + path-style keys must stay valid across opendal upgrades.
    let config = s3_operator_config(HashMap::from([
        ("bucket".to_string(), "data".to_string()),
        ("endpoint".to_string(), "https://s3.example.org".to_string()),
        ("region".to_string(), "eu-central-1".to_string()),
        ("access_key_id".to_string(), "key".to_string()),
        ("secret_access_key".to_string(), "secret".to_string()),
        ("force_path_style".to_string(), "false".to_string()),
    ]));
    assert_eq!(
        config.get("disable_config_load").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        config.get("disable_ec2_metadata").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        config.get("enable_virtual_host_style").map(String::as_str),
        Some("true")
    );
    assert!(!config.contains_key("force_path_style"));
    build_service::<services::S3>(config, None).unwrap();
}

#[tokio::test]
async fn check_reports_success() {
    let dir = tempdir().unwrap();
    let operator = build_service::<services::Fs>(
        HashMap::from([("root".to_string(), dir.path().to_str().unwrap().to_string())]),
        None,
    )
    .unwrap();

    check_operator(&operator, SourceConnectorKind::S3)
        .await
        .unwrap();
}

#[tokio::test]
async fn list_applies_limit() {
    let dir = tempdir().unwrap();
    tokio::fs::create_dir(dir.path().join("prefix"))
        .await
        .unwrap();
    tokio::fs::write(dir.path().join("prefix/a.txt"), b"a")
        .await
        .unwrap();
    tokio::fs::write(dir.path().join("prefix/b.txt"), b"bb")
        .await
        .unwrap();
    let operator = build_service::<services::Fs>(
        HashMap::from([("root".to_string(), dir.path().to_str().unwrap().to_string())]),
        None,
    )
    .unwrap();

    let mut request = list_request(1, false, false);
    let (entries, cursor) = list_operator(&operator, "prefix/", &request).await.unwrap();

    assert_eq!(entries.len(), 1);
    assert!(entries[0].path.starts_with("prefix/"));
    assert_eq!(cursor, Some(ListCursor::Walk("prefix/a.txt".to_string())));

    request.cursor = cursor;
    let (entries, cursor) = list_operator(&operator, "prefix/", &request).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(cursor, None);

    request.cursor = Some(ListCursor::After("prefix/a.txt".to_string()));
    let refused = list_operator(&operator, "prefix/", &request).await;
    assert!(matches!(
        refused,
        Err(StagingSourceError::InvalidListing(_))
    ));
}

#[tokio::test]
async fn list_filters_directories() {
    let dir = tempdir().unwrap();
    tokio::fs::create_dir_all(dir.path().join("prefix/nested"))
        .await
        .unwrap();
    tokio::fs::write(dir.path().join("prefix/nested/file.txt"), b"data")
        .await
        .unwrap();
    let operator = build_service::<services::Fs>(
        HashMap::from([("root".to_string(), dir.path().to_str().unwrap().to_string())]),
        None,
    )
    .unwrap();

    let (entries, cursor) = list_operator(&operator, "prefix/", &list_request(10, true, true))
        .await
        .unwrap();

    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].path, "prefix/nested/file.txt");
    assert_eq!(cursor, None);
}

#[tokio::test]
async fn recursive_list_truncates() {
    let dir = tempdir().unwrap();
    tokio::fs::create_dir_all(dir.path().join("prefix/nested"))
        .await
        .unwrap();
    tokio::fs::write(dir.path().join("prefix/a.txt"), b"a")
        .await
        .unwrap();
    tokio::fs::write(dir.path().join("prefix/nested/b.txt"), b"b")
        .await
        .unwrap();
    let operator = build_service::<services::Fs>(
        HashMap::from([("root".to_string(), dir.path().to_str().unwrap().to_string())]),
        None,
    )
    .unwrap();

    let (entries, cursor) = list_operator(&operator, "prefix/", &list_request(1, true, true))
        .await
        .unwrap();

    assert_eq!(entries.len(), 1);
    assert!(entries[0].path.starts_with("prefix/"));
    assert_eq!(
        entries[0].kind,
        aruna_core::structs::execution::source_access::SourceEntryKind::File
    );
    assert_eq!(cursor, Some(ListCursor::Walk("prefix/a.txt".to_string())));
}

// A source without a provider cursor lists the directories on the cursor path again for every
// page, so a page that reads too many entries, directories included, fails instead.
#[tokio::test]
async fn fallback_walk_bounded() {
    let dir = tempdir().unwrap();
    for nested in ["prefix/a/b/c", "prefix/d/e"] {
        tokio::fs::create_dir_all(dir.path().join(nested))
            .await
            .unwrap();
    }
    tokio::fs::write(dir.path().join("prefix/z.txt"), b"z")
        .await
        .unwrap();
    let operator = build_service::<services::Fs>(
        HashMap::from([("root".to_string(), dir.path().to_str().unwrap().to_string())]),
        None,
    )
    .unwrap();
    let request = list_request(1, true, true);

    let walk = || Walk::new("prefix/", Vec::new(), true);
    let refused = list_walking(&operator, walk(), &request, 3).await;
    assert!(matches!(
        refused,
        Err(StagingSourceError::InvalidListing(_))
    ));
    let (entries, _) = list_walking(&operator, walk(), &request, 100)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].path, "prefix/z.txt");
}

fn list_request(limit: usize, recursive: bool, files_only: bool) -> ListRequest {
    ListRequest {
        limit,
        recursive,
        files_only,
        ..Default::default()
    }
}

/// A ListObjectsV2 endpoint over fixed keys that counts its list requests.
struct ListingServer {
    endpoint: String,
    lists: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl ListingServer {
    async fn bind(keys: &'static [&'static str]) -> Self {
        Self::bind_with(keys, false).await
    }

    /// `short` answers one entry less than asked for on every truncated page.
    async fn bind_with(keys: &'static [&'static str], short: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let lists = Arc::new(AtomicUsize::new(0));
        let counted = lists.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                let mut chunk = [0; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => request.extend_from_slice(&chunk[..read]),
                    }
                }
                let request = String::from_utf8_lossy(&request).to_string();
                let target = request.split(' ').nth(1).unwrap_or("/").to_string();
                let url = reqwest::Url::parse(&format!("http://local{target}")).unwrap();
                let response = if request.starts_with("HEAD ") {
                    let key = url.path().trim_start_matches("/bucket/");
                    match keys.contains(&key) {
                        true => format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nETag: \"{}\"\r\nConnection: close\r\n\r\n",
                            key_etag(key)
                        ),
                        false => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                    }
                } else {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let body = list_body(keys, &url, short);
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
        });
        Self {
            endpoint,
            lists,
            task,
        }
    }

    fn operator(&self) -> Operator {
        self.rooted_operator("/")
    }

    fn rooted_operator(&self, root: &str) -> Operator {
        build_service::<services::S3>(
            s3_operator_config(HashMap::from([
                ("root".to_string(), root.to_string()),
                ("bucket".to_string(), "bucket".to_string()),
                ("endpoint".to_string(), self.endpoint.clone()),
                ("region".to_string(), "us-east-1".to_string()),
                ("skip_signature".to_string(), "true".to_string()),
            ])),
            None,
        )
        .unwrap()
    }
}

impl Drop for ListingServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn key_etag(key: &str) -> String {
    format!("{:x}", md5::compute(key))
}

fn list_body(keys: &[&str], url: &reqwest::Url, short: bool) -> String {
    let query = |name: &str| {
        url.query_pairs()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.to_string())
            .unwrap_or_default()
    };
    let (prefix, after) = (query("prefix"), query("start-after"));
    let (token, delimiter) = (query("continuation-token"), query("delimiter"));
    let max_keys = query("max-keys").parse::<usize>().unwrap_or(1000);
    let floor = after.max(token);
    // Keys below a delimiter roll up into one common prefix, as S3 does.
    let mut items: Vec<(String, bool)> = Vec::new();
    for key in keys.iter().filter(|key| key.starts_with(&prefix)) {
        let rest = &key[prefix.len()..];
        let item = match rest
            .find(delimiter.as_str())
            .filter(|_| !delimiter.is_empty())
        {
            Some(end) => (format!("{prefix}{}", &rest[..=end]), true),
            None => (key.to_string(), false),
        };
        if item.0 > floor && items.last() != Some(&item) {
            items.push(item);
        }
    }
    let size = match (items.len() > max_keys, short) {
        (true, true) => max_keys - 1,
        _ => max_keys.min(items.len()),
    };
    let page = &items[..size];
    let truncated = size < items.len();
    let mut body = format!("<ListBucketResult><IsTruncated>{truncated}</IsTruncated>");
    if truncated && let Some((last, _)) = page.last() {
        body.push_str(&format!(
            "<NextContinuationToken>{last}</NextContinuationToken>"
        ));
    }
    for (item, _) in page.iter().filter(|(_, rolled)| *rolled) {
        body.push_str(&format!(
            "<CommonPrefixes><Prefix>{item}</Prefix></CommonPrefixes>"
        ));
    }
    for (key, _) in page.iter().filter(|(_, rolled)| !*rolled) {
        body.push_str(&format!(
            "<Contents><Key>{key}</Key><LastModified>2026-01-02T03:04:05.678Z</LastModified>\
             <ETag>&quot;{}&quot;</ETag><Size>3</Size></Contents>",
            key_etag(key)
        ));
    }
    body.push_str("</ListBucketResult>");
    body
}

/// Every page of a listing, as entry paths.
async fn all_pages(operator: &Operator, path: &str, mut request: ListRequest) -> Vec<Vec<String>> {
    let mut pages = Vec::new();
    loop {
        let (entries, cursor) = list_operator(operator, path, &request).await.unwrap();
        pages.push(entries.into_iter().map(|entry| entry.path).collect());
        assert!(
            cursor.is_none() || cursor != request.cursor,
            "the listing made no progress at {cursor:?}"
        );
        match cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => return pages,
        }
    }
}

// One level is read as flat keys, so short provider pages cannot hide files behind directories
// and a directory spanning pages is listed once.
#[tokio::test]
async fn browse_keeps_files() {
    const KEYS: &[&str] = &["d/a.txt", "d/b/1", "d/c.txt", "d/f.txt", "d/x/1"];
    let server = ListingServer::bind_with(KEYS, true).await;

    let pages = all_pages(&server.operator(), "d/", list_request(4, false, false)).await;

    assert_eq!(
        pages,
        [vec!["d/a.txt", "d/b", "d/c.txt", "d/f.txt"], vec!["d/x"]]
    );

    const NESTED: &[&str] = &["d/b/1", "d/b/2", "d/b/3"];
    let server = ListingServer::bind_with(NESTED, true).await;
    let pages = all_pages(&server.operator(), "d/", list_request(2, false, false)).await;
    assert_eq!(pages, [vec!["d/b"]]);
}

// A directory's subtree is skipped with one seek, so the files after it come at once.
#[tokio::test]
async fn browse_skips_subtrees() {
    const KEYS: &[&str] = &[
        "d/a/1", "d/a/2", "d/a/3", "d/a/4", "d/a/5", "d/a/6", "d/b.txt", "d/c/1", "d/z.txt",
    ];
    let server = ListingServer::bind(KEYS).await;

    let pages = all_pages(&server.operator(), "d/", list_request(3, false, false)).await;

    assert_eq!(pages, [vec!["d/a", "d/b.txt", "d/c"], vec!["d/z.txt"]]);
    // The first request, one seek past `a/` and the second page; `c/` ends the first page.
    assert_eq!(server.lists.load(Ordering::SeqCst), 3);
}

// A seek lands on the first key after the subtree: keys sorting after any sentinel stay
// skipped, and a sibling named like the successor itself is still listed.
#[tokio::test]
async fn browse_seeks_successor() {
    const KEYS: &[&str] = &["d/a/1", "d/a/\u{10FFFF}0001", "d/a0", "d/a1/x", "d/b"];
    let server = ListingServer::bind(KEYS).await;

    let pages = all_pages(&server.operator(), "d/", list_request(2, false, false)).await;

    assert_eq!(
        pages,
        [vec!["d/a", "d/a0"], vec!["d/a1", "d/b"], Vec::<&str>::new()]
    );
    assert_eq!(subtree_successor("d/a/"), "d/a0");
}

// A full page defers the successor probe after a directory to the next page, which starts at
// the successor, so a page never exceeds its limit and the successor is not lost.
#[tokio::test]
async fn deferred_successor_probe() {
    const KEYS: &[&str] = &["d/a/1", "d/a0", "d/b"];
    let server = ListingServer::bind(KEYS).await;

    let pages = all_pages(&server.operator(), "d/", list_request(1, false, false)).await;

    assert_eq!(pages, [vec!["d/a"], vec!["d/a0"], vec!["d/b"], vec![]]);
    let (_, cursor) = list_operator(&server.operator(), "d/", &list_request(1, false, false))
        .await
        .unwrap();
    assert_eq!(cursor, Some(ListCursor::At("d/a0".to_string())));
}

// The probed lower key takes one entry of the page, so a page never exceeds its limit.
#[tokio::test]
async fn probe_counts_once() {
    let server = ListingServer::bind(LISTED_KEYS).await;
    let lower = ListRequest {
        lower: Some("a/2".to_string()),
        ..list_request(2, true, true)
    };

    let pages = all_pages(&server.operator(), "a/", lower.clone()).await;
    assert_eq!(pages, [vec!["a/2", "a/3"], vec!["a/4", "a/5"], vec![]]);
    let (entries, cursor) =
        list_operator(&server.operator(), "a/", &ListRequest { limit: 1, ..lower })
            .await
            .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(cursor, Some(ListCursor::After("a/2".to_string())));
}

const LISTED_KEYS: &[&str] = &["a/1", "a/2", "a/3", "a/4", "a/5", "b/1"];

#[tokio::test]
async fn list_resumes_after() {
    let server = ListingServer::bind(LISTED_KEYS).await;
    let operator = server.operator();
    let mut request = list_request(2, true, true);
    let mut pages = Vec::new();
    loop {
        let (entries, cursor) = list_operator(&operator, "a/", &request).await.unwrap();
        pages.push(
            entries
                .iter()
                .map(|entry| entry.path.clone())
                .collect::<Vec<_>>(),
        );
        if let Some(entry) = entries.first() {
            assert_eq!(
                entry.etag.as_deref(),
                Some(format!("\"{}\"", key_etag(&entry.path)).as_str())
            );
            assert_eq!(entry.size, Some(3));
        }
        match cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => break,
        }
    }

    assert_eq!(pages, [vec!["a/1", "a/2"], vec!["a/3", "a/4"], vec!["a/5"]]);
    // One provider request per page: a full page never fetches the next one ahead.
    assert_eq!(server.lists.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn list_keeps_bounds() {
    let server = ListingServer::bind(LISTED_KEYS).await;
    let request = ListRequest {
        lower: Some("a/2".to_string()),
        stop: Some("a/4".to_string()),
        ..list_request(10, true, true)
    };

    let (entries, cursor) = list_operator(&server.operator(), "a/", &request)
        .await
        .unwrap();

    let paths: Vec<_> = entries.iter().map(|entry| entry.path.as_str()).collect();
    assert_eq!(paths, ["a/2", "a/3"]);
    assert_eq!(cursor, None);

    let flat = ListRequest {
        recursive: false,
        ..request
    };
    let refused = list_operator(&server.operator(), "a/", &flat).await;
    assert!(matches!(
        refused,
        Err(StagingSourceError::InvalidListing(_))
    ));
}

const ROOTED_KEYS: &[&str] = &["data/", "data/.a/1", "data/.b/1", "data/.h", "data/a/1"];

// OpenDAL lists the marker object of the root as `/`, which names with a leading dot sort before.
#[tokio::test]
async fn root_marker_pages() {
    let server = ListingServer::bind(ROOTED_KEYS).await;

    let request = list_request(3, true, true);
    let pages = all_pages(&server.rooted_operator("data"), "", request).await;

    assert_eq!(pages, [vec![".a/1", ".b/1", ".h"], vec!["a/1"]]);
}

#[tokio::test]
async fn root_marker_bounds() {
    let server = ListingServer::bind(ROOTED_KEYS).await;
    let operator = server.rooted_operator("data");
    let below = ListRequest {
        stop: Some(".b".to_string()),
        ..list_request(10, true, true)
    };

    assert_eq!(all_pages(&operator, "", below).await, [vec![".a/1"]]);
    // An import looks for its split points with pages of one key.
    let (entries, _) = list_operator(&operator, "", &list_request(1, true, true))
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].path, ".a/1");
}

#[tokio::test]
async fn root_marker_browse() {
    let server = ListingServer::bind(ROOTED_KEYS).await;

    let request = list_request(10, false, false);
    let pages = all_pages(&server.rooted_operator("data"), "", request).await;

    assert_eq!(pages, [vec![".a", ".b", ".h", "a"]]);
}

#[tokio::test]
async fn skips_empty_dir() {
    let keys = &["data/", "data/.a/1", "data//x", "data/a/1", "data/b.txt"];
    let server = ListingServer::bind(keys).await;
    let operator = server.rooted_operator("data");

    let pages = all_pages(&operator, "", list_request(10, false, false)).await;
    assert_eq!(pages, [vec![".a", "a", "b.txt"]]);

    let single = all_pages(&operator, "", list_request(1, false, false)).await;
    assert_eq!(single, [vec![".a"], vec!["a"], vec!["b.txt"], Vec::new()]);
}

#[test]
fn resolves_one_region() {
    // Both S3 clients take the configured region, else the region variables opendal reads.
    let variables = |name: &str| (name == "AWS_DEFAULT_REGION").then(|| "eu-west-2".to_string());
    let configured = HashMap::from([("region".to_string(), "us-west-1".to_string())]);
    let blank = HashMap::from([("region".to_string(), " ".to_string())]);

    assert_eq!(
        s3_region(&configured, variables).as_deref(),
        Some("us-west-1")
    );
    assert_eq!(s3_region(&blank, variables).as_deref(), Some("eu-west-2"));
    assert_eq!(s3_region(&HashMap::new(), |_| None), None);
}

#[test]
fn native_signs_alike() {
    // The native multipart client signs with the region the operator config carries.
    let config = s3_operator_config(HashMap::from([
        ("endpoint".to_string(), "https://s3.example.org".to_string()),
        ("region".to_string(), "us-west-1".to_string()),
        ("access_key_id".to_string(), "key".to_string()),
        ("secret_access_key".to_string(), "secret".to_string()),
    ]));
    let guard = test_guard();
    let transport = crate::s3::Transport::Direct(&guard);
    let timeout = std::time::Duration::from_secs(30);
    let native = crate::s3::NativeMultipart::from_config(&config, "data", "/", transport, timeout);
    let native = native.unwrap();

    assert_eq!(
        native.region().as_deref(),
        config.get("region").map(String::as_str)
    );
}

// A local listing continues after a walked path, so a provider key cursor is refused.
#[tokio::test]
async fn local_key_refused() {
    use aruna_core::structs::execution::offered_directory::OFFERED_DIRECTORY_ROOT;
    let dir = tempdir().unwrap();
    tokio::fs::write(dir.path().join("a.txt"), b"a")
        .await
        .unwrap();
    let access = ResolvedSourceAccess::OpenDal {
        kind: SourceConnectorKind::LocalDirectory,
        config: HashMap::from([(
            OFFERED_DIRECTORY_ROOT.to_string(),
            dir.path().to_str().unwrap().to_string(),
        )]),
        path: String::new(),
        version: None,
    };
    let mut request = list_request(10, true, true);

    let (entries, _) = list_staging_source(&test_guard(), &access, &request)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    request.cursor = Some(ListCursor::After("a.txt".to_string()));
    let refused = list_staging_source(&test_guard(), &access, &request).await;
    assert!(matches!(
        refused,
        Err(StagingSourceError::InvalidListing(_))
    ));
}

/// The access of a source that answers HEAD with `head` and every other request with `other`.
async fn refusing_access(kind: SourceConnectorKind, head: u16, other: u16) -> ResolvedSourceAccess {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new().fallback(move |method: http::Method| async move {
        let status = if method == http::Method::HEAD {
            head
        } else {
            other
        };
        let status = http::StatusCode::from_u16(status).unwrap();
        (status, [("etag", "\"v1\"")])
    });
    tokio::spawn(async move { axum::serve(listener, app).await });
    let mut config = HashMap::from([("endpoint".to_string(), endpoint)]);
    if kind == SourceConnectorKind::S3 {
        for (key, value) in [
            ("bucket", "reads"),
            ("region", "eu-central-1"),
            ("access_key_id", "AKIA"),
            ("secret_access_key", "secret"),
        ] {
            config.insert(key.to_string(), value.to_string());
        }
    }
    ResolvedSourceAccess::OpenDal {
        kind,
        config,
        path: "docs/file.txt".to_string(),
        version: None,
    }
}

// A refused file is told apart from a failing server, whichever request the source refuses.
#[tokio::test]
async fn refused_files_denied() {
    let guard = test_guard();
    let mut found = Vec::new();
    for kind in [SourceConnectorKind::Http, SourceConnectorKind::S3] {
        let access = refusing_access(kind, 403, 403).await;
        found.push(head_staging_source(&guard, &access).await.err());
        let expected = recorded("\"v1\"");
        let bound = read_staging_source(&guard, &access, None, Some(&expected)).await;
        found.push(bound.err());
        let access = refusing_access(kind, 200, 403).await;
        let read = read_staging_source(&guard, &access, None, None).await;
        found.push(read.err());
    }
    let denied = || Some(StagingSourceError::AccessDenied);
    assert_eq!(found, std::array::from_fn::<_, 6, _>(|_| denied()));
}

// A file that is gone for the GET after its HEAD is missing, not a broken read.
#[tokio::test]
async fn vanished_file_missing() {
    for kind in [SourceConnectorKind::Http, SourceConnectorKind::S3] {
        let access = refusing_access(kind, 200, 404).await;
        let read = read_staging_source(&test_guard(), &access, None, None).await;
        assert_eq!(read.err(), Some(StagingSourceError::NotFound));
    }
}

// The import skips a folder the account may not list and goes on with the next one.
#[tokio::test]
async fn refused_folder_denied() {
    let access = refusing_access(SourceConnectorKind::Webdav, 401, 401).await;
    let request = list_request(10, false, false);
    let listed = list_staging_source(&test_guard(), &access, &request).await;
    assert_eq!(listed.err(), Some(StagingSourceError::AccessDenied));
}

// The node's own egress guard refuses with the same kind, but it is no answer of the source.
#[tokio::test]
async fn blocked_target_named() {
    let access = refusing_access(SourceConnectorKind::Http, 200, 200).await;
    let guard = EgressGuard::new(EgressPolicy::strict()).unwrap();
    let headed = head_staging_source(&guard, &access).await;
    assert!(
        matches!(headed, Err(StagingSourceError::EgressDenied(_))),
        "{headed:?}"
    );
}
