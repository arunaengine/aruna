//! Tests the S3 listener: token redaction, connection limits, permits, timeouts and HTTP/1.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

// An in-cluster service host is path-style, not a bucket name (batch run S3 access).
#[test]
fn cluster_host_paths() {
    use s3s::host::S3Host;
    let host = s3_host("s3.example.org").unwrap();
    let service = host
        .parse_host_header("aruna-node-2.aruna.svc:1337")
        .unwrap();
    assert_eq!(service.bucket(), None);
    let bucket = host.parse_host_header("data.s3.example.org").unwrap();
    assert_eq!(bucket.bucket(), Some("data"));
}

const TOKEN_CANARY: &str = "group-s-token-canary";
const TOKEN_AUTH: &str = "AWS4-HMAC-SHA256 Credential=TOKENKEY/20261005/us-east-1/s3/aws4_request, \
        SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=\
        0000000000000000000000000000000000000000000000000000000000000000";

struct TestS3;

#[async_trait::async_trait]
impl s3s::S3 for TestS3 {
    async fn put_object(
        &self,
        request: s3s::S3Request<s3s::dto::PutObjectInput>,
    ) -> s3s::S3Result<s3s::S3Response<s3s::dto::PutObjectOutput>> {
        use futures_util::StreamExt;
        assert_eq!(request.input.key, "key");
        let mut body = request.input.body.unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(bytes, b"file-data");
        Ok(s3s::S3Response::new(Default::default()))
    }
}

struct FormChunks(std::collections::VecDeque<bytes::Bytes>);

impl futures_core::Stream for FormChunks {
    type Item = Result<bytes::Bytes, s3s::StdError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Ready(self.0.pop_front().map(Ok))
    }
}

impl s3s::stream::ByteStream for FormChunks {}

fn form_request(fields: &[(&str, &str)], chunk: usize) -> s3s::HttpRequest {
    let mut body = String::new();
    for (name, value) in fields {
        body.push_str(&format!(
            "--boundary\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
        ));
    }
    body.push_str(
        "--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"file\"\r\n\r\n\
             file-data\r\n--boundary--\r\n",
    );
    let stream: s3s::stream::DynByteStream = Box::pin(FormChunks(
        body.as_bytes()
            .chunks(chunk)
            .map(bytes::Bytes::copy_from_slice)
            .collect(),
    ));
    Request::builder()
        .method(Method::POST)
        .uri("/bucket")
        .header(header::HOST, "localhost")
        .header(
            header::CONTENT_TYPE,
            "Multipart/Form-Data; boundary=\"boundary\"",
        )
        .header(header::CONTENT_LENGTH, body.len())
        .body(s3s::Body::from(stream))
        .unwrap()
}

#[derive(Clone)]
struct LogWriter(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn request_trace(request: s3s::HttpRequest) -> (http::StatusCode, String) {
    let (response, logs) = request_answer(request).await;
    (response.status(), logs)
}

async fn request_answer(mut request: s3s::HttpRequest) -> (s3s::HttpResponse, String) {
    let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .without_time()
        .with_ansi(false)
        .with_writer(move || LogWriter(writer.clone()))
        .finish();
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let mut builder = S3ServiceBuilder::new(TestS3);
    let mut auth = s3s::auth::SimpleAuth::from_single("TOKENKEY", "signing-secret");
    auth.register("ASIAKEY".to_string(), "signing-secret".into());
    builder.set_auth(auth);
    builder.set_config(sig_v2_config());
    let service = WrappingService {
        shared: builder.build(),
        cors: CorsConfig::default(),
        domain: "localhost".to_string(),
        driver_ctx,
        metrics: Arc::new(NodeMetrics::new()),
        peer_ip: None,
        rate_limits: Arc::new(crate::rate_limit::ApiRateLimits::default()),
        control_limit: Arc::new(Semaphore::new(1)),
        bulk_limit: Arc::new(Semaphore::new(1)),
        read_limit: Arc::new(Semaphore::new(1)),
        mutation_limit: Arc::new(Semaphore::new(1)),
        capture_limit: Arc::new(Semaphore::new(1)),
        activity: None,
        trusted_proxies: Arc::new(Vec::new()),
        timeouts: S3ServerTimeouts::default(),
        host_check: None,
    };
    let response = async {
        super::super::auth::hide_tokens(request.headers_mut());
        let (parts, body) = request.into_parts();
        let classification = RequestClassification::classify(&parts, &service.domain);
        let trace = RequestTrace::begin(&classification, &parts.headers, service.metrics.clone());
        let prepared = PreparedRequest {
            classification,
            trace,
            op_label: S3OpLabel::new(),
            request: Some(s3s::HttpRequest::from_parts(parts, body)),
            capture: None,
            admission: None,
            capture_permit: None,
            lease: LocalLease::default(),
            connection: Arc::new(ConnectionActivity::with_idle(
                service.timeouts.connection_idle,
            )),
            stream: Arc::new(ConnectionActivity::with_idle(
                service.timeouts.connection_idle,
            )),
            active: None,
            body_end: true,
            charged_ip: None,
            admission_limit: service.bulk_limit.clone(),
            egress_limit: service.read_limit.clone(),
            capture_limit: service.capture_limit.clone(),
            service,
        };
        prepared.run().await.unwrap()
    }
    .with_subscriber(subscriber)
    .await;
    let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    (response, logs)
}

#[tokio::test]
async fn sigv2_token_hidden() {
    let date = chrono::Utc::now()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();
    let request = |token| {
        let mut request = Request::builder()
            .uri("/bucket/key")
            .header(header::HOST, "localhost")
            .header(header::DATE, date.as_str())
            .header(header::AUTHORIZATION, "AWS TOKENKEY:invalid")
            .body(s3s::Body::empty())
            .unwrap();
        if token {
            request
                .headers_mut()
                .insert("x-amz-security-token", TOKEN_CANARY.parse().unwrap());
        }
        request
    };
    let (_, control) = request_trace(request(false)).await;
    assert!(control.contains("sig_v2 header_auth"), "{control}");
    let (status, logs) = request_trace(request(true)).await;
    assert_eq!(status, http::StatusCode::BAD_REQUEST);
    assert!(logs.contains("request.received"), "{logs}");
    assert!(!logs.contains(TOKEN_CANARY), "{logs}");
    assert!(!logs.contains("sig_v2 header_auth"), "{logs}");
    let request = Request::builder()
        .uri("/bucket/key?AWSAccessKeyId=TOKENKEY&Expires=2000000000&Signature=invalid")
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, TOKEN_AUTH)
        .header("x-amz-security-token", TOKEN_CANARY)
        .body(s3s::Body::empty())
        .unwrap();
    let (status, logs) = request_trace(request).await;
    assert_eq!(status, http::StatusCode::BAD_REQUEST);
    assert!(!logs.contains(TOKEN_CANARY), "{logs}");
}

// A Signature Version 2 presigned query that outlives the Version 4 limit is refused before s3s
// sees it; one inside the limit goes on to the signature check.
#[tokio::test]
async fn long_expiry_refused() {
    let now = aruna_clock::unix_timestamp_secs();
    let request = |expires: u64| {
        Request::builder()
            .uri(format!(
                "/bucket/key?AWSAccessKeyId=TOKENKEY&Expires={expires}&Signature=invalid"
            ))
            .header(header::HOST, "localhost")
            .body(s3s::Body::empty())
            .unwrap()
    };
    let code = "<Code>AuthorizationQueryParametersError</Code>";
    let (response, logs) = request_answer(request(now + 365 * 24 * 3_600)).await;
    assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
    let body = response.body().bytes().unwrap();
    assert!(String::from_utf8_lossy(&body).contains(code), "{body:?}");
    assert!(!logs.contains("checking presigned url"), "{logs}");
    let (response, logs) = request_answer(request(now + 3_600)).await;
    let body = response.body().bytes().unwrap_or_default();
    assert!(!String::from_utf8_lossy(&body).contains(code), "{body:?}");
    assert!(logs.contains("checking presigned url"), "{logs}");
}

#[tokio::test]
async fn mixed_tokens_hidden() {
    for (query, authorization) in [
        ("X-Amz-Credential=ASIAKEY%2Fscope", Some(TOKEN_AUTH)),
        (
            "X-Amz-Credential=TOKENKEY%2Fscope&X-Amz-Credential=ASIAKEY%2Fscope",
            None,
        ),
        (
            "X-Amz-Credential=ASIAKEY%2Fscope&X-Amz-Credential=TOKENKEY%2Fscope",
            None,
        ),
        (
            "X-Amz-Credential=ASIAKEY%2Fscope&X-Amz-Credential=ASIAKEY%2Fscope",
            None,
        ),
    ] {
        let query = query.replace("%2Fscope", "%2F20261005%2Fus-east-1%2Fs3%2Faws4_request");
        let uri = format!("/bucket/key?{query}&X-Amz-Security-Token={TOKEN_CANARY}");
        let mut request = Request::builder()
            .uri(uri)
            .header(header::HOST, "localhost")
            .body(s3s::Body::empty())
            .unwrap();
        if let Some(authorization) = authorization {
            request
                .headers_mut()
                .insert(header::AUTHORIZATION, authorization.parse().unwrap());
        }
        let (status, logs) = request_trace(request).await;
        assert_eq!(status, http::StatusCode::BAD_REQUEST);
        assert!(logs.contains("request.received"), "{logs}");
        assert!(!logs.contains(TOKEN_CANARY), "{logs}");
    }
}

#[tokio::test]
async fn post_tokens_hidden() {
    for chunk in [1, usize::MAX] {
        for authentication in [
            vec![],
            vec![("AWSAccessKeyId", "TOKENKEY"), ("signature", "invalid")],
            vec![
                ("x-amz-credential", "TOKENKEY/scope"),
                ("x-amz-signature", "invalid"),
            ],
            vec![
                ("x-amz-credential", "ASIAKEY/scope"),
                ("x-amz-credential", "TOKENKEY/scope"),
                ("x-amz-signature", "invalid"),
            ],
            vec![
                ("AWSAccessKeyId", "TOKENKEY"),
                ("signature", "invalid"),
                ("x-amz-credential", "ASIAKEY/scope"),
            ],
        ] {
            let mut fields = vec![("X-Amz-Security-Token", TOKEN_CANARY), ("key", "key")];
            fields.extend(authentication);
            let (status, logs) = request_trace(form_request(&fields, chunk)).await;
            assert_eq!(status, http::StatusCode::BAD_REQUEST);
            assert!(logs.contains("request.received"), "{logs}");
            assert!(!logs.contains(TOKEN_CANARY), "{logs}");
            assert!(!logs.contains("multipart=Multipart"), "{logs}");
            assert!(!logs.contains("checking post signature"), "{logs}");
        }
        let fields = [
            ("key", "key"),
            ("x-amz-credential", "ASIAKEY/scope"),
            ("x-amz-signature", "invalid"),
            ("x-amz-security-token", TOKEN_CANARY),
        ];
        let (_, logs) = request_trace(form_request(&fields, chunk)).await;
        assert!(logs.contains("checking post signature v4"), "{logs}");
        assert!(!logs.contains(TOKEN_CANARY), "{logs}");
    }
}

#[tokio::test]
async fn post_forms_preserved() {
    for (key, policy, signature) in [
        (
            "TOKENKEY",
            concat!(
                "eyJleHBpcmF0aW9uIjoiMjA5OS0wMS0wMVQwMDowMDowMFoiLCJjb25kaXRpb25zIjpb",
                "eyJidWNrZXQiOiJidWNrZXQifSx7ImtleSI6ImtleSJ9LHsiQVdTQWNjZXNzS2V5SWQi",
                "OiJUT0tFTktFWSJ9XX0="
            ),
            "L7yNZXWFl14ABWx96cAKjT2/AIk=",
        ),
        (
            "ASIAKEY",
            concat!(
                "eyJleHBpcmF0aW9uIjoiMjA5OS0wMS0wMVQwMDowMDowMFoiLCJjb25kaXRpb25zIjpb",
                "eyJidWNrZXQiOiJidWNrZXQifSx7ImtleSI6ImtleSJ9LHsiQVdTQWNjZXNzS2V5SWQi",
                "OiJBU0lBS0VZIn0seyJ4LWFtei1zZWN1cml0eS10b2tlbiI6Imdyb3VwLXMtdG9rZW4t",
                "Y2FuYXJ5In1dfQ=="
            ),
            "+GIXoKtq0QhLb4CjVaFrr/MYczE=",
        ),
    ] {
        for chunk in [1, usize::MAX] {
            let mut fields = vec![
                ("key", "key"),
                ("AWSAccessKeyId", key),
                ("policy", policy),
                ("signature", signature),
            ];
            if key == "ASIAKEY" {
                fields.push(("x-amz-security-token", TOKEN_CANARY));
                if chunk == 1 {
                    fields.insert(1, ("AWSAccessKeyId", "TOKENKEY"));
                    fields.push(("X-Amz-Security-Token", TOKEN_CANARY));
                }
            }
            // s3s 0.17 rejects repeated POST form fields.
            let repeated = key == "ASIAKEY" && chunk == 1;
            let (status, logs) = request_trace(form_request(&fields, chunk)).await;
            let expected = if repeated {
                http::StatusCode::BAD_REQUEST
            } else {
                http::StatusCode::NO_CONTENT
            };
            assert_eq!(status, expected, "{logs}");
            assert!(logs.contains("checking post signature v2"), "{logs}");
            assert!(!logs.contains(TOKEN_CANARY), "{logs}");
            assert_eq!(
                logs.contains("multipart=Multipart"),
                key == "TOKENKEY",
                "{logs}"
            );
        }
    }
}

#[test]
fn refuses_full_connection() {
    let limit = Arc::new(Semaphore::new(1));
    let permit = limit.clone().try_acquire_owned().expect("first permit");
    assert!(matches!(
        limit.clone().try_acquire_owned(),
        Err(TryAcquireError::NoPermits)
    ));
    drop(permit);
    limit.close();
    assert!(matches!(
        limit.try_acquire_owned(),
        Err(TryAcquireError::Closed)
    ));
}

#[test]
fn default_timeouts_unchanged() {
    // Making the deadlines configurable must not move the shipped defaults.
    let timeouts = S3ServerTimeouts::default();
    assert_eq!(timeouts.initial_request, Duration::from_secs(10));
    assert_eq!(timeouts.connection_idle, Duration::from_secs(20));
    assert_eq!(timeouts.stream_lifetime, Duration::from_secs(30 * 60));
}

#[test]
fn releases_request_permit() {
    let request_limit = Arc::new(Semaphore::new(1));
    let egress_limit = Arc::new(Semaphore::new(1));
    let request_permit = request_limit
        .clone()
        .try_acquire_owned()
        .expect("request permit");
    let egress_permit = egress_limit
        .clone()
        .try_acquire_owned()
        .expect("egress permit");
    drop(request_permit);
    assert_eq!(request_limit.available_permits(), 1);
    assert_eq!(egress_limit.available_permits(), 0);
    drop(egress_permit);
}

#[test]
fn reserves_control_lane() {
    for max_requests in [0, 1, 2, 128] {
        let normalized = max_requests.max(1);
        assert_eq!(
            control_capacity(max_requests) + bulk_capacity(max_requests),
            normalized
        );
        assert!(
            control_capacity(max_requests).min(CONTROL_EGRESS_LIMIT)
                + bulk_capacity(max_requests).min(EGRESS_LIMIT)
                <= normalized
        );
        assert!(control_capacity(max_requests) >= 1);
    }
    assert_eq!(bulk_capacity(1), 0);
    assert_eq!(bulk_capacity(2), 1);

    let control = Arc::new(Semaphore::new(control_capacity(4)));
    let bulk = Arc::new(Semaphore::new(bulk_capacity(4)));
    let bulk_permits = (0..bulk_capacity(4))
        .map(|_| bulk.clone().try_acquire_owned().expect("bulk permit"))
        .collect::<Vec<_>>();
    assert!(bulk.clone().try_acquire_owned().is_err());
    let control_permit = control.clone().try_acquire_owned().expect("control permit");
    assert_eq!(control.available_permits(), control_capacity(4) - 1);
    drop(control_permit);
    assert_eq!(control.available_permits(), control_capacity(4));
    drop(bulk_permits);
    assert_eq!(bulk.available_permits(), bulk_capacity(4));

    let control_egress = Arc::new(Semaphore::new(
        control_capacity(4).min(CONTROL_EGRESS_LIMIT),
    ));
    let bulk_egress = Arc::new(Semaphore::new(bulk_capacity(4).min(EGRESS_LIMIT)));
    let bulk_egress_permits = (0..bulk_capacity(4).min(EGRESS_LIMIT))
        .map(|_| {
            bulk_egress
                .clone()
                .try_acquire_owned()
                .expect("bulk egress permit")
        })
        .collect::<Vec<_>>();
    assert!(bulk_egress.clone().try_acquire_owned().is_err());
    let control_egress_permit = control_egress
        .clone()
        .try_acquire_owned()
        .expect("control egress permit");
    drop(control_egress_permit);
    drop(bulk_egress_permits);
}

#[test]
fn limits_capture_budget() {
    let limit = Arc::new(Semaphore::new(body::DELETE_CAPTURE_LIMIT));
    let permits = (0..body::DELETE_CAPTURE_LIMIT)
        .map(|_| limit.clone().try_acquire_owned().expect("capture permit"))
        .collect::<Vec<_>>();
    assert!(matches!(
        limit.clone().try_acquire_owned(),
        Err(TryAcquireError::NoPermits)
    ));
    drop(permits);
    assert_eq!(limit.available_permits(), body::DELETE_CAPTURE_LIMIT);
}

#[test]
fn accepts_http1_only() {
    let builder = ConnBuilder::new(TokioExecutor::new()).http1_only();
    assert!(builder.is_http1_available());
    assert!(!builder.is_http2_available());
}

#[tokio::test]
async fn charges_forwarded_client() {
    // Behind a trusted proxy every client gets its own bucket; charging the
    // proxy would let one caller throttle every other caller of that proxy.
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let address = listener.local_addr().expect("local addr");
    let server = S3Server::new(
        "127.0.0.1:0",
        format!("localhost:{}", address.port()),
        driver_ctx,
        S3Settings {
            realm_id: RealmId([5u8; 32]),
            node_id: iroh::SecretKey::generate().public(),
            encryption_key: CredentialEncryptionKey::random(),
            rocrate_limits: RoCrateLimits::default(),
            cors: CorsConfig::default(),
        },
        Arc::new(NodeMetrics::new()),
    )
    .await
    .expect("s3 server builds")
    .with_trusted_proxies(vec!["127.0.0.1/32".parse().expect("valid proxy net")])
    .with_rate_limits(crate::rate_limit::ApiRateLimits::for_test(1))
    .expect("rate limits install");
    let (_bound, task) = server
        .run_with_listener(listener, CancellationToken::new())
        .expect("server runs");

    let client = reqwest::Client::new();
    let charge = async |forwarded: &str| {
        client
            .get(format!("http://127.0.0.1:{}/bucket/key", address.port()))
            .header("x-forwarded-for", forwarded)
            .send()
            .await
            .expect("request completes")
            .status()
    };
    assert_ne!(
        charge("198.51.100.1").await,
        http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        charge("198.51.100.1").await,
        http::StatusCode::SERVICE_UNAVAILABLE
    );
    // A second client behind the same proxy still has its own budget.
    assert_ne!(
        charge("198.51.100.2").await,
        http::StatusCode::SERVICE_UNAVAILABLE
    );

    task.abort();
}

#[tokio::test]
async fn counts_local_limit() {
    // A request refused by the per-IP slot limit still reaches the request
    // metrics, so dashboards count every 503.
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let address = listener.local_addr().expect("local addr");
    let metrics = Arc::new(NodeMetrics::new());
    let server = S3Server::new(
        "127.0.0.1:0",
        format!("localhost:{}", address.port()),
        driver_ctx,
        S3Settings {
            realm_id: RealmId([6u8; 32]),
            node_id: iroh::SecretKey::generate().public(),
            encryption_key: CredentialEncryptionKey::random(),
            rocrate_limits: RoCrateLimits::default(),
            cors: CorsConfig::default(),
        },
        metrics.clone(),
    )
    .await
    .expect("s3 server builds");
    let client_ip = LocalKey::Ip(std::net::IpAddr::from([127, 0, 0, 1]));
    let mut held = Vec::new();
    while let Some(permit) = server.rate_limits.try_acquire_local(client_ip) {
        held.push(permit);
    }
    let (_bound, task) = server
        .run_with_listener(listener, CancellationToken::new())
        .expect("server runs");

    let status = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{}/bucket/key", address.port()))
        .send()
        .await
        .expect("request completes")
        .status();
    assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
    let refused = metrics
        .http_requests
        .get_or_create(&RequestLabels {
            interface: "s3",
            method: method_label("GET"),
            code: 503,
        })
        .get();
    assert_eq!(refused, 1);
    assert!(metrics.render().contains(r#"op="local_limited""#));

    task.abort();
}

#[tokio::test]
async fn applies_configured_limits() {
    // A nondefault burst of one must reject the second request, proving S3
    // uses the configured quota rather than the default.
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let node_id = iroh::SecretKey::from_bytes(&[7u8; 32]).public();
    let server = S3Server::new(
        "127.0.0.1:0",
        "localhost".to_string(),
        driver_ctx,
        S3Settings {
            realm_id: RealmId([9u8; 32]),
            node_id,
            encryption_key: CredentialEncryptionKey::random(),
            rocrate_limits: Default::default(),
            cors: crate::cors::CorsConfig::default(),
        },
        Arc::new(NodeMetrics::new()),
    )
    .await
    .unwrap()
    .with_rate_limits(crate::rate_limit::ApiRateLimits::new(60, 1, 60, 1))
    .unwrap();

    let ip = std::net::IpAddr::from([127, 0, 0, 1]);
    assert!(server.rate_limits.check_ip(ip).is_ok());
    assert!(server.rate_limits.check_ip(ip).is_err());
}

// The handle reports how its accept loop ended, including cancellation and
// panic, so supervision selects keep their named failure messages.
#[tokio::test]
async fn exit_reports_cause() {
    let handle = |task| S3ServerHandle {
        task: Some(task),
        connections: TaskTracker::new(),
        abort_connections: CancellationToken::new(),
    };

    let mut stopped = handle(tokio::spawn(async {}));
    assert_eq!(stopped.exit("S3").await, "S3 server stopped unexpectedly");
    assert!(stopped.is_finished());

    let mut aborted = handle(tokio::spawn(std::future::pending::<()>()));
    aborted.task.as_mut().expect("accept task retained").abort();
    assert_eq!(aborted.exit("S3").await, "S3 server aborted");

    let mut panicked = handle(tokio::spawn(async { panic!("boom") }));
    assert!(panicked.exit("S3").await.contains("S3 server panicked"));
}

// A forced abort must still own every accepted connection: `wait` resolves
// only after the connection children released, not merely after the accept
// task was cancelled.
#[tokio::test]
async fn abort_awaits_connections() {
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let node_id = iroh::SecretKey::from_bytes(&[0x56; 32]).public();
    let server = S3Server::new(
        "127.0.0.1:0",
        "localhost".to_string(),
        driver_ctx,
        S3Settings {
            realm_id: RealmId([0x56; 32]),
            node_id,
            encryption_key: CredentialEncryptionKey::random(),
            rocrate_limits: Default::default(),
            cors: crate::cors::CorsConfig::default(),
        },
        Arc::new(NodeMetrics::new()),
    )
    .await
    .expect("s3 server builds");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let (_bound, handle) = server
        .run_with_listener(listener, CancellationToken::new())
        .expect("server runs");

    // One accepted connection with a partial request keeps a connection
    // child active; its tracked task is the signal that the server accepted it.
    let mut socket = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    socket
        .write_all(b"GET /bucket/key HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .expect("partial request");
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        while handle.connections.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the server accepts the connection");

    handle.abort();
    tokio::time::timeout(std::time::Duration::from_secs(5), handle.wait())
        .await
        .expect("a forced abort must await every connection child");
}

// An expired phase deadline drops the wait future but not the owner: the
// retained handle still aborts and awaits the active connection child.
#[tokio::test(start_paused = true)]
async fn wait_keeps_owner() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let driver_ctx = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let node_id = iroh::SecretKey::from_bytes(&[0x57; 32]).public();
    let server = S3Server::new(
        "127.0.0.1:0",
        "localhost".to_string(),
        driver_ctx,
        S3Settings {
            realm_id: RealmId([0x57; 32]),
            node_id,
            encryption_key: CredentialEncryptionKey::random(),
            rocrate_limits: Default::default(),
            cors: crate::cors::CorsConfig::default(),
        },
        Arc::new(NodeMetrics::new()),
    )
    .await
    .expect("s3 server builds");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let (_bound, mut handle) = server
        .run_with_listener(listener, CancellationToken::new())
        .expect("server runs");

    // A request with an unfinished body keeps a connection child busy.
    let mut socket = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    socket
        .write_all(b"PUT /bucket/key HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nab")
        .await
        .expect("partial body");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // The accept loop is still running, so this wait stays pending and the
    // zero budget drops it exactly like an expired phase deadline.
    assert!(
        tokio::time::timeout(std::time::Duration::ZERO, handle.wait_until_released())
            .await
            .is_err(),
        "the wait must still be pending when its deadline expires"
    );

    handle.abort();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        handle.wait_until_released(),
    )
    .await
    .expect("forced cleanup must await the connection child");

    // The child may have answered the request before the abort; it must then close.
    let mut buf = Vec::new();
    let closed = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        socket.read_to_end(&mut buf),
    )
    .await;
    assert!(
        closed.is_ok(),
        "the connection child must have released the client, got {closed:?}"
    );
}

/// Bytes of one chunk of the slow body and the number of chunks it sends.
const CHUNK_BYTES: usize = 64 * 1024;
const CHUNK_COUNT: usize = 12;

/// The upload id, part number and body bytes one part upload delivered.
type PartSeen = (String, i32, usize);

/// Accepts any part upload, reads its whole body and records what arrived.
struct SlowS3 {
    seen: Arc<std::sync::Mutex<Option<PartSeen>>>,
}

#[async_trait::async_trait]
impl s3s::S3 for SlowS3 {
    async fn upload_part(
        &self,
        request: s3s::S3Request<s3s::dto::UploadPartInput>,
    ) -> s3s::S3Result<s3s::S3Response<s3s::dto::UploadPartOutput>> {
        use futures_util::StreamExt;
        let input = request.input;
        let mut received = 0;
        if let Some(mut body) = input.body {
            while let Some(chunk) = body.next().await {
                received += chunk.map_err(|_| s3s::s3_error!(IncompleteBody))?.len();
            }
        }
        *self.seen.lock().expect("seen lock") =
            Some((input.upload_id, input.part_number, received));
        let output = s3s::dto::UploadPartOutput {
            e_tag: Some(s3s::dto::ETag::Strong("slow-part".to_string())),
            ..Default::default()
        };
        Ok(s3s::S3Response::new(output))
    }
}

/// A request body whose chunks a test feeds over a channel, so it arrives over time.
struct ChannelChunks(tokio::sync::mpsc::Receiver<bytes::Bytes>);

impl futures_core::Stream for ChannelChunks {
    type Item = Result<bytes::Bytes, s3s::StdError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0.poll_recv(context).map(|chunk| chunk.map(Ok))
    }
}

impl s3s::stream::ByteStream for ChannelChunks {}

// A part still sending its body when the initial request timer fires keeps its connection.
#[tokio::test(start_paused = true)]
async fn slow_part_survives() {
    let initial = Duration::from_secs(1);
    let timeouts = S3ServerTimeouts {
        initial_request: initial,
        connection_idle: Duration::from_secs(300),
        stream_lifetime: Duration::from_secs(60 * 60),
    };
    let driver_ctx = Arc::new(DriverContext::storage_only(
        aruna_storage::storage::memory::MemoryStorage::open(),
    ));
    let watch = Arc::new(ConnectionActivity::with_idle(timeouts.connection_idle));
    let seen = Arc::new(std::sync::Mutex::new(None));
    let service = WrappingService {
        shared: S3ServiceBuilder::new(SlowS3 { seen: seen.clone() }).build(),
        cors: CorsConfig::default(),
        domain: "localhost".to_string(),
        driver_ctx,
        metrics: Arc::new(NodeMetrics::new()),
        peer_ip: None,
        rate_limits: Arc::new(crate::rate_limit::ApiRateLimits::default()),
        control_limit: Arc::new(Semaphore::new(1)),
        bulk_limit: Arc::new(Semaphore::new(1)),
        read_limit: Arc::new(Semaphore::new(1)),
        mutation_limit: Arc::new(Semaphore::new(1)),
        capture_limit: Arc::new(Semaphore::new(1)),
        activity: Some(watch.clone()),
        trusted_proxies: Arc::new(Vec::new()),
        timeouts,
        host_check: None,
    };
    let (client_io, server_io) = tokio::io::duplex(CHUNK_BYTES);
    let mut builder = ConnBuilder::new(TokioExecutor::new()).http1_only();
    builder
        .http1()
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(initial);
    let server = tokio::spawn(async move {
        let conn = builder.serve_connection(TokioIo::new(server_io), service);
        activity::run_connection(watch, conn, initial).await;
    });
    let (mut sender, client_conn) =
        hyper::client::conn::http1::handshake::<_, s3s::Body>(TokioIo::new(client_io))
            .await
            .expect("client handshake");
    let client = tokio::spawn(client_conn);

    // The body keeps arriving for about three times the initial request timeout.
    let (feed, chunks) = tokio::sync::mpsc::channel(1);
    let feeder = tokio::spawn(async move {
        for _ in 0..CHUNK_COUNT {
            let chunk = bytes::Bytes::from(vec![b's'; CHUNK_BYTES]);
            feed.send(chunk).await.expect("body chunk sent");
            tokio::time::sleep(initial / 4).await;
        }
    });
    let body: s3s::stream::DynByteStream = Box::pin(ChannelChunks(chunks));
    let request = Request::builder()
        .method(Method::PUT)
        .uri("/slow-part/slow.bin?uploadId=upload-1&partNumber=1")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_LENGTH, CHUNK_BYTES * CHUNK_COUNT)
        .body(s3s::Body::from(body))
        .unwrap();
    let response = sender.send_request(request).await.expect("part answered");

    assert_eq!(response.status(), http::StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::ETAG)
            .map(|value| value.as_bytes()),
        Some(&b"\"slow-part\""[..])
    );
    let part = seen.lock().expect("seen lock").clone();
    assert_eq!(
        part,
        Some(("upload-1".to_string(), 1, CHUNK_BYTES * CHUNK_COUNT)),
        "the part upload must receive its id, number and every streamed byte"
    );
    feeder.await.expect("feeder finishes");
    drop(sender);
    client.abort();
    server.abort();
}
