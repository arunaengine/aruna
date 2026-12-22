//! Tests that outgoing clients reach servers of a private CA only with that CA as an extra root.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use aruna_api::auth::OidcValidator;
use aruna_blob::egress::EgressGuard;
use aruna_config::settings::{EXTRA_CA_PATH, extra_ca_env};
use aruna_core::egress::{EgressError, EgressPolicy};
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::member_read::{MemberFetch, MemberMethod, MemberSend};
use aruna_core::outbound::{
    MailRequest, OutboundEffect, OutboundError, OutboundEvent, OutgoingMail, SmtpSettings,
};
use aruna_core::structs::execution::email::SmtpTls;
use aruna_core::structs::identity::realm::OidcProviderConfig;
use aruna_egress::OutboundHandle;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, SanType,
};
use rustls::pki_types::PrivateKeyDer;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;
use ulid::Ulid;

use crate::shared::AWS_REGION;

/// An unsigned token whose header names a key, so validation asks the provider for its keys.
const TOKEN: &str = "eyJhbGciOiJSUzI1NiIsImtpZCI6ImtleSJ9.e30.c2ln";
/// Fails a test whose client never ends.
const HANG_CAP: Duration = Duration::from_secs(60);

#[tokio::test]
async fn http_clients_trust() {
    let ca = PrivateCa::new();
    let (none, own) = (ExtraRoots::default(), ca.roots());
    let refused = tokio::time::timeout(HANG_CAP, reached(&ca, &none));
    assert!(refused.await.expect("the clients end").is_empty());
    let accepted = tokio::time::timeout(HANG_CAP, reached(&ca, &own));
    assert_eq!(
        accepted.await.expect("the clients end"),
        [
            "screened",
            "repository",
            "member",
            "tenant S3",
            "backend S3",
            "identity provider"
        ]
    );
}

#[tokio::test]
async fn mail_trusts_roots() {
    let ca = PrivateCa::new();
    let refused = tokio::time::timeout(HANG_CAP, send_mail(&ca, ExtraRoots::default()));
    let refused = refused.await.expect("the exchange ends");
    assert!(
        matches!(refused, Err(OutboundError::Retryable(_))),
        "{refused:?}"
    );
    let accepted = tokio::time::timeout(HANG_CAP, send_mail(&ca, ca.roots()));
    assert_eq!(accepted.await.expect("the exchange ends"), Ok(()));
}

// An extra root changes which certificates are trusted, never which addresses are reached.
#[test]
fn guard_stays_strict() {
    let guard = EgressGuard::with_roots(EgressPolicy::strict(), &PrivateCa::new().roots());
    let guard = guard.expect("guard");
    let url = reqwest::Url::parse("https://127.0.0.1/").expect("URL");
    assert!(matches!(
        guard.sdk_client(url.as_str()),
        Err(EgressError::BlockedAddress(_))
    ));
    assert!(matches!(
        guard.request(url),
        Err(EgressError::BlockedAddress(_))
    ));
}

/// A CA no system trusts, and a TLS server for the loopback address with a certificate it signed.
struct PrivateCa {
    folder: tempfile::TempDir,
    acceptor: TlsAcceptor,
}

impl PrivateCa {
    fn new() -> Self {
        let now = SystemTime::now();
        let day = Duration::from_secs(24 * 60 * 60);
        let ca_key = KeyPair::generate().expect("CA key");
        let mut ca = CertificateParams::new(Vec::<String>::new()).expect("CA params");
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.not_before = (now - day).into();
        ca.not_after = (now + 30 * day).into();
        let folder = tempfile::tempdir().expect("temp dir");
        let pem = ca.self_signed(&ca_key).expect("CA").pem();
        std::fs::write(folder.path().join("ca.pem"), pem).expect("CA file");

        let key = KeyPair::generate().expect("server key");
        let mut leaf = CertificateParams::new(Vec::<String>::new()).expect("server params");
        leaf.subject_alt_names = vec![SanType::IpAddress([127, 0, 0, 1].into())];
        leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        leaf.not_before = (now - day).into();
        leaf.not_after = (now + 30 * day).into();
        let leaf = leaf.signed_by(&key, &Issuer::new(ca, ca_key));
        let leaf = leaf.expect("server certificate").der().clone();
        // rustls deprecates ring only for lacking post-quantum key exchange; Aruna keeps ring.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("TLS versions")
            .with_no_client_auth()
            .with_single_cert(vec![leaf], PrivateKeyDer::Pkcs8(key.serialize_der().into()))
            .expect("server pair");
        Self {
            folder,
            acceptor: TlsAcceptor::from(Arc::new(config)),
        }
    }

    /// The CA as extra roots, loaded from the setting as at the start of a node.
    fn roots(&self) -> ExtraRoots {
        let path = self.folder.path().join("ca.pem");
        let path = path.to_str().expect("UTF-8 path").to_string();
        extra_ca_env(&BTreeMap::from([(EXTRA_CA_PATH.to_string(), path)])).expect("the CA loads")
    }

    /// Serves each accepted TLS connection with `serve`; returns the port.
    async fn listen<F>(&self, serve: impl Fn(TlsStream<TcpStream>) -> F + Send + 'static) -> u16
    where
        F: Future<Output = std::io::Result<()>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let port = listener.local_addr().expect("address").port();
        let acceptor = self.acceptor.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                // A client that refuses the certificate ends the handshake with an error.
                if let Ok(stream) = acceptor.accept(stream).await {
                    tokio::spawn(serve(stream));
                }
            }
        });
        port
    }
}

/// The names of the clients whose request got through to an HTTPS server of `ca`.
async fn reached(ca: &PrivateCa, roots: &ExtraRoots) -> Vec<&'static str> {
    let requests = Arc::new(AtomicUsize::new(0));
    let counter = requests.clone();
    let port = ca
        .listen(move |stream| answer_http(stream, counter.clone()))
        .await;
    let base = format!("https://127.0.0.1:{port}");
    let url = reqwest::Url::parse(&base).expect("URL");
    let guard = EgressGuard::with_roots(EgressPolicy::loopback(), roots).expect("guard");
    let (http, policy) = guard.repository_client();
    let outbound = OutboundHandle::with_roots(http.clone(), policy, roots.clone());
    let validator = OidcValidator::with_roots(roots).expect("validator");

    let mut reached = Vec::new();
    let mut note = |name| {
        if requests.swap(0, Ordering::SeqCst) > 0 {
            reached.push(name);
        }
    };
    let _ = guard.request(url.clone()).expect("allowed").send().await;
    note("screened");
    let _ = http.get(url).send().await;
    note("repository");
    let fetch = MemberFetch {
        method: MemberMethod::Get,
        url: base.clone(),
        headers: Vec::new(),
        raw_headers: Vec::new(),
        body: MemberSend::Empty,
        answer_limit: None,
        whole_limit: None,
        any_status: true,
        no_redirect: true,
    };
    outbound
        .run(OutboundEffect::MemberFetch(Box::new(fetch)))
        .await;
    note("member");
    list_buckets(&base, guard.sdk_client(&base).expect("allowed")).await;
    note("tenant S3");
    list_buckets(&base, guard.direct_sdk_client()).await;
    note("backend S3");
    let provider = OidcProviderConfig {
        id: "private".to_string(),
        issuer: base.clone(),
        audience: "aruna".to_string(),
        discovery_url: format!("{base}/.well-known/openid-configuration"),
    };
    let _ = validator.validate(&provider, TOKEN).await;
    note("identity provider");
    reached
}

async fn list_buckets(endpoint: &str, http: SharedHttpClient) {
    let config = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(AWS_REGION))
        .credentials_provider(Credentials::new(
            "key",
            "secret",
            None,
            None,
            "extra-ca-test",
        ))
        .retry_config(RetryConfig::disabled())
        .endpoint_url(endpoint)
        .force_path_style(true)
        .http_client(http)
        .build();
    let client = aws_sdk_s3::Client::from_conf(config);
    let _ = client.list_buckets().send().await;
}

async fn send_mail(ca: &PrivateCa, roots: ExtraRoots) -> Result<(), OutboundError> {
    let port = ca.listen(answer_smtp).await;
    let guard = EgressGuard::new(EgressPolicy::loopback()).expect("guard");
    let (http, policy) = guard.repository_client();
    let request = MailRequest {
        revision: Ulid::generate(),
        settings: Some(SmtpSettings {
            host: "127.0.0.1".to_string(),
            port: Some(port),
            tls: SmtpTls::Tls,
            username: None,
            password: None,
            from: "node@example.org".to_string(),
        }),
        mail: OutgoingMail {
            to: "user@example.org".to_string(),
            subject: "Subject".to_string(),
            body: "Body".to_string(),
            id: Ulid::generate(),
        },
    };
    let outbound = OutboundHandle::with_roots(http, policy, roots);
    let sent = outbound.run(OutboundEffect::Mail(Box::new(request))).await;
    let OutboundEvent::MailSent { result } = sent else {
        panic!("a mail is answered: {sent:?}");
    };
    result
}

/// Counts one request and answers it with an empty JSON object.
async fn answer_http(
    mut stream: TlsStream<TcpStream>,
    requests: Arc<AtomicUsize>,
) -> std::io::Result<()> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await?);
    }
    requests.fetch_add(1, Ordering::SeqCst);
    let answer = "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
    stream.write_all(answer.as_bytes()).await?;
    stream.shutdown().await
}

/// Accepts every mail of one SMTP connection.
async fn answer_smtp(stream: TlsStream<TcpStream>) -> std::io::Result<()> {
    let mut stream = BufReader::new(stream);
    let mut reply = "220 mail.test ESMTP\r\n";
    let mut in_body = false;
    loop {
        stream.write_all(reply.as_bytes()).await?;
        stream.flush().await?;
        let mut line = String::new();
        while stream.read_line(&mut line).await? > 0 && in_body && line != ".\r\n" {
            line.clear();
        }
        if line.is_empty() {
            return Ok(());
        }
        in_body = line == "DATA\r\n";
        reply = match in_body {
            true => "354 go ahead\r\n",
            false => "250 ok\r\n",
        };
    }
}
