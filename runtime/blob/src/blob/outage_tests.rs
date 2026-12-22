//! A node starts while an S3 backend refuses it and repairs the backend once the provider answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use axum::extract::State;
use axum::http::{Method, StatusCode, Uri};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

/// A provider that refuses every request until it is `up`, and then keeps one bucket.
#[derive(Default)]
struct Provider {
    up: AtomicBool,
    made: AtomicBool,
}

async fn serve(
    State(provider): State<Arc<Provider>>,
    method: Method,
    uri: Uri,
) -> (StatusCode, String) {
    let refused = |code: &str| format!("<Error><Code>{code}</Code></Error>");
    if !provider.up.load(Ordering::SeqCst) {
        return (StatusCode::FORBIDDEN, refused("AccessDenied"));
    }
    if method == Method::PUT {
        provider.made.store(true, Ordering::SeqCst);
        return (StatusCode::OK, String::new());
    }
    if !provider.made.load(Ordering::SeqCst) {
        return (StatusCode::NOT_FOUND, refused("NoSuchBucket"));
    }
    let body = match uri.query().is_some_and(|query| query.contains("location")) {
        true => "<LocationConstraint></LocationConstraint>",
        false => "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
    };
    (StatusCode::OK, body.to_string())
}

/// An S3 backend whose multipart bucket is `parts`; `keys` completes its configuration.
fn remote(keys: &[(&str, &str)]) -> Arc<NodeBackend> {
    let keys = keys.iter();
    let config = BackendConfig {
        backend_type: Backend::S3,
        root: String::new(),
        service_config: keys
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        bucket_prefix: None,
        max_bucket_size: None,
        multipart_bucket: Some("parts".to_string()),
        timeouts: Default::default(),
    };
    Arc::new(NodeBackend::new(config, None))
}

/// Starts a second handler on the context's filesystem backends and `remote`.
async fn start(
    context: &TestContext,
    remote: Arc<NodeBackend>,
) -> Result<BlobHandle, crate::error::BlobLibError> {
    let handler = &context.blob_handle.handler;
    let mut backends: BTreeMap<_, _> = (handler.registry.entries())
        .map(|(name, backend)| (name.clone(), backend.clone()))
        .collect();
    backends.insert("remote".to_string(), remote);
    let registry = BackendRegistry::new(backends, "default".to_string())?;
    let storage = context.storage_handle.clone();
    let policy = EgressPolicy::loopback();
    BlobHandler::with_registry(registry, storage, handler.net.clone(), policy, None).await
}

#[tokio::test]
async fn starts_without_backend() {
    let provider = Arc::new(Provider::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = axum::Router::new()
        .fallback(serve)
        .with_state(provider.clone());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let context = setup_two_backends().await;
    let remote = remote(&[
        ("endpoint", &endpoint),
        ("region", "us-east-1"),
        ("access_key_id", "key"),
        ("secret_access_key", "secret"),
    ]);

    let started = start(&context, remote.clone()).await;
    let handler = started.expect("the node starts without it").handler.clone();
    // The monitor checks on its own; this test decides when.
    handler.drain_writes(Duration::from_secs(60)).await;
    assert_eq!(*remote.status.read().await, Status::Unavailable);
    for name in ["default", "cold"] {
        let healthy = BackendRef::Node(name.to_string());
        let healthy = handler.registry.backend(&healthy).unwrap();
        assert_eq!(*healthy.status.read().await, Status::Available);
    }

    provider.up.store(true, Ordering::SeqCst);
    handler.probe_all_backends().await.unwrap();
    assert!(provider.made.load(Ordering::SeqCst), "the bucket is made");
    assert_eq!(*remote.status.read().await, Status::Available);
}

// No later check repairs a missing key, so it still stops the start.
#[tokio::test]
async fn incomplete_config_stops() {
    let context = setup_two_backends().await;
    let remote = remote(&[("endpoint", "http://127.0.0.1:1")]);
    assert!(start(&context, remote).await.is_err());
}
