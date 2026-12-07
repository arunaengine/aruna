//! Removes object keys before REST tracing and keeps only a redacting guarded value.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::compute::{SecretBytes, SharedSecret};
use aruna_core::structs::storage::blob::ensure_confined_path;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use base64::{Engine, engine::general_purpose::STANDARD};
use s3s::{S3Result, s3_error};
use std::path::Path;
use zeroize::Zeroizing;

#[derive(Clone, Debug)]
pub struct ObjectKey(pub Result<Option<SharedSecret>, ()>);

pub async fn middleware(mut request: Request, next: Next) -> Response {
    let count = request
        .headers()
        .get_all("x-aruna-object-key")
        .iter()
        .count();
    let key = match request.headers_mut().remove("x-aruna-object-key") {
        None => Ok(None),
        Some(mut header) => {
            header.set_sensitive(true);
            let mut bytes = Zeroizing::new([0u8; 32]);
            let decoded = if count == 1 && header.as_bytes().len() == 44 {
                STANDARD
                    .decode_slice(header.as_bytes(), &mut bytes[..])
                    .ok()
            } else {
                None
            };
            drop(header);
            if decoded == Some(32) {
                Ok(Some(SharedSecret::new(SecretBytes::new(bytes.to_vec()))))
            } else {
                Err(())
            }
        }
    };
    request.extensions_mut().insert(ObjectKey(key));
    next.run(request).await
}

/// Refuses an empty object key or one that leaves its bucket.
pub fn validate_object_key(key: &str) -> S3Result<()> {
    if key.is_empty() {
        return Err(s3_error!(InvalidArgument, "Object key must not be empty"));
    }

    ensure_confined_path(Path::new(key))
        .map_err(|err| s3_error!(InvalidArgument, "{}", err.to_string()))
}

/// Names the first bucket-naming rule `name` violates, mirroring the rules the
/// S3 framework enforces at path parse time so the node can answer with a
/// reason instead of a bare `InvalidBucketName` code.
pub fn bucket_name_reason(name: &str) -> Option<&'static str> {
    if name.len() < 3 {
        return Some("Bucket names must contain at least 3 characters.");
    }
    if name.len() > 63 {
        return Some("Bucket names must contain at most 63 characters.");
    }
    if !name.bytes().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'.' || byte == b'-'
    }) {
        return Some("Bucket names may only contain lowercase letters, digits, dots and dashes.");
    }
    let ends_alphanumeric =
        |byte: Option<u8>| byte.is_some_and(|byte| byte.is_ascii_alphanumeric());
    if !ends_alphanumeric(name.bytes().next()) || !ends_alphanumeric(name.bytes().next_back()) {
        return Some("Bucket names must start and end with a letter or a digit.");
    }
    if name.contains("..") {
        return Some("Bucket names must not contain two dots in a row.");
    }
    if name.parse::<std::net::Ipv4Addr>().is_ok() {
        return Some("Bucket names must not look like an IP address.");
    }
    if name.starts_with("xn--") {
        return Some("Bucket names must not start with xn--.");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::{Router, routing::get};
    use http::{Request as HttpRequest, StatusCode};
    use tower::ServiceExt;

    #[tokio::test]
    async fn abe_header() {
        let secret = STANDARD.encode([17; 32]);
        let router = Router::new()
            .route(
                "/probe",
                get(|request: Request| async move {
                    assert!(!request.headers().contains_key("x-aruna-object-key"));
                    let key = request.extensions().get::<ObjectKey>().unwrap();
                    assert!(!format!("{key:?}").contains(&STANDARD.encode([17; 32])));
                    match &key.0 {
                        Ok(Some(key)) => {
                            assert_eq!(key.bytes().expose(), &[17; 32]);
                            StatusCode::NO_CONTENT
                        }
                        Ok(None) => StatusCode::OK,
                        Err(()) => StatusCode::BAD_REQUEST,
                    }
                }),
            )
            .layer(axum::middleware::from_fn(middleware));
        let (secret, short) = (secret.as_str(), STANDARD.encode([17; 31]));
        let cases: [(&[&str], StatusCode); 5] = [
            (&[secret], StatusCode::NO_CONTENT),
            (&[], StatusCode::OK),
            (&[short.as_str()], StatusCode::BAD_REQUEST),
            (
                &["not base64 at all, but forty-four bytes long"],
                StatusCode::BAD_REQUEST,
            ),
            (&[secret, secret], StatusCode::BAD_REQUEST),
        ];
        for (headers, expected) in cases {
            let mut request = HttpRequest::builder().uri("/probe");
            for header in headers {
                request = request.header("x-aruna-object-key", *header);
            }
            let response = router
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{headers:?}");
        }
    }
}
