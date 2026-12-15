//! Entry points of the S3 fuzz targets. An input is a request target line, header lines, an
//! empty line and the body. Built only under `cfg(fuzzing)`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::checksum::{ChecksumAlgorithm, Hasher};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http::{HeaderMap, HeaderName, HeaderValue, Uri};
use s3s::dto::ChecksumType;

use crate::s3::auth::{header_token_refused, query_token_refused, request_token, signs_header};
use crate::s3::checksum::{
    ChecksumSelection, encode_checksums, parse_completion_checksum, parse_upload_checksum,
    validate_delete_checksum,
};

const TOKEN_QUERY: &str = "X-Amz-Security-Token";
const TOKEN_HEADER: &str = "x-amz-security-token";

/// Checks the token guards against a count of the tokens a request carries: no query token is
/// never refused for one, two or a query and a header token always are, and a request token is
/// taken only from a request with exactly one.
pub fn query(bytes: &[u8]) {
    let Some((uri, headers, _)) = split_request(bytes) else {
        return;
    };
    let query = uri.query().unwrap_or_default();
    let query_tokens = url::form_urlencoded::parse(query.as_bytes())
        .filter(|(name, _)| name == TOKEN_QUERY)
        .count();
    let header_tokens = headers.get_all(TOKEN_HEADER).iter().count();
    let refused = query_token_refused(&headers, &uri);
    if query_tokens == 0 {
        assert!(
            !refused,
            "a request without a query token was refused for one"
        );
    } else if query_tokens > 1 || header_tokens > 0 {
        assert!(refused, "an ambiguous query token passed");
    }
    if header_tokens == 0 {
        assert!(
            !header_token_refused(&headers, &uri),
            "a request without a token header was refused for one"
        );
    }
    if request_token(&headers, &uri).is_some() {
        assert_eq!(
            query_tokens + header_tokens,
            1,
            "a token was taken from an ambiguous request"
        );
    }
    let _ = signs_header(&headers, TOKEN_HEADER);
}

/// Parses the checksum headers of an upload: an accepted digest has its algorithm's length and
/// is the canonical base64 of its header. Headers computed from the body always validate.
pub fn checksum(bytes: &[u8]) {
    let Some((_, headers, body)) = split_request(bytes) else {
        return;
    };
    for trailer in [None, Some(ChecksumAlgorithm::Sha256)] {
        let Ok(request) = parse_upload_checksum(&headers, trailer) else {
            continue;
        };
        let composite = request.checksum_type.as_str() == ChecksumType::COMPOSITE;
        for expected in &request.expected {
            assert_eq!(
                expected.digest.len(),
                expected.algorithm.digest_len(),
                "a digest has the wrong length"
            );
            let value = headers
                .get(header_name(expected.algorithm))
                .and_then(|value| value.to_str().ok())
                .expect("an accepted digest has its header");
            // Composite digests other than Content-MD5 carry a part count after a dash.
            let digest = if composite && expected.algorithm != ChecksumAlgorithm::Md5 {
                value.rsplit_once('-').map_or(value, |(digest, _)| digest)
            } else {
                value
            };
            assert_eq!(
                STANDARD.encode(&expected.digest),
                digest,
                "an accepted digest is not canonical base64"
            );
        }
    }
    let _ = parse_completion_checksum(&headers);
    let _ = validate_delete_checksum(&headers, body);
    assert!(
        validate_delete_checksum(&body_headers(body), body).is_ok(),
        "headers computed from the body do not validate"
    );
}

/// Splits fuzz input into a request target, the headers up to the first empty line and the
/// body after it; `None` when the target or a header line does not parse.
fn split_request(bytes: &[u8]) -> Option<(Uri, HeaderMap, &[u8])> {
    let (target, mut rest) = split_line(bytes);
    let uri = Uri::try_from(target).ok()?;
    let mut headers = HeaderMap::new();
    while !rest.is_empty() {
        let (line, next) = split_line(rest);
        rest = next;
        if line.is_empty() {
            break;
        }
        let colon = line.iter().position(|byte| *byte == b':')?;
        let name = HeaderName::from_bytes(&line[..colon]).ok()?;
        let value = HeaderValue::from_bytes(line[colon + 1..].trim_ascii_start()).ok()?;
        headers.append(name, value);
    }
    Some((uri, headers, rest))
}

fn split_line(bytes: &[u8]) -> (&[u8], &[u8]) {
    match bytes.iter().position(|byte| *byte == b'\n') {
        Some(end) => (&bytes[..end], &bytes[end + 1..]),
        None => (bytes, &[]),
    }
}

/// The checksum headers of every digest a response reports, computed from `body`.
fn body_headers(body: &[u8]) -> HeaderMap {
    let hashes = Hasher::new_with_bytes(body).to_map();
    let full = ChecksumType::from_static(ChecksumType::FULL_OBJECT);
    let encoded = encode_checksums(&hashes, ChecksumSelection::AllStored, full, None);
    let mut headers = HeaderMap::new();
    for (algorithm, value) in [
        (ChecksumAlgorithm::Crc32, encoded.checksum_crc32),
        (ChecksumAlgorithm::Crc32c, encoded.checksum_crc32c),
        (ChecksumAlgorithm::Crc64Nvme, encoded.checksum_crc64nvme),
        (ChecksumAlgorithm::Sha1, encoded.checksum_sha1),
        (ChecksumAlgorithm::Sha256, encoded.checksum_sha256),
    ] {
        let value = value.expect("every stored digest is reported");
        let value = HeaderValue::from_str(&value).expect("base64 is a header value");
        headers.insert(header_name(algorithm), value);
    }
    headers
}

fn header_name(algorithm: ChecksumAlgorithm) -> &'static str {
    match algorithm {
        ChecksumAlgorithm::Md5 => "content-md5",
        ChecksumAlgorithm::Sha1 => "x-amz-checksum-sha1",
        ChecksumAlgorithm::Sha256 => "x-amz-checksum-sha256",
        ChecksumAlgorithm::Crc32 => "x-amz-checksum-crc32",
        ChecksumAlgorithm::Crc32c => "x-amz-checksum-crc32c",
        ChecksumAlgorithm::Crc64Nvme => "x-amz-checksum-crc64nvme",
    }
}
