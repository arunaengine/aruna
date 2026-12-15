//! Tests S3 session token checks: signed, unsigned and presigned tokens, and log redaction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

/// The hex of `canary-token-key-7a2c-0000-00000`, a token no log or error may show.
const CANARY: &str = "63616e6172792d746f6b656e2d6b65792d376132632d303030302d3030303030";
const SIGNED: &str = "AWS4-HMAC-SHA256 Credential=TOKENKEY/20261005/us-east-1/s3/aws4_request, \
        SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=\
        0000000000000000000000000000000000000000000000000000000000000000";
const UNSIGNED: &str = "AWS4-HMAC-SHA256 Credential=TOKENKEY/20261005/us-east-1/s3/aws4_request, \
        SignedHeaders=host;x-amz-date, Signature=\
        0000000000000000000000000000000000000000000000000000000000000000";

fn headers(authorization: &str, tokens: &[&str]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let value = http::HeaderValue::from_str(authorization).unwrap();
    headers.insert(http::header::AUTHORIZATION, value);
    for token in tokens {
        headers.append(TOKEN_HEADER, http::HeaderValue::from_str(token).unwrap());
    }
    headers
}

fn checked(headers: &HeaderMap, uri: &'static str) -> S3Result<Option<TokenCredential>> {
    credential_token(headers, &Uri::from_static(uri), "TOKENKEY")
}

fn refused(result: S3Result<Option<TokenCredential>>) -> bool {
    result.is_err_and(|error| error.code() == &s3s::S3ErrorCode::InvalidToken)
}

#[test]
fn signed_token_accepted() {
    let token = checked(&headers(SIGNED, &[CANARY]), "/bucket/key")
        .unwrap()
        .unwrap();
    assert_eq!(token.access_key, "TOKENKEY");
    assert_eq!(*TokenCredential::encode(token.token.bytes()), CANARY);
    // A long-lived key without a token stays an ordinary credential.
    assert!(
        checked(&headers(SIGNED, &[]), "/bucket/key")
            .unwrap()
            .is_none()
    );
}

#[test]
fn unsigned_token_refused() {
    assert!(refused(checked(
        &headers(UNSIGNED, &[CANARY]),
        "/bucket/key"
    )));
    assert!(refused(checked(
        &headers(SIGNED, &[CANARY, CANARY]),
        "/bucket/key"
    )));
    assert!(refused(checked(
        &headers(SIGNED, &["not-a-token"]),
        "/bucket/key"
    )));
    let short = &CANARY[..62];
    assert!(refused(checked(&headers(SIGNED, &[short]), "/bucket/key")));
}

#[test]
fn presigned_token_refused() {
    // A token in the query of a long-lived key is refused before s3s logs the URI.
    let query = Uri::from_static(
        "/bucket/key?X-Amz-Credential=TOKENKEY%2F20261005%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Security-Token=secret&X-Amz-Signature=00",
    );
    assert!(query_token_refused(&HeaderMap::new(), &query));
    let header_auth = Uri::from_static("/bucket/key?X-Amz-Security-Token=secret");
    assert!(query_token_refused(&headers(SIGNED, &[]), &header_auth));
    assert!(query_token_refused(&HeaderMap::new(), &header_auth));
    // Session keys keep their presigned tokens; requests without a query token pass.
    let session = Uri::from_static(
        "/bucket/key?X-Amz-Credential=ASIAKEY%2F20261005%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Security-Token=secret",
    );
    assert!(!query_token_refused(&HeaderMap::new(), &session));
    let plain = Uri::from_static("/bucket/key?X-Amz-Signature=00");
    assert!(!query_token_refused(&HeaderMap::new(), &plain));
    // The access check refuses a presigned request with a header token, and a query token.
    let presigned = "/bucket/key?X-Amz-Signature=0000000000000000000000000000000000000000000000000000000000000000";
    assert!(refused(checked(&headers(SIGNED, &[CANARY]), presigned)));
    let token_query = "/bucket/key?X-Amz-Security-Token=00";
    assert!(refused(checked(&headers(SIGNED, &[]), token_query)));
}

#[test]
fn legacy_expiry_capped() {
    // A Signature Version 2 presigned URL is accepted only within the Version 4 maximum before
    // it expires.
    let now = 1_800_000_000;
    let cap = u64::from(S3Config::default().presigned_url_max_expires_secs);
    let query = |expires: u64| {
        let uri = format!("/bucket/key?AWSAccessKeyId=KEY&Signature=00&Expires={expires}");
        uri.parse::<Uri>().unwrap()
    };
    assert!(expiry_beyond_cap(&query(now + 365 * 24 * 3_600), now));
    assert!(!expiry_beyond_cap(&query(now + 3_600), now));
    assert!(!expiry_beyond_cap(&query(now + cap), now));
    assert!(expiry_beyond_cap(&query(now + cap + 1), now));
    // A query without a Version 2 signature is left to the other checks.
    let unsigned = Uri::from_static("/bucket/key?Expires=4000000000");
    assert!(!expiry_beyond_cap(&unsigned, now));
}

#[test]
fn session_tokens_preserved() {
    let plain = Uri::from_static("/bucket/key");
    assert!(!header_token_refused(&headers(SIGNED, &[CANARY]), &plain));
    let session = SIGNED.replace("TOKENKEY", "ASIAKEY");
    assert!(!header_token_refused(&headers(&session, &[CANARY]), &plain));
    let unsigned = UNSIGNED.replace("TOKENKEY", "ASIAKEY");
    assert!(!header_token_refused(
        &headers(&unsigned, &[CANARY]),
        &plain
    ));
    assert!(!header_token_refused(
        &headers("AWS ASIAKEY:00", &[CANARY]),
        &plain
    ));
    let query = Uri::from_static("/bucket/key?X-Amz-Security-Token=session-token");
    assert!(!query_token_refused(&headers(&session, &[]), &query));
    let presigned = Uri::from_static(
        "/bucket/key?X-Amz-Credential=ASIAKEY%2F20261005%2Fus-east-1%2Fs3%2Faws4_request\
             &X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=00",
    );
    let mut token = HeaderMap::new();
    token.insert(
        TOKEN_HEADER,
        http::HeaderValue::from_static("session-token"),
    );
    assert!(!header_token_refused(&token, &presigned));
    let legacy =
        Uri::from_static("/bucket/key?AWSAccessKeyId=ASIAKEY&Signature=00&Expires=2000000000");
    assert!(!header_token_refused(&token, &legacy));
    assert!(header_token_refused(&headers(UNSIGNED, &[CANARY]), &plain));
    assert!(header_token_refused(
        &headers("AWS TOKENKEY:00", &[CANARY]),
        &plain
    ));
}

#[test]
fn tokens_never_logged() {
    let mut request = http::Request::builder()
        .uri("/bucket/key")
        .header(http::header::AUTHORIZATION, SIGNED)
        .header(TOKEN_HEADER, CANARY)
        .body(())
        .unwrap();
    assert!(format!("{request:?}").contains(CANARY));
    hide_tokens(request.headers_mut());
    let formatted = format!("{request:?}");
    assert!(!formatted.contains(CANARY), "{formatted}");
    // Signing still sees the value; only formatting hides it.
    assert!(signs_header(request.headers(), TOKEN_HEADER));
    let kept = request.headers().get(TOKEN_HEADER).unwrap();
    assert_eq!(kept.as_bytes(), CANARY.as_bytes());
    // Refusals and the admitted credential show no token either.
    let error = checked(&headers(UNSIGNED, &[CANARY]), "/bucket/key").unwrap_err();
    let token = checked(&headers(SIGNED, &[CANARY]), "/bucket/key").unwrap();
    for formatted in [
        format!("{error:?}"),
        error.to_string(),
        format!("{token:?}"),
    ] {
        assert!(!formatted.contains(CANARY), "{formatted}");
    }
}

/// Padded base64 of `canary-object-key-5e1b-0000-0000`.
const OBJECT_KEY: &str = "Y2FuYXJ5LW9iamVjdC1rZXktNWUxYi0wMDAwLTAwMDA=";

fn keyed(authorization: &str, uri: &'static str, operation: &str) -> S3Result<bool> {
    let mut headers = headers(authorization, &[]);
    headers.insert(OBJECT_KEY_HEADER, OBJECT_KEY.parse().unwrap());
    request_object_key(&headers, &Uri::from_static(uri), operation).map(|key| key.is_some())
}

#[test]
fn object_key_signed() {
    let signed = "AWS4-HMAC-SHA256 Credential=KEY/20261005/us-east-1/s3/aws4_request, \
            SignedHeaders=host;x-amz-date;x-aruna-object-key, Signature=\
        0000000000000000000000000000000000000000000000000000000000000000";
    assert!(keyed(signed, "/bucket/key", "GetObject").unwrap());
    // Unsigned, presigned or on another operation, the header is refused.
    let denied = |result: S3Result<bool>| {
        result.is_err_and(|error| error.code() == &s3s::S3ErrorCode::AccessDenied)
    };
    assert!(denied(keyed(UNSIGNED, "/bucket/key", "GetObject")));
    assert!(denied(keyed(
        signed,
        "/bucket/key?X-Amz-Signature=00",
        "GetObject"
    )));
    assert!(denied(keyed(signed, "/bucket/key", "HeadObject")));
    // s3s signs no header for a name in another case or with whitespace.
    for listed in [
        "X-Aruna-Object-Key",
        " x-aruna-object-key",
        "x-aruna-object-key ",
    ] {
        let unsigned = signed.replace("x-aruna-object-key", listed);
        assert!(
            denied(keyed(&unsigned, "/bucket/key", "GetObject")),
            "{listed}"
        );
    }
    let mut headers = headers(signed, &[]);
    headers.insert(OBJECT_KEY_HEADER, "c2hvcnQ=".parse().unwrap());
    let uri = Uri::from_static("/bucket/key");
    assert!(request_object_key(&headers, &uri, "GetObject").is_err());
    // Formatting a request shows no object key once hidden.
    headers.insert(OBJECT_KEY_HEADER, OBJECT_KEY.parse().unwrap());
    hide_tokens(&mut headers);
    assert!(!format!("{headers:?}").contains(OBJECT_KEY));
}

#[test]
fn strict_authorization() {
    let names = |value: &str| signs_header(&headers(value, &[]), TOKEN_HEADER);
    assert!(names(SIGNED));
    // s3s accepts tabs and repeated blanks between fields and trailing blanks.
    assert!(names(
        &SIGNED
            .replace(" Credential", "\t Credential")
            .replace(", S", ",S")
    ));
    assert!(names(&format!("{SIGNED} \t")));
    let malformed = [
        SIGNED.replace("SHA256 ", "SHA256"),
        SIGNED.replace("aws4_request,", "aws4_request ,"),
        SIGNED.replace("SignedHeaders=", "SignedHeaders ="),
        SIGNED.replace("host;", "host;;"),
        SIGNED.replace("host;", "Host;"),
        SIGNED.replace("Signature=0", "Signature=X"),
        SIGNED.replace("/s3/", "//"),
        SIGNED.replace("20261005", "2026105"),
        SIGNED.replace("us-east-1", "US-EAST-1"),
        SIGNED.replace("Credential=", "Credential=/"),
        SIGNED.replace("SignedHeaders=host;x-amz-date;x-amz-security-token, ", ""),
        SIGNED.replace(", Signature=", ", Extra=1, Signature="),
        SIGNED.replace("AWS4-HMAC-SHA256 ", "AWS4-HMAC-SHA256 Signature=00, "),
        format!("{SIGNED}, SignedHeaders=x-amz-security-token"),
        // A region that holds a decoy list, which s3s reads as part of the region.
        SIGNED.replace(
            "us-east-1/",
            "us-east-1,SignedHeaders=x-amz-security-token,/",
        ),
    ];
    for value in &malformed {
        assert!(!names(value), "{value}");
    }
    // Fields in another order are refused.
    let (credential, rest) = SIGNED.split_once(", ").unwrap();
    let (signed, signature) = rest.split_once(", ").unwrap();
    let (algorithm, credential) = credential.split_once(' ').unwrap();
    assert!(!names(&format!(
        "{algorithm} {signed}, {credential}, {signature}"
    )));
    assert!(!names(&format!(
        "{algorithm} {credential}, {signature}, {signed}"
    )));
    // Two Authorization values sign nothing, even when both are well formed.
    let mut twice = headers(SIGNED, &[]);
    twice.append(http::header::AUTHORIZATION, SIGNED.parse().unwrap());
    assert!(!signs_header(&twice, TOKEN_HEADER));
}
