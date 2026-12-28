//! Tests how a member accepts a forwarded request: the delegation must name exactly this
//! request, come from a realm node, reach its target once, and frame the body it binds.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_clock::unix_timestamp_secs;
use aruna_core::structs::storage::distribution::delegation::{
    DELEGATION_HEADER, Delegation, Payload,
};
use http::{HeaderMap, Method};
use s3s::dto::StreamingBlob;

use super::forwarded_digest;
use crate::tests::members::{BUCKET, Members, members};
use crate::tests::routes::write_doc;
use aruna_core::jobs::ByteStream;
use aruna_core::member_read::{TrailerSeal, TrailerValue, framed_stream};
use aruna_core::stream::BackendStream;
use aruna_core::structs::storage::distribution::delegation::BodyTrailer;
use aruna_runner::driver::DriverContext;

/// Seals a trailer with the key of the node whose context it holds.
struct ContextSeal(std::sync::Arc<DriverContext>);

impl TrailerSeal for ContextSeal {
    fn seal(&self, trailer: &BodyTrailer, nonce: &[u8; 16]) -> Option<Vec<u8>> {
        let net = self.0.net_handle.as_ref()?;
        let signature = net.sign(&trailer.signing_bytes(nonce));
        Some(trailer.encode(&signature).ok()?.to_vec())
    }
}

/// `body` framed as the sending member frames it.
fn frame_body(
    body: StreamingBlob,
    context: std::sync::Arc<DriverContext>,
    nonce: [u8; 16],
    checksum: Option<TrailerValue>,
) -> ByteStream {
    let stream = BackendStream::new_from_boxed(body);
    framed_stream(
        stream,
        nonce,
        checksum,
        std::sync::Arc::new(ContextSeal(context)),
    )
}

/// What one delegated request names; `key` is the key the delegation binds.
struct Delegated<'a> {
    method: Method,
    operation: &'a str,
    key: &'a str,
    payload: Payload,
}

/// A delegation node `from` signs for a request to node `to`, bound to `headers`.
fn delegation(
    members: &Members,
    (from, to): (usize, usize),
    request: &Delegated<'_>,
    headers: &HeaderMap,
) -> Delegation {
    let range = members.snapshot.range_for(request.key).unwrap();
    let user = &members.user;
    Delegation {
        realm_id: members.realm_id,
        issuer: members.nodes[from].node_id(),
        target: members.nodes[to].node_id(),
        set_id: members.snapshot.set_id(),
        range_id: range.range_id,
        user_id: user.user_identity,
        group_id: user.group_id,
        credential_id: user.access_key.clone(),
        restrictions: None,
        credential_expiry: unix_timestamp_secs() + 3600,
        operation: request.operation.to_string(),
        bucket: BUCKET.to_string(),
        key: request.key.to_string(),
        copy_source: None,
        request_digest: forwarded_digest(&request.method, BUCKET, request.key, None, headers),
        payload: request.payload.clone(),
        nonce: rand::random(),
        issued_at: unix_timestamp_secs(),
        valid_secs: 10,
    }
}

fn accept() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(http::header::ACCEPT, "*/*".parse().unwrap());
    headers
}

/// Sends `method` on `key` to node `to` with the given delegation header values.
async fn send(
    members: &Members,
    to: usize,
    (method, key): (Method, &str),
    values: &[String],
    body: Option<reqwest::Body>,
) -> (http::StatusCode, String) {
    let url = format!("{}/{BUCKET}/{key}", members.nodes[to].url);
    let mut outgoing = reqwest::Client::new()
        .request(method, url)
        .headers(accept());
    for value in values {
        outgoing = outgoing.header(DELEGATION_HEADER, value);
    }
    if let Some(body) = body {
        outgoing = outgoing.body(body);
    }
    let response = outgoing.send().await.unwrap();
    let status = response.status();
    (status, response.text().await.unwrap())
}

fn get(key: &str) -> Delegated<'_> {
    Delegated {
        method: Method::GET,
        operation: "GetObject",
        key,
        payload: Payload::Empty,
    }
}

async fn stored(members: &Members, key: &str) {
    let node = &members.nodes[1];
    let input = s3s::dto::PutObjectInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        content_length: Some(4),
        body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"held"))),
        ..Default::default()
    };
    let mut extensions = http::Extensions::new();
    extensions.insert(members.user_on(1));
    extensions.insert(node.bucket().await);
    extensions.insert(aruna_core::request_policy::PolicyRequestExtras::rest());
    let request = s3s::S3Request {
        input,
        method: Method::PUT,
        uri: http::Uri::from_static("/"),
        headers: HeaderMap::new(),
        extensions,
        credentials: None,
        region: None,
        service: None,
        trailing_headers: None,
    };
    s3s::S3::put_object(&node.service, request).await.unwrap();
}

// A delegation serves its one request once; the same header again is a replay.
#[tokio::test]
async fn serves_once() {
    let members = members(3, &["h", "p"], 0).await;
    stored(&members, "k/held").await;
    let signed =
        delegation(&members, (0, 1), &get("k/held"), &accept()).sign(&members.nodes[0].secret);
    let value = signed.encode().unwrap();
    let (status, body) = send(
        &members,
        1,
        (Method::GET, "k/held"),
        std::slice::from_ref(&value),
        None,
    )
    .await;
    assert_eq!((status, body.as_str()), (http::StatusCode::OK, "held"));
    let (status, body) = send(&members, 1, (Method::GET, "k/held"), &[value], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(body.contains("already used"), "{body}");
}

// A `share:` credential id runs as that link's share session on the holder, so a policy
// about share sessions decides there as on the link's node.
#[tokio::test]
async fn share_session_kept() {
    let members = members(3, &["h", "p"], 0).await;
    stored(&members, "k/held").await;
    members.deny_on(1, "request.session.kind == 'share'").await;
    let secret = &members.nodes[0].secret;
    let mut shared = delegation(&members, (0, 1), &get("k/held"), &accept());
    shared.credential_id = "share:01JSHARE0123456789ABCDEFGH".to_string();
    let value = shared.sign(secret).encode().unwrap();
    let (status, body) = send(&members, 1, (Method::GET, "k/held"), &[value], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN, "{body}");
    let plain = delegation(&members, (0, 1), &get("k/held"), &accept());
    let value = plain.sign(secret).encode().unwrap();
    let (status, body) = send(&members, 1, (Method::GET, "k/held"), &[value], None).await;
    assert_eq!((status, body.as_str()), (http::StatusCode::OK, "held"));
}

// A run sends for its creator, whose key nobody checked, so the account is judged here. The rules see
// the creator's session as on the node of the run: one may refuse it, and one may ask for it.
#[tokio::test]
async fn session_without_key() {
    use aruna_core::keyspaces::USER_KEYSPACE;
    use aruna_core::structs::identity::user::User;
    use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;

    let members = members(3, &["h", "p"], 0).await;
    stored(&members, "k/held").await;
    let ask = async |credential: &str| {
        let mut delegation = delegation(&members, (0, 1), &get("k/held"), &accept());
        delegation.credential_id = credential.to_string();
        let value = delegation.sign(&members.nodes[0].secret).encode().unwrap();
        send(&members, 1, (Method::GET, "k/held"), &[value], None).await
    };
    let key = &members.user.access_key;
    members.deny_on(1, "request.session.kind != 'portal'").await;
    for (credential, status) in [
        (":portal:one".to_string(), http::StatusCode::OK),
        (":assistant:one".to_string(), http::StatusCode::FORBIDDEN),
        // No session gives a key what it had not.
        (format!("{key}:assistant:one"), http::StatusCode::FORBIDDEN),
    ] {
        let (found, body) = ask(&credential).await;
        assert_eq!(found, status, "{credential}: {body}");
    }

    members.deny_on(1, "false").await;
    let user_id = members.user.user_identity;
    let user = User {
        user_id,
        name: "former".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [(DEACTIVATED_ATTRIBUTE.to_string(), "admin".to_string())].into(),
    };
    let row = postcard::to_allocvec(&user).unwrap();
    let context = &members.nodes[1].context;
    write_doc(
        context,
        USER_KEYSPACE,
        user_id.to_bytes().into(),
        row.into(),
    )
    .await;
    for credential in ["", ":portal:one"] {
        let (status, body) = ask(credential).await;
        assert_eq!(status, http::StatusCode::FORBIDDEN, "{credential}: {body}");
        assert!(
            body.contains("Account is deactivated"),
            "{credential}: {body}"
        );
    }
}

// The delegation binds the request: another key, a missing or doubled header, or a broken
// value is refused before anything is read.
#[tokio::test]
async fn binds_request() {
    let members = members(3, &["h", "p"], 0).await;
    stored(&members, "k/held").await;
    let secret = &members.nodes[0].secret;
    let sign = || delegation(&members, (0, 1), &get("k/held"), &accept()).sign(secret);
    let other = sign().encode().unwrap();
    let (status, body) = send(&members, 1, (Method::GET, "k/other"), &[other], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(body.contains("names another request"), "{body}");
    let twice = [sign().encode().unwrap(), sign().encode().unwrap()];
    let (status, body) = send(&members, 1, (Method::GET, "k/held"), &twice, None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(body.contains("one delegation header"), "{body}");
    let broken = ["not a delegation".to_string()];
    let (status, body) = send(&members, 1, (Method::GET, "k/held"), &broken, None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(body.contains("malformed delegation"), "{body}");
}

// Only a realm infrastructure node delegates, only to the node it names, and only for an
// operation members forward.
#[tokio::test]
async fn refuses_strangers() {
    let members = members(3, &["h", "p"], 0).await;
    stored(&members, "k/held").await;
    let request = get("k/held");
    let stranger = iroh::SecretKey::from_bytes(&[99; 32]);
    let mut spoofed = delegation(&members, (0, 1), &request, &accept());
    spoofed.issuer = stranger.public();
    let value = spoofed.sign(&stranger).encode().unwrap();
    let (status, _) = send(&members, 1, (Method::GET, "k/held"), &[value], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    let elsewhere = delegation(&members, (0, 2), &request, &accept());
    let value = elsewhere.sign(&members.nodes[0].secret).encode().unwrap();
    let (status, _) = send(&members, 1, (Method::GET, "k/held"), &[value], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    let mut expired = delegation(&members, (0, 1), &request, &accept());
    expired.issued_at = unix_timestamp_secs() - 3600;
    let value = expired.sign(&members.nodes[0].secret).encode().unwrap();
    let (status, _) = send(&members, 1, (Method::GET, "k/held"), &[value], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);

    let tagging = Delegated {
        method: Method::GET,
        operation: "GetObjectTagging",
        key: "k/held",
        payload: Payload::Empty,
    };
    let query_headers = accept();
    let mut tags = delegation(&members, (0, 1), &tagging, &query_headers);
    tags.request_digest = forwarded_digest(
        &Method::GET,
        BUCKET,
        "k/held",
        Some("tagging"),
        &query_headers,
    );
    let value = tags.sign(&members.nodes[0].secret).encode().unwrap();
    let (status, body) = send(&members, 1, (Method::GET, "k/held?tagging"), &[value], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(body.contains("not forwarded"), "{body}");
}

// A write is taken only by the coordinator the delegation's range names, and only with the
// body binding its operation needs.
#[tokio::test]
async fn writes_need_coordinator() {
    let members = members(3, &["h", "p"], 0).await;
    let put = Delegated {
        method: Method::PUT,
        operation: "PutObject",
        key: "k/new",
        payload: Payload::Framed { checksum: None },
    };
    let mut headers = accept();
    headers.insert("content-length", "1".parse().unwrap());
    let wrong = delegation(&members, (0, 2), &put, &headers);
    let value = wrong.sign(&members.nodes[0].secret).encode().unwrap();
    let (status, body) = send(
        &members,
        2,
        (Method::PUT, "k/new"),
        &[value],
        Some(b"x".to_vec().into()),
    )
    .await;
    assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE, "{body}");
    let unframed = Delegated {
        payload: Payload::Empty,
        ..put
    };
    let value = (delegation(&members, (0, 1), &unframed, &headers))
        .sign(&members.nodes[0].secret)
        .encode()
        .unwrap();
    let (status, body) = send(
        &members,
        1,
        (Method::PUT, "k/new"),
        &[value],
        Some(b"x".to_vec().into()),
    )
    .await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(body.contains("names another request"), "{body}");
}

// An expiry no clock can hold is refused; it would otherwise end the node with a panic.
#[tokio::test]
async fn huge_expiry_refused() {
    let members = members(3, &["h", "p"], 0).await;
    stored(&members, "k/held").await;
    let mut delegation = delegation(&members, (0, 1), &get("k/held"), &accept());
    delegation.credential_expiry = u64::MAX;
    let value = delegation.sign(&members.nodes[0].secret).encode().unwrap();
    let (status, body) = send(&members, 1, (Method::GET, "k/held"), &[value], None).await;
    assert_eq!(status, http::StatusCode::FORBIDDEN);
    assert!(body.contains("expiry is out of range"), "{body}");
}

// A forwarded body must end with the issuer's signed trailer over exactly its bytes: the
// framed body is stored, a body with a forged trailer never is.
#[tokio::test]
async fn framed_body_checked() {
    let members = members(3, &["h", "p"], 0).await;
    let issuer = &members.nodes[0];
    for (key, forged) in [("k/framed", false), ("k/forged", true)] {
        let request = Delegated {
            method: Method::PUT,
            operation: "PutObject",
            key,
            payload: Payload::Framed { checksum: None },
        };
        let length = 5 + aruna_core::structs::storage::distribution::delegation::TRAILER_BYTES;
        let mut headers = accept();
        headers.insert("content-length", length.to_string().parse().unwrap());
        let signed = delegation(&members, (0, 1), &request, &headers).sign(&issuer.secret);
        let body = StreamingBlob::from(bytes::Bytes::from_static(b"frame"));
        let framed = frame_body(body, issuer.context.clone(), signed.delegation.nonce, None);
        use futures_util::TryStreamExt;
        let mut bytes: Vec<u8> =
            (framed.0.try_collect::<Vec<bytes::Bytes>>().await.unwrap()).concat();
        if forged {
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
        }
        let value = signed.encode().unwrap();
        let url = format!("{}/{BUCKET}/{key}", members.nodes[1].url);
        let response = reqwest::Client::new()
            .put(url)
            .headers(headers)
            .header(DELEGATION_HEADER, value)
            .body(bytes)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().is_success(), !forged, "{key}");
    }
    let held = get("k/framed");
    let value = (delegation(&members, (0, 1), &held, &accept()))
        .sign(&issuer.secret)
        .encode()
        .unwrap();
    let (status, body) = send(&members, 1, (Method::GET, "k/framed"), &[value], None).await;
    assert_eq!((status, body.as_str()), (http::StatusCode::OK, "frame"));
    let forged = get("k/forged");
    let value = (delegation(&members, (0, 1), &forged, &accept()))
        .sign(&issuer.secret)
        .encode()
        .unwrap();
    let (status, _) = send(&members, 1, (Method::GET, "k/forged"), &[value], None).await;
    assert_eq!(status, http::StatusCode::NOT_FOUND);
}

/// Sends `body` framed by node 0 to node 1 as `operation` on `key` with `query`, carrying
/// `checksum` as the client's trailing CRC32 when given.
async fn framed_send(
    members: &Members,
    (operation, key, query): (&str, &str, Option<&str>),
    body: &'static [u8],
    checksum: Option<String>,
) -> http::StatusCode {
    use aruna_core::structs::storage::distribution::delegation::TRAILER_BYTES;
    let issuer = &members.nodes[0];
    let request = Delegated {
        method: Method::PUT,
        operation,
        key,
        payload: Payload::Framed {
            checksum: checksum.as_ref().map(|_| "CRC32".to_string()),
        },
    };
    let mut headers = accept();
    let length = body.len() + TRAILER_BYTES;
    headers.insert("content-length", length.to_string().parse().unwrap());
    let mut delegation = delegation(members, (0, 1), &request, &headers);
    delegation.request_digest = forwarded_digest(&Method::PUT, BUCKET, key, query, &headers);
    let signed = delegation.sign(&issuer.secret);
    let value =
        checksum.map(|checksum| TrailerValue(std::sync::Arc::new(move || Some(checksum.clone()))));
    let blob = StreamingBlob::from(bytes::Bytes::from_static(body));
    let framed = frame_body(blob, issuer.context.clone(), signed.delegation.nonce, value);
    use futures_util::TryStreamExt;
    let bytes: Vec<u8> = (framed.0.try_collect::<Vec<bytes::Bytes>>().await.unwrap()).concat();
    let mut url = format!("{}/{BUCKET}/{key}", members.nodes[1].url);
    if let Some(query) = query {
        url = format!("{url}?{query}");
    }
    let response = reqwest::Client::new()
        .put(url)
        .headers(headers)
        .header(DELEGATION_HEADER, signed.encode().unwrap())
        .body(bytes)
        .send()
        .await
        .unwrap();
    response.status()
}

fn crc32(body: &[u8]) -> String {
    use base64::Engine;
    let mut sums = aruna_core::structs::checksum::Hasher::new();
    sums.update(body);
    let crc = sums.to_map()[aruna_core::structs::checksum::HASH_CRC32].clone();
    base64::engine::general_purpose::STANDARD.encode(crc)
}

// The client's trailing checksum travels in the issuer's signed trailer: the coordinator
// stores the object or part only when it matches the bytes it received.
#[tokio::test]
async fn trailer_checksum_checked() {
    use s3s::dto::CreateMultipartUploadInput;
    let members = members(3, &["h", "p"], 0).await;
    let good = crc32(b"summed");
    let put = ("PutObject", "k/sum", None);
    assert!(
        framed_send(&members, put, b"summed", Some(good.clone()))
            .await
            .is_success()
    );
    let put = ("PutObject", "k/badsum", None);
    let wrong = Some("AAAAAA==".to_string());
    assert!(
        !framed_send(&members, put, b"summed", wrong.clone())
            .await
            .is_success()
    );

    let node = &members.nodes[1];
    let input = CreateMultipartUploadInput {
        bucket: BUCKET.to_string(),
        key: "k/parts".to_string(),
        ..Default::default()
    };
    let mut extensions = http::Extensions::new();
    extensions.insert(members.user_on(1));
    extensions.insert(node.bucket().await);
    extensions.insert(aruna_core::request_policy::PolicyRequestExtras::rest());
    let create = s3s::S3Request {
        input,
        method: Method::POST,
        uri: http::Uri::from_static("/"),
        headers: HeaderMap::new(),
        extensions,
        credentials: None,
        region: None,
        service: None,
        trailing_headers: None,
    };
    let created = s3s::S3::create_multipart_upload(&node.service, create).await;
    let upload_id = created.unwrap().output.upload_id.unwrap();
    let encoded: String = url::form_urlencoded::byte_serialize(upload_id.as_bytes()).collect();
    let query = format!("partNumber=1&uploadId={encoded}");
    let part = ("UploadPart", "k/parts", Some(query.as_str()));
    assert!(
        framed_send(&members, part, b"summed", Some(good))
            .await
            .is_success()
    );
    let query = format!("partNumber=2&uploadId={encoded}");
    let part = ("UploadPart", "k/parts", Some(query.as_str()));
    assert!(
        !framed_send(&members, part, b"summed", wrong)
            .await
            .is_success()
    );
}
