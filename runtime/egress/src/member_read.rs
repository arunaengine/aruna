//! Sends the request an operation composed for another member of the realm and streams the
//! member's answer. All member-to-member HTTP goes through the client here.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::io;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::Duration;

use aruna_core::extra_roots::ExtraRoots;
use aruna_core::jobs::ByteStream;
use aruna_core::member_read::{
    MemberAnswer, MemberBody, MemberFetch, MemberMethod, MemberSend, TrailerSeal, framed_stream,
};
use aruna_core::stream::BackendStream;
use aruna_core::structs::storage::distribution::delegation::BodyTrailer;
use futures_util::{Stream, StreamExt, stream};
use reqwest::redirect::Policy;
use reqwest::{Body, Certificate, Client, ClientBuilder, Method, Response};
use tokio::sync::Notify;
use tracing::warn;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a member's streaming body may go without sending a byte before failing.
const BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// Bytes of a refusal read at most, enough for its error document.
const MAX_REFUSAL_BYTES: usize = 64 * 1024;

/// The clients of a backend run without an outbound handle.
pub static MEMBERS: LazyLock<MemberClients> =
    LazyLock::new(|| MemberClients::new(&ExtraRoots::default()));

/// Reach other members at the addresses the realm's own records publish, so they pass no egress
/// screen.
pub struct MemberClients {
    pub(crate) follow: Client,
    /// Follows no redirect. Without this client such a request is not sent at all, since the
    /// default client would follow one.
    strict: Option<Client>,
}

impl MemberClients {
    /// Clients that trust `roots` beside the system list.
    pub(crate) fn new(roots: &ExtraRoots) -> Self {
        let builder = || {
            (roots.parsed(Certificate::from_der)).map(|roots| {
                Client::builder()
                    .connect_timeout(CONNECT_TIMEOUT)
                    .tls_certs_merge(roots)
            })
        };
        let strict = builder().and_then(|builder| builder.redirect(Policy::none()).build());
        Self {
            follow: builder().and_then(ClientBuilder::build).unwrap_or_default(),
            strict: strict.ok(),
        }
    }
}

/// Sends `request` to a member; `seal` signs the trailer of a framed body.
pub async fn fetch_member(
    clients: &MemberClients,
    mut request: MemberFetch,
    seal: Arc<dyn TrailerSeal>,
) -> MemberAnswer {
    let (limit, taken) = (request.answer_limit, Arc::new(Notify::new()));
    if let MemberSend::Framed { stream, .. } = &mut request.body {
        let (body, taken) = (
            std::mem::replace(stream, BackendStream::empty()),
            taken.clone(),
        );
        *stream = BackendStream::new(body.0.inspect(move |_| taken.notify_one()));
    }
    within_limit(limit, &taken, send_fetch(clients, request, seal)).await
}

/// A seal for a backend run without a node key.
pub(crate) struct NoSeal;

impl TrailerSeal for NoSeal {
    fn seal(&self, _: &BodyTrailer, _: &[u8; 16]) -> Option<Vec<u8>> {
        None
    }
}

async fn send_fetch(
    clients: &MemberClients,
    request: MemberFetch,
    seal: Arc<dyn TrailerSeal>,
) -> MemberAnswer {
    let any_status = request.any_status;
    let client = match request.no_redirect {
        true => clients.strict.as_ref(),
        false => Some(&clients.follow),
    };
    let Some(client) = client else {
        warn!("The client that follows no redirect is unavailable");
        return MemberAnswer::Silent;
    };
    let mut outgoing = client.request(method_of(request.method), &request.url);
    for (name, value) in &request.headers {
        outgoing = outgoing.header(name.as_str(), value.as_str());
    }
    for (name, value) in &request.raw_headers {
        outgoing = outgoing.header(name.as_str(), value.as_slice());
    }
    if let Some(limit) = request.whole_limit {
        outgoing = outgoing.timeout(limit);
    }
    outgoing = match request.body {
        MemberSend::Empty => outgoing,
        MemberSend::Bytes(bytes) => outgoing.body(bytes),
        MemberSend::Framed {
            stream,
            nonce,
            checksum,
        } => {
            let framed = framed_stream(stream, nonce, checksum, seal);
            outgoing.body(Body::wrap_stream(framed.0))
        }
    };
    let response = match outgoing.send().await {
        Ok(response) => response,
        Err(error) => {
            let (connect, timeout) = (error.is_connect(), error.is_timeout());
            let error = error.without_url();
            warn!(connect, timeout, error = %error, "A member did not take a request");
            return failed_answer(connect, timeout);
        }
    };
    let status = response.status();
    if status.is_success() || any_status {
        return MemberAnswer::Body(answered(response, BODY_IDLE_TIMEOUT));
    }
    MemberAnswer::Refused {
        status: status.as_u16(),
        body: refusal_text(response).await,
    }
}

/// `answer`, or [`MemberAnswer::Late`] once `limit` passed without one and without a byte `taken`.
async fn within_limit(
    limit: Option<Duration>,
    taken: &Notify,
    answer: impl Future<Output = MemberAnswer>,
) -> MemberAnswer {
    let Some(limit) = limit else {
        return answer.await;
    };
    let mut answer = std::pin::pin!(answer);
    loop {
        tokio::select! {
            biased;
            answer = &mut answer => return answer,
            () = taken.notified() => {}
            () = tokio::time::sleep(limit) => return MemberAnswer::Late,
        }
    }
}

fn method_of(method: MemberMethod) -> Method {
    match method {
        MemberMethod::Get => Method::GET,
        MemberMethod::Head => Method::HEAD,
        MemberMethod::Put => Method::PUT,
        MemberMethod::Post => Method::POST,
        MemberMethod::Patch => Method::PATCH,
        MemberMethod::Delete => Method::DELETE,
    }
}

/// What a failed send means: a failed connect never reached the member, and a connect timeout
/// counts as one.
fn failed_answer(connect: bool, timeout: bool) -> MemberAnswer {
    match (connect, timeout) {
        (true, _) => MemberAnswer::Silent,
        (false, true) => MemberAnswer::Late,
        (false, false) => MemberAnswer::Lost,
    }
}

fn answered(response: Response, idle: Duration) -> MemberBody {
    let headers = (response.headers().iter())
        .filter_map(|(name, value)| {
            Some((name.as_str().to_string(), value.to_str().ok()?.to_string()))
        })
        .collect();
    MemberBody {
        status: response.status().as_u16(),
        headers,
        stream: body_stream(response, idle),
    }
}

fn body_stream(response: Response, idle: Duration) -> ByteStream {
    let body = stream::unfold(Some(response), move |state| async move {
        let mut response = state?;
        match tokio::time::timeout(idle, response.chunk()).await {
            Ok(Ok(Some(chunk))) => Some((Ok(chunk), Some(response))),
            Ok(Ok(None)) => None,
            Ok(Err(error)) => Some((Err(io::Error::other(error.without_url())), None)),
            Err(_) => Some((
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "member response body stalled",
                )),
                None,
            )),
        }
    });
    // The lock only lends the stream `Sync`; one task polls it.
    let body = Mutex::new(Box::pin(body));
    BackendStream::new(stream::poll_fn(move |cx| {
        let mut body = body.lock().unwrap_or_else(PoisonError::into_inner);
        body.as_mut().poll_next(cx)
    }))
}

/// The start of a refusal; a broken or stalled body leaves what arrived.
async fn refusal_text(mut response: Response) -> String {
    let mut body = Vec::new();
    while body.len() < MAX_REFUSAL_BYTES {
        match tokio::time::timeout(BODY_IDLE_TIMEOUT, response.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                let room = MAX_REFUSAL_BYTES - body.len();
                body.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            Ok(Ok(None)) | Ok(Err(_)) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&body).into_owned()
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::{Instant, sleep, timeout};

    use super::*;

    const LIMIT: Duration = Duration::from_secs(30);

    /// A local server that answers one request with `response` and hands back the request.
    async fn server(response: String) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/spire/a", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            while !seen.windows(4).any(|end| end == b"\r\n\r\n") {
                let mut chunk = [0; 1024];
                match socket.read(&mut chunk).await.unwrap() {
                    0 => break,
                    read => seen.extend_from_slice(&chunk[..read]),
                }
            }
            socket.write_all(response.as_bytes()).await.unwrap();
            String::from_utf8_lossy(&seen).into_owned()
        });
        (url, task)
    }

    fn reply(status: &str, headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn fetch(url: String, method: MemberMethod) -> MemberFetch {
        MemberFetch {
            method,
            url,
            headers: vec![("x-test".to_string(), "sent".to_string())],
            raw_headers: Vec::new(),
            body: MemberSend::Empty,
            answer_limit: Some(LIMIT),
            whole_limit: None,
            any_status: false,
            no_redirect: false,
        }
    }

    async fn send(request: MemberFetch) -> MemberAnswer {
        fetch_member(&MEMBERS, request, Arc::new(NoSeal)).await
    }

    #[tokio::test]
    async fn refusal_text_bounded() {
        let chunks = [vec![b'a'; 60_000], vec![b'b'; 10_000]];
        let body = Body::wrap_stream(stream::iter(chunks.map(Ok::<_, io::Error>)));
        let text = refusal_text(Response::from(http::Response::new(body))).await;
        assert_eq!(text.len(), MAX_REFUSAL_BYTES);
    }

    #[tokio::test]
    async fn body_streams_headers() {
        let version = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let headers = format!("x-amz-version-id: {version}\r\n");
        let (url, task) = server(reply("206 Partial Content", &headers, "bytes")).await;
        let MemberAnswer::Body(body) = send(fetch(url, MemberMethod::Get)).await else {
            panic!("a body is answered");
        };
        assert_eq!(body.status, 206);
        assert_eq!(body.version().map(|id| id.to_string()).unwrap(), version);
        let chunks: Vec<_> = body.stream.0.collect().await;
        let bytes: Vec<u8> = (chunks.into_iter())
            .flat_map(|chunk| chunk.unwrap().to_vec())
            .collect();
        assert_eq!(bytes, b"bytes");
        let seen = task.await.unwrap().to_lowercase();
        assert!(seen.starts_with("get /spire/a") && seen.contains("x-test: sent"));
    }

    #[tokio::test]
    async fn head_method_sent() {
        let answer = "HTTP/1.1 200 OK\r\ncontent-length: 4\r\nconnection: close\r\n\r\n";
        let (url, task) = server(answer.to_string()).await;
        let MemberAnswer::Body(body) = send(fetch(url, MemberMethod::Head)).await else {
            panic!("a head is answered");
        };
        assert_eq!(body.header("content-length"), Some("4"));
        assert!(task.await.unwrap().starts_with("HEAD /spire/a"));
    }

    #[tokio::test]
    async fn refusal_names_code() {
        let body = "<Error><Code>AccessDenied</Code><Message>no</Message></Error>";
        let (url, _task) = server(reply("403 Forbidden", "", body)).await;
        let answer = send(fetch(url, MemberMethod::Get)).await;
        let expected = MemberAnswer::Refused {
            status: 403,
            body: body.to_string(),
        };
        assert_eq!(answer, expected);
    }

    #[tokio::test]
    async fn closed_port_silent() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/spire/a", listener.local_addr().unwrap());
        drop(listener);
        let answer = send(fetch(url, MemberMethod::Get)).await;
        assert_eq!(answer, MemberAnswer::Silent);
    }

    #[tokio::test]
    async fn any_status_streams() {
        let (url, _task) = server(reply("404 Not Found", "", "gone")).await;
        let mut request = fetch(url, MemberMethod::Get);
        request.any_status = true;
        let MemberAnswer::Body(body) = send(request).await else {
            panic!("the refusal streams");
        };
        assert_eq!(body.status, 404);
    }

    #[tokio::test]
    async fn body_is_sent() {
        let (url, task) = server(reply("200 OK", "", "")).await;
        let mut request = fetch(url, MemberMethod::Put);
        request
            .headers
            .push(("content-length".to_string(), "4".to_string()));
        request.body = MemberSend::Bytes(bytes::Bytes::from_static(b"data"));
        assert!(matches!(send(request).await, MemberAnswer::Body(_)));
        assert!(task.await.unwrap().starts_with("PUT /spire/a"));
    }

    #[tokio::test]
    async fn raw_headers_sent() {
        let (url, task) = server(reply("200 OK", "", "")).await;
        let mut request = fetch(url, MemberMethod::Patch);
        request.raw_headers = vec![("x-raw".to_string(), b"caf\xe9".to_vec())];
        assert!(matches!(send(request).await, MemberAnswer::Body(_)));
        let seen = task.await.unwrap();
        assert!(seen.starts_with("PATCH /spire/a") && seen.contains("x-raw: caf"));
    }

    #[tokio::test]
    async fn redirect_is_answer() {
        let moved = reply("302 Found", "location: http://127.0.0.1:9/\r\n", "");
        let (url, _task) = server(moved).await;
        let mut request = fetch(url, MemberMethod::Post);
        request.any_status = true;
        request.no_redirect = true;
        let MemberAnswer::Body(body) = send(request).await else {
            panic!("the redirect is answered");
        };
        assert_eq!(body.status, 302);
        assert_eq!(body.header("location"), Some("http://127.0.0.1:9/"));
    }

    #[test]
    fn failures_keep_kind() {
        assert_eq!(failed_answer(true, false), MemberAnswer::Silent);
        assert_eq!(failed_answer(true, true), MemberAnswer::Silent);
        assert_eq!(failed_answer(false, true), MemberAnswer::Late);
        assert_eq!(failed_answer(false, false), MemberAnswer::Lost);
    }

    #[test]
    fn methods_parse_names() {
        assert_eq!(MemberMethod::parse("PATCH"), Some(MemberMethod::Patch));
        assert_eq!(MemberMethod::parse("TRACE"), None);
    }

    #[tokio::test(start_paused = true)]
    async fn silent_member_late() {
        let started = Instant::now();
        let answer = within_limit(Some(LIMIT), &Notify::new(), std::future::pending()).await;
        assert_eq!(answer, MemberAnswer::Late);
        let waited = started.elapsed();
        assert!(waited >= LIMIT && waited < LIMIT + Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn answer_beats_limit() {
        let answer = async {
            sleep(LIMIT - Duration::from_secs(1)).await;
            MemberAnswer::Silent
        };
        assert_eq!(
            within_limit(Some(LIMIT), &Notify::new(), answer).await,
            MemberAnswer::Silent
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_limit_waits() {
        let taken = Notify::new();
        let waiting = within_limit(None, &taken, std::future::pending());
        assert!(timeout(LIMIT * 100, waiting).await.is_err());
    }

    // A large body may take long, as long as the member goes on taking it.
    #[tokio::test(start_paused = true)]
    async fn taken_bytes_count() {
        let (started, taken) = (Instant::now(), Notify::new());
        let step = LIMIT - Duration::from_secs(1);
        let answer = async {
            for _ in 0..3 {
                sleep(step).await;
                taken.notify_one();
            }
            std::future::pending().await
        };
        let answer = within_limit(Some(LIMIT), &taken, answer).await;
        assert_eq!(answer, MemberAnswer::Late);
        assert!(started.elapsed() >= step * 3 + LIMIT);
    }

    // The system still accepts connections and bytes for a member that hangs.
    #[tokio::test]
    async fn hanging_member_late() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/spire/a", listener.local_addr().unwrap());
        let mut request = fetch(url, MemberMethod::Put);
        request.answer_limit = Some(Duration::from_secs(1));
        request.body = MemberSend::Framed {
            stream: BackendStream::once(bytes::Bytes::from_static(b"data")),
            nonce: [0; 16],
            checksum: None,
        };
        struct Signed;
        impl TrailerSeal for Signed {
            fn seal(&self, _: &BodyTrailer, _: &[u8; 16]) -> Option<Vec<u8>> {
                Some(vec![1])
            }
        }
        let answer = fetch_member(&MEMBERS, request, Arc::new(Signed)).await;
        assert_eq!(answer, MemberAnswer::Late);
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_body_fails() {
        let stalled = stream::pending::<Result<bytes::Bytes, io::Error>>();
        let response = Response::from(http::Response::new(Body::wrap_stream(stalled)));
        let mut body = body_stream(response, Duration::from_secs(5));
        let error = body.0.next().await.expect("error item").unwrap_err();
        assert!(error.to_string().contains("stalled"), "{error}");
        assert!(body.0.next().await.is_none());
    }
}
