//! Admits downloads against rate limits and streams bodies under idle limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::ValidatedBearer;
use crate::rate_limit::{LocalKey, LocalPermit};
use crate::server::state::ServerState;
use aruna_core::download_slots::SlotPermit;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::backend_import::TokenGrant;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_core::user::id::UserId;
use aruna_ops_data::transfer::archive::SelectionEntry;
use axum::body::Body;
use axum::http::HeaderMap;
use axum::http::header::RANGE;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::StreamExt;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::mpsc;

const CHANNEL_SIZE: usize = 1;
const IDLE_LIMIT: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionError {
    Total,
    User,
}

pub struct DownloadPermit {
    total: SlotPermit,
    user: Option<LocalPermit>,
}

pub fn admit(state: &ServerState, key: LocalKey) -> Result<DownloadPermit, AdmissionError> {
    let total = state.try_acquire_download().ok_or(AdmissionError::Total)?;
    let user = match state.rate_limits().try_acquire_local(key) {
        Some(permit) => Some(permit),
        None => {
            drop(total);
            return Err(AdmissionError::User);
        }
    };
    Ok(DownloadPermit { total, user })
}

pub fn body(source: BackendStream<Result<Bytes, StreamError>>, permit: DownloadPermit) -> Body {
    let (sender, receiver) = mpsc::channel(CHANNEL_SIZE);
    tokio::spawn(pump(source, sender, permit));
    Body::from_stream(futures_util::stream::unfold(
        receiver,
        |mut receiver| async move { receiver.recv().await.map(|item| (item, receiver)) },
    ))
}

/// A body without a lifetime bound, for archives that take as long as their selection. Only a
/// client that stops reading for the idle limit stalls it; then, or on any other cut, the body
/// ends with an error, never with a clean end a client could take for a complete archive.
pub fn archive_body(
    source: BackendStream<Result<Bytes, StreamError>>,
    permit: DownloadPermit,
) -> Body {
    let (sender, receiver) = mpsc::channel(CHANNEL_SIZE);
    let finished = Arc::new(AtomicBool::new(false));
    tokio::spawn(archive_pump(source, sender, permit, finished.clone()));
    Body::from_stream(futures_util::stream::unfold(
        Some(receiver),
        move |receiver| {
            let finished = finished.clone();
            async move {
                let mut receiver = receiver?;
                match receiver.recv().await {
                    Some(item) => Some((item, Some(receiver))),
                    None if finished.load(Ordering::Acquire) => None,
                    None => Some((Err(StreamError(Box::new(cut()))), None)),
                }
            }
        },
    ))
}

fn cut() -> std::io::Error {
    std::io::Error::other("the archive download was cut before its end")
}

async fn archive_pump(
    mut source: BackendStream<Result<Bytes, StreamError>>,
    sender: mpsc::Sender<Result<Bytes, StreamError>>,
    permit: DownloadPermit,
    finished: Arc<AtomicBool>,
) {
    let _permit = permit;
    loop {
        // Waiting for the source is the archive's own work, so only a pending send counts; a
        // client that leaves meanwhile drops the source at once.
        let item = tokio::select! {
            _ = sender.closed() => return,
            item = source.next() => item,
        };
        let Some(item) = item else {
            break;
        };
        let failed = item.is_err();
        match tokio::time::timeout(IDLE_LIMIT, sender.send(item)).await {
            Ok(Ok(())) if !failed => {}
            _ => return,
        }
    }
    finished.store(true, Ordering::Release);
}

async fn pump(
    mut source: BackendStream<Result<Bytes, StreamError>>,
    sender: mpsc::Sender<Result<Bytes, StreamError>>,
    permit: DownloadPermit,
) {
    let DownloadPermit { total, user } = permit;
    let _total = total;
    let _user = user;
    let idle = tokio::time::sleep(IDLE_LIMIT);
    tokio::pin!(idle);

    loop {
        let item = tokio::select! {
            _ = sender.closed() => break,
            _ = &mut idle => {
                let err = std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "download stream timed out waiting for data",
                );
                let _ = sender.try_send(Err(StreamError(Box::new(err))));
                break;
            }
            item = source.next() => item,
        };
        let Some(item) = item else {
            break;
        };
        let failed = item.is_err();
        let send = sender.send(item);
        tokio::pin!(send);
        let sent = tokio::select! {
            _ = &mut idle => false,
            result = &mut send => result.is_ok(),
        };
        if !sent {
            break;
        }
        idle.as_mut()
            .reset(tokio::time::Instant::now() + IDLE_LIMIT);
        if failed {
            break;
        }
    }
}

/// Seconds an archive link works at most.
pub const LINK_SECS: u64 = 60;

/// What an unredeemed link runs as. The bearer stays in memory for relayed listings and is
/// never stored or logged, so this has no `Debug`.
pub struct PendingLink {
    pub auth: AuthContext,
    pub grant: TokenGrant,
    pub bearer: ValidatedBearer,
    pub entries: Vec<SelectionEntry>,
    /// Unix seconds; set when the link is created.
    pub expires_at: u64,
}

/// The unredeemed archive links of this node, at most one per user.
#[derive(Default)]
pub struct ArchiveLinks {
    table: Mutex<LinkTable>,
}

// Shows only the number of links, never a ticket or token.
impl std::fmt::Debug for ArchiveLinks {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let links = self.table().tickets.len();
        formatter
            .debug_struct("ArchiveLinks")
            .field("links", &links)
            .finish()
    }
}

#[derive(Default)]
struct LinkTable {
    tickets: HashMap<[u8; 32], PendingLink>,
    users: HashMap<UserId, [u8; 32]>,
}

impl LinkTable {
    fn prune(&mut self, now: u64) {
        self.tickets.retain(|_, link| link.expires_at > now);
        let tickets = &self.tickets;
        self.users.retain(|_, ticket| tickets.contains_key(ticket));
    }
}

/// Tickets are kept by digest, so the table never holds one that could be replayed.
fn ticket_digest(ticket: &str) -> [u8; 32] {
    blake3::hash(ticket.as_bytes()).into()
}

impl ArchiveLinks {
    fn table(&self) -> std::sync::MutexGuard<'_, LinkTable> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `link` as its user's only link and returns its ticket and expiry; `now` is Unix
    /// seconds.
    pub fn create(&self, mut link: PendingLink, now: u64) -> (String, u64) {
        let ticket = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
        link.expires_at = (now + LINK_SECS).min(link.grant.expires_at_secs);
        let expires_at = link.expires_at;
        let user_id = link.auth.user_id;
        let digest = ticket_digest(&ticket);
        let mut table = self.table();
        table.prune(now);
        if let Some(older) = table.users.insert(user_id, digest) {
            table.tickets.remove(&older);
        }
        table.tickets.insert(digest, link);
        (ticket, expires_at)
    }

    /// The user an unexpired ticket belongs to, without using it.
    pub fn creator(&self, ticket: &str, now: u64) -> Option<UserId> {
        let mut table = self.table();
        table.prune(now);
        let link = table.tickets.get(&ticket_digest(ticket))?;
        Some(link.auth.user_id)
    }

    /// Uses an unexpired ticket once.
    pub fn redeem(&self, ticket: &str, now: u64) -> Option<PendingLink> {
        let mut table = self.table();
        table.prune(now);
        let link = table.tickets.remove(&ticket_digest(ticket))?;
        table.users.remove(&link.auth.user_id);
        Some(link)
    }
}

/// The byte range a `Range` header asks for; `Err` for one this API does not serve.
#[expect(
    clippy::result_unit_err,
    reason = "each caller answers a refused range in its own way"
)]
pub fn range_request(headers: &HeaderMap) -> Result<Option<ObjectRangeRequest>, ()> {
    let Some(value) = headers.get(RANGE) else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| ())?;
    let range = value.strip_prefix("bytes=").ok_or(())?;
    if range.contains(',') {
        return Err(());
    }
    let (start, end) = range.split_once('-').ok_or(())?;
    match (start, end) {
        ("", "") => Err(()),
        ("", end) => end
            .parse::<u64>()
            .map(|length| Some(ObjectRangeRequest::Suffix { length }))
            .map_err(|_| ()),
        (start, "") => start
            .parse::<u64>()
            .map(|start| Some(ObjectRangeRequest::Start { start }))
            .map_err(|_| ()),
        (start, end) => {
            let start = start.parse::<u64>().map_err(|_| ())?;
            let end = end.parse::<u64>().map_err(|_| ())?;
            Ok(Some(ObjectRangeRequest::StartEnd { start, end }))
        }
    }
}

/// Unix seconds as an RFC 3339 timestamp, as share and archive links show their times.
pub fn rfc3339(secs: u64) -> String {
    DateTime::<Utc>::from_timestamp(secs as i64, 0)
        .unwrap_or_default()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

#[cfg(test)]
mod tests {
    use super::{CHANNEL_SIZE, DownloadPermit, IDLE_LIMIT, archive_body, body};
    use aruna_core::download_slots::DownloadGauge;
    use aruna_core::stream::BackendStream;
    use axum::body::to_bytes;
    use bytes::Bytes;
    use futures_util::{StreamExt, stream};

    #[tokio::test(start_paused = true)]
    async fn releases_on_stall() {
        let gauge = DownloadGauge::new(1);
        let permit = gauge.try_acquire().expect("permit");
        let source = BackendStream::new(stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"one")),
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"two")),
        ]));
        let _body = body(
            source,
            DownloadPermit {
                total: permit,
                user: None,
            },
        );
        tokio::task::yield_now().await;
        assert_eq!(gauge.snapshot().active, 1);
        tokio::time::advance(IDLE_LIMIT).await;
        tokio::task::yield_now().await;
        assert_eq!(gauge.snapshot().active, 0);
        assert_eq!(CHANNEL_SIZE, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn forwards_stream_error() {
        let gauge = DownloadGauge::new(1);
        let permit = gauge.try_acquire().expect("permit");
        let source = BackendStream::new(stream::iter(vec![Err::<Bytes, _>(
            std::io::Error::other("source failed"),
        )]));
        let result = to_bytes(
            body(
                source,
                DownloadPermit {
                    total: permit,
                    user: None,
                },
            ),
            1024,
        )
        .await;
        tokio::task::yield_now().await;
        assert!(result.is_err());
        assert_eq!(gauge.snapshot().active, 0);
    }

    fn permit(gauge: &DownloadGauge) -> DownloadPermit {
        DownloadPermit {
            total: gauge.try_acquire().expect("permit"),
            user: None,
        }
    }

    // A client that keeps reading gets a whole file however long that takes.
    #[tokio::test(start_paused = true)]
    async fn long_download_finishes() {
        let gauge = DownloadGauge::new(1);
        let chunks = stream::iter(0..400).then(|_| async {
            tokio::time::sleep(IDLE_LIMIT / 2).await;
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"x"))
        });
        let started = tokio::time::Instant::now();
        let bytes = to_bytes(body(BackendStream::new(chunks), permit(&gauge)), 1024)
            .await
            .expect("no limit cuts a transfer that goes on");
        assert_eq!(bytes.len(), 400);
        assert!(started.elapsed() > std::time::Duration::from_secs(60 * 60));
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_archive_errors() {
        let gauge = DownloadGauge::new(1);
        let source = BackendStream::new(stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"one")),
            Ok(Bytes::from_static(b"two")),
            Ok(Bytes::from_static(b"three")),
        ]));
        let archive = archive_body(source, permit(&gauge));
        // Nobody reads, so the pump waits on a full channel until the idle limit cuts it.
        tokio::task::yield_now().await;
        tokio::time::advance(IDLE_LIMIT).await;
        tokio::task::yield_now().await;
        assert_eq!(gauge.snapshot().active, 0);
        assert!(
            to_bytes(archive, 1024).await.is_err(),
            "a cut is never a clean end"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn slow_archive_continues() {
        let gauge = DownloadGauge::new(1);
        let late = stream::once(async {
            tokio::time::sleep(IDLE_LIMIT * 3).await;
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"late"))
        });
        let source = BackendStream::new(late);
        let archive = archive_body(source, permit(&gauge));
        let bytes = to_bytes(archive, 1024)
            .await
            .expect("a slow source is no stall");
        assert_eq!(bytes, Bytes::from_static(b"late"));
        tokio::task::yield_now().await;
        assert_eq!(gauge.snapshot().active, 0);
    }

    /// Signals when the stream that owns it is dropped.
    struct Dropped(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_archive_cancels() {
        let gauge = DownloadGauge::new(1);
        let (signal, dropped) = tokio::sync::oneshot::channel();
        let guard = Dropped(Some(signal));
        let waiting = stream::pending::<Result<Bytes, std::io::Error>>().map(move |item| {
            let _owned = &guard;
            item
        });
        let archive = archive_body(BackendStream::new(waiting), permit(&gauge));
        drop(archive);
        let released = tokio::time::timeout(IDLE_LIMIT, dropped).await;
        assert!(
            released.is_ok(),
            "a dropped body drops a source that is still waiting"
        );
        assert_eq!(gauge.snapshot().active, 0);
    }
}
