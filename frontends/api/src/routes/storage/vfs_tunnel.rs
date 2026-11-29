//! Authenticated WebSocket tunnel forwarding binary SMB 3.1.1 streams over HTTPS.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::UnrestrictedAuth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::forwarded::client_ip;
use crate::server::state::ServerState;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Extension, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::debug;
use utoipa_axum::{router::OpenApiRouter, routes};

/// Duplex pipe capacity between the WebSocket bridge and the SMB connection task.
const PIPE_BYTES: usize = 256 * 1024;
/// Upper bound on one WebSocket frame/message; exceeds SMB's 8 MiB max transfer plus headers.
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Read chunk size pumped from the SMB stream into outbound binary WebSocket frames.
const READ_CHUNK_BYTES: usize = 64 * 1024;
/// RFC 6455 close code for an unexpected text frame on a binary-only tunnel.
const CLOSE_UNSUPPORTED: u16 = 1003;

/// Refusal of a tunneled SMB stream before the WebSocket upgrade completes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SmbTunnelError {
    Limit,
    Stopped,
}

/// Query options for opening an SMB WebSocket tunnel.
#[derive(Clone, Copy, Debug, Default, Deserialize, utoipa::IntoParams)]
pub struct TunnelQuery {
    /// Enforce read-only access on every share opened over this tunnel.
    #[serde(default)]
    pub read_only: bool,
}

/// Accepts one upgraded byte stream into the node's embedded SMB server.
pub trait SmbTunnel: Send + Sync + std::fmt::Debug {
    fn try_serve(
        &self,
        stream: DuplexStream,
        peer: IpAddr,
        read_only: bool,
    ) -> Result<JoinHandle<()>, SmbTunnelError>;
}

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(open_tunnel, probe_tunnel))
}

#[utoipa::path(head, path = "/data/vfs/smb/tunnel", tag = "data/vfs",
    summary = "Check whether the SMB WebSocket tunnel is enabled",
    description = "Returns 204 when the node accepts authenticated SMB WebSocket tunnels, or 503 when disabled.\n\n**Authentication**: realm bearer token without path restrictions.",
    responses(
        (status = 204, description = "SMB tunnel is enabled"),
        (status = 401, body = ErrorResponse, description = "Bearer token required"),
        (status = 403, body = ErrorResponse, description = "Restricted tokens cannot open a VFS tunnel"),
        (status = 503, body = ErrorResponse, description = "SMB tunnel is not enabled on this node")),
    security(("bearer_auth" = [])))]
pub async fn probe_tunnel(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(_auth): UnrestrictedAuth,
) -> ServerResult<StatusCode> {
    if state.smb_tunnel().is_none() {
        return Err(ServerError::ServiceUnavailableReason(
            "SMB WebSocket tunnel is not enabled on this node".to_string(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(get, path = "/data/vfs/smb/tunnel", tag = "data/vfs",
    summary = "Open an SMB 3.1.1 stream over WebSocket",
    description = "Upgrades an authenticated HTTPS request to a binary WebSocket bridged directly into this node's embedded SMB 3.1.1 server.\n\n**Authentication**: realm bearer token without path restrictions.",
    params(TunnelQuery),
    responses(
        (status = 101, description = "Switched to binary SMB WebSocket stream"),
        (status = 401, body = ErrorResponse, description = "Bearer token required"),
        (status = 403, body = ErrorResponse, description = "Restricted tokens cannot open a VFS tunnel"),
        (status = 429, body = ErrorResponse, description = "Peer reached the SMB connection limit or request rate exceeded",
            headers(("Retry-After" = String, description = "Seconds to wait before retrying when rate limited"))),
        (status = 503, body = ErrorResponse, description = "SMB tunnel is disabled or shutting down")),
    security(("bearer_auth" = [])))]
pub async fn open_tunnel(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(_auth): UnrestrictedAuth,
    Query(query): Query<TunnelQuery>,
    connect: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> ServerResult<impl IntoResponse> {
    let Some(tunnel) = state.smb_tunnel().cloned() else {
        return Err(ServerError::ServiceUnavailableReason(
            "SMB WebSocket tunnel is not enabled on this node".to_string(),
        ));
    };
    let peer = connect
        .map(|Extension(info)| info.0.ip())
        .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    let ip = client_ip(state.trusted_proxies(), peer, &headers);
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let smb_task =
        tunnel
            .try_serve(server_io, ip, query.read_only)
            .map_err(|error| match error {
                SmbTunnelError::Limit => ServerError::Refused(
                    StatusCode::TOO_MANY_REQUESTS,
                    "smb_connection_limit",
                    "peer reached the SMB connection limit".to_string(),
                ),
                SmbTunnelError::Stopped => {
                    ServerError::ServiceUnavailableReason("SMB tunnel is shutting down".to_string())
                }
            })?;
    let shutdown = state.shutdown_token();
    Ok(ws
        .max_message_size(MAX_FRAME_BYTES)
        .max_frame_size(MAX_FRAME_BYTES)
        .on_upgrade(move |socket| bridge_socket(socket, client_io, smb_task, shutdown)))
}

/// Pumps binary WebSocket frames to and from the SMB stream until either side closes or shuts down.
async fn bridge_socket(
    socket: WebSocket,
    stream: DuplexStream,
    smb_task: JoinHandle<()>,
    shutdown: CancellationToken,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (mut smb_rx, mut smb_tx) = tokio::io::split(stream);
    let close_frame = {
        let outbound = async {
            let mut buf = vec![0u8; READ_CHUNK_BYTES];
            loop {
                match smb_rx.read(&mut buf).await {
                    Ok(0) => {
                        let _ = ws_tx.send(Message::Close(None)).await;
                        break;
                    }
                    Ok(read) => {
                        if ws_tx
                            .send(Message::Binary(buf[..read].to_vec().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(error) => {
                        debug!(%error, "SMB tunnel read ended");
                        break;
                    }
                }
            }
        };
        let inbound = async {
            while let Some(frame) = ws_rx.next().await {
                match frame {
                    Ok(Message::Binary(data)) => {
                        if smb_tx.write_all(&data).await.is_err() {
                            break;
                        }
                    }
                    Ok(Message::Close(_)) => break,
                    Ok(Message::Ping(_) | Message::Pong(_)) => {}
                    Ok(Message::Text(_)) => {
                        debug!("closing SMB tunnel after unexpected text frame");
                        let _ = smb_tx.shutdown().await;
                        return Some(CloseFrame {
                            code: CLOSE_UNSUPPORTED,
                            reason: "binary SMB frames only".into(),
                        });
                    }
                    Err(error) => {
                        debug!(%error, "SMB tunnel WebSocket receive ended");
                        break;
                    }
                }
            }
            let _ = smb_tx.shutdown().await;
            None
        };
        tokio::select! {
            _ = shutdown.cancelled() => None,
            _ = outbound => None,
            close = inbound => close,
        }
    };
    if let Some(frame) = close_frame {
        let _ = ws_tx.send(Message::Close(Some(frame))).await;
    }
    drop(smb_tx);
    drop(smb_rx);
    let _ = smb_task.await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::rest_router;
    use aruna_core::structs::identity::auth::NodeCapabilities;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_runner::driver::DriverContext;
    use aruna_runner::jobs::runtime::JobsRuntime;
    use aruna_storage::storage::memory::MemoryStorage;
    use axum::body::Body;
    use axum::http::Request;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    #[derive(Debug)]
    struct StubTunnel {
        limit: usize,
        calls: AtomicUsize,
    }

    impl SmbTunnel for StubTunnel {
        fn try_serve(
            &self,
            mut stream: DuplexStream,
            _peer: IpAddr,
            _read_only: bool,
        ) -> Result<JoinHandle<()>, SmbTunnelError> {
            let count = self.calls.fetch_add(1, Ordering::SeqCst);
            if count >= self.limit {
                return Err(SmbTunnelError::Limit);
            }
            Ok(tokio::spawn(async move {
                let mut buf = [0u8; 64];
                while let Ok(read) = stream.read(&mut buf).await {
                    if read == 0 || stream.write_all(&buf[..read]).await.is_err() {
                        break;
                    }
                }
            }))
        }
    }

    async fn test_state(tunnel: Option<Arc<dyn SmbTunnel>>) -> Arc<ServerState> {
        let storage = MemoryStorage::open();
        let driver = Arc::new(DriverContext::storage_only(storage));
        let realm = RealmId::from_bytes([1u8; 32]);
        let node = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
        let mut state = ServerState::new(
            driver,
            realm,
            node,
            NodeCapabilities::User {
                realm_verifying_key: [0u8; 113],
            },
            false,
            None,
            JobsRuntime::new_paused(),
        )
        .await;
        if let Some(tunnel) = tunnel {
            state = state.with_smb_tunnel(tunnel);
        }
        Arc::new(state)
    }

    #[tokio::test]
    async fn tunnel_requires_auth() {
        let state = test_state(Some(Arc::new(StubTunnel {
            limit: 4,
            calls: AtomicUsize::new(0),
        })))
        .await;
        let app = rest_router(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/data/vfs/smb/tunnel")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}
