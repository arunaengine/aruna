//! Local loopback TCP to authenticated HTTPS WebSocket bridge for Aruna SMB 3.1.1 shares.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use reqwest::Method;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Bytes;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, USER_AGENT};
use tokio_tungstenite::tungstenite::protocol::{Message, WebSocketConfig};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use url::Url;

use crate::client::{Api, api_base, check};
use crate::error::CliError;

/// Relative path of the SMB WebSocket tunnel endpoint beneath `/api/v1/`.
pub const TUNNEL_PATH: &str = "data/vfs/smb/tunnel";
/// Chunk size read from each local loopback SMB socket into binary WebSocket messages.
const READ_CHUNK: usize = 64 * 1024;
/// Maximum WebSocket frame/message size matching the server's 16 MiB + framing allowance.
const MAX_FRAME: usize = 16 * 1024 * 1024 + 64 * 1024;
/// Upper bound for best-effort WebSocket close-frame flush and TCP half-close on teardown.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

/// Configuration for a local loopback SMB WebSocket tunnel.
#[derive(Clone, Debug)]
pub struct TunnelConfig {
    /// Node REST API origin or `/api/v1/` base URL (`http://` or `https://`).
    pub api_base: String,
    /// Bearer token for authenticating the WebSocket upgrade to the node.
    pub bearer_token: String,
    /// Loopback TCP port on `127.0.0.1` (`0` picks an ephemeral port).
    pub bind_port: u16,
    /// Enforce read-only access server-side on every share opened over this tunnel.
    pub read_only: bool,
}

/// Running local loopback SMB tunnel bound to `127.0.0.1`.
pub struct TunnelHandle {
    local_addr: SocketAddr,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
}

impl TunnelHandle {
    /// Loopback socket address accepting local OS SMB client connections.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Cancellation token that drains the listener and active bridged connections.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Stops accepting new local connections and waits for active bridges to drain.
    pub async fn stop(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

/// Validates a node API base URL before sending authenticated mount requests: requires `https://`
/// for remote hosts and restricts plain `http://` strictly to loopback development endpoints.
pub fn validate_mount_url(raw_api_base: &str) -> Result<Url, CliError> {
    let url = api_base(raw_api_base)?;
    match url.scheme() {
        "https" => Ok(url),
        "http" if is_loopback_host(url.host()) => Ok(url),
        "http" => Err(CliError::usage(format!(
            "refusing cleartext HTTP mount endpoint {raw_api_base}; use https:// (plain http:// is allowed only for loopback development endpoints)"
        ))),
        other => Err(CliError::usage(format!(
            "unsupported API scheme {other}; expected https"
        ))),
    }
}

fn is_loopback_host(host: Option<url::Host<&str>>) -> bool {
    match host {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(name)) => name.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

/// Builds the authenticated `ws://` or `wss://` endpoint URL from an Aruna API base.
pub fn tunnel_url(raw_api_base: &str, read_only: bool) -> Result<Url, CliError> {
    let mut url = validate_mount_url(raw_api_base)?
        .join(TUNNEL_PATH)
        .map_err(|error| CliError::usage(format!("invalid tunnel URL: {error}")))?;
    let scheme = match url.scheme() {
        "https" => "wss",
        "http" => "ws",
        other => {
            return Err(CliError::usage(format!(
                "unsupported API scheme {other}; expected https"
            )));
        }
    };
    url.set_scheme(scheme)
        .map_err(|()| CliError::usage("failed to switch API URL to WebSocket scheme"))?;
    if read_only {
        url.query_pairs_mut().append_pair("read_only", "true");
    }
    Ok(url)
}

/// Verifies that the target node has the SMB WebSocket tunnel enabled and accepts our token.
pub async fn probe_tunnel(api: &Api) -> Result<(), CliError> {
    let response = api.request(Method::HEAD, TUNNEL_PATH)?.send().await?;
    if matches!(response.status().as_u16(), 404 | 501 | 503) {
        return Err(CliError::routing(
            "this node does not have the SMB WebSocket tunnel enabled; set ARUNA_VFS_SMB_TUNNEL=enabled on the node",
        ));
    }
    check(response).await?;
    Ok(())
}

/// Binds `127.0.0.1:<bind_port>` and bridges every accepted SMB connection over WebSocket.
pub async fn start_tunnel(config: TunnelConfig) -> Result<TunnelHandle, CliError> {
    if config.bearer_token.trim().is_empty() {
        return Err(CliError::NotSignedIn);
    }
    refreshing_tunnel(
        &config.api_base,
        config.bind_port,
        config.read_only,
        move || Ok(config.bearer_token.clone()),
    )
    .await
}

pub(crate) async fn refreshing_tunnel(
    base: &str,
    port: u16,
    read_only: bool,
    load_token: impl Fn() -> Result<String, CliError> + Send + Sync + 'static,
) -> Result<TunnelHandle, CliError> {
    let ws_url = tunnel_url(base, read_only)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let local_addr = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let task_shutdown = shutdown.clone();
    let load_token = std::sync::Arc::new(load_token);

    let task = tokio::spawn(async move {
        let connections = TaskTracker::new();
        loop {
            let accepted = tokio::select! {
                _ = task_shutdown.cancelled() => break,
                result = listener.accept() => result,
            };
            let (socket, _) = match accepted {
                Ok(pair) => pair,
                Err(error) => {
                    eprintln!("warning: SMB tunnel accept failed: {error}");
                    continue;
                }
            };
            let _ = socket.set_nodelay(true);
            let url = ws_url.clone();
            let load_token = load_token.clone();
            let connection_stop = task_shutdown.clone();
            connections.spawn(async move {
                let bearer = tokio::select! {
                    _ = connection_stop.cancelled() => return,
                    result = tokio::task::spawn_blocking(move || load_token()) => match result {
                        Ok(Ok(token)) => token,
                        _ => {
                            eprintln!("warning: cannot load SMB tunnel bearer token; sign in again");
                            return;
                        }
                    }
                };
                if let Err(error) = bridge_stream(socket, &url, &bearer, connection_stop).await {
                    eprintln!("warning: SMB tunnel connection ended: {error}");
                }
            });
        }
        connections.close();
        connections.wait().await;
    });

    Ok(TunnelHandle {
        local_addr,
        shutdown,
        task,
    })
}

/// Connects one local loopback TCP stream to a fresh authenticated WebSocket tunnel session.
async fn bridge_stream(
    socket: TcpStream,
    ws_url: &Url,
    bearer_token: &str,
    shutdown: CancellationToken,
) -> Result<(), String> {
    let mut request = ws_url
        .as_str()
        .into_client_request()
        .map_err(|error| format!("invalid tunnel request: {error}"))?;
    let auth = HeaderValue::from_str(&format!("Bearer {bearer_token}"))
        .map_err(|error| format!("invalid bearer token header: {error}"))?;
    request.headers_mut().insert(AUTHORIZATION, auth);
    request.headers_mut().insert(
        USER_AGENT,
        HeaderValue::from_static(concat!("aruna-cli/", env!("CARGO_PKG_VERSION"))),
    );

    let mut ws_config = WebSocketConfig::default();
    ws_config.max_message_size = Some(MAX_FRAME);
    ws_config.max_frame_size = Some(MAX_FRAME);

    let (ws_stream, _) = tokio::select! {
        _ = shutdown.cancelled() => return Ok(()),
        result = connect_async_with_config(request, Some(ws_config), true) => {
            result.map_err(|error| format!("WebSocket connect failed: {error}"))?
        }
    };

    let (mut ws_sink, mut ws_source) = ws_stream.split();
    let (mut tcp_read, mut tcp_write) = socket.into_split();
    let conn_cancel = shutdown.child_token();

    let to_ws = async {
        let mut buffer = vec![0u8; READ_CHUNK];
        let result = loop {
            let read = tokio::select! {
                _ = conn_cancel.cancelled() => {
                    if shutdown.is_cancelled() {
                        let _ = tokio::time::timeout(CLOSE_TIMEOUT, async {
                            let _ = ws_sink.send(Message::Close(None)).await;
                            let _ = ws_sink.flush().await;
                        })
                        .await;
                    }
                    break Ok::<(), String>(());
                }
                result = tcp_read.read(&mut buffer) => match result {
                    Ok(0) => {
                        let closed = tokio::time::timeout(CLOSE_TIMEOUT, async {
                            ws_sink.send(Message::Close(None)).await?;
                            ws_sink.flush().await
                        })
                        .await;
                        if !matches!(closed, Ok(Ok(()))) {
                            conn_cancel.cancel();
                        }
                        break Ok(());
                    }
                    Ok(count) => count,
                    Err(error) => break Err(format!("local SMB read failed: {error}")),
                },
            };
            let sent = tokio::select! {
                _ = conn_cancel.cancelled() => break Ok(()),
                result = ws_sink.send(Message::Binary(Bytes::copy_from_slice(&buffer[..read]))) => {
                    result
                }
            };
            if let Err(error) = sent {
                break Err(format!("tunnel write failed: {error}"));
            }
        };
        if result.is_err() {
            conn_cancel.cancel();
        }
        result
    };

    let from_ws = async {
        let result = loop {
            let message = tokio::select! {
                _ = conn_cancel.cancelled() => break Ok::<(), String>(()),
                next = ws_source.next() => match next {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => break Err(format!("tunnel read failed: {error}")),
                    None => break Ok(()),
                },
            };
            match message {
                Message::Binary(data) => {
                    let written = tokio::select! {
                        _ = conn_cancel.cancelled() => break Ok(()),
                        result = tcp_write.write_all(&data) => result,
                    };
                    if let Err(error) = written {
                        break Err(format!("local SMB write failed: {error}"));
                    }
                }
                Message::Close(_) => break Ok(()),
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                Message::Text(_) => {
                    break Err("node sent unexpected text frame on SMB tunnel".to_string());
                }
            }
        };
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, tcp_write.shutdown()).await;
        conn_cancel.cancel();
        result
    };

    let (up, down) = tokio::join!(to_ws, from_ws);
    up.and(down)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_ws_url() {
        assert_eq!(
            tunnel_url("https://node.example", false).unwrap().as_str(),
            "wss://node.example/api/v1/data/vfs/smb/tunnel"
        );
        assert_eq!(
            tunnel_url("https://node.example/api/v1/", true)
                .unwrap()
                .as_str(),
            "wss://node.example/api/v1/data/vfs/smb/tunnel?read_only=true"
        );
        assert_eq!(
            tunnel_url("http://127.0.0.1:8080/sub", false)
                .unwrap()
                .as_str(),
            "ws://127.0.0.1:8080/sub/api/v1/data/vfs/smb/tunnel"
        );
        assert_eq!(
            tunnel_url("http://localhost:8080", false).unwrap().as_str(),
            "ws://localhost:8080/api/v1/data/vfs/smb/tunnel"
        );
        assert_eq!(
            tunnel_url("http://[::1]:8080", false).unwrap().as_str(),
            "ws://[::1]:8080/api/v1/data/vfs/smb/tunnel"
        );
        assert!(tunnel_url("http://node.example", false).is_err());
        assert!(tunnel_url("http://10.0.0.5:8080", false).is_err());
        assert!(tunnel_url("http://0.0.0.0:8080", false).is_err());
        assert!(tunnel_url("ftp://node.example", false).is_err());
    }

    #[tokio::test]
    async fn reloads_reconnect_token() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio_tungstenite::tungstenite::handshake::server::{
            Callback, ErrorResponse, Request, Response,
        };

        struct ExpectedBearer(&'static str);
        impl Callback for ExpectedBearer {
            fn on_request(
                self,
                request: &Request,
                response: Response,
            ) -> Result<Response, ErrorResponse> {
                assert_eq!(request.headers()[AUTHORIZATION], self.0);
                Ok(response)
            }
        }

        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let generation = AtomicUsize::new(0);
        let tunnel = refreshing_tunnel(&base, 0, false, move || {
            Ok(generation.fetch_add(1, Ordering::SeqCst).to_string())
        })
        .await
        .unwrap();
        for expected in ["Bearer 0", "Bearer 1"] {
            let _client = TcpStream::connect(tunnel.local_addr()).await.unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let _ws = tokio_tungstenite::accept_hdr_async(socket, ExpectedBearer(expected))
                .await
                .unwrap();
        }
        tunnel.stop().await;
    }

    #[tokio::test]
    async fn closes_local_socket() {
        let ws_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = ws_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _ = ws.next().await;
            // Send an unexpected text frame to trigger a terminal receive error on the tunnel.
            let _ = ws.send(Message::Text("bad".into())).await;
        });

        let local_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let local_addr = local_listener.local_addr().unwrap();
        let client_connect = TcpStream::connect(local_addr);
        let (server_side, client_res) = tokio::join!(local_listener.accept(), client_connect);
        let (bridge_socket, _) = server_side.unwrap();
        let mut client_socket = client_res.unwrap();

        let ws_url = Url::parse(&format!("ws://{ws_addr}/api/v1/data/vfs/smb/tunnel")).unwrap();
        let shutdown = CancellationToken::new();
        let bridge =
            tokio::spawn(
                async move { bridge_stream(bridge_socket, &ws_url, "tok", shutdown).await },
            );

        // Client writes a request and waits for a response; when the WebSocket errors, both
        // pumps must exit promptly and close the local TCP socket instead of hanging.
        client_socket.write_all(b"ping").await.unwrap();
        let mut reply = [0u8; 16];
        let read = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            client_socket.read(&mut reply),
        )
        .await
        .expect("local SMB client should see socket EOF instead of hanging")
        .unwrap();
        assert_eq!(read, 0);

        let result = tokio::time::timeout(std::time::Duration::from_secs(5), bridge)
            .await
            .expect("bridge task should terminate promptly")
            .unwrap();
        assert!(result.is_err());
        let _ = server.await;
    }

    #[tokio::test]
    async fn cancels_stalled_handshake() {
        let stalled = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let stalled_addr = stalled.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
        let hold = tokio::spawn(async move {
            let (_stream, _) = stalled.accept().await.unwrap();
            let _ = accepted_tx.send(());
            std::future::pending::<()>().await;
        });

        let local_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let local_addr = local_listener.local_addr().unwrap();
        let (server_side, _client) =
            tokio::join!(local_listener.accept(), TcpStream::connect(local_addr));
        let (bridge_socket, _) = server_side.unwrap();

        let ws_url =
            Url::parse(&format!("ws://{stalled_addr}/api/v1/data/vfs/smb/tunnel")).unwrap();
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let bridge =
            tokio::spawn(async move { bridge_stream(bridge_socket, &ws_url, "tok", stop).await });

        accepted_rx.await.unwrap();
        shutdown.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), bridge)
            .await
            .expect("stalled WebSocket handshake should abort on shutdown")
            .unwrap();
        assert!(result.is_ok());
        hold.abort();
    }
}
