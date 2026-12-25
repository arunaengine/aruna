//! The SMB server: TCP accept with per-peer slots, one task per connection with framing,
//! decryption, compound and async request handling, and a drainable server handle.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use aruna_admission::{RateLimits, enable_keepalive};
use aruna_core::metrics::{NodeMetrics, SmbMetrics};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, info, warn};

use crate::backend::{BackendError, Revocation, SmbBackend};
use crate::crypto::{self, unseal};
use crate::dispatch::{Context, Element, Reply};
use crate::metrics::{RequestTimer, record_session};
use crate::ntlm::MicPolicy;
use crate::session::{ConnectionState, Session, Stage, Waiting};
use crate::status;
use crate::wire::{
    self, Command, FLAG_ASYNC, FLAG_RELATED, FLAG_RESPONSE, HEADER_SIZE, Header, LEGACY_ID,
    TRANSFORM_ID, TRANSPORT_LIMIT, TransformHeader,
};

/// Responses queued for the socket writer of one connection.
const OUTGOING_DEPTH: usize = 64;
/// Slack above the largest READ, WRITE or transaction for headers and the transform.
const FRAME_SLACK: usize = 64 * 1024;
/// The largest frame before a connection's first login. Only NEGOTIATE and SESSION_SETUP come
/// first, and a security buffer holds at most 65,535 bytes, so this leaves clear headroom.
pub(crate) const PRELOGIN_FRAME: usize = 128 * 1024;
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// One client connection and everything it owns.
pub(crate) struct Connection<B> {
    pub backend: Arc<B>,
    pub shared: Arc<Shared<B>>,
    pub peer: IpAddr,
    pub force_read_only: bool,
    pub state: Mutex<ConnectionState>,
    /// Set at the first login; until then the frame reader takes only PRELOGIN_FRAME bytes.
    pub logged_in: Arc<AtomicBool>,
    outgoing: mpsc::Sender<Vec<u8>>,
    tasks: TaskTracker,
    closing: CancellationToken,
    abort: CancellationToken,
}

impl<B: SmbBackend> Connection<B> {
    async fn receive(self: &Arc<Self>, message: Vec<u8>) -> Result<(), Fatal> {
        if message.starts_with(&LEGACY_ID) {
            return Err(Fatal("SMB1 negotiation is refused"));
        }
        let (plain, sealed) = if message.starts_with(&TRANSFORM_ID) {
            let transform =
                TransformHeader::decode(&message).map_err(|_| Fatal("transform header"))?;
            let (cipher, key) = {
                let state = self.state.lock();
                let cipher = state.cipher().ok_or(Fatal("encrypted before NEGOTIATE"))?;
                match state
                    .sessions
                    .get(&transform.session_id)
                    .map(|session| &session.stage)
                {
                    Some(Stage::Ready(ready)) => (cipher, ready.keys.decryption.clone()),
                    _ => return Err(Fatal("encrypted message for an unknown session")),
                }
            };
            let plain = unseal(cipher, &key, &message).map_err(|_| Fatal("decryption failed"))?;
            (plain, Some(transform.session_id))
        } else {
            (message, None)
        };
        let elements = wire::split_compound(&plain)
            .map_err(|_| Fatal("malformed compound"))?
            .into_iter()
            .map(|bytes| {
                Header::decode(bytes).map(|header| Element {
                    header,
                    bytes: bytes.to_vec(),
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Fatal("malformed header"))?;
        {
            let mut state = self.state.lock();
            for element in &elements {
                if element.header.flags & FLAG_RESPONSE != 0 {
                    return Err(Fatal("response sent to the server"));
                }
                if element.header.command == Command::Cancel.code() {
                    continue;
                }
                if !state
                    .credits
                    .consume(element.header.message_id, element.header.credit_charge)
                {
                    return Err(Fatal("MessageId outside the credit window"));
                }
            }
        }
        match sealed {
            None => self.receive_plain(elements).await,
            Some(session_id) => self.receive_sealed(session_id, elements).await,
        }
    }

    /// Before encryption only NEGOTIATE, SESSION_SETUP, CANCEL and ECHO without a session
    /// are served; plaintext on an authenticated session closes the connection.
    async fn receive_plain(self: &Arc<Self>, mut elements: Vec<Element>) -> Result<(), Fatal> {
        if elements.len() != 1 {
            return Err(Fatal("unencrypted compound request"));
        }
        let element = elements.remove(0);
        let header = element.header.clone();
        let context = Context::of(&header);
        let command = Command::from_code(header.command);
        let negotiated = self.state.lock().negotiated.is_some();
        if !negotiated && command != Some(Command::Negotiate) {
            return Err(Fatal("request before NEGOTIATE"));
        }
        match command {
            Some(Command::Negotiate) => {
                let timer = RequestTimer::start(&self.shared.metrics, header.command);
                let reply = timer.settle(self.negotiate(&element))?;
                let accepted = reply.status == status::SUCCESS;
                let message = self.build(&header, &reply, &context);
                if accepted {
                    self.state.lock().preauth.update(&message);
                }
                self.transmit(message, None).await?;
                if accepted {
                    Ok(())
                } else {
                    Err(Fatal("no acceptable dialect, hash or cipher"))
                }
            }
            Some(Command::SessionSetup) => {
                let timer = RequestTimer::start(&self.shared.metrics, header.command);
                let setup = timer.settle(self.session_setup(&element).await);
                record_session(&self.shared.metrics, &setup);
                let reply = setup?;
                let session_id = reply.session_id.unwrap_or(header.session_id);
                let mut message = self.build(&header, &reply, &context);
                if reply.status == status::MORE_PROCESSING {
                    let mut state = self.state.lock();
                    if let Some(Session {
                        stage: Stage::Handshake(handshake),
                        ..
                    }) = state.sessions.get_mut(&session_id)
                    {
                        handshake.preauth.update(&message);
                    }
                }
                if reply.signed {
                    self.sign(session_id, &mut message)?;
                }
                self.transmit(message, None).await
            }
            // Plaintext never reaches the requests of an encrypted session; CANCEL has no reply.
            Some(Command::Cancel) => {
                if !self.is_ready(header.session_id) {
                    self.cancel(&element, header.session_id);
                }
                Ok(())
            }
            Some(Command::Echo) if header.session_id == 0 => {
                let reply = self.execute(&element, context).await;
                let message = self.build(&header, &reply, &context);
                self.transmit(message, None).await
            }
            _ => {
                let ready = self.is_ready(header.session_id);
                let code = if ready {
                    status::ACCESS_DENIED
                } else {
                    status::USER_SESSION_DELETED
                };
                let reply = RequestTimer::start(&self.shared.metrics, header.command)
                    .finish(Reply::fail(code));
                let message = self.build(&header, &reply, &context);
                self.transmit(message, None).await?;
                if ready {
                    Err(Fatal("unencrypted request on an encrypted session"))
                } else {
                    Ok(())
                }
            }
        }
    }

    async fn receive_sealed(
        self: &Arc<Self>,
        session_id: u64,
        elements: Vec<Element>,
    ) -> Result<(), Fatal> {
        let mut work = Vec::with_capacity(elements.len());
        for element in elements {
            if !element.header.is_related() && element.header.session_id != session_id {
                return Err(Fatal("session differs from the transform"));
            }
            match Command::from_code(element.header.command) {
                Some(Command::Negotiate) => return Err(Fatal("NEGOTIATE after authentication")),
                Some(Command::Cancel) => self.cancel(&element, session_id),
                _ => work.push(element),
            }
        }
        if work.is_empty() {
            return Ok(());
        }
        let lock = Command::Lock.code();
        let locks = work.iter().any(|element| element.header.command == lock);
        let changes = work.iter().any(|element| may_copy(element.header.command));
        let task = if work.len() == 1 && (changes || may_wait(work[0].header.command)) {
            self.spawn_waiting(work.remove(0), session_id)
        } else if locks || changes {
            self.spawn_compound(work, session_id)
        } else {
            return self.run_compound(session_id, work).await;
        };
        if changes && !locks {
            // Quick changes keep their order; only a long one lets the next requests overtake it.
            let _ = tokio::time::timeout(self.shared.config.interim_delay, task).await;
        }
        Ok(())
    }

    /// A compound that may take long runs on its own task, so the connection still reads CANCEL
    /// and the end of the stream meanwhile; each LOCK is cancellable by its MessageId.
    fn spawn_compound(self: &Arc<Self>, elements: Vec<Element>, session_id: u64) -> JoinHandle<()> {
        let mut state = self.state.lock();
        let owed: Vec<u64> = (elements.iter())
            .map(|element| element.header.message_id)
            .collect();
        for element in &elements {
            let lock = element.header.command == Command::Lock.code();
            let waiting = Waiting {
                session_id,
                async_id: None,
                token: CancellationToken::new(),
                lock,
                cancellable: lock,
            };
            state.waiting.insert(element.header.message_id, waiting);
        }
        drop(state);
        let connection = Arc::clone(self);
        self.tasks.spawn(async move {
            let abort = connection.abort.clone();
            let result = tokio::select! {
                biased;
                _ = abort.cancelled() => Ok(()),
                result = connection.run_compound(session_id, elements) => result,
            };
            let mut state = connection.state.lock();
            for message_id in &owed {
                state.waiting.remove(message_id);
            }
            drop(state);
            if let Err(Fatal(reason)) = result {
                debug!(reason, "closing SMB connection");
                connection.closing.cancel();
            }
        })
    }

    /// Runs compound elements in order, propagating SessionId, TreeId and the created
    /// FileId to related elements, and answers with one sealed compound.
    async fn run_compound(
        self: &Arc<Self>,
        session_id: u64,
        elements: Vec<Element>,
    ) -> Result<(), Fatal> {
        let mut chain = Context::default();
        let mut messages = Vec::with_capacity(elements.len());
        let mut ends_session = false;
        for (index, element) in elements.iter().enumerate() {
            let related = element.header.is_related();
            let reply = if related && index == 0 {
                RequestTimer::start(&self.shared.metrics, element.header.command)
                    .finish(Reply::fail(status::INVALID_PARAMETER))
            } else {
                if !related {
                    chain = Context::of(&element.header);
                }
                let token = {
                    let state = self.state.lock();
                    let waiting = state.waiting.get(&element.header.message_id);
                    waiting.map(|waiting| waiting.token.clone())
                };
                match token {
                    Some(token) => tokio::select! {
                        biased;
                        reply = self.execute(element, chain) => reply,
                        _ = token.cancelled() => Reply::fail(status::CANCELLED),
                    },
                    None => self.execute(element, chain).await,
                }
            };
            if reply.terminate {
                return Err(Fatal("client view of the negotiation differs"));
            }
            if let Some(tree_id) = reply.tree_id {
                chain.tree_id = tree_id;
            }
            if let Some(file_id) = reply.file_id {
                chain.related_file = Some(file_id);
                chain.related_failure = None;
            } else if element.header.command == Command::Create.code()
                && status::is_error(reply.status)
            {
                chain.related_file = None;
                chain.related_failure = Some(reply.status);
            }
            ends_session |= reply.ends_session;
            messages.push(self.build(&element.header, &reply, &chain));
        }
        self.transmit(wire::join_compound(messages), Some(session_id))
            .await?;
        if ends_session {
            let opens = self.state.lock().remove_session(session_id);
            self.close_all(opens).await;
        }
        Ok(())
    }

    fn spawn_waiting(self: &Arc<Self>, element: Element, session_id: u64) -> JoinHandle<()> {
        let token = CancellationToken::new();
        self.state.lock().waiting.insert(
            element.header.message_id,
            Waiting {
                session_id,
                async_id: None,
                token: token.clone(),
                lock: element.header.command == Command::Lock.code(),
                cancellable: !may_copy(element.header.command),
            },
        );
        let connection = Arc::clone(self);
        self.tasks.spawn(async move {
            let abort = connection.abort.clone();
            tokio::select! {
                biased;
                _ = abort.cancelled() => {}
                _ = connection.run_waiting(element, session_id, token) => {}
            }
        })
    }

    /// Answers at once when the work finishes within the interim delay; otherwise sends an
    /// interim STATUS_PENDING with an AsyncId and always follows it with a final response.
    async fn run_waiting(
        self: &Arc<Self>,
        element: Element,
        session_id: u64,
        token: CancellationToken,
    ) {
        let context = Context::of(&element.header);
        let message_id = element.header.message_id;
        let work = self.execute(&element, context);
        tokio::pin!(work);
        let delay = tokio::time::sleep(self.shared.config.interim_delay);
        tokio::pin!(delay);
        let early = tokio::select! {
            biased;
            reply = &mut work => Some(reply),
            _ = token.cancelled() => Some(Reply::fail(status::CANCELLED)),
            _ = &mut delay => None,
        };
        let message = match early {
            Some(reply) => self.build(&element.header, &reply, &context),
            None => {
                let async_id = self.interim(&element.header, session_id).await;
                let Some(async_id) = async_id else {
                    // The client is gone, but a change that began runs to its end.
                    if may_copy(element.header.command) {
                        work.await;
                    }
                    self.state.lock().waiting.remove(&message_id);
                    return;
                };
                let reply = tokio::select! {
                    biased;
                    reply = &mut work => reply,
                    _ = token.cancelled() => {
                        self.notify_cancel(&element, context).await;
                        Reply::fail(status::CANCELLED)
                    }
                };
                self.compose(&element.header, &reply, &context, Some(async_id), 0)
            }
        };
        // The entry marks an answer still owed, so an expired session keeps its keys until sent.
        let sent = self.transmit(message, Some(session_id)).await;
        self.state.lock().waiting.remove(&message_id);
        if let Err(Fatal(reason)) = sent {
            debug!(reason, "SMB final response not sent");
            self.closing.cancel();
        }
    }

    /// Sends the interim response and returns its AsyncId, or `None` when the connection
    /// can no longer send.
    async fn interim(&self, request: &Header, session_id: u64) -> Option<u64> {
        let (async_id, credits) = {
            let mut state = self.state.lock();
            let async_id = state.next_async;
            state.next_async += 1;
            if let Some(waiting) = state.waiting.get_mut(&request.message_id) {
                waiting.async_id = Some(async_id);
            }
            (async_id, state.credits.grant(request.credits))
        };
        let pending = Reply::fail(status::PENDING);
        let message = self.compose(
            request,
            &pending,
            &Context::of(request),
            Some(async_id),
            credits,
        );
        match self.transmit(message, Some(session_id)).await {
            Ok(()) => Some(async_id),
            Err(Fatal(reason)) => {
                debug!(reason, "SMB interim response not sent");
                self.closing.cancel();
                None
            }
        }
    }

    /// Whether `session_id` names an authenticated session, which takes encrypted requests only.
    fn is_ready(&self, session_id: u64) -> bool {
        matches!(
            self.state
                .lock()
                .sessions
                .get(&session_id)
                .map(|session| &session.stage),
            Some(Stage::Ready(_))
        )
    }

    /// Cancels the waiting request a CANCEL names by AsyncId or MessageId in its session.
    fn cancel(&self, element: &Element, session_id: u64) {
        let state = self.state.lock();
        let header = &element.header;
        let target = if header.flags & FLAG_ASYNC != 0 {
            state.waiting.values().find(|waiting| {
                waiting.async_id == Some(header.async_id) && waiting.session_id == session_id
            })
        } else {
            state
                .waiting
                .get(&header.message_id)
                .filter(|waiting| waiting.session_id == session_id)
        };
        if let Some(waiting) = target.filter(|waiting| waiting.cancellable) {
            waiting.token.cancel();
        }
    }

    async fn revoked(self: &Arc<Self>, revocation: Option<Revocation>) {
        match revocation {
            Some(revocation) => {
                let opens = self.state.lock().expire_key(&revocation.access_key);
                self.close_all(opens).await;
            }
            None => {
                let sessions: Vec<_> = {
                    let state = self.state.lock();
                    state
                        .sessions
                        .iter()
                        .filter_map(|(session_id, session)| match &session.stage {
                            Stage::Ready(ready) if !ready.expired => {
                                Some((*session_id, ready.credential.clone()))
                            }
                            _ => None,
                        })
                        .collect()
                };
                for (session_id, credential) in sessions {
                    // Another error ends nothing: the next request is admitted again.
                    if self.backend.admit(&credential).await == Err(BackendError::Revoked) {
                        let opens = self.state.lock().expire_session(session_id);
                        self.close_all(opens).await;
                    }
                }
            }
        }
    }

    /// Ends the session that the login of `session_id` names as its previous one, on whichever
    /// connection it still runs, so its files are free once the login is answered.
    pub(crate) async fn end_previous(&self, session_id: u64, previous: u64) {
        if previous == 0 || previous == session_id {
            return;
        }
        let Ok(credential) = self.state.lock().credential(session_id) else {
            return;
        };
        let connections = self.shared.connections.lock().clone();
        for connection in connections.iter().filter_map(Weak::upgrade) {
            let opens = {
                let mut state = connection.state.lock();
                // Only a login with the credential of a session may end it.
                if state.credential(previous).as_ref() != Ok(&credential) {
                    continue;
                }
                let opens = state.expire_session(previous);
                // A LOCK that still waits would take its range for a file that is closed.
                for waiting in state.waiting.values() {
                    if waiting.lock && waiting.session_id == previous {
                        waiting.token.cancel();
                    }
                }
                // Its client left this connection, which ends unless another session is live.
                let live = |held: &u64| state.credential(*held).is_ok();
                if !state.sessions.keys().any(live) {
                    connection.closing.cancel();
                }
                opens
            };
            connection.close_all(opens).await;
        }
    }

    fn sign(&self, session_id: u64, message: &mut [u8]) -> Result<(), Fatal> {
        let state = self.state.lock();
        let algorithm = state
            .negotiated
            .as_ref()
            .map(|negotiated| negotiated.signing)
            .ok_or(Fatal("signing before NEGOTIATE"))?;
        match state
            .sessions
            .get(&session_id)
            .map(|session| &session.stage)
        {
            Some(Stage::Ready(ready)) => crypto::sign(algorithm, &ready.keys.signing, message)
                .map_err(|_| Fatal("signing failed")),
            _ => Err(Fatal("no session key to sign with")),
        }
    }

    /// The response message for a request, granting credits from the window.
    fn build(&self, request: &Header, reply: &Reply, context: &Context) -> Vec<u8> {
        let credits = self.state.lock().credits.grant(request.credits);
        self.compose(request, reply, context, None, credits)
    }

    fn compose(
        &self,
        request: &Header,
        reply: &Reply,
        context: &Context,
        async_id: Option<u64>,
        credits: u16,
    ) -> Vec<u8> {
        let mut flags = FLAG_RESPONSE | (request.flags & FLAG_RELATED);
        if async_id.is_some() {
            flags |= FLAG_ASYNC;
        }
        let header = Header {
            credit_charge: request.credit_charge,
            status: reply.status,
            command: request.command,
            credits,
            flags,
            next_command: 0,
            message_id: request.message_id,
            async_id: async_id.unwrap_or(0),
            tree_id: reply.tree_id.unwrap_or(context.tree_id),
            session_id: reply.session_id.unwrap_or(context.session_id),
            signature: [0u8; 16],
        };
        let mut message = Vec::with_capacity(HEADER_SIZE + reply.body.len());
        header.encode(&mut message);
        message.extend_from_slice(&reply.body);
        message
    }

    /// Seals the message for `seal` (a session id) when given, frames it and queues it.
    /// Running out of nonces ends the connection before any nonce could repeat.
    async fn transmit(&self, message: Vec<u8>, seal: Option<u64>) -> Result<(), Fatal> {
        let packet = match seal {
            None => message,
            Some(session_id) => {
                let sealed = {
                    let mut state = self.state.lock();
                    match state
                        .sessions
                        .get_mut(&session_id)
                        .map(|session| &mut session.stage)
                    {
                        Some(Stage::Ready(ready)) => ready.sealer.seal(session_id, &message),
                        _ => return Err(Fatal("no keys to seal a response")),
                    }
                };
                sealed.map_err(|_| Fatal("session nonce space exhausted"))?
            }
        };
        let framed = wire::frame(&packet).map_err(|_| Fatal("response too large"))?;
        self.outgoing
            .send(framed)
            .await
            .map_err(|_| Fatal("connection writer closed"))
    }
}

/// An embedded SMB 3.1.1 server over one backend.
pub struct SmbServer<B> {
    backend: Arc<B>,
    shared: Arc<Shared<B>>,
}

impl<B: SmbBackend> SmbServer<B> {
    pub fn new(
        backend: Arc<B>,
        limits: Arc<RateLimits>,
        config: SmbConfig,
    ) -> Result<Self, SmbServerError> {
        Ok(Self {
            backend,
            shared: Arc::new(Shared::new(config, limits)?),
        })
    }

    /// Registers this server's request, session and connection metrics in the node registry.
    pub fn with_metrics(self, metrics: &NodeMetrics) -> Self {
        self.shared.metrics.register(metrics);
        self
    }

    /// Accepts until `shutdown` is cancelled. Connection tasks are tracked by the returned
    /// handle so graceful and forced shutdown can await their release.
    pub fn run_with_listener(
        self,
        listener: TcpListener,
        shutdown: CancellationToken,
    ) -> Result<(SocketAddr, SmbServerHandle), SmbServerError> {
        let (addr, _, handle) = self.run_with_tunnel(listener, shutdown)?;
        Ok((addr, handle))
    }

    /// Runs a TCP accept loop and returns a tunnel handle sharing the same backend and drain.
    pub fn run_with_tunnel(
        self,
        listener: TcpListener,
        shutdown: CancellationToken,
    ) -> Result<(SocketAddr, SmbTunnel<B>, SmbServerHandle), SmbServerError> {
        let local_addr = listener.local_addr()?;
        let connections = TaskTracker::new();
        let tracker = connections.clone();
        let abort_connections = CancellationToken::new();
        let abort = abort_connections.clone();
        let tunnel = SmbTunnel {
            backend: self.backend.clone(),
            shared: self.shared.clone(),
            connections: connections.clone(),
            shutdown: shutdown.clone(),
            abort: abort_connections.clone(),
        };
        let backend = self.backend;
        let shared = self.shared;
        let server = async move {
            loop {
                let (socket, peer) = tokio::select! {
                    _ = shutdown.cancelled() => break,
                    accepted = listener.accept() => match accepted {
                        Ok(pair) => pair,
                        Err(error) => {
                            warn!(%error, "SMB accept failed");
                            tokio::time::sleep(ACCEPT_BACKOFF).await;
                            continue;
                        }
                    },
                };
                let Some(slot) = shared.limits.try_acquire_peer(peer.ip()) else {
                    debug!(%peer, "SMB peer at its connection limit");
                    drop(socket);
                    continue;
                };
                let options = socket.set_nodelay(true);
                if let Err(error) = options.and_then(|()| enable_keepalive(&socket)) {
                    debug!(%error, "SMB socket option failed");
                }
                let backend = backend.clone();
                let shared = shared.clone();
                let shutdown = shutdown.clone();
                let abort = abort.clone();
                tracker.spawn(async move {
                    let _slot = slot;
                    serve_stream(backend, shared, socket, peer.ip(), false, shutdown, abort).await;
                });
            }
        };
        let task = tokio::spawn(server);
        info!("SMB server is running at {local_addr}");
        Ok((
            local_addr,
            tunnel,
            SmbServerHandle {
                task: Some(task),
                connections,
                abort_connections,
                stopped: false,
            },
        ))
    }

    /// Runs SMB without a direct TCP socket, accepting connections only through the tunnel.
    pub fn into_tunnel(self, shutdown: CancellationToken) -> (SmbTunnel<B>, SmbServerHandle) {
        let connections = TaskTracker::new();
        let abort_connections = CancellationToken::new();
        let tunnel = SmbTunnel {
            backend: self.backend,
            shared: self.shared,
            connections: connections.clone(),
            shutdown,
            abort: abort_connections.clone(),
        };
        info!("SMB WebSocket tunnel is ready");
        (
            tunnel,
            SmbServerHandle {
                task: None,
                connections,
                abort_connections,
                stopped: false,
            },
        )
    }

    pub async fn run(
        self,
        address: &str,
        shutdown: CancellationToken,
    ) -> Result<SmbServerHandle, SmbServerError> {
        let listener = TcpListener::bind(address).await?;
        let (_, handle) = self.run_with_listener(listener, shutdown)?;
        Ok(handle)
    }
}

/// Completion boundary for one bound SMB server, like the S3 server handle: the accept
/// task ends with the accept loop while connection children stay owned here.
pub struct SmbServerHandle {
    /// `None` for a tunnel-only server, or once `exit` / `wait_until_released` consumed the task.
    task: Option<JoinHandle<()>>,
    connections: TaskTracker,
    abort_connections: CancellationToken,
    /// True once the accept loop exited or `wait_until_released` completed.
    stopped: bool,
}

impl SmbServerHandle {
    pub fn is_finished(&self) -> bool {
        self.stopped || self.task.as_ref().is_some_and(JoinHandle::is_finished)
    }

    /// The accepted connections whose tasks still run.
    pub fn connection_count(&self) -> usize {
        self.connections.len()
    }

    /// Stops accepting and asks every connection to close; does not wait.
    pub fn abort(&self) {
        self.abort_connections.cancel();
        if let Some(task) = self.task.as_ref() {
            task.abort();
        }
    }

    /// Resolves when the accept loop exits, for supervision selects. The accept result is
    /// consumed once; a later call pends while the handle keeps owning connections.
    pub async fn exit(&mut self, label: &str) -> String {
        let Some(task) = self.task.as_mut() else {
            return std::future::pending().await;
        };
        let outcome = match (&mut *task).await {
            Ok(()) => "stopped unexpectedly".to_owned(),
            Err(error) if error.is_cancelled() => "aborted".to_owned(),
            Err(error) => format!("panicked: {error}"),
        };
        self.task = None;
        self.stopped = true;
        format!("{label} server {outcome}")
    }

    /// Waits for the accept loop and every connection task to release while the handle
    /// stays owned. Dropping this future leaves the owner able to abort and wait again.
    pub async fn wait_until_released(&mut self) {
        if let Some(task) = self.task.as_mut() {
            let _ = (&mut *task).await;
        }
        self.task = None;
        self.connections.close();
        let in_flight = self.connections.len();
        if in_flight > 0 {
            info!(in_flight, "Draining in-flight SMB connections");
        }
        self.connections.wait().await;
        self.stopped = true;
    }

    pub async fn wait(mut self) {
        self.wait_until_released().await;
    }
}

/// Server settings. Sizes are the limits advertised in NEGOTIATE.
#[derive(Clone, Debug)]
pub struct SmbConfig {
    /// NetBIOS computer name reported in the NTLM challenge.
    pub computer: String,
    pub domain: String,
    pub mic_policy: MicPolicy,
    pub max_transact: u32,
    pub max_read: u32,
    pub max_write: u32,
    /// Most credits outstanding on one connection.
    pub credit_limit: u16,
    /// How long a request may run before the client gets an interim STATUS_PENDING.
    pub interim_delay: Duration,
}

impl Default for SmbConfig {
    fn default() -> Self {
        Self {
            computer: "ARUNA".to_owned(),
            domain: "ARUNA".to_owned(),
            mic_policy: MicPolicy::Require,
            max_transact: 8 * 1024 * 1024,
            max_read: 8 * 1024 * 1024,
            max_write: 8 * 1024 * 1024,
            credit_limit: 512,
            interim_delay: Duration::from_millis(250),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SmbServerError {
    #[error("SMB listener error: {0}")]
    Io(#[from] std::io::Error),
    #[error("the operating system random source failed")]
    Random,
}

/// Refusal of one tunneled SMB stream before serving starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TunnelError {
    #[error("peer reached the SMB connection limit")]
    Limit,
    #[error("SMB server is stopping")]
    Stopped,
}

/// Serves tunneled SMB byte streams through the same backend, limits and drain tracker as TCP.
pub struct SmbTunnel<B> {
    backend: Arc<B>,
    shared: Arc<Shared<B>>,
    connections: TaskTracker,
    shutdown: CancellationToken,
    abort: CancellationToken,
}

impl<B: SmbBackend> SmbTunnel<B> {
    /// Admits one tunneled stream under `peer`'s connection slot and serves it until EOF or drain.
    /// Setting `read_only` forces every share opened on this connection into read-only mode.
    pub fn try_serve<S>(
        &self,
        stream: S,
        peer: IpAddr,
        read_only: bool,
    ) -> Result<JoinHandle<()>, TunnelError>
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        if self.shutdown.is_cancelled() || self.abort.is_cancelled() {
            return Err(TunnelError::Stopped);
        }
        let Some(slot) = self.shared.limits.try_acquire_peer(peer) else {
            debug!(%peer, "tunneled SMB peer at its connection limit");
            return Err(TunnelError::Limit);
        };
        let backend = self.backend.clone();
        let shared = self.shared.clone();
        let shutdown = self.shutdown.clone();
        let abort = self.abort.clone();
        Ok(self.connections.spawn(async move {
            let _slot = slot;
            serve_stream(backend, shared, stream, peer, read_only, shutdown, abort).await;
        }))
    }
}

impl<B> Clone for SmbTunnel<B> {
    fn clone(&self) -> Self {
        Self {
            backend: self.backend.clone(),
            shared: self.shared.clone(),
            connections: self.connections.clone(),
            shutdown: self.shutdown.clone(),
            abort: self.abort.clone(),
        }
    }
}

impl<B> std::fmt::Debug for SmbTunnel<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SmbTunnel")
            .field("connections", &self.connections.len())
            .finish()
    }
}

/// A protocol violation or transport failure that ends the connection.
#[derive(Debug)]
pub(crate) struct Fatal(pub &'static str);

/// Settings shared by every connection of one server.
pub(crate) struct Shared<B> {
    pub config: SmbConfig,
    pub limits: Arc<RateLimits>,
    pub server_guid: [u8; 16],
    pub metrics: SmbMetrics,
    /// The running connections, where a login finds the previous session it names.
    connections: Mutex<Vec<Weak<Connection<B>>>>,
}

impl<B> Shared<B> {
    pub fn new(config: SmbConfig, limits: Arc<RateLimits>) -> Result<Self, SmbServerError> {
        let server_guid = random_bytes().map_err(|_| SmbServerError::Random)?;
        Ok(Self {
            config,
            limits,
            server_guid,
            metrics: SmbMetrics::default(),
            connections: Mutex::new(Vec::new()),
        })
    }

    fn frame_limit(&self) -> usize {
        let largest = self
            .config
            .max_write
            .max(self.config.max_read)
            .max(self.config.max_transact) as usize;
        largest.saturating_add(FRAME_SLACK).min(TRANSPORT_LIMIT)
    }
}

/// Serves one connection until the peer leaves, a protocol violation, `shutdown` (finish
/// in-flight work, then close every open) or `abort` (stop at once).
pub(crate) async fn serve_stream<B, S>(
    backend: Arc<B>,
    shared: Arc<Shared<B>>,
    stream: S,
    peer: IpAddr,
    force_read_only: bool,
    shutdown: CancellationToken,
    abort: CancellationToken,
) where
    B: SmbBackend,
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let _open = shared.metrics.open_connection();
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (outgoing, mut queue) = mpsc::channel::<Vec<u8>>(OUTGOING_DEPTH);
    let writer_task = tokio::spawn(async move {
        while let Some(framed) = queue.recv().await {
            if wire::write_frame(&mut writer, &framed).await.is_err() {
                break;
            }
        }
        let _ = writer.shutdown().await;
    });
    let limit = shared.frame_limit();
    let logged_in = Arc::new(AtomicBool::new(false));
    let first_login = logged_in.clone();
    let (frame_sender, mut frames) = mpsc::channel::<Vec<u8>>(1);
    let reader_task = tokio::spawn(async move {
        // Asked once a length has arrived: a frame read ahead of the login answer still counts.
        let allowed = || {
            if first_login.load(Ordering::Acquire) {
                limit
            } else {
                limit.min(PRELOGIN_FRAME)
            }
        };
        loop {
            match wire::read_frame_with(&mut reader, allowed).await {
                Ok(Some(message)) => {
                    if frame_sender.send(message).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    debug!(%error, "SMB frame refused");
                    break;
                }
            }
        }
    });
    let credit_limit = shared.config.credit_limit;
    let connection = Arc::new(Connection {
        backend: backend.clone(),
        shared,
        peer,
        force_read_only,
        state: Mutex::new(ConnectionState::new(credit_limit)),
        logged_in,
        outgoing,
        tasks: TaskTracker::new(),
        closing: CancellationToken::new(),
        abort: abort.clone(),
    });
    {
        let mut connections = connection.shared.connections.lock();
        connections.retain(|held| held.strong_count() > 0);
        connections.push(Arc::downgrade(&connection));
    }
    let mut revocations = Some(backend.revocations());
    loop {
        tokio::select! {
            biased;
            _ = abort.cancelled() => break,
            _ = shutdown.cancelled() => break,
            _ = connection.closing.cancelled() => break,
            revoked = next_revocation(&mut revocations) => connection.revoked(revoked).await,
            frame = frames.recv() => {
                let Some(message) = frame else {
                    break;
                };
                let result = tokio::select! {
                    biased;
                    _ = abort.cancelled() => break,
                    result = connection.receive(message) => result,
                };
                if let Err(Fatal(reason)) = result {
                    debug!(reason, %peer, "closing SMB connection");
                    break;
                }
            }
        }
    }
    reader_task.abort();
    for waiting in connection.state.lock().waiting.values() {
        if waiting.lock {
            waiting.token.cancel();
        }
    }
    connection.tasks.close();
    tokio::select! {
        _ = connection.tasks.wait() => {}
        _ = abort.cancelled() => {}
    }
    if !abort.is_cancelled() {
        let opens = connection.state.lock().take_opens(|_| true);
        connection.close_all(opens).await;
    }
    drop(connection);
    if abort.is_cancelled() {
        writer_task.abort();
    }
    let _ = writer_task.await;
}

pub(crate) fn random_bytes<const N: usize>() -> Result<[u8; N], Fatal> {
    let mut out = [0u8; N];
    getrandom::fill(&mut out).map_err(|_| Fatal("random source failed"))?;
    Ok(out)
}

async fn next_revocation(
    receiver: &mut Option<broadcast::Receiver<Revocation>>,
) -> Option<Revocation> {
    let Some(inner) = receiver.as_mut() else {
        return std::future::pending().await;
    };
    match inner.recv().await {
        Ok(revocation) => Some(revocation),
        Err(RecvError::Lagged(_)) => None,
        Err(RecvError::Closed) => {
            *receiver = None;
            std::future::pending().await
        }
    }
}

/// Commands that may outlive the interim delay and then answer asynchronously.
fn may_wait(command: u16) -> bool {
    matches!(
        Command::from_code(command),
        Some(Command::Read | Command::Write | Command::Lock | Command::Flush)
    )
}

/// Commands that may copy a whole file or wait for the bucket. They change files, so they answer
/// like [`may_wait`] ones but run to their end whatever the client cancels.
fn may_copy(command: u16) -> bool {
    matches!(
        Command::from_code(command),
        Some(Command::Create | Command::Close | Command::SetInfo)
    )
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
