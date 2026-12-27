//! Starts coordinator attempts: a sandboxed container on an executor backend, or a local binary
//! for development and tests. Each attempt is one byte channel that ends with its guard.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use aruna_compute::executor::{ExecutorBackend, SessionChannel};
use aruna_core::compute::runtimes::SESSION_SOCKET_PATH;
use aruna_core::compute::{
    AttemptRef, AttemptStatus, BackendError, FenceContext, NetworkAccess, ResourceRequest,
    SecurityContext, TaskSpec,
};
use aruna_core::workflow::WorkflowError;
use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

use crate::settings::ContainerLimits;

/// Tells Nextflow configs to skip remote includes, which an isolated coordinator cannot reach.
const OFFLINE_ENV: &str = "NXF_OFFLINE";

/// One running coordinator: its channel, and a guard that ends it when dropped.
pub struct Attempt {
    pub reader: Pin<Box<dyn AsyncRead + Send>>,
    pub writer: Pin<Box<dyn AsyncWrite + Send>>,
    pub guard: Box<dyn AttemptGuard>,
}

/// Ends a coordinator attempt: a drop ends it in the background, `close` ends it and waits,
/// so the drop has nothing left to do. The default `close` is the drop.
pub trait AttemptGuard: Send {
    fn close(self: Box<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        drop(self);
        Box::pin(std::future::ready(()))
    }
}

impl AttemptGuard for () {}

impl AttemptGuard for tokio::process::Child {
    fn close(mut self: Box<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            if let Err(error) = self.kill().await {
                tracing::debug!(%error, "the coordinator process had ended");
            }
        })
    }
}

/// Starts coordinator attempts; tests give a scripted one.
#[async_trait]
pub trait CoordinatorTransport: Send + Sync {
    async fn start(&self) -> Result<Attempt, WorkflowError>;
}

/// A coordinator binary run as a child process with an empty environment. It has no sandbox,
/// so the node uses it only when the operator names it for development or tests.
pub struct LocalBinary {
    path: PathBuf,
}

impl LocalBinary {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

#[async_trait]
impl CoordinatorTransport for LocalBinary {
    async fn start(&self) -> Result<Attempt, WorkflowError> {
        let mut child = tokio::process::Command::new(&self.path)
            .env_clear()
            .env("TMPDIR", std::env::temp_dir())
            .env(OFFLINE_ENV, "true")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| crashed(format!("cannot start {}: {error}", self.path.display())))?;
        let (Some(writer), Some(reader), Some(errors)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            return Err(crashed("the coordinator process has no pipes".into()));
        };
        tokio::spawn(async move {
            let mut lines = BufReader::new(errors).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::debug!(target: "aruna_workflow::coordinator", "{line}");
            }
        });
        Ok(Attempt {
            reader: Box::pin(reader),
            writer: Box::pin(writer),
            guard: Box::new(child),
        })
    }
}

/// The coordinator image as a session task on an executor backend: no network, a read-only
/// root, no token and no storage, bounded by the operator's limits.
pub struct ContainerTransport {
    backend: Arc<dyn ExecutorBackend>,
    image: String,
    limits: ContainerLimits,
    pinned: OnceCell<String>,
}

impl ContainerTransport {
    pub fn new(backend: Arc<dyn ExecutorBackend>, image: String, limits: ContainerLimits) -> Self {
        Self {
            backend,
            image,
            limits,
            pinned: OnceCell::new(),
        }
    }

    /// The task of one attempt; the session flag keeps it running until the node ends it.
    pub fn task(&self, attempt: AttemptRef, image: String) -> TaskSpec {
        let mut spec = TaskSpec::new(attempt, image);
        spec.session = true;
        spec.workdir = Some("/tmp".to_string());
        spec.env.insert(
            "ARUNA_SESSION_SOCKET".to_string(),
            format!("/tmp/{SESSION_SOCKET_PATH}"),
        );
        spec.env.insert(OFFLINE_ENV.to_string(), "true".to_string());
        spec.security = SecurityContext {
            run_as: self.backend.run_identity(),
            network: NetworkAccess::Isolated,
            read_only_rootfs: true,
            pids_limit: Some(self.limits.pids),
            ..SecurityContext::default()
        };
        spec.resources = ResourceRequest {
            cpu_cores: Some(self.limits.cpus),
            ram_bytes: Some(self.limits.memory_bytes),
            disk_bytes: Some(self.limits.disk_bytes),
            max_walltime: Some(self.limits.walltime),
            ..ResourceRequest::default()
        };
        spec
    }
}

/// Stops and removes the container of an attempt once its channel is dropped, unless `close`
/// already did.
struct ContainerGuard {
    backend: Arc<dyn ExecutorBackend>,
    fence: FenceContext,
    closed: bool,
}

impl ContainerGuard {
    async fn end(backend: Arc<dyn ExecutorBackend>, fence: FenceContext) {
        if let Err(error) = backend.cancel(&fence).await {
            tracing::debug!(%error, "the coordinator was not running any more");
        }
        if let Err(error) = backend.cleanup(&fence).await {
            tracing::warn!(%error, "the coordinator container was not removed");
        }
    }
}

impl Drop for ContainerGuard {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(attempt = %self.fence.attempt.external_name(), "no runtime ends the coordinator");
            return;
        };
        let (backend, fence) = (self.backend.clone(), self.fence.clone());
        runtime.spawn(Self::end(backend, fence));
    }
}

impl AttemptGuard for ContainerGuard {
    fn close(mut self: Box<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        self.closed = true;
        Box::pin(Self::end(self.backend.clone(), self.fence.clone()))
    }
}

#[async_trait]
impl CoordinatorTransport for ContainerTransport {
    async fn start(&self) -> Result<Attempt, WorkflowError> {
        let cancel = CancellationToken::new();
        let image = self
            .pinned
            .get_or_try_init(|| self.backend.resolve_image(&self.image, &cancel))
            .await
            .map_err(|error| crashed(format!("the coordinator image: {error}")))?
            .clone();
        let job = format!("wf-{}", ulid::Ulid::generate().to_string().to_lowercase());
        let fence = FenceContext {
            attempt: AttemptRef::new(job, 1),
            attempt_epoch: 1,
            controller_generation: 1,
        };
        let spec = self.task(fence.attempt.clone(), image);
        let guard = ContainerGuard {
            backend: self.backend.clone(),
            fence: fence.clone(),
            closed: false,
        };
        let submitted = self
            .backend
            .submit(&fence, &spec, &cancel)
            .await
            .map_err(|error| crashed(format!("the coordinator did not start: {error}")))?;
        check_attempt(submitted)?;
        let channel = wait_channel(
            || self.backend.open_session(&fence),
            || self.backend.status(&fence),
        )
        .await?;
        Ok(Attempt {
            reader: channel.output,
            writer: channel.input,
            guard: Box::new(guard),
        })
    }
}

async fn wait_channel<Open, Observe>(
    mut open: impl FnMut() -> Open,
    mut status: impl FnMut() -> Observe,
) -> Result<SessionChannel, WorkflowError>
where
    Open: Future<Output = Result<SessionChannel, BackendError>>,
    Observe: Future<Output = Result<AttemptStatus, BackendError>>,
{
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match open().await {
                Ok(channel) => return Ok(channel),
                Err(BackendError::Conflict(_)) => {
                    let attempt = status().await.map_err(|error| {
                        crashed(format!("cannot check the coordinator attempt: {error}"))
                    })?;
                    check_attempt(attempt)?;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(error) => {
                    return Err(crashed(format!("no channel to the coordinator: {error}")));
                }
            }
        }
    })
    .await
    .map_err(|_| crashed("timed out opening the coordinator channel".to_string()))?
}

fn check_attempt(attempt: AttemptStatus) -> Result<(), WorkflowError> {
    if attempt.is_terminal() {
        let reason = attempt
            .detail
            .unwrap_or_else(|| format!("{:?}", attempt.phase));
        return Err(crashed(format!(
            "the coordinator ended before opening a channel: {reason}"
        )));
    }
    Ok(())
}

pub(crate) fn crashed(message: String) -> WorkflowError {
    WorkflowError::Crashed(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::compute::{
        AttemptPhase, CancelEvidence, ExecutorKind, LogLimits, LogTails, ReconcileEvidence,
        TaskOutput, TombstoneEvidence, TombstoneSpec, UserSpec,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Counts the cancels and cleanups a guard asks for.
    #[derive(Default)]
    struct Counting {
        cancels: AtomicUsize,
        cleanups: AtomicUsize,
    }

    #[async_trait]
    impl ExecutorBackend for Counting {
        fn kind(&self) -> ExecutorKind {
            ExecutorKind::Kubernetes
        }
        fn run_identity(&self) -> UserSpec {
            UserSpec { uid: 71, gid: 72 }
        }
        async fn health(&self) -> Result<(), BackendError> {
            Ok(())
        }
        async fn resolve_image(
            &self,
            image: &str,
            _cancel: &CancellationToken,
        ) -> Result<String, BackendError> {
            Ok(image.to_string())
        }
        async fn fence(&self, _context: &FenceContext) -> Result<(), BackendError> {
            Ok(())
        }
        async fn submit(
            &self,
            _context: &FenceContext,
            _spec: &TaskSpec,
            _cancel: &CancellationToken,
        ) -> Result<AttemptStatus, BackendError> {
            unimplemented!()
        }
        async fn stage(
            &self,
            _context: &FenceContext,
            _spec: &TaskSpec,
            _cancel: &CancellationToken,
        ) -> Result<(), BackendError> {
            unimplemented!()
        }
        async fn unsuspend(
            &self,
            _context: &FenceContext,
            _cancel: &CancellationToken,
        ) -> Result<AttemptStatus, BackendError> {
            unimplemented!()
        }
        async fn status(&self, _context: &FenceContext) -> Result<AttemptStatus, BackendError> {
            unimplemented!()
        }
        async fn cancel(&self, _context: &FenceContext) -> Result<CancelEvidence, BackendError> {
            self.cancels.fetch_add(1, Ordering::SeqCst);
            Ok(CancelEvidence::AlreadyGone)
        }
        async fn fetch_logs(
            &self,
            _context: &FenceContext,
            _limits: &LogLimits,
        ) -> Result<LogTails, BackendError> {
            unimplemented!()
        }
        async fn fetch_output(
            &self,
            _context: &FenceContext,
            _path: &str,
        ) -> Result<TaskOutput, BackendError> {
            unimplemented!()
        }
        async fn reconcile(&self, _context: &FenceContext) -> ReconcileEvidence {
            ReconcileEvidence::Absent
        }
        async fn tombstone(
            &self,
            _context: &FenceContext,
            _spec: &TombstoneSpec,
        ) -> Result<TombstoneEvidence, BackendError> {
            unimplemented!()
        }
        async fn cleanup(&self, _context: &FenceContext) -> Result<(), BackendError> {
            self.cleanups.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn guard(backend: &Arc<Counting>) -> Box<dyn AttemptGuard> {
        Box::new(ContainerGuard {
            backend: backend.clone(),
            fence: FenceContext {
                attempt: AttemptRef::new("wf-test", 1),
                attempt_epoch: 1,
                controller_generation: 1,
            },
            closed: false,
        })
    }

    #[test]
    fn runs_as_backend() {
        // Apptainer switches no user and refuses a task that names another one.
        let backend = Arc::new(Counting::default());
        let limits = ContainerLimits::default();
        let transport = ContainerTransport::new(backend.clone(), "image".to_string(), limits);
        let task = transport.task(AttemptRef::new("wf-test", 1), "image".to_string());
        assert_eq!(task.security.run_as, backend.run_identity());
    }

    async fn settle() {
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }

    // A closed guard ends its attempt once and leaves nothing to its drop; a dropped one still
    // ends it in the background.
    #[tokio::test]
    async fn close_disarms_drop() {
        let backend = Arc::new(Counting::default());
        guard(&backend).close().await;
        settle().await;
        assert_eq!(backend.cancels.load(Ordering::SeqCst), 1);
        assert_eq!(backend.cleanups.load(Ordering::SeqCst), 1);
        drop(guard(&backend));
        settle().await;
        assert_eq!(backend.cancels.load(Ordering::SeqCst), 2);
        assert_eq!(backend.cleanups.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn reports_failed_attempt() {
        let result = wait_channel(
            || async { Err(BackendError::Conflict("pod pending".to_string())) },
            || async {
                Ok(AttemptStatus {
                    phase: AttemptPhase::SystemError {
                        reason: "image pull failed".to_string(),
                    },
                    backend_ref: "pod".to_string(),
                    started_at_ms: None,
                    finished_at_ms: None,
                    detail: None,
                })
            },
        )
        .await;
        assert!(
            matches!(result, Err(WorkflowError::Crashed(reason)) if reason.contains("image pull failed"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bounds_channel_open() {
        let start = tokio::time::Instant::now();
        let result = wait_channel(std::future::pending, || async {
            panic!("status follows a retryable open")
        })
        .await;
        assert!(
            matches!(result, Err(WorkflowError::Crashed(reason)) if reason.contains("timed out"))
        );
        assert_eq!(start.elapsed(), Duration::from_secs(60));
    }
}
