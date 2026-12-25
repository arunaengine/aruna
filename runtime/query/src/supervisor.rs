//! Starts one worker process per query task, bounded by per-class slots and one memory budget,
//! and hands each worker a loopback credential that is revoked when the worker ends.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::io::Read;
use std::path::PathBuf;
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aruna_core::query::{
    QueryCredential, QueryCredentialRegistrar, QueryError, QueryGrant, QueryOutput, QueryRunner,
    QueryTask, WorkClass,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::{info, warn};

use crate::confine::{Confinement, confine, enforced};
use crate::frames::{
    BUILD_ID, Hello, WorkerLimits, WorkerReply, WorkerRequest, read_frame, write_frame,
};
use crate::worker::{EXIT_MEMORY, WORKER_COMMAND};

const MIB: u64 = 1 << 20;
/// Resident memory a worker may use beyond its DataFusion pool: runtime, buffers and clients.
const RESIDENT_HEADROOM: u64 = 256 * MIB;
/// Stderr kept from a worker that ended without an answer, for the log.
const STDERR_TAIL: usize = 8 * 1024;
/// How long a worker that answered may take to exit before it is killed.
const EXIT_GRACE: Duration = Duration::from_secs(2);
/// How long table work waits for a slot and memory: longer than the SQL that holds them may run.
const ADMIT_WAIT: Duration = Duration::from_secs(60);

/// Slots, deadline and DataFusion pool of one work class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClassLimits {
    pub slots: usize,
    pub deadline: Duration,
    pub memory_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SupervisorConfig {
    /// The binary workers re-execute: this process's own executable.
    pub executable: PathBuf,
    /// The loopback S3 endpoint workers read and write through.
    pub endpoint: String,
    /// Parent of the private spill directory of each worker.
    pub spill_root: PathBuf,
    /// Resident memory of all workers together.
    pub budget_bytes: u64,
    /// Resident memory a worker may use beyond its pool before its watchdog ends it.
    pub headroom_bytes: u64,
    pub spill_bytes: u64,
    pub classes: HashMap<WorkClass, ClassLimits>,
}

impl SupervisorConfig {
    /// Server defaults: four SQL slots of 30 s, and slots reserved for catalog and maintenance.
    pub fn server(executable: PathBuf, endpoint: String, spill_root: PathBuf) -> Self {
        Self::with_slots(executable, endpoint, spill_root, 4, 4 << 30)
    }

    /// Desktop defaults: two SQL slots and a smaller budget.
    pub fn desktop(executable: PathBuf, endpoint: String, spill_root: PathBuf) -> Self {
        Self::with_slots(executable, endpoint, spill_root, 2, 512 * MIB)
    }

    fn with_slots(
        executable: PathBuf,
        endpoint: String,
        spill_root: PathBuf,
        interactive: usize,
        budget_bytes: u64,
    ) -> Self {
        let class = |slots, seconds, memory_bytes| ClassLimits {
            slots,
            deadline: Duration::from_secs(seconds),
            memory_bytes,
        };
        let pool = (budget_bytes / 4).max(64 * MIB);
        let classes = HashMap::from([
            (WorkClass::Interactive, class(interactive, 30, pool)),
            (WorkClass::Catalog, class(4, 5, 64 * MIB)),
            (WorkClass::Maintenance, class(2, 300, pool)),
        ]);
        Self {
            executable,
            endpoint,
            spill_root,
            budget_bytes,
            headroom_bytes: RESIDENT_HEADROOM,
            spill_bytes: 2 << 30,
            classes,
        }
    }
}

/// The credential of one worker; revoked when dropped, whatever ended the worker.
struct CredentialLease {
    registrar: Arc<dyn QueryCredentialRegistrar>,
    credential: QueryCredential,
}

impl Drop for CredentialLease {
    fn drop(&mut self) {
        self.registrar.revoke(&self.credential.access_key);
    }
}

pub struct QuerySupervisor {
    config: SupervisorConfig,
    registrar: Arc<dyn QueryCredentialRegistrar>,
    slots: HashMap<WorkClass, Arc<Semaphore>>,
    /// Resident memory of the running workers, in MiB permits.
    budget: Arc<Semaphore>,
}

impl QuerySupervisor {
    pub fn new(config: SupervisorConfig, registrar: Arc<dyn QueryCredentialRegistrar>) -> Self {
        let slots = (config.classes.iter())
            .map(|(class, limits)| (*class, Arc::new(Semaphore::new(limits.slots))))
            .collect();
        let budget = usize::try_from(config.budget_bytes / MIB).unwrap_or(usize::MAX);
        if !enforced() {
            info!(
                "Query workers run without an operating system memory limit: this cgroup is not \
                 delegated, so their pool, resident watchdog and deadline bound them"
            );
        }
        Self {
            config,
            registrar,
            slots,
            budget: Arc::new(Semaphore::new(budget.min(Semaphore::MAX_PERMITS))),
        }
    }

    /// The slot and the memory a task of `class` holds while its worker runs. SQL is refused at
    /// once when either is taken; table work waits for the SQL and the commits before it.
    async fn admit(
        &self,
        class: WorkClass,
        limits: &ClassLimits,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), QueryError> {
        let slots = self.slots.get(&class).ok_or(QueryError::Busy)?.clone();
        let budget = self.budget.clone();
        let mib = (limits.memory_bytes + self.config.headroom_bytes).div_ceil(MIB);
        let mib = u32::try_from(mib).map_err(|_| QueryError::Busy)?;
        let permits = match class {
            WorkClass::Interactive => (slots.try_acquire_owned().ok())
                .and_then(|slot| Some((slot, budget.try_acquire_many_owned(mib).ok()?))),
            WorkClass::Catalog | WorkClass::Maintenance => {
                let permits = async {
                    let slot = slots.acquire_owned().await.ok()?;
                    Some((slot, budget.acquire_many_owned(mib).await.ok()?))
                };
                (tokio::time::timeout(ADMIT_WAIT, permits).await.ok()).flatten()
            }
        };
        permits.ok_or(QueryError::Busy)
    }
}

#[async_trait::async_trait]
impl QueryRunner for QuerySupervisor {
    async fn run(
        &self,
        class: WorkClass,
        grant: QueryGrant,
        task: QueryTask,
    ) -> Result<QueryOutput, QueryError> {
        let limits = self.config.classes.get(&class).cloned();
        let limits = limits.ok_or(QueryError::Busy)?;
        let _permits = self.admit(class, &limits).await?;
        let unavailable = |error: std::io::Error| QueryError::Unavailable(error.to_string());
        std::fs::create_dir_all(&self.config.spill_root).map_err(unavailable)?;
        let mut spill = tempfile::Builder::new();
        let spill = spill.prefix("query-").tempdir_in(&self.config.spill_root);
        let spill = spill.map_err(unavailable)?;
        let lease = CredentialLease {
            registrar: self.registrar.clone(),
            credential: self.registrar.register(grant),
        };
        let request = WorkerRequest {
            endpoint: self.config.endpoint.clone(),
            credential: lease.credential.clone(),
            limits: WorkerLimits {
                memory_bytes: limits.memory_bytes,
                resident_bytes: limits.memory_bytes + self.config.headroom_bytes,
                spill_bytes: self.config.spill_bytes,
                spill_dir: spill.path().display().to_string(),
            },
            task,
        };
        let reply = run_worker(&self.config.executable, request, limits.deadline).await;
        drop(lease);
        drop(spill);
        reply
    }
}

/// A running worker. A caller that goes away drops it, which kills and collects the process
/// before its confinement is removed; after a finished run it has ended already.
struct Worker {
    child: Arc<Mutex<Child>>,
    confinement: Option<Confinement>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let (child, confinement) = (self.child.clone(), self.confinement.take());
        // Waiting for the exit here would block the runtime thread the caller was dropped on.
        let _ = std::thread::Builder::new().spawn(move || {
            reap(&child, false);
            drop(confinement);
        });
    }
}

/// A worker's process with only the control pipe and stderr; no variable of the node reaches it.
fn worker_command(executable: &PathBuf) -> Command {
    let mut command = Command::new(executable);
    command.arg(WORKER_COMMAND).env_clear();
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // Winsock needs SystemRoot; CREATE_NO_WINDOW keeps a console from opening.
        if let Some(root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", root);
        }
        command.creation_flags(0x0800_0000);
    }
    command
}

async fn run_worker(
    executable: &PathBuf,
    request: WorkerRequest,
    deadline: Duration,
) -> Result<QueryOutput, QueryError> {
    let unavailable = |error: std::io::Error| QueryError::Unavailable(error.to_string());
    // Rust opens every other descriptor close-on-exec, so the pipes are all the child inherits.
    let mut child = worker_command(executable).spawn().map_err(unavailable)?;
    // The worker is confined before it is sent anything; it holds no credential until then.
    let confinement = match confine(&child, request.limits.resident_bytes) {
        Ok(confinement) => confinement,
        Err(error) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(QueryError::Unavailable(format!(
                "the worker was not confined: {error}"
            )));
        }
    };
    let pipes = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let (Some(input), Some(output), Some(errors)) = pipes else {
        let _ = child.kill();
        return Err(QueryError::Unavailable(
            "the worker pipes are missing".to_string(),
        ));
    };
    let worker = Worker {
        child: Arc::new(Mutex::new(child)),
        confinement: Some(confinement),
    };
    let stderr = std::thread::spawn(move || stderr_tail(errors));
    let exchange = tokio::task::spawn_blocking(move || exchange(input, output, &request));
    let reply = match tokio::time::timeout(deadline, exchange).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(error)) => Err(QueryError::Unavailable(error.to_string())),
        Err(_) => Err(QueryError::Deadline),
    };
    let (reaped, grace) = (worker.child.clone(), reply != Err(QueryError::Deadline));
    let reap = tokio::task::spawn_blocking(move || reap(&reaped, grace));
    let status = reap.await.ok().flatten();
    if let Err(QueryError::Unavailable(reason)) = &reply {
        let tail = stderr.join().unwrap_or_default();
        warn!(%reason, stderr = %tail, "A query worker ended without an answer");
        let confinement = worker.confinement.as_ref();
        if status.and_then(|status| status.code()) == Some(EXIT_MEMORY)
            || confinement.is_some_and(Confinement::limit_reached)
        {
            let reason = "the query needs more memory than a worker may use; run large queries \
                          as compute jobs";
            return Err(QueryError::Failed(reason.to_string()));
        }
    }
    reply
}

/// The handshake, the request and the reply; a worker that dies reads as an ended pipe.
fn exchange(
    mut input: ChildStdin,
    mut output: ChildStdout,
    request: &WorkerRequest,
) -> WorkerReply {
    let ended = |reason: &str| QueryError::Unavailable(reason.to_string());
    let hello: Hello = read_frame(&mut output).map_err(|_| ended("the worker did not start"))?;
    if hello.build != BUILD_ID {
        return Err(ended("the worker reported another build"));
    }
    write_frame(&mut input, request).map_err(|_| ended("the worker took no request"))?;
    let reply = read_frame(&mut output).map_err(|_| ended("the worker ended without an answer"));
    drop(input);
    reply?
}

/// Waits briefly for a worker that answered, then kills whatever is still running; a worker
/// past its deadline is killed at once. Answers how a worker ended that was not killed here.
fn reap(child: &Mutex<Child>, grace: bool) -> Option<ExitStatus> {
    let mut child = child.lock().ok()?;
    let started = std::time::Instant::now();
    while grace && started.elapsed() < EXIT_GRACE {
        if let Ok(Some(status)) = child.try_wait() {
            return Some(status);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = child.kill();
    let _ = child.wait();
    None
}

fn stderr_tail(mut errors: ChildStderr) -> String {
    let mut tail = Vec::new();
    let mut chunk = [0u8; 1024];
    while let Ok(read) = errors.read(&mut chunk) {
        if read == 0 {
            break;
        }
        tail.extend_from_slice(&chunk[..read]);
        let excess = tail.len().saturating_sub(STDERR_TAIL);
        tail.drain(..excess);
    }
    String::from_utf8_lossy(&tail).into_owned()
}

#[cfg(all(test, unix))]
#[path = "supervisor_tests.rs"]
mod tests;
