//! Warm preflight coordinators: a bounded number answer at once, each is reused until it served
//! its request count, and one that fails, times out or ends is dropped and started anew.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use aruna_core::workflow::WorkflowError;
use aruna_workflow_contract::{
    ContractError, CoordinatorMode, HostToCoordinator, PreflightKind, PreflightResult,
    encode_message,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::channel::Connection;
use crate::transport::CoordinatorTransport;

/// One warm coordinator and how many requests it served.
struct Worker {
    connection: Connection,
    served: u64,
}

/// The preflight coordinators of a node.
pub struct PreflightPool {
    transport: Arc<dyn CoordinatorTransport>,
    permits: Semaphore,
    idle: Mutex<Vec<Worker>>,
    timeout: Duration,
    recycle_after: u64,
    next_request: AtomicU64,
    started: AtomicU64,
}

impl PreflightPool {
    pub fn new(
        transport: Arc<dyn CoordinatorTransport>,
        workers: usize,
        timeout: Duration,
        recycle_after: u64,
    ) -> Self {
        Self {
            transport,
            permits: Semaphore::new(workers.max(1)),
            idle: Mutex::new(Vec::new()),
            timeout,
            recycle_after: recycle_after.max(1),
            next_request: AtomicU64::new(1),
            started: AtomicU64::new(0),
        }
    }

    /// How many coordinators this pool started, for its tests and metrics.
    pub fn started(&self) -> u64 {
        self.started.load(Ordering::SeqCst)
    }

    /// Answers one request. A warm coordinator that turns out to be gone is replaced once.
    pub async fn request(&self, kind: PreflightKind) -> Result<PreflightResult, WorkflowError> {
        let probe = HostToCoordinator::PreflightRequest {
            request_id: u64::MAX,
            kind: kind.clone(),
        };
        if let Err(error) = encode_message(&probe) {
            return Err(WorkflowError::Refused(ContractError::invalid(
                error.to_string(),
            )));
        }
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| WorkflowError::Unavailable)?;
        let warm = self.idle().pop();
        let reused = warm.is_some();
        let worker = match warm {
            Some(worker) => worker,
            None => self.spawn().await?,
        };
        match self.ask(worker, kind.clone()).await {
            Err(WorkflowError::Crashed(reason)) if reused => {
                tracing::debug!(%reason, "a warm preflight coordinator was gone");
                let worker = self.spawn().await?;
                self.ask(worker, kind).await
            }
            answered => answered,
        }
    }

    async fn ask(
        &self,
        mut worker: Worker,
        kind: PreflightKind,
    ) -> Result<PreflightResult, WorkflowError> {
        let request_id = self.next_request.fetch_add(1, Ordering::SeqCst);
        let asked =
            tokio::time::timeout(self.timeout, worker.connection.preflight(request_id, kind));
        let result = match asked.await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(self.timed_out()),
        };
        worker.served += 1;
        // Checked under the idle lock, so a shutdown that drained the pool sees every worker.
        let closing = {
            let mut idle = self.idle();
            match (self.permits.is_closed(), worker.served < self.recycle_after) {
                (true, _) => Some(worker),
                (false, true) => {
                    idle.push(worker);
                    None
                }
                (false, false) => None,
            }
        };
        if let Some(worker) = closing {
            worker.connection.close().await;
        }
        result.map_err(WorkflowError::Refused)
    }

    /// Refuses new requests and ends every idle coordinator, waiting for each. A request in
    /// flight ends its coordinator when it returns.
    pub async fn shutdown(&self) {
        self.permits.close();
        let idle = std::mem::take(&mut *self.idle());
        let mut closing = JoinSet::new();
        for worker in idle {
            closing.spawn(worker.connection.close());
        }
        closing.join_all().await;
    }

    /// Starts and greets a new coordinator within the request timeout.
    async fn spawn(&self) -> Result<Worker, WorkflowError> {
        let number = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        let start = async {
            let mut connection = Connection::new(self.transport.start().await?);
            let name = format!("preflight-{number}");
            connection
                .greet(CoordinatorMode::Preflight, &name, "")
                .await?;
            Ok(Worker {
                connection,
                served: 0,
            })
        };
        match tokio::time::timeout(self.timeout, start).await {
            Ok(started) => started,
            Err(_) => Err(self.timed_out()),
        }
    }

    fn timed_out(&self) -> WorkflowError {
        WorkflowError::Timeout {
            seconds: self.timeout.as_secs(),
        }
    }

    fn idle(&self) -> std::sync::MutexGuard<'_, Vec<Worker>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use aruna_core::workflow::WorkflowError;
    use aruna_workflow_contract::preflight::{SourceFile, WorkflowLanguage, WorkflowSource};
    use aruna_workflow_contract::{ContractError, PreflightKind};
    use async_trait::async_trait;

    use super::PreflightPool;
    use crate::transport::{Attempt, CoordinatorTransport};

    struct NeverStarts;

    #[async_trait]
    impl CoordinatorTransport for NeverStarts {
        async fn start(&self) -> Result<Attempt, WorkflowError> {
            panic!("oversized request must not spawn a coordinator")
        }
    }

    #[tokio::test]
    async fn refuses_oversized_preflight() {
        let pool = PreflightPool::new(Arc::new(NeverStarts), 1, Duration::from_secs(5), 1);
        let huge = PreflightKind::Check {
            source: WorkflowSource {
                files: vec![SourceFile {
                    path: "hello.cwl".into(),
                    content: vec![b'a'; 7 * 1024 * 1024],
                    executable: false,
                }],
            },
            language: Some(WorkflowLanguage::Cwl),
            entrypoint: "hello.cwl".into(),
        };
        let error = pool.request(huge).await.unwrap_err();
        assert!(
            matches!(error, WorkflowError::Refused(ContractError::Invalid { .. })),
            "{error:?}"
        );
        assert_eq!(pool.started(), 0);
    }
}
