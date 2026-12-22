//! Tries every fault at every storage call of an action, lets the node recover and checks what is
//! left, for tests only.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::path::Path;

use aruna_core::effects::StorageEffect;
use aruna_storage::storage::faults::{Fault, WatchedCall};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use tokio::runtime::Builder;

use crate::driver::DriverContext;

/// An action and what must hold after any single fault inside it. The explorer runs each fault
/// on a store of its own, so a scenario keeps nothing between the methods but fixed ids.
pub trait Scenario: Sync {
    /// The context of a node on `storage` with its files below `files`; it is built again after a
    /// crash, over the same files.
    fn context(&self, storage: StorageHandle, files: &Path) -> impl Future<Output = DriverContext>;

    /// Stores what the action needs.
    fn seed(&self, context: &DriverContext) -> impl Future<Output = ()>;

    /// Runs the action once; its caller heard success, or this refusal.
    fn act(&self, context: &DriverContext) -> impl Future<Output = Result<(), String>>;

    /// Runs what a start and the timers of the node run, until nothing is due.
    fn recover(&self, context: &DriverContext) -> impl Future<Output = ()>;

    /// What is wrong with the stored state and `files`, given whether the caller heard success.
    fn check(
        &self,
        context: &DriverContext,
        files: &Path,
        acknowledged: bool,
    ) -> impl Future<Output = Vec<String>>;
}

/// A fault that left something wrong. `call` and `fault` run the same case again with [`replay`].
#[derive(Debug, PartialEq)]
pub struct Finding {
    pub call: usize,
    pub kind: &'static str,
    pub fault: Option<Fault>,
    pub acknowledged: bool,
    pub problems: Vec<String>,
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let heard = match self.acknowledged {
            true => "acknowledged",
            false => "refused",
        };
        write!(f, "call {} ({}), ", self.call, self.kind)?;
        match self.fault {
            Some(fault) => write!(f, "{fault:?}, {heard}: ")?,
            None => write!(f, "no fault, {heard}: ")?,
        }
        f.write_str(&self.problems.join("; "))
    }
}

/// Runs the action without a fault, then once for each fault at each of its storage calls.
pub async fn explore(scenario: &impl Scenario) -> Vec<Finding> {
    let (calls, clean) = run_case(scenario, None).await;
    let mut findings: Vec<_> = clean.into_iter().collect();
    for (at, call) in calls.iter().enumerate() {
        for fault in call.faults() {
            findings.extend(replay(scenario, at, fault).await);
        }
    }
    findings
}

/// Runs the one case of a [`Finding`].
pub async fn replay(scenario: &impl Scenario, call: usize, fault: Fault) -> Option<Finding> {
    run_case(scenario, Some((call, fault))).await.1
}

/// Panics with every finding of `scenario`, one per line.
pub async fn assert_sound(scenario: &impl Scenario) {
    let findings = explore(scenario).await;
    let lines: Vec<_> = findings.iter().map(ToString::to_string).collect();
    assert!(
        lines.is_empty(),
        "{} faults left something wrong:\n{}",
        lines.len(),
        lines.join("\n")
    );
}

async fn run_case(
    scenario: &impl Scenario,
    armed: Option<(usize, Fault)>,
) -> (Vec<WatchedCall>, Option<Finding>) {
    let files = tempfile::tempdir().expect("a folder for the files of the case");
    let storage = MemoryStorage::open();
    let (calls, answer) = run_alone(async || {
        let context = scenario.context(storage.clone(), files.path()).await;
        scenario.seed(&context).await;
        MemoryStorage::watch(&storage, armed);
        let mut answer = None;
        let action = async {
            answer = Some(scenario.act(&context).await);
            settle(&storage).await;
        };
        tokio::select! {
            () = action => {}
            () = MemoryStorage::crashed(&storage) => {}
        }
        (MemoryStorage::watched(&storage), answer)
    });
    let acknowledged = matches!(answer, Some(Ok(())));

    // Only a crash ends the node; after another fault the same node goes on.
    let storage = match armed {
        Some((_, Fault::Crash { .. })) => MemoryStorage::reopen(&storage),
        _ => storage,
    };
    MemoryStorage::watch(&storage, None);
    let context = scenario.context(storage.clone(), files.path()).await;
    scenario.recover(&context).await;
    let recovered = MemoryStorage::rows(&storage);
    scenario.recover(&context).await;
    let again = MemoryStorage::rows(&storage);

    let mut problems = Vec::new();
    // A scenario whose action always fails would check nothing.
    if let (None, Some(Err(refusal))) = (armed, answer) {
        problems.push(format!("the action fails without a fault: {refusal}"));
    }
    if recovered != again {
        let spaces: BTreeSet<_> = (again.iter())
            .filter(|(row, value)| recovered.get(row) != Some(value))
            .chain((recovered.iter()).filter(|(row, _)| !again.contains_key(row)))
            .map(|((space, _), _)| *space)
            .collect();
        problems.push(format!("a second recovery changed rows of {spaces:?}"));
    }
    problems.extend(scenario.check(&context, files.path(), acknowledged).await);
    let finding = (!problems.is_empty()).then(|| Finding {
        call: armed.map_or(calls.len(), |(call, _)| call),
        kind: armed
            .and_then(|(call, _)| calls.get(call))
            .map_or("end", |call| call.kind),
        fault: armed.map(|(_, fault)| fault),
        acknowledged,
        problems,
    });
    (calls, finding)
}

/// Runs `work` on a thread and a runtime of its own, whose end stops every task it left running.
fn run_alone<T: Send>(work: impl AsyncFnOnce() -> T + Send) -> T {
    let run = || {
        let runtime = Builder::new_current_thread().enable_all().build();
        runtime.expect("a runtime for the case").block_on(work())
    };
    let done = std::thread::scope(|scope| scope.spawn(run).join());
    done.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// The store repeats a commit nobody heard of behind the calls that follow, so any call lets it
/// settle; a crash leaves nothing to repeat.
async fn settle(storage: &StorageHandle) {
    for _ in 0..storage.pending_transactions() {
        let read = StorageEffect::Read {
            key_space: "node_state",
            key: Vec::new().into(),
            txn_id: None,
        };
        storage.send_storage_effect(read).await;
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::calls::{IoCall, IoError, IoResult, Next};
    use aruna_core::operation::{Operation, TransactionMode};
    use aruna_core::types::Value;

    use super::*;
    use crate::driver::drive;
    use crate::testing::{read_value, test_context};

    const SPACE: &str = "node_state";

    /// Stores a value and its copy, in one transaction or as two writes.
    #[derive(Debug, PartialEq)]
    struct StorePair {
        atomic: bool,
        written: usize,
    }

    fn row(name: &str) -> (&'static str, aruna_core::types::Key, Value) {
        let value = Value::from(b"value".to_vec());
        (SPACE, name.as_bytes().to_vec().into(), value)
    }

    impl Operation for StorePair {
        type Output = ();
        type Error = IoError;

        fn transaction(&self) -> TransactionMode {
            match self.atomic {
                true => TransactionMode::Write,
                false => TransactionMode::None,
            }
        }

        fn first(&mut self) -> Result<Next<()>, IoError> {
            Ok(Next::Call(IoCall::Write(vec![row("value")])))
        }

        fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
            result.done()?;
            self.written += 1;
            match self.written {
                1 => Ok(Next::Call(IoCall::Write(vec![row("copy")]))),
                _ => Ok(Next::Done(())),
            }
        }
    }

    /// Whether the pair is stored whole or not at all.
    struct Pair {
        atomic: bool,
        /// Whether a recovery completes half a pair.
        repairs: bool,
    }

    async fn stored(context: &DriverContext, name: &str) -> bool {
        let key = name.as_bytes().to_vec();
        read_value(&context.storage_handle, SPACE, key)
            .await
            .is_some()
    }

    impl Scenario for Pair {
        async fn context(&self, storage: StorageHandle, _files: &Path) -> DriverContext {
            test_context(storage)
        }

        async fn seed(&self, _context: &DriverContext) {}

        async fn act(&self, context: &DriverContext) -> Result<(), String> {
            let store = StorePair {
                atomic: self.atomic,
                written: 0,
            };
            let stored = drive(store, context).await;
            stored.map_err(|error| error.to_string())
        }

        async fn recover(&self, context: &DriverContext) {
            if self.repairs && stored(context, "value").await && !stored(context, "copy").await {
                let store = StorePair {
                    atomic: true,
                    written: 0,
                };
                drive(store, context).await.expect("the repair is stored");
            }
        }

        async fn check(
            &self,
            context: &DriverContext,
            _files: &Path,
            acknowledged: bool,
        ) -> Vec<String> {
            let rows = (
                stored(context, "value").await,
                stored(context, "copy").await,
            );
            match rows {
                (true, true) => Vec::new(),
                (false, false) if !acknowledged => Vec::new(),
                other => vec![format!("the pair is stored as {other:?}")],
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn finds_torn_writes() {
        let torn = Pair {
            atomic: false,
            repairs: false,
        };
        let findings = explore(&torn).await;
        assert!(!findings.is_empty());
        assert!(findings.iter().all(|finding| finding.fault.is_some()));
        // The same case fails the same way when it runs alone.
        let first = &findings[0];
        let fault = first.fault.expect("the finding names its fault");
        assert_eq!(replay(&torn, first.call, fault).await.as_ref(), Some(first));
    }

    #[tokio::test(start_paused = true)]
    async fn passes_atomic_writes() {
        assert_sound(&Pair {
            atomic: true,
            repairs: false,
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn passes_repaired_writes() {
        assert_sound(&Pair {
            atomic: false,
            repairs: true,
        })
        .await;
    }
}
