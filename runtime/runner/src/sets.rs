//! Drives the members of a set side by side, joins their storage calls and lets graph calls that
//! run at the same time end together.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use aruna_blob::blob::group::GroupHold;
use aruna_core::events::GroupResult;
use aruna_storage::storage::joined::{JoinedCalls, Waiting};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use tokio::sync::{Semaphore, oneshot};

use super::DriverContext;
use super::groups::GroupRun;

/// How long finished graph calls wait for one that still runs.
const GRAPH_WAIT: Duration = Duration::from_millis(50);

tokio::task_local! {
    static GRAPH_CALLS: Arc<GraphCalls>;
}

/// The graph calls of one set: at most as many as `slots` run, and those that finished wait for
/// the others.
#[derive(Debug)]
struct GraphCalls {
    slots: Semaphore,
    asked: Mutex<Asked>,
}

#[derive(Debug, Default)]
struct Asked {
    open: usize,
    finished: Vec<oneshot::Sender<()>>,
}

impl GraphCalls {
    fn new(limit: usize) -> Self {
        Self {
            slots: Semaphore::new(limit.max(1)),
            asked: Mutex::default(),
        }
    }

    fn locked(&self) -> MutexGuard<'_, Asked> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Lets the finished calls go on, `late` also while others run.
    fn release(&self, late: bool) -> bool {
        let mut asked = self.locked();
        let done = !asked.finished.is_empty() && (late || asked.open == 0);
        if done {
            for finished in asked.finished.drain(..) {
                let _ = finished.send(());
            }
        }
        done
    }

    fn waits(&self) -> bool {
        !self.locked().finished.is_empty()
    }
}

/// One graph call that is not finished; dropped, it no longer holds the others.
struct OpenCall<'a>(&'a GraphCalls);

impl Drop for OpenCall<'_> {
    fn drop(&mut self) {
        self.0.locked().open -= 1;
    }
}

/// Runs one graph call. In a set it ends together with the others that run at the same time, so
/// the storage calls after it are joined again.
pub(crate) async fn graph_call<F: Future>(call: F) -> F::Output {
    let Ok(calls) = GRAPH_CALLS.try_with(Arc::clone) else {
        return call.await;
    };
    calls.locked().open += 1;
    let open = OpenCall(&calls);
    let slot = calls.slots.acquire().await;
    let event = call.await;
    drop((slot, open));
    let (finished, released) = oneshot::channel();
    calls.locked().finished.push(finished);
    let _ = released.await;
    event
}

/// Runs every member of a set, with at most `limit` graph calls at once, and returns the results
/// in emission order. Whatever some members wait for is sent once no member can go on, so none
/// of them waits for another one's work. Boxed, so other groups do not carry its size.
pub(super) fn run_set<'a>(
    run: &'a mut GroupRun<'_>,
    holds: &'a mut Vec<GroupHold>,
    context: &'a DriverContext,
    limit: usize,
) -> BoxFuture<'a, Vec<GroupResult>> {
    let joined = Arc::new(JoinedCalls::default());
    let graph = Arc::new(GraphCalls::new(limit));
    // Without `unconstrained` the scheduler would cut each round after a share of the members.
    Box::pin(tokio::task::unconstrained(async move {
        let members = advance(run, holds, context, (&joined, &graph));
        let members = joined.scope(members);
        GRAPH_CALLS.scope(Arc::clone(&graph), members).await
    }))
}

/// What woke a set.
enum Round {
    /// A member ended.
    Ended(usize, GroupResult),
    /// Every member waits, some of them for these storage calls.
    Asked(Vec<Waiting>),
    /// Some members can go on.
    Answered,
}

async fn advance(
    run: &mut GroupRun<'_>,
    holds: &mut Vec<GroupHold>,
    context: &DriverContext,
    (joined, graph): (&JoinedCalls, &GraphCalls),
) -> Vec<GroupResult> {
    let mut results = run.unfinished();
    let mut answers = FuturesUnordered::new();
    loop {
        run.fill(holds);
        if run.idle() {
            return results;
        }
        let mut late = pin!(tokio::time::sleep(GRAPH_WAIT));
        // One poll looks at everything, since a member that goes on may only ask for more.
        let round = poll_fn(|cx| {
            if let Poll::Ready(Some((index, result))) = run.poll_next(cx) {
                return Poll::Ready(Round::Ended(index, result));
            }
            if !answers.is_empty() && answers.poll_next_unpin(cx).is_ready() {
                return Poll::Ready(Round::Answered);
            }
            let calls = joined.take();
            if !calls.is_empty() {
                return Poll::Ready(Round::Asked(calls));
            }
            let waited = graph.waits() && late.as_mut().poll(cx).is_ready();
            match graph.release(waited) {
                true => Poll::Ready(Round::Answered),
                false => Poll::Pending,
            }
        });
        match round.await {
            Round::Ended(index, result) => {
                if let Some(slot) = results.get_mut(index) {
                    *slot = result;
                }
            }
            Round::Asked(calls) => answers.push(context.storage_handle.answer_set(calls)),
            Round::Answered => {}
        }
    }
}

#[cfg(test)]
#[path = "sets_tests.rs"]
mod tests;
