//! Holds creates back while this node builds graphs slower than new documents arrive.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use aruna_core::metadata::MetadataError;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::{Instant, timeout};

/// Creates wait once a document waits this long for its graph.
const SLOW_MS: u64 = 1_000;
const SLOW: Duration = Duration::from_millis(SLOW_MS);
/// Turns of [`SLOW`] a create waits before it is refused.
const WAIT_TURNS: u32 = 5;
/// Creates that go on between two batches at most. These are two full batches, and as many
/// commits as the storage takes at once, so the drain still gets its turns.
const UNBUILT_CREATES: u64 = 1_024;
/// Forwarded creates that wait at once. Each holds one of the 100 streams that a connection has
/// by default, and the reads of the same node need some of them.
const FORWARDED_WAITS: usize = 64;

/// The line of the creates that wait, and what the drain said last.
pub(crate) struct CreateGate {
    state: Mutex<GateState>,
    forwarded: Semaphore,
}

#[derive(Default)]
struct GateState {
    /// The waiting creates in the order in which they came.
    line: VecDeque<oneshot::Sender<()>>,
    /// How long the newest create of the last batch had waited for its graph.
    lag_ms: u64,
    /// When the last create went on.
    passed: Option<Instant>,
    /// Creates that went on since the last batch.
    unbuilt: u64,
}

impl CreateGate {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::default(),
            forwarded: Semaphore::new(FORWARDED_WAITS),
        }
    }

    /// Lets a create go on at once, or once it is its turn. After [`WAIT_TURNS`] it is refused if
    /// it is `refusable`; any other one, such as that of a job, goes on then.
    pub(crate) async fn enter(
        &self,
        forwarded: bool,
        refusable: bool,
    ) -> Result<(), MetadataError> {
        let Some(mut turn) = self.state().join() else {
            return Ok(());
        };
        let end = match refusable {
            true => Err(MetadataError::NodeBusy),
            false => Ok(()),
        };
        let place = forwarded.then(|| self.forwarded.try_acquire());
        if matches!(place, Some(Err(_))) {
            return end;
        }
        for _ in 0..WAIT_TURNS {
            if timeout(SLOW, &mut turn).await.is_ok() {
                return Ok(());
            }
            self.state().probe();
        }
        turn.try_recv().or(end)
    }

    /// Notes a batch with `count` graphs of creates, the newest of which had waited `lag_ms`.
    /// About as many waiting creates go on, more while the lag is short, so the queue stays even.
    pub(crate) fn built(&self, count: u64, lag_ms: u64) {
        let mut state = self.state();
        state.lag_ms = lag_ms;
        state.unbuilt = 0;
        let early = SLOW_MS.saturating_sub(lag_ms);
        state.release((2 * count * early).div_ceil(SLOW_MS));
    }

    /// Notes that a create that went on stored no document, so no graph will follow. The next one
    /// takes its place.
    pub(crate) fn failed(&self) {
        let mut state = self.state();
        state.unbuilt = state.unbuilt.saturating_sub(1);
        state.release(1);
    }

    fn state(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(|lock| lock.into_inner())
    }
}

impl GateState {
    /// The place in the line of a create that has to wait.
    fn join(&mut self) -> Option<oneshot::Receiver<()>> {
        while self.line.front().is_some_and(oneshot::Sender::is_closed) {
            self.line.pop_front();
        }
        let free = self.lag_ms < SLOW_MS && self.unbuilt < UNBUILT_CREATES;
        if self.line.is_empty() && (free || self.quiet()) {
            self.pass();
            return None;
        }
        let (go, turn) = oneshot::channel();
        self.line.push_back(go);
        Some(turn)
    }

    fn pass(&mut self) {
        self.passed = Some(Instant::now());
        self.unbuilt += 1;
    }

    /// Whether no create went on for [`SLOW`]. The next one then shows how the drain does.
    fn quiet(&self) -> bool {
        self.passed.is_none_or(|passed| passed.elapsed() >= SLOW)
    }

    fn probe(&mut self) {
        if self.quiet() {
            self.release(1);
        }
    }

    /// Lets the next `count` creates go on that still wait.
    fn release(&mut self, mut count: u64) {
        while count > 0
            && let Some(turn) = self.line.pop_front()
        {
            if turn.send(()).is_ok() {
                self.pass();
                count -= 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use futures_util::future::join_all;

    /// The creates of a line, each with its answer once it has one.
    struct Line<'a>(Vec<futures_util::future::BoxFuture<'a, Result<(), MetadataError>>>);

    impl<'a> Line<'a> {
        fn waiting(gate: &'a CreateGate, count: usize) -> Self {
            let mut line = Self(
                (0..count)
                    .map(|_| gate.enter(false, true).boxed())
                    .collect(),
            );
            assert_eq!(line.passed(), Vec::<usize>::new());
            line
        }

        /// The places of the creates that went on since the last call.
        fn passed(&mut self) -> Vec<usize> {
            let turns = self.0.iter_mut().enumerate();
            let passed: Vec<usize> = turns
                .filter_map(|(place, turn)| (turn.now_or_never()?.is_ok()).then_some(place))
                .collect();
            for place in &passed {
                self.0[*place] = std::future::pending().boxed();
            }
            passed
        }
    }

    /// A gate whose last batch was `lag_ms` late, right after a create went on.
    fn gate(lag_ms: u64) -> CreateGate {
        let gate = CreateGate::new();
        assert_eq!(gate.enter(false, true).now_or_never(), Some(Ok(())));
        gate.built(1, lag_ms);
        gate
    }

    #[tokio::test(start_paused = true)]
    async fn short_lag_passes() {
        let gate = gate(SLOW_MS - 1);
        for _ in 0..1_000 {
            assert_eq!(gate.enter(false, true).now_or_never(), Some(Ok(())));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn batches_release_order() {
        let gate = gate(SLOW_MS);
        let mut line = Line::waiting(&gate, 6);
        // A late batch lets none go on, a batch in half the time as many as it built.
        gate.built(4, SLOW_MS);
        assert!(line.passed().is_empty());
        gate.built(2, SLOW_MS / 2);
        assert_eq!(line.passed(), [0, 1]);
        // The node keeps up again, but a new create still comes after the waiting ones.
        let mut late = gate.enter(false, true).boxed();
        assert_eq!((&mut late).now_or_never(), None);
        gate.built(2, 0);
        assert_eq!(line.passed(), [2, 3, 4, 5]);
        assert_eq!((&mut late).now_or_never(), None);
        gate.built(1, 0);
        assert_eq!(late.await, Ok(()));
        assert_eq!(gate.enter(false, true).now_or_never(), Some(Ok(())));
    }

    #[tokio::test(start_paused = true)]
    async fn batch_must_end() {
        // However many creates come at once, only so many go on before a batch has ended.
        let gate = gate(0);
        for _ in 0..UNBUILT_CREATES {
            assert_eq!(gate.enter(false, true).now_or_never(), Some(Ok(())));
        }
        let mut line = Line::waiting(&gate, 3);
        gate.built(1, 0);
        assert_eq!(line.passed(), [0, 1]);
        gate.built(1, 0);
        assert_eq!(line.passed(), [2]);
        // Failed creates never get a graph, so any number of them holds nobody back.
        for _ in 0..UNBUILT_CREATES * 2 {
            assert_eq!(gate.enter(false, true).now_or_never(), Some(Ok(())));
            gate.failed();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failures_release_waiters() {
        // Another node stores all of these documents, so no batch follows on this one.
        let gate = gate(0);
        for _ in 0..UNBUILT_CREATES {
            assert_eq!(gate.enter(false, true).now_or_never(), Some(Ok(())));
        }
        let mut line = Line::waiting(&gate, 8);
        gate.failed();
        assert_eq!(line.passed(), [0]);
        for _ in 0..UNBUILT_CREATES {
            gate.failed();
        }
        assert_eq!(line.passed(), [1, 2, 3, 4, 5, 6, 7]);
    }

    #[tokio::test(start_paused = true)]
    async fn long_wait_refused() {
        let gate = gate(SLOW_MS);
        let start = Instant::now();
        let answers = join_all((0..20).map(|_| async {
            let answer = gate.enter(false, true).await;
            (answer, start.elapsed())
        }))
        .await;
        // Without a batch one create per second still goes on, the first ones first.
        let passed = answers.iter().take_while(|(answer, _)| answer.is_ok());
        assert!((4..=5).contains(&passed.count()));
        for (answer, waited) in &answers[5..] {
            assert_eq!(*answer, Err(MetadataError::NodeBusy));
            assert_eq!(*waited, SLOW * WAIT_TURNS);
        }
        // Those that gave up hold no place, so the next one goes on once it is quiet.
        tokio::time::advance(SLOW).await;
        assert_eq!(gate.enter(false, true).now_or_never(), Some(Ok(())));
    }

    #[tokio::test(start_paused = true)]
    async fn job_goes_on() {
        let gate = gate(SLOW_MS);
        let start = Instant::now();
        let requests = join_all((0..20).map(|_| gate.enter(false, true)));
        let job = async { (gate.enter(false, false).await, start.elapsed()) };
        let (requests, job) = tokio::join!(requests, job);
        assert_eq!(requests.last(), Some(&Err(MetadataError::NodeBusy)));
        assert_eq!(job, (Ok(()), SLOW * WAIT_TURNS));
    }

    #[tokio::test(start_paused = true)]
    async fn forwards_leave_streams() {
        let gate = gate(SLOW_MS);
        let _local = Line::waiting(&gate, 3);
        let mut line: Vec<_> = (0..FORWARDED_WAITS)
            .map(|_| gate.enter(true, true).boxed())
            .collect();
        assert!(line.iter_mut().all(|turn| turn.now_or_never().is_none()));
        let busy = Some(Err(MetadataError::NodeBusy));
        assert_eq!(gate.enter(true, true).now_or_never(), busy);
        assert_eq!(gate.enter(true, false).now_or_never(), Some(Ok(())));
        assert_eq!(gate.enter(false, true).now_or_never(), None);
        line.pop();
        assert_eq!(gate.enter(true, true).now_or_never(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn forwards_leave_capacity() {
        // One node with the 100 streams of its connection cannot fill all of them.
        let gate = gate(SLOW_MS);
        let mut line: Vec<_> = (0..100).map(|_| gate.enter(true, true).boxed()).collect();
        let answers = line.iter_mut().filter_map(FutureExt::now_or_never);
        assert_eq!(answers.count(), 100 - FORWARDED_WAITS);
    }
}
