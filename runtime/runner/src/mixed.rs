//! Runs a few operations on shared rows one after another in every order, then at once with their
//! storage calls interleaved by a seed, and compares what is heard and left, for tests only.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use aruna_core::operation::Operation;
use aruna_storage::storage::memory::MemoryStorage;
use byteview::ByteView;
use futures_util::future::join_all;

use crate::driver::{DriverContext, drive_retry};
use crate::testing::{RecordingTaskHandler, task_context, write_entries};

/// Longer than any timer an operation arms.
const TIMER_HORIZON: Duration = Duration::from_secs(366 * 24 * 3600);

/// One caller of a mix; it answers what it heard.
pub type Caller = Box<dyn Fn(Arc<DriverContext>) -> Pin<Box<dyn Future<Output = String>>>>;

/// A caller of the operation `build` makes, which runs it again after a lost conflict. The
/// operation may write no time and no new id, or no two runs leave the same rows.
pub fn caller<O: Operation + 'static>(build: impl Fn() -> O + Clone + 'static) -> Caller {
    Box::new(move |context| {
        let build = build.clone();
        Box::pin(async move { format!("{:?}", drive_retry(build, &context, b"mixed").await) })
    })
}

/// What the callers heard, each at its place, and the rows and open timers they left.
#[derive(Debug, PartialEq)]
pub struct Left {
    pub heard: Vec<String>,
    pub rows: BTreeMap<(&'static str, ByteView), ByteView>,
    pub timers: BTreeSet<String>,
}

/// A run at once that no order of its callers explains; `seed` alone runs it again.
#[derive(Debug, PartialEq)]
pub struct Mismatch {
    pub seed: u64,
    pub left: Left,
    pub orders: Vec<Left>,
}

/// Runs `callers` over `rows` in every order, then at once for each seed. Needs a test with
/// paused time, since every timer left open must fire.
pub async fn find_mismatch(
    rows: &[(&'static str, ByteView, ByteView)],
    callers: &[Caller],
    seeds: Range<u64>,
) -> Option<Mismatch> {
    let mut orders = Vec::new();
    for order in orders_of(callers.len()) {
        let left = run_callers(rows, callers, How::After(order)).await;
        if !orders.contains(&left) {
            orders.push(left);
        }
    }
    for seed in seeds {
        let left = run_callers(rows, callers, How::AtOnce(seed)).await;
        if !orders.contains(&left) {
            return Some(Mismatch { seed, left, orders });
        }
    }
    None
}

/// Panics when some run of `callers` at once leaves what none of their orders leaves.
pub async fn assert_ordered(
    rows: &[(&'static str, ByteView, ByteView)],
    callers: &[Caller],
    seeds: Range<u64>,
) {
    if let Some(found) = find_mismatch(rows, callers, seeds).await {
        let Mismatch { seed, left, orders } = found;
        panic!("seed {seed} left {left:#?}, not one of {orders:#?}");
    }
}

enum How {
    /// One after another, in this order.
    After(Vec<usize>),
    /// All at once, with the storage calls in the order of this seed.
    AtOnce(u64),
}

async fn run_callers(
    rows: &[(&'static str, ByteView, ByteView)],
    callers: &[Caller],
    how: How,
) -> Left {
    let storage = MemoryStorage::open();
    write_entries(&storage, rows.to_vec()).await;
    let context = task_context(storage.clone());
    let (seen, mut fired) = tokio::sync::mpsc::channel(1024);
    if let Some(tasks) = &context.task_handle {
        let handler = Arc::new(RecordingTaskHandler { seen });
        tasks.set_inbound_handler(handler).await;
    }
    let heard = match how {
        How::After(order) => {
            let mut heard = vec![String::new(); callers.len()];
            for at in order {
                heard[at] = callers[at](context.clone()).await;
            }
            heard
        }
        How::AtOnce(seed) => {
            MemoryStorage::shuffle(&storage, seed);
            join_all(callers.iter().map(|caller| caller(context.clone()))).await
        }
    };
    let mut timers = BTreeSet::new();
    let fire = async {
        while let Some(key) = fired.recv().await {
            timers.insert(format!("{key:?}"));
        }
    };
    tokio::time::timeout(TIMER_HORIZON, fire).await.ok();
    Left {
        heard,
        timers,
        rows: MemoryStorage::rows(&storage),
    }
}

/// Every order of `count` callers.
fn orders_of(count: usize) -> Vec<Vec<usize>> {
    let Some(last) = count.checked_sub(1) else {
        return vec![Vec::new()];
    };
    let shorter = orders_of(last);
    let mut orders = Vec::new();
    for order in shorter {
        for at in 0..=order.len() {
            let mut longer = order.clone();
            longer.insert(at, last);
            orders.push(longer);
        }
    }
    orders
}

#[cfg(test)]
mod tests {
    use aruna_core::calls::{IoCall, IoError, IoResult, Next};
    use aruna_core::effects::Effect;
    use aruna_core::keyspaces::{JOB_KEYSPACE, NODE_STATE_KEYSPACE};
    use aruna_core::operation::TransactionMode;
    use aruna_core::rows::{HeldChange, read_row};
    use aruna_core::task::{TaskEffect, TaskKey};
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    use super::*;

    const WORK: &[u8] = b"work";

    fn number(value: Option<ByteView>) -> u8 {
        value.map_or(0, |value| value[0])
    }

    fn counted(row: u8, count: u8) -> (&'static str, ByteView, ByteView) {
        let key = ByteView::from(vec![row]);
        (NODE_STATE_KEYSPACE, key, ByteView::from(vec![count]))
    }

    /// Moves one between two counted rows, queues work for it and arms a timer; an empty row
    /// refuses. With `safe` unset nothing protects the counts read.
    #[derive(Clone, Debug, PartialEq)]
    struct MoveOne {
        from: u8,
        to: u8,
        safe: bool,
        left: Option<u8>,
    }

    impl Operation for MoveOne {
        type Output = u8;
        type Error = IoError;

        fn transaction(&self) -> TransactionMode {
            match self.safe {
                true => TransactionMode::Write,
                false => TransactionMode::Separate,
            }
        }

        fn conflict_retries() -> u32 {
            20
        }

        fn first(&mut self) -> Result<Next<u8>, IoError> {
            let reads = [self.from, self.to].map(|row| (NODE_STATE_KEYSPACE, vec![row].into()));
            Ok(Next::Call(IoCall::Read(reads.into())))
        }

        fn next(&mut self, result: IoResult) -> Result<Next<u8>, IoError> {
            if let Some(output) = self.left {
                result.done()?;
                let arm = TaskEffect::ScheduleIdleTimer {
                    key: TaskKey::DrainDeviceIntake,
                    after: Duration::ZERO,
                };
                let calls = vec![Effect::Task(arm).into()];
                return Ok(Next::Then { output, calls });
            }
            let mut counts = result.values()?.into_iter().map(number);
            let (from, to) = (counts.next().unwrap(), counts.next().unwrap());
            let left = from
                .checked_sub(1)
                .ok_or_else(|| IoError::Codec("nothing left".to_string()))?;
            self.left = Some(left);
            let work = ByteView::from(vec![self.from, self.to]);
            Ok(Next::Call(IoCall::Write(vec![
                counted(self.from, left),
                counted(self.to, to + 1),
                (JOB_KEYSPACE, WORK.to_vec().into(), work),
            ])))
        }
    }

    /// Reads a counted row on its own and raises it only while it is as read, else starts again.
    #[derive(Clone, Debug, PartialEq)]
    struct RaiseRow {
        row: u8,
        raised: Option<u8>,
    }

    impl Operation for RaiseRow {
        type Output = u8;
        type Error = IoError;

        fn first(&mut self) -> Result<Next<u8>, IoError> {
            Ok(Next::Call(read_row(NODE_STATE_KEYSPACE, vec![self.row])))
        }

        fn next(&mut self, result: IoResult) -> Result<Next<u8>, IoError> {
            if let Some(raised) = self.raised.take() {
                return match result.child::<bool, IoError>()?? {
                    true => Ok(Next::Done(raised)),
                    false => self.first(),
                };
            }
            let seen = result.value()?;
            let raised = number(seen.clone()) + 1;
            self.raised = Some(raised);
            let change = HeldChange {
                held: vec![(NODE_STATE_KEYSPACE, vec![self.row].into(), seen)],
                writes: vec![counted(self.row, raised)],
                ..HeldChange::default()
            };
            Ok(Next::Call(change.into_call()))
        }
    }

    /// Takes the queued work, which counts only when this run removes it, else looks again.
    #[derive(Clone, Debug, PartialEq)]
    struct TakeWork(Option<ByteView>);

    impl Operation for TakeWork {
        type Output = Option<ByteView>;
        type Error = IoError;

        fn first(&mut self) -> Result<Next<Self::Output>, IoError> {
            Ok(Next::Call(read_row(JOB_KEYSPACE, WORK.to_vec())))
        }

        fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, IoError> {
            if let Some(work) = self.0.take() {
                return match result.child::<bool, IoError>()?? {
                    true => Ok(Next::Done(Some(work))),
                    false => self.first(),
                };
            }
            let Some(work) = result.value()? else {
                return Ok(Next::Done(None));
            };
            self.0 = Some(work.clone());
            let change = HeldChange {
                held: vec![(JOB_KEYSPACE, WORK.to_vec().into(), Some(work))],
                deletes: vec![(JOB_KEYSPACE, WORK.to_vec().into())],
                ..HeldChange::default()
            };
            Ok(Next::Call(change.into_call()))
        }
    }

    fn move_one(from: u8, to: u8, safe: bool) -> Caller {
        let operation = MoveOne {
            from,
            to,
            safe,
            left: None,
        };
        caller(move || operation.clone())
    }

    fn random_caller(random: &mut StdRng) -> Caller {
        let mut below = |bound: u64| (random.next_u64() % bound) as u8;
        let row = below(3);
        match below(4) {
            0 => caller(move || RaiseRow { row, raised: None }),
            1 => caller(|| TakeWork(None)),
            _ => move_one(row, (row + 1 + below(2)) % 3, true),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn random_mixes_ordered() {
        for case in 0..40 {
            let mut random = StdRng::seed_from_u64(case);
            let counts = random.next_u64().to_be_bytes();
            let rows = [0, 1, 2].map(|row| counted(row, counts[usize::from(row)] % 3));
            let callers: Vec<_> = (0..3).map(|_| random_caller(&mut random)).collect();
            assert_ordered(&rows, &callers, 0..12).await;
        }
    }

    // Two moves that read the same count without a transaction both take the last one.
    #[tokio::test(start_paused = true)]
    async fn unsafe_move_found() {
        let rows = [counted(0, 1), counted(1, 0)];
        let callers = [move_one(0, 1, false), move_one(0, 1, false)];
        let found = find_mismatch(&rows, &callers, 0..32).await;
        let found = found.expect("no seed showed the lost count");
        assert_eq!(found.left.heard, ["Ok(0)", "Ok(0)"]);
        assert_eq!(found.left.timers.len(), 1);
        // The seed alone shows it again.
        let again = find_mismatch(&rows, &callers, found.seed..found.seed + 1).await;
        assert_eq!(again, Some(found));
    }

    #[test]
    fn lists_all_orders() {
        let orders: BTreeSet<_> = orders_of(4).into_iter().collect();
        assert_eq!(orders.len(), 24);
        assert_eq!(orders_of(0), [Vec::<usize>::new()]);
    }
}
