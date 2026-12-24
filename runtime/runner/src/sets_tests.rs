//! Tests that a set leaves what its members leave one after another, and holds none of them up.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::calls::{ChildOutcome, IoCall, IoError, IoResult, Next};
use aruna_core::effects::{Effect, EffectGroup, GroupForm};
use aruna_core::events::{Event, GroupEvent};
use aruna_core::operation::{Operation, TransactionMode, boxed_suboperation};
use aruna_core::rows::HeldChange;
use aruna_core::types::{Key, Value};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use byteview::ByteView;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::time::Instant;

use super::*;
use crate::driver::groups::MemberStop;
use crate::driver::{Dispatch, drive};
use crate::testing::{path_context, scan_prefix, test_context};

const ROWS: &str = "default";

/// One random walk over the rows of one document. It answers all it heard, or fails at a step.
#[derive(Clone, Debug, PartialEq)]
struct Walk {
    document: u8,
    steps: Vec<u8>,
    heard: Vec<u8>,
}

fn walk_key(document: u8, row: u8) -> Key {
    ByteView::from(vec![document, row])
}

fn note(heard: &mut Vec<u8>, value: Option<&Value>) {
    heard.extend(value.map_or(&[0xff][..], |value| value.as_ref()));
}

impl Walk {
    fn step(&mut self) -> Result<Next<Vec<u8>>, IoError> {
        let Some(step) = self.steps.pop() else {
            return Ok(Next::Done(std::mem::take(&mut self.heard)));
        };
        let (row, count) = (step % 4, self.heard.len() as u8);
        let key = walk_key(self.document, row);
        let value = ByteView::from(vec![count, step]);
        Ok(Next::Call(match step >> 4 {
            0..=3 => IoCall::Read(vec![(ROWS, key), (ROWS, walk_key(self.document, 9))]),
            4..=6 => IoCall::Page {
                space: ROWS,
                prefix: ByteView::from(vec![self.document]),
                after: (row > 1).then_some(key),
                limit: usize::from(1 + row),
            },
            7..=10 => IoCall::Write(vec![(ROWS, key, value)]),
            11 => IoCall::Delete(vec![(ROWS, key)]),
            12 => HeldChange {
                writes: vec![(ROWS, key, value)],
                ..HeldChange::default()
            }
            .into_call(),
            13 | 14 => IoCall::child(Walk {
                document: self.document,
                steps: vec![step.wrapping_mul(7) % 192, step.wrapping_mul(13) % 192],
                heard: Vec::new(),
            }),
            _ => return Err(IoError::Codec(format!("{} stops", self.document))),
        }))
    }
}

impl Operation for Walk {
    type Output = Vec<u8>;
    type Error = IoError;

    /// Nobody else changes the rows of its document.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<Vec<u8>>, IoError> {
        self.step()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<u8>>, IoError> {
        match result {
            IoResult::Values(values) => {
                for value in &values {
                    note(&mut self.heard, value.as_ref());
                }
            }
            IoResult::Page { rows, next } => {
                for (key, value) in &rows {
                    self.heard.extend(key.as_ref());
                    note(&mut self.heard, Some(value));
                }
                self.heard.push(u8::from(next.is_some()));
            }
            IoResult::Done => self.heard.push(1),
            result @ IoResult::Child(_) => match result.child::<Vec<u8>, IoError>() {
                Ok(heard) => self.heard.extend(heard?),
                Err(_) => self.heard.push(2),
            },
            other => return Err(IoError::Codec(other.label().to_string())),
        }
        self.step()
    }
}

/// Runs walks as one group and answers what each heard.
#[derive(Debug, PartialEq)]
struct RunWalks {
    walks: Vec<Walk>,
    form: GroupForm,
}

impl Operation for RunWalks {
    type Output = Vec<String>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Vec<String>>, IoError> {
        let members = self.walks.drain(..).map(|walk| {
            Effect::SubOperation(boxed_suboperation(walk, |result| {
                Event::Child(ChildOutcome::new(result))
            }))
        });
        Ok(Next::Call(IoCall::Group(EffectGroup {
            members: members.collect(),
            limit: 1,
            form: self.form,
        })))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Vec<String>>, IoError> {
        let IoResult::Group(GroupEvent::Finished { results }) = result else {
            return Err(IoError::Unfinished);
        };
        let heard = results.iter().map(|result| format!("{result:?}"));
        Ok(Next::Done(heard.collect()))
    }
}

/// What walks heard and the rows they left.
type Left = (Vec<String>, BTreeMap<Key, Value>);

async fn run_walks(context: &DriverContext, walks: &[Walk], form: GroupForm) -> Left {
    let walks = walks.to_vec();
    let heard = drive(RunWalks { walks, form }, context).await.unwrap();
    let rows = scan_prefix(&context.storage_handle, ROWS, &[]).await;
    (heard, rows.into_iter().collect())
}

fn random_walks(seed: u64) -> Vec<Walk> {
    let mut random = StdRng::seed_from_u64(seed);
    let walk = |document| Walk {
        document,
        steps: (0..random.next_u64() % 12)
            .map(|_| (random.next_u64() % 244) as u8)
            .collect(),
        heard: Vec::new(),
    };
    (0..40).map(walk).collect()
}

const ALONE: GroupForm = GroupForm::All { deadline: None };

// A set of random walks hears and leaves what the same walks hear and leave one after another,
// also where some of them fail, and on the durable stores whose calls are really joined.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sets_match_order() {
    let mut failed = 0;
    for seed in 0..30 {
        let walks = random_walks(seed);
        let alone = run_walks(&test_context(MemoryStorage::open()), &walks, ALONE).await;
        failed += alone
            .0
            .iter()
            .filter(|heard| heard.contains("stops"))
            .count();
        let folder = tempfile::tempdir().unwrap();
        let durable = path_context(folder.path().to_str().unwrap());
        for context in [test_context(MemoryStorage::open()), durable] {
            let set = run_walks(&context, &walks, GroupForm::Set).await;
            assert_eq!(set, alone, "seed {seed}");
        }
    }
    assert!(failed > 30, "too few walks failed: {failed}");
}

/// Graph calls that take these times on a paused clock, as members of one set; answers when each
/// ended.
async fn graph_ends(times: &[u64], limit: usize) -> Vec<Duration> {
    tokio::time::pause();
    let context = test_context(MemoryStorage::open());
    let started = Instant::now();
    let ends = Arc::new(Mutex::new(vec![Duration::ZERO; times.len()]));
    let noted = ends.clone();
    let dispatch: Box<Dispatch<'_>> = Box::new(move |effect, _| {
        let noted = noted.clone();
        Box::pin(async move {
            let Effect::Delay(time) = effect else {
                panic!("unexpected member");
            };
            // The last three digits name the member.
            let member = time.subsec_micros() as usize % 1_000;
            graph_call(async { tokio::time::sleep(time).await }).await;
            noted.lock().unwrap()[member] = started.elapsed();
            Event::Delayed
        })
    });
    let stop = MemberStop {
        at: None,
        protect_managed: false,
    };
    let mut run = GroupRun::new(dispatch, &context, times.len(), stop);
    let member = |(at, time): (usize, &u64)| {
        Effect::Delay(Duration::from_millis(*time) + Duration::from_micros(at as u64))
    };
    run.add(times.iter().enumerate().map(member));
    let results = run_set(&mut run, &mut Vec::new(), &context, limit).await;
    assert!(
        results
            .iter()
            .all(|result| matches!(result, GroupResult::Done(_)))
    );
    drop(run);
    tokio::time::resume();
    Arc::into_inner(ends).unwrap().into_inner().unwrap()
}

// Graph calls that run at once end together, so the members ask storage together again. One
// slow call holds the others for a short time only.
#[tokio::test]
async fn slow_call_passed() {
    let together = graph_ends(&[5, 20, 10], 8).await;
    let ends: Vec<_> = together.iter().map(Duration::as_millis).collect();
    assert!(ends.iter().all(|end| (20..25).contains(end)), "{ends:?}");

    let slow = graph_ends(&[5, 60_000, 10], 8).await;
    let ends: Vec<_> = slow.iter().map(Duration::as_millis).collect();
    assert!(ends[0] < 100 && ends[2] < 100, "{ends:?}");
    assert!(ends[1] >= 60_000, "{ends:?}");

    // At most `limit` of them run at once.
    let limited = graph_ends(&[10, 10, 10], 1).await;
    let ends: Vec<_> = limited.iter().map(Duration::as_millis).collect();
    assert!(ends.iter().all(|end| *end >= 30), "{ends:?}");
}

/// Asks for one row, then never again.
#[derive(Debug, PartialEq)]
struct ReadThenFail(u8);

impl Operation for ReadThenFail {
    type Output = ();
    type Error = IoError;

    fn first(&mut self) -> Result<Next<()>, IoError> {
        Ok(Next::Call(IoCall::Read(vec![(ROWS, walk_key(self.0, 0))])))
    }

    fn next(&mut self, _: IoResult) -> Result<Next<()>, IoError> {
        Err(IoError::Codec("broken".to_string()))
    }
}

// Without a set around it, a storage or graph call goes out at once.
#[tokio::test]
async fn single_call_direct() {
    let handle: StorageHandle = MemoryStorage::open();
    let context = test_context(handle);
    assert!(drive(ReadThenFail(1), &context).await.is_err());
    assert_eq!(graph_call(std::future::ready(7)).await, 7);
}
