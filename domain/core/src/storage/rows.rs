//! Builds the common storage calls of an operation and reads their results: rows, codecs, pages.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::calls::{IoCall, IoError, IoResult, Next};
use crate::operation::{Operation, TransactionMode};
use crate::row_plan::{PlanOperation, PlanRows, PlanStop, Planned, RowPlan};
use crate::types::{Key, KeySpace, Value};

/// Settles rows a worker read, in one write transaction: each goes, or its replacement is
/// written, only while the stored row still holds the bytes read. A row written again since then
/// is a newer request and stays as it is.
#[derive(Clone, Debug, PartialEq)]
pub struct SettleRowsOperation {
    rows: Vec<SettledRow>,
    /// How many rows still held what the worker read.
    settled: usize,
    step: SettleStep,
}

/// One row a worker read and what it leaves in its place.
#[derive(Clone, Debug, PartialEq)]
pub struct SettledRow {
    pub space: KeySpace,
    pub key: Key,
    /// The stored bytes the worker acted on.
    pub seen: Value,
    /// The row written instead, under the same or another key; none only deletes.
    pub write: Option<(KeySpace, Key, Value)>,
}

#[derive(Clone, Debug, PartialEq)]
enum SettleStep {
    Read,
    /// The deletes ran; these writes come next.
    Delete(Vec<(KeySpace, Key, Value)>),
    Write,
}

impl Operation for SettleRowsOperation {
    type Output = ();
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<()>, IoError> {
        let rows = (self.rows.iter()).map(|row| (row.space, row.key.clone()));
        Ok(Next::Call(IoCall::Read(rows.collect())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, IoError> {
        match std::mem::replace(&mut self.step, SettleStep::Write) {
            SettleStep::Read => Ok(self.settle(result.values()?)),
            SettleStep::Delete(writes) => {
                result.done()?;
                Ok(Next::Call(IoCall::Write(writes)))
            }
            SettleStep::Write => {
                result.done()?;
                Ok(Next::Done(()))
            }
        }
    }
}

impl SettleRowsOperation {
    pub fn new(rows: Vec<SettledRow>) -> Self {
        Self {
            rows,
            settled: 0,
            step: SettleStep::Read,
        }
    }

    /// Deletes one row while it still holds `seen`.
    pub fn delete(space: KeySpace, key: impl Into<Key>, seen: impl Into<Value>) -> Self {
        Self::new(vec![SettledRow {
            space,
            key: key.into(),
            seen: seen.into(),
            write: None,
        }])
    }

    /// Runs as a child that reruns after a lost conflict, such as with a write that replaces a
    /// row right now; answered by `child::<(), IoError>`.
    pub fn into_call(self) -> IoCall {
        let seed = self.rows.first().map(|row| row.key.to_vec());
        IoCall::retry(self, &seed.unwrap_or_default())
    }

    /// [`Self::into_call`] for a worker that counts: answered by `child::<usize, IoError>` with
    /// how many rows were settled.
    pub fn counted(self) -> IoCall {
        let seed = self.rows.first().map(|row| row.key.to_vec());
        IoCall::retry(CountSettledOperation(self), &seed.unwrap_or_default())
    }

    fn settle(&mut self, stored: Vec<Option<Value>>) -> Next<()> {
        let mut deletes = Vec::new();
        let mut writes = Vec::new();
        for (row, stored) in std::mem::take(&mut self.rows).into_iter().zip(stored) {
            if stored.as_ref() != Some(&row.seen) {
                continue;
            }
            self.settled += 1;
            let rewritten = (row.write.as_ref())
                .is_some_and(|(space, key, _)| (*space, key) == (row.space, &row.key));
            if !rewritten {
                deletes.push((row.space, row.key));
            }
            writes.extend(row.write);
        }
        self.step = SettleStep::Delete(writes);
        Next::Call(IoCall::Delete(deletes))
    }
}

/// Settles rows and answers how many of them no newer request had replaced.
#[derive(Clone, Debug, PartialEq)]
struct CountSettledOperation(SettleRowsOperation);

impl Operation for CountSettledOperation {
    type Output = usize;
    type Error = IoError;

    fn transaction(&self) -> TransactionMode {
        self.0.transaction()
    }

    fn first(&mut self) -> Result<Next<usize>, IoError> {
        self.0.first().map(|next| self.count(next))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<usize>, IoError> {
        self.0.next(result).map(|next| self.count(next))
    }
}

impl CountSettledOperation {
    fn count(&self, next: Next<()>) -> Next<usize> {
        match next {
            Next::Call(call) => Next::Call(call),
            _ => Next::Done(self.0.settled),
        }
    }
}

/// One change that rests on rows read before: in one write transaction it makes all its deletes
/// and writes, only while every `held` row still holds the value that was read. Answers whether
/// it made them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HeldChange {
    pub held: Vec<(KeySpace, Key, Option<Value>)>,
    pub deletes: Vec<(KeySpace, Key)>,
    pub writes: Vec<(KeySpace, Key, Value)>,
}

impl RowPlan for HeldChange {
    type Output = bool;
    type Error = IoError;

    fn plan(&self, rows: &mut PlanRows) -> Result<Planned<bool>, PlanStop<IoError>> {
        for (space, key, _) in &self.held {
            rows.want(space, key.clone());
        }
        for (space, key, value) in &self.held {
            if rows.read(space, key.clone())? != *value {
                return Ok(Planned::output(false));
            }
        }
        let (deletes, writes) = (self.deletes.clone(), self.writes.clone());
        Ok(Planned::changes(true, deletes, writes))
    }

    fn conflict_retries() -> u32 {
        3
    }
}

impl HeldChange {
    /// Runs as a child that reruns after a lost conflict; answered by `child::<bool, IoError>`.
    pub fn into_call(self) -> IoCall {
        let seed = self.held.first().map(|(_, key, _)| key.to_vec());
        let build = move || PlanOperation::new(self.clone());
        IoCall::retry_with(build, &seed.unwrap_or_default())
    }
}

/// The call that reads one row.
pub fn read_row(space: KeySpace, key: impl Into<Key>) -> IoCall {
    IoCall::Read(vec![(space, key.into())])
}

/// `call` as a child of its own, so its failure reaches the caller as an answer.
pub fn outside_call(call: IoCall) -> IoCall {
    IoCall::child(OutsideCall { call: Some(call) })
}

/// The result of an [`outside_call`], or a result that answered the call directly.
pub fn outside_answer(result: IoResult) -> Result<IoResult, IoError> {
    match result {
        IoResult::Child(_) => result.child::<IoResult, IoError>()?,
        other => Ok(other),
    }
}

/// A call of an embedded update: one for the host's transaction, or a read that runs outside
/// it so that rows other writers change meanwhile never conflict the host's commit.
#[derive(Debug, PartialEq)]
pub enum StagedCall {
    InTransaction(IoCall),
    Outside(IoCall),
}

impl StagedCall {
    /// The call a host operation makes; an outside read runs as its own child run, which never
    /// joins the host's transaction.
    pub fn into_call(self) -> IoCall {
        match self {
            Self::InTransaction(call) => call,
            Self::Outside(call) => outside_call(call),
        }
    }
}

/// The `N` values of a read of `N` rows, in the order they were asked for.
pub fn values<const N: usize>(result: IoResult) -> Result<[Option<Value>; N], IoError> {
    <[_; N]>::try_from(result.values()?).map_err(|_| IoError::Unexpected {
        expected: "one value per row read",
        got: "a read of another length",
    })
}

/// The decoded value of a one-row read; a missing row is `None`.
pub fn decoded<T: DeserializeOwned>(result: IoResult) -> Result<Option<T>, IoError> {
    let [value] = values::<1>(result)?;
    value.map(|value| decode(&value)).transpose()
}

pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, IoError> {
    postcard::from_bytes(bytes).map_err(|error| IoError::Codec(error.to_string()))
}

pub fn encode<T: Serialize>(value: &T) -> Result<Value, IoError> {
    postcard::to_allocvec(value)
        .map(Value::from)
        .map_err(|error| IoError::Codec(error.to_string()))
}

/// One row to write with its value encoded, for an `IoCall::Write`.
pub fn encoded_row<T: Serialize>(
    space: KeySpace,
    key: impl Into<Key>,
    value: &T,
) -> Result<(KeySpace, Key, Value), IoError> {
    Ok((space, key.into(), encode(value)?))
}

/// Reads every row below a prefix one page at a time, so an operation handles each page before
/// it asks for the next one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrefixPages {
    space: KeySpace,
    prefix: Key,
    after: Option<Key>,
    limit: usize,
    done: bool,
}

impl PrefixPages {
    /// Pages of at most `limit` rows below `prefix`.
    pub fn new(space: KeySpace, prefix: impl Into<Key>, limit: usize) -> Self {
        Self {
            space,
            prefix: prefix.into(),
            after: None,
            limit,
            done: false,
        }
    }

    /// The call for the next page.
    pub fn call(&self) -> IoCall {
        IoCall::Page {
            space: self.space,
            prefix: self.prefix.clone(),
            after: self.after.clone(),
            limit: self.limit,
        }
    }

    /// The rows of the page that answered [`Self::call`].
    pub fn take(&mut self, result: IoResult) -> Result<Vec<(Key, Value)>, IoError> {
        let (rows, next) = result.page()?;
        self.done = next.is_none();
        self.after = next;
        Ok(rows)
    }

    /// Whether the last page was taken.
    pub fn done(&self) -> bool {
        self.done
    }
}

/// One call outside any transaction, run as a child of a host in a transaction.
#[derive(Debug, PartialEq)]
struct OutsideCall {
    call: Option<IoCall>,
}

impl Operation for OutsideCall {
    type Output = IoResult;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<IoResult>, IoError> {
        self.call.take().map(Next::Call).ok_or(IoError::Unfinished)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<IoResult>, IoError> {
        Ok(Next::Done(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(text: &str) -> Key {
        Key::from(text.as_bytes())
    }

    #[test]
    fn decodes_written_row() {
        let (space, row_key, value) = encoded_row("rows", key("a"), &(7u32, "x")).unwrap();
        assert_eq!((space, row_key), ("rows", key("a")));
        let read = IoResult::Values(vec![Some(value)]);
        assert_eq!(
            decoded::<(u32, String)>(read),
            Ok(Some((7, "x".to_string())))
        );
        assert_eq!(decoded::<u32>(IoResult::Values(vec![None])), Ok(None));
        let wrong = IoResult::Values(vec![None, None]);
        assert!(matches!(
            decoded::<u32>(wrong),
            Err(IoError::Unexpected { .. })
        ));
        assert_eq!(
            IoResult::Woke.done(),
            Err(IoError::Unexpected {
                expected: "IoResult::Done",
                got: "IoResult::Woke",
            })
        );
    }

    #[test]
    fn pages_until_done() {
        let mut pages = PrefixPages::new("rows", key("p/"), 2);
        let first = vec![(key("p/1"), key("1")), (key("p/2"), key("2"))];
        let next = Some(key("p/2"));
        let page = IoResult::Page {
            rows: first.clone(),
            next,
        };
        assert_eq!(pages.take(page), Ok(first));
        assert!(!pages.done());
        assert_eq!(
            pages.call(),
            IoCall::Page {
                space: "rows",
                prefix: key("p/"),
                after: Some(key("p/2")),
                limit: 2,
            }
        );
        let last = IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        assert_eq!(pages.take(last), Ok(Vec::new()));
        assert!(pages.done());
    }

    fn settled(name: &str, seen: &str, write: Option<(&str, &str)>) -> SettledRow {
        SettledRow {
            space: "rows",
            key: key(name),
            seen: key(seen),
            write: write.map(|(name, value)| ("rows", key(name), key(value))),
        }
    }

    // Each row settles on its own: a replaced or missing one keeps what is stored, whether the
    // worker finished it or moves it to its next attempt.
    #[test]
    fn replaced_rows_stay() {
        let mut settle = SettleRowsOperation::new(vec![
            settled("done", "1", None),
            settled("done-replaced", "1", None),
            settled("retry", "1", Some(("retry", "2"))),
            settled("retry-replaced", "1", Some(("retry-replaced", "2"))),
            settled("moved", "1", Some(("moved-later", "2"))),
            settled("gone", "1", Some(("gone-later", "2"))),
        ]);
        assert_eq!(settle.transaction(), TransactionMode::Write);
        let Ok(Next::Call(IoCall::Read(rows))) = settle.first() else {
            panic!("the stored rows are read first");
        };
        assert_eq!(rows.len(), 6);
        let (same, newer) = (Some(key("1")), Some(key("newer")));
        let stored = vec![same.clone(), newer.clone(), same.clone(), newer, same, None];
        let deletes = vec![("rows", key("done")), ("rows", key("moved"))];
        assert_eq!(
            settle.next(IoResult::Values(stored)),
            Ok(Next::Call(IoCall::Delete(deletes)))
        );
        let writes = vec![
            ("rows", key("retry"), key("2")),
            ("rows", key("moved-later"), key("2")),
        ];
        assert_eq!(
            settle.next(IoResult::Done),
            Ok(Next::Call(IoCall::Write(writes)))
        );
        assert_eq!(settle.next(IoResult::Done), Ok(Next::Done(())));
    }

    #[test]
    fn counts_settled_rows() {
        let rows = ["same", "replaced", "gone"].map(|name| settled(name, "1", None));
        let mut settle = CountSettledOperation(SettleRowsOperation::new(rows.into()));
        settle.first().unwrap();
        let stored = vec![Some(key("1")), Some(key("2")), None];
        settle.next(IoResult::Values(stored)).unwrap();
        settle.next(IoResult::Done).unwrap();
        assert_eq!(settle.next(IoResult::Done), Ok(Next::Done(1)));
    }

    // The change is made whole while every row it rests on is unchanged, and not at all after.
    #[test]
    fn held_change_whole() {
        let change = HeldChange {
            held: vec![("rows", key("a"), Some(key("1"))), ("rows", key("b"), None)],
            deletes: vec![("rows", key("a"))],
            writes: vec![("rows", key("c"), key("2"))],
        };
        let plan = |b: Option<Value>| {
            let known = [
                (("rows", key("a")), Some(key("1"))),
                (("rows", key("b")), b),
            ];
            change.plan(&mut PlanRows::with_rows(known, 0))
        };
        let (deletes, writes) = (change.deletes.clone(), change.writes.clone());
        assert_eq!(plan(None), Ok(Planned::changes(true, deletes, writes)));
        assert_eq!(plan(Some(key("new"))), Ok(Planned::output(false)));
    }
}
