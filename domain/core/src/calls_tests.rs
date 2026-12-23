//! Tests the call runner: every call kind, refused and late events, commits and conflicts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use super::*;
use crate::effects::BlobEffect;
use crate::events::{BlobEvent, GroupResult, SubOperationEvent};
use crate::operation::boxed_suboperation;
use crate::task::{TaskEffect, TaskEvent, TaskKey};

/// Makes its calls in order, keeps every answer and ends with them, then the `then` calls.
/// After a window member it adds `on_member` once, otherwise waits. Aborts with `cleanup`.
#[derive(Debug, PartialEq)]
struct Script {
    calls: VecDeque<IoCall>,
    seen: Vec<IoResult>,
    on_member: Option<IoCall>,
    scope: Option<HoldScope>,
    mode: TransactionMode,
    then: Vec<IoCall>,
    cleanup: Vec<IoCall>,
    rolled_back: bool,
}

impl Script {
    fn turn(&mut self) -> Next<Vec<IoResult>> {
        let output = match self.calls.pop_front() {
            Some(call) => return Next::Call(call),
            None => std::mem::take(&mut self.seen),
        };
        match std::mem::take(&mut self.then) {
            calls if calls.is_empty() => Next::Done(output),
            calls => Next::Then { output, calls },
        }
    }
}

impl Operation for Script {
    type Output = Vec<IoResult>;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<Self::Output>, IoError> {
        Ok(self.turn())
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, IoError> {
        let member = matches!(result, IoResult::Group(GroupEvent::Member { .. }));
        self.seen.push(result);
        if member {
            return Ok(self.on_member.take().map_or(Next::Wait, Next::Call));
        }
        Ok(self.turn())
    }

    fn hold_scope(&self) -> Option<HoldScope> {
        self.scope
    }

    fn transaction(&self) -> TransactionMode {
        self.mode
    }

    fn abort(&mut self) -> Vec<IoCall> {
        std::mem::take(&mut self.cleanup)
    }

    fn rolled_back(&mut self) {
        self.rolled_back = true;
    }
}

fn script(calls: Vec<IoCall>) -> Script {
    Script {
        calls: calls.into(),
        seen: Vec::new(),
        on_member: None,
        scope: None,
        mode: TransactionMode::None,
        then: Vec::new(),
        cleanup: Vec::new(),
        rolled_back: false,
    }
}

/// The runner's machine for `script`, in one write transaction or not.
fn run(mut script: Script, transaction: bool) -> CallRun<Script> {
    if transaction {
        script.mode = TransactionMode::Write;
    }
    CallRun::new(script)
}

fn key(text: &str) -> Key {
    Key::from(text.as_bytes())
}

fn txn() -> TxnId {
    TxnId::from(7u128)
}

fn started() -> Event {
    Event::Storage(StorageEvent::TransactionStarted { txn_id: txn() })
}

fn storage(effect: StorageEffect) -> Effect {
    Effect::Storage(effect)
}

fn read_a() -> IoCall {
    IoCall::Read(vec![("rows", key("a"))])
}

#[test]
fn effects_join_transaction() {
    // A passed-through storage effect without a transaction id runs in the operation's one.
    let entry = crate::node::vault::VaultEntry::new(
        crate::node::vault::VaultPurpose::NamedSecret,
        ulid::Ulid::from_parts(1, 1),
    );
    let delete = StorageEffect::VaultDelete {
        entry,
        txn_id: None,
    };
    let mut operation = run(
        script(vec![IoCall::Effect(Box::new(storage(delete)))]),
        true,
    );
    let start = storage(StorageEffect::StartTransaction { read: false });
    assert_eq!(operation.start().as_slice(), &[start]);
    let joined = StorageEffect::VaultDelete {
        entry,
        txn_id: Some(txn()),
    };
    assert_eq!(operation.step(started()).as_slice(), &[storage(joined)]);
}

#[test]
fn snapshot_joins_reads() {
    // In a read snapshot only passed-through reads join; a delete keeps running on its own.
    let delete = |txn_id| StorageEffect::Delete {
        key_space: "rows",
        key: key("b"),
        txn_id,
    };
    let read = |txn_id| StorageEffect::Read {
        key_space: "rows",
        key: key("a"),
        txn_id,
    };
    let calls = vec![
        IoCall::Effect(Box::new(storage(delete(None)))),
        IoCall::Effect(Box::new(storage(read(None)))),
    ];
    let mut procedure = script(calls);
    procedure.mode = TransactionMode::ReadSnapshot;
    let mut operation = CallRun::new(procedure);
    assert_eq!(operation.start().as_slice(), &[storage(delete(None))]);
    let deleted = StorageEvent::DeleteResult { key: key("b") };
    let start = storage(StorageEffect::StartTransaction { read: true });
    assert_eq!(operation.step(Event::Storage(deleted)).as_slice(), &[start]);
    let effects = operation.step(started());
    assert_eq!(effects.as_slice(), &[storage(read(Some(txn())))]);
}

#[test]
fn rebuild_opens_snapshot() {
    // A usage rebuild's snapshot is the one beginning the rebuild answers; reads then join it.
    let mut procedure = script(vec![read_a()]);
    procedure.mode = TransactionMode::UsageRebuild;
    let mut operation = CallRun::new(procedure);
    let begin = StorageEffect::BeginUsageRebuild {
        key_space: crate::keyspaces::USAGE_STATS_KEYSPACE,
    };
    assert_eq!(operation.start().as_slice(), &[storage(begin)]);
    let read = StorageEffect::BatchRead {
        reads: vec![("rows", key("a"))],
        txn_id: Some(txn()),
    };
    assert_eq!(operation.step(started()).as_slice(), &[storage(read)]);
}

#[test]
fn storage_refusal_fails() {
    // A storage effect answered with a storage error fails the operation like a storage call.
    let read = StorageEffect::Read {
        key_space: "rows",
        key: key("a"),
        txn_id: None,
    };
    let mut operation = run(script(vec![IoCall::Effect(Box::new(storage(read)))]), false);
    operation.start();
    let error = StorageError::ReadError("disk".to_string());
    let refused = Event::Storage(StorageEvent::Error {
        error: error.clone(),
    });
    assert!(operation.step(refused).is_empty());
    assert_eq!(operation.finalize(), Err(IoError::Storage(error)));
}

#[test]
fn transaction_commits_outcome() {
    let write = vec![("rows", key("a"), key("1"))];
    let mut operation = run(script(vec![read_a(), IoCall::Write(write.clone())]), true);
    let start = storage(StorageEffect::StartTransaction { read: false });
    assert_eq!(operation.start().as_slice(), &[start]);
    let read = StorageEffect::BatchRead {
        reads: vec![("rows", key("a"))],
        txn_id: Some(txn()),
    };
    assert_eq!(operation.step(started()).as_slice(), &[storage(read)]);
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    let write = StorageEffect::BatchWrite {
        writes: write,
        txn_id: Some(txn()),
    };
    assert_eq!(effects.as_slice(), &[storage(write)]);
    let written = StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    };
    let commit = StorageEffect::CommitTransaction { txn_id: txn() };
    assert_eq!(
        operation.step(Event::Storage(written)).as_slice(),
        &[storage(commit)]
    );
    assert!(!operation.is_complete());
    let committed = StorageEvent::TransactionCommitted {
        txn_id: txn(),
        sequence: 1,
    };
    assert!(operation.step(Event::Storage(committed)).is_empty());
    assert_eq!(
        operation.finalize(),
        Ok(vec![IoResult::Values(vec![None]), IoResult::Done])
    );
}

#[test]
fn snapshot_reads_only() {
    let write = vec![("rows", key("b"), key("1"))];
    let page = IoCall::Page {
        space: "rows",
        prefix: key("p/"),
        after: None,
        limit: 10,
    };
    let mut procedure = script(vec![read_a(), IoCall::Write(write.clone()), page]);
    procedure.mode = TransactionMode::ReadSnapshot;
    let mut operation = CallRun::new(procedure);
    let start = storage(StorageEffect::StartTransaction { read: true });
    assert_eq!(operation.start().as_slice(), &[start]);
    let read = StorageEffect::BatchRead {
        reads: vec![("rows", key("a"))],
        txn_id: Some(txn()),
    };
    assert_eq!(operation.step(started()).as_slice(), &[storage(read)]);
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    let write = StorageEffect::BatchWrite {
        writes: write,
        txn_id: None,
    };
    assert_eq!(
        effects.as_slice(),
        &[storage(write)],
        "writes run on their own"
    );
    let written = StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    };
    let iter = StorageEffect::Iter {
        key_space: "rows",
        prefix: Some(key("p/")),
        start: None,
        limit: 10,
        txn_id: Some(txn()),
    };
    assert_eq!(
        operation.step(Event::Storage(written)).as_slice(),
        &[storage(iter)]
    );
    let page = StorageEvent::IterResult {
        values: Vec::new(),
        next_start_after: None,
    };
    let commit = StorageEffect::CommitTransaction { txn_id: txn() };
    assert_eq!(
        operation.step(Event::Storage(page)).as_slice(),
        &[storage(commit)]
    );
    let committed = StorageEvent::TransactionCommitted {
        txn_id: txn(),
        sequence: 1,
    };
    assert!(operation.step(Event::Storage(committed)).is_empty());
    assert!(matches!(operation.finalize(), Ok(seen) if seen.len() == 3));

    // Counter additions need a write transaction.
    let counters = IoCall::AddCounters {
        space: "counters",
        deltas: Vec::new(),
    };
    let mut procedure = script(vec![counters]);
    procedure.mode = TransactionMode::ReadSnapshot;
    let mut operation = CallRun::new(procedure);
    assert!(operation.start().is_empty());
    let refused = IoError::Unexpected {
        expected: "a transaction",
        got: "IoCall::AddCounters",
    };
    assert_eq!(operation.finalize(), Err(refused));
}

/// Runs the child that `effects` ask for, answering its reads with no row and its changes as done.
fn run_child(effects: Effects) -> Event {
    let [Effect::SubOperation(mut child)] = <[Effect; 1]>::try_from(effects.into_vec()).unwrap()
    else {
        panic!("a child is asked for");
    };
    let mut effects = child.start();
    while let Some(Effect::Storage(effect)) = effects.pop() {
        let answer = match effect {
            StorageEffect::BatchRead { .. } => StorageEvent::BatchReadResult {
                values: vec![(key("a"), None)],
            },
            _ => StorageEvent::BatchWriteResult {
                entries: Vec::new(),
            },
        };
        effects = child.step(Event::Storage(answer));
    }
    child.finalize()
}

// A child's rows count for its caller: what it read may have changed since, and what it changes
// without a transaction may rest on what its caller read. After the outcome nothing protects a
// change either.
#[test]
fn child_access_counted() {
    let write = || IoCall::Write(vec![("rows", key("a"), key("1"))]);
    let refused = |result: Result<_, IoError>| match result {
        Err(IoError::Unexpected { got, .. }) => got.ends_with("::Script"),
        _ => false,
    };
    let mut reads = run(
        script(vec![IoCall::child(script(vec![read_a()])), write()]),
        false,
    );
    let child = run_child(reads.start());
    assert!(reads.step(child).is_empty());
    assert!(refused(reads.finalize()));

    let changing = IoCall::child(script(vec![write()]));
    let mut changes = run(script(vec![read_a(), changing]), false);
    changes.start();
    let read = StorageEvent::BatchReadResult {
        values: vec![(key("a"), None)],
    };
    let child = run_child(changes.step(Event::Storage(read)));
    assert!(changes.step(child).is_empty());
    assert!(refused(changes.finalize()));

    let mut after = script(vec![read_a()]);
    after.then = vec![write()];
    let mut after = run(after, false);
    after.start();
    let read = StorageEvent::BatchReadResult {
        values: vec![(key("a"), None)],
    };
    assert!(after.step(Event::Storage(read)).is_empty());
    assert!(refused(after.finalize()));
}

// Without a transaction a change after a read rests on rows that may have changed since, so it
// is refused, also as an effect or in a group; `Separate` allows it.
#[test]
fn late_change_refused() {
    let write = || IoCall::Write(vec![("rows", key("a"), key("1"))]);
    let effect = || {
        storage(StorageEffect::Delete {
            key_space: "rows",
            key: key("a"),
            txn_id: None,
        })
    };
    let group = IoCall::Group(EffectGroup {
        members: vec![effect()],
        limit: 1,
        form: GroupForm::Window,
    });
    let read = || {
        Event::Storage(StorageEvent::BatchReadResult {
            values: vec![(key("a"), None)],
        })
    };
    for change in [write(), IoCall::Effect(Box::new(effect())), group] {
        let mut refused = run(script(vec![read_a(), change]), false);
        assert_eq!(refused.start().len(), 1);
        assert!(refused.step(read()).is_empty());
        assert!(matches!(
            refused.finalize(),
            Err(IoError::Unexpected { got, .. }) if got.ends_with("::Script")
        ));
    }
    let mut separate = script(vec![read_a(), write()]);
    separate.mode = TransactionMode::Separate;
    let mut separate = CallRun::new(separate);
    separate.start();
    assert_eq!(separate.step(read()).len(), 1);
    let mut blind = run(script(vec![write(), read_a()]), false);
    assert_eq!(blind.start().len(), 1);
    let written = Event::Storage(StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    });
    assert_eq!(blind.step(written).len(), 1);
}

#[test]
fn direct_pages_syncs() {
    let page = IoCall::Page {
        space: "rows",
        prefix: key("p/"),
        after: Some(key("p/1")),
        limit: 10,
    };
    let calls = vec![IoCall::Read(Vec::new()), page, IoCall::Sync];
    let mut operation = run(script(calls), false);
    // The empty read is answered without storage.
    let iter = StorageEffect::Iter {
        key_space: "rows",
        prefix: Some(key("p/")),
        start: Some(IterStart::After(key("p/1"))),
        limit: 10,
        txn_id: None,
    };
    assert_eq!(operation.start().as_slice(), &[storage(iter)]);
    let rows = vec![(key("p/2"), key("2"))];
    let page = StorageEvent::IterResult {
        values: rows.clone(),
        next_start_after: None,
    };
    let effects = operation.step(Event::Storage(page));
    assert_eq!(effects.as_slice(), &[storage(StorageEffect::SyncAll)]);
    assert!(
        operation
            .step(Event::Storage(StorageEvent::SyncAllFinished))
            .is_empty()
    );
    let expected = vec![
        IoResult::Values(Vec::new()),
        IoResult::Page { rows, next: None },
        IoResult::Done,
    ];
    assert_eq!(operation.finalize(), Ok(expected));
}

#[test]
fn passes_other_calls() {
    let id = ulid::Ulid::from(3u128);
    let child = boxed_suboperation(script(Vec::new()), |_| Event::Delayed);
    let calls = vec![
        IoCall::Effect(Box::new(Effect::Task(TaskEffect::CancelTimer {
            key: TaskKey::DrainSyncOutbox,
        }))),
        IoCall::blob(BlobEffect::ReleaseReservation { id }),
        IoCall::Child(child),
        IoCall::Group(EffectGroup {
            members: vec![Effect::Delay(Duration::from_secs(1))],
            limit: 1,
            form: GroupForm::All { deadline: None },
        }),
        IoCall::Delay(Duration::from_secs(5)),
    ];
    let mut operation = run(script(calls), false);
    assert!(matches!(
        operation.start().as_slice(),
        [Effect::Task(TaskEffect::CancelTimer { .. })]
    ));
    let blob = || Event::blob(BlobEvent::ReservationReleased { id });
    let child = || Event::SubOperation(SubOperationEvent::NotificationsEmitted);
    // Each answer leads to the next call's one effect.
    assert_eq!(operation.step(cancelled()).len(), 1);
    assert_eq!(operation.step(blob()).len(), 1);
    assert_eq!(operation.step(child()).len(), 1);
    assert_eq!(operation.step(Event::Group(finished())).len(), 1);
    assert!(operation.step(Event::Delayed).is_empty());
    let expected = vec![
        IoResult::Event(Box::new(cancelled())),
        IoResult::Event(Box::new(blob())),
        IoResult::Event(Box::new(child())),
        IoResult::Group(finished()),
        IoResult::Woke,
    ];
    assert_eq!(operation.finalize(), Ok(expected));
}

fn cancelled() -> Event {
    Event::Task(TaskEvent::TimerCancelled {
        key: TaskKey::DrainSyncOutbox,
    })
}

fn finished() -> GroupEvent {
    GroupEvent::Finished {
        results: vec![GroupResult::Done(Box::new(Event::Delayed))],
    }
}

// A call and a further group of the same form join the open window.
#[test]
fn window_adds_members() {
    let forms = [GroupForm::Window, GroupForm::Tasks];
    for (form, grouped) in forms
        .into_iter()
        .flat_map(|form| [(form, false), (form, true)])
    {
        let window = IoCall::Group(EffectGroup {
            members: vec![Effect::Delay(Duration::from_secs(1))],
            limit: 2,
            form,
        });
        let mut procedure = script(vec![window]);
        let later = Duration::from_secs(2);
        procedure.on_member = Some(match grouped {
            true => IoCall::Group(EffectGroup {
                members: vec![Effect::Delay(later)],
                limit: 2,
                form,
            }),
            false => IoCall::Delay(later),
        });
        let mut operation = run(procedure, false);
        assert!(matches!(operation.start().as_slice(), [Effect::Group(_)]));
        let first = GroupEvent::Member {
            index: 0,
            result: GroupResult::Done(Box::new(Event::Delayed)),
        };
        let effects = operation.step(Event::Group(first));
        assert_eq!(
            effects.as_slice(),
            &[Effect::Delay(later)],
            "the call joins the open window"
        );
        let second = GroupEvent::Member {
            index: 1,
            result: GroupResult::Done(Box::new(Event::Delayed)),
        };
        assert!(operation.step(Event::Group(second)).is_empty());
        assert!(!operation.is_complete());
        assert!(operation.step(Event::Group(GroupEvent::Closed)).is_empty());
        let Ok(seen) = operation.finalize() else {
            panic!("the window run finishes");
        };
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[2], IoResult::Group(GroupEvent::Closed));
    }
}

#[test]
fn refuses_wrong_event() {
    let mut operation = run(script(vec![read_a()]), true);
    operation.start();
    operation.step(started());
    let effects = operation.step(Event::Delayed);
    let abort = StorageEffect::AbortTransaction { txn_id: txn() };
    assert_eq!(effects.as_slice(), &[storage(abort)]);
    assert!(operation.is_complete());
    let refused = IoError::Unexpected {
        expected: "StorageEvent::BatchReadResult",
        got: "Event::Delayed",
    };
    assert_eq!(operation.finalize(), Err(refused));

    let task = TaskEffect::CancelTimer {
        key: TaskKey::DrainSyncOutbox,
    };
    let mut operation = run(
        script(vec![IoCall::Effect(Box::new(Effect::Task(task)))]),
        false,
    );
    operation.start();
    let id = ulid::Ulid::from(4u128);
    operation.step(Event::blob(BlobEvent::ReservationReleased { id }));
    let refused = IoError::Unexpected {
        expected: "a task event",
        got: "BlobEvent::ReservationReleased",
    };
    assert_eq!(operation.finalize(), Err(refused));
}

#[test]
fn refuses_late_event() {
    let mut operation = run(script(Vec::new()), false);
    assert!(operation.start().is_empty());
    assert!(operation.is_complete());
    assert!(operation.step(Event::Delayed).is_empty());
    let refused = IoError::Unexpected {
        expected: "no event",
        got: "Event::Delayed",
    };
    assert_eq!(operation.finalize(), Err(refused));
}

#[test]
fn refuses_control_effect() {
    let start = storage(StorageEffect::StartTransaction { read: false });
    let mut operation = run(script(vec![IoCall::Effect(Box::new(start))]), false);
    assert!(operation.start().is_empty());
    let refused = IoError::Unexpected {
        expected: "an effect without its own call",
        got: "a transaction control effect",
    };
    assert_eq!(operation.finalize(), Err(refused));
}

#[test]
fn refuses_slow_calls() {
    // Delays and blob calls are refused while a write transaction is open, aborting it.
    let abort = || storage(StorageEffect::AbortTransaction { txn_id: txn() });
    let delay = IoCall::Delay(Duration::from_secs(1));
    let mut operation = run(script(vec![read_a(), delay]), true);
    operation.start();
    operation.step(started());
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    assert_eq!(effects.as_slice(), &[abort()]);
    assert_eq!(
        operation.finalize(),
        Err(IoError::Unexpected {
            expected: "no slow external call inside a transaction",
            got: "IoCall::Delay inside a transaction",
        })
    );

    let external = || {
        IoCall::blob(BlobEffect::ListHidden {
            namespace: None,
            cursor: None,
        })
    };
    let mut operation = run(script(vec![read_a(), external()]), true);
    operation.start();
    operation.step(started());
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    assert_eq!(effects.as_slice(), &[abort()]);
    assert_eq!(
        operation.finalize(),
        Err(IoError::Unexpected {
            expected: "no slow external call inside a transaction",
            got: "Effect::Blob inside a write transaction",
        })
    );

    // In-memory keystore blob calls stay allowed inside a write transaction.
    let id = ulid::Ulid::from(8u128);
    let key_status = IoCall::blob(BlobEffect::ReadKeyStatus { bucket_id: id });
    let mut operation = run(script(vec![read_a(), key_status]), true);
    operation.start();
    operation.step(started());
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    assert_eq!(
        effects.as_slice(),
        &[Effect::blob(BlobEffect::ReadKeyStatus { bucket_id: id })]
    );

    // Before the transaction opens, an external blob call still runs normally.
    let mut operation = run(script(vec![external(), read_a()]), true);
    assert!(matches!(operation.start().as_slice(), [Effect::Blob(_)]));
}

#[test]
fn refuses_file_calls() {
    // A local file call is refused in a write transaction and in a read snapshot alike.
    let hash = || {
        let effect = crate::effects::LocalFileEffect::Hash {
            root: "/sync".to_string(),
            relative: "a.txt".to_string(),
        };
        IoCall::Effect(Box::new(Effect::LocalFile(effect)))
    };
    let refused = IoError::Unexpected {
        expected: "no slow external call inside a transaction",
        got: "Effect::LocalFile inside a transaction",
    };
    for mode in [TransactionMode::Write, TransactionMode::ReadSnapshot] {
        let mut procedure = script(vec![read_a(), hash()]);
        procedure.mode = mode;
        let mut operation = CallRun::new(procedure);
        operation.start();
        operation.step(started());
        let values = vec![(key("a"), None)];
        let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
        let abort = storage(StorageEffect::AbortTransaction { txn_id: txn() });
        assert_eq!(effects.as_slice(), &[abort], "{mode:?}");
        assert_eq!(operation.finalize(), Err(refused.clone()), "{mode:?}");
    }
    // Without a transaction the file call runs.
    let mut operation = run(script(vec![hash()]), false);
    assert!(matches!(
        operation.start().as_slice(),
        [Effect::LocalFile(_)]
    ));
}

#[test]
fn snapshot_keeps_blobs() {
    // A read snapshot still runs blob and staging-source calls, which stream the rows they name.
    let list = || BlobEffect::ListHidden {
        namespace: None,
        cursor: None,
    };
    let mut procedure = script(vec![read_a(), IoCall::blob(list())]);
    procedure.mode = TransactionMode::ReadSnapshot;
    let mut operation = CallRun::new(procedure);
    operation.start();
    operation.step(started());
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    assert_eq!(effects.as_slice(), &[Effect::blob(list())]);

    let health = crate::effects::StagingSourceEffect::Health {
        accesses: Vec::new(),
    };
    let mut procedure = script(vec![read_a(), IoCall::staging(health.clone())]);
    procedure.mode = TransactionMode::ReadSnapshot;
    let mut operation = CallRun::new(procedure);
    operation.start();
    operation.step(started());
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    assert_eq!(effects.as_slice(), &[Effect::staging(health.clone())]);

    // A write transaction still refuses staging-source calls and grouped local-file calls.
    let mut operation = run(script(vec![read_a(), IoCall::staging(health)]), true);
    operation.start();
    operation.step(started());
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    let abort = || storage(StorageEffect::AbortTransaction { txn_id: txn() });
    assert_eq!(effects.as_slice(), &[abort()]);
    assert_eq!(
        operation.finalize(),
        Err(IoError::Unexpected {
            expected: "no slow external call inside a transaction",
            got: "Effect::StagingSource inside a write transaction",
        })
    );

    let file = Effect::LocalFile(crate::effects::LocalFileEffect::Hash {
        root: "/sync".to_string(),
        relative: "a.txt".to_string(),
    });
    let grouped = IoCall::Group(crate::effects::EffectGroup {
        members: vec![file],
        limit: 1,
        form: crate::effects::GroupForm::All { deadline: None },
    });
    let mut operation = run(script(vec![read_a(), grouped]), true);
    operation.start();
    operation.step(started());
    let values = vec![(key("a"), None)];
    let effects = operation.step(Event::Storage(StorageEvent::BatchReadResult { values }));
    assert_eq!(effects.as_slice(), &[abort()]);
    assert_eq!(
        operation.finalize(),
        Err(IoError::Unexpected {
            expected: "no slow external call inside a transaction",
            got: "Effect::LocalFile inside a transaction",
        })
    );
}

#[test]
fn abort_ends_transaction() {
    let mut operation = run(script(vec![read_a()]), true);
    operation.start();
    operation.step(started());
    let abort = StorageEffect::AbortTransaction { txn_id: txn() };
    assert_eq!(operation.abort().as_slice(), &[storage(abort)]);
    assert!(operation.is_complete());
    assert_eq!(operation.finalize(), Err(IoError::Aborted));

    // A sent commit owns the transaction: abort adds nothing.
    let write = vec![("rows", key("a"), key("1"))];
    let mut operation = run(script(vec![IoCall::Write(write)]), true);
    operation.start();
    operation.step(started());
    let written = StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    };
    operation.step(Event::Storage(written));
    assert!(operation.abort().is_empty());
    assert!(!operation.is_complete());
}

// A commit storage rolled back for another cause is told like a conflict, and fails with it.
#[test]
fn rollback_told_distinctly() {
    let write = vec![("rows", key("a"), key("1"))];
    let mut operation = run(script(vec![IoCall::Write(write)]), true);
    operation.start();
    operation.step(started());
    let written = StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    };
    operation.step(Event::Storage(written));
    let cause = Box::new(StorageError::ReadError("counter".to_string()));
    let rolled = StorageEvent::Error {
        error: StorageError::RolledBack(cause.clone()),
    };
    assert!(operation.step(Event::Storage(rolled)).is_empty());
    assert!(
        operation.operation.rolled_back,
        "a rolled back commit is told"
    );
    let rolled = IoError::Storage(StorageError::RolledBack(cause));
    assert_eq!(operation.finalize(), Err(rolled));
}

#[test]
fn conflict_marks_retry() {
    let write = vec![("rows", key("a"), key("1"))];
    let mut operation = run(script(vec![IoCall::Write(write)]), true);
    operation.start();
    operation.step(started());
    let written = StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    };
    operation.step(Event::Storage(written));
    let conflict = StorageEvent::Error {
        error: StorageError::TransactionConflict,
    };
    assert!(operation.step(Event::Storage(conflict)).is_empty());
    assert!(operation.lost_conflict(), "runner records storage conflict");
    assert!(operation.operation.rolled_back, "a refused commit is told");
    let Err(error) = operation.finalize() else {
        panic!("a lost commit fails");
    };
    assert_eq!(error, IoError::Conflict);
    assert!(CallRun::<Script>::is_conflict(&error));
    let full = IoError::Storage(StorageError::QueueFull);
    assert!(!CallRun::<Script>::is_conflict(&full));
    assert_eq!(Script::conflict_retries(), 3);
    let mut fresh = run(script(Vec::new()), true);
    assert_eq!(fresh.on_conflict(3), AfterConflict::Rerun);
    assert_eq!(fresh.on_conflict(4), AfterConflict::Fail);
}

#[test]
fn passes_hold_scope() {
    let mut procedure = script(Vec::new());
    procedure.scope = Some(HoldScope::DocumentReconcile);
    let operation = run(procedure, false);
    assert_eq!(operation.hold_scope(), Some(HoldScope::DocumentReconcile));
}

#[test]
fn hung_adapter_fails() {
    let mut operation = run(script(vec![read_a()]), true);
    operation.start();
    operation.step(started());
    let effects = operation.step(Event::Hung { effect: "storage" });
    let abort = StorageEffect::AbortTransaction { txn_id: txn() };
    assert_eq!(effects.as_slice(), &[storage(abort)]);
    let hung = IoError::Hung { effect: "storage" };
    assert_eq!(operation.finalize(), Err(hung));
}

#[test]
fn child_returns_output() {
    let mut operation = run(script(vec![IoCall::child(script(Vec::new()))]), true);
    let effects = operation.start();
    assert_eq!(
        effects.len(),
        1,
        "a child call never opens the parent's transaction"
    );
    let Some(Effect::SubOperation(mut child)) = effects.into_iter().next() else {
        panic!("a child call is one sub operation");
    };
    assert!(child.start().is_empty(), "the child needs no I/O");
    assert!(child.is_complete());
    let event = child.finalize();
    let outcome = ChildOutcome::new::<Vec<IoResult>, IoError>(Ok(Vec::new()));
    assert_eq!(event, Event::Child(outcome));
    assert!(operation.step(event).is_empty());
    let Ok(mut seen) = operation.finalize() else {
        panic!("the parent finishes");
    };
    let result = seen.pop().map(IoResult::child::<Vec<IoResult>, IoError>);
    assert_eq!(result, Some(Ok(Ok(Vec::new()))));
}

#[test]
fn child_refuses_type() {
    let outcome = IoResult::Child(ChildOutcome::new::<u8, IoError>(Err(IoError::Aborted)));
    let refused = IoError::Unexpected {
        expected: type_name::<Result<u16, IoError>>(),
        got: "a child of another type",
    };
    assert_eq!(outcome.child::<u16, IoError>(), Err(refused));
    let refused = IoError::Unexpected {
        expected: type_name::<Result<u8, IoError>>(),
        got: "IoResult::Done",
    };
    assert_eq!(IoResult::Done.child::<u8, IoError>(), Err(refused));
    let failed = IoResult::Child(ChildOutcome::new::<u8, IoError>(Err(IoError::Aborted)));
    assert_eq!(failed.child::<u8, IoError>(), Ok(Err(IoError::Aborted)));
}

// A child output that is only `Send`, like a stream, still travels and compares.
#[test]
fn child_carries_send() {
    let outcome = || ChildOutcome::new::<std::cell::Cell<u8>, IoError>(Ok(std::cell::Cell::new(4)));
    assert_eq!(outcome(), outcome());
    let other = ChildOutcome::new::<std::cell::Cell<u8>, IoError>(Ok(std::cell::Cell::new(5)));
    assert_ne!(outcome(), other);
    let result = IoResult::Child(outcome()).child::<std::cell::Cell<u8>, IoError>();
    assert_eq!(
        result.map(|value| value.map(std::cell::Cell::into_inner)),
        Ok(Ok(4))
    );
}

#[test]
fn adds_counters_inside() {
    let usage = IoCall::AddUsage {
        space: "usage",
        deltas: Vec::new(),
        buckets: Vec::new(),
    };
    let counters = IoCall::AddCounters {
        space: "counters",
        deltas: Vec::new(),
    };
    let mut operation = run(script(vec![usage, counters]), true);
    let start = storage(StorageEffect::StartTransaction { read: false });
    assert_eq!(operation.start().as_slice(), &[start]);
    let usage = StorageEffect::AddUsage {
        key_space: "usage",
        deltas: Vec::new(),
        buckets: Vec::new(),
        txn_id: txn(),
    };
    assert_eq!(operation.step(started()).as_slice(), &[storage(usage)]);
    let written = || {
        Event::Storage(StorageEvent::BatchWriteResult {
            entries: Vec::new(),
        })
    };
    let counters = StorageEffect::AddCounters {
        key_space: "counters",
        deltas: Vec::new(),
        txn_id: txn(),
    };
    assert_eq!(operation.step(written()).as_slice(), &[storage(counters)]);
    let commit = StorageEffect::CommitTransaction { txn_id: txn() };
    assert_eq!(operation.step(written()).as_slice(), &[storage(commit)]);

    // Without a transaction the call has nothing to add to.
    let counters = IoCall::AddCounters {
        space: "counters",
        deltas: Vec::new(),
    };
    let mut operation = run(script(vec![counters]), false);
    assert!(operation.start().is_empty());
    let refused = IoError::Unexpected {
        expected: "a transaction",
        got: "IoCall::AddCounters",
    };
    assert_eq!(operation.finalize(), Err(refused));
}

#[test]
fn abort_sends_cleanup() {
    let id = ulid::Ulid::from(5u128);
    let release = || Effect::blob(BlobEffect::ReleaseReservation { id });
    let mut procedure = script(vec![read_a()]);
    procedure.cleanup = vec![IoCall::Effect(Box::new(release()))];
    let mut operation = run(procedure, true);
    operation.start();
    operation.step(started());
    let abort = storage(StorageEffect::AbortTransaction { txn_id: txn() });
    assert_eq!(operation.abort().as_slice(), &[abort, release()]);
    assert!(operation.abort().is_empty(), "cleanup is sent once");
    assert_eq!(operation.finalize(), Err(IoError::Aborted));

    // A hung adapter ends the run the same way.
    let mut procedure = script(vec![read_a()]);
    procedure.cleanup = vec![IoCall::Effect(Box::new(release()))];
    let mut operation = run(procedure, true);
    operation.start();
    operation.step(started());
    let effects = operation.step(Event::Hung { effect: "storage" });
    let abort = storage(StorageEffect::AbortTransaction { txn_id: txn() });
    assert_eq!(effects.as_slice(), &[abort, release()]);
}

#[test]
fn calls_after_commit() {
    let write = vec![("rows", key("a"), key("1"))];
    let mut procedure = script(vec![IoCall::Write(write)]);
    procedure.then = vec![
        IoCall::Delete(vec![("rows", key("old"))]),
        IoCall::Delay(Duration::from_secs(1)),
    ];
    let mut operation = run(procedure, true);
    operation.start();
    operation.step(started());
    let written = StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    };
    let commit = StorageEffect::CommitTransaction { txn_id: txn() };
    assert_eq!(
        operation.step(Event::Storage(written)).as_slice(),
        &[storage(commit)]
    );
    let committed = StorageEvent::TransactionCommitted {
        txn_id: txn(),
        sequence: 1,
    };
    let delete = StorageEffect::BatchDelete {
        deletes: vec![("rows", key("old"))],
        txn_id: None,
    };
    let effects = operation.step(Event::Storage(committed));
    assert_eq!(
        effects.as_slice(),
        &[storage(delete)],
        "outside the transaction"
    );
    // A failed call after the commit is logged and the next one runs.
    let failed = StorageEvent::Error {
        error: StorageError::QueueFull,
    };
    let effects = operation.step(Event::Storage(failed));
    assert_eq!(effects.as_slice(), &[Effect::Delay(Duration::from_secs(1))]);
    assert!(!operation.is_complete());
    // An abort now keeps the committed outcome.
    assert!(operation.abort().is_empty());
    assert_eq!(operation.finalize(), Ok(vec![IoResult::Done]));
}

/// Collects the formatted logs of a test.
struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut logs = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        logs.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn refused_wake_logged() {
    let (logs, _logged) = capture_logs();
    let wake = TaskEffect::ShortenTimer {
        key: TaskKey::DrainAppliedSync,
        after: Duration::ZERO,
    };
    let mut procedure = script(Vec::new());
    procedure.then = vec![IoCall::Effect(Box::new(Effect::Task(wake)))];
    let mut operation = run(procedure, false);
    assert_eq!(operation.start().len(), 1, "the wake is sent");
    let refused = TaskEvent::Error {
        key: Some(TaskKey::DrainAppliedSync),
        message: "queue full".to_string(),
    };
    assert!(operation.step(Event::Task(refused)).is_empty());
    assert_eq!(operation.finalize(), Ok(Vec::new()), "the outcome stays");
    let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("A call after the commit failed"), "{logs}");
    assert!(logs.contains("queue full"), "{logs}");
}

/// The logs of this thread, until the returned guard drops.
fn capture_logs() -> (
    std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    tracing::subscriber::DefaultGuard,
) {
    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || Captured(sink.clone()))
        .with_ansi(false)
        .finish();
    (logs, tracing::subscriber::set_default(subscriber))
}

// A child after the commit that ends with its error is logged without its private details.
#[test]
fn failed_child_logged() {
    let (logs, _logged) = capture_logs();
    let mut procedure = script(Vec::new());
    procedure.then = vec![IoCall::child(script(Vec::new()))];
    let mut operation = run(procedure, false);
    assert_eq!(operation.start().len(), 1, "the child is started");
    let failed = ChildOutcome::new::<u8, IoError>(Err(IoError::Codec("secret".to_string())));
    assert!(operation.step(Event::Child(failed)).is_empty());
    assert_eq!(operation.finalize(), Ok(Vec::new()), "the outcome stays");
    let logs = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("A call after the commit failed"), "{logs}");
    assert!(!logs.contains("secret"), "{logs}");
}

#[test]
fn early_finalize_unfinished() {
    let mut procedure = script(Vec::new());
    procedure.then = vec![IoCall::Delay(Duration::from_secs(1))];
    let mut operation = run(procedure, false);
    assert_eq!(
        operation.start().as_slice(),
        &[Effect::Delay(Duration::from_secs(1))]
    );
    assert!(!operation.is_complete());
    assert_eq!(operation.finalize(), Err(IoError::Unfinished));
}

#[test]
fn reads_expected_answers() {
    let value: crate::types::Value = b"v".to_vec().into();
    let one = IoResult::Values(vec![Some(value.clone())]);
    assert_eq!(one.value(), Ok(Some(value.clone())));
    assert_eq!(IoResult::Values(vec![None]).value(), Ok(None));
    assert_eq!(IoResult::Done.done(), Ok(()));
    let page = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert_eq!(page.page(), Ok((Vec::new(), None)));
    assert_eq!(
        IoResult::Event(Box::new(crate::events::Event::Delayed)).event(),
        Ok(crate::events::Event::Delayed)
    );
}

#[test]
fn names_other_answers() {
    let two = IoResult::Values(vec![None, None]);
    assert_eq!(
        two.value(),
        Err(IoError::Unexpected {
            expected: "IoResult::Values with one value",
            got: "IoResult::Values",
        })
    );
    assert_eq!(
        IoResult::Woke.done(),
        Err(IoError::Unexpected {
            expected: "IoResult::Done",
            got: "IoResult::Woke",
        })
    );
    let event = IoResult::Event(Box::new(crate::events::Event::Delayed));
    assert!(matches!(
        event.values(),
        Err(IoError::Unexpected {
            expected: "IoResult::Values",
            ..
        })
    ));
}

fn stored(event: StorageEvent) -> IoResult {
    IoResult::Event(Box::new(Event::Storage(event)))
}

// A batch read or iteration effect, used inside a caller's transaction, answers like its call.
#[test]
fn reads_effect_answers() {
    let key = Key::from(vec![1]);
    let value = Value::from(vec![2]);
    let batch = StorageEvent::BatchReadResult {
        values: vec![(key.clone(), Some(value.clone()))],
    };
    assert_eq!(stored(batch).value(), Ok(Some(value.clone())));
    let iter = StorageEvent::IterResult {
        values: vec![(key.clone(), value.clone())],
        next_start_after: Some(key.clone()),
    };
    assert_eq!(
        stored(iter).page(),
        Ok((vec![(key.clone(), value)], Some(key)))
    );
}

// A storage failure an effect answers with reads as the runner reports its own calls' failures.
#[test]
fn maps_storage_errors() {
    let conflict = StorageEvent::Error {
        error: StorageError::TransactionConflict,
    };
    assert_eq!(stored(conflict).page(), Err(IoError::Conflict));
    let timeout = StorageEvent::Error {
        error: StorageError::Timeout,
    };
    assert_eq!(
        stored(timeout).values(),
        Err(IoError::Storage(StorageError::Timeout))
    );
    assert!(matches!(
        stored(StorageEvent::SyncAllFinished).page(),
        Err(IoError::Unexpected { .. })
    ));
}

// A net call runs as its effect, and its answer reads back as the net event.
#[test]
fn reads_net_events() {
    let wake = NetEffect::WakeInbox(Vec::new());
    let mut operation = run(script(vec![IoCall::net(wake.clone())]), false);
    assert_eq!(operation.start().as_slice(), &[Effect::Net(wake)]);
    assert!(operation.step(Event::Net(NetEvent::InboxWoken)).is_empty());
    let mut seen = operation.finalize().expect("the net call finishes");
    let answer = seen.pop().map(IoResult::net);
    assert_eq!(answer, Some(Ok(NetEvent::InboxWoken)));
    let refused = IoError::Unexpected {
        expected: "a net event",
        got: "TaskEvent::TimerCancelled",
    };
    assert_eq!(IoResult::Event(Box::new(cancelled())).net(), Err(refused));
    let refused = IoError::Unexpected {
        expected: "IoResult::Event",
        got: "IoResult::Done",
    };
    assert_eq!(IoResult::Done.net(), Err(refused));
}

// A task call runs as its effect, and its answer reads back as the task event.
#[test]
fn reads_task_events() {
    let cancel = TaskEffect::CancelTimer {
        key: TaskKey::DrainSyncOutbox,
    };
    let mut operation = run(script(vec![IoCall::task(cancel.clone())]), false);
    assert_eq!(operation.start().as_slice(), &[Effect::Task(cancel)]);
    assert!(operation.step(cancelled()).is_empty());
    let mut seen = operation.finalize().expect("the task call finishes");
    let expected = TaskEvent::TimerCancelled {
        key: TaskKey::DrainSyncOutbox,
    };
    assert_eq!(seen.pop().map(IoResult::task), Some(Ok(expected)));
    let woken = IoResult::Event(Box::new(Event::Net(NetEvent::InboxWoken)));
    let refused = IoError::Unexpected {
        expected: "a task event",
        got: "NetEvent::InboxWoken",
    };
    assert_eq!(woken.task(), Err(refused));
    let refused = IoError::Unexpected {
        expected: "IoResult::Event",
        got: "IoResult::Woke",
    };
    assert_eq!(IoResult::Woke.task(), Err(refused));
}

fn stage() -> Effect {
    Effect::Metadata(MetadataEffect::StageGraphs {
        changes: vec![MetadataEffect::DeleteGraph {
            graph_iri: "urn:graph".to_string(),
        }],
        records: Vec::new(),
    })
}

fn staged(txn_id: TxnId) -> Event {
    Event::Metadata(MetadataEvent::GraphsStaged {
        txn_id,
        answers: Vec::new(),
    })
}

// The transaction of staged graph changes becomes the one of the run: its rows join it, its
// outcome commits it and its failure aborts it.
#[test]
fn run_owns_stage() {
    let write = || IoCall::Write(vec![("rows", key("a"), key("b"))]);
    let begun = || {
        let calls = vec![IoCall::from(stage()), read_a(), write()];
        let mut operation = run(script(calls), true);
        assert_eq!(operation.start().as_slice(), &[stage()]);
        let read = StorageEffect::BatchRead {
            reads: vec![("rows", key("a"))],
            txn_id: Some(txn()),
        };
        assert_eq!(operation.step(staged(txn())).as_slice(), &[storage(read)]);
        operation
    };
    let values = |values| Event::Storage(StorageEvent::BatchReadResult { values });
    let mut operation = begun();
    let joined = StorageEffect::BatchWrite {
        writes: vec![("rows", key("a"), key("b"))],
        txn_id: Some(txn()),
    };
    let read = values(vec![(key("a"), None)]);
    assert_eq!(operation.step(read).as_slice(), &[storage(joined)]);
    let entries = vec![("rows", key("a"))];
    let written = Event::Storage(StorageEvent::BatchWriteResult { entries });
    let commit = StorageEffect::CommitTransaction { txn_id: txn() };
    assert_eq!(operation.step(written).as_slice(), &[storage(commit)]);

    let mut operation = begun();
    let abort = StorageEffect::AbortTransaction { txn_id: txn() };
    let short = values(Vec::new());
    assert_eq!(operation.step(short).as_slice(), &[storage(abort)]);
}

// A stage the graph store refused begins nothing, so the next storage call opens a transaction.
#[test]
fn refused_stage_opens() {
    let mut operation = run(script(vec![IoCall::from(stage()), read_a()]), true);
    operation.start();
    let refused = Event::Metadata(MetadataEvent::Error {
        graph_iri: None,
        error: crate::metadata::MetadataError::HandleMissing,
    });
    let start = storage(StorageEffect::StartTransaction { read: false });
    assert_eq!(operation.step(refused).as_slice(), &[start]);
}

// Staged changes a run could not commit with its rows are refused before anyone stages them.
#[test]
fn misplaced_stage_refused() {
    let refused = |operation: CallRun<Script>| {
        let error = operation.finalize().unwrap_err();
        let expected = "MetadataEffect::StageGraphs";
        assert!(matches!(error, IoError::Unexpected { got, .. } if got == expected));
    };
    for mode in [
        TransactionMode::None,
        TransactionMode::Separate,
        TransactionMode::ReadSnapshot,
    ] {
        let mut alone = script(vec![IoCall::from(stage())]);
        alone.mode = mode;
        let mut operation = CallRun::new(alone);
        assert!(operation.start().is_empty(), "{mode:?}");
        refused(operation);
    }
    let mut late = run(script(vec![read_a(), IoCall::from(stage())]), true);
    late.start();
    late.step(started());
    let read = StorageEvent::BatchReadResult {
        values: vec![(key("a"), None)],
    };
    let abort = StorageEffect::AbortTransaction { txn_id: txn() };
    let ended = late.step(Event::Storage(read));
    assert_eq!(ended.as_slice(), &[storage(abort)]);
    refused(late);

    let group = EffectGroup {
        members: vec![stage()],
        limit: 1,
        form: GroupForm::Window,
    };
    let mut grouped = run(script(vec![IoCall::Group(group)]), true);
    assert!(grouped.start().is_empty());
    refused(grouped);
}
