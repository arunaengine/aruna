//! Tests unlock session extensions: recorded delays, shortened timers and refused extensions.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::bucket::key::lock::LockBucketOperation;
use crate::s3::bucket::key::test_rows::authority_rows;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::StorageEffect;
use aruna_core::handle::Handle;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode};
use aruna_core::structs::storage::format::Compression;
use aruna_core::task::TaskEvent;
use std::time::SystemTime;

const BUCKET_ID: Ulid = Ulid::from_bytes([4; 16]);
const SESSION: Ulid = Ulid::from_bytes([8; 16]);

fn user(seed: u8) -> UserId {
    UserId::new(Ulid::from_bytes([seed; 16]), RealmId::from_bytes([1; 32]))
}

fn event(event: Event) -> IoResult {
    IoResult::Event(Box::new(event))
}

fn blob(blob: BlobEvent) -> IoResult {
    event(Event::blob(blob))
}

fn intent_done(result: Result<(), StorageError>) -> IoResult {
    IoResult::Child(ChildOutcome::new(result))
}

fn kept(stored: bool) -> IoResult {
    IoResult::Child(ChildOutcome::new(Ok::<_, AuditError>(stored)))
}

fn asked(turn: &ExtendTurn) -> &Effect {
    match turn {
        Ok(Next::Call(IoCall::Effect(effect))) => effect,
        other => panic!("expected an effect call, got {other:?}"),
    }
}

/// The record the audit write child of `turn` stores.
fn intent_of(turn: ExtendTurn) -> BucketAuditRecord {
    let Ok(Next::Call(IoCall::Child(mut child))) = turn else {
        panic!("expected the intent, got {turn:?}");
    };
    let effects = child.start();
    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected the intent, got {effects:?}");
    };
    BucketAuditRecord::from_bytes(&writes[0].2).unwrap()
}

fn read(caller: UserId) -> (ExtendBucketOperation, ExtendTurn) {
    let mut operation = ExtendBucketOperation::new(ExtendInput {
        bucket: "bucket".to_string(),
        group_id: Ulid::from_bytes([3; 16]),
        node_id: iroh::SecretKey::from_bytes(&[2; 32]).public(),
        caller,
        accounts: vec![caller],
        generation: 2,
        session_id: SESSION,
        duration: Some(Duration::from_secs(30)),
        realm_id: RealmId::from_bytes([1; 32]),
        now_ms: 1_000,
    });
    operation.first().unwrap();
    let info = BucketInfo {
        group_id: Ulid::from_bytes([3; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: user(1),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(BUCKET_ID),
        key_generation: 3,
        ..Default::default()
    };
    let rows = authority_rows(&info, Some(&settings), &[]);
    let values = rows.into_iter().map(|(_, value)| value).collect();
    let turn = operation.next(IoResult::Values(values));
    (operation, turn)
}

/// Answers the registry check before the intent with the running session.
fn checked(operation: &mut ExtendBucketOperation, turn: &ExtendTurn) -> ExtendTurn {
    let check = BlobEffect::ReadKeyStatus {
        bucket_id: BUCKET_ID,
    };
    assert_eq!(asked(turn), &Effect::blob(check));
    let generations = vec![status(Some(Duration::from_secs(60)))];
    operation.next(blob(BlobEvent::KeyStatus { generations }))
}

/// Answers the synced intent of an authorized extension.
fn synced(operation: &mut ExtendBucketOperation, turn: &ExtendTurn) -> ExtendTurn {
    let intent = intent_of(checked(operation, turn));
    assert_eq!(
        (intent.action, intent.outcome, intent.deadline_ms),
        (AuditAction::Extend, AuditOutcome::Intent, Some(31_000))
    );
    operation.next(intent_done(Ok(())))
}

fn status(remaining: Option<Duration>) -> UnlockStatus {
    UnlockStatus {
        key: BucketKeyRef::new(BUCKET_ID, 2),
        session_id: SESSION,
        sequence: ulid::Ulid::from_parts(1, 1),
        deadline_ms: remaining.and_then(|left| deadline_after(1_000, left)),
        active: true,
        unlocked_at: SystemTime::UNIX_EPOCH,
        remaining,
        max_remaining: Some(Duration::from_secs(90)),
    }
}

fn session_ticket() -> KeyTicket {
    KeyTicket {
        key: BucketKeyRef::new(BUCKET_ID, 2),
        session_id: SESSION,
    }
}

/// An extension whose intent is synced, waiting for the registry.
fn extending(seconds: u64) -> ExtendBucketOperation {
    let (mut operation, turn) = read(user(1));
    operation.input.duration = Some(Duration::from_secs(seconds));
    checked(&mut operation, &turn).unwrap();
    operation.next(intent_done(Ok(()))).unwrap();
    operation
}

async fn on_scheduler<T: std::fmt::Debug, E: std::fmt::Debug>(
    scheduler: &aruna_scheduler::TaskHandle,
    turn: Result<Next<T>, E>,
) -> IoResult {
    let Ok(Next::Call(IoCall::Effect(effect))) = turn else {
        panic!("expected a timer effect, got {turn:?}");
    };
    IoResult::Event(Box::new(scheduler.send_effect(*effect).await))
}

#[test]
fn delayed_extension_recorded() {
    let (mut operation, turn) = read(user(1));
    operation.input.duration = Some(Duration::from_secs(60));
    let intent = intent_of(checked(&mut operation, &turn));
    assert_eq!(intent.deadline_ms, Some(61_000));
    operation.next(intent_done(Ok(()))).unwrap();
    let mut current = status(Some(Duration::from_secs(60)));
    current.deadline_ms = Some(91_000);
    operation
        .next(blob(BlobEvent::KeyExtended {
            status: current.clone(),
        }))
        .unwrap();
    let armed = TaskEvent::TimerScheduled {
        key: lock_timer(&session_ticket()),
        after: Duration::from_secs(60),
    };
    operation.next(event(Event::Task(armed))).unwrap();
    let record = operation.outcome.clone().unwrap();
    assert_eq!(
        (record.deadline_ms, record.sequence),
        (Some(91_000), Some(current.sequence))
    );
    let mut unlocked = intent.clone();
    unlocked.event_id = Ulid::from_parts(0, 1);
    unlocked.action = AuditAction::Unlock;
    unlocked.outcome = AuditOutcome::Applied;
    unlocked.sequence = Some(Ulid::from_parts(0, 1));
    assert_eq!(
        crate::s3::bucket::key::restart::replay(&[unlocked.clone(), intent.clone()], 76_000),
        [2]
    );
    assert_eq!(
        crate::s3::bucket::key::restart::replay(&[unlocked, intent, record], 76_000),
        [2]
    );
}

struct TimerSender(tokio::sync::mpsc::Sender<aruna_core::task::TaskKey>);

#[async_trait::async_trait]
impl aruna_scheduler::InboundTaskHandler for TimerSender {
    async fn handle_timer(&self, key: aruna_core::task::TaskKey) {
        self.0.send(key).await.unwrap();
    }
}

async fn scheduler() -> (
    aruna_scheduler::TaskHandle,
    tokio::sync::mpsc::Receiver<aruna_core::task::TaskKey>,
) {
    let scheduler = aruna_scheduler::TaskHandle::new();
    let (sender, fired) = tokio::sync::mpsc::channel(2);
    scheduler
        .set_inbound_handler(std::sync::Arc::new(TimerSender(sender)))
        .await;
    (scheduler, fired)
}

#[tokio::test(start_paused = true)]
async fn reversed_extensions_shorten() {
    for remaining in [None, Some(Duration::from_secs(90))] {
        let (mut first, mut second) = (extending(30), extending(30));
        let older = first.next(blob(BlobEvent::KeyExtended {
            status: status(remaining),
        }));
        let newer = second.next(blob(BlobEvent::KeyExtended {
            status: status(Some(Duration::from_secs(30))),
        }));
        let (scheduler, mut fired) = scheduler().await;
        let start = tokio::time::Instant::now();
        let answer = on_scheduler(&scheduler, newer).await;
        second.next(answer).unwrap();
        if remaining.is_some() {
            let answer = on_scheduler(&scheduler, older).await;
            first.next(answer).unwrap();
        } else {
            assert!(matches!(older, Ok(Next::Call(IoCall::Child(_)))));
        }
        assert_eq!(fired.recv().await.unwrap(), lock_timer(&session_ticket()));
        assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(30));
        scheduler.shutdown(Duration::ZERO).await;
    }
}

fn timed_lock() -> LockBucketOperation {
    let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let mut callback = LockBucketOperation::timed(session_ticket(), node, 1_000);
    callback.first().unwrap();
    callback
}

#[tokio::test(start_paused = true)]
async fn reversed_rearms_shorten() {
    let mut callback = timed_lock();
    let stale = callback.next(blob(BlobEvent::KeyLocked {
        locked: Vec::new(),
        sequence: Ulid::nil(),
        live: Some(Box::new(status(Some(Duration::from_secs(90))))),
    }));
    let mut extension = extending(30);
    let newer = extension.next(blob(BlobEvent::KeyExtended {
        status: status(Some(Duration::from_secs(30))),
    }));
    let (scheduler, mut fired) = scheduler().await;
    let start = tokio::time::Instant::now();
    let answer = on_scheduler(&scheduler, newer).await;
    extension.next(answer).unwrap();
    let answer = on_scheduler(&scheduler, stale).await;
    callback.next(answer).unwrap();
    assert_eq!(fired.recv().await.unwrap(), lock_timer(&session_ticket()));
    assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(30));
    scheduler.shutdown(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn reversed_timers_rearm() {
    let (mut first, mut second) = (extending(30), extending(90));
    let mut short = status(Some(Duration::from_secs(30)));
    short.sequence = Ulid::from_parts(1, 1);
    let mut long = status(Some(Duration::from_secs(90)));
    long.sequence = Ulid::from_parts(1, 2);
    let first_reset = first.next(blob(BlobEvent::KeyExtended { status: short }));
    let second_reset = second.next(blob(BlobEvent::KeyExtended {
        status: long.clone(),
    }));
    let (scheduler, mut fired) = scheduler().await;
    let start = tokio::time::Instant::now();
    let answer = on_scheduler(&scheduler, second_reset).await;
    second.next(answer).unwrap();
    let answer = on_scheduler(&scheduler, first_reset).await;
    first.next(answer).unwrap();
    let ticket = session_ticket();
    assert_eq!(fired.recv().await.unwrap(), lock_timer(&ticket));
    assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(30));
    let mut callback = timed_lock();
    long.remaining = Some(Duration::from_secs(60));
    let rearm = callback.next(blob(BlobEvent::KeyLocked {
        locked: Vec::new(),
        sequence: Ulid::nil(),
        live: Some(Box::new(long)),
    }));
    let answer = on_scheduler(&scheduler, rearm).await;
    let Ok(Next::Done(result)) = callback.next(answer) else {
        panic!("the re-armed timer ends the stale lock");
    };
    assert!(result.locked.is_empty());
    assert_eq!(fired.recv().await.unwrap(), lock_timer(&ticket));
    assert_eq!(tokio::time::Instant::now() - start, Duration::from_secs(90));
    let mut callback = timed_lock();
    let turn = callback.next(blob(BlobEvent::KeyLocked {
        locked: vec![ticket],
        sequence: Ulid::from_parts(1, 3),
        live: None,
    }));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    scheduler.shutdown(Duration::ZERO).await;
}

#[test]
fn extends_source_generation() {
    // Generation 2 is a source generation while 3 is active; its session is extended.
    let (mut operation, turn) = read(user(1));
    // The deadline moves only after its intent reached the disk.
    let turn = synced(&mut operation, &turn);
    let extend = BlobEffect::ExtendKey {
        key: BucketKeyRef::new(BUCKET_ID, 2),
        session_id: SESSION,
        duration: Some(Duration::from_secs(30)),
    };
    assert_eq!(asked(&turn), &Effect::blob(extend));
    let remaining = Some(Duration::from_secs(30));
    let turn = operation.next(blob(BlobEvent::KeyExtended {
        status: status(remaining),
    }));
    let reset = TaskEffect::ShortenTimer {
        key: lock_timer(&session_ticket()),
        after: Duration::from_secs(30),
    };
    assert_eq!(asked(&turn), &Effect::Task(reset));
    let armed = TaskEvent::TimerScheduled {
        key: lock_timer(&session_ticket()),
        after: Duration::from_secs(30),
    };
    operation.next(event(Event::Task(armed))).unwrap();
    let record = operation.outcome.clone().unwrap();
    assert_eq!(
        (record.action, record.outcome, record.deadline_ms),
        (AuditAction::Extend, AuditOutcome::Applied, Some(31_000))
    );
    assert_eq!(
        operation.next(kept(true)),
        Ok(Next::Done(status(remaining)))
    );
}

#[test]
fn refuses_bad_extensions() {
    let (mut operation, turn) = read(user(1));
    synced(&mut operation, &turn).unwrap();
    let mismatch = || BlobError::BucketKey(BucketKeyError::SessionMismatch);
    operation.next(blob(BlobEvent::Error(mismatch()))).unwrap();
    // The refused extension records a failed outcome before the error is reported.
    let record = operation.outcome.clone().unwrap();
    assert_eq!(
        (record.action, record.outcome, record.session_id),
        (AuditAction::Extend, AuditOutcome::Failed, Some(SESSION))
    );
    assert_eq!(
        operation.next(kept(true)),
        Err(ExtendError::Blob(mismatch()))
    );

    let (mut operation, turn) = read(user(9));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
    assert_eq!(
        operation.next(IoResult::Values(vec![None])),
        Err(ExtendError::NotHolder)
    );

    // An intent that cannot be stored leaves the deadline as it was.
    let (mut operation, turn) = read(user(1));
    checked(&mut operation, &turn).unwrap();
    assert_eq!(
        operation.next(intent_done(Err(StorageError::Timeout))),
        Err(ExtendError::Storage(StorageError::Timeout))
    );
}

#[test]
fn registry_refusal_unrecorded() {
    // A session the registry does not hold, or a bound past its maximum, writes no intent.
    let other = UnlockStatus {
        session_id: Ulid::from_bytes([9; 16]),
        ..status(None)
    };
    let short = UnlockStatus {
        max_remaining: Some(Duration::from_secs(10)),
        ..status(None)
    };
    let refusals = [
        (other, BucketKeyError::SessionMismatch),
        (short, BucketKeyError::InvalidDuration),
    ];
    for (generation, error) in refusals {
        let (mut operation, _) = read(user(1));
        let generations = vec![generation];
        assert_eq!(
            operation.next(blob(BlobEvent::KeyStatus { generations })),
            Err(ExtendError::Blob(BlobError::BucketKey(error)))
        );
    }
}

#[test]
fn kept_failure_reconciles() {
    // The registry refuses after the intent, and its failed outcome is kept for later.
    let (mut operation, turn) = read(user(1));
    let intent = intent_of(checked(&mut operation, &turn));
    operation.next(intent_done(Ok(()))).unwrap();
    let mismatch = || BlobError::BucketKey(BucketKeyError::SessionMismatch);
    operation.next(blob(BlobEvent::Error(mismatch()))).unwrap();
    let record = operation.outcome.clone().unwrap();
    assert_eq!(
        (record.outcome, record.intent_id),
        (AuditOutcome::Failed, Some(intent.event_id))
    );
    assert_eq!(
        operation.next(kept(false)),
        Err(ExtendError::Blob(mismatch()))
    );

    // After a restart the kept record is stored; the session that had ended stays ended.
    let unlock = BucketAuditRecord {
        event_id: Ulid::from_parts(1, 0),
        action: AuditAction::Unlock,
        outcome: AuditOutcome::Applied,
        sequence: None,
        deadline_ms: Some(1_000),
        intent_id: None,
        ..intent.clone()
    };
    let mut trail = vec![unlock, intent, record];
    trail.sort_by_key(BucketAuditRecord::key);
    let open = crate::s3::bucket::key::restart::replay(&trail, 2_000);
    assert!(open.is_empty(), "{open:?}");
}
