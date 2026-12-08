//! Extends a running unlock session of one key generation: the new deadline counts from now and
//! never passes the maximum counted from the session start. The session timer moves with it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::s3::bucket::audit_retry::{AuditError, AuditWrite, KeepAudit};
use crate::s3::bucket::key::lock::{answers_timer, lock_timer};
use crate::s3::bucket::key::rows::{SettingsError, authority_keys, parse_authority};
use crate::s3::object::put::abe::keyed;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::{BlobEffect, Effect};
use aruna_core::errors::{BlobError, ConversionError, StorageError};
use aruna_core::events::{BlobEvent, Event};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::BUCKET_HOLDER_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::encryption::{
    BucketHolder, BucketKeyError, BucketKeyRef, HolderOrigin, KeyTicket, UnlockStatus,
    deadline_after,
};
use aruna_core::structs::storage::key_audit::{AuditAction, AuditOutcome, BucketAuditRecord};
use aruna_core::task::TaskEffect;
use aruna_core::types::{GroupId, Value};
use aruna_core::user::id::UserId;
use std::time::Duration;
use thiserror::Error;
use ulid::Ulid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExtendStep {
    ReadBucket,
    ReadGrant,
    CheckSession,
    WriteIntent,
    ExtendKey,
    MoveTimer,
    WriteAudit,
}

#[derive(Debug, Error, PartialEq)]
pub enum ExtendError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error(transparent)]
    Settings(#[from] SettingsError),
    #[error(transparent)]
    Blob(#[from] BlobError),
    #[error("the bucket has no keys")]
    NotEncrypted,
    #[error("the caller holds no key of this bucket")]
    NotHolder,
    #[error("unexpected event in state {state}: expected {expected}, got {received}")]
    InvalidStateEvent {
        state: String,
        expected: &'static str,
        received: &'static str,
    },
    #[error("the extension did not finish")]
    NotFinished,
}

impl From<IoError> for ExtendError {
    fn from(error: IoError) -> Self {
        Self::Storage(error.into())
    }
}

crate::s3::bucket::audit_retry::audit_failure!(ExtendError, "WriteAudit");

type ExtendTurn = Result<Next<UnlockStatus>, ExtendError>;

/// An extension of `session_id` in `generation`; implicit authority is read right before it.
#[derive(Debug, PartialEq)]
pub struct ExtendInput {
    pub bucket: String,
    pub group_id: GroupId,
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub caller: UserId,
    pub generation: u64,
    pub session_id: Ulid,
    pub duration: Option<Duration>,
    pub now_ms: u64,
}

#[derive(Debug, PartialEq)]
pub struct ExtendBucketOperation {
    input: ExtendInput,
    step: ExtendStep,
    key: Option<BucketKeyRef>,
    status: Option<UnlockStatus>,
    outcome: Option<BucketAuditRecord>,
    /// Why the registry refused the extension, reported once its failed outcome is recorded.
    failure: Option<ExtendError>,
    /// The event id of the stored intent, which the outcome names.
    intent_id: Option<Ulid>,
    ids: IdMint,
}

impl ExtendBucketOperation {
    pub fn new(input: ExtendInput) -> Self {
        Self {
            input,
            step: ExtendStep::ReadBucket,
            key: None,
            status: None,
            outcome: None,
            failure: None,
            intent_id: None,
            ids: IdMint::default(),
        }
    }

    fn call(&mut self, step: ExtendStep, call: IoCall) -> ExtendTurn {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn refused(&self, received: Event) -> ExtendTurn {
        match received.into_blob() {
            Ok(BlobEvent::Error(error)) => Err(error.into()),
            Ok(other) => Err(ExtendError::InvalidStateEvent {
                state: format!("{:?}", self.step),
                expected: "the event of the current step",
                received: other.label(),
            }),
            Err(other) => Err(ExtendError::InvalidStateEvent {
                state: format!("{:?}", self.step),
                expected: "the event of the current step",
                received: other.label(),
            }),
        }
    }

    fn authorize(&mut self, values: Vec<Option<Value>>) -> ExtendTurn {
        let (realm_id, group_id) = (self.input.realm_id, self.input.group_id);
        let state = parse_authority(keyed(&values), realm_id, group_id)?;
        let bucket_id = state.settings.bucket_id.ok_or(ExtendError::NotEncrypted)?;
        self.key = Some(BucketKeyRef::new(bucket_id, self.input.generation));
        let caller = self.input.caller;
        if state.info.created_by == caller || state.admins.contains(&caller) {
            return self.check_session();
        }
        let grant = [&bucket_id.to_bytes()[..], &caller.to_storage_key()].concat();
        let read = read_row(BUCKET_HOLDER_KEYSPACE, grant);
        self.call(ExtendStep::ReadGrant, read)
    }

    fn grant_read(&mut self, value: Option<Value>) -> ExtendTurn {
        let grant = value
            .map(|value| BucketHolder::from_bytes(&value))
            .transpose()?;
        match grant {
            Some(grant) if grant.origin == HolderOrigin::Explicit => self.check_session(),
            _ => Err(ExtendError::NotHolder),
        }
    }

    /// Asks the registry first, so an extension it would refuse writes no intent at all.
    fn check_session(&mut self) -> ExtendTurn {
        let key = self.key.ok_or(ExtendError::NotFinished)?;
        let status = Effect::blob(BlobEffect::ReadKeyStatus {
            bucket_id: key.bucket_id,
        });
        self.call(ExtendStep::CheckSession, status.into())
    }

    fn session_checked(&mut self, generations: &[UnlockStatus]) -> ExtendTurn {
        let (key, session_id) = (self.key, self.input.session_id);
        let current = generations.iter().find(|status| {
            Some(status.key) == key && status.session_id == session_id && status.active
        });
        let Some(current) = current else {
            return Err(BlobError::BucketKey(BucketKeyError::SessionMismatch).into());
        };
        let past_max = matches!(
            (self.input.duration, current.max_remaining),
            (Some(asked), Some(max)) if asked > max
        );
        if past_max {
            return Err(BlobError::BucketKey(BucketKeyError::InvalidDuration).into());
        }
        self.write_intent()
    }

    /// A synced intent records the extension before the registry applies it.
    fn write_intent(&mut self) -> ExtendTurn {
        let key = self.key.ok_or(ExtendError::NotFinished)?;
        let now_ms = self.input.now_ms;
        let deadline = self
            .input
            .duration
            .and_then(|left| deadline_after(now_ms, left));
        let intent = self.record(key, AuditOutcome::Intent, deadline);
        self.intent_id = Some(intent.event_id);
        let write = AuditWrite::new(&intent, true)?;
        self.call(ExtendStep::WriteIntent, IoCall::child(write))
    }

    fn record(
        &mut self,
        key: BucketKeyRef,
        outcome: AuditOutcome,
        deadline_ms: Option<u64>,
    ) -> BucketAuditRecord {
        BucketAuditRecord {
            event_id: self.ids.mint(self.input.now_ms),
            bucket_id: key.bucket_id,
            at_ms: self.input.now_ms,
            action: AuditAction::Extend,
            actor: Some(self.input.caller),
            node_id: self.input.node_id,
            generation: Some(key.generation),
            session_id: Some(self.input.session_id),
            intent_id: match outcome {
                AuditOutcome::Intent => None,
                AuditOutcome::Applied | AuditOutcome::Failed => self.intent_id,
            },
            sequence: None,
            deadline_ms,
            reason: None,
            outcome,
        }
    }

    /// The registry refuses a session of another generation and any bound past the maximum.
    fn extend(&mut self) -> ExtendTurn {
        let key = self.key.ok_or(ExtendError::NotFinished)?;
        let extend = Effect::blob(BlobEffect::ExtendKey {
            key,
            session_id: self.input.session_id,
            duration: self.input.duration,
        });
        self.call(ExtendStep::ExtendKey, extend.into())
    }

    fn move_timer(&mut self, status: UnlockStatus) -> ExtendTurn {
        let foreign = Some(status.key) != self.key || status.session_id != self.input.session_id;
        if foreign {
            return self.reject(BlobError::BucketKey(BucketKeyError::SessionMismatch).into());
        }
        let ticket = KeyTicket {
            key: status.key,
            session_id: status.session_id,
        };
        let key = lock_timer(&ticket);
        let remaining = status.remaining;
        self.status = Some(status);
        let Some(after) = remaining else {
            return self.audit();
        };
        let shorten = Effect::Task(TaskEffect::ShortenTimer { key, after });
        self.call(ExtendStep::MoveTimer, shorten.into())
    }

    fn audit(&mut self) -> ExtendTurn {
        let status = self.status.as_ref().ok_or(ExtendError::NotFinished)?;
        let (key, deadline_ms, sequence) = (status.key, status.deadline_ms, status.sequence);
        let mut record = self.record(key, AuditOutcome::Applied, deadline_ms);
        record.sequence = Some(sequence);
        self.keep_outcome(record)
    }

    /// A refused extension records its failed outcome, so the synced intent never reads as
    /// applied at restart.
    fn reject(&mut self, error: ExtendError) -> ExtendTurn {
        let Some(key) = self.key else {
            return Err(error);
        };
        self.failure = Some(error);
        let record = self.record(key, AuditOutcome::Failed, None);
        self.keep_outcome(record)
    }

    fn keep_outcome(&mut self, record: BucketAuditRecord) -> ExtendTurn {
        self.outcome = Some(record.clone());
        let keep = KeepAudit::new(vec![record]);
        self.call(ExtendStep::WriteAudit, IoCall::child(keep))
    }

    /// The new deadline already applies; a lost audit write does not undo it.
    fn finish(&mut self, kept: Result<bool, AuditError>) -> ExtendTurn {
        kept?;
        if let Some(error) = self.failure.take() {
            return Err(error);
        }
        let status = self.status.take().ok_or(ExtendError::NotFinished)?;
        Ok(Next::Done(status))
    }

    fn event_answered(&mut self, event: Event) -> ExtendTurn {
        match (self.step, event) {
            // A timer that did not move only records the lock late; admission ends on time.
            (ExtendStep::MoveTimer, Event::Task(event))
                if self.status.as_ref().is_some_and(|status| {
                    let ticket = KeyTicket {
                        key: status.key,
                        session_id: status.session_id,
                    };
                    answers_timer(&event, &lock_timer(&ticket))
                }) =>
            {
                self.audit()
            }
            (step, Event::Blob(blob)) => match (step, *blob) {
                (ExtendStep::CheckSession, BlobEvent::KeyStatus { generations }) => {
                    self.session_checked(&generations)
                }
                (ExtendStep::ExtendKey, BlobEvent::KeyExtended { status }) => {
                    self.move_timer(status)
                }
                (ExtendStep::ExtendKey, BlobEvent::Error(error)) => self.reject(error.into()),
                (_, received) => self.refused(Event::blob(received)),
            },
            (_, received) => self.refused(received),
        }
    }
}

impl Operation for ExtendBucketOperation {
    type Output = UnlockStatus;
    type Error = ExtendError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> ExtendTurn {
        let (realm_id, group_id) = (self.input.realm_id, self.input.group_id);
        let reads = authority_keys(&self.input.bucket, realm_id, group_id);
        self.call(ExtendStep::ReadBucket, IoCall::Read(reads))
    }

    fn next(&mut self, result: IoResult) -> ExtendTurn {
        match self.step {
            ExtendStep::ReadBucket => self.authorize(result.values()?),
            ExtendStep::ReadGrant => self.grant_read(result.value()?),
            // The intent must survive a crash before the registry moves the deadline.
            ExtendStep::WriteIntent => {
                result.child::<(), StorageError>()??;
                self.extend()
            }
            ExtendStep::WriteAudit => self.finish(result.child::<bool, AuditError>()?),
            _ => self.event_answered(result.event()?),
        }
    }
}

#[cfg(test)]
#[path = "extend_tests.rs"]
mod tests;
