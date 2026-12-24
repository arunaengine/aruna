//! Runs the operation that stores a new onboarding secret within the device limit.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{ONBOARDING_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::onboarding::{OnboardingSecretRecord, OnboardingSecretState};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, values};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use crate::onboarding::secret_state::{resolve_secret_state, secret_state_entry, secret_state_key};

pub const SECRET_RECORD_PREFIX: &str = "secret:";
/// Prefixes the expiry index: one row per secret, soonest expiry first.
pub const SECRET_EXPIRY_PREFIX: &str = "secret-expiry:";
/// Secrets one page of the outstanding-secret scan reads. The scan follows its
/// cursor to the end of the range: an owner's secret beyond the first page
/// still occupies one of their device slots.
pub(crate) const MAX_SCANNED_SECRETS: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateSecretInput {
    pub record: OnboardingSecretRecord,
}

/// What the minting transaction waits for.
#[derive(Clone, Debug, PartialEq)]
enum Stage {
    Config,
    Count(SlotCount),
    Write,
}

/// Stores a new onboarding secret in one write transaction; a device secret first counts the
/// owner's enrolled devices and outstanding secrets against the realm's device cap.
#[derive(Debug, PartialEq)]
pub struct CreateSecretOperation {
    input: CreateSecretInput,
    /// Whose right counts when a node redeems the secret.
    creator: Option<UserId>,
    stage: Stage,
    pages: PrefixPages,
    /// The runner's clock in Unix seconds, the unit secrets store their expiry in.
    now_secs: u64,
}

#[derive(Debug, Error, PartialEq)]
pub enum CreateSecretError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("creating onboarding secret did not finish")]
    NotFinished,
    #[error("user already holds the maximum of {limit} devices")]
    DeviceCapExceeded { limit: u32 },
    #[error("unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for CreateSecretError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "CreateSecret".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

type CreateTurn = Result<Next<OnboardingSecretRecord>, CreateSecretError>;

impl CreateSecretOperation {
    pub fn new(input: CreateSecretInput) -> Self {
        Self {
            input,
            creator: None,
            stage: Stage::Config,
            pages: secret_pages(),
            now_secs: 0,
        }
    }

    pub fn with_creator(mut self, creator: UserId) -> Self {
        self.creator = Some(creator);
        self
    }

    fn write_record(&mut self) -> CreateTurn {
        self.stage = Stage::Write;
        let key = secret_record_key(self.input.record.enrollment_id);
        let value = postcard::to_allocvec(&self.input.record).map_err(ConversionError::from)?;
        let state_entry = secret_state_entry(
            self.input.record.enrollment_id,
            OnboardingSecretState::Available,
        )?;
        let (space, expiry, _) = expiry_entry(&self.input.record);
        let creator = self.creator.map(|creator| creator.to_storage_key());
        Ok(Next::Call(IoCall::Write(vec![
            (ONBOARDING_KEYSPACE, key, ByteView::from(value)),
            state_entry,
            (space, expiry, ByteView::from(creator.unwrap_or_default())),
        ])))
    }

    fn handle_config(&mut self, value: Option<Value>) -> CreateTurn {
        let config = value
            .map(|bytes| RealmConfigDocument::from_bytes(&bytes))
            .transpose()?;
        let cap = config
            .as_ref()
            .and_then(|config| config.quota.devices_per_user);
        let (Some(cap), Some(owner)) = (cap, self.input.record.mode.owner()) else {
            return self.write_record();
        };
        let enrolled = enrolled_devices(config.as_ref(), owner);
        if enrolled.len() as u32 >= cap {
            return Err(CreateSecretError::DeviceCapExceeded { limit: cap });
        }
        // Unclaimed secrets already occupy a slot: two mints followed by
        // two enrollments would otherwise cross the cap.
        let scope = (owner, self.input.record.enrollment_id, self.now_secs);
        self.stage = Stage::Count(SlotCount::new(cap, enrolled, scope));
        Ok(Next::Call(self.pages.call()))
    }

    fn handle_page(&mut self, result: IoResult) -> CreateTurn {
        let Stage::Count(count) = &mut self.stage else {
            return Err(CreateSecretError::NotFinished);
        };
        match count.step::<CreateSecretError>(&mut self.pages, result)? {
            Counted::Call(call) => Ok(Next::Call(call)),
            Counted::Done => self.write_record(),
            Counted::Exceeded(limit) => Err(CreateSecretError::DeviceCapExceeded { limit }),
        }
    }
}

/// Counts the secrets of one owner that still hold a device slot, page by page inside the
/// caller's write transaction: an unexpired one, or an expired one an enrollment is finalizing.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SlotCount {
    cap: u32,
    enrolled: Vec<String>,
    /// The owner, the secret being created or reserved, and the time in Unix seconds that
    /// decides expiry, the unit of `OnboardingSecretRecord::expires_at`.
    scope: (UserId, Ulid, u64),
    /// Secrets counted by the pages already read.
    pending: u32,
    /// Expired candidates of the last page, whose states are being read.
    expired: Vec<OnboardingSecretRecord>,
}

/// What a counting step asks for next.
pub(crate) enum Counted {
    Call(IoCall),
    Done,
    Exceeded(u32),
}

impl SlotCount {
    pub(crate) fn new(cap: u32, enrolled: Vec<String>, scope: (UserId, Ulid, u64)) -> Self {
        Self {
            cap,
            enrolled,
            scope,
            pending: 0,
            expired: Vec::new(),
        }
    }

    /// Takes one page of secret records, or the states of a page's expired candidates.
    pub(crate) fn step<E: From<IoError> + From<ConversionError>>(
        &mut self,
        pages: &mut PrefixPages,
        result: IoResult,
    ) -> Result<Counted, E> {
        if self.expired.is_empty() {
            let rows = pages.take(result)?;
            let (owner, skip, now) = self.scope;
            let (live, expired): (Vec<_>, Vec<_>) = slot_candidates(&rows, owner, skip)
                .filter(|record| !self.enrolled_claim(record))
                .partition(|record| record.expires_at >= now);
            self.pending = self.pending.saturating_add(live.len() as u32);
            if !expired.is_empty() && !self.over_cap() {
                let reads = (expired.iter())
                    .map(|record| {
                        let key = secret_state_key(record.enrollment_id);
                        (ONBOARDING_KEYSPACE, key)
                    })
                    .collect();
                self.expired = expired;
                return Ok(Counted::Call(IoCall::Read(reads)));
            }
        } else {
            let expired = std::mem::take(&mut self.expired);
            let states = result.values()?;
            for (record, state) in expired.iter().zip(&states) {
                let state = resolve_secret_state(record, state.as_ref())?;
                if matches!(state, OnboardingSecretState::Finalizing { .. }) {
                    self.pending = self.pending.saturating_add(1);
                }
            }
        }
        if self.over_cap() {
            return Ok(Counted::Exceeded(self.cap));
        }
        // The range is followed to its end: a slot this owner holds may
        // sit behind any number of other owners' records.
        Ok(match pages.done() {
            true => Counted::Done,
            false => Counted::Call(pages.call()),
        })
    }

    fn over_cap(&self) -> bool {
        self.enrolled.len() as u32 + self.pending >= self.cap
    }

    /// Whether `record` was claimed by a node that already joined: the realm config counts it.
    fn enrolled_claim(&self, record: &OnboardingSecretRecord) -> bool {
        (record.claimed_node_id.as_ref())
            .is_some_and(|node_id| self.enrolled.iter().any(|enrolled| enrolled == node_id))
    }
}

/// Node ids already enrolled for `owner`, read from the signed realm config: a
/// device's owner is part of its membership kind, never a label.
pub(crate) fn enrolled_devices(config: Option<&RealmConfigDocument>, owner: UserId) -> Vec<String> {
    config
        .map(|config| {
            config
                .nodes
                .iter()
                .filter(|node| node.kind.owner() == Some(owner))
                .map(|node| node.node_id.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// The secret records of `owner` among `values`, except `skip`.
fn slot_candidates(
    values: &[(Key, Value)],
    owner: UserId,
    skip: Ulid,
) -> impl Iterator<Item = OnboardingSecretRecord> {
    (values.iter())
        .filter_map(|(_, bytes)| postcard::from_bytes::<OnboardingSecretRecord>(bytes).ok())
        .filter(move |record| record.enrollment_id != skip && record.mode.owner() == Some(owner))
}

impl Operation for CreateSecretOperation {
    type Output = OnboardingSecretRecord;
    type Error = CreateSecretError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_secs = now_ms / 1000;
    }

    fn first(&mut self) -> CreateTurn {
        // Only a device secret is capped, and the owner it is bound to
        // names the realm whose quota decides the cap.
        let Some(owner) = self.input.record.mode.owner() else {
            return self.write_record();
        };
        Ok(Next::Call(IoCall::Read(vec![(
            REALM_CONFIG_KEYSPACE,
            ByteView::from(*owner.realm_id.as_bytes()),
        )])))
    }

    fn next(&mut self, result: IoResult) -> CreateTurn {
        match self.stage {
            Stage::Config => {
                let [value] = values::<1>(result)?;
                self.handle_config(value)
            }
            Stage::Count(_) => self.handle_page(result),
            Stage::Write => {
                result.done()?;
                Ok(Next::Done(self.input.record.clone()))
            }
        }
    }
}

/// The outstanding-secret range, read inside the minting transaction so the read conflicts
/// with a concurrent insert.
pub(crate) fn secret_pages() -> PrefixPages {
    let prefix = ByteView::from(SECRET_RECORD_PREFIX.as_bytes().to_vec());
    PrefixPages::new(ONBOARDING_KEYSPACE, prefix, MAX_SCANNED_SECRETS)
}

pub fn secret_record_key(enrollment_id: Ulid) -> ByteView {
    ByteView::from(format!("{SECRET_RECORD_PREFIX}{enrollment_id}").into_bytes())
}

/// The expiry index key of a secret: its expiry big-endian, then its enrollment id.
pub fn secret_expiry_key(expires_at: u64, enrollment_id: Ulid) -> ByteView {
    let mut key = SECRET_EXPIRY_PREFIX.as_bytes().to_vec();
    key.extend_from_slice(&expires_at.to_be_bytes());
    key.extend_from_slice(&enrollment_id.to_bytes());
    ByteView::from(key)
}

/// The expiry index row of `record`, written in the transaction that writes the record.
pub(crate) fn expiry_entry(record: &OnboardingSecretRecord) -> (&'static str, Key, Value) {
    let key = secret_expiry_key(record.expires_at, record.enrollment_id);
    (ONBOARDING_KEYSPACE, key, ByteView::from(Vec::new()))
}

#[cfg(test)]
mod tests {
    use super::{CreateSecretError, CreateSecretInput, CreateSecretOperation};
    use aruna_core::calls::CallRun;
    use aruna_core::effects::{Effect, StorageEffect};
    use aruna_core::errors::StorageError;
    use aruna_core::keyspaces::{ONBOARDING_KEYSPACE, REALM_CONFIG_KEYSPACE};
    use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose, OnboardingSecretRecord};
    use aruna_core::operation::Operation;
    use aruna_core::structs::identity::realm::{
        QuotaConfig, RealmConfigDocument, RealmId, RealmNodeKind,
    };
    use aruna_core::user::id::UserId;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage;
    use byteview::ByteView;
    use tempfile::tempdir;
    use ulid::Ulid;

    fn realm() -> RealmId {
        RealmId::from_bytes([4u8; 32])
    }

    #[test]
    fn expiry_keys_order() {
        // The index sorts by expiry first, whatever the enrollment id.
        let (late, early) = (Ulid::from_bytes([1; 16]), Ulid::from_bytes([9; 16]));
        assert!(super::secret_expiry_key(5, early) < super::secret_expiry_key(6, late));
        assert!(super::secret_expiry_key(256, late) > super::secret_expiry_key(255, early));
    }

    #[test]
    fn writes_expiry_row() {
        // The record, its state and its expiry row are written together.
        let record = device_record(UserId::new(Ulid::from_bytes([2; 16]), realm()));
        let key = super::secret_expiry_key(record.expires_at, record.enrollment_id);
        let mut operation = CreateSecretOperation::new(CreateSecretInput { record });
        let Ok(aruna_core::calls::Next::Call(aruna_core::calls::IoCall::Write(rows))) =
            operation.write_record()
        else {
            panic!("expected the record writes");
        };
        assert!(rows.iter().any(|(_, row, _)| *row == key));
    }

    fn device_node(index: usize) -> iroh::PublicKey {
        iroh::SecretKey::from_bytes(&[index as u8 + 1; 32]).public()
    }

    fn device_record(owner: UserId) -> OnboardingSecretRecord {
        OnboardingSecretRecord {
            enrollment_id: Ulid::generate(),
            secret_hash: Ulid::generate().to_string(),
            mode: OnboardingMode::User { owner },
            purpose: OnboardingPurpose::NodeEnrollment,
            expires_at: u64::MAX,
            claimed_node_id: None,
        }
    }

    async fn context_with_cap(
        cap: Option<u32>,
        enrolled: &[UserId],
    ) -> (tempfile::TempDir, DriverContext) {
        let tempdir = tempdir().unwrap();
        let storage_handle = storage::memory::MemoryStorage::open();
        let mut config = RealmConfigDocument::new(realm(), Vec::new(), 3);
        config.quota = QuotaConfig {
            devices_per_user: cap,
            ..QuotaConfig::default()
        };
        for (index, owner) in enrolled.iter().enumerate() {
            config.ensure_node(device_node(index), RealmNodeKind::User { owner: *owner });
        }
        storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: REALM_CONFIG_KEYSPACE,
                key: ByteView::from(*realm().as_bytes()),
                value: ByteView::from(postcard::to_allocvec(&config).unwrap()),
                txn_id: None,
            })
            .await;
        (
            tempdir,
            DriverContext {
                storage_handle,
                net_handle: None,
                blob_handle: None,
                graph_handle: None,
                task_handle: None,
                compute_handle: None,
                outbound_handle: None,
                vfs_handle: None,
                jobs_runtime: None,
                query_handle: None,
            },
        )
    }

    /// Runs a mint's effects against storage up to its commit and hands that
    /// commit back, so two mints can be interleaved deliberately.
    async fn run_to_commit(
        operation: &mut CallRun<impl Operation>,
        context: &DriverContext,
    ) -> StorageEffect {
        let mut queue: std::collections::VecDeque<Effect> = operation.start().into_iter().collect();
        while let Some(Effect::Storage(effect)) = queue.pop_front() {
            if matches!(effect, StorageEffect::CommitTransaction { .. }) {
                return effect;
            }
            let event = context.storage_handle.send_storage_effect(effect).await;
            queue.extend(operation.step(event));
        }
        panic!("the mint never reached its commit");
    }

    async fn write_claimed(context: &DriverContext, owner: UserId, node_id: &str) {
        let record = OnboardingSecretRecord {
            claimed_node_id: Some(node_id.to_string()),
            ..device_record(owner)
        };
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: ONBOARDING_KEYSPACE,
                key: super::secret_record_key(record.enrollment_id),
                value: ByteView::from(postcard::to_allocvec(&record).unwrap()),
                txn_id: None,
            })
            .await;
    }

    async fn mint(context: &DriverContext, owner: UserId) -> Result<(), CreateSecretError> {
        drive(
            CreateSecretOperation::new(CreateSecretInput {
                record: device_record(owner),
            }),
            context,
        )
        .await
        .map(|_| ())
    }

    #[tokio::test]
    async fn cap_counts_enrolled() {
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[owner]).await;

        assert!(matches!(
            mint(&context, owner).await,
            Err(CreateSecretError::DeviceCapExceeded { limit: 1 })
        ));
    }

    #[tokio::test]
    async fn cap_counts_pending() {
        // An unclaimed secret already occupies a device slot.
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[]).await;

        mint(&context, owner).await.expect("first device mints");
        assert!(matches!(
            mint(&context, owner).await,
            Err(CreateSecretError::DeviceCapExceeded { limit: 1 })
        ));
    }

    async fn write_secret(context: &DriverContext, record: &OnboardingSecretRecord) {
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: ONBOARDING_KEYSPACE,
                key: super::secret_record_key(record.enrollment_id),
                value: ByteView::from(postcard::to_allocvec(record).unwrap()),
                txn_id: None,
            })
            .await;
    }

    /// Fills the range with other owners' outstanding secrets, so a scan that
    /// stops at its first page never reaches what comes after them.
    async fn fill_secrets(context: &DriverContext, owner: UserId, count: usize) {
        for _ in 0..count {
            write_secret(context, &device_record(owner)).await;
        }
    }

    // A live secret with a real expiry holds its slot: the mint compares expiry in seconds, not
    // against the runner's milliseconds, which would make every secret look expired.
    #[tokio::test]
    async fn cap_counts_live() {
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[]).await;
        let now_secs = aruna_core::time::unix_timestamp_millis() / 1000;
        let live = || OnboardingSecretRecord {
            expires_at: now_secs + 3600,
            ..device_record(owner)
        };
        let mint_live = |record| {
            drive(
                CreateSecretOperation::new(CreateSecretInput { record }),
                &context,
            )
        };
        mint_live(live()).await.expect("the first device mints");
        assert!(matches!(
            mint_live(live()).await,
            Err(CreateSecretError::DeviceCapExceeded { limit: 1 })
        ));
    }

    // Only a live secret holds a slot: an expired one counts only while an enrollment finalizes it.
    #[tokio::test]
    async fn cap_skips_expired() {
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[]).await;
        let expired = OnboardingSecretRecord {
            expires_at: 10,
            ..device_record(owner)
        };
        write_secret(&context, &expired).await;
        let available = aruna_core::onboarding::OnboardingSecretState::Available;
        let (key_space, key, value) =
            crate::onboarding::secret_state::secret_state_entry(expired.enrollment_id, available)
                .unwrap();
        let state_row = StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(state_row).await;
        mint(&context, owner)
            .await
            .expect("an expired secret holds no slot");

        let other = UserId::local(Ulid::generate(), realm());
        let finalizing = OnboardingSecretRecord {
            expires_at: 10,
            ..device_record(other)
        };
        write_secret(&context, &finalizing).await;
        let state = aruna_core::onboarding::OnboardingSecretState::Finalizing {
            node_id: "node-a".to_string(),
        };
        let (key_space, key, value) =
            crate::onboarding::secret_state::secret_state_entry(finalizing.enrollment_id, state)
                .unwrap();
        let state_row = StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        };
        context.storage_handle.send_storage_effect(state_row).await;
        assert!(matches!(
            mint(&context, other).await,
            Err(CreateSecretError::DeviceCapExceeded { limit: 1 })
        ));
    }

    // The owner's record lies beyond a page of other owners.
    // A single-page scan would admit a device over the cap.
    #[tokio::test]
    async fn cap_scans_pages() {
        let owner = UserId::local(Ulid::generate(), realm());
        let other = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[]).await;
        fill_secrets(&context, other, super::MAX_SCANNED_SECRETS + 8).await;
        // The highest possible id, so this owner's slot provably sorts behind
        // every generated one instead of relying on when it was written.
        write_secret(
            &context,
            &OnboardingSecretRecord {
                enrollment_id: Ulid::from_bytes([0xff; 16]),
                ..device_record(owner)
            },
        )
        .await;

        assert!(matches!(
            mint(&context, owner).await,
            Err(CreateSecretError::DeviceCapExceeded { limit: 1 })
        ));
        // Another owner is still unaffected by the records ahead of them.
        assert!(
            mint(&context, UserId::local(Ulid::generate(), realm()))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn cap_per_owner() {
        // Another owner's enrolled device does not charge this owner's cap.
        let owner = UserId::local(Ulid::generate(), realm());
        let other = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[other]).await;

        mint(&context, owner)
            .await
            .expect("another owner's device does not count");
    }

    #[tokio::test]
    async fn mints_conflict_locally() {
        // Two mints on one node under cap 1: the loser's pending-secret range
        // read conflicts with the winner's insert, so only one commits.
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[]).await;
        let mut first = CallRun::new(CreateSecretOperation::new(CreateSecretInput {
            record: device_record(owner),
        }));
        let mut second = CallRun::new(CreateSecretOperation::new(CreateSecretInput {
            record: device_record(owner),
        }));

        let first_commit = run_to_commit(&mut first, &context).await;
        let second_commit = run_to_commit(&mut second, &context).await;

        let event = context
            .storage_handle
            .send_storage_effect(first_commit)
            .await;
        first.step(event);
        first.finalize().expect("the first mint commits");

        let event = context
            .storage_handle
            .send_storage_effect(second_commit)
            .await;
        second.step(event);
        assert!(matches!(
            second.finalize(),
            Err(CreateSecretError::StorageError(
                StorageError::TransactionConflict
            ))
        ));
    }

    #[tokio::test]
    async fn claimed_member_uncounted() {
        // The device this secret was claimed by already joined, so the realm
        // config alone charges its slot.
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(2), &[owner]).await;
        write_claimed(&context, owner, &device_node(0).to_string()).await;

        mint(&context, owner).await.expect("one slot is still free");
    }

    #[tokio::test]
    async fn claimed_stranger_counts() {
        // A claim by a node that never joined still occupies its slot.
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(2), &[owner]).await;
        write_claimed(&context, owner, &device_node(7).to_string()).await;

        assert!(matches!(
            mint(&context, owner).await,
            Err(CreateSecretError::DeviceCapExceeded { limit: 2 })
        ));
    }

    #[tokio::test]
    async fn unlimited_without_cap() {
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(None, &[owner, owner]).await;

        mint(&context, owner).await.expect("no cap configured");
    }

    #[tokio::test]
    async fn server_skips_cap() {
        // An infrastructure secret is never charged against a device cap.
        let owner = UserId::local(Ulid::generate(), realm());
        let (_dir, context) = context_with_cap(Some(1), &[owner]).await;

        drive(
            CreateSecretOperation::new(CreateSecretInput {
                record: OnboardingSecretRecord {
                    mode: OnboardingMode::Server,
                    ..device_record(owner)
                },
            }),
            &context,
        )
        .await
        .expect("server secret mints");
    }
}
