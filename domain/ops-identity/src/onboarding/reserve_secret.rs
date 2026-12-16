//! Reserves an onboarding secret for a node and enforces the realm cap on pending devices.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{ONBOARDING_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::onboarding::{OnboardingSecretRecord, OnboardingSecretState};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::AdminDocumentError;
use aruna_core::rows::{PrefixPages, values};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::Value;
use aruna_core::user::id::UserId;
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use crate::onboarding::create_secret::{
    Counted, SlotCount, enrolled_devices, secret_pages, secret_record_key,
};
use crate::onboarding::retire_removed::{removal_reads, removals, removed_claim};
use crate::onboarding::secret_state::{resolve_secret_state, secret_state_entry};

type ReserveTurn = Result<Next<OnboardingSecretRecord>, ReserveSecretError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReserveSecretInput {
    pub enrollment_id: Ulid,
    pub secret_hash: String,
    pub node_id: String,
    pub now: u64,
    pub reservation_expires_at: u64,
    pub finalizing: bool,
    /// The realm whose config's removed nodes a claimed secret is checked against.
    pub realm_id: RealmId,
}

#[derive(Debug, Error, PartialEq)]
pub enum ReserveSecretError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocument(#[from] AdminDocumentError),
    #[error("onboarding secret not found")]
    NotFound,
    #[error("onboarding secret expired")]
    Expired,
    #[error("onboarding secret already claimed")]
    AlreadyClaimed,
    #[error("onboarding secret does not match")]
    InvalidSecret,
    #[error("user already holds the maximum of {limit} devices")]
    DeviceCapExceeded { limit: u32 },
    #[error("reserving onboarding secret did not finish")]
    NotFinished,
    #[error("unexpected event in state {state}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for ReserveSecretError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "ReserveSecret".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

/// Reserves the secret for one node in one write transaction, re-checking the owner's device
/// cap for a device secret. A secret claimed by a node the realm config removed after its mint
/// is refused as not found, as its cleanup would have retired it.
#[derive(Debug, PartialEq)]
pub struct ReserveSecretOperation {
    input: ReserveSecretInput,
    stage: Stage,
    record: Option<OnboardingSecretRecord>,
    pages: PrefixPages,
}

/// What the reservation transaction waits for.
#[derive(Clone, Debug, PartialEq)]
enum Stage {
    Records,
    /// Holds a claimed secret while the realm config's removed nodes are read.
    Removals {
        stored: OnboardingSecretRecord,
        state: OnboardingSecretState,
    },
    Config {
        owner: UserId,
    },
    Count(SlotCount),
    Write,
}

impl Operation for ReserveSecretOperation {
    type Output = OnboardingSecretRecord;
    type Error = ReserveSecretError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> ReserveTurn {
        Ok(Next::Call(crate::onboarding::secret_reads(
            self.input.enrollment_id,
        )))
    }

    fn next(&mut self, result: IoResult) -> ReserveTurn {
        match self.stage.clone() {
            Stage::Records => {
                let [record, state] = values::<2>(result)?;
                self.handle_records(record, state)
            }
            Stage::Removals { stored, state } => {
                let [value] = values::<1>(result)?;
                self.handle_removals(stored, state, value)
            }
            Stage::Config { owner } => {
                let [value] = values::<1>(result)?;
                self.handle_config(owner, value)
            }
            Stage::Count(_) => self.handle_page(result),
            Stage::Write => {
                result.done()?;
                self.record
                    .take()
                    .map(Next::Done)
                    .ok_or(ReserveSecretError::NotFinished)
            }
        }
    }
}

impl ReserveSecretOperation {
    pub fn new(input: ReserveSecretInput) -> Self {
        Self {
            input,
            stage: Stage::Records,
            record: None,
            pages: secret_pages(),
        }
    }

    fn validate_record(
        &self,
        record_value: Option<Value>,
        state_value: Option<Value>,
    ) -> Result<(OnboardingSecretRecord, OnboardingSecretState), ReserveSecretError> {
        let Some(value) = record_value else {
            return Err(ReserveSecretError::NotFound);
        };
        let record: OnboardingSecretRecord =
            postcard::from_bytes(&value).map_err(ConversionError::from)?;
        if record.secret_hash != self.input.secret_hash {
            return Err(ReserveSecretError::InvalidSecret);
        }
        let state = resolve_secret_state(&record, state_value.as_ref())?;
        Ok((record, state))
    }

    fn reserve_state(
        &self,
        mut record: OnboardingSecretRecord,
        state: OnboardingSecretState,
    ) -> Result<Option<OnboardingSecretRecord>, ReserveSecretError> {
        match state {
            OnboardingSecretState::Available => {
                if record.expires_at < self.input.now {
                    return Err(ReserveSecretError::Expired);
                }
                record.claimed_node_id = Some(self.input.node_id.clone());
                Ok(Some(record))
            }
            OnboardingSecretState::Reserved {
                node_id,
                expires_at,
            } if node_id == self.input.node_id => {
                // A lapsed reservation is a new claim, which an expired secret refuses.
                if expires_at < self.input.now && record.expires_at < self.input.now {
                    return Err(ReserveSecretError::Expired);
                }
                record.claimed_node_id = Some(self.input.node_id.clone());
                Ok(Some(record))
            }
            OnboardingSecretState::Reserved { expires_at, .. } => {
                if expires_at >= self.input.now {
                    return Err(ReserveSecretError::AlreadyClaimed);
                }
                if record.expires_at < self.input.now {
                    return Err(ReserveSecretError::Expired);
                }
                record.claimed_node_id = Some(self.input.node_id.clone());
                Ok(Some(record))
            }
            OnboardingSecretState::Finalizing { node_id } if node_id == self.input.node_id => {
                record.claimed_node_id = Some(self.input.node_id.clone());
                Ok(None)
            }
            OnboardingSecretState::Finalizing { .. } => Err(ReserveSecretError::AlreadyClaimed),
            OnboardingSecretState::Consumed { node_id } if node_id == self.input.node_id => {
                record.claimed_node_id = Some(self.input.node_id.clone());
                Ok(None)
            }
            OnboardingSecretState::Consumed { .. } => Err(ReserveSecretError::AlreadyClaimed),
        }
    }

    fn reserve_write(&mut self) -> ReserveTurn {
        let record = self
            .record
            .as_ref()
            .ok_or(ReserveSecretError::NotFinished)?;
        let record_value = postcard::to_allocvec(record).map_err(ConversionError::from)?;
        let state_entry = secret_state_entry(
            self.input.enrollment_id,
            if self.input.finalizing {
                OnboardingSecretState::Finalizing {
                    node_id: self.input.node_id.clone(),
                }
            } else {
                OnboardingSecretState::Reserved {
                    node_id: self.input.node_id.clone(),
                    expires_at: self.input.reservation_expires_at,
                }
            },
        )?;
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(vec![
            (
                ONBOARDING_KEYSPACE,
                secret_record_key(self.input.enrollment_id),
                ByteView::from(record_value),
            ),
            state_entry,
        ])))
    }

    fn handle_records(
        &mut self,
        record_value: Option<Value>,
        state_value: Option<Value>,
    ) -> ReserveTurn {
        let (stored, state) = self.validate_record(record_value, state_value)?;
        if state.claimed_node_id().is_none() {
            return self.claim(stored, state);
        }
        // A node the realm config removed must not rejoin with a secret it claimed before; the
        // local config holds the removal by whichever sync path it reached this node.
        self.stage = Stage::Removals { stored, state };
        Ok(Next::Call(removal_reads(self.input.realm_id)))
    }

    fn handle_removals(
        &mut self,
        stored: OnboardingSecretRecord,
        state: OnboardingSecretState,
        value: Option<Value>,
    ) -> ReserveTurn {
        let removed = removals::<ReserveSecretError>(self.input.realm_id, value)?;
        if removed_claim(&removed, stored.enrollment_id, &state) {
            return Err(ReserveSecretError::NotFound);
        }
        self.claim(stored, state)
    }

    fn claim(
        &mut self,
        stored: OnboardingSecretRecord,
        state: OnboardingSecretState,
    ) -> ReserveTurn {
        // A repeat by the node that already finalized or consumed writes nothing.
        let Some(record) = self.reserve_state(stored.clone(), state)? else {
            return Ok(Next::Done(stored));
        };
        let owner = record.mode.owner();
        self.record = Some(record);
        let Some(owner) = owner else {
            return self.reserve_write();
        };
        // The redeeming node re-checks the owner's device cap: the mint that issued
        // this secret only saw its own node's outstanding secrets, so a second
        // management node may have minted under the same cap.
        self.stage = Stage::Config { owner };
        Ok(Next::Call(IoCall::Read(vec![(
            REALM_CONFIG_KEYSPACE,
            ByteView::from(*owner.realm_id.as_bytes()),
        )])))
    }

    fn handle_config(&mut self, owner: UserId, value: Option<Value>) -> ReserveTurn {
        let config = value
            .map(|bytes| RealmConfigDocument::from_bytes(&bytes))
            .transpose()?;
        let Some(cap) = config
            .as_ref()
            .and_then(|config| config.quota.devices_per_user)
        else {
            return self.reserve_write();
        };
        // The joiner's own membership is the slot this redemption takes,
        // so a retry after it joined must not charge it twice.
        let enrolled = enrolled_devices(config.as_ref(), owner)
            .into_iter()
            .filter(|node_id| node_id != &self.input.node_id)
            .collect::<Vec<_>>();
        if enrolled.len() as u32 >= cap {
            return Err(ReserveSecretError::DeviceCapExceeded { limit: cap });
        }
        let scope = (owner, self.input.enrollment_id, self.input.now);
        self.stage = Stage::Count(SlotCount::new(cap, enrolled, scope));
        Ok(Next::Call(self.pages.call()))
    }

    fn handle_page(&mut self, result: IoResult) -> ReserveTurn {
        let Stage::Count(count) = &mut self.stage else {
            return Err(ReserveSecretError::NotFinished);
        };
        match count.step::<ReserveSecretError>(&mut self.pages, result)? {
            Counted::Call(call) => Ok(Next::Call(call)),
            Counted::Done => self.reserve_write(),
            Counted::Exceeded(limit) => Err(ReserveSecretError::DeviceCapExceeded { limit }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ReserveSecretError, ReserveSecretInput, ReserveSecretOperation};
    use crate::onboarding::create_secret::{CreateSecretInput, CreateSecretOperation};
    use crate::onboarding::list_secrets::{ListSecretsError, OnboardingSecretEntry, SecretPage};
    use crate::onboarding::retire_removed::{RetireRemovedOperation, removal_reads};
    use crate::onboarding::secret_reads;
    use crate::onboarding::secret_state::secret_state_entry;
    use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::effects::StorageEffect;
    use aruna_core::id::NodeId;
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::onboarding::{
        OnboardingMode, OnboardingPurpose, OnboardingSecretRecord, OnboardingSecretState,
    };
    use aruna_core::operation::Operation;
    use aruna_core::reducer::AdminDocumentState;
    use aruna_core::storage_entries::reducer_state_entry;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::{
        QuotaConfig, RealmConfigDocument, RealmId, RealmNodeKind,
    };
    use aruna_core::user::id::UserId;
    use aruna_runner::driver::{DriverContext, drive};
    use aruna_storage::storage;
    use byteview::ByteView;
    use ulid::Ulid;

    fn realm() -> RealmId {
        RealmId::from_bytes([7u8; 32])
    }

    fn device_node(index: usize) -> String {
        iroh::SecretKey::from_bytes(&[index as u8 + 1; 32])
            .public()
            .to_string()
    }

    fn open_context() -> DriverContext {
        DriverContext {
            storage_handle: storage::memory::MemoryStorage::open(),
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        }
    }

    /// Replaces the realm config, which is how a device enrolled elsewhere
    /// reaches the redeeming node.
    async fn write_config(context: &DriverContext, cap: Option<u32>, devices: &[UserId]) {
        let mut config = RealmConfigDocument::new(realm(), Vec::new(), 3);
        config.quota = QuotaConfig {
            devices_per_user: cap,
            ..QuotaConfig::default()
        };
        for (index, owner) in devices.iter().enumerate() {
            config.ensure_node(
                iroh::SecretKey::from_bytes(&[index as u8 + 1; 32]).public(),
                RealmNodeKind::User { owner: *owner },
            );
        }
        context
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: REALM_CONFIG_KEYSPACE,
                key: ByteView::from(*realm().as_bytes()),
                value: ByteView::from(postcard::to_allocvec(&config).unwrap()),
                txn_id: None,
            })
            .await;
    }

    async fn mint_device(context: &DriverContext, owner: UserId, enrollment_id: Ulid) {
        drive(
            CreateSecretOperation::new(CreateSecretInput {
                record: OnboardingSecretRecord {
                    enrollment_id,
                    secret_hash: "abc".to_string(),
                    mode: OnboardingMode::User { owner },
                    purpose: OnboardingPurpose::NodeEnrollment,
                    expires_at: 100,
                    claimed_node_id: None,
                },
            }),
            context,
        )
        .await
        .expect("device secret mints");
    }

    async fn reserve(
        context: &DriverContext,
        enrollment_id: Ulid,
        node_id: &str,
    ) -> Result<OnboardingSecretRecord, ReserveSecretError> {
        drive(
            ReserveSecretOperation::new(ReserveSecretInput {
                enrollment_id,
                secret_hash: "abc".to_string(),
                node_id: node_id.to_string(),
                now: 10,
                reservation_expires_at: 20,
                finalizing: false,
                realm_id: realm(),
            }),
            context,
        )
        .await
    }

    #[tokio::test]
    async fn redemption_rechecks_cap() {
        // The other management node's device landed in the config after this
        // secret was minted, so the redemption must refuse it.
        let context = open_context();
        let owner = UserId::local(Ulid::generate(), realm());
        let enrollment_id = Ulid::generate();
        write_config(&context, Some(1), &[]).await;
        mint_device(&context, owner, enrollment_id).await;
        write_config(&context, Some(1), &[owner]).await;

        assert_eq!(
            reserve(&context, enrollment_id, &device_node(4)).await,
            Err(ReserveSecretError::DeviceCapExceeded { limit: 1 })
        );
    }

    #[tokio::test]
    async fn retry_keeps_slot() {
        // Once the joiner itself is in the config, its own retry must not be
        // charged a second device.
        let context = open_context();
        let owner = UserId::local(Ulid::generate(), realm());
        let enrollment_id = Ulid::generate();
        write_config(&context, Some(1), &[]).await;
        mint_device(&context, owner, enrollment_id).await;

        let node_id = device_node(0);
        reserve(&context, enrollment_id, &node_id)
            .await
            .expect("first redemption reserves");
        write_config(&context, Some(1), &[owner]).await;
        reserve(&context, enrollment_id, &node_id)
            .await
            .expect("the joiner's own membership is its own slot");
    }

    #[tokio::test]
    async fn reserves_same_node() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let context = DriverContext {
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
        };

        let enrollment_id = Ulid::generate();
        drive(
            CreateSecretOperation::new(CreateSecretInput {
                record: OnboardingSecretRecord {
                    enrollment_id,
                    secret_hash: "abc".to_string(),
                    mode: OnboardingMode::Server,
                    purpose: OnboardingPurpose::NodeEnrollment,
                    expires_at: 100,
                    claimed_node_id: None,
                },
            }),
            &context,
        )
        .await
        .unwrap();

        let first = drive(
            ReserveSecretOperation::new(ReserveSecretInput {
                enrollment_id,
                secret_hash: "abc".to_string(),
                node_id: "node-a".to_string(),
                now: 10,
                reservation_expires_at: 20,
                finalizing: false,
                realm_id: realm(),
            }),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(first.claimed_node_id.as_deref(), Some("node-a"));

        let second = drive(
            ReserveSecretOperation::new(ReserveSecretInput {
                enrollment_id,
                secret_hash: "abc".to_string(),
                node_id: "node-a".to_string(),
                now: 15,
                reservation_expires_at: 25,
                finalizing: false,
                realm_id: realm(),
            }),
            &context,
        )
        .await;
        assert!(second.is_ok());

        let different_node = drive(
            ReserveSecretOperation::new(ReserveSecretInput {
                enrollment_id,
                secret_hash: "abc".to_string(),
                node_id: "node-b".to_string(),
                now: 15,
                reservation_expires_at: 25,
                finalizing: false,
                realm_id: realm(),
            }),
            &context,
        )
        .await;
        assert_eq!(different_node, Err(ReserveSecretError::AlreadyClaimed));
    }

    #[tokio::test]
    async fn lapsed_renewal_expires() {
        // A node whose reservation and secret both lapsed cannot revive the secret.
        let context = open_context();
        let enrollment_id = Ulid::generate();
        drive(
            CreateSecretOperation::new(CreateSecretInput {
                record: OnboardingSecretRecord {
                    enrollment_id,
                    secret_hash: "abc".to_string(),
                    mode: OnboardingMode::Server,
                    purpose: OnboardingPurpose::NodeEnrollment,
                    expires_at: 100,
                    claimed_node_id: None,
                },
            }),
            &context,
        )
        .await
        .unwrap();
        let input = |now, reservation_expires_at, finalizing| ReserveSecretInput {
            enrollment_id,
            secret_hash: "abc".to_string(),
            node_id: "node-a".to_string(),
            now,
            reservation_expires_at,
            finalizing,
            realm_id: realm(),
        };
        drive(ReserveSecretOperation::new(input(10, 20, false)), &context)
            .await
            .unwrap();
        let lapsed = drive(ReserveSecretOperation::new(input(101, 120, true)), &context).await;
        assert_eq!(lapsed, Err(ReserveSecretError::Expired));
    }

    #[tokio::test]
    async fn expired_reservation_reclaimed() {
        let storage_handle = storage::memory::MemoryStorage::open();
        let context = DriverContext {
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
        };

        let enrollment_id = Ulid::generate();
        drive(
            CreateSecretOperation::new(CreateSecretInput {
                record: OnboardingSecretRecord {
                    enrollment_id,
                    secret_hash: "abc".to_string(),
                    mode: OnboardingMode::Server,
                    purpose: OnboardingPurpose::NodeEnrollment,
                    expires_at: 100,
                    claimed_node_id: None,
                },
            }),
            &context,
        )
        .await
        .unwrap();

        drive(
            ReserveSecretOperation::new(ReserveSecretInput {
                enrollment_id,
                secret_hash: "abc".to_string(),
                node_id: "node-a".to_string(),
                now: 10,
                reservation_expires_at: 20,
                finalizing: false,
                realm_id: realm(),
            }),
            &context,
        )
        .await
        .unwrap();

        let reclaimed = drive(
            ReserveSecretOperation::new(ReserveSecretInput {
                enrollment_id,
                secret_hash: "abc".to_string(),
                node_id: "node-b".to_string(),
                now: 21,
                reservation_expires_at: 30,
                finalizing: false,
                realm_id: realm(),
            }),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(reclaimed.claimed_node_id.as_deref(), Some("node-b"));
    }

    /// When the realm config removed node 2, in Unix milliseconds.
    const REMOVED_AT: u64 = 5_000;

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn owner() -> UserId {
        UserId::local(Ulid::from_bytes([1; 16]), realm())
    }

    /// The reducer state row of a realm that added devices 2 and 3, then removed device 2.
    fn removal_row() -> IoResult {
        let actor = Actor {
            node_id: node(1),
            user_id: owner(),
            realm_id: realm(),
        };
        let target = AdminDocumentTarget::RealmConfig { realm_id: realm() };
        let mut state = AdminDocumentState::new(target);
        for (seed, random) in [(2, 1), (3, 2)] {
            let node_id = node(seed);
            let kind = RealmNodeKind::User { owner: owner() };
            let added = AdminDocumentOperation::ConfigNodeEnsured { node_id, kind };
            let event_id = Ulid::from_parts(1_000, random);
            state.apply_operation(&actor, added, event_id).unwrap();
        }
        let removed = AdminDocumentOperation::ConfigNodeRemoved {
            node_id: node(2),
            cutoffs: Vec::new(),
        };
        let event_id = Ulid::from_parts(REMOVED_AT, 3);
        state.apply_operation(&actor, removed, event_id).unwrap();
        let (_, _, value) = reducer_state_entry(&state).unwrap();
        IoResult::Values(vec![Some(value)])
    }

    /// The owner's device secret minted at `minted_ms`.
    fn minted(minted_ms: u64) -> OnboardingSecretRecord {
        OnboardingSecretRecord {
            enrollment_id: Ulid::from_parts(minted_ms, 1),
            secret_hash: "abc".to_string(),
            mode: OnboardingMode::User { owner: owner() },
            purpose: OnboardingPurpose::NodeEnrollment,
            expires_at: 100,
            claimed_node_id: None,
        }
    }

    /// The finalizing reservation of `record` by node `seed`, as a bootstrap sends it.
    fn redeem(record: &OnboardingSecretRecord, seed: u8) -> ReserveSecretOperation {
        ReserveSecretOperation::new(ReserveSecretInput {
            enrollment_id: record.enrollment_id,
            secret_hash: record.secret_hash.clone(),
            node_id: node(seed).to_string(),
            now: 10,
            reservation_expires_at: 20,
            finalizing: true,
            realm_id: realm(),
        })
    }

    /// The record and state rows of `record` in `state` as the secret read answers them.
    fn rows(record: &OnboardingSecretRecord, state: OnboardingSecretState) -> IoResult {
        let (_, _, state) = secret_state_entry(record.enrollment_id, state).unwrap();
        let record = postcard::to_allocvec(record).unwrap();
        IoResult::Values(vec![Some(ByteView::from(record)), Some(state)])
    }

    /// Each state in which node `seed` holds a claim.
    fn claims(seed: u8) -> [OnboardingSecretState; 3] {
        let node_id = node(seed).to_string();
        [
            OnboardingSecretState::Reserved {
                node_id: node_id.clone(),
                expires_at: 20,
            },
            OnboardingSecretState::Finalizing {
                node_id: node_id.clone(),
            },
            OnboardingSecretState::Consumed { node_id },
        ]
    }

    /// The owner's device cap read that follows a claim the reservation accepts.
    fn cap_read() -> IoCall {
        let key = ByteView::from(*realm().as_bytes());
        IoCall::Read(vec![(REALM_CONFIG_KEYSPACE, key)])
    }

    /// Whether the reservation refused the claim once its removal read answered; an accepted
    /// claim continues as its state does today.
    fn judged(turn: Result<Next<OnboardingSecretRecord>, ReserveSecretError>) -> bool {
        match turn {
            Err(ReserveSecretError::NotFound) => true,
            Ok(Next::Done(_)) | Ok(Next::Call(_)) => false,
            other => panic!("unexpected reservation turn {other:?}"),
        }
    }

    #[test]
    fn removed_claims_refused() {
        // A secret minted before node 2's removal is refused in every state node 2 claimed it
        // in, as not found and before any write, so the bootstrap answers 401.
        let record = minted(1_000);
        for state in claims(2) {
            let mut replay = redeem(&record, 2);
            let read = secret_reads(record.enrollment_id);
            assert_eq!(replay.first(), Ok(Next::Call(read)));
            let turn = replay.next(rows(&record, state));
            assert_eq!(turn, Ok(Next::Call(removal_reads(realm()))));
            let refused = replay.next(removal_row());
            assert_eq!(refused, Err(ReserveSecretError::NotFound));
        }
    }

    #[test]
    fn later_secret_accepted() {
        // A secret minted after node 2's removal enrolls it again: unclaimed it is reserved
        // without the removal read, and a claim of node 2 continues as for any node.
        let record = minted(9_000);
        let mut fresh = redeem(&record, 2);
        fresh.first().unwrap();
        let unclaimed = rows(&record, OnboardingSecretState::Available);
        assert_eq!(fresh.next(unclaimed), Ok(Next::Call(cap_read())));
        let [reserved, finalizing, consumed] = claims(2);
        let mut renewed = redeem(&record, 2);
        renewed.first().unwrap();
        renewed.next(rows(&record, reserved)).unwrap();
        assert_eq!(renewed.next(removal_row()), Ok(Next::Call(cap_read())));
        for state in [finalizing, consumed] {
            let mut repeat = redeem(&record, 2);
            repeat.first().unwrap();
            repeat.next(rows(&record, state)).unwrap();
            assert_eq!(repeat.next(removal_row()), Ok(Next::Done(record.clone())));
        }
    }

    #[test]
    fn first_enrollment_unchanged() {
        // An unclaimed secret is reserved without the removal read, as before.
        let record = minted(1_000);
        let mut first = redeem(&record, 4);
        let read = secret_reads(record.enrollment_id);
        assert_eq!(first.first(), Ok(Next::Call(read)));
        let unclaimed = rows(&record, OnboardingSecretState::Available);
        assert_eq!(first.next(unclaimed), Ok(Next::Call(cap_read())));
    }

    #[test]
    fn unremoved_retry_unchanged() {
        // The retry of node 3, which the realm never removed, and a retry in a realm without a
        // reducer state continue as before once the removal read answered.
        let record = minted(1_000);
        for stored in [true, false] {
            let removals = || match stored {
                true => removal_row(),
                false => IoResult::Values(vec![None]),
            };
            let [reserved, finalizing, consumed] = claims(3);
            let mut renewed = redeem(&record, 3);
            renewed.first().unwrap();
            let turn = renewed.next(rows(&record, reserved));
            assert_eq!(turn, Ok(Next::Call(removal_reads(realm()))));
            assert_eq!(renewed.next(removals()), Ok(Next::Call(cap_read())));
            for state in [finalizing, consumed] {
                let mut repeat = redeem(&record, 3);
                repeat.first().unwrap();
                repeat.next(rows(&record, state)).unwrap();
                assert_eq!(repeat.next(removals()), Ok(Next::Done(record.clone())));
            }
        }
    }

    #[test]
    fn rule_verdicts_agree() {
        // Over mint times around node 2's removal, the cleanup retires exactly the finalizing
        // secrets the reservation refuses: those minted at or before the removal.
        let times = [
            (1_000, true),
            (4_999, true),
            (5_000, true),
            (5_001, false),
            (9_000, false),
        ];
        for (minted_ms, stale) in times {
            let record = minted(minted_ms);
            let [_, finalizing, _] = claims(2);
            let mut cleanup = RetireRemovedOperation::new(realm());
            cleanup.first().unwrap();
            let entry = OnboardingSecretEntry {
                record: record.clone(),
                state: finalizing.clone(),
            };
            let page = SecretPage {
                entries: vec![entry],
                next: None,
            };
            let listed = IoResult::Child(ChildOutcome::new(Ok::<_, ListSecretsError>(page)));
            let turn = cleanup.next(listed);
            assert_eq!(turn, Ok(Next::Call(removal_reads(realm()))));
            let retires = match cleanup.next(removal_row()) {
                Ok(Next::Call(IoCall::Child(_))) => true,
                Ok(Next::Done(0)) => false,
                other => panic!("unexpected cleanup turn {other:?}"),
            };
            let mut replay = redeem(&record, 2);
            replay.first().unwrap();
            replay.next(rows(&record, finalizing)).unwrap();
            let refuses = judged(replay.next(removal_row()));
            assert_eq!((retires, refuses), (stale, stale), "minted at {minted_ms}");
        }
    }
}
