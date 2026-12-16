//! Evicts every enrolled device of one owner with the secrets it redeemed, then retires the owner's
//! other enrollment secrets on this node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::ONBOARDING_KEYSPACE;
use aruna_core::onboarding::{OnboardingSecretRecord, OnboardingSecretState};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::values;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::user::id::UserId;
use thiserror::Error;
use ulid::Ulid;

use crate::device_node::remove_node::{
    DeviceEvictionScope, RemoveNodeConfig, RemoveNodeError, RemoveNodeOperation,
};
use crate::onboarding::create_secret::{secret_expiry_key, secret_record_key};
use crate::onboarding::delete_secret::DeleteSecretError;
use crate::onboarding::list_secrets::{ListSecretsError, ListSecretsOperation, SecretPage};
use crate::onboarding::secret_reads;
use crate::onboarding::secret_state::{resolve_secret_state, secret_state_key};
use crate::realm::mutate_placement::is_management;

#[derive(Debug, Error, PartialEq)]
pub enum EvictOwnerError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("realm config document missing")]
    ConfigMissing,
    #[error("the realm config lists the invalid node id `{0}`")]
    InvalidNode(String),
    #[error("this node is not a realm management node")]
    NotManagementNode,
    #[error(transparent)]
    Secrets(#[from] ListSecretsError),
    #[error(transparent)]
    Retire(#[from] DeleteSecretError),
    #[error(transparent)]
    Remove(#[from] RemoveNodeError),
}

impl From<IoError> for EvictOwnerError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

type Turn = Result<Next<Vec<NodeId>>, EvictOwnerError>;

/// Removes every device of `owner` in node id order, each with the secrets it redeemed, then
/// retires the owner's other secrets on this node and answers the devices. Every step commits on
/// its own, so a retry finds only what is left. The caller authorizes the eviction.
#[derive(Debug, PartialEq)]
pub struct EvictOwnerOperation {
    actor: Actor,
    owner: UserId,
    stage: EvictStage,
    /// The owner's devices as the first config read listed them. They are the answer, also a
    /// device that was skipped because another eviction removed it or a merge moved it since.
    devices: Vec<NodeId>,
    /// Enrollments this node holds whose secrets the devices redeemed, by redeeming device.
    secrets: Vec<(String, Ulid)>,
    /// This node's other enrollments that would enroll a device for the owner, each with the
    /// state the scan read.
    unused: Vec<(Ulid, OnboardingSecretState)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EvictStage {
    Config,
    /// Pages through this node's onboarding secrets.
    Scan,
    /// Waits for the removal of the device at this index.
    Remove(usize),
    /// Waits for the retirement of the unused secret at this index.
    Retire(usize),
}

impl Operation for EvictOwnerOperation {
    type Output = Vec<NodeId>;
    type Error = EvictOwnerError;

    fn first(&mut self) -> Turn {
        if self.stage == EvictStage::Scan {
            return Ok(Next::Call(IoCall::child(ListSecretsOperation::new(None))));
        }
        let config = DocumentTarget::RealmConfig {
            realm_id: self.actor.realm_id,
        };
        Ok(Next::Call(IoCall::Read(vec![(
            config.storage_keyspace(),
            config.storage_key(),
        )])))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match self.stage {
            EvictStage::Config => self.config_read(result),
            EvictStage::Scan => self.page_read(result),
            EvictStage::Remove(index) => self.removed(result, index),
            EvictStage::Retire(index) => self.retired(result, index),
        }
    }
}

impl EvictOwnerOperation {
    pub fn new(actor: Actor, owner: UserId) -> Self {
        Self {
            actor,
            owner,
            stage: EvictStage::Config,
            devices: Vec::new(),
            secrets: Vec::new(),
            unused: Vec::new(),
        }
    }

    /// Retires the owner's secrets and removes no device, for an owner the caller found without
    /// devices, so no device is removed without the eviction grant.
    pub fn secrets_only(mut self) -> Self {
        self.stage = EvictStage::Scan;
        self
    }

    /// An owner without devices only has secrets retired, on any node; a removal needs a
    /// management node.
    fn config_read(&mut self, result: IoResult) -> Turn {
        let [value] = values::<1>(result)?;
        let bytes = value.ok_or(EvictOwnerError::ConfigMissing)?;
        let config = RealmConfigDocument::from_bytes(&bytes)?;
        for node in &config.nodes {
            if node.kind.owner() == Some(self.owner) {
                let node_id = (node.node_id.parse::<NodeId>())
                    .map_err(|_| EvictOwnerError::InvalidNode(node.node_id.clone()))?;
                self.devices.push(node_id);
            }
        }
        // Peers admit a removal only from a management origin, so refuse before any removal.
        if !self.devices.is_empty() && !is_management(&config, self.actor.node_id) {
            return Err(EvictOwnerError::NotManagementNode);
        }
        self.devices.sort();
        self.stage = EvictStage::Scan;
        Ok(Next::Call(IoCall::child(ListSecretsOperation::new(None))))
    }

    fn page_read(&mut self, result: IoResult) -> Turn {
        let page = result.child::<SecretPage, ListSecretsError>()??;
        let names: Vec<String> = self.devices.iter().map(ToString::to_string).collect();
        for entry in page.entries {
            let enrollment_id = entry.record.enrollment_id;
            let claimed = entry.state.claimed_node_id();
            if let Some(node) = claimed.filter(|node| names.iter().any(|name| name == node)) {
                self.secrets.push((node.to_string(), enrollment_id));
            } else if entry.record.mode.owner() == Some(self.owner) {
                // A secret minted for another purpose never enrolls a device for the owner.
                self.unused.push((enrollment_id, entry.state));
            }
        }
        let Some(after) = page.next else {
            return self.remove(0);
        };
        Ok(Next::Call(IoCall::child(ListSecretsOperation::new(Some(
            after,
        )))))
    }

    /// Removes the device at `index` with the secrets it redeemed, or starts the retirements once
    /// every one is gone.
    fn remove(&mut self, index: usize) -> Turn {
        let Some(node_id) = self.devices.get(index).copied() else {
            return self.retire(0);
        };
        self.stage = EvictStage::Remove(index);
        let name = node_id.to_string();
        let enrollments = (self.secrets.iter())
            .filter(|(node, _)| *node == name)
            .map(|&(_, enrollment_id)| enrollment_id)
            .collect();
        let removal = RemoveNodeOperation::new(RemoveNodeConfig {
            actor: self.actor.clone(),
            node_id,
            scope: DeviceEvictionScope::OwnedBy(self.owner),
            enrollments,
        });
        // Inbound config changes write the rows the removal reads, so a lost commit reruns it.
        Ok(Next::Call(IoCall::retry(removal, node_id.as_bytes())))
    }

    fn removed(&mut self, result: IoResult, index: usize) -> Turn {
        match result.child::<RealmConfigDocument, RemoveNodeError>()? {
            // Another eviction may have removed it, or a merge moved it to another owner, since
            // the config was read.
            Ok(_) | Err(RemoveNodeError::DeviceNotFound { .. }) => self.remove(index + 1),
            Err(error) => Err(error.into()),
        }
    }

    /// Retires the unused secret at `index`, or answers the devices once every one is retired.
    fn retire(&mut self, index: usize) -> Turn {
        let Some((enrollment_id, state)) = self.unused.get(index).cloned() else {
            return Ok(Next::Done(std::mem::take(&mut self.devices)));
        };
        self.stage = EvictStage::Retire(index);
        let retire = RetireUnused {
            enrollment_id,
            owner: self.owner,
            state,
            deleting: false,
        };
        // Reserves, consumes and prunes write the rows it reads, so a lost commit reruns it.
        Ok(Next::Call(IoCall::retry(retire, &enrollment_id.to_bytes())))
    }

    /// A secret gone or claimed since the scan is kept by its retirement and is no error.
    fn retired(&mut self, result: IoResult, index: usize) -> Turn {
        result.child::<bool, DeleteSecretError>()??;
        self.retire(index + 1)
    }
}

/// Deletes the record, state and expiry rows of one of the owner's secrets in one write
/// transaction while its state is still the one the scan read, and answers whether it did. A
/// secret claimed since is left to the removal of the device that redeemed it.
#[derive(Clone, Debug, PartialEq)]
struct RetireUnused {
    enrollment_id: Ulid,
    owner: UserId,
    state: OnboardingSecretState,
    deleting: bool,
}

impl Operation for RetireUnused {
    type Output = bool;
    type Error = DeleteSecretError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<bool>, DeleteSecretError> {
        Ok(Next::Call(secret_reads(self.enrollment_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, DeleteSecretError> {
        if self.deleting {
            result.done()?;
            return Ok(Next::Done(true));
        }
        let [record, state] = values::<2>(result)?;
        let Some(record) = record else {
            return Ok(Next::Done(false));
        };
        let record: OnboardingSecretRecord =
            postcard::from_bytes(&record).map_err(ConversionError::from)?;
        let state = resolve_secret_state(&record, state.as_ref())?;
        if record.mode.owner() != Some(self.owner) || state != self.state {
            return Ok(Next::Done(false));
        }
        self.deleting = true;
        let id = self.enrollment_id;
        Ok(Next::Call(IoCall::Delete(vec![
            (ONBOARDING_KEYSPACE, secret_record_key(id)),
            (ONBOARDING_KEYSPACE, secret_state_key(id)),
            (
                ONBOARDING_KEYSPACE,
                secret_expiry_key(record.expires_at, id),
            ),
        ])))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::onboarding::list_secrets::OnboardingSecretEntry;
    use crate::onboarding::secret_state::secret_state_entry;
    use aruna_core::backoff::conflict_backoff;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::effects::{Effect, StorageEffect};
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose};
    use aruna_core::operation::SubOperation;
    use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
    use aruna_core::types::Value;
    use byteview::ByteView;

    const REALM: [u8; 32] = [6; 32];

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn user(seed: u8) -> UserId {
        UserId::local(Ulid::from_bytes([seed; 16]), RealmId::from_bytes(REALM))
    }

    fn actor(node_id: NodeId) -> Actor {
        Actor {
            node_id,
            user_id: user(1),
            realm_id: RealmId::from_bytes(REALM),
        }
    }

    /// Management node 1, devices 2 and 3 of user 2, device 4 of user 3 and server node 5.
    fn realm() -> RealmConfigDocument {
        let mut config = RealmConfigDocument::new(RealmId::from_bytes(REALM), Vec::new(), 3);
        config.ensure_node(node(1), RealmNodeKind::Management);
        config.ensure_node(node(3), RealmNodeKind::User { owner: user(2) });
        config.ensure_node(node(4), RealmNodeKind::User { owner: user(3) });
        config.ensure_node(node(2), RealmNodeKind::User { owner: user(2) });
        config.ensure_node(node(5), RealmNodeKind::Server);
        config
    }

    fn config_row(config: &RealmConfigDocument) -> IoResult {
        let bytes = config.to_bytes(&actor(node(1))).unwrap();
        IoResult::Values(vec![Some(bytes.into())])
    }

    fn answer<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn record(seed: u8) -> OnboardingSecretRecord {
        OnboardingSecretRecord {
            enrollment_id: Ulid::from_bytes([seed; 16]),
            secret_hash: String::new(),
            mode: OnboardingMode::User { owner: user(2) },
            purpose: OnboardingPurpose::NodeEnrollment,
            expires_at: 0,
            claimed_node_id: None,
        }
    }

    fn entry(seed: u8, state: OnboardingSecretState) -> OnboardingSecretEntry {
        OnboardingSecretEntry {
            record: record(seed),
            state,
        }
    }

    /// A secret of `seed` that `mode` binds, such as another user's or an administrator's.
    fn minted(
        seed: u8,
        mode: OnboardingMode,
        state: OnboardingSecretState,
    ) -> OnboardingSecretEntry {
        let record = OnboardingSecretRecord {
            mode,
            ..record(seed)
        };
        OnboardingSecretEntry { record, state }
    }

    fn consumed(device: NodeId) -> OnboardingSecretState {
        OnboardingSecretState::Consumed {
            node_id: device.to_string(),
        }
    }

    /// The retirement of user 2's secret of `seed` that the scan read in `state`.
    fn unused(seed: u8, state: OnboardingSecretState) -> RetireUnused {
        RetireUnused {
            enrollment_id: Ulid::from_bytes([seed; 16]),
            owner: user(2),
            state,
            deleting: false,
        }
    }

    /// That retirement as the eviction calls it, rerun on a lost conflict.
    fn retirement(seed: u8, state: OnboardingSecretState) -> IoCall {
        let enrollment_id = Ulid::from_bytes([seed; 16]);
        IoCall::retry(unused(seed, state), &enrollment_id.to_bytes())
    }

    /// The removal of `device` with the secrets of `seeds` it redeemed, rerun on a lost conflict.
    fn removal(device: NodeId, seeds: &[u8]) -> IoCall {
        let removal = RemoveNodeOperation::new(RemoveNodeConfig {
            actor: actor(node(1)),
            node_id: device,
            scope: DeviceEvictionScope::OwnedBy(user(2)),
            enrollments: seeds
                .iter()
                .map(|&seed| Ulid::from_bytes([seed; 16]))
                .collect(),
        });
        IoCall::retry(removal, device.as_bytes())
    }

    fn sorted(mut devices: Vec<NodeId>) -> Vec<NodeId> {
        devices.sort();
        devices
    }

    /// Runs the owner's eviction from its config read to the first removal call.
    fn at_removal(config: &RealmConfigDocument) -> (EvictOwnerOperation, Turn) {
        let mut operation = EvictOwnerOperation::new(actor(node(1)), user(2));
        let first = IoCall::child(ListSecretsOperation::new(None));
        operation.first().unwrap();
        assert_eq!(operation.next(config_row(config)), Ok(Next::Call(first)));
        let page = SecretPage {
            entries: Vec::new(),
            next: None,
        };
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        (operation, turn)
    }

    #[test]
    fn evicts_owned_devices() {
        // Only user 2's devices lose their membership, each with the secrets it redeemed, and
        // then user 2's unused secret is retired; user 3's device and secrets, the server node
        // and an administrator's secret are never named.
        let config = realm();
        let mut operation = EvictOwnerOperation::new(actor(node(1)), user(2));
        let target = DocumentTarget::RealmConfig {
            realm_id: RealmId::from_bytes(REALM),
        };
        let read = vec![(target.storage_keyspace(), target.storage_key())];
        assert_eq!(operation.first(), Ok(Next::Call(IoCall::Read(read))));
        let first = IoCall::child(ListSecretsOperation::new(None));
        assert_eq!(operation.next(config_row(&config)), Ok(Next::Call(first)));

        let after = ByteView::from(vec![7u8]);
        let page = SecretPage {
            entries: vec![
                entry(10, consumed(node(2))),
                minted(
                    11,
                    OnboardingMode::User { owner: user(3) },
                    consumed(node(4)),
                ),
                entry(12, OnboardingSecretState::Available),
            ],
            next: Some(after.clone()),
        };
        let second = IoCall::child(ListSecretsOperation::new(Some(after)));
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Call(second)));
        let reserved = OnboardingSecretState::Reserved {
            node_id: node(3).to_string(),
            expires_at: 0,
        };
        let available = OnboardingSecretState::Available;
        let page = SecretPage {
            entries: vec![
                entry(13, reserved),
                minted(14, OnboardingMode::Server, available.clone()),
                minted(15, OnboardingMode::User { owner: user(3) }, available),
            ],
            next: None,
        };
        let devices = sorted(vec![node(2), node(3)]);
        let redeemed = |device: NodeId| match device == node(2) {
            true => removal(device, &[10]),
            false => removal(device, &[13]),
        };
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Call(redeemed(devices[0]))));
        let turn = operation.next(answer(Ok::<_, RemoveNodeError>(config.clone())));
        assert_eq!(turn, Ok(Next::Call(redeemed(devices[1]))));
        let turn = operation.next(answer(Ok::<_, RemoveNodeError>(config)));
        let unclaimed = OnboardingSecretState::Available;
        assert_eq!(turn, Ok(Next::Call(retirement(12, unclaimed))));
        let turn = operation.next(answer(Ok::<_, DeleteSecretError>(true)));
        assert_eq!(turn, Ok(Next::Done(devices)));
    }

    #[test]
    fn retires_unused_secrets() {
        // Without devices only the owner's secrets are retired: unused or redeemed by a node that
        // is no member. Another user's and an administrator's secret stay; one kept since the
        // scan is no error, and a retirement that lost every rerun stops the run.
        let mut operation = EvictOwnerOperation::new(actor(node(5)), user(2)).secrets_only();
        let scan = IoCall::child(ListSecretsOperation::new(None));
        assert_eq!(operation.first(), Ok(Next::Call(scan)));
        let available = OnboardingSecretState::Available;
        let page = SecretPage {
            entries: vec![
                entry(12, available.clone()),
                minted(14, OnboardingMode::Server, available.clone()),
                minted(15, OnboardingMode::User { owner: user(3) }, available),
                entry(16, consumed(node(9))),
            ],
            next: None,
        };
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        let unclaimed = OnboardingSecretState::Available;
        assert_eq!(turn, Ok(Next::Call(retirement(12, unclaimed))));
        let kept = Ok::<_, DeleteSecretError>(false);
        let stale = retirement(16, consumed(node(9)));
        assert_eq!(operation.next(answer(kept)), Ok(Next::Call(stale)));
        let turn = operation.next(answer(Ok::<_, DeleteSecretError>(true)));
        assert_eq!(turn, Ok(Next::Done(Vec::new())));

        let mut failed = EvictOwnerOperation::new(actor(node(5)), user(2)).secrets_only();
        failed.first().unwrap();
        let page = SecretPage {
            entries: vec![entry(12, OnboardingSecretState::Available)],
            next: None,
        };
        failed
            .next(answer(Ok::<_, ListSecretsError>(page)))
            .unwrap();
        let broken = || DeleteSecretError::StorageError(StorageError::TransactionConflict);
        let turn = failed.next(answer(Err::<bool, _>(broken())));
        assert_eq!(turn, Err(EvictOwnerError::Retire(broken())));
    }

    #[test]
    fn deviceless_owner_done() {
        // An owner without devices only has its secrets retired, also on a server node, so a
        // service account passes anywhere.
        let mut config = realm();
        config.ensure_node(node(1), RealmNodeKind::Server);
        let mut operation = EvictOwnerOperation::new(actor(node(1)), user(4));
        operation.first().unwrap();
        let scan = IoCall::child(ListSecretsOperation::new(None));
        assert_eq!(operation.next(config_row(&config)), Ok(Next::Call(scan)));
        let page = SecretPage {
            entries: Vec::new(),
            next: None,
        };
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Done(Vec::new())));
    }

    #[test]
    fn refusals_stop_eviction() {
        // A server node and a missing config refuse before any secret or device is touched.
        let mut config = realm();
        config.ensure_node(node(1), RealmNodeKind::Server);
        let mut operation = EvictOwnerOperation::new(actor(node(1)), user(2));
        operation.first().unwrap();
        assert_eq!(
            operation.next(config_row(&config)),
            Err(EvictOwnerError::NotManagementNode)
        );
        let mut missing = EvictOwnerOperation::new(actor(node(1)), user(2));
        missing.first().unwrap();
        assert_eq!(
            missing.next(IoResult::Values(vec![None])),
            Err(EvictOwnerError::ConfigMissing)
        );
    }

    #[test]
    fn removal_failure_stops() {
        // A refused removal ends the run with its cause; one already gone counts as removed.
        let devices = sorted(vec![node(2), node(3)]);
        let (mut operation, turn) = at_removal(&realm());
        assert_eq!(turn, Ok(Next::Call(removal(devices[0], &[]))));
        let gone = RemoveNodeError::DeviceNotFound {
            node_id: devices[0],
        };
        let turn = operation.next(answer(Err::<RealmConfigDocument, _>(gone)));
        assert_eq!(turn, Ok(Next::Call(removal(devices[1], &[]))));
        let refused = Err::<RealmConfigDocument, _>(RemoveNodeError::PublisherRemoval);
        assert_eq!(
            operation.next(answer(refused)),
            Err(EvictOwnerError::Remove(RemoveNodeError::PublisherRemoval))
        );
    }

    #[test]
    fn retry_finishes_rest() {
        // After a partial run the config no longer lists the removed device, so a retry
        // removes only the rest.
        let devices = sorted(vec![node(2), node(3)]);
        let mut config = realm();
        let removed = devices[0].to_string();
        config.nodes.retain(|entry| entry.node_id != removed);
        let (mut operation, turn) = at_removal(&config);
        assert_eq!(turn, Ok(Next::Call(removal(devices[1], &[]))));
        let turn = operation.next(answer(Ok::<_, RemoveNodeError>(config)));
        assert_eq!(turn, Ok(Next::Done(vec![devices[1]])));
    }

    /// The record and state rows of user 2's secret of `seed` in `state`.
    fn stored(seed: u8, state: OnboardingSecretState) -> [Option<Value>; 2] {
        let record = record(seed);
        let (_, _, state) = secret_state_entry(record.enrollment_id, state).unwrap();
        let record = postcard::to_allocvec(&record).unwrap();
        [Some(ByteView::from(record)), Some(state)]
    }

    fn begin() -> Effect {
        Effect::Storage(StorageEffect::StartTransaction { read: false })
    }

    /// The retirement of secret 12, which the scan read unclaimed, as the child the runner steps.
    fn retry_child() -> Box<dyn SubOperation> {
        let IoCall::Child(child) = retirement(12, OnboardingSecretState::Available) else {
            panic!("a retry runs as a child");
        };
        child
    }

    /// Answers one attempt of the retirement of secret 12 in `txn_id` up to its commit: the read
    /// runs in the transaction and the delete, when `deletes` holds, names exactly its three rows.
    fn attempt(
        child: &mut dyn SubOperation,
        txn_id: Ulid,
        rows: [Option<Value>; 2],
        deletes: bool,
    ) {
        let id = Ulid::from_bytes([12; 16]);
        let IoCall::Read(reads) = secret_reads(id) else {
            panic!("the secret rows are one read");
        };
        let started = Event::Storage(StorageEvent::TransactionStarted { txn_id });
        let read = Effect::Storage(StorageEffect::BatchRead {
            reads: reads.clone(),
            txn_id: Some(txn_id),
        });
        assert_eq!(child.step(started).as_slice(), &[read]);
        let values = reads.into_iter().map(|(_, key)| key).zip(rows).collect();
        let answered = child.step(Event::Storage(StorageEvent::BatchReadResult { values }));
        let commit = Effect::Storage(StorageEffect::CommitTransaction { txn_id });
        if !deletes {
            assert_eq!(answered.as_slice(), &[commit]);
            return;
        }
        let delete = Effect::Storage(StorageEffect::BatchDelete {
            deletes: vec![
                (ONBOARDING_KEYSPACE, secret_record_key(id)),
                (ONBOARDING_KEYSPACE, secret_state_key(id)),
                (ONBOARDING_KEYSPACE, secret_expiry_key(0, id)),
            ],
            txn_id: Some(txn_id),
        });
        assert_eq!(answered.as_slice(), &[delete]);
        let deleted = Event::Storage(StorageEvent::BatchDeleteResult {
            entries: Vec::new(),
        });
        assert_eq!(child.step(deleted).as_slice(), &[commit]);
    }

    /// Loses the commit of lost run `lost` (from 1), which starts a fresh attempt after the
    /// backoff.
    fn lose(child: &mut dyn SubOperation, lost: u32) {
        let conflict = Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict,
        });
        let index = usize::try_from(lost - 1).unwrap();
        let seed = Ulid::from_bytes([12; 16]).to_bytes();
        let backoff = Effect::Delay(conflict_backoff(index, &seed));
        assert_eq!(child.step(conflict).as_slice(), &[backoff]);
        assert!(!child.is_complete());
        assert_eq!(child.step(Event::Delayed).as_slice(), &[begin()]);
    }

    /// Commits the attempt in `txn_id` and reads the retirement's outcome.
    fn committed(
        mut child: Box<dyn SubOperation>,
        txn_id: Ulid,
    ) -> Result<bool, DeleteSecretError> {
        let committed = StorageEvent::TransactionCommitted {
            txn_id,
            sequence: 1,
        };
        assert!(child.step(Event::Storage(committed)).is_empty());
        assert!(child.is_complete());
        let Event::Child(result) = child.finalize() else {
            panic!("a child answers with its outcome");
        };
        result.take().expect("the outcome of a retirement")
    }

    #[test]
    fn conflict_rereads_secret() {
        // A lost commit reruns the retirement after the backoff in a new transaction that reads
        // the secret again and deletes it while it is still the unclaimed secret the scan read.
        let mut child = retry_child();
        assert_eq!(child.start().as_slice(), &[begin()]);
        let unclaimed = || stored(12, OnboardingSecretState::Available);
        attempt(&mut *child, Ulid::from(1u128), unclaimed(), true);
        lose(&mut *child, 1);
        let rerun = Ulid::from(2u128);
        attempt(&mut *child, rerun, unclaimed(), true);
        assert_eq!(committed(child, rerun), Ok(true));
    }

    #[test]
    fn redeemed_secret_kept() {
        // A secret that a node reserved, finalized or consumed since the lost run stays for the
        // removal of that device, and one a prune deleted is no error: the rerun deletes nothing.
        let claimant = node(7).to_string();
        let reserved = OnboardingSecretState::Reserved {
            node_id: claimant.clone(),
            expires_at: 9,
        };
        let finalizing = OnboardingSecretState::Finalizing { node_id: claimant };
        let since = [
            stored(12, reserved),
            stored(12, finalizing),
            stored(12, consumed(node(7))),
            [None, None],
        ];
        for rows in since {
            let mut child = retry_child();
            assert_eq!(child.start().as_slice(), &[begin()]);
            let unclaimed = stored(12, OnboardingSecretState::Available);
            attempt(&mut *child, Ulid::from(1u128), unclaimed, true);
            lose(&mut *child, 1);
            let rerun = Ulid::from(2u128);
            attempt(&mut *child, rerun, rows, false);
            assert_eq!(committed(child, rerun), Ok(false));
        }
    }

    #[test]
    fn retirement_exhausts_retries() {
        // Each lost commit reruns after a longer backoff up to the runner's limit; losing the last
        // rerun too ends the retirement with the conflict, which stops the eviction.
        let mut child = retry_child();
        assert_eq!(child.start().as_slice(), &[begin()]);
        let unclaimed = || stored(12, OnboardingSecretState::Available);
        let retries = RetireUnused::conflict_retries();
        for run in 1..=retries {
            attempt(&mut *child, Ulid::from(u128::from(run)), unclaimed(), true);
            lose(&mut *child, run);
        }
        let last = Ulid::from(u128::from(retries) + 1);
        attempt(&mut *child, last, unclaimed(), true);
        let conflict = StorageEvent::Error {
            error: StorageError::TransactionConflict,
        };
        assert!(child.step(Event::Storage(conflict)).is_empty());
        assert!(child.is_complete());
        let Event::Child(result) = child.finalize() else {
            panic!("a child answers with its outcome");
        };
        let lost = DeleteSecretError::StorageError(StorageError::TransactionConflict);
        assert_eq!(result.take::<bool, DeleteSecretError>(), Some(Err(lost)));
    }
}
