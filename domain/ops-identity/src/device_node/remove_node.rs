//! Evicts an enrolled device by writing a realm config event on a management node, and deletes
//! the secrets it redeemed. An owner reaches its own devices, a realm admin every device.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    DISTRIBUTION_PUBLISHER_KEYSPACE, DOCUMENT_STATE_KEYSPACE, ONBOARDING_KEYSPACE,
};
use aruna_core::onboarding::OnboardingSecretRecord;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::rows::values;
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, reducer_state_key, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::group_delete::MembershipFence;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use thiserror::Error;
use ulid::Ulid;

use crate::onboarding::create_secret::{secret_expiry_key, secret_record_key};
use crate::onboarding::secret_state::{resolve_secret_state, secret_state_key};
use crate::realm::ensure_config::overlay_reducer_state;
use crate::realm::mutate_placement::is_management;
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::placement::target_placement_ref;

/// Which devices the caller may reach. The admin path is authorized on the
/// realm's onboarding admin path before the operation runs, so here it only
/// widens the ownership test; it never reaches an infrastructure node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceEvictionScope {
    Owner,
    RealmAdmin,
    /// An eviction granted for this owner; it reaches a device only while the owner holds it.
    OwnedBy(UserId),
}

#[derive(Debug, Clone, PartialEq)]
pub struct RemoveNodeConfig {
    /// Acting node and the calling user.
    pub actor: Actor,
    pub node_id: NodeId,
    pub scope: DeviceEvictionScope,
    /// Enrollments whose secrets the device redeemed; the removal deletes those still naming it.
    pub enrollments: Vec<Ulid>,
}

#[derive(Debug, Error, PartialEq)]
pub enum RemoveNodeError {
    #[error("realm membership is frozen while group deletion is pending")]
    DeletionPending,
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("realm config document missing")]
    ConfigMissing,
    #[error(
        "the node publishes distributed buckets; moving that role needs the later failover procedure"
    )]
    PublisherRemoval,
    #[error("no device {node_id} belongs to this caller")]
    DeviceNotFound { node_id: NodeId },
    #[error("this node is not a realm management node")]
    NotManagementNode,
    #[error("operation did not finish")]
    NotFinished,
}

impl From<IoError> for RemoveNodeError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

/// Removes the device from the realm config and deletes its redeemed secrets in one transaction,
/// so a refused removal keeps them and no removed device can replay one. The outbox drain is
/// woken after the commit, and the durable outbox row stays retryable if that wake fails.
#[derive(Clone, Debug, PartialEq)]
pub struct RemoveNodeOperation {
    config: RemoveNodeConfig,
    state: RemoveNodeState,
    document: Option<RealmConfigDocument>,
    now_ms: u64,
    ids: IdMint,
}

#[derive(Debug, Clone, PartialEq)]
enum RemoveNodeState {
    ReadCurrent,
    /// Checks that the node publishes no distributed bucket.
    ReadCutoffs {
        document_value: Option<Value>,
        reducer_state_value: Option<Value>,
    },
    /// Reads the record and state of each redeemed secret.
    ReadSecrets {
        document_value: Option<Value>,
        reducer_state_value: Option<Value>,
    },
    WriteDocumentState {
        stale_conflict_deletes: Vec<(KeySpace, Key)>,
        /// The rows of the redeemed secrets, deleted with the conflicts.
        secret_deletes: Vec<(KeySpace, Key)>,
    },
    DeleteAdminConflicts,
}

impl Operation for RemoveNodeOperation {
    type Output = RealmConfigDocument;
    type Error = RemoveNodeError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<RealmConfigDocument>, RemoveNodeError> {
        Ok(Next::Call(self.read_current()))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<RealmConfigDocument>, RemoveNodeError> {
        match std::mem::replace(&mut self.state, RemoveNodeState::DeleteAdminConflicts) {
            RemoveNodeState::ReadCurrent => Ok(Next::Call(self.read_cutoffs(result)?)),
            RemoveNodeState::ReadCutoffs {
                document_value,
                reducer_state_value,
            } => {
                let (rows, _) = result.page()?;
                // A cached head is no final cutoff, so a publisher stays until failover.
                if !rows.is_empty() {
                    return Err(RemoveNodeError::PublisherRemoval);
                }
                if self.config.enrollments.is_empty() {
                    let writes =
                        self.removal_writes(document_value, reducer_state_value, vec![])?;
                    return Ok(Next::Call(writes));
                }
                self.state = RemoveNodeState::ReadSecrets {
                    document_value,
                    reducer_state_value,
                };
                Ok(Next::Call(self.secret_reads()))
            }
            RemoveNodeState::ReadSecrets {
                document_value,
                reducer_state_value,
            } => {
                let secret_deletes = self.secret_deletes(result)?;
                let writes =
                    self.removal_writes(document_value, reducer_state_value, secret_deletes)?;
                Ok(Next::Call(writes))
            }
            RemoveNodeState::WriteDocumentState {
                stale_conflict_deletes,
                secret_deletes,
            } => {
                result.done()?;
                let mut deletes = stale_conflict_deletes;
                deletes.extend(secret_deletes);
                Ok(Next::Call(IoCall::Delete(deletes)))
            }
            RemoveNodeState::DeleteAdminConflicts => {
                result.done()?;
                self.finish()
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

impl RemoveNodeOperation {
    pub fn new(config: RemoveNodeConfig) -> Self {
        Self {
            now_ms: 0,
            config,
            state: RemoveNodeState::ReadCurrent,
            document: None,
            ids: IdMint::default(),
        }
    }

    fn document_ref(&self) -> DocumentTarget {
        DocumentTarget::RealmConfig {
            realm_id: self.config.actor.realm_id,
        }
    }

    fn admin_target(&self) -> AdminDocumentTarget {
        AdminDocumentTarget::RealmConfig {
            realm_id: self.config.actor.realm_id,
        }
    }

    fn read_current(&self) -> IoCall {
        let document = self.document_ref();
        let target = self.admin_target();
        IoCall::Read(vec![
            (document.storage_keyspace(), document.storage_key()),
            (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target)),
            (
                aruna_core::keyspaces::GROUP_DELETE_KEYSPACE,
                MembershipFence::key(self.config.actor.realm_id),
            ),
        ])
    }

    fn read_cutoffs(&mut self, result: IoResult) -> Result<IoCall, RemoveNodeError> {
        let [document_value, reducer_state_value, membership] = values::<3>(result)?;
        let membership = MembershipFence::from_value(membership.as_deref())?;
        if !membership.pending.is_empty() {
            return Err(RemoveNodeError::DeletionPending);
        }
        self.state = RemoveNodeState::ReadCutoffs {
            document_value,
            reducer_state_value,
        };
        Ok(IoCall::Page {
            space: DISTRIBUTION_PUBLISHER_KEYSPACE,
            prefix: self.config.node_id.as_bytes().to_vec().into(),
            after: None,
            limit: 1,
        })
    }

    fn secret_reads(&self) -> IoCall {
        let rows = self.config.enrollments.iter().flat_map(|&enrollment_id| {
            [
                (ONBOARDING_KEYSPACE, secret_record_key(enrollment_id)),
                (ONBOARDING_KEYSPACE, secret_state_key(enrollment_id)),
            ]
        });
        IoCall::Read(rows.collect())
    }

    /// The rows of each read secret whose state still names the device. A secret already gone or
    /// claimed by another node is left alone.
    fn secret_deletes(&self, result: IoResult) -> Result<Vec<(KeySpace, Key)>, RemoveNodeError> {
        let values = result.values()?;
        if values.len() != 2 * self.config.enrollments.len() {
            return Err(IoError::Unexpected {
                expected: "one value per row read",
                got: "a read of another length",
            }
            .into());
        }
        let device = self.config.node_id.to_string();
        let mut deletes = Vec::new();
        for (&enrollment_id, rows) in self.config.enrollments.iter().zip(values.chunks(2)) {
            let [Some(record), state] = rows else {
                continue;
            };
            let record: OnboardingSecretRecord =
                postcard::from_bytes(record).map_err(ConversionError::from)?;
            let state = resolve_secret_state(&record, state.as_ref())?;
            if state.claimed_node_id() != Some(device.as_str()) {
                continue;
            }
            deletes.extend([
                (ONBOARDING_KEYSPACE, secret_record_key(enrollment_id)),
                (ONBOARDING_KEYSPACE, secret_state_key(enrollment_id)),
                (
                    ONBOARDING_KEYSPACE,
                    secret_expiry_key(record.expires_at, enrollment_id),
                ),
            ]);
        }
        Ok(deletes)
    }

    fn removal_writes(
        &mut self,
        document_value: Option<Value>,
        reducer_state_value: Option<Value>,
        secret_deletes: Vec<(KeySpace, Key)>,
    ) -> Result<IoCall, RemoveNodeError> {
        let Some(document_value) = document_value else {
            return Err(RemoveNodeError::ConfigMissing);
        };
        let mut document = RealmConfigDocument::from_bytes(&document_value)?;
        // Peers admit a realm-config event only from a management origin, so a
        // removal published anywhere else would diverge instead of replicate.
        if !is_management(&document, self.config.actor.node_id) {
            return Err(RemoveNodeError::NotManagementNode);
        }
        // Ownership is realm state: an infrastructure node is never a device,
        // and another user's device is not an owner's to evict.
        let node_id = self.config.node_id.to_string();
        if !document.nodes.iter().any(|node| {
            node.node_id == node_id
                && match self.config.scope {
                    DeviceEvictionScope::Owner => {
                        node.kind.owner() == Some(self.config.actor.user_id)
                    }
                    DeviceEvictionScope::RealmAdmin => node.kind.owner().is_some(),
                    DeviceEvictionScope::OwnedBy(owner) => node.kind.owner() == Some(owner),
                }
        }) {
            return Err(RemoveNodeError::DeviceNotFound {
                node_id: self.config.node_id,
            });
        }

        let target = self.admin_target();
        let previous_reducer_state = reducer_state_value
            .as_ref()
            .map(|value| {
                aruna_core::reducer::decode_reducer_state(value.as_ref())
                    .map_err(ConversionError::from)
            })
            .transpose()?;
        if previous_reducer_state
            .as_ref()
            .is_some_and(|state| state.target != target)
        {
            return Err(AdminDocumentError::TargetMismatch.into());
        }

        let mut reducer_state = previous_reducer_state
            .clone()
            .unwrap_or_else(|| AdminDocumentState::new(target));
        let admin_event = reducer_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::ConfigNodeRemoved {
                node_id: self.config.node_id,
                // A publisher is never removed here, so no set needs a cutoff yet.
                cutoffs: Vec::new(),
            },
            self.ids.mint_event(self.now_ms),
        )?;
        // The stored document is derived from the reducer, exactly as the
        // replicated overlay derives it on every other node.
        overlay_reducer_state(&mut document, &reducer_state, self.now_ms);

        let stale_conflict_deletes =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));
        let document_target = self.document_ref();
        let placement = target_placement_ref(&document, &document_target, Default::default());
        let mut writes = vec![
            (
                document_target.storage_keyspace(),
                document_target.storage_key(),
                document.to_bytes(&self.config.actor)?.into(),
            ),
            reducer_state_entry(&reducer_state)?,
        ];
        let record = new_identified_record(
            admin_event.event_id,
            self.config.actor.node_id,
            document_target,
            Vec::new(),
            DocumentOutboxEvent::admin(admin_event),
            placement,
            false,
        );
        writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        writes.extend(conflict_write_entries(&reducer_state)?);

        self.document = Some(document);
        self.state = RemoveNodeState::WriteDocumentState {
            stale_conflict_deletes,
            secret_deletes,
        };
        Ok(IoCall::Write(writes))
    }

    /// Commits the removal, then wakes the outbox drain.
    fn finish(&mut self) -> Result<Next<RealmConfigDocument>, RemoveNodeError> {
        let output = self.document.take().ok_or(RemoveNodeError::NotFinished)?;
        Ok(Next::Then {
            output,
            calls: vec![IoCall::Effect(Box::new(schedule_drain_effect()))],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::document_repository::GetConfigOperation;
    use crate::onboarding::consume_secret::{
        ConsumeSecretError, ConsumeSecretInput, ConsumeSecretOperation,
    };
    use crate::onboarding::create_secret::{CreateSecretInput, CreateSecretOperation};
    use crate::onboarding::secret_state::secret_state_entry;
    use aruna_core::backoff::conflict_backoff;
    use aruna_core::effects::{Effect, StorageEffect};
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose, OnboardingSecretState};
    use aruna_core::operation::SubOperation;
    use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
    use aruna_core::task::{TaskEvent, TaskKey};
    use aruna_runner::driver::{DriverContext, drive};
    use std::time::Duration;

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn actor(realm_id: RealmId) -> Actor {
        Actor {
            node_id: node(1),
            user_id: UserId::local(Ulid::from_bytes([1u8; 16]), realm_id),
            realm_id,
        }
    }

    async fn seed(ctx: &DriverContext, actor: &Actor, document: &RealmConfigDocument) {
        crate::tests::realm::seed_config(ctx, actor, document).await;
    }

    fn realm_with_device(realm_id: RealmId, actor: &Actor, owner: UserId) -> RealmConfigDocument {
        let mut document = RealmConfigDocument::new(realm_id, Vec::new(), 3);
        document.ensure_node(actor.node_id, RealmNodeKind::Management);
        document.ensure_node(node(2), RealmNodeKind::User { owner });
        document
    }

    fn removal(actor: &Actor, scope: DeviceEvictionScope) -> RemoveNodeConfig {
        RemoveNodeConfig {
            actor: actor.clone(),
            node_id: node(2),
            scope,
            enrollments: Vec::new(),
        }
    }

    /// Runs the owner's removal of device 2, which redeemed `enrollments`, to the publisher check.
    fn at_removal(
        document: &RealmConfigDocument,
        actor: &Actor,
        enrollments: &[Ulid],
    ) -> RemoveNodeOperation {
        let mut config = removal(actor, DeviceEvictionScope::Owner);
        config.enrollments = enrollments.to_vec();
        let mut operation = RemoveNodeOperation::new(config);
        assert_eq!(operation.transaction(), TransactionMode::Write);
        assert_eq!(operation.first(), Ok(Next::Call(operation.read_current())));
        let stored = Some(document.to_bytes(actor).unwrap().into());
        let current = IoResult::Values(vec![stored, None, None]);
        assert!(matches!(
            operation.next(current),
            Ok(Next::Call(IoCall::Page { limit: 1, .. }))
        ));
        operation
    }

    fn no_publisher() -> IoResult {
        IoResult::Page {
            rows: Vec::new(),
            next: None,
        }
    }

    /// The stored record and state of a secret that `node_id` consumed.
    fn consumed_rows(enrollment_id: Ulid, node_id: NodeId) -> [Option<Value>; 2] {
        let record = OnboardingSecretRecord {
            enrollment_id,
            secret_hash: String::new(),
            mode: OnboardingMode::Server,
            purpose: OnboardingPurpose::NodeEnrollment,
            expires_at: 9,
            claimed_node_id: Some(node_id.to_string()),
        };
        let consumed = OnboardingSecretState::Consumed {
            node_id: node_id.to_string(),
        };
        let (_, _, state) = secret_state_entry(enrollment_id, consumed).unwrap();
        let record = postcard::to_allocvec(&record).unwrap();
        [Some(record.into()), Some(state)]
    }

    fn secret_keys(enrollment_id: Ulid) -> [(KeySpace, Key); 2] {
        [
            (ONBOARDING_KEYSPACE, secret_record_key(enrollment_id)),
            (ONBOARDING_KEYSPACE, secret_state_key(enrollment_id)),
        ]
    }

    /// The record, state and expiry rows of a secret that `consumed_rows` stores.
    fn redeemed(enrollment_id: Ulid) -> Vec<(KeySpace, Key)> {
        let expiry = (ONBOARDING_KEYSPACE, secret_expiry_key(9, enrollment_id));
        let mut rows = secret_keys(enrollment_id).to_vec();
        rows.push(expiry);
        rows
    }

    /// The eviction's removal of the actor's device 2, which redeemed `enrollments`: a child that
    /// reruns a lost conflict, beside the removal that names each attempt's calls.
    fn retried(
        actor: &Actor,
        enrollments: &[Ulid],
    ) -> (Box<dyn SubOperation>, RemoveNodeOperation) {
        let mut config = removal(actor, DeviceEvictionScope::OwnedBy(actor.user_id));
        config.enrollments = enrollments.to_vec();
        let operation = RemoveNodeOperation::new(config);
        let IoCall::Child(child) = IoCall::retry(operation.clone(), node(2).as_bytes()) else {
            panic!("a retry runs as a child");
        };
        (child, operation)
    }

    fn begin() -> Effect {
        Effect::Storage(StorageEffect::StartTransaction { read: false })
    }

    /// The batch read the runner sends for the read `call` in transaction `txn_id`.
    fn read_in(call: IoCall, txn_id: Ulid) -> Effect {
        let IoCall::Read(reads) = call else {
            panic!("expected a read");
        };
        let txn_id = Some(txn_id);
        Effect::Storage(StorageEffect::BatchRead { reads, txn_id })
    }

    /// The answer to the read `call` with `values`, one per row.
    fn read_answer(call: IoCall, values: Vec<Option<Value>>) -> Event {
        let IoCall::Read(reads) = call else {
            panic!("expected a read");
        };
        let values = reads.into_iter().map(|(_, key)| key).zip(values).collect();
        Event::Storage(StorageEvent::BatchReadResult { values })
    }

    /// Answers one attempt of `child` in `txn_id` up to its commit: the config, admin state and
    /// fence rows, no publisher and the secret rows. Each read runs in the transaction, and the
    /// write goes with exactly `deletes`.
    fn attempt(
        child: &mut dyn SubOperation,
        operation: &RemoveNodeOperation,
        txn_id: Ulid,
        [current, secrets]: [Vec<Option<Value>>; 2],
        deletes: Vec<(KeySpace, Key)>,
    ) {
        let started = Event::Storage(StorageEvent::TransactionStarted { txn_id });
        let read = read_in(operation.read_current(), txn_id);
        assert_eq!(child.step(started).as_slice(), &[read]);
        let page = Effect::Storage(StorageEffect::Iter {
            key_space: DISTRIBUTION_PUBLISHER_KEYSPACE,
            prefix: Some(node(2).as_bytes().to_vec().into()),
            start: None,
            limit: 1,
            txn_id: Some(txn_id),
        });
        let rows = read_answer(operation.read_current(), current);
        assert_eq!(child.step(rows).as_slice(), &[page]);
        let read = read_in(operation.secret_reads(), txn_id);
        let no_publisher = Event::Storage(StorageEvent::IterResult {
            values: Vec::new(),
            next_start_after: None,
        });
        assert_eq!(child.step(no_publisher).as_slice(), &[read]);
        let written = child.step(read_answer(operation.secret_reads(), secrets));
        assert!(matches!(
            written.as_slice(),
            [Effect::Storage(StorageEffect::BatchWrite { txn_id: Some(id), .. })] if *id == txn_id
        ));
        let commit = Effect::Storage(StorageEffect::CommitTransaction { txn_id });
        let done = Event::Storage(StorageEvent::BatchWriteResult {
            entries: Vec::new(),
        });
        if deletes.is_empty() {
            assert_eq!(child.step(done).as_slice(), &[commit]);
            return;
        }
        let txn_id = Some(txn_id);
        let delete = Effect::Storage(StorageEffect::BatchDelete { deletes, txn_id });
        assert_eq!(child.step(done).as_slice(), &[delete]);
        let deleted = Event::Storage(StorageEvent::BatchDeleteResult {
            entries: Vec::new(),
        });
        assert_eq!(child.step(deleted).as_slice(), &[commit]);
    }

    /// Loses the commit `child` waits for as its lost run `lost` (from 1), which starts a fresh
    /// attempt after the backoff.
    fn lose(child: &mut dyn SubOperation, lost: u32) {
        let conflict = Event::Storage(StorageEvent::Error {
            error: StorageError::TransactionConflict,
        });
        let index = usize::try_from(lost - 1).unwrap();
        let backoff = Effect::Delay(conflict_backoff(index, node(2).as_bytes()));
        assert_eq!(child.step(conflict).as_slice(), &[backoff]);
        assert!(!child.is_complete());
        assert_eq!(child.step(Event::Delayed).as_slice(), &[begin()]);
    }

    fn outcome(child: Box<dyn SubOperation>) -> Result<RealmConfigDocument, RemoveNodeError> {
        let Event::Child(result) = child.finalize() else {
            panic!("a child answers with its outcome");
        };
        result.take().expect("the outcome of a removal")
    }

    // The removal writes its rows in the transaction and wakes the drain after the commit.
    #[test]
    fn removal_wakes_drain() {
        let realm_id = RealmId::from_bytes([6u8; 32]);
        let actor = actor(realm_id);
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        let mut operation = at_removal(&document, &actor, &[]);
        assert!(matches!(
            operation.next(no_publisher()),
            Ok(Next::Call(IoCall::Write(_)))
        ));
        assert_eq!(
            operation.next(IoResult::Done),
            Ok(Next::Call(IoCall::Delete(Vec::new())))
        );
        let Ok(Next::Then { output, calls }) = operation.next(IoResult::Done) else {
            panic!("expected the document and the drain wake");
        };
        assert_eq!(output.nodes.len(), 1);
        let [IoCall::Effect(wake)] = calls.as_slice() else {
            panic!("expected one wake, got {calls:?}");
        };
        assert!(matches!(**wake, Effect::Task(_)));
    }

    // A pending group deletion, a publisher and a missing config all refuse the removal.
    #[test]
    fn refusals_stop_removal() {
        let realm_id = RealmId::from_bytes([6u8; 32]);
        let actor = actor(realm_id);
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        let mut operation = at_removal(&document, &actor, &[]);
        let row = (Key::from(vec![1]), Value::from(vec![2]));
        let publisher = IoResult::Page {
            rows: vec![row],
            next: None,
        };
        assert_eq!(
            operation.next(publisher),
            Err(RemoveNodeError::PublisherRemoval)
        );

        let mut operation = RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::Owner));
        operation.first().unwrap();
        operation
            .next(IoResult::Values(vec![None, None, None]))
            .unwrap();
        assert_eq!(
            operation.next(no_publisher()),
            Err(RemoveNodeError::ConfigMissing)
        );
    }

    // An accepted removal deletes the rows of each secret still naming the device in its own
    // transaction; a secret claimed by another node and one already gone stay as they are.
    #[test]
    fn removal_deletes_secrets() {
        let realm_id = RealmId::from_bytes([6u8; 32]);
        let actor = actor(realm_id);
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        let ids = [3u8, 4, 5].map(|seed| Ulid::from_bytes([seed; 16]));
        let mut operation = at_removal(&document, &actor, &ids);
        let reads = ids.iter().flat_map(|&id| secret_keys(id)).collect();
        let turn = operation.next(no_publisher());
        assert_eq!(turn, Ok(Next::Call(IoCall::Read(reads))));
        let mut rows = consumed_rows(ids[0], node(2)).to_vec();
        rows.extend(consumed_rows(ids[1], node(7)));
        rows.extend([None, None]);
        assert!(matches!(
            operation.next(IoResult::Values(rows)),
            Ok(Next::Call(IoCall::Write(_)))
        ));
        let mut deletes = secret_keys(ids[0]).to_vec();
        deletes.push((ONBOARDING_KEYSPACE, secret_expiry_key(9, ids[0])));
        let turn = operation.next(IoResult::Done);
        assert_eq!(turn, Ok(Next::Call(IoCall::Delete(deletes))));
        assert!(matches!(
            operation.next(IoResult::Done),
            Ok(Next::Then { .. })
        ));
    }

    // A refused removal never deletes a secret: the fence and a publisher refuse before the
    // secrets are read, and a refusal after the read ends the run before any write.
    #[test]
    fn refusal_keeps_secrets() {
        let realm_id = RealmId::from_bytes([6u8; 32]);
        let actor = actor(realm_id);
        let ids = [Ulid::from_bytes([3u8; 16])];
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        let mut fence = MembershipFence::default();
        fence.pending.insert(Ulid::from_bytes([8u8; 16]));
        let (_, _, fence) = fence.entry(realm_id).unwrap();
        let mut config = removal(&actor, DeviceEvictionScope::Owner);
        config.enrollments = ids.to_vec();
        let mut operation = RemoveNodeOperation::new(config);
        operation.first().unwrap();
        let stored = Some(document.to_bytes(&actor).unwrap().into());
        let current = IoResult::Values(vec![stored, None, Some(fence)]);
        let turn = operation.next(current);
        assert_eq!(turn, Err(RemoveNodeError::DeletionPending));

        let mut operation = at_removal(&document, &actor, &ids);
        let row = (Key::from(vec![1]), Value::from(vec![2]));
        let publisher = IoResult::Page {
            rows: vec![row],
            next: None,
        };
        let turn = operation.next(publisher);
        assert_eq!(turn, Err(RemoveNodeError::PublisherRemoval));

        let other = UserId::local(Ulid::from_bytes([9u8; 16]), realm_id);
        let foreign = realm_with_device(realm_id, &actor, other);
        let mut operation = at_removal(&foreign, &actor, &ids);
        let reads = secret_keys(ids[0]).to_vec();
        let turn = operation.next(no_publisher());
        assert_eq!(turn, Ok(Next::Call(IoCall::Read(reads))));
        let rows = IoResult::Values(consumed_rows(ids[0], node(2)).to_vec());
        let turn = operation.next(rows);
        assert_eq!(
            turn,
            Err(RemoveNodeError::DeviceNotFound { node_id: node(2) })
        );
    }

    // A lost commit reruns the removal after the backoff in a new transaction that reads the
    // config, fence, publisher and secret rows again and deletes only what the new rows name.
    #[test]
    fn conflict_rereads_rows() {
        let realm_id = RealmId::from_bytes([6u8; 32]);
        let actor = actor(realm_id);
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        let stored = Some(document.to_bytes(&actor).unwrap().into());
        let current: Vec<Option<Value>> = vec![stored, None, None];
        let ids = [3u8, 4].map(|seed| Ulid::from_bytes([seed; 16]));
        let (mut child, operation) = retried(&actor, &ids);
        assert_eq!(child.start().as_slice(), &[begin()]);
        let mut secrets = consumed_rows(ids[0], node(2)).to_vec();
        secrets.extend(consumed_rows(ids[1], node(2)));
        let deletes: Vec<_> = ids.iter().flat_map(|&id| redeemed(id)).collect();
        let rows = [current.clone(), secrets];
        attempt(&mut *child, &operation, Ulid::from(1u128), rows, deletes);
        lose(&mut *child, 1);

        // Since the lost run, another node claimed one secret and the other one went.
        let mut secrets = consumed_rows(ids[0], node(7)).to_vec();
        secrets.extend([None, None]);
        let rerun = Ulid::from(2u128);
        attempt(
            &mut *child,
            &operation,
            rerun,
            [current, secrets],
            Vec::new(),
        );
        let committed = StorageEvent::TransactionCommitted {
            txn_id: rerun,
            sequence: 1,
        };
        let wake = child.step(Event::Storage(committed));
        assert!(matches!(wake.as_slice(), [Effect::Task(_)]));
        let woken = TaskEvent::TimerScheduled {
            key: TaskKey::DrainSyncOutbox,
            after: Duration::ZERO,
        };
        assert!(child.step(Event::Task(woken)).is_empty());
        assert!(child.is_complete());
        let device = node(2).to_string();
        let removed = outcome(child).expect("the rerun removes the device");
        assert!(removed.nodes.iter().all(|entry| entry.node_id != device));
    }

    // The rerun judges its own reads: a group deletion pending since the lost run, a publisher
    // found since, or a device already gone or moved to another owner refuses it before any write.
    #[test]
    fn rerun_checks_again() {
        let realm_id = RealmId::from_bytes([6u8; 32]);
        let actor = actor(realm_id);
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        let mut gone = document.clone();
        gone.nodes
            .retain(|entry| entry.node_id != node(2).to_string());
        let other = UserId::local(Ulid::from_bytes([9u8; 16]), realm_id);
        let moved = realm_with_device(realm_id, &actor, other);
        let mut fence = MembershipFence::default();
        fence.pending.insert(Ulid::from_bytes([8u8; 16]));
        let (_, _, fence) = fence.entry(realm_id).unwrap();
        let ids = [Ulid::from_bytes([3u8; 16])];
        let (_, operation) = retried(&actor, &ids);
        let secrets = || consumed_rows(ids[0], node(2)).to_vec();
        let stored = |config: &RealmConfigDocument| -> Option<Value> {
            Some(config.to_bytes(&actor).unwrap().into())
        };
        let rows = |config: &RealmConfigDocument, fence: Option<Value>| {
            read_answer(operation.read_current(), vec![stored(config), None, fence])
        };
        let page = |values: Vec<(Key, Value)>| {
            let next_start_after = None;
            Event::Storage(StorageEvent::IterResult {
                values,
                next_start_after,
            })
        };
        let publisher = (Key::from(vec![1]), Value::from(vec![2]));
        let found = || read_answer(operation.secret_reads(), secrets());
        let refusals = [
            (
                vec![rows(&document, Some(fence))],
                RemoveNodeError::DeletionPending,
            ),
            (
                vec![rows(&document, None), page(vec![publisher])],
                RemoveNodeError::PublisherRemoval,
            ),
            (
                vec![rows(&gone, None), page(Vec::new()), found()],
                RemoveNodeError::DeviceNotFound { node_id: node(2) },
            ),
            (
                vec![rows(&moved, None), page(Vec::new()), found()],
                RemoveNodeError::DeviceNotFound { node_id: node(2) },
            ),
        ];
        for (events, refusal) in refusals {
            let (mut child, _) = retried(&actor, &ids);
            assert_eq!(child.start().as_slice(), &[begin()]);
            let current = vec![stored(&document), None, None];
            let first = Ulid::from(1u128);
            let deletes = redeemed(ids[0]);
            attempt(
                &mut *child,
                &operation,
                first,
                [current, secrets()],
                deletes,
            );
            lose(&mut *child, 1);
            let rerun = Ulid::from(2u128);
            let started = StorageEvent::TransactionStarted { txn_id: rerun };
            let mut effects = child.step(Event::Storage(started));
            for event in events {
                assert!(matches!(
                    effects.as_slice(),
                    [Effect::Storage(
                        StorageEffect::BatchRead { .. } | StorageEffect::Iter { .. }
                    )]
                ));
                effects = child.step(event);
            }
            let abort = Effect::Storage(StorageEffect::AbortTransaction { txn_id: rerun });
            assert_eq!(effects.as_slice(), &[abort]);
            assert_eq!(outcome(child), Err(refusal));
        }
    }

    // Each lost commit reruns after a longer backoff up to the runner's limit; losing the last
    // rerun too ends the removal with the conflict.
    #[test]
    fn conflicts_exhaust_retries() {
        let realm_id = RealmId::from_bytes([6u8; 32]);
        let actor = actor(realm_id);
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        let stored = Some(document.to_bytes(&actor).unwrap().into());
        let current: Vec<Option<Value>> = vec![stored, None, None];
        let ids = [Ulid::from_bytes([3u8; 16])];
        let (mut child, operation) = retried(&actor, &ids);
        assert_eq!(child.start().as_slice(), &[begin()]);
        let rows = || [current.clone(), consumed_rows(ids[0], node(2)).to_vec()];
        let retries = RemoveNodeOperation::conflict_retries();
        for run in 1..=retries {
            let txn_id = Ulid::from(u128::from(run));
            attempt(&mut *child, &operation, txn_id, rows(), redeemed(ids[0]));
            lose(&mut *child, run);
        }
        let last = Ulid::from(u128::from(retries) + 1);
        attempt(&mut *child, &operation, last, rows(), redeemed(ids[0]));
        let conflict = StorageEvent::Error {
            error: StorageError::TransactionConflict,
        };
        assert!(child.step(Event::Storage(conflict)).is_empty());
        assert!(child.is_complete());
        let lost = RemoveNodeError::StorageError(StorageError::TransactionConflict);
        assert_eq!(outcome(child), Err(lost));
    }

    #[tokio::test]
    async fn evicts_owned_device() {
        // The device leaves the stored membership, so it stops being an
        // admitted peer once the configuration is refreshed.
        let (_dir, ctx) = aruna_runner::testing::temp_context();
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let actor = actor(realm_id);
        seed(
            &ctx,
            &actor,
            &realm_with_device(realm_id, &actor, actor.user_id),
        )
        .await;

        let stored = drive(
            RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::Owner)),
            &ctx,
        )
        .await
        .expect("device removal applies");
        let device = node(2).to_string();
        assert!(stored.nodes.iter().all(|node| node.node_id != device));

        let reread = drive(GetConfigOperation::new(realm_id), &ctx)
            .await
            .expect("config reads");
        assert_eq!(reread.nodes.len(), 1);
    }

    #[tokio::test]
    async fn refuses_foreign_device() {
        // A device owned by somebody else must look absent, not evictable.
        let (_dir, ctx) = aruna_runner::testing::temp_context();
        let realm_id = RealmId::from_bytes([2u8; 32]);
        let actor = actor(realm_id);
        let other = UserId::local(Ulid::from_bytes([9u8; 16]), realm_id);
        seed(&ctx, &actor, &realm_with_device(realm_id, &actor, other)).await;

        let error = drive(
            RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::Owner)),
            &ctx,
        )
        .await
        .expect_err("a foreign device is refused");
        assert!(matches!(error, RemoveNodeError::DeviceNotFound { .. }));

        let reread = drive(GetConfigOperation::new(realm_id), &ctx)
            .await
            .expect("config reads");
        assert_eq!(reread.nodes.len(), 2);
    }

    #[tokio::test]
    async fn admin_evicts_foreign() {
        // A realm admin reaches a device it does not own, and the owner path is
        // still refused for the same device.
        let (_dir, ctx) = aruna_runner::testing::temp_context();
        let realm_id = RealmId::from_bytes([4u8; 32]);
        let actor = actor(realm_id);
        let other = UserId::local(Ulid::from_bytes([9u8; 16]), realm_id);
        seed(&ctx, &actor, &realm_with_device(realm_id, &actor, other)).await;

        assert!(matches!(
            drive(
                RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::Owner)),
                &ctx,
            )
            .await,
            Err(RemoveNodeError::DeviceNotFound { .. })
        ));

        let stored = drive(
            RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::RealmAdmin)),
            &ctx,
        )
        .await
        .expect("an admin evicts any device");
        let device = node(2).to_string();
        assert!(stored.nodes.iter().all(|node| node.node_id != device));
    }

    #[tokio::test]
    async fn admin_spares_infrastructure() {
        // The admin scope widens ownership, not membership: a server node is not
        // a device and stays in the configuration.
        let (_dir, ctx) = aruna_runner::testing::temp_context();
        let realm_id = RealmId::from_bytes([5u8; 32]);
        let actor = actor(realm_id);
        let mut document = realm_with_device(realm_id, &actor, actor.user_id);
        document.nodes.clear();
        document.ensure_node(actor.node_id, RealmNodeKind::Management);
        document.ensure_node(node(2), RealmNodeKind::Server);
        seed(&ctx, &actor, &document).await;

        let error = drive(
            RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::RealmAdmin)),
            &ctx,
        )
        .await
        .expect_err("a server node is not a device");
        assert!(matches!(error, RemoveNodeError::DeviceNotFound { .. }));

        let reread = drive(GetConfigOperation::new(realm_id), &ctx)
            .await
            .expect("config reads");
        assert_eq!(reread.nodes.len(), 2);
    }

    #[tokio::test]
    async fn refuses_server_node() {
        // Peers reject a realm-config event whose origin is not management, so
        // the eviction must not be published from a server node either.
        let (_dir, ctx) = aruna_runner::testing::temp_context();
        let realm_id = RealmId::from_bytes([3u8; 32]);
        let actor = actor(realm_id);
        let mut document = realm_with_device(realm_id, &actor, actor.user_id);
        document.nodes.clear();
        document.ensure_node(actor.node_id, RealmNodeKind::Server);
        document.ensure_node(
            node(2),
            RealmNodeKind::User {
                owner: actor.user_id,
            },
        );
        seed(&ctx, &actor, &document).await;

        let error = drive(
            RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::Owner)),
            &ctx,
        )
        .await
        .expect_err("a server node is refused");
        assert_eq!(error, RemoveNodeError::NotManagementNode);
    }

    #[tokio::test]
    async fn removal_refuses_publisher() {
        // A set's publisher is never removed with a possibly stale cutoff.
        use aruna_core::structs::storage::distribution::{DistributionRevision, publisher_key};
        let (_dir, ctx) = aruna_runner::testing::temp_context();
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let actor = actor(realm_id);
        seed(
            &ctx,
            &actor,
            &realm_with_device(realm_id, &actor, actor.user_id),
        )
        .await;
        let revision = DistributionRevision {
            number: 4,
            digest: [5u8; 32],
        };
        ctx.storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space: DISTRIBUTION_PUBLISHER_KEYSPACE,
                key: publisher_key(&node(2), Ulid::from_bytes([7u8; 16])).into(),
                value: postcard::to_allocvec(&revision).unwrap().into(),
                txn_id: None,
            })
            .await;
        let error = drive(
            RemoveNodeOperation::new(removal(&actor, DeviceEvictionScope::Owner)),
            &ctx,
        )
        .await
        .unwrap_err();
        assert_eq!(error, RemoveNodeError::PublisherRemoval);
        let reread = drive(GetConfigOperation::new(realm_id), &ctx)
            .await
            .unwrap();
        assert!(
            reread
                .nodes
                .iter()
                .any(|entry| entry.node_id == node(2).to_string())
        );
    }

    #[tokio::test]
    async fn removal_ends_replay() {
        // A removed device's redeemed secret goes with it, so a replay finds no secret and
        // cannot enroll the device again.
        let (_dir, ctx) = aruna_runner::testing::temp_context();
        let realm_id = RealmId::from_bytes([7u8; 32]);
        let actor = actor(realm_id);
        let document = realm_with_device(realm_id, &actor, actor.user_id);
        seed(&ctx, &actor, &document).await;
        let enrollment_id = Ulid::from_bytes([3u8; 16]);
        let record = OnboardingSecretRecord {
            enrollment_id,
            secret_hash: "hash".to_string(),
            mode: OnboardingMode::User {
                owner: actor.user_id,
            },
            purpose: OnboardingPurpose::NodeEnrollment,
            expires_at: u64::MAX,
            claimed_node_id: None,
        };
        let create = CreateSecretOperation::new(CreateSecretInput { record });
        drive(create, &ctx).await.unwrap();
        let replay = || {
            ConsumeSecretOperation::new(ConsumeSecretInput {
                enrollment_id,
                secret_hash: "hash".to_string(),
                node_id: node(2).to_string(),
                now: 10,
            })
        };
        assert!(drive(replay(), &ctx).await.unwrap().consumed_now);
        assert!(!drive(replay(), &ctx).await.unwrap().consumed_now);

        let mut config = removal(&actor, DeviceEvictionScope::Owner);
        config.enrollments = vec![enrollment_id];
        drive(RemoveNodeOperation::new(config), &ctx).await.unwrap();
        let replayed = drive(replay(), &ctx).await;
        assert_eq!(replayed.map(drop), Err(ConsumeSecretError::NotFound));
    }
}
