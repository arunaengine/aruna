//! Evicts every enrolled device of one owner: retires their redeemed secrets, then removes them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::DocumentTarget;
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id::NodeId;
use aruna_core::onboarding::OnboardingSecretRecord;
use aruna_core::operation::Operation;
use aruna_core::rows::values;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::user::id::UserId;
use thiserror::Error;
use ulid::Ulid;

use crate::device_node::remove_node::{
    DeviceEvictionScope, RemoveNodeConfig, RemoveNodeError, RemoveNodeOperation,
};
use crate::onboarding::delete_secret::{
    DeleteSecretError, DeleteSecretInput, DeleteSecretOperation,
};
use crate::onboarding::list_secrets::{ListSecretsError, ListSecretsOperation, SecretPage};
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

/// Removes every device of `owner` as a realm administrator removes one, in node id order, and
/// answers them. Redeemed secrets go first, as on the eviction route, and each removal commits on
/// its own, so a retry finds only what is left. The caller authorizes the eviction.
#[derive(Debug, PartialEq)]
pub struct EvictOwnerOperation {
    actor: Actor,
    owner: UserId,
    stage: EvictStage,
    devices: Vec<NodeId>,
    /// Enrollments this node holds whose secrets the devices redeemed.
    secrets: Vec<Ulid>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EvictStage {
    Config,
    /// Pages through this node's onboarding secrets.
    Scan,
    /// Waits for the retirement of the secret at this index.
    Retire(usize),
    /// Waits for the removal of the device at this index.
    Remove(usize),
}

impl Operation for EvictOwnerOperation {
    type Output = Vec<NodeId>;
    type Error = EvictOwnerError;

    fn first(&mut self) -> Turn {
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
            EvictStage::Retire(index) => self.retired(result, index),
            EvictStage::Remove(index) => self.removed(result, index),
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
        }
    }

    /// An owner without devices is done on any node; a removal needs a management node.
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
        if self.devices.is_empty() {
            return Ok(Next::Done(Vec::new()));
        }
        // Peers admit a removal only from a management origin, so refuse before retiring a secret.
        if !is_management(&config, self.actor.node_id) {
            return Err(EvictOwnerError::NotManagementNode);
        }
        self.devices.sort();
        self.stage = EvictStage::Scan;
        Ok(Next::Call(IoCall::child(ListSecretsOperation::new(None))))
    }

    fn page_read(&mut self, result: IoResult) -> Turn {
        let page = result.child::<SecretPage, ListSecretsError>()??;
        let names: Vec<String> = self.devices.iter().map(ToString::to_string).collect();
        let redeemed = page.entries.into_iter().filter(|entry| {
            (entry.state.claimed_node_id())
                .is_some_and(|node| names.iter().any(|name| name == node))
        });
        self.secrets
            .extend(redeemed.map(|entry| entry.record.enrollment_id));
        let Some(after) = page.next else {
            return self.retire(0);
        };
        Ok(Next::Call(IoCall::child(ListSecretsOperation::new(Some(
            after,
        )))))
    }

    /// Retires the secret at `index`, or starts the removals once every secret is retired.
    fn retire(&mut self, index: usize) -> Turn {
        let Some(enrollment_id) = self.secrets.get(index).copied() else {
            return self.remove(0);
        };
        self.stage = EvictStage::Retire(index);
        let delete = DeleteSecretOperation::new(DeleteSecretInput { enrollment_id });
        Ok(Next::Call(IoCall::child(delete)))
    }

    fn retired(&mut self, result: IoResult, index: usize) -> Turn {
        match result.child::<OnboardingSecretRecord, DeleteSecretError>()? {
            // Another eviction may have retired it since the scan.
            Ok(_) | Err(DeleteSecretError::NotFound) => self.retire(index + 1),
            Err(error) => Err(error.into()),
        }
    }

    /// Removes the device at `index`, or answers the devices once every one is gone.
    fn remove(&mut self, index: usize) -> Turn {
        let Some(node_id) = self.devices.get(index).copied() else {
            return Ok(Next::Done(std::mem::take(&mut self.devices)));
        };
        self.stage = EvictStage::Remove(index);
        Ok(Next::Call(IoCall::child(RemoveNodeOperation::new(
            RemoveNodeConfig {
                actor: self.actor.clone(),
                node_id,
                scope: DeviceEvictionScope::RealmAdmin,
            },
        ))))
    }

    fn removed(&mut self, result: IoResult, index: usize) -> Turn {
        match result.child::<RealmConfigDocument, RemoveNodeError>()? {
            // Another eviction may have removed it since the config was read.
            Ok(_) | Err(RemoveNodeError::DeviceNotFound { .. }) => self.remove(index + 1),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::onboarding::list_secrets::OnboardingSecretEntry;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose, OnboardingSecretState};
    use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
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

    fn consumed(device: NodeId) -> OnboardingSecretState {
        OnboardingSecretState::Consumed {
            node_id: device.to_string(),
        }
    }

    fn delete(seed: u8) -> IoCall {
        let enrollment_id = Ulid::from_bytes([seed; 16]);
        IoCall::child(DeleteSecretOperation::new(DeleteSecretInput {
            enrollment_id,
        }))
    }

    fn removal(device: NodeId) -> IoCall {
        IoCall::child(RemoveNodeOperation::new(RemoveNodeConfig {
            actor: actor(node(1)),
            node_id: device,
            scope: DeviceEvictionScope::RealmAdmin,
        }))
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
        // Only user 2's devices lose their secrets and membership; user 3's device and the
        // server node are never named.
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
                entry(11, consumed(node(4))),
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
        let page = SecretPage {
            entries: vec![entry(13, reserved)],
            next: None,
        };
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Call(delete(10))));
        let turn = operation.next(answer(Ok::<_, DeleteSecretError>(record(10))));
        assert_eq!(turn, Ok(Next::Call(delete(13))));

        let devices = sorted(vec![node(2), node(3)]);
        let retired = Err::<OnboardingSecretRecord, _>(DeleteSecretError::NotFound);
        let turn = operation.next(answer(retired));
        assert_eq!(turn, Ok(Next::Call(removal(devices[0]))));
        let turn = operation.next(answer(Ok::<_, RemoveNodeError>(config.clone())));
        assert_eq!(turn, Ok(Next::Call(removal(devices[1]))));
        let turn = operation.next(answer(Ok::<_, RemoveNodeError>(config)));
        assert_eq!(turn, Ok(Next::Done(devices)));
    }

    #[test]
    fn deviceless_owner_done() {
        // An owner without devices is done at once, also on a server node, so a service
        // account passes anywhere.
        let mut config = realm();
        config.ensure_node(node(1), RealmNodeKind::Server);
        let mut operation = EvictOwnerOperation::new(actor(node(1)), user(4));
        operation.first().unwrap();
        assert_eq!(
            operation.next(config_row(&config)),
            Ok(Next::Done(Vec::new()))
        );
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
        assert_eq!(turn, Ok(Next::Call(removal(devices[0]))));
        let gone = RemoveNodeError::DeviceNotFound {
            node_id: devices[0],
        };
        let turn = operation.next(answer(Err::<RealmConfigDocument, _>(gone)));
        assert_eq!(turn, Ok(Next::Call(removal(devices[1]))));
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
        assert_eq!(turn, Ok(Next::Call(removal(devices[1]))));
        let turn = operation.next(answer(Ok::<_, RemoveNodeError>(config)));
        assert_eq!(turn, Ok(Next::Done(vec![devices[1]])));
    }
}
