//! Sets the realm quota in the realm config document and queues that document for sync.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::id_mint::IdMint;
use std::collections::BTreeSet;

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
#[cfg(test)]
use aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::paths::{CONFIG_QUOTA_PATH, CONFIG_REPLICAS_PATH};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
#[cfg(test)]
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, stale_conflict_deletes,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::{QuotaConfig, RealmConfigDocument, ReplicaQuota};
use aruna_core::structs::placement::policy::document::policy_admin_path;
use aruna_core::types::Value;
use thiserror::Error;

use super::COMMIT_ATTEMPTS;
use crate::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation, check_verdict,
};
use crate::auth::checked_write::CheckedWrite;
use crate::realm::mutate_placement::is_management;
use crate::realm::write_stage::{WriteStage, WriteStep};
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::placement::target_placement_ref;

use std::sync::Arc;
#[derive(Debug, Clone, PartialEq)]
pub struct SetQuotaConfig {
    pub actor: Actor,
    /// The caller's own token context, so a path-restricted credential stays
    /// restricted; it is never derived from `actor`.
    pub auth_context: AuthContext,
    pub quota: QuotaConfig,
    /// Whether replicas count toward group quotas, published as its own operation.
    pub replicas: ReplicaQuota,
}

#[derive(Debug, Error, PartialEq)]
pub enum SetQuotaError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("realm config document missing")]
    ConfigMissing,
    #[error("caller may not write the realm configuration")]
    Unauthorized,
    #[error("this node is not a realm management node")]
    NotManagementNode,
    #[error("invalid quota configuration: {reason}")]
    InvalidQuota { reason: String },
    #[error("operation did not finish")]
    NotFinished,
    #[error("unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for SetQuotaError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "SetQuota".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// Checks the caller's config permission, then writes the change in a write transaction that
/// reruns after a lost conflict, since a background config write can win its commit.
#[derive(Debug, PartialEq)]
pub struct SetQuotaOperation {
    config: Arc<SetQuotaConfig>,
    authorized: bool,
}

impl Operation for SetQuotaOperation {
    type Output = RealmConfigDocument;
    type Error = SetQuotaError;

    fn first(&mut self) -> Result<Next<Self::Output>, SetQuotaError> {
        if self.config.auth_context.realm_id != self.config.actor.realm_id {
            return Err(SetQuotaError::Unauthorized);
        }
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            self.check(),
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, SetQuotaError> {
        if self.authorized {
            return result
                .child::<Option<RealmConfigDocument>, SetQuotaError>()??
                .map(Next::Done)
                .ok_or(SetQuotaError::Unauthorized);
        }
        let verdict = result.child::<bool, AuthorizationError>()?;
        if !check_verdict(verdict, "Realm quota")? {
            return Err(SetQuotaError::Unauthorized);
        }
        self.authorized = true;
        Ok(Next::Call(self.change()))
    }
}

impl SetQuotaOperation {
    pub fn new(config: SetQuotaConfig) -> Self {
        Self {
            config: Arc::new(config),
            authorized: false,
        }
    }

    fn check(&self) -> CheckPermissionsConfig {
        CheckPermissionsConfig {
            auth_context: self.config.auth_context.clone(),
            path: policy_admin_path(self.config.actor.realm_id),
            required_permission: Permission::WRITE,
        }
    }

    fn change(&self) -> IoCall {
        let config = Arc::clone(&self.config);
        let seed = self.config.actor.user_id.to_bytes();
        let check = Some(self.check());
        let build = move || CheckedWrite::new(check.clone(), QuotaWrite::new(Arc::clone(&config)));
        IoCall::retry_with(build, &seed)
    }
}

/// Reads the realm config and its admin state, then stores the change and its queued admin
/// events in one write transaction.
#[derive(Debug, PartialEq)]
struct QuotaWrite {
    config: Arc<SetQuotaConfig>,
    write: WriteStage,
    document: Option<RealmConfigDocument>,
}

impl Operation for QuotaWrite {
    type Output = RealmConfigDocument;
    type Error = SetQuotaError;

    fn seed(&mut self, entropy: u128) {
        self.write.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.write.now_ms = now_ms;
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn conflict_retries() -> u32 {
        COMMIT_ATTEMPTS as u32 - 1
    }

    fn first(&mut self) -> Result<Next<Self::Output>, SetQuotaError> {
        let reads = crate::realm::document_reads(self.document_ref(), &self.admin_target());
        Ok(Next::Call(reads))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, SetQuotaError> {
        match self.write.step(result)? {
            WriteStep::Read([document, reducer]) => self.emit_document_write(document, reducer),
            WriteStep::Call(call) => Ok(Next::Call(call)),
            WriteStep::Done => self.finish(),
        }
    }
}

impl QuotaWrite {
    fn new(config: Arc<SetQuotaConfig>) -> Self {
        Self {
            config,
            write: WriteStage::default(),
            document: None,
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

    fn emit_document_write(
        &mut self,
        document_value: Option<Value>,
        reducer_state_value: Option<Value>,
    ) -> Result<Next<RealmConfigDocument>, SetQuotaError> {
        validate_quota(&self.config.quota)?;

        let Some(document_value) = document_value else {
            return Err(SetQuotaError::ConfigMissing);
        };
        let mut document = RealmConfigDocument::from_bytes(&document_value)?;
        if !is_management(&document, self.config.actor.node_id) {
            return Err(SetQuotaError::NotManagementNode);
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
            AdminDocumentOperation::ConfigQuotaSet {
                quota: self.config.quota.clone(),
            },
            self.write.ids.mint_event(self.write.now_ms),
        )?;
        let replicas_event = reducer_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::ConfigReplicasSet {
                replicas: self.config.replicas.clone(),
            },
            self.write.ids.mint_event(self.write.now_ms),
        )?;
        // Materialized reducer state keeps local and replicated quota conflict outcomes equal.
        apply_reducer_quota(&mut document, &reducer_state);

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
        for event in [admin_event, replicas_event] {
            let record = new_identified_record(
                event.event_id,
                self.config.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::admin(event),
                placement,
                false,
            );
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(conflict_write_entries(&reducer_state)?);

        self.document = Some(document.clone());
        self.write.written(stale_conflict_deletes, false);
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// A failed drain timer leaves the durable outbox retryable.
    fn finish(&mut self) -> Result<Next<RealmConfigDocument>, SetQuotaError> {
        let output = self.document.take().ok_or(SetQuotaError::NotFinished)?;
        let calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        Ok(Next::Then { output, calls })
    }
}

/// Overlays the reducer's materialized quota onto the config document, mirroring
/// `net::irokle`: only a non-conflicted materialized value updates the stored quota,
/// so a conflicted path leaves the last agreed quota untouched.
fn apply_reducer_quota(document: &mut RealmConfigDocument, reducer_state: &AdminDocumentState) {
    if !reducer_state.conflicts.contains_key(CONFIG_QUOTA_PATH)
        && let Some(quota) = reducer_state.materialized_realm_quota()
    {
        document.quota = quota;
    }
    if !reducer_state.conflicts.contains_key(CONFIG_REPLICAS_PATH)
        && let Some(replicas) = reducer_state.materialized_realm_replicas()
    {
        document.replica_quota = replicas;
    }
}

fn validate_quota(quota: &QuotaConfig) -> Result<(), SetQuotaError> {
    if !(1..=100).contains(&quota.warn_threshold_percent) {
        return Err(SetQuotaError::InvalidQuota {
            reason: format!(
                "warn_threshold_percent must be between 1 and 100, got {}",
                quota.warn_threshold_percent
            ),
        });
    }
    if quota.grace_factor_percent < 100 {
        return Err(SetQuotaError::InvalidQuota {
            reason: format!(
                "grace_factor_percent must be at least 100, got {}",
                quota.grace_factor_percent
            ),
        });
    }
    if quota.devices_per_user == Some(0) {
        return Err(SetQuotaError::InvalidQuota {
            reason: "max_devices_per_user must be greater than zero".to_string(),
        });
    }
    // Zero would silence every enrolled device; unset is how a realm stays
    // uncapped, exactly as for the device cap itself.
    if quota.device_request_rate == Some(0) {
        return Err(SetQuotaError::InvalidQuota {
            reason: "device_requests_per_minute must be greater than zero".to_string(),
        });
    }
    if quota.device_concurrent_pulls == Some(0) {
        return Err(SetQuotaError::InvalidQuota {
            reason: "device_concurrent_pulls must be greater than zero".to_string(),
        });
    }
    let mut seen_groups = BTreeSet::new();
    for over in &quota.group_overrides {
        if !seen_groups.insert(over.group_id) {
            return Err(SetQuotaError::InvalidQuota {
                reason: format!("duplicate group override for group {}", over.group_id),
            });
        }
        if let Some(grace_factor_percent) = over.grace_factor_percent {
            if grace_factor_percent < 100 {
                return Err(SetQuotaError::InvalidQuota {
                    reason: format!(
                        "group override grace_factor_percent must be at least 100, got {grace_factor_percent}"
                    ),
                });
            }
            if over.quota_bytes.is_none() {
                return Err(SetQuotaError::InvalidQuota {
                    reason: format!(
                        "group override for group {} sets grace_factor_percent without quota_bytes; grace is incoherent on an unlimited quota",
                        over.group_id
                    ),
                });
            }
        }
    }
    let mut seen_users = BTreeSet::new();
    for over in &quota.group_cap_overrides {
        if !seen_users.insert(over.user_id) {
            return Err(SetQuotaError::InvalidQuota {
                reason: format!("duplicate user cap override for user {}", over.user_id),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "set_quota_tests.rs"]
mod tests;
