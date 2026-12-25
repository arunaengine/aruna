//! Writes one plugin install record into the realm config as an admin of the install's group.
//! The record's revision must match what the caller read, so a local race loses no change.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::placement::target_placement_ref;
use aruna_core::plugin_installs::PluginInstall;
use aruna_core::reducer::targets::InstallEntry;
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState, decode_reducer_state};
use aruna_core::rows::values;
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, reducer_state_key, stale_conflict_deletes,
};
use aruna_core::structs::identity::admin_audit::AdminAuditRecord;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::{GroupId, Key, KeySpace, Value};
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use aruna_ops_identity::auth::check_permissions::CheckPermissionsConfig;
use aruna_ops_identity::realm::mutate_placement::is_management;
use aruna_ops_identity::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_ops_identity::users::service_account::group_admin_path;

#[derive(Debug, PartialEq)]
pub struct InstallEntryConfig {
    pub actor: Actor,
    /// The caller's own token context, so a path-restricted credential stays restricted.
    pub auth_context: AuthContext,
    pub install_id: Ulid,
    pub group_id: GroupId,
    /// The revision the current record must have; `None` when it must not exist yet.
    pub expected: Option<u64>,
    /// The record to write, or `None` to delete it.
    pub install: Option<PluginInstall>,
    /// The admin audit row written in the same transaction.
    pub audit: Option<AdminAuditRecord>,
    /// The groups whose admin rights the caller proved; a resolving deletion over a conflict
    /// needs every group of its candidates here.
    pub proven: BTreeSet<GroupId>,
}

#[derive(Debug, Error, PartialEq)]
pub enum RecordError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("realm config document missing")]
    ConfigMissing,
    #[error("caller may not administer this group's plugins")]
    Unauthorized,
    #[error("this node is not a realm management node")]
    NotManagementNode,
    #[error("the install changed meanwhile (revision {0:?}); read it again")]
    Stale(Option<u64>),
    #[error("the record does not belong to this install and group")]
    Mismatch,
    #[error("the node that runs an install cannot change")]
    ReceiverChanged,
    #[error("this install was removed; install again, which mints a new id")]
    Retired,
    #[error("the install changed meanwhile: a candidate of another group appeared")]
    Unproven,
}

/// A lost transaction stays a storage conflict, so callers can tell it from other failures.
impl From<IoError> for RecordError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

/// Checks the caller's group admin right, then reads, checks and writes the record in one
/// transaction, and wakes the outbox drain after the commit.
#[derive(Debug, PartialEq)]
pub struct InstallEntryOperation {
    config: InstallEntryConfig,
    phase: Phase,
    ids: IdMint,
    now_ms: u64,
}

#[derive(Debug, PartialEq)]
enum Phase {
    Auth,
    Read,
    Write { stale: Vec<(KeySpace, Key)> },
    DeleteConflicts,
}

impl Operation for InstallEntryOperation {
    type Output = Option<PluginInstall>;
    type Error = RecordError;

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<Self::Output>, RecordError> {
        if self.config.auth_context.realm_id != self.config.actor.realm_id || !self.matches() {
            return Err(RecordError::Mismatch);
        }
        let mut reads = Vec::new();
        for check in self.checks() {
            reads.extend(check.reads().map_err(|_| RecordError::Unauthorized)?);
        }
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, RecordError> {
        match std::mem::replace(&mut self.phase, Phase::DeleteConflicts) {
            Phase::Auth => Ok(Next::Call(self.authorized(result)?)),
            Phase::Read => {
                let [document, state] = values::<2>(result)?;
                Ok(Next::Call(self.write(document, state)?))
            }
            Phase::Write { stale } => {
                result.done()?;
                match stale.is_empty() {
                    true => Ok(self.finish()),
                    false => Ok(Next::Call(IoCall::Delete(stale))),
                }
            }
            Phase::DeleteConflicts => {
                result.done()?;
                Ok(self.finish())
            }
        }
    }
}

impl InstallEntryOperation {
    pub fn new(config: InstallEntryConfig) -> Self {
        Self {
            config,
            phase: Phase::Auth,
            ids: IdMint::default(),
            now_ms: 0,
        }
    }

    fn document(&self) -> DocumentTarget {
        DocumentTarget::RealmConfig {
            realm_id: self.config.actor.realm_id,
        }
    }

    fn admin_target(&self) -> AdminDocumentTarget {
        AdminDocumentTarget::RealmConfig {
            realm_id: self.config.actor.realm_id,
        }
    }

    fn read(&mut self) -> IoCall {
        self.phase = Phase::Read;
        let document = self.document();
        IoCall::Read(vec![
            (document.storage_keyspace(), document.storage_key()),
            (
                DOCUMENT_STATE_KEYSPACE,
                reducer_state_key(&self.admin_target()),
            ),
        ])
    }

    /// Whether the new record keeps this install's id and group and raises the revision by one.
    fn matches(&self) -> bool {
        let next = self.config.expected.map_or(1, |revision| revision + 1);
        self.config.install.as_ref().is_none_or(|install| {
            install.install_id == self.config.install_id
                && install.group_id == self.config.group_id
                && install.revision == next
        })
    }

    /// The right for the group of the record and for each other group that it has to be proven for.
    fn checks(&self) -> impl Iterator<Item = CheckPermissionsConfig> {
        let own = self.config.group_id;
        let others = self
            .config
            .proven
            .iter()
            .filter(move |group| **group != own);
        let check = |group_id| CheckPermissionsConfig {
            auth_context: self.config.auth_context.clone(),
            path: group_admin_path(self.config.actor.realm_id, group_id),
            required_permission: Permission::WRITE,
        };
        std::iter::once(own).chain(others.copied()).map(check)
    }

    /// Decides on rows of this transaction, so a right lost before the commit stops the write.
    fn authorized(&mut self, result: IoResult) -> Result<IoCall, RecordError> {
        let mut values = result.values()?.into_iter();
        for check in self.checks() {
            let rows = check.reads().map_or(0, |reads| reads.len());
            match check.allowed(values.by_ref().take(rows).collect()) {
                Ok(true) => {}
                Ok(false) => return Err(RecordError::Unauthorized),
                Err(error) => {
                    warn!(%error, "Plugin install authorization check failed");
                    return Err(RecordError::Unauthorized);
                }
            }
        }
        Ok(self.read())
    }

    /// The record as written; the outbox drain wakes once the write committed.
    fn finish(&self) -> Next<Option<PluginInstall>> {
        Next::Then {
            output: self.config.install.clone(),
            calls: vec![IoCall::Effect(Box::new(schedule_drain_effect()))],
        }
    }

    fn write(
        &mut self,
        document_value: Option<Value>,
        reducer_state_value: Option<Value>,
    ) -> Result<IoCall, RecordError> {
        let document_value = document_value.ok_or(RecordError::ConfigMissing)?;
        let mut document = RealmConfigDocument::from_bytes(&document_value)?;
        if !is_management(&document, self.config.actor.node_id) {
            return Err(RecordError::NotManagementNode);
        }
        let target = self.admin_target();
        let previous = (reducer_state_value.as_ref())
            .map(|value| decode_reducer_state(value.as_ref()).map_err(ConversionError::from))
            .transpose()?;
        if previous
            .as_ref()
            .is_some_and(|state| state.target != target)
        {
            return Err(AdminDocumentError::TargetMismatch.into());
        }
        let mut reducer_state = previous
            .clone()
            .unwrap_or_else(|| AdminDocumentState::new(target));
        let entry = reducer_state.install_entry(&self.config.install_id);
        entry_admits(&entry, self.config.install.is_some(), &self.config.proven)?;
        let current = (reducer_state.materialized_installs().into_iter())
            .find(|install| install.install_id == self.config.install_id);
        if current
            .as_ref()
            .is_some_and(|current| current.group_id != self.config.group_id)
        {
            return Err(RecordError::Mismatch);
        }
        let revision = current.as_ref().map(|current| current.revision);
        if revision != self.config.expected {
            return Err(RecordError::Stale(revision));
        }
        let moved = (current.as_ref().zip(self.config.install.as_ref()))
            .is_some_and(|(current, next)| current.receiver != next.receiver);
        if moved {
            return Err(RecordError::ReceiverChanged);
        }
        let operation = AdminDocumentOperation::ConfigInstallSet {
            install_id: self.config.install_id,
            install: self.config.install.clone().map(Box::new),
        };
        let event = reducer_state.apply_operation(
            &self.config.actor,
            operation,
            self.ids.mint_event(self.now_ms),
        )?;
        document.installs = reducer_state.materialized_installs();
        let document_target = self.document();
        let placement = target_placement_ref(&document, &document_target, Default::default());
        let record = new_identified_record(
            event.event_id,
            self.config.actor.node_id,
            document_target.clone(),
            Vec::new(),
            DocumentOutboxEvent::admin(event),
            placement,
            false,
        );
        let mut writes = vec![
            (
                document_target.storage_keyspace(),
                document_target.storage_key(),
                document.to_bytes(&self.config.actor)?.into(),
            ),
            reducer_state_entry(&reducer_state)?,
            outbox_write_entry(&record).map_err(ConversionError::from)?,
        ];
        writes.extend(conflict_write_entries(&reducer_state)?);
        if let Some(audit) = &self.config.audit {
            writes.extend(audit.entries()?);
        }
        self.phase = Phase::Write {
            stale: stale_conflict_deletes(previous.as_ref(), Some(&reducer_state)),
        };
        Ok(IoCall::Write(writes))
    }
}

/// Reads the realm config's entry at an install's path, deletions and conflicts included.
#[derive(Debug, PartialEq)]
pub struct ReadEntry {
    realm_id: RealmId,
    install_id: Ulid,
}

impl Operation for ReadEntry {
    type Output = InstallEntry;
    type Error = RecordError;

    fn first(&mut self) -> Result<Next<InstallEntry>, RecordError> {
        let target = AdminDocumentTarget::RealmConfig {
            realm_id: self.realm_id,
        };
        let key = reducer_state_key(&target);
        Ok(Next::Call(IoCall::Read(vec![(
            DOCUMENT_STATE_KEYSPACE,
            key,
        )])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<InstallEntry>, RecordError> {
        let [state] = values::<1>(result)?;
        let Some(state) = state else {
            return Ok(Next::Done(InstallEntry::Absent));
        };
        let state = decode_reducer_state(state.as_ref()).map_err(ConversionError::from)?;
        Ok(Next::Done(state.install_entry(&self.install_id)))
    }
}

impl ReadEntry {
    pub fn new(realm_id: RealmId, install_id: Ulid) -> Self {
        Self {
            realm_id,
            install_id,
        }
    }
}

/// Whether a write may go to an install's path as the realm config holds it: a removed path
/// takes no new record, and a conflict with a deletion resolves only to that deletion, by a
/// caller who proved admin rights for every candidate's group.
fn entry_admits(
    entry: &InstallEntry,
    writes_record: bool,
    proven: &BTreeSet<GroupId>,
) -> Result<(), RecordError> {
    match entry {
        InstallEntry::Settled(None) if writes_record => Err(RecordError::Retired),
        InstallEntry::Conflict { deletion: true, .. } if writes_record => Err(RecordError::Retired),
        InstallEntry::Conflict {
            deletion: true,
            installs,
        } => match installs
            .iter()
            .all(|install| proven.contains(&install.group_id))
        {
            true => Ok(()),
            false => Err(RecordError::Unproven),
        },
        _ => Ok(()),
    }
}

#[cfg(test)]
#[path = "records_tests.rs"]
mod tests;
