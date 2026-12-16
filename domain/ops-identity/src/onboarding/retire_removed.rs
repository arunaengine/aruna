//! Retires this node's enrollment secrets that a node the realm config removed had claimed.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, ONBOARDING_KEYSPACE};
use aruna_core::onboarding::OnboardingSecretRecord;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::paths::config_node_path;
use aruna_core::reducer::{AdminDocumentError, decode_reducer_state};
use aruna_core::rows::values;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::Value;
use byteview::ByteView;
use thiserror::Error;
use ulid::Ulid;

use crate::onboarding::create_secret::{secret_expiry_key, secret_record_key};
use crate::onboarding::list_secrets::{ListSecretsError, ListSecretsOperation, SecretPage};
use crate::onboarding::secret_reads;
use crate::onboarding::secret_state::{resolve_secret_state, secret_state_key};

#[derive(Debug, Error, PartialEq)]
pub enum RetireRemovedError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocument(#[from] AdminDocumentError),
    #[error(transparent)]
    Secrets(#[from] ListSecretsError),
}

impl From<IoError> for RetireRemovedError {
    fn from(error: IoError) -> Self {
        Self::StorageError(error.into())
    }
}

type Turn = Result<Next<usize>, RetireRemovedError>;

/// Deletes this node's secrets claimed by a node the realm config removed, if minted before the
/// removal, and answers how many. A replay that reaches the minting node before the removal
/// replicated there still gets through.
#[derive(Debug, PartialEq)]
pub struct RetireRemovedOperation {
    realm_id: RealmId,
    stage: RetireStage,
    /// Each removed node with the Unix milliseconds of its removal, once read.
    removed: Option<BTreeMap<String, u64>>,
    /// The current page's secrets to retire, each with the removed node it names.
    claims: Vec<(Ulid, String)>,
    /// The record key the next page starts after.
    after: Option<ByteView>,
    retired: usize,
}

#[derive(Debug, PartialEq)]
enum RetireStage {
    /// Waits for a page of this node's secrets.
    Page,
    /// Waits for the realm config's reducer state, holding the first page with a claim.
    Removals(SecretPage),
    /// Waits for the retirement of the claim at this index.
    Retire(usize),
}

impl Operation for RetireRemovedOperation {
    type Output = usize;
    type Error = RetireRemovedError;

    fn first(&mut self) -> Turn {
        Ok(Next::Call(IoCall::child(ListSecretsOperation::new(None))))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.stage, RetireStage::Page) {
            RetireStage::Page => {
                let page = result.child::<SecretPage, ListSecretsError>()??;
                self.page_read(page)
            }
            RetireStage::Removals(page) => {
                let [value] = values::<1>(result)?;
                self.removed = Some(removals(self.realm_id, value)?);
                self.judge(page)
            }
            RetireStage::Retire(index) => {
                if result.child::<bool, RetireRemovedError>()?? {
                    self.retired += 1;
                }
                self.retire(index + 1)
            }
        }
    }
}

impl RetireRemovedOperation {
    pub fn new(realm_id: RealmId) -> Self {
        Self {
            realm_id,
            stage: RetireStage::Page,
            removed: None,
            claims: Vec::new(),
            after: None,
            retired: 0,
        }
    }

    /// Reads the removals at the first claimed secret, so a node without one never decodes the
    /// realm config's reducer state.
    fn page_read(&mut self, page: SecretPage) -> Turn {
        let claimed = (page.entries.iter()).any(|entry| entry.state.claimed_node_id().is_some());
        if !claimed || self.removed.is_some() {
            return self.judge(page);
        }
        let target = AdminDocumentTarget::RealmConfig {
            realm_id: self.realm_id,
        };
        self.stage = RetireStage::Removals(page);
        Ok(Next::Call(IoCall::Read(vec![(
            DOCUMENT_STATE_KEYSPACE,
            reducer_state_key(&target),
        )])))
    }

    /// Picks the page's secrets that a removed node claimed and that were minted before its
    /// removal, then retires them one by one.
    fn judge(&mut self, page: SecretPage) -> Turn {
        let SecretPage { entries, next } = page;
        let removed = self.removed.as_ref();
        self.claims = (entries.into_iter())
            .filter_map(|entry| {
                let node_id = entry.state.claimed_node_id()?;
                let removed_at = *removed?.get(node_id)?;
                // A secret minted after the removal enrolls that node again.
                let enrollment_id = entry.record.enrollment_id;
                (enrollment_id.timestamp_ms() < removed_at)
                    .then(|| (enrollment_id, node_id.to_string()))
            })
            .collect();
        self.after = next;
        self.retire(0)
    }

    /// Retires the claim at `index`, or reads the next page once every claim of this one is done.
    fn retire(&mut self, index: usize) -> Turn {
        let Some((enrollment_id, node_id)) = self.claims.get(index).cloned() else {
            let Some(after) = self.after.take() else {
                return Ok(Next::Done(self.retired));
            };
            self.stage = RetireStage::Page;
            let page = ListSecretsOperation::new(Some(after));
            return Ok(Next::Call(IoCall::child(page)));
        };
        self.stage = RetireStage::Retire(index);
        let claim = RetireClaim {
            enrollment_id,
            node_id,
            deleting: false,
        };
        Ok(Next::Call(IoCall::retry(claim, &enrollment_id.to_bytes())))
    }
}

/// Deletes the record, state and expiry rows of one secret in one write transaction while its
/// state still names `node_id`, and answers whether it did; a secret already gone is no error.
#[derive(Clone, Debug, PartialEq)]
struct RetireClaim {
    enrollment_id: Ulid,
    node_id: String,
    deleting: bool,
}

impl Operation for RetireClaim {
    type Output = bool;
    type Error = RetireRemovedError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<bool>, RetireRemovedError> {
        Ok(Next::Call(secret_reads(self.enrollment_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, RetireRemovedError> {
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
        if state.claimed_node_id() != Some(self.node_id.as_str()) {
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

/// Each node the realm config's reducer state holds as removed, with the Unix milliseconds of the
/// removal that holds; a realm without that state has removed none.
fn removals(
    realm_id: RealmId,
    value: Option<Value>,
) -> Result<BTreeMap<String, u64>, RetireRemovedError> {
    let Some(value) = value else {
        return Ok(BTreeMap::new());
    };
    let state = decode_reducer_state(value.as_ref()).map_err(ConversionError::from)?;
    if state.target != (AdminDocumentTarget::RealmConfig { realm_id }) {
        return Err(AdminDocumentError::TargetMismatch.into());
    }
    let removed = (state.removed_config_nodes().into_iter()).filter_map(|node_id| {
        let version = state.user_subject_ids.get(&config_node_path(&node_id))?;
        Some((node_id.to_string(), version.dot.event_id.timestamp_ms()))
    });
    Ok(removed.collect())
}
