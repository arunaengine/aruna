//! Retires this node's enrollment secrets that a node the realm config removed had claimed.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::keyspaces::{DOCUMENT_STATE_KEYSPACE, ONBOARDING_KEYSPACE};
use aruna_core::onboarding::{OnboardingSecretRecord, OnboardingSecretState};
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

/// Deletes this node's secrets claimed by a node the realm config removed, if minted at or before
/// the removal, and answers how many. The reserve step refuses such a secret by the same rule.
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
                self.removed = Some(removals::<RetireRemovedError>(self.realm_id, value)?);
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
        self.stage = RetireStage::Removals(page);
        Ok(Next::Call(removal_reads(self.realm_id)))
    }

    /// Picks the page's secrets that a removed node claimed and that were minted at or before its
    /// removal, then retires them one by one.
    fn judge(&mut self, page: SecretPage) -> Turn {
        let SecretPage { entries, next } = page;
        let removed = self.removed.as_ref();
        self.claims = (entries.into_iter())
            .filter_map(|entry| {
                let enrollment_id = entry.record.enrollment_id;
                if !removed_claim(removed?, enrollment_id, &entry.state) {
                    return None;
                }
                let node_id = entry.state.claimed_node_id()?;
                Some((enrollment_id, node_id.to_string()))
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

/// Whether the node that claimed a secret in `state` is one the realm config removed at or after
/// the mint of `enrollment_id`; a secret minted after the removal enrolls that node again. The
/// cleanup and the reserve step both judge by this rule, so they never disagree.
pub(crate) fn removed_claim(
    removed: &BTreeMap<String, u64>,
    enrollment_id: Ulid,
    state: &OnboardingSecretState,
) -> bool {
    let removed_at = (state.claimed_node_id()).and_then(|node_id| removed.get(node_id));
    removed_at.is_some_and(|&removed_at| enrollment_id.timestamp_ms() <= removed_at)
}

/// The read of the realm config's reducer state, which holds the removed nodes.
pub(crate) fn removal_reads(realm_id: RealmId) -> IoCall {
    let target = AdminDocumentTarget::RealmConfig { realm_id };
    IoCall::Read(vec![(DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target))])
}

/// Each node the realm config's reducer state holds as removed, with the Unix milliseconds of the
/// removal that holds; a realm without that state has removed none.
pub(crate) fn removals<E>(
    realm_id: RealmId,
    value: Option<Value>,
) -> Result<BTreeMap<String, u64>, E>
where
    E: From<ConversionError> + From<AdminDocumentError>,
{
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::onboarding::list_secrets::OnboardingSecretEntry;
    use crate::onboarding::secret_state::secret_state_entry;
    use aruna_core::admin_documents::AdminDocumentOperation;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::id::NodeId;
    use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose, OnboardingSecretState};
    use aruna_core::reducer::AdminDocumentState;
    use aruna_core::storage_entries::reducer_state_entry;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_core::user::id::UserId;

    /// When the realm config removed device 2, in Unix milliseconds.
    const REMOVED_AT: u64 = 5_000;

    fn node(seed: u8) -> NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    fn realm() -> RealmId {
        RealmId::from_bytes([8; 32])
    }

    fn owner() -> OnboardingMode {
        let owner = UserId::local(Ulid::from_bytes([1; 16]), realm());
        OnboardingMode::User { owner }
    }

    /// The reducer state row of a realm that added device 2 and server 3, then removed device 2.
    fn removal_row() -> IoResult {
        let realm_id = realm();
        let user_id = UserId::local(Ulid::from_bytes([1; 16]), realm_id);
        let actor = Actor {
            node_id: node(1),
            user_id,
            realm_id,
        };
        let mut state = AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id });
        let ensure = |node_id, kind| AdminDocumentOperation::ConfigNodeEnsured { node_id, kind };
        let device = ensure(node(2), RealmNodeKind::User { owner: user_id });
        state
            .apply_operation(&actor, device, Ulid::from_parts(1_000, 1))
            .unwrap();
        let server = ensure(node(3), RealmNodeKind::Server);
        state
            .apply_operation(&actor, server, Ulid::from_parts(1_000, 2))
            .unwrap();
        let removed = AdminDocumentOperation::ConfigNodeRemoved {
            node_id: node(2),
            cutoffs: Vec::new(),
        };
        state
            .apply_operation(&actor, removed, Ulid::from_parts(REMOVED_AT, 3))
            .unwrap();
        let (_, _, value) = reducer_state_entry(&state).unwrap();
        IoResult::Values(vec![Some(value)])
    }

    fn answer<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    /// A secret minted at `minted_ms` that `mode` binds, in `state`.
    fn secret(
        seed: u8,
        minted_ms: u64,
        mode: OnboardingMode,
        state: OnboardingSecretState,
    ) -> OnboardingSecretEntry {
        let record = OnboardingSecretRecord {
            enrollment_id: Ulid::from_parts(minted_ms, u128::from(seed)),
            secret_hash: String::new(),
            mode,
            purpose: OnboardingPurpose::NodeEnrollment,
            expires_at: 9,
            claimed_node_id: None,
        };
        OnboardingSecretEntry { record, state }
    }

    fn finalizing(node_id: NodeId) -> OnboardingSecretState {
        let node_id = node_id.to_string();
        OnboardingSecretState::Finalizing { node_id }
    }

    fn consumed(node_id: NodeId) -> OnboardingSecretState {
        let node_id = node_id.to_string();
        OnboardingSecretState::Consumed { node_id }
    }

    /// The retirement of the secret of `seed` minted at `minted_ms` that `node_id` claimed.
    fn retirement(seed: u8, minted_ms: u64, node_id: NodeId) -> IoCall {
        let enrollment_id = Ulid::from_parts(minted_ms, u128::from(seed));
        let claim = RetireClaim {
            enrollment_id,
            node_id: node_id.to_string(),
            deleting: false,
        };
        IoCall::retry(claim, &enrollment_id.to_bytes())
    }

    /// The record and state rows of `entry` as one read answers them.
    fn rows(entry: &OnboardingSecretEntry) -> IoResult {
        let record = postcard::to_allocvec(&entry.record).unwrap();
        let enrollment_id = entry.record.enrollment_id;
        let (_, _, state) = secret_state_entry(enrollment_id, entry.state.clone()).unwrap();
        IoResult::Values(vec![Some(ByteView::from(record)), Some(state)])
    }

    #[test]
    fn retires_removed_claims() {
        // The removed device's secrets minted before its removal go in every claimed state. A
        // member's claim, unused and administrator secrets and a later secret stay.
        let device = node(2);
        let mut operation = RetireRemovedOperation::new(realm());
        let first = IoCall::child(ListSecretsOperation::new(None));
        assert_eq!(operation.first(), Ok(Next::Call(first)));
        let after = ByteView::from(vec![7u8]);
        let page = SecretPage {
            entries: vec![
                secret(10, 1_000, owner(), finalizing(device)),
                secret(
                    11,
                    1_000,
                    OnboardingMode::Server,
                    OnboardingSecretState::Available,
                ),
                secret(12, 1_000, owner(), consumed(node(3))),
            ],
            next: Some(after.clone()),
        };
        let target = AdminDocumentTarget::RealmConfig { realm_id: realm() };
        let read = IoCall::Read(vec![(DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target))]);
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Call(read)));
        let turn = operation.next(removal_row());
        assert_eq!(turn, Ok(Next::Call(retirement(10, 1_000, device))));
        let second = IoCall::child(ListSecretsOperation::new(Some(after)));
        let turn = operation.next(answer(Ok::<_, RetireRemovedError>(true)));
        assert_eq!(turn, Ok(Next::Call(second)));

        let reserved = OnboardingSecretState::Reserved {
            node_id: device.to_string(),
            expires_at: 0,
        };
        let page = SecretPage {
            entries: vec![
                secret(13, 2_000, owner(), consumed(device)),
                secret(14, 9_000, owner(), finalizing(device)),
                secret(15, 2_000, owner(), OnboardingSecretState::Available),
                secret(16, 2_000, OnboardingMode::Management, consumed(node(3))),
                secret(17, 2_000, owner(), reserved),
            ],
            next: None,
        };
        let turn = operation.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Call(retirement(13, 2_000, device))));
        let turn = operation.next(answer(Ok::<_, RetireRemovedError>(true)));
        assert_eq!(turn, Ok(Next::Call(retirement(17, 2_000, device))));
        // A secret that went since the scan counts as not retired.
        let turn = operation.next(answer(Ok::<_, RetireRemovedError>(false)));
        assert_eq!(turn, Ok(Next::Done(2)));
    }

    #[test]
    fn claim_deletes_rows() {
        // One write transaction reads the secret and deletes exactly its record, state and expiry
        // rows while the removed node still holds it.
        let entry = secret(10, 1_000, owner(), finalizing(node(2)));
        let enrollment_id = entry.record.enrollment_id;
        let mut claim = RetireClaim {
            enrollment_id,
            node_id: node(2).to_string(),
            deleting: false,
        };
        assert_eq!(claim.transaction(), TransactionMode::Write);
        assert_eq!(claim.first(), Ok(Next::Call(secret_reads(enrollment_id))));
        let expiry = secret_expiry_key(entry.record.expires_at, enrollment_id);
        let deletes = IoCall::Delete(vec![
            (ONBOARDING_KEYSPACE, secret_record_key(enrollment_id)),
            (ONBOARDING_KEYSPACE, secret_state_key(enrollment_id)),
            (ONBOARDING_KEYSPACE, expiry),
        ]);
        assert_eq!(claim.next(rows(&entry)), Ok(Next::Call(deletes)));
        assert_eq!(claim.next(IoResult::Done), Ok(Next::Done(true)));
    }

    #[test]
    fn nothing_without_secrets() {
        // A node without secrets, or with unused ones only, never reads the reducer state, and a
        // realm without one has removed nothing.
        let mut empty = RetireRemovedOperation::new(realm());
        empty.first().unwrap();
        let page = SecretPage {
            entries: Vec::new(),
            next: None,
        };
        let turn = empty.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Done(0)));
        let mut unused = RetireRemovedOperation::new(realm());
        unused.first().unwrap();
        let available = OnboardingSecretState::Available;
        let page = SecretPage {
            entries: vec![secret(11, 1_000, owner(), available)],
            next: None,
        };
        let turn = unused.next(answer(Ok::<_, ListSecretsError>(page)));
        assert_eq!(turn, Ok(Next::Done(0)));
        let mut stateless = RetireRemovedOperation::new(realm());
        stateless.first().unwrap();
        let page = SecretPage {
            entries: vec![secret(10, 1_000, owner(), finalizing(node(2)))],
            next: None,
        };
        stateless
            .next(answer(Ok::<_, ListSecretsError>(page)))
            .unwrap();
        let turn = stateless.next(IoResult::Values(vec![None]));
        assert_eq!(turn, Ok(Next::Done(0)));
    }

    #[test]
    fn retirement_is_idempotent() {
        // A secret the removal transaction already deleted and one another node claimed since are
        // kept without an error, and a rerun after the retirements deletes nothing.
        let entry = secret(10, 1_000, owner(), finalizing(node(2)));
        let claim = RetireClaim {
            enrollment_id: entry.record.enrollment_id,
            node_id: node(2).to_string(),
            deleting: false,
        };
        let mut gone = claim.clone();
        gone.first().unwrap();
        let turn = gone.next(IoResult::Values(vec![None, None]));
        assert_eq!(turn, Ok(Next::Done(false)));
        let mut taken = claim;
        taken.first().unwrap();
        let other = secret(10, 1_000, owner(), finalizing(node(4)));
        assert_eq!(taken.next(rows(&other)), Ok(Next::Done(false)));

        let mut rerun = RetireRemovedOperation::new(realm());
        rerun.first().unwrap();
        let page = SecretPage {
            entries: vec![secret(12, 1_000, owner(), consumed(node(3)))],
            next: None,
        };
        rerun.next(answer(Ok::<_, ListSecretsError>(page))).unwrap();
        assert_eq!(rerun.next(removal_row()), Ok(Next::Done(0)));
    }

    #[test]
    fn unfit_answers_refused() {
        // Each stage takes only its own answer, the state of another realm is refused, and a
        // failed retirement ends the run with its cause.
        let mut early = RetireRemovedOperation::new(realm());
        early.first().unwrap();
        let refused = early.next(IoResult::Done);
        assert!(matches!(refused, Err(RetireRemovedError::StorageError(_))));
        let page = SecretPage {
            entries: vec![secret(10, 1_000, owner(), finalizing(node(2)))],
            next: None,
        };
        let mut other = RetireRemovedOperation::new(RealmId::from_bytes([9; 32]));
        other.first().unwrap();
        let turn = other.next(answer(Ok::<_, ListSecretsError>(page.clone())));
        assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
        let mismatch = RetireRemovedError::AdminDocument(AdminDocumentError::TargetMismatch);
        assert_eq!(other.next(removal_row()), Err(mismatch));

        let mut failed = RetireRemovedOperation::new(realm());
        failed.first().unwrap();
        failed
            .next(answer(Ok::<_, ListSecretsError>(page)))
            .unwrap();
        failed.next(removal_row()).unwrap();
        let broken = || RetireRemovedError::StorageError(StorageError::TransactionConflict);
        let turn = failed.next(answer(Err::<bool, _>(broken())));
        assert_eq!(turn, Err(broken()));
    }
}
