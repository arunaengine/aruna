//! Updates a user's fields and attributes and publishes the change for sync.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget, KnownClocks,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision, DocumentTarget,
};
use aruna_core::errors::{AuthorizationError, ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    DOCUMENT_STATE_KEYSPACE, FEDERATION_KEYSPACE, REALM_CONFIG_KEYSPACE, SUBJECT_CLAIMS_KEYSPACE,
    SUBJECT_INDEX_KEYSPACE, SYNC_REVISION_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::overlay::hold_account_status;
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::storage_entries::{
    conflict_write_entries, reducer_state_entry, reducer_state_key, stale_conflict_deletes,
    sync_revision_entry, sync_revision_key,
};
use aruna_core::storage_entries::{subject_index_key, subject_index_value};
use aruna_core::structs::identity::admin_audit::AdminAuditRecord;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, Key, KeySpace, Value};
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{
    UserAttributeError, counted_attributes, is_reserved_attribute, validate_attribute_count,
    validate_attribute_key, validate_attribute_value,
};
use byteview::ByteView;
use std::collections::{BTreeSet, HashMap, HashSet};
use thiserror::Error;
use ulid::Ulid;

use crate::auth::check_permissions::{CheckPermissionsConfig, CheckPermissionsOperation};
use crate::auth::checked_write::CheckedWrite;
use crate::auth::epoch_due::DueMarks;
use crate::auth::known_clocks::{clock_reads, group_read, known_clocks, with_group};
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use crate::users::merge::{Coordinator, coordinator};
use aruna_core::placement::fence::WriteFence;
use aruna_core::placement::target_placement_ref;
use aruna_core::plugin_installs::InstallGuard;

const MAX_USER_LEN: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateUserInput {
    pub actor: Actor,
    pub auth_context: AuthContext,
    pub self_realm_id: RealmId,
    pub user_id: String,
    pub name: Option<String>,
    pub set_attributes: HashMap<String, String>,
    pub remove_attributes: Vec<String>,
    /// Set by operations that authorized the change themselves; only they may touch reserved keys.
    pub system: bool,
    /// Links or unlinks a login of another realm, with its ownership claims in the same commit.
    pub alias: Option<AliasChange>,
    /// Attaches a new sign-in subject key with its index entry; only system callers do.
    pub subject: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AliasChange {
    /// Links a login confirmed for its session issued at `issued_at`; every transaction attempt
    /// rechecks the account, the realm's admission and cutoffs at `now`.
    Add {
        alias: UserId,
        issued_at: u64,
        now: u64,
    },
    Remove(UserId),
}

impl AliasChange {
    fn alias(&self) -> UserId {
        match self {
            Self::Add { alias, .. } | Self::Remove(alias) => *alias,
        }
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum UpdateUserError {
    #[error("the plugin install changed meanwhile; this change is stale")]
    Superseded,
    #[error("Unauthorized")]
    Unauthorized,
    #[error("User not found")]
    UserNotFound,
    #[error("stored user id does not match requested user id")]
    UserIdMismatch,
    #[error("user name must be non-empty and at most {MAX_USER_LEN} bytes")]
    InvalidUserName,
    #[error("invalid user attribute key: {0}")]
    InvalidAttributeKey(String),
    #[error("invalid user attribute value for key: {0}")]
    InvalidAttributeValue(String),
    #[error("too many user attributes")]
    TooManyAttributes,
    #[error("the linked login is not a login of another realm")]
    InvalidAlias,
    #[error("the login is already linked to another account")]
    AliasClaimed,
    #[error("the account already links a login of that realm")]
    AliasRealmTaken,
    #[error("the account has no such linked login")]
    AliasMissing,
    #[error("the account is inactive or a service account")]
    AliasInactive,
    #[error("the login's realm is no longer admitted")]
    AliasNotAdmitted,
    #[error("the login was cut off after it was confirmed")]
    AliasCutOff,
    #[error("the sign-in already belongs to another account")]
    SubjectClaimed,
    #[error("this node does not run account merges")]
    NotCoordinator,
    #[error(transparent)]
    AuthorizationError(#[from] AuthorizationError),
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("topic announcement failed: {0}")]
    TopicAnnouncement(String),
    #[error("the user's bucket cut over to a new holder set; retry the update")]
    PlacementFenced,
    #[error("unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
    #[error("update user did not finish")]
    NotFinished,
}

impl From<UserAttributeError> for UpdateUserError {
    fn from(error: UserAttributeError) -> Self {
        match error {
            UserAttributeError::InvalidKey(key) => Self::InvalidAttributeKey(key),
            UserAttributeError::InvalidValue(key) => Self::InvalidAttributeValue(key),
            UserAttributeError::TooManyAttributes => Self::TooManyAttributes,
        }
    }
}

impl From<IoError> for UpdateUserError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "UpdateUser".to_string(),
                expected,
                got,
            },
            IoError::Aborted | IoError::Hung { .. } | IoError::Unfinished | IoError::Codec(_) => {
                Self::NotFinished
            }
        }
    }
}

/// The updated user, and whether admin events reached the outbox.
pub type UserWritten = (User, bool);

/// Checks the caller unless it updates itself or the change is a system one, writes the user in
/// one write transaction, then wakes the outbox drain or announces the user document.
#[derive(Debug, PartialEq)]
pub struct UpdateUserOperation {
    input: UpdateUserInput,
    audit: Option<AdminAuditRecord>,
    guard: Option<InstallGuard>,
    /// The right the write checks once more in its own transaction.
    check: Option<CheckPermissionsConfig>,
    step: Step,
    user: Option<User>,
}

/// What the update waits for.
#[derive(Debug, PartialEq)]
enum Step {
    Check,
    Write,
    Announce,
}

impl Operation for UpdateUserOperation {
    type Output = User;
    type Error = UpdateUserError;

    fn first(&mut self) -> Result<Next<User>, UpdateUserError> {
        let target = self.target()?;
        if self.input.system {
            return self.write();
        }
        if self.input.auth_context.user_id == target {
            if self.input.auth_context.path_restrictions.is_some() {
                return Err(UpdateUserError::Unauthorized);
            }
            return self.write();
        }
        let check = CheckPermissionsConfig {
            auth_context: self.input.auth_context.clone(),
            path: format!("/{}/admin/u/{}", self.input.self_realm_id, target),
            required_permission: Permission::WRITE,
        };
        self.check = Some(check.clone());
        Ok(Next::Call(IoCall::child(CheckPermissionsOperation::new(
            check,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<User>, UpdateUserError> {
        match self.step {
            Step::Check => {
                if !result.child::<bool, AuthorizationError>()?? {
                    return Err(UpdateUserError::Unauthorized);
                }
                self.write()
            }
            Step::Write => self.written(result),
            Step::Announce => {
                let outcome = crate::realm::announced(result).map_err(|got| {
                    UpdateUserError::UnexpectedEvent {
                        state: "AnnounceUser".to_string(),
                        expected: "Event::SubOperation(SubOperationEvent::DocumentSyncResult)",
                        got,
                    }
                })?;
                outcome.map_err(UpdateUserError::TopicAnnouncement)?;
                self.user
                    .take()
                    .map(Next::Done)
                    .ok_or(UpdateUserError::NotFinished)
            }
        }
    }
}

impl UpdateUserOperation {
    pub fn new(input: UpdateUserInput) -> Self {
        Self {
            input,
            audit: None,
            guard: None,
            check: None,
            step: Step::Check,
            user: None,
        }
    }

    /// Changes the user only while the install record is still at the guard's revision.
    pub fn guarded(mut self, guard: Option<InstallGuard>) -> Self {
        self.guard = guard;
        self
    }

    /// Writes only while `check` still allows it, for a caller that checked the right itself.
    pub fn checked(mut self, check: Option<CheckPermissionsConfig>) -> Self {
        self.check = check;
        self
    }

    /// Commits the audit rows of `record` in the same transaction as the user change.
    pub fn audited(mut self, record: AdminAuditRecord) -> Self {
        self.audit = Some(record);
        self
    }

    fn target(&self) -> Result<UserId, UpdateUserError> {
        let target_user_id = UserId::from_string(&self.input.user_id)?;
        if target_user_id.realm_id != self.input.self_realm_id
            || self.input.auth_context.realm_id != self.input.self_realm_id
            || self.input.actor.realm_id != self.input.self_realm_id
            || self.input.actor.user_id != self.input.auth_context.user_id
        {
            return Err(UpdateUserError::Unauthorized);
        }
        Ok(target_user_id)
    }

    fn write(&mut self) -> Result<Next<User>, UpdateUserError> {
        let target = self.target()?;
        let mut write = UserWrite::new(self.input.clone(), target);
        write.audit = self.audit.clone();
        write.guard = self.guard;
        self.step = Step::Write;
        let write = CheckedWrite::new(self.check.clone(), write);
        Ok(Next::Call(IoCall::child(write)))
    }

    fn written(&mut self, result: IoResult) -> Result<Next<User>, UpdateUserError> {
        let written = result.child::<Option<UserWritten>, UpdateUserError>()??;
        let (user, outbox) = written.ok_or(UpdateUserError::Unauthorized)?;
        if outbox {
            // A failed drain timer leaves the durable outbox retryable.
            let calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
            return Ok(Next::Then {
                output: user,
                calls,
            });
        }
        let document = DocumentTarget::User {
            user_id: user.user_id,
        };
        let announce = crate::realm::announce_call(&self.input.actor, document);
        let announce = announce.ok_or(UpdateUserError::NotFinished)?;
        self.user = Some(user);
        self.step = Step::Announce;
        Ok(Next::Call(announce))
    }
}

/// Reads the user, its admin state, sync revision, realm config and claims, writes the change,
/// takes the bucket fence, and marks key epochs due for a deactivation, in one write transaction.
#[derive(Debug, PartialEq)]
pub struct UserWrite {
    input: UpdateUserInput,
    target_user_id: UserId,
    audit: Option<AdminAuditRecord>,
    guard: Option<InstallGuard>,
    stage: Stage,
    /// Bucket the user's rows publish onto, read inside the write transaction.
    fence: WriteFence,
    deactivating: bool,
    written: Option<UserWritten>,
    deletes: Vec<(KeySpace, Key)>,
    marks: DueMarks,
    now_ms: u64,
    ids: IdMint,
}

/// What the user transaction waits for.
#[derive(Debug, PartialEq)]
enum Stage {
    Read,
    /// The state of the group that owns the service account, beside the rows read before.
    Group(Vec<Option<Value>>, GroupId),
    Write,
    Delete,
    Fence,
    Marks,
}

impl Operation for UserWrite {
    type Output = UserWritten;
    type Error = UpdateUserError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        self.marks.stamp(now_ms);
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<UserWritten>, UpdateUserError> {
        self.reads()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<UserWritten>, UpdateUserError> {
        match self.stage {
            Stage::Read => {
                let IoResult::Values(values) = result else {
                    return Err(UpdateUserError::NotFinished);
                };
                let user = values.first().cloned().flatten();
                let user = user.map(|user| User::from_bytes(&user)).transpose()?;
                if let Some(group_id) = user.as_ref().and_then(User::service_group) {
                    self.stage = Stage::Group(values, group_id);
                    return Ok(Next::Call(IoCall::Read(vec![group_read(group_id)])));
                }
                self.change_user(values, None)
            }
            Stage::Group(ref mut values, group_id) => {
                let values = std::mem::take(values);
                let [group] = aruna_core::rows::values::<1>(result)?;
                self.change_user(values, Some((group_id, group)))
            }
            Stage::Write if !self.deletes.is_empty() => {
                result.done()?;
                self.stage = Stage::Delete;
                Ok(Next::Call(IoCall::Delete(std::mem::take(
                    &mut self.deletes,
                ))))
            }
            Stage::Write | Stage::Delete => {
                result.done()?;
                self.after_writes()
            }
            Stage::Fence => {
                let IoResult::Values(values) = result else {
                    return Err(UpdateUserError::NotFinished);
                };
                let keys = self.fence.reads().into_iter().map(|(_, key)| key);
                let rows: Vec<_> = keys.zip(values).collect();
                if !self.fence.admits(&rows) {
                    return Err(UpdateUserError::PlacementFenced);
                }
                self.after_fence()
            }
            Stage::Marks => match self.marks.next(result, true) {
                Ok(Some(call)) => Ok(Next::Call(call)),
                Ok(None) => self.finish(),
                Err(error) => Err(StorageError::WriteError(error.to_string()).into()),
            },
        }
    }
}

impl UserWrite {
    pub fn new(input: UpdateUserInput, target_user_id: UserId) -> Self {
        Self {
            input,
            target_user_id,
            audit: None,
            guard: None,
            stage: Stage::Read,
            fence: Default::default(),
            deactivating: false,
            written: None,
            deletes: Vec::new(),
            marks: DueMarks::new(None, 0),
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn reads(&self) -> Result<Next<UserWritten>, UpdateUserError> {
        let target_user_id = self.target_user_id;
        let admin_target = AdminDocumentTarget::User {
            user_id: target_user_id,
        };
        let document_target = DocumentTarget::User {
            user_id: target_user_id,
        };
        let [nodes, rights] = clock_reads(self.input.actor.realm_id);
        Ok(Next::Call(IoCall::Read(
            vec![
                (USER_KEYSPACE, ByteView::from(target_user_id.to_bytes())),
                (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&admin_target)),
                (SYNC_REVISION_KEYSPACE, sync_revision_key(&document_target)),
                (
                    REALM_CONFIG_KEYSPACE,
                    ByteView::from(*self.input.actor.realm_id.as_bytes()),
                ),
                nodes,
                rights,
            ]
            .into_iter()
            .chain(self.input.alias.map(|change| {
                let key = aruna_core::link::alias_claims_key(&change.alias());
                (FEDERATION_KEYSPACE, ByteView::from(key))
            }))
            .chain(self.input.subject.iter().flat_map(|subject| {
                let key = subject_index_key(subject);
                let realm_id = self.input.actor.realm_id;
                let config = AdminDocumentTarget::RealmConfig { realm_id };
                [
                    (SUBJECT_CLAIMS_KEYSPACE, key.clone()),
                    (SUBJECT_INDEX_KEYSPACE, key),
                    (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&config)),
                ]
            }))
            .collect(),
        )))
    }

    /// Writes the change from the rows of [`Self::reads`] and the state of the owning group.
    fn change_user(
        &mut self,
        values: Vec<Option<Value>>,
        group: Option<(GroupId, Option<Value>)>,
    ) -> Result<Next<UserWritten>, UpdateUserError> {
        let mut values = values.into_iter();
        let mut take = || values.next().flatten();
        let (user, reducer, revision, config) = (take(), take(), take(), take());
        let known = known_clocks(take(), take())?;
        let known = match group {
            Some((group_id, group)) => with_group(known, group_id, group)?,
            None => known,
        };
        let extra: Vec<_> = values.collect();
        self.emit_write_user([user, reducer, revision, config], &extra, &known)
    }

    fn emit_write_user(
        &mut self,
        [
            user_value,
            reducer_state_value,
            revision_value,
            realm_config_value,
        ]: [Option<ByteView>; 4],
        extra: &[Option<ByteView>],
        known: &KnownClocks,
    ) -> Result<Next<UserWritten>, UpdateUserError> {
        let (alias_rows, subject_rows) = extra.split_at(usize::from(self.input.alias.is_some()));
        let claims_value = alias_rows.first().cloned().flatten();
        let current = user_value.ok_or(UpdateUserError::UserNotFound)?;
        let mut user = User::from_bytes(&current)?;
        if user.user_id != self.target_user_id {
            return Err(UpdateUserError::UserIdMismatch);
        }

        let realm_config = realm_config_value
            .as_deref()
            .map(RealmConfigDocument::from_bytes)
            .transpose()?;
        if (self.guard).is_some_and(|guard| !guard.admits(realm_config.as_ref())) {
            return Err(UpdateUserError::Superseded);
        }
        let repairs = matches!(self.guard, Some(InstallGuard::Repair { .. }));
        if repairs && user.is_deactivated() && !user.stopped_by_install() {
            return Err(UpdateUserError::Superseded);
        }
        if let Some(AliasChange::Add {
            alias,
            issued_at,
            now,
        }) = self.input.alias
        {
            check_link(&user, realm_config.as_ref(), &alias, issued_at, now)?;
        }
        let was_deactivated = user.is_deactivated();
        apply_updates(&mut user, &self.input)?;
        let claims = self
            .input
            .alias
            .map(|change| apply_alias(&mut user, change, claims_value.as_deref()))
            .transpose()?;
        let admin_target = AdminDocumentTarget::User {
            user_id: user.user_id,
        };
        let previous_reducer_state = reducer_state_value
            .as_ref()
            .map(|value| {
                aruna_core::reducer::decode_reducer_state(value.as_ref())
                    .map_err(ConversionError::from)
            })
            .transpose()?;
        if previous_reducer_state
            .as_ref()
            .is_some_and(|state| state.target != admin_target)
        {
            return Err(AdminDocumentError::TargetMismatch.into());
        }
        let mut reducer_state = previous_reducer_state
            .clone()
            .unwrap_or_else(|| AdminDocumentState::new(admin_target));
        let mut admin_events =
            apply_reducer_updates(&mut reducer_state, &self.input, &mut self.ids, self.now_ms)?;
        hold_account_status(&mut user, &reducer_state);
        // An active user turning inactive ends READ; a repeat leaves the status unchanged.
        self.deactivating = !was_deactivated && user.is_deactivated();
        let subject_claims = match self.input.subject.as_ref() {
            Some(_) if !self.input.system => return Err(UpdateUserError::Unauthorized),
            Some(subject) => {
                let (rows, coordinator_row) = subject_rows.split_at(subject_rows.len().min(2));
                let state = (coordinator_row.first().and_then(|value| value.as_deref()))
                    .map(|bytes| {
                        aruna_core::reducer::decode_reducer_state(bytes)
                            .map_err(ConversionError::from)
                    })
                    .transpose()?;
                // Like a merge, an attach commits only on the pinned coordinator, so the two
                // never commit on two nodes at once.
                let pinned = Coordinator::Pinned(self.input.actor.node_id);
                if realm_config
                    .as_ref()
                    .map(|config| coordinator(config, state.as_ref()))
                    != Some(pinned)
                {
                    return Err(UpdateUserError::NotCoordinator);
                }
                attach_subject(&mut user, subject, rows)?
            }
            None => None,
        };
        if let (Some(subject), Some(_)) = (self.input.subject.as_ref(), subject_claims.as_ref()) {
            admin_events.push(reducer_state.apply_operation(
                &self.input.actor,
                AdminDocumentOperation::SubjectIdAdded {
                    subject_id: subject.clone(),
                },
                self.ids.mint_event(self.now_ms),
            )?);
        }
        let previous_document_revision = revision_value
            .as_ref()
            .map(|value| {
                postcard::from_bytes::<DocumentChange>(value.as_ref())
                    .map_err(ConversionError::from)
            })
            .transpose()?;
        let document_target = DocumentTarget::User {
            user_id: user.user_id,
        };
        let placement = realm_config
            .as_ref()
            .map(|config| target_placement_ref(config, &document_target, Default::default()))
            .unwrap_or(PlacementRef::NIL);
        let realm_id = self.input.actor.realm_id;
        if let Some(config) = realm_config.as_ref() {
            self.fence.add(realm_id, config, [placement]);
        }
        let generation = self.fence.generation(&realm_id, &placement);
        let event_id = self.ids.mint(self.now_ms);
        let document_revision = local_sync_change(
            previous_document_revision.as_ref(),
            &self.input.actor,
            placement,
            self.now_ms,
            event_id,
        );

        let bytes = user.reconcile_bytes(Some(&current), &self.input.actor)?;
        let mut stale_conflict_deletes =
            stale_conflict_deletes(previous_reducer_state.as_ref(), Some(&reducer_state));
        let mut writes = vec![
            (
                USER_KEYSPACE,
                ByteView::from(user.user_id.to_bytes()),
                ByteView::from(bytes),
            ),
            reducer_state_entry(&reducer_state)?,
        ];
        writes.push(sync_revision_entry(&document_target, &document_revision)?);
        for event in &admin_events {
            let record = new_identified_record(
                event.event_id,
                self.input.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::known_admin(event.clone(), known),
                placement,
                false,
            )
            .fenced_at(generation);
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(conflict_write_entries(&reducer_state)?);
        if let (Some(subject), Some(claims)) = (self.input.subject.as_ref(), subject_claims) {
            let key = subject_index_key(subject);
            let value = postcard::to_allocvec(&claims).map_err(ConversionError::from)?;
            writes.push((SUBJECT_CLAIMS_KEYSPACE, key.clone(), value.into()));
            writes.push((
                SUBJECT_INDEX_KEYSPACE,
                key,
                subject_index_value(user.user_id),
            ));
        }
        if let (Some(change), Some(claims)) = (self.input.alias, claims) {
            let key = ByteView::from(aruna_core::link::alias_claims_key(&change.alias()));
            if claims.is_empty() {
                stale_conflict_deletes.push((FEDERATION_KEYSPACE, key));
            } else {
                let value = postcard::to_allocvec(&claims).map_err(ConversionError::from)?;
                writes.push((FEDERATION_KEYSPACE, key, ByteView::from(value)));
            }
        }
        if let Some(audit) = &self.audit {
            writes.extend(audit.entries()?);
        }

        self.written = Some((user, !admin_events.is_empty()));
        self.deletes = stale_conflict_deletes;
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// Takes the bucket's fence inside the transaction before committing, so a departing
    /// holder's close rejects or conflicts this write.
    fn after_writes(&mut self) -> Result<Next<UserWritten>, UpdateUserError> {
        if self.fence.is_empty() {
            return self.after_fence();
        }
        self.stage = Stage::Fence;
        Ok(Next::Call(IoCall::Read(self.fence.reads())))
    }

    fn after_fence(&mut self) -> Result<Next<UserWritten>, UpdateUserError> {
        if self.deactivating {
            self.stage = Stage::Marks;
            return Ok(Next::Call(self.marks.first()));
        }
        self.finish()
    }

    fn finish(&mut self) -> Result<Next<UserWritten>, UpdateUserError> {
        self.written
            .take()
            .map(Next::Done)
            .ok_or(UpdateUserError::NotFinished)
    }
}

pub fn local_sync_change(
    previous_change: Option<&DocumentChange>,
    actor: &Actor,
    placement: PlacementRef,
    updated_at_ms: u64,
    event_id: Ulid,
) -> DocumentChange {
    let minimum_generation = previous_change
        .map(|change| change.current.generation.saturating_add(1))
        .unwrap_or_default();
    DocumentChange {
        base: previous_change.map(|change| change.current),
        current: DocumentSyncRevision {
            generation: updated_at_ms.max(minimum_generation),
            event_id,
            actor: actor.node_id,
            updated_at_ms,
        },
        kind: DocumentChangeKind::Upsert,
        placement,
    }
}

fn apply_reducer_updates(
    state: &mut AdminDocumentState,
    input: &UpdateUserInput,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<Vec<AdminDocumentEvent>, AdminDocumentError> {
    let mut events = Vec::new();
    for operation in admin_document_operations(input) {
        events.push(state.apply_operation(&input.actor, operation, ids.mint_event(now_ms))?);
    }

    Ok(events)
}

fn admin_document_operations(input: &UpdateUserInput) -> Vec<AdminDocumentOperation> {
    let mut operations = Vec::new();

    if let Some(name) = input.name.as_ref() {
        operations.push(AdminDocumentOperation::UserNameSet {
            name: name.trim().to_string(),
        });
    }

    let mut remove_keys = input.remove_attributes.clone();
    remove_keys.sort();
    remove_keys.dedup();
    for key in remove_keys {
        if !input.set_attributes.contains_key(&key) {
            operations.push(AdminDocumentOperation::UserAttributeRemoved { key });
        }
    }

    let mut set_attributes: Vec<_> = input.set_attributes.iter().collect();
    set_attributes.sort_by_key(|(left, _)| *left);
    for (key, value) in set_attributes {
        operations.push(AdminDocumentOperation::UserAttributeSet {
            key: key.clone(),
            value: value.clone(),
        });
    }

    match input.alias {
        Some(AliasChange::Add { alias, .. }) => {
            operations.push(AdminDocumentOperation::UserAliasAdded { alias });
        }
        Some(AliasChange::Remove(alias)) => {
            operations.push(AdminDocumentOperation::UserAliasRemoved { alias });
        }
        None => {}
    }

    operations
}

/// Refuses a link when the account turned inactive, the login's realm is no longer admitted,
/// or the login was cut off after the confirmed session.
fn check_link(
    user: &User,
    config: Option<&RealmConfigDocument>,
    alias: &UserId,
    issued_at: u64,
    now: u64,
) -> Result<(), UpdateUserError> {
    if user.is_deactivated() || user.service_group().is_some() {
        return Err(UpdateUserError::AliasInactive);
    }
    let admitted = config
        .and_then(|config| config.federation.as_ref())
        .is_some_and(|settings| settings.accepted_realms.admits(&alias.realm_id));
    if !admitted {
        return Err(UpdateUserError::AliasNotAdmitted);
    }
    if config
        .and_then(|config| config.user_cutoff(alias, now))
        .is_some_and(|cutoff| issued_at < cutoff)
    {
        return Err(UpdateUserError::AliasCutOff);
    }
    Ok(())
}

/// Applies a link or unlink to the account and returns the login's new ownership claims. A
/// login another account claims, or a second login of the same realm, is refused.
fn apply_alias(
    user: &mut User,
    change: AliasChange,
    claims: Option<&[u8]>,
) -> Result<BTreeSet<UserId>, UpdateUserError> {
    let alias = change.alias();
    if alias.realm_id == user.user_id.realm_id || alias.is_nil() {
        return Err(UpdateUserError::InvalidAlias);
    }
    let mut claims = claims
        .map(postcard::from_bytes::<BTreeSet<UserId>>)
        .transpose()
        .map_err(ConversionError::from)?
        .unwrap_or_default();
    match change {
        AliasChange::Add { .. } => {
            if claims.iter().any(|owner| *owner != user.user_id) {
                return Err(UpdateUserError::AliasClaimed);
            }
            let same_realm = user
                .alias_user_ids
                .iter()
                .any(|linked| *linked != alias && linked.realm_id == alias.realm_id);
            if same_realm {
                return Err(UpdateUserError::AliasRealmTaken);
            }
            user.alias_user_ids.insert(alias);
            claims.insert(user.user_id);
        }
        AliasChange::Remove(_) => {
            if !user.alias_user_ids.remove(&alias) {
                return Err(UpdateUserError::AliasMissing);
            }
            claims.remove(&user.user_id);
        }
    }
    Ok(claims)
}

/// Adds `subject` to the account and returns its new claims, or `None` when it already belongs
/// to the account. A subject any other account claims is refused.
fn attach_subject(
    user: &mut User,
    subject: &str,
    rows: &[Option<ByteView>],
) -> Result<Option<BTreeSet<UserId>>, UpdateUserError> {
    let [claims, index] = rows else {
        return Err(UpdateUserError::SubjectClaimed);
    };
    let claims = match (claims, index) {
        (Some(bytes), _) => {
            postcard::from_bytes::<BTreeSet<UserId>>(bytes).map_err(ConversionError::from)?
        }
        (None, Some(bytes)) => BTreeSet::from([UserId::from_storage_key(bytes)?]),
        (None, None) => BTreeSet::new(),
    };
    // A repeat leaves the account unchanged, whatever stale claim another node's merge left.
    if user.subject_ids.iter().any(|known| known == subject) {
        return Ok(None);
    }
    if claims.iter().any(|owner| *owner != user.user_id) {
        return Err(UpdateUserError::SubjectClaimed);
    }
    user.subject_ids.push(subject.to_string());
    Ok(Some(BTreeSet::from([user.user_id])))
}

fn apply_updates(user: &mut User, input: &UpdateUserInput) -> Result<(), UpdateUserError> {
    if let Some(name) = input.name.as_ref() {
        let trimmed = name.trim();
        if trimmed.is_empty() || trimmed.len() > MAX_USER_LEN {
            return Err(UpdateUserError::InvalidUserName);
        }
        user.name = trimmed.to_string();
    }

    let reserved = input
        .remove_attributes
        .iter()
        .chain(input.set_attributes.keys())
        .find(|key| is_reserved_attribute(key));
    if let Some(key) = reserved
        && !input.system
    {
        return Err(UpdateUserError::InvalidAttributeKey(key.clone()));
    }
    let mut removals = HashSet::new();
    for key in &input.remove_attributes {
        validate_attribute_key(key)?;
        removals.insert(key.clone());
    }
    for key in removals {
        user.attributes.remove(&key);
    }

    for (key, value) in &input.set_attributes {
        validate_attribute_key(key)?;
        validate_attribute_value(key, value)?;
        user.attributes.insert(key.clone(), value.clone());
    }

    validate_attribute_count(counted_attributes(user.attributes.keys()))?;

    Ok(())
}

#[cfg(test)]
#[path = "update_user_tests.rs"]
mod pure_tests;
