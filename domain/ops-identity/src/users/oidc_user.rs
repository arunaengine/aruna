//! Resolves an OIDC login into a stored user and queues the user document for sync.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{
    AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget, KnownClocks,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision, DocumentTarget,
};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    REALM_CONFIG_KEYSPACE, SUBJECT_CLAIMS_KEYSPACE, SUBJECT_INDEX_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::rows::{PrefixPages, values};
use aruna_core::storage_entries::{reducer_state_entry, subject_index_writes, sync_revision_entry};
use aruna_core::structs::identity::auth::{Actor, oidc_subject_key};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{
    EMAIL_ATTRIBUTE, EMAIL_HASH_ATTRIBUTE, validate_attribute_value,
};
use byteview::ByteView;
use std::collections::BTreeSet;
use thiserror::Error;
use ulid::Ulid;

use crate::auth::known_clocks::{clock_reads, known_clocks};
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::placement::target_placement_ref;
#[derive(Clone, Debug, PartialEq)]
pub struct ResolveOidcInput {
    pub actor: Actor,
    pub issuer: String,
    pub subject_id: String,
    pub name: String,
    pub user_id: UserId,
    /// Hash of the email the issuer marked verified; only such an identity hears of a match.
    pub email_hash: Option<String>,
    /// Email address from OIDC claims, stored as the initial `email` attribute on creation.
    pub email: Option<String>,
    /// The person chose a new account although an existing one may be theirs.
    pub create_new: bool,
}

/// Users read per page while looking for an account a new identity may belong to.
const MATCH_PAGE: usize = 256;

#[derive(Debug, Error, PartialEq)]
pub enum ResolveOidcError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
    #[error("the user's bucket cut over to a new holder set; retry the registration")]
    PlacementFenced,
    #[error("registration did not finish")]
    NotFinished,
    #[error("an account with this email or name already exists")]
    MatchPending,
}

impl From<IoError> for ResolveOidcError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "ResolveOidc".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

type ResolveTurn = Result<Next<User>, ResolveOidcError>;

/// Resolves the login in one write transaction: a known subject returns its user, a new one
/// creates the user with its subject index and outbox rows.
#[derive(Debug, PartialEq)]
pub struct ResolveOidcOperation {
    input: ResolveOidcInput,
    realm_config: Option<RealmConfigDocument>,
    /// Bucket the user's rows publish onto, read inside the write transaction.
    fence: aruna_core::placement::fence::WriteFence,
    users: PrefixPages,
    stage: Stage,
    user: Option<User>,
    announce: bool,
    now_ms: u64,
    ids: IdMint,
}

#[derive(Debug, PartialEq)]
enum Stage {
    Subject,
    Existing,
    Scan,
    /// The rows a new user's events name their clocks from; a known login never reads them.
    Clocks,
    Write,
    Fence,
}

impl Operation for ResolveOidcOperation {
    type Output = User;
    type Error = ResolveOidcError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> ResolveTurn {
        let subject_key = ByteView::from(self.subject_key()?.into_bytes());
        Ok(Next::Call(IoCall::Read(vec![
            (SUBJECT_INDEX_KEYSPACE, subject_key),
            (
                REALM_CONFIG_KEYSPACE,
                ByteView::from(*self.input.actor.realm_id.as_bytes()),
            ),
        ])))
    }

    fn next(&mut self, result: IoResult) -> ResolveTurn {
        match self.stage {
            Stage::Subject => self.accept_subject(result),
            Stage::Scan => self.accept_users(result),
            Stage::Clocks => {
                let [nodes, rights] = values::<2>(result)?;
                self.create_user(&known_clocks(nodes, rights)?)
            }
            Stage::Existing => {
                let [value] = values::<1>(result)?;
                let value = value.ok_or_else(|| {
                    ConversionError::FromStrError("missing user value".to_string())
                })?;
                self.user = Some(User::from_bytes(&value)?);
                self.fence_or_finish()
            }
            Stage::Write => {
                result.done()?;
                self.fence_or_finish()
            }
            Stage::Fence => {
                let values = result.values()?;
                let keys = self.fence.reads().into_iter().map(|(_, key)| key);
                let rows: Vec<_> = keys.zip(values).collect();
                if !self.fence.admits(&rows) {
                    return Err(ResolveOidcError::PlacementFenced);
                }
                self.finish()
            }
        }
    }
}

impl ResolveOidcOperation {
    pub fn new(input: ResolveOidcInput) -> Self {
        let realm_id = input.actor.realm_id;
        Self {
            input,
            realm_config: None,
            fence: Default::default(),
            users: PrefixPages::new(USER_KEYSPACE, UserId::storage_prefix(realm_id), MATCH_PAGE),
            stage: Stage::Subject,
            user: None,
            announce: false,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn subject_key(&self) -> Result<String, ResolveOidcError> {
        Ok(oidc_subject_key(
            &self.input.issuer,
            &self.input.subject_id,
        )?)
    }

    fn accept_subject(&mut self, result: IoResult) -> ResolveTurn {
        let [subject, realm_config] = values::<2>(result)?;
        if let Some(bytes) = realm_config {
            self.realm_config = Some(RealmConfigDocument::from_bytes(&bytes)?);
        }
        match subject {
            Some(user_id) => {
                self.stage = Stage::Existing;
                Ok(Next::Call(IoCall::Read(vec![(USER_KEYSPACE, user_id)])))
            }
            None if self.input.email_hash.is_some() && !self.input.create_new => {
                self.stage = Stage::Scan;
                Ok(Next::Call(self.users.call()))
            }
            None => Ok(self.read_clocks()),
        }
    }

    /// Looks for an active account the new identity may belong to before creating one.
    fn accept_users(&mut self, result: IoResult) -> ResolveTurn {
        let email_hash = self.input.email_hash.clone().unwrap_or_default();
        for (_, value) in self.users.take(result)? {
            if may_match(&User::from_bytes(&value)?, &self.input.name, &email_hash) {
                return Err(ResolveOidcError::MatchPending);
            }
        }
        if self.users.done() {
            return Ok(self.read_clocks());
        }
        Ok(Next::Call(self.users.call()))
    }

    fn read_clocks(&mut self) -> Next<User> {
        self.stage = Stage::Clocks;
        let rows = clock_reads(self.input.actor.realm_id);
        Next::Call(IoCall::Read(rows.into()))
    }

    fn create_user(&mut self, known: &KnownClocks) -> ResolveTurn {
        let subject_id = self.subject_key()?;
        let mut attributes: std::collections::HashMap<String, String> = self
            .input
            .email_hash
            .iter()
            .map(|hash| (EMAIL_HASH_ATTRIBUTE.to_string(), hash.clone()))
            .collect();
        if let Some(email) = valid_email(self.input.email.as_deref()) {
            attributes.insert(EMAIL_ATTRIBUTE.to_string(), email);
        }
        let user = User {
            user_id: self.input.user_id,
            name: self.input.name.clone(),
            subject_ids: vec![subject_id.clone()],
            alias_user_ids: Default::default(),
            attributes,
        };
        let document_target = DocumentTarget::User {
            user_id: self.input.user_id,
        };
        let admin_target = AdminDocumentTarget::User {
            user_id: self.input.user_id,
        };
        let placement = self
            .realm_config
            .as_ref()
            .map(|config| target_placement_ref(config, &document_target, Default::default()))
            .unwrap_or(PlacementRef::NIL);
        let realm_id = self.input.actor.realm_id;
        if let Some(config) = self.realm_config.as_ref() {
            self.fence.add(realm_id, config, [placement]);
        }
        let generation = self.fence.generation(&realm_id, &placement);
        let event_id = self.ids.mint(self.now_ms);
        let document_revision =
            initial_sync_change(&self.input.actor, placement, self.now_ms, event_id);
        let mut reducer_state = AdminDocumentState::new(admin_target);
        let admin_events = seed_admin_events(
            &mut reducer_state,
            &self.input,
            subject_id,
            &mut self.ids,
            self.now_ms,
        )?;
        let mut writes = vec![
            (
                USER_KEYSPACE,
                ByteView::from(self.input.user_id.to_bytes()),
                ByteView::from(user.to_bytes(&self.input.actor)?),
            ),
            sync_revision_entry(&document_target, &document_revision)?,
            reducer_state_entry(&reducer_state)?,
        ];
        for event in &admin_events {
            let record = new_identified_record(
                event.event_id,
                self.input.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::known_admin(event.clone(), known),
                placement,
                true,
            )
            .fenced_at(generation);
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(subject_index_writes(&user));
        let claims = postcard::to_allocvec(&BTreeSet::from([user.user_id])).map_err(|error| {
            ResolveOidcError::ConversionError(ConversionError::FromStrError(error.to_string()))
        })?;
        writes.push((
            SUBJECT_CLAIMS_KEYSPACE,
            ByteView::from(self.subject_key()?.into_bytes()),
            ByteView::from(claims),
        ));
        self.user = Some(user);
        self.announce = true;
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    /// Takes the bucket's fence inside the transaction before committing, so a
    /// departing holder's close rejects or conflicts this write.
    fn fence_or_finish(&mut self) -> ResolveTurn {
        if self.fence.is_empty() {
            return self.finish();
        }
        self.stage = Stage::Fence;
        Ok(Next::Call(IoCall::Read(self.fence.reads())))
    }

    fn finish(&mut self) -> ResolveTurn {
        let user = self.user.take().ok_or(ResolveOidcError::NotFinished)?;
        if !self.announce {
            return Ok(Next::Done(user));
        }
        Ok(Next::Then {
            output: user,
            calls: vec![IoCall::Effect(Box::new(schedule_drain_effect()))],
        })
    }
}

/// Whether an active personal account may be the person behind a new identity: the same
/// verified email, or the same name where the directory shows it, so no private name is probed.
fn may_match(user: &User, name: &str, email_hash: &str) -> bool {
    if user.is_deactivated() || user.service_group().is_some() {
        return false;
    }
    user.public_name_is(&name.trim().to_lowercase())
        || user
            .attributes
            .get(EMAIL_HASH_ATTRIBUTE)
            .map(String::as_str)
            == Some(email_hash)
}

fn valid_email(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() || validate_attribute_value(EMAIL_ATTRIBUTE, trimmed).is_err() {
        return None;
    }
    Some(trimmed.to_owned())
}

fn seed_admin_events(
    state: &mut AdminDocumentState,
    input: &ResolveOidcInput,
    subject_id: String,
    ids: &mut IdMint,
    now_ms: u64,
) -> Result<Vec<AdminDocumentEvent>, AdminDocumentError> {
    let mut events = Vec::with_capacity(4);
    let email_hash = input
        .email_hash
        .iter()
        .map(|hash| AdminDocumentOperation::UserAttributeSet {
            key: EMAIL_HASH_ATTRIBUTE.to_string(),
            value: hash.clone(),
        });
    let email = valid_email(input.email.as_deref()).map(|address| {
        AdminDocumentOperation::UserAttributeSet {
            key: EMAIL_ATTRIBUTE.to_string(),
            value: address,
        }
    });
    for operation in [
        AdminDocumentOperation::UserNameSet {
            name: input.name.clone(),
        },
        AdminDocumentOperation::SubjectIdAdded { subject_id },
    ]
    .into_iter()
    .chain(email_hash)
    .chain(email)
    {
        let event = state.apply_operation(&input.actor, operation, ids.mint_event(now_ms))?;
        events.push(event);
    }

    Ok(events)
}

pub fn initial_sync_change(
    actor: &Actor,
    placement: PlacementRef,
    updated_at_ms: u64,
    event_id: Ulid,
) -> DocumentChange {
    DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: updated_at_ms,
            event_id,
            actor: actor.node_id,
            updated_at_ms,
        },
        kind: DocumentChangeKind::Upsert,
        placement,
    }
}

#[cfg(test)]
#[path = "oidc_user_tests.rs"]
mod tests;
