//! Creates a group with its default roles, its authorization document and its owner index.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::known_clocks::{clock_reads, known_clocks};
use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};
use aruna_core::admin_documents::{
    AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition, KnownClocks,
};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentOutboxEvent, DocumentTarget};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, GROUP_KEYSPACE, OWNER_INDEX_KEYSPACE, REALM_CONFIG_KEYSPACE,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::reducer::{AdminDocumentError, AdminDocumentState};
use aruna_core::rows::values;
use aruna_core::storage_entries::{conflict_write_entries, reducer_state_entry};
use aruna_core::structs::identity::auth::{Actor, Role};
use aruna_core::structs::identity::group::{
    Group, GroupAuthorizationDocument, owner_group_key, owner_group_prefix,
};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::dataset_location::DatasetLocation;
use aruna_core::types::{Key, Value};
use byteview::ByteView;
use thiserror::Error;
use tracing::trace;

use super::CONFLICT_RETRIES;
use crate::groups::update_group::{MAX_NAME_LEN, normalize_group_name};
use aruna_core::placement::target_placement_ref;

#[derive(Clone, Debug, PartialEq)]
pub struct CreateGroupConfig {
    pub actor: Actor,
    pub display_name: String,
    /// Maximum number of groups the actor may own; checked inside the write
    /// transaction so concurrent creates cannot slip past. None = unlimited
    /// (realm admins are exempt).
    pub owner_cap: Option<u32>,
}

/// The created group and its authorization document.
pub type CreatedGroup = (Group, GroupAuthorizationDocument);

#[derive(Debug, Error, PartialEq)]
pub enum CreateGroupError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error(transparent)]
    AdminDocumentError(#[from] AdminDocumentError),
    #[error("No auth doc found")]
    DocNotFound,
    #[error("No admin role found")]
    AdminNotFound,
    #[error("No group found")]
    GroupNotFound,
    #[error("the group's bucket cut over to a new holder set; retry the create")]
    PlacementFenced,
    #[error("owned group limit reached ({limit})")]
    GroupLimitReached { limit: u32 },
    #[error("only an account of this realm can own a group")]
    ForeignOwner,
    #[error("group name must be non-empty and at most {MAX_NAME_LEN} bytes")]
    InvalidDisplayName,
    #[error("Creating Group did not finish")]
    NotFinished,
    #[error("Unexpected event in state {state:?}: expected {expected}, got {got}")]
    UnexpectedEvent {
        state: String,
        expected: &'static str,
        got: &'static str,
    },
}

impl From<IoError> for CreateGroupError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Conflict => Self::StorageError(StorageError::TransactionConflict),
            IoError::Storage(error) => Self::StorageError(error),
            IoError::Unexpected { expected, got } => Self::UnexpectedEvent {
                state: "CreateGroup".to_string(),
                expected,
                got,
            },
            _ => Self::NotFinished,
        }
    }
}

type CreateTurn = Result<Next<CreatedGroup>, CreateGroupError>;

/// Checks the name, then creates the group in a write transaction that reruns after a lost
/// conflict with a fresh group id.
#[derive(Debug, PartialEq)]
pub struct CreateGroupOperation {
    config: CreateGroupConfig,
}

impl Operation for CreateGroupOperation {
    type Output = CreatedGroup;
    type Error = CreateGroupError;

    fn first(&mut self) -> CreateTurn {
        let trimmed = normalize_group_name(&self.config.display_name)
            .ok_or(CreateGroupError::InvalidDisplayName)?;
        self.config.display_name = trimmed;
        // Every other node refuses a group whose owner is an account of another realm.
        if self.config.actor.user_id.realm_id != self.config.actor.realm_id {
            return Err(CreateGroupError::ForeignOwner);
        }
        let config = self.config.clone();
        let seed = self.config.actor.user_id.to_bytes();
        let build = move || GroupCreate::new(config.clone());
        Ok(Next::Call(IoCall::retry_with(build, &seed)))
    }

    fn next(&mut self, result: IoResult) -> CreateTurn {
        result
            .child::<CreatedGroup, CreateGroupError>()?
            .map(Next::Done)
    }
}

impl CreateGroupOperation {
    pub fn new(config: CreateGroupConfig) -> Self {
        CreateGroupOperation { config }
    }
}

/// Reads the realm config and the owner's groups against the cap, then writes the group, its
/// owner index, its authorization document and the seeded admin events, and takes the bucket
/// fence, in one write transaction.
#[derive(Debug, PartialEq)]
struct GroupCreate {
    config: CreateGroupConfig,
    group: Option<Group>,
    auth_doc: Option<GroupAuthorizationDocument>,
    realm_config: Option<RealmConfigDocument>,
    known_clocks: KnownClocks,
    /// Bucket the group's authorization rows publish onto, read inside the write transaction.
    fence: aruna_core::placement::fence::WriteFence,
    stage: Stage,
    now_ms: u64,
    ids: IdMint,
}

/// What the create transaction waits for.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Stage {
    Config,
    CountOwned,
    Write,
    Fence,
}

impl Operation for GroupCreate {
    type Output = CreatedGroup;
    type Error = CreateGroupError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn conflict_retries() -> u32 {
        CONFLICT_RETRIES as u32
    }

    fn first(&mut self) -> CreateTurn {
        let realm_id = self.config.actor.realm_id;
        let config = (REALM_CONFIG_KEYSPACE, ByteView::from(*realm_id.as_bytes()));
        let [nodes, rights] = clock_reads(realm_id);
        Ok(Next::Call(IoCall::Read(vec![config, nodes, rights])))
    }

    fn next(&mut self, result: IoResult) -> CreateTurn {
        match self.stage {
            Stage::Config => {
                let [value, nodes, rights] = values::<3>(result)?;
                self.known_clocks = known_clocks(nodes, rights)?;
                self.handle_config(value)
            }
            Stage::CountOwned => {
                let (rows, _) = result.page()?;
                let cap = self.config.owner_cap.unwrap_or(u32::MAX);
                if rows.len() >= cap as usize {
                    return Err(CreateGroupError::GroupLimitReached { limit: cap });
                }
                self.write()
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
                    return Err(CreateGroupError::PlacementFenced);
                }
                self.finish()
            }
        }
    }
}

impl GroupCreate {
    fn new(config: CreateGroupConfig) -> Self {
        Self {
            config,
            group: None,
            auth_doc: None,
            realm_config: None,
            known_clocks: KnownClocks::default(),
            fence: Default::default(),
            stage: Stage::Config,
            now_ms: 0,
            ids: IdMint::default(),
        }
    }

    fn handle_config(&mut self, value: Option<Value>) -> CreateTurn {
        self.realm_config = value
            .as_deref()
            .map(RealmConfigDocument::from_bytes)
            .transpose()?;
        match self.config.owner_cap {
            Some(0) => Err(CreateGroupError::GroupLimitReached { limit: 0 }),
            Some(cap) => {
                self.stage = Stage::CountOwned;
                Ok(Next::Call(IoCall::Page {
                    space: OWNER_INDEX_KEYSPACE,
                    prefix: owner_group_prefix(self.config.actor.user_id).into(),
                    after: None,
                    limit: cap as usize,
                }))
            }
            None => self.write(),
        }
    }

    /// A new group with its default roles, owned by the actor.
    fn prepare(&mut self) -> Group {
        let group_id = self.ids.mint(self.now_ms);
        let auth_doc = GroupAuthorizationDocument::default_group_doc(
            self.config.actor.user_id,
            self.config.actor.realm_id,
            group_id,
        );
        let group = Group {
            roles: auth_doc.roles.keys().copied().collect(),
            display_name: self.config.display_name.clone(),
            group_id,
            realm_id: self.config.actor.realm_id,
            owner: self.config.actor.user_id,
        };
        self.auth_doc = Some(auth_doc);
        self.group = Some(group.clone());
        group
    }

    /// The group row, its owner index entry, its authorization document and the seeded admin
    /// state and events.
    fn writes(&mut self) -> Result<Vec<(&'static str, Key, Value)>, CreateGroupError> {
        let group = self.prepare();
        trace!(
            event = "group.create.started",
            group_id = %group.group_id,
            realm_id = %group.realm_id,
            user_id = %self.config.actor.user_id,
            "Creating group"
        );
        self.resolve_fence();
        let auth_doc = self
            .auth_doc
            .as_ref()
            .ok_or(CreateGroupError::DocNotFound)?;
        let key: ByteView = group.group_id.to_bytes().into();
        let mut writes = vec![
            (
                GROUP_KEYSPACE,
                key.clone(),
                group.to_bytes(&self.config.actor)?.into(),
            ),
            (
                OWNER_INDEX_KEYSPACE,
                owner_group_key(self.config.actor.user_id, group.group_id).into(),
                ByteView::from(Vec::new()),
            ),
            (
                AUTH_KEYSPACE,
                key,
                auth_doc.to_bytes(&self.config.actor)?.into(),
            ),
        ];
        writes.extend(self.reducer_seed_writes()?);
        Ok(writes)
    }

    fn write(&mut self) -> CreateTurn {
        let writes = self.writes()?;
        self.stage = Stage::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn reducer_seed_writes(&mut self) -> Result<Vec<(&'static str, Key, Value)>, CreateGroupError> {
        let group_id = self
            .group
            .as_ref()
            .ok_or(CreateGroupError::GroupNotFound)?
            .group_id;
        let auth_doc = self
            .auth_doc
            .as_ref()
            .ok_or(CreateGroupError::DocNotFound)?;
        let target = AdminDocumentTarget::Group { group_id };
        let mut reducer_state = AdminDocumentState::new(target);
        let mut admin_events = Vec::new();
        let roles = sorted_roles(auth_doc);

        admin_events.push(reducer_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::GroupCreated {
                realm_id: self.config.actor.realm_id,
                display_name: self.config.display_name.clone(),
                owner: self.config.actor.user_id,
            },
            self.ids.mint_event(self.now_ms),
        )?);
        admin_events.push(reducer_state.apply_operation(
            &self.config.actor,
            AdminDocumentOperation::GroupLocationSet {
                location: Some(DatasetLocation::group_default(group_id)),
            },
            self.ids.mint_event(self.now_ms),
        )?);

        for role in &roles {
            admin_events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::GroupRoleCreated {
                    role: AdminRoleDefinition::from(*role),
                },
                self.ids.mint_event(self.now_ms),
            )?);
        }

        let admin_role = roles
            .iter()
            .find(|role| role.name == "admin")
            .ok_or(CreateGroupError::AdminNotFound)?;
        for user_id in crate::sorted_user_ids(&admin_role.assigned_users) {
            admin_events.push(reducer_state.apply_operation(
                &self.config.actor,
                AdminDocumentOperation::GroupAssignmentAdded {
                    role_id: admin_role.role_id,
                    user_id,
                },
                self.ids.mint_event(self.now_ms),
            )?);
        }

        let document_target = DocumentTarget::GroupAuthorization { group_id };
        let placement = self
            .realm_config
            .as_ref()
            .map(|config| target_placement_ref(config, &document_target, Default::default()))
            .unwrap_or(PlacementRef::NIL);
        let realm_id = self.config.actor.realm_id;
        let mut writes = vec![reducer_state_entry(&reducer_state)?];
        for event in admin_events {
            let record = new_identified_record(
                event.event_id,
                self.config.actor.node_id,
                document_target.clone(),
                Vec::new(),
                DocumentOutboxEvent::known_admin(event, &self.known_clocks),
                placement,
                true,
            )
            .fenced_at(self.fence.generation(&realm_id, &placement));
            writes.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        }
        writes.extend(conflict_write_entries(&reducer_state)?);

        Ok(writes)
    }

    /// The group's authorization bucket and the generation it resolves at.
    fn resolve_fence(&mut self) {
        let (Some(config), Some(group)) = (self.realm_config.as_ref(), self.group.as_ref()) else {
            return;
        };
        let target = DocumentTarget::GroupAuthorization {
            group_id: group.group_id,
        };
        let placement = target_placement_ref(config, &target, Default::default());
        self.fence
            .add(self.config.actor.realm_id, config, [placement]);
    }

    /// The fence joins this transaction's read set, so a departing holder's close conflicts an
    /// uncommitted write; a failed drain timer leaves the durable outbox retryable.
    fn fence_or_finish(&mut self) -> CreateTurn {
        if !self.fence.is_empty() {
            self.stage = Stage::Fence;
            return Ok(Next::Call(IoCall::Read(self.fence.reads())));
        }
        self.finish()
    }

    fn finish(&mut self) -> CreateTurn {
        let (Some(group), Some(auth)) = (self.group.clone(), self.auth_doc.clone()) else {
            return Err(CreateGroupError::GroupNotFound);
        };
        trace!(
            event = "group.create.completed",
            group_id = %group.group_id,
            realm_id = %group.realm_id,
            "Created group and queued admin document operations"
        );
        let calls = vec![IoCall::Effect(Box::new(schedule_drain_effect()))];
        Ok(Next::Then {
            output: (group, auth),
            calls,
        })
    }
}

fn sorted_roles(auth_doc: &GroupAuthorizationDocument) -> Vec<&Role> {
    let mut roles: Vec<_> = auth_doc.roles.values().collect();
    roles.sort_by(|left, right| {
        left.name
            .cmp(&right.name)
            .then_with(|| left.role_id.cmp(&right.role_id))
    });
    roles
}

#[cfg(test)]
#[path = "create_group_tests.rs"]
mod test;
