//! Installs the state event of a whole admin document on a node that has no state of it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use byteview::ByteView;
use ulid::Ulid;

use super::admin::{claim_rows, due_buckets};
use super::distribution::set_rows;
use super::reads::reducer_state;
use super::registry::Row;
use super::{ApplyError, Step, invalid};
use crate::admin_documents::{AdminDocumentTarget, roles_narrowed};
use crate::auth::user_cutoff_hash;
use crate::document::DocumentTarget;
use crate::errors::ConversionError;
use crate::federation::Signed;
use crate::keyspaces::{
    ABE_DUE_KEYSPACE, AUTH_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE,
    FEDERATION_KEYSPACE, GROUP_KEYSPACE, OWNER_INDEX_KEYSPACE, REALM_CONFIG_KEYSPACE,
    SUBJECT_CLAIMS_KEYSPACE, SUBJECT_INDEX_KEYSPACE, USER_KEYSPACE,
};
use crate::link::alias_claims_key;
use crate::reducer::revocation::revoked_token_entry;
use crate::row_plan::{PlanRows, Planned, RowPlan};
use crate::state_event::{StateEvent, StatedDocument, verify_state};
use crate::storage_entries::{conflict_write_entries, group_deletion_entries, reducer_state_entry};
use crate::structs::identity::group::{GroupAuthorizationDocument, owner_group_key};
use crate::structs::identity::realm::{RealmAuthorizationDocument, RealmConfigDocument, RealmId};
use crate::structs::identity::user::User;
use crate::types::{Key, KeySpace};

/// Answers whether the state was installed, or why the event is refused. A node that has a state of
/// the document keeps it: the event only begins a document, it never changes one.
#[derive(Clone, Debug, PartialEq)]
pub struct StatePlan {
    pub target: DocumentTarget,
    pub signed: Signed<StateEvent>,
    pub realm_id: RealmId,
}

impl RowPlan for StatePlan {
    type Output = Result<bool, String>;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<Self::Output>> {
        let event = &self.signed.payload;
        if event.sync_target() != self.target {
            let reason = "state event does not belong to its target".to_string();
            return Ok(Planned::output(Err(reason)));
        }
        if let Err(error) = verify_state(&self.signed, self.realm_id) {
            return Ok(Planned::output(Err(error.to_string())));
        }
        let stored = reducer_state(rows, &event.state.target)?;
        if stored.as_ref().is_some_and(|stored| !stored.unwritten()) {
            return Ok(Planned::output(Ok(false)));
        }
        let document = match event.document(rows.now_ms()) {
            Ok(document) => document,
            Err(error) => return Ok(Planned::output(Err(error.to_string()))),
        };
        let mut state = event.state.clone();
        // Events this node refused before stay taken in.
        if let Some(stored) = &stored {
            state.clock.merge(&stored.clock);
        }
        let row = |target: &DocumentTarget, bytes: Vec<u8>| -> Row {
            let value = ByteView::from(bytes);
            (target.storage_keyspace(), target.storage_key(), value)
        };
        let encode = |bytes: Result<Vec<u8>, postcard::Error>| bytes.map_err(invalid);
        let mut deletes = Vec::new();
        let mut writes = vec![reducer_state_entry(&state).map_err(invalid)?];
        match document {
            StatedDocument::Config(config) => {
                writes.push(row(&self.target, encode(postcard::to_allocvec(&config))?));
            }
            StatedDocument::Rights(rights) => {
                writes.push(row(&self.target, encode(postcard::to_allocvec(&rights))?));
            }
            StatedDocument::Group(group, roles) => {
                let target = DocumentTarget::Group {
                    group_id: group.group_id,
                };
                let owner = owner_group_key(group.owner, group.group_id).into();
                writes.push(row(&target, encode(postcard::to_allocvec(&group))?));
                writes.push((OWNER_INDEX_KEYSPACE, owner, ByteView::from(Vec::new())));
                writes.push(row(&self.target, encode(postcard::to_allocvec(&roles))?));
                // A group that comes back may have lost readers while this node did not hold it.
                writes.extend(due_buckets(rows, Some(group.group_id))?);
            }
            StatedDocument::DeletedGroup(record) => {
                (deletes, writes) = group_deletion_entries(&record, &state).map_err(invalid)?;
            }
            StatedDocument::User(user) => {
                writes.push(row(&self.target, encode(postcard::to_allocvec(&user))?));
                let aliases: Vec<_> = user.alias_user_ids.iter().copied().collect();
                let (dropped, claims) = claim_rows(rows, &user, &user.subject_ids, &aliases)?;
                deletes.extend(dropped);
                writes.extend(claims);
            }
            StatedDocument::Distribution => {
                if let AdminDocumentTarget::Distribution { set_id, .. } = state.target {
                    writes = set_rows(rows, set_id, &state, event.event_id)?;
                }
            }
        }
        writes.extend(conflict_write_entries(&state).map_err(invalid)?);
        Ok(Planned::changes(Ok(true), deletes, writes))
    }

    /// The same bound as for the events of the document.
    fn conflict_retries() -> u32 {
        super::admin::AdminOperationPlan::conflict_retries()
    }
}

/// The rows of admin documents, which a decision over the whole realm replaces together.
const DECIDED_SPACES: [KeySpace; 9] = [
    DOCUMENT_STATE_KEYSPACE,
    DOCUMENT_CONFLICT_KEYSPACE,
    REALM_CONFIG_KEYSPACE,
    AUTH_KEYSPACE,
    GROUP_KEYSPACE,
    USER_KEYSPACE,
    SUBJECT_CLAIMS_KEYSPACE,
    SUBJECT_INDEX_KEYSPACE,
    OWNER_INDEX_KEYSPACE,
];

/// The documents that say who may read a bucket.
const READER_SPACES: [KeySpace; 3] = [REALM_CONFIG_KEYSPACE, AUTH_KEYSPACE, USER_KEYSPACE];

/// Replaces all admin documents of a node by those its realm decided on, in one transaction with
/// the other changes that belong to it.
#[derive(Clone, Debug, PartialEq)]
pub struct DecidedPlan {
    pub events: Vec<Signed<StateEvent>>,
    pub realm_id: RealmId,
    pub deletes: Vec<(KeySpace, Key)>,
    pub writes: Vec<Row>,
}

impl RowPlan for DecidedPlan {
    type Output = ();
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<()>> {
        rows.start_run();
        let mut old = self.deletes.clone();
        let mut readers = Vec::new();
        for space in DECIDED_SPACES {
            let stored = rows.scan(space, None)?;
            if READER_SPACES.contains(&space) {
                readers.extend(
                    stored
                        .iter()
                        .map(|(key, value)| (space, key.clone(), value.clone())),
                );
            }
            for (_, value) in stored.iter().filter(|_| space == USER_KEYSPACE) {
                let user = User::from_bytes(value).map_err(invalid)?;
                let claims = user.alias_user_ids.iter().map(alias_claims_key);
                old.extend(claims.map(|key| (FEDERATION_KEYSPACE, key.into())));
            }
            old.extend(stored.into_iter().map(|(key, _)| (space, key)));
        }
        rows.stage(old, self.writes.clone());
        for signed in &self.events {
            let plan = StatePlan {
                target: signed.payload.sync_target(),
                signed: signed.clone(),
                realm_id: self.realm_id,
            };
            let mut planned = plan.plan(rows)?;
            // The old documents tell below which buckets are due.
            planned
                .writes
                .retain(|(space, _, _)| *space != ABE_DUE_KEYSPACE);
            match planned.output {
                Ok(true) => rows.stage(planned.deletes, planned.writes),
                Ok(false) => {
                    let twice = "a document was decided twice".to_string();
                    return Err(ApplyError::Invalid(twice).into());
                }
                Err(reason) => return Err(ApplyError::Invalid(reason).into()),
            }
        }
        let due = self.narrowed_buckets(rows, readers)?;
        rows.stage(Vec::new(), due);
        Ok(rows.end_run())
    }
}

impl DecidedPlan {
    /// The due rows of encrypted buckets that lost a reader since the documents `old`. Without need
    /// a bucket gets none: it would lock out all readers until its owner unlocks the key.
    fn narrowed_buckets(&self, rows: &mut PlanRows, old: Vec<Row>) -> Step<Vec<Row>> {
        let mut due = Vec::new();
        for (space, key, old) in old {
            let group_id = <[u8; 16]>::try_from(&key[..]).ok().map(Ulid::from_bytes);
            // A document that leaves with its shard, or with its group, takes no reader away.
            let Some(new) = rows.read(space, key)? else {
                continue;
            };
            let now = rows.now_ms() / 1_000;
            if (self.narrows(space, group_id, [&old, &new], now)).map_err(invalid)? {
                due.extend(due_buckets(rows, group_id)?);
            }
        }
        Ok(due)
    }

    /// Whether the `new` form of a document lets fewer users read, by the rules for single events.
    fn narrows(
        &self,
        space: KeySpace,
        group_id: Option<Ulid>,
        [old, new]: [&[u8]; 2],
        now: u64,
    ) -> Result<bool, ConversionError> {
        if space == USER_KEYSPACE {
            let [old, new] = [User::from_bytes(old)?, User::from_bytes(new)?];
            return Ok(!old.is_deactivated() && new.is_deactivated());
        }
        if space == REALM_CONFIG_KEYSPACE {
            let old = RealmConfigDocument::from_bytes(old)?;
            let new = RealmConfigDocument::from_bytes(new)?;
            let states = self.events.iter().map(|signed| &signed.payload.state);
            let mut paths = states.flat_map(|state| state.user_subject_ids.keys());
            let is_limited = paths.any(|path| {
                revoked_token_entry(path).is_some_and(|(hash, _, user)| {
                    hash == user_cutoff_hash(&user)
                        && new.user_cutoff(&user, now) > old.user_cutoff(&user, now)
                })
            });
            return Ok(is_limited || old.request_policies != new.request_policies);
        }
        if group_id.is_some() {
            let old = GroupAuthorizationDocument::from_bytes(old)?;
            let new = GroupAuthorizationDocument::from_bytes(new)?;
            return Ok(old.policies != new.policies || roles_narrowed(&old.roles, &new.roles));
        }
        let old = RealmAuthorizationDocument::from_bytes(old)?;
        let new = RealmAuthorizationDocument::from_bytes(new)?;
        Ok(roles_narrowed(&old.roles, &new.roles))
    }
}

#[cfg(test)]
#[path = "stated_tests.rs"]
mod tests;
