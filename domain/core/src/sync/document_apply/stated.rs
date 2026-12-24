//! Installs the state event of a whole admin document on a node that has no state of it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use byteview::ByteView;

use super::admin::claim_rows;
use super::distribution::set_rows;
use super::reads::reducer_state;
use super::registry::Row;
use super::{ApplyError, Step, invalid};
use crate::admin_documents::AdminDocumentTarget;
use crate::document::DocumentTarget;
use crate::federation::Signed;
use crate::keyspaces::OWNER_INDEX_KEYSPACE;
use crate::row_plan::{PlanRows, Planned, RowPlan};
use crate::state_event::{StateEvent, StatedDocument, verify_state};
use crate::storage_entries::{conflict_write_entries, group_deletion_entries, reducer_state_entry};
use crate::structs::identity::group::owner_group_key;
use crate::structs::identity::realm::RealmId;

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
        for (origin, number) in stored.iter().flat_map(|stored| &stored.clock.origins) {
            state.clock.advance(*origin, *number);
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

#[cfg(test)]
#[path = "stated_tests.rs"]
mod tests;
