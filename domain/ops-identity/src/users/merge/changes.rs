//! Stages each document change of a merge: users, subject claims, roles and devices.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::stage::Change;
use super::{Account, Documents, MergeError, MergeOutcome, MergeState, MergeUsersOperation, plan};
use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::calls::{IoCall, Next};
use aruna_core::document::{DocumentChange, DocumentTarget};
use aruna_core::errors::ConversionError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{FEDERATION_KEYSPACE, SUBJECT_CLAIMS_KEYSPACE, SUBJECT_INDEX_KEYSPACE};
use aruna_core::link::alias_claims_key;
use aruna_core::reducer::overlay::hold_account_status;
use aruna_core::storage_entries::{subject_index_key, subject_index_value, sync_revision_entry};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{GroupId, RoleId, Value};
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{
    DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE, MERGED_PREFIX, counted_attributes,
    validate_attribute_count,
};
use byteview::ByteView;
use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;

use crate::auth::known_clocks::known_clocks;
use crate::realm::ensure_config::overlay_reducer_state;
use crate::users::update_user::local_sync_change;
use aruna_core::placement::target_placement_ref;

impl MergeUsersOperation {
    /// Stages every change of the merge; the batch read answered group states, then claims.
    pub(super) fn stage_all(
        &mut self,
        values: Vec<Option<Value>>,
    ) -> Result<Next<MergeOutcome>, MergeError> {
        let secondary_ids = if self.repeated {
            Vec::new()
        } else {
            self.secondary_ids()
        };
        let mut documents = self.documents.take().ok_or(MergeError::NotFinished)?;
        let (group_states, rest) = values.split_at(self.groups.len().min(values.len()));
        let (secondaries, claims) = rest.split_at((secondary_ids.len() * 3).min(rest.len()));
        for (user_id, chunk) in secondary_ids.iter().zip(secondaries.chunks(3)) {
            let [user, state, revision] = chunk else {
                return Err(MergeError::NotFinished);
            };
            let user = User::from_bytes(user.as_ref().ok_or(MergeError::NotFound)?)?;
            if user.user_id != *user_id {
                return Err(MergeError::NotFound);
            }
            documents.secondaries.push(Account {
                user,
                state: state.clone(),
                revision: revision.clone(),
            });
        }
        let mut outcome = self.empty_outcome(self.repeated);
        // Realm and group roles are decided together, since a realm deny also limits group paths.
        let none = HashMap::new();
        let realm_roles = documents
            .realm_auth
            .as_ref()
            .map_or(&none, |auth| &auth.roles);
        let all_roles: Vec<_> = std::iter::once(realm_roles)
            .chain(self.groups.iter().map(|group| &group.roles))
            .collect();
        let others: Vec<_> = self.survivor_groups.iter().collect();
        let (survivor, merged) = (self.survivor_id(), self.merged_id());
        if self.repeated {
            plan::refuse_late(&all_roles, &others, survivor, merged)?;
        }
        let mut plans = plan::hand_over(&all_roles, &others, survivor, merged)?;
        let realm_plan = plans.remove(0);
        self.batch.known_clocks = known_clocks(
            documents.config_state.clone(),
            documents.realm_state.clone(),
        )?;
        if !self.repeated {
            let subjects = documents.merged.subject_ids.clone();
            let (claims, linked) = claims.split_at((subjects.len() * 2).min(claims.len()));
            self.stage_users(&mut documents, &mut outcome, linked)?;
            self.stage_claims(&subjects, claims)?;
        }
        self.stage_realm(&mut documents, &mut outcome, realm_plan)?;
        self.stage_groups(group_states, &documents.config, &mut outcome, &plans)?;
        if !self.repeated {
            self.stage_devices(&mut documents, &mut outcome)?;
        }
        self.roles_changed = !self.batch.writes.is_empty();
        self.outcome = Some(outcome);
        if self.batch.writes.is_empty() {
            return self.after_write();
        }
        self.state = MergeState::Write;
        Ok(Next::Call(IoCall::Write(std::mem::take(
            &mut self.batch.writes,
        ))))
    }

    fn placement(
        &mut self,
        config: &RealmConfigDocument,
        document: &DocumentTarget,
    ) -> PlacementRef {
        let placement = target_placement_ref(config, document, Default::default());
        self.batch
            .fence
            .add(self.config.actor.realm_id, config, [placement]);
        placement
    }

    /// Moves the subjects and copies missing attributes to the survivor, and marks the merged
    /// account deactivated and merged into the survivor. Each account writes its own document.
    fn stage_users(
        &mut self,
        documents: &mut Documents,
        outcome: &mut MergeOutcome,
        linked: &[Option<Value>],
    ) -> Result<(), MergeError> {
        let survivor = self.survivor_id();
        let (mut survivor_ops, unlinks) = self.stage_logins(documents, linked)?;
        for subject_id in &documents.merged.subject_ids {
            if !documents.survivor.subject_ids.contains(subject_id) {
                documents.survivor.subject_ids.push(subject_id.clone());
                survivor_ops.push(AdminDocumentOperation::SubjectIdAdded {
                    subject_id: subject_id.clone(),
                });
            }
        }
        let (copied, skipped) = plan::copied_attributes(&documents.survivor, &documents.merged);
        outcome.attributes = copied.len();
        outcome.skipped_attributes = skipped;
        for (key, value) in copied {
            documents
                .survivor
                .attributes
                .insert(key.clone(), value.clone());
            survivor_ops.push(AdminDocumentOperation::UserAttributeSet { key, value });
        }
        // The pointer goes first: a peer that applies a removal after it hands the subject's
        // claim to the survivor, even before the survivor's own addition arrives.
        let mut merged_ops = point_at(&mut documents.merged, survivor, true);
        let removals: Vec<_> = documents
            .merged
            .subject_ids
            .drain(..)
            .map(|subject_id| AdminDocumentOperation::SubjectIdRemoved { subject_id })
            .collect();
        outcome.subjects = removals.len();
        merged_ops.extend(removals);
        merged_ops.extend(unlinks);
        // The survivor stays the one primary: the merged account and its secondaries point at it.
        let merged = documents.merged.user_id;
        let moved: Vec<UserId> = std::iter::once(merged)
            .chain(
                documents
                    .secondaries
                    .iter()
                    .map(|account| account.user.user_id),
            )
            .collect();
        outcome.secondaries = moved.len() - 1;
        for user_id in &moved {
            let key = format!("{MERGED_PREFIX}{}", user_id.user_ulid);
            documents
                .survivor
                .attributes
                .insert(key.clone(), user_id.to_string());
            survivor_ops.push(AdminDocumentOperation::UserAttributeSet {
                key,
                value: user_id.to_string(),
            });
        }
        let mut stale: Vec<String> = documents
            .merged
            .attributes
            .keys()
            .filter(|key| key.starts_with(MERGED_PREFIX))
            .cloned()
            .collect();
        stale.sort();
        for key in stale {
            documents.merged.attributes.remove(&key);
            merged_ops.push(AdminDocumentOperation::UserAttributeRemoved { key });
        }
        let config = documents.config.clone();
        // Each account authors its own document, which peers accept as self-service.
        self.stage_user(
            &config,
            &documents.survivor,
            (&documents.survivor_state, &documents.survivor_revision),
            survivor_ops,
        )?;
        self.stage_user(
            &config,
            &documents.merged,
            (&documents.merged_state, &documents.merged_revision),
            merged_ops,
        )?;
        for account in &mut documents.secondaries {
            let ops = point_at(&mut account.user, survivor, false);
            self.stage_user(
                &config,
                &account.user,
                (&account.state, &account.revision),
                ops,
            )?;
        }
        Ok(())
    }

    /// Moves the linked logins of other realms with their claims, read in the same order. An
    /// account has one login per realm, so one that does not fit is unlinked and free again.
    fn stage_logins(
        &mut self,
        documents: &mut Documents,
        values: &[Option<Value>],
    ) -> Result<(Vec<AdminDocumentOperation>, Vec<AdminDocumentOperation>), MergeError> {
        let (survivor, merged) = (&mut documents.survivor, &mut documents.merged);
        let (mut added, mut removed) = (Vec::new(), Vec::new());
        for (alias, value) in plan::linked_logins(merged).into_iter().zip(values) {
            let mut claims = (value.as_ref())
                .map(|bytes| postcard::from_bytes::<BTreeSet<UserId>>(bytes))
                .transpose()
                .map_err(ConversionError::from)?
                .unwrap_or_default();
            claims.remove(&merged.user_id);
            removed.push(AdminDocumentOperation::UserAliasRemoved { alias });
            let mut own = survivor.alias_user_ids.iter();
            if merged.linked_login(&alias) && own.all(|own| own.realm_id != alias.realm_id) {
                claims.insert(survivor.user_id);
                survivor.alias_user_ids.insert(alias);
                added.push(AdminDocumentOperation::UserAliasAdded { alias });
            }
            let key = ByteView::from(alias_claims_key(&alias));
            if claims.is_empty() {
                self.batch.deletes.push((FEDERATION_KEYSPACE, key));
                continue;
            }
            let claims = postcard::to_allocvec(&claims).map_err(ConversionError::from)?;
            self.batch
                .writes
                .push((FEDERATION_KEYSPACE, key, claims.into()));
        }
        let home = merged.user_id.realm_id;
        merged.alias_user_ids.retain(|alias| alias.realm_id == home);
        Ok((added, removed))
    }

    fn stage_user(
        &mut self,
        config: &RealmConfigDocument,
        user: &User,
        (state, revision): (&Option<Value>, &Option<Value>),
        ops: Vec<AdminDocumentOperation>,
    ) -> Result<(), MergeError> {
        // A merge never leaves an account that its next update would refuse.
        validate_attribute_count(counted_attributes(user.attributes.keys()))?;
        let actor = self.acting(user.user_id);
        let user_id = user.user_id;
        let mut change = Change::new(state.as_ref(), AdminDocumentTarget::User { user_id })?;
        // An account that may be switched off takes over nothing and hands over nothing.
        if (user_id == self.survivor_id() || user_id == self.merged_id())
            && change.state.contradicted_status().is_some()
        {
            return Err(MergeError::Inactive);
        }
        for op in ops {
            change.apply(&actor, op, self.ids.mint_event(self.now_ms))?;
        }
        let mut user = user.clone();
        hold_account_status(&mut user, &change.state);
        let document = DocumentTarget::User { user_id };
        let placement = self.placement(config, &document);
        let previous = revision
            .as_ref()
            .map(|bytes| postcard::from_bytes::<DocumentChange>(bytes.as_ref()))
            .transpose()
            .map_err(ConversionError::from)?;
        let event_id = self.ids.mint(self.now_ms);
        let revision =
            local_sync_change(previous.as_ref(), &actor, placement, self.now_ms, event_id);
        self.batch.writes.push((
            document.storage_keyspace(),
            document.storage_key(),
            user.to_bytes(&actor)?.into(),
        ));
        self.batch
            .writes
            .push(sync_revision_entry(&document, &revision)?);
        self.batch.stage(
            actor.node_id,
            actor.realm_id,
            (document, placement),
            &change,
        )
    }

    /// Points each moved subject at its new owner, read as claims or a lone index entry.
    fn stage_claims(
        &mut self,
        subjects: &[String],
        values: &[Option<Value>],
    ) -> Result<(), MergeError> {
        let (survivor, merged) = (self.survivor_id(), self.merged_id());
        for (subject_id, pair) in subjects.iter().zip(values.chunks(2)) {
            let [claims, index] = pair else {
                return Err(MergeError::NotFinished);
            };
            let claims = match (claims, index) {
                (Some(bytes), _) => postcard::from_bytes::<BTreeSet<UserId>>(bytes)
                    .map_err(ConversionError::from)?,
                (None, Some(bytes)) => BTreeSet::from([UserId::from_storage_key(bytes)?]),
                (None, None) => BTreeSet::new(),
            };
            let claims = plan::moved_claims(claims, survivor, merged);
            let key = subject_index_key(subject_id);
            let owner = claims.first().copied().unwrap_or(survivor);
            self.batch.writes.push((
                SUBJECT_CLAIMS_KEYSPACE,
                key.clone(),
                postcard::to_allocvec(&claims)
                    .map_err(ConversionError::from)?
                    .into(),
            ));
            self.batch
                .writes
                .push((SUBJECT_INDEX_KEYSPACE, key, subject_index_value(owner)));
        }
        Ok(())
    }

    fn stage_realm(
        &mut self,
        documents: &mut Documents,
        outcome: &mut MergeOutcome,
        (handed, held): (Vec<RoleId>, Vec<RoleId>),
    ) -> Result<(), MergeError> {
        let Some(realm_auth) = documents.realm_auth.as_mut() else {
            return Ok(());
        };
        let (survivor, merged) = (self.survivor_id(), self.merged_id());
        if held.is_empty() {
            return Ok(());
        }
        outcome.realm_roles = handed.len();
        let realm_id = realm_auth.realm_id;
        let actor = self.acting(merged);
        let mut change = Change::new(
            documents.realm_state.as_ref(),
            AdminDocumentTarget::Realm { realm_id },
        )?;
        change.move_roles(
            &actor,
            &mut realm_auth.roles,
            (&handed, &held),
            (survivor, merged),
            (&mut self.ids, self.now_ms),
        )?;
        let document = DocumentTarget::RealmAuthorization { realm_id };
        self.batch.writes.push((
            document.storage_keyspace(),
            document.storage_key(),
            realm_auth.to_bytes(&actor)?.into(),
        ));
        self.batch.stage(
            actor.node_id,
            realm_id,
            (document, PlacementRef::NIL),
            &change,
        )
    }

    fn stage_groups(
        &mut self,
        states: &[Option<Value>],
        config: &RealmConfigDocument,
        outcome: &mut MergeOutcome,
        plans: &[(Vec<RoleId>, Vec<RoleId>)],
    ) -> Result<(), MergeError> {
        let (survivor, merged) = (self.survivor_id(), self.merged_id());
        let actor = self.acting(merged);
        let mut groups = std::mem::take(&mut self.groups);
        for ((group, state), (handed, held)) in groups.iter_mut().zip(states).zip(plans) {
            if held.is_empty() {
                continue;
            }
            outcome.groups += 1;
            let group_id: GroupId = group.group_id;
            let mut change = Change::new(state.as_ref(), AdminDocumentTarget::Group { group_id })?;
            let mint = (&mut self.ids, self.now_ms);
            change.move_roles(
                &actor,
                &mut group.roles,
                (handed, held),
                (survivor, merged),
                mint,
            )?;
            let document = DocumentTarget::GroupAuthorization { group_id };
            let placement = self.placement(config, &document);
            self.batch.writes.push((
                document.storage_keyspace(),
                document.storage_key(),
                group.to_bytes(&actor)?.into(),
            ));
            self.batch.stage(
                actor.node_id,
                actor.realm_id,
                (document, placement),
                &change,
            )?;
        }
        self.groups = groups;
        Ok(())
    }

    /// Re-owns the merged account's devices; each must sign in again as the survivor.
    fn stage_devices(
        &mut self,
        documents: &mut Documents,
        outcome: &mut MergeOutcome,
    ) -> Result<(), MergeError> {
        let (survivor, merged) = (self.survivor_id(), self.merged_id());
        let devices = documents
            .config
            .nodes
            .iter()
            .filter(|node| node.kind.owner() == Some(merged))
            .map(|node| NodeId::from_str(&node.node_id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ConversionError::FromStrError(error.to_string()))?;
        outcome.devices = devices.len();
        if devices.is_empty() {
            return Ok(());
        }
        let realm_id = self.config.actor.realm_id;
        let actor = self.acting(merged);
        let mut change = Change::new(
            documents.config_state.as_ref(),
            AdminDocumentTarget::RealmConfig { realm_id },
        )?;
        for node_id in devices {
            change.apply(
                &actor,
                AdminDocumentOperation::ConfigNodeEnsured {
                    node_id,
                    kind: RealmNodeKind::User { owner: survivor },
                },
                self.ids.mint_event(self.now_ms),
            )?;
        }
        overlay_reducer_state(&mut documents.config, &change.state, self.now_ms);
        let document = DocumentTarget::RealmConfig { realm_id };
        let placement = target_placement_ref(&documents.config, &document, Default::default());
        self.batch.writes.push((
            document.storage_keyspace(),
            document.storage_key(),
            documents.config.to_bytes(&actor)?.into(),
        ));
        self.batch
            .stage(actor.node_id, realm_id, (document, placement), &change)
    }
}

/// Marks `user` merged into `primary`; a newly merged account is also deactivated. The merge comes
/// first: a node that heard only of the deactivation would stop the work of the person.
fn point_at(user: &mut User, primary: UserId, deactivate: bool) -> Vec<AdminDocumentOperation> {
    let mut pairs = vec![(MERGED_INTO_ATTRIBUTE, primary.to_string())];
    if deactivate {
        pairs.push((DEACTIVATED_ATTRIBUTE, "true".to_string()));
    }
    pairs
        .into_iter()
        .map(|(key, value)| {
            user.attributes.insert(key.to_string(), value.clone());
            AdminDocumentOperation::UserAttributeSet {
                key: key.to_string(),
                value,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::structs::identity::realm::RealmId;

    #[test]
    fn merge_marked_first() {
        let id = |seed| UserId::local(ulid::Ulid::from_bytes([seed; 16]), RealmId([1; 32]));
        let mut user = User {
            user_id: id(1),
            name: "Ada".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: Default::default(),
        };
        let keys: Vec<_> = (point_at(&mut user, id(2), true).into_iter())
            .map(|operation| match operation {
                AdminDocumentOperation::UserAttributeSet { key, .. } => key,
                other => panic!("unexpected operation {other:?}"),
            })
            .collect();
        assert_eq!(keys, [MERGED_INTO_ATTRIBUTE, DEACTIVATED_ATTRIBUTE]);
    }
}
