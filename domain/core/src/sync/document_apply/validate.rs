//! Checks replicated admin events against the realm config, group rights and their shape.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use super::distribution::validate_distribution_authority;
use super::reads::{group_authorization, realm_authorization, reducer_state, shared_config};
use super::{ApplyError, Step, invalid};
use crate::admin_checks::{
    AdminOperationFamily, family_matches_targets, foreign_actor_allowed, has_write_permission,
    revocation_origin_full, service_owner, validate_event_scope, validate_shape,
};
use crate::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
    AdminRoleDefinition, KnownClocks,
};
use crate::config_authority::{AdminEventValidation, known_node_kind, validate_config_authority};
use crate::deferred_topics::DocumentSyncDependency;
use crate::document::DocumentTarget;
use crate::id::NodeId;
use crate::keyspaces::{ADMIN_WAITING_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE};
use crate::operation::TransactionMode;
use crate::reducer::AdminDocumentState;
use crate::reducer::paths::{GROUP_OWNER_PATH, user_attribute_path};
use crate::row_plan::{PlanRows, Planned, RowPlan};
use crate::storage_entries::reducer_state_key;
use crate::structs::identity::auth::Role;
use crate::structs::identity::group::Group;
use crate::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use crate::structs::identity::user::User;
use crate::structs::placement::record::PlacementRef;
use crate::types::{GroupId, Key, RoleId};
use crate::user::validation::{
    INSTALL_ATTRIBUTE, MERGED_INTO_ATTRIBUTE, MERGED_PREFIX, SERVICE_GROUP_ATTRIBUTE,
};

/// The realm config, its reducer state and that of the realm roles, read once for a batch of admin
/// events. Decoding them per event would be quadratic, and a buffered run applies nothing.
#[derive(Clone, Debug, PartialEq)]
pub struct ConfigSnapshot {
    realm_id: RealmId,
    config: Option<Arc<RealmConfigDocument>>,
    state: Option<Arc<AdminDocumentState>>,
    /// Read only for the changes that name their clock.
    rights: Option<RightsSnapshot>,
}

/// The stored realm roles and their reducer state.
#[derive(Clone, Debug, PartialEq)]
struct RightsSnapshot {
    roles: Arc<HashMap<RoleId, Role>>,
    state: Option<Arc<AdminDocumentState>>,
}

impl ConfigSnapshot {
    /// Whether every event `known` names of the realm config and the realm roles was taken in.
    fn covers(&self, known: &KnownClocks) -> bool {
        let rights = (self.rights.as_ref()).and_then(|rights| rights.state.as_deref());
        covered(self.state.as_deref(), &known.nodes) && covered(rights, &known.rights)
    }

    /// The kind the origin of `event` had in what its author knew.
    fn origin_kind(
        &self,
        event: &AdminDocumentEvent,
        known: &KnownClocks,
    ) -> Option<RealmNodeKind> {
        let (config, state) = (self.config.as_deref(), self.state.as_deref());
        known_node_kind(config, state, &event.origin_node_id, &known.nodes)
    }

    /// The realm roles the author of `event` held in what they knew.
    fn author_roles(&self, event: &AdminDocumentEvent, known: &KnownClocks) -> Vec<Role> {
        let Some(RightsSnapshot { roles, state }) = &self.rights else {
            return Vec::new();
        };
        let realm_id = self.realm_id;
        let first = AdminDocumentState::new(AdminDocumentTarget::Realm { realm_id });
        let state = state.as_deref().unwrap_or(&first);
        state.roles_known(event.actor.user_id, roles, &known.rights)
    }
}

/// Decides one replicated admin event; the snapshot serves the next event of the batch.
#[derive(Clone, Debug, PartialEq)]
pub struct ValidateAdminPlan {
    pub topic_id: irokle::TopicId,
    pub target: DocumentTarget,
    pub event: AdminDocumentEvent,
    pub realm_id: RealmId,
    pub placement: PlacementRef,
    pub signature: iroh::Signature,
    /// The checked events of the same document that apply together with this one.
    pub ahead: AdminDocumentClock,
    pub cache: Option<Arc<ConfigSnapshot>>,
}

impl RowPlan for ValidateAdminPlan {
    type Output = (AdminEventValidation, Option<Arc<ConfigSnapshot>>);
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<Self::Output>> {
        let mut cache = self.cache.clone();
        let validation = validate_admin_event(rows, self, &mut cache)?;
        Ok(Planned::output((validation, cache)))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::None
    }
}

/// Installs admin events with `plan` in the transaction that checks each of them once more, since
/// the rights the first check read may have changed. Answers the first verdict that refuses.
#[derive(Clone, Debug, PartialEq)]
pub struct CheckedPlan<P> {
    pub checks: Vec<ValidateAdminPlan>,
    /// The rows in which these events waited; they go with the install.
    pub waited: Vec<Key>,
    pub plan: P,
}

impl<P: RowPlan<Error = ApplyError>> RowPlan for CheckedPlan<P> {
    type Output = Result<P::Output, AdminEventValidation>;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<Self::Output>> {
        // Events of the config bring no snapshot, since it could be older than this transaction. All
        // others are judged by the clocks they name, for which an older one that covers them is good.
        let mut cache = self.checks.first().and_then(|check| check.cache.clone());
        for check in &self.checks {
            let verdict = validate_admin_event(rows, check, &mut cache)?;
            if verdict != AdminEventValidation::Accepted {
                return Ok(Planned::output(Err(verdict)));
            }
        }
        let mut planned = self.plan.plan(rows)?;
        let waited = self.waited.iter().cloned();
        (planned.deletes).extend(waited.map(|key| (ADMIN_WAITING_KEYSPACE, key)));
        let output = Ok(planned.output);
        Ok(Planned::changes(output, planned.deletes, planned.writes))
    }

    fn conflict_retries() -> u32 {
        P::conflict_retries()
    }
}

/// Decides a change of the realm roles: it counts when its author had the right to it in what
/// they had seen, whatever happened elsewhere at the same time.
pub fn validate_realm_authority(
    rows: &mut PlanRows,
    event: &AdminDocumentEvent,
    previous_state: Option<&AdminDocumentState>,
    realm: &ConfigSnapshot,
) -> Step<AdminEventValidation> {
    let AdminDocumentTarget::Realm { realm_id } = event.target else {
        return Ok(AdminEventValidation::Rejected(
            "admin event target is not a realm authorization document".to_string(),
        ));
    };
    let known = event.known_clocks.clone().unwrap_or_default();
    if realm.origin_kind(event, &known) != Some(RealmNodeKind::Management) {
        return Ok(AdminEventValidation::Rejected(
            "event origin was no management node".to_string(),
        ));
    }
    let stored = realm_authorization(rows, realm_id)?.map(|auth| auth.roles);
    let stored = stored.unwrap_or_default();
    let first = AdminDocumentState::new(event.target.clone());
    let state = previous_state.unwrap_or(&first);
    Ok(match realm_author_allowed(state, &stored, event) {
        true => AdminEventValidation::Accepted,
        false => {
            AdminEventValidation::Rejected("actor lacked realm administrator authority".to_string())
        }
    })
}

/// Whether the author of a change of realm roles had the right to it in what they had seen. Until
/// somebody administers the realm, a user may claim the administrator role for themselves.
fn realm_author_allowed(
    state: &AdminDocumentState,
    stored: &HashMap<RoleId, Role>,
    event: &AdminDocumentEvent,
) -> bool {
    let (author, realm_id) = (event.actor.user_id, event.actor.realm_id);
    let (changed, assigned) = match &event.op {
        AdminDocumentOperation::RealmAssignmentRemoved { user_id, .. } if *user_id == author => {
            return true;
        }
        AdminDocumentOperation::RealmAssignmentAdded { role_id, user_id } => {
            (user_id.to_string(), Some((*role_id, *user_id)))
        }
        AdminDocumentOperation::RealmAssignmentRemoved { user_id, .. } => {
            (user_id.to_string(), None)
        }
        AdminDocumentOperation::RealmRoleAdded { role_id }
        | AdminDocumentOperation::RealmRoleCreated {
            role: AdminRoleDefinition { role_id, .. },
        } => (role_id.to_string(), None),
        _ => return false,
    };
    if !state.administered(stored, &event.observed) {
        let role_id = match &event.op {
            AdminDocumentOperation::RealmAssignmentAdded { role_id, user_id }
                if *user_id == author =>
            {
                role_id
            }
            AdminDocumentOperation::RealmRoleAdded { role_id }
            | AdminDocumentOperation::RealmRoleCreated {
                role: AdminRoleDefinition { role_id, .. },
            } => role_id,
            _ => return false,
        };
        return state.administrator_role(*role_id, Some(&event.observed));
    }
    let roles = state.roles_known(author, stored, &event.observed);
    // An account merge hands each role of the merged account to the surviving account.
    let handed =
        assigned.is_some_and(|(role_id, _)| roles.iter().any(|role| role.role_id == role_id));
    let path = format!("/{realm_id}/admin/roles/{changed}");
    handed || has_write_permission(author, &path, roles.iter())
}

/// Decides a change of a user by what its author had seen of the realm, and of the group that owns
/// a service account.
pub fn validate_user_authority(
    rows: &mut PlanRows,
    event: &AdminDocumentEvent,
    previous_state: Option<&AdminDocumentState>,
    realm: &ConfigSnapshot,
) -> Step<AdminEventValidation> {
    let AdminDocumentTarget::User { user_id } = event.target else {
        return Ok(AdminEventValidation::Rejected(
            "admin event target is not a user".to_string(),
        ));
    };
    let realm_id = user_id.realm_id;
    let known = event.known_clocks.clone().unwrap_or_default();
    let kind = realm.origin_kind(event, &known);
    let Some(origin_kind) = kind.filter(RealmNodeKind::is_sync_eligible) else {
        return Ok(AdminEventValidation::Rejected(
            "user admin event origin was no publisher-capable realm node".to_string(),
        ));
    };
    let management = origin_kind == RealmNodeKind::Management;

    // Merge pointers move logins between accounts, so only a management node's merge sets them,
    // never a self-service or other attribute change.
    let key = match &event.op {
        AdminDocumentOperation::UserAttributeSet { key, .. }
        | AdminDocumentOperation::UserAttributeRemoved { key } => Some(key.as_str()),
        _ => None,
    };
    let merges = |key: &str| key == MERGED_INTO_ATTRIBUTE || key.starts_with(MERGED_PREFIX);
    if key.is_some_and(merges) && !management {
        return Ok(AdminEventValidation::Rejected(
            "merge attributes come only from a management node's merge".to_string(),
        ));
    }
    // The group that owns a service account and its install are set once, whoever sets them.
    let once = key.filter(|key| [SERVICE_GROUP_ATTRIBUTE, INSTALL_ATTRIBUTE].contains(key));
    if let (Some(key), Some(state)) = (once, previous_state)
        && state.path_observed(&user_attribute_path(key), &event.observed)
    {
        return Ok(AdminEventValidation::Rejected(
            "the owner of a service account never changes".to_string(),
        ));
    }
    if event.actor.user_id == user_id {
        return Ok(AdminEventValidation::Accepted);
    }
    // Only the account owner links a login; the owner or a realm administrator unlinks it.
    let alias = matches!(
        event.op,
        AdminDocumentOperation::UserAliasAdded { .. }
            | AdminDocumentOperation::UserAliasRemoved { .. }
    );
    let alone = |origin: &NodeId| *origin == event.origin_node_id;
    let bootstrap = !alias
        && event.actor.user_id.is_nil_in(realm_id)
        && management
        && event.origin_seq <= 2
        && event.observed.origins.keys().all(alone);
    if bootstrap {
        return Ok(AdminEventValidation::Accepted);
    }
    if !matches!(event.op, AdminDocumentOperation::UserAliasAdded { .. }) {
        let path = format!("/{realm_id}/admin/u/{user_id}");
        let roles = realm.author_roles(event, &known);
        if has_write_permission(event.actor.user_id, &path, roles.iter()) {
            return Ok(AdminEventValidation::Accepted);
        }
    }
    if !alias {
        let target = DocumentTarget::User { user_id };
        let current_user = rows
            .read(target.storage_keyspace(), target.storage_key())?
            .map(|bytes| User::from_bytes(&bytes))
            .transpose()
            .map_err(invalid)?;
        if let Some(group_id) = service_owner(event, previous_state, current_user.as_ref()) {
            return group_manager_allowed(rows, event, (realm_id, group_id), &known);
        }
    }
    Ok(AdminEventValidation::Rejected(
        "actor lacked user write authority".to_string(),
    ))
}

/// Whether the author administered the group of a service account in what they had seen of it. Only
/// this verdict needs the group, so only here an event waits for it.
fn group_manager_allowed(
    rows: &mut PlanRows,
    event: &AdminDocumentEvent,
    (realm_id, group_id): (RealmId, GroupId),
    known: &KnownClocks,
) -> Step<AdminEventValidation> {
    let named = known.group.as_ref().filter(|(named, _)| *named == group_id);
    let clock = named.map(|(_, clock)| clock.clone()).unwrap_or_default();
    let target = AdminDocumentTarget::Group { group_id };
    let state = reducer_state(rows, &target)?;
    if !covered(state.as_ref(), &clock) {
        return Ok(AdminEventValidation::Waiting);
    }
    let stored = group_authorization(rows, group_id)?.map(|auth| auth.roles);
    let state = state.unwrap_or_else(|| AdminDocumentState::new(target));
    let author = event.actor.user_id;
    let roles = state.roles_known(author, &stored.unwrap_or_default(), &clock);
    let path = format!("/{realm_id}/g/{group_id}/admin");
    Ok(match has_write_permission(author, &path, roles.iter()) {
        true => AdminEventValidation::Accepted,
        false => AdminEventValidation::Rejected("actor lacked user write authority".to_string()),
    })
}

/// Decides a change of a group by what its author had seen of the group and of the realm.
pub fn validate_group_authority(
    rows: &mut PlanRows,
    event: &AdminDocumentEvent,
    previous_state: Option<&AdminDocumentState>,
    realm: &ConfigSnapshot,
) -> Step<AdminEventValidation> {
    let AdminDocumentTarget::Group { group_id } = event.target else {
        return Ok(AdminEventValidation::Rejected(
            "admin event target is not a group".to_string(),
        ));
    };
    let realm_id = event.actor.realm_id;
    let known = event.known_clocks.clone().unwrap_or_default();
    let kind = realm.origin_kind(event, &known);
    let Some(origin_kind) = kind.filter(RealmNodeKind::is_sync_eligible) else {
        return Ok(AdminEventValidation::Rejected(
            "group admin event origin was no publisher-capable realm node".to_string(),
        ));
    };

    if previous_state.is_some_and(AdminDocumentState::group_deleted) {
        return Ok(AdminEventValidation::Accepted);
    }

    let group_value = rows.read(GROUP_KEYSPACE, group_id.to_bytes().to_vec())?;
    let group = group_value
        .map(|bytes| Group::from_bytes(&bytes))
        .transpose()
        .map_err(invalid)?;

    if let AdminDocumentOperation::GroupCreated {
        realm_id: event_realm_id,
        display_name,
        owner,
    } = &event.op
    {
        if previous_state
            .is_some_and(|state| state.path_observed(GROUP_OWNER_PATH, &event.observed))
        {
            return Ok(AdminEventValidation::Rejected(
                "the group was already created".to_string(),
            ));
        }
        return Ok(match group {
            None => AdminEventValidation::Accepted,
            Some(group)
                if group.group_id == group_id
                    && group.realm_id == *event_realm_id
                    && group.display_name == *display_name
                    && group.owner == *owner =>
            {
                AdminEventValidation::Accepted
            }
            Some(_) => AdminEventValidation::Rejected(
                "group creation conflicts with the current group".to_string(),
            ),
        });
    }

    if (group.as_ref())
        .is_some_and(|group| group.group_id != group_id || group.realm_id != realm_id)
    {
        return Ok(AdminEventValidation::Rejected(
            "stored group identity does not match the event".to_string(),
        ));
    }
    let first = AdminDocumentState::new(event.target.clone());
    let state = previous_state.unwrap_or(&first);
    let stored_owner = group.map(|group| group.owner);
    let Some(owner) = state.owner_known(stored_owner, &event.observed) else {
        return Ok(AdminEventValidation::Rejected(
            "the author had not seen the group".to_string(),
        ));
    };
    if let AdminDocumentOperation::GroupDeleted { certificate } = &event.op
        && certificate.plan.owner != owner
    {
        return Ok(AdminEventValidation::Rejected(
            "deletion owner does not match the group".into(),
        ));
    }
    if let AdminDocumentOperation::GroupDeleted { certificate } = &event.op
        && certificate.plan.requested_by == event.actor.user_id
        && certificate.verify()
    {
        use crate::structs::identity::group_delete::{GroupDeletePhase, GroupDeleteRecord};
        let prepared = rows
            .read(
                crate::keyspaces::GROUP_DELETE_KEYSPACE,
                group_id.to_bytes().to_vec(),
            )?
            .map(|value| GroupDeleteRecord::from_bytes(&value))
            .transpose()
            .map_err(invalid)?;
        // The list of nodes must fit the config of this moment, not the one its author knew.
        let config = shared_config(rows, realm_id)?;
        if config.is_some_and(|config| certificate.plan.matches_config(&config))
            || prepared.is_some_and(|record| {
                record.plan == certificate.plan && record.phase == GroupDeletePhase::Preparing
            })
        {
            return Ok(AdminEventValidation::Accepted);
        }
        return Ok(AdminEventValidation::Deferred {
            dependency: Some(DocumentSyncDependency::RealmConfig(realm_id)),
            reason: "deletion participant set has not synchronized".into(),
        });
    }
    if let AdminDocumentOperation::GroupJoinRequested { request } = &event.op {
        if request.user_id != event.actor.user_id || request.group_id != group_id {
            return Ok(AdminEventValidation::Rejected(
                "requester does not match actor or group".into(),
            ));
        }
        let path = crate::join_request::request_path(request.request_id);
        if state.path_observed(&path, &event.observed) {
            return Ok(AdminEventValidation::Rejected(
                "membership request identity is immutable".into(),
            ));
        }
        return Ok(AdminEventValidation::Accepted);
    }
    if let AdminDocumentOperation::GroupJoinDecided { decision } = &event.op {
        let request = state.request_known(decision.request_id, &event.observed);
        let Some(request) = request else {
            return Ok(AdminEventValidation::Rejected(
                "the author had not seen the membership request".into(),
            ));
        };
        if request.user_id != decision.user_id {
            return Ok(AdminEventValidation::Rejected(
                "decision requester does not match the request".into(),
            ));
        }
        let path = crate::join_request::decision_path(decision.request_id);
        if state.path_observed(&path, &event.observed) {
            return Ok(AdminEventValidation::Rejected(
                "membership request was already decided".into(),
            ));
        }
        if decision.kind == crate::join_request::JoinDecisionKind::Withdrawn {
            return Ok(if decision.user_id == event.actor.user_id {
                AdminEventValidation::Accepted
            } else {
                AdminEventValidation::Rejected("only the requester may withdraw".into())
            });
        }
    }
    if owner == event.actor.user_id {
        return Ok(AdminEventValidation::Accepted);
    }
    if matches!(
        &event.op,
        AdminDocumentOperation::GroupAssignmentRemoved { user_id, .. }
            if *user_id == event.actor.user_id
    ) {
        return Ok(AdminEventValidation::Accepted);
    }

    // Both kinds of roles count as the author had seen them, so every node gives one verdict.
    let stored = group_authorization(rows, group_id)?.map(|auth| auth.roles);
    let stored = stored.unwrap_or_default();
    let author_roles = state.roles_known(event.actor.user_id, &stored, &event.observed);
    let realm_roles = realm.author_roles(event, &known);
    // An account merge hands each role of the merged account to the surviving account; only a
    // management node merges, after both accounts proved a fresh login.
    if let AdminDocumentOperation::GroupAssignmentAdded { role_id, .. } = &event.op
        && origin_kind == RealmNodeKind::Management
        && author_roles.iter().any(|role| role.role_id == *role_id)
    {
        return Ok(AdminEventValidation::Accepted);
    }
    // Any one of these paths carries the authority; a rename is also open to a
    // realm administrator who is not a member of the group.
    let paths = match &event.op {
        AdminDocumentOperation::GroupJoinDecided { .. } => {
            vec![format!("/{realm_id}/g/{group_id}/admin/users/**")]
        }
        AdminDocumentOperation::GroupAssignmentAdded { user_id, .. }
        | AdminDocumentOperation::GroupAssignmentRemoved { user_id, .. } => {
            vec![format!("/{realm_id}/g/{group_id}/admin/users/{user_id}")]
        }
        AdminDocumentOperation::GroupRoleAdded { .. }
        | AdminDocumentOperation::GroupRoleCreated { .. }
        | AdminDocumentOperation::GroupRoleRemoved { .. } => {
            vec![format!("/{realm_id}/g/{group_id}/admin")]
        }
        AdminDocumentOperation::GroupPoliciesSet { .. } => {
            vec![format!("/{realm_id}/g/{group_id}/admin/config")]
        }
        AdminDocumentOperation::DisplayNameSet { .. }
        | AdminDocumentOperation::GroupLocationSet { .. }
        | AdminDocumentOperation::GroupDeleted { .. } => vec![
            format!("/{realm_id}/g/{group_id}/admin"),
            format!("/{realm_id}/admin/groups"),
        ],
        AdminDocumentOperation::GroupCreated { .. } => unreachable!(),
        _ => unreachable!("group authority only receives group operations"),
    };
    let allowed = paths.iter().any(|path| {
        has_write_permission(
            event.actor.user_id,
            path,
            realm_roles.iter().chain(&author_roles),
        )
    });
    Ok(if allowed {
        AdminEventValidation::Accepted
    } else {
        AdminEventValidation::Rejected("actor lacked group write authority".to_string())
    })
}

/// Validates one replicated administrative event. Authority comes from the
/// origin's signature, never the transport publisher: a relay may carry an
/// origin's event but cannot forge, re-target, or re-actor it.
pub fn validate_admin_event(
    rows: &mut PlanRows,
    plan: &ValidateAdminPlan,
    cache: &mut Option<Arc<ConfigSnapshot>>,
) -> Step<AdminEventValidation> {
    let reject = |reason: &str| Ok(AdminEventValidation::Rejected(reason.to_string()));
    let invalid = |reason: &str| Ok(AdminEventValidation::Invalid(reason.to_string()));
    let (target, event) = (&plan.target, &plan.event);

    let admission = validate_admin_envelope(plan);
    if !matches!(admission, AdminEventValidation::Accepted) {
        return Ok(admission);
    }

    let family = AdminOperationFamily::of(&event.op);

    if !family_matches_targets(family, target, &event.target) {
        return invalid("operation, sync target, and admin event target do not match");
    }
    if let Err(reason) = validate_event_scope(event) {
        return invalid(&reason);
    }
    if event.actor.realm_id != plan.realm_id {
        return invalid("admin event belongs to another realm");
    }

    let mut shape = validate_shape(family, event, rows.now_ms() / 1_000);
    if event.known_clocks.is_some() != event.target.names_clocks() {
        shape = Err("admin event does not name what its target is judged by".to_string());
    }
    if let Err(reason) = shape {
        // The clock must not pass events that are not here yet, and the search needs all of them.
        let state = reducer_state(rows, &event.target)?;
        let known = event.known_clocks.clone().unwrap_or_default();
        let here = observed_here(state.as_ref(), plan)
            && realm_snapshot(rows, &mut None, plan.realm_id, &known)?.covers(&known);
        if family != AdminOperationFamily::Distribution && !here {
            return Ok(AdminEventValidation::Waiting);
        }
        return reject(&reason);
    }

    let previous_state = match family {
        AdminOperationFamily::RealmConfig => {
            let AdminDocumentTarget::RealmConfig {
                realm_id: event_realm_id,
            } = event.target
            else {
                return reject("admin event target is not a realm config");
            };
            let snapshot = config_snapshot(rows, cache, event_realm_id)?;
            let state = snapshot.state.as_deref();
            if installed(state, event) {
                return Ok(AdminEventValidation::Accepted);
            }
            if !observed_here(state, plan) {
                return Ok(AdminEventValidation::Waiting);
            }
            let authorized = validate_config_authority(snapshot.config.as_deref(), event, state);
            if !matches!(authorized, AdminEventValidation::Accepted) {
                return Ok(authorized);
            }
            state.cloned()
        }
        family => {
            // All rows come in one read, so the states are decoded in one replay.
            rows.want(target.storage_keyspace(), target.storage_key());
            if let AdminDocumentTarget::Group { group_id } = event.target {
                rows.want(GROUP_KEYSPACE, group_id.to_bytes().to_vec());
            }
            if cache.is_none() && family != AdminOperationFamily::Distribution {
                want_realm(rows, plan.realm_id);
            }
            let previous_state = reducer_state(rows, &event.target)?;
            if installed(previous_state.as_ref(), event) {
                return Ok(AdminEventValidation::Accepted);
            }
            let state = previous_state.as_ref();
            // Distribution snapshots have rules of their own for a publisher not known yet.
            let authorized = if family == AdminOperationFamily::Distribution {
                validate_distribution_authority(rows, event)?
            } else {
                let known = event.known_clocks.clone().unwrap_or_default();
                let realm = realm_snapshot(rows, cache, plan.realm_id, &known)?;
                if !observed_here(state, plan) || !realm.covers(&known) {
                    return Ok(AdminEventValidation::Waiting);
                }
                match family {
                    AdminOperationFamily::RealmAuthorization => {
                        validate_realm_authority(rows, event, state, &realm)?
                    }
                    AdminOperationFamily::Group => {
                        validate_group_authority(rows, event, state, &realm)?
                    }
                    _ => validate_user_authority(rows, event, state, &realm)?,
                }
            };
            if !matches!(authorized, AdminEventValidation::Accepted) {
                return Ok(authorized);
            }
            previous_state
        }
    };

    if previous_state
        .as_ref()
        .is_some_and(|state| state.target != event.target)
    {
        return reject("stored admin reducer state has the wrong target");
    }
    if let AdminDocumentOperation::ConfigTokenRevoked { token_hash, .. } = &event.op {
        let now_secs = rows.now_ms() / 1_000;
        if revocation_origin_full(previous_state.as_ref(), event, token_hash, now_secs) {
            return reject("revocation origin reached its live revocation cap");
        }
        return Ok(AdminEventValidation::Accepted);
    }

    accept_reducer_event(previous_state, event)
}

/// Shared admission prerequisites for every replicated admin event: the topic binding, origin
/// signature, actor pairing, and observed clock, but not who brought it. `Accepted` means the event
/// is one of its origin and may reach its family decision.
fn validate_admin_envelope(plan: &ValidateAdminPlan) -> AdminEventValidation {
    let ValidateAdminPlan {
        target,
        event,
        placement,
        signature: origin_signature,
        ..
    } = plan;
    let (topic_id, realm_id) = (plan.topic_id, plan.realm_id);
    let reject = |reason: &str| AdminEventValidation::Invalid(reason.to_string());

    if target.sync_topic_id(realm_id, placement) != topic_id {
        return reject("document sync target does not belong to the reconciled topic");
    }
    if event.origin_node_id != event.actor.node_id {
        return reject("event origin node does not match its actor node");
    }
    if !event.origin_signed(placement, origin_signature) {
        return reject("admin event is not signed by its origin node");
    }
    if event.actor.user_id.realm_id != event.actor.realm_id
        && !foreign_actor_allowed(event, realm_id)
    {
        return reject("actor user and actor realm do not match");
    }
    if event.event_id.is_nil() || event.origin_seq == 0 {
        return reject("event id and origin sequence must be non-zero");
    }
    if event
        .observed
        .sequence_for(&event.origin_node_id)
        .checked_add(1)
        != Some(event.origin_seq)
    {
        return reject("event origin sequence does not follow its observed clock");
    }
    AdminEventValidation::Accepted
}

fn config_snapshot(
    rows: &mut PlanRows,
    cache: &mut Option<Arc<ConfigSnapshot>>,
    realm_id: RealmId,
) -> Step<Arc<ConfigSnapshot>> {
    if let Some(snapshot) = cache.as_ref().filter(|cached| cached.realm_id == realm_id) {
        return Ok(snapshot.clone());
    }
    let config = shared_config(rows, realm_id)?;
    let state = reducer_state(rows, &AdminDocumentTarget::RealmConfig { realm_id })?;
    let snapshot = Arc::new(ConfigSnapshot {
        realm_id,
        config,
        state: state.map(Arc::new),
        rights: None,
    });
    *cache = Some(snapshot.clone());
    Ok(snapshot)
}

/// The snapshot with the state of the realm roles. One that covers what an event names is good for
/// its verdict even when it is old; else it is read again.
pub fn realm_snapshot(
    rows: &mut PlanRows,
    cache: &mut Option<Arc<ConfigSnapshot>>,
    realm_id: RealmId,
    known: &KnownClocks,
) -> Step<Arc<ConfigSnapshot>> {
    if let Some(snapshot) = cache.as_ref().filter(|cached| cached.realm_id == realm_id)
        && snapshot.rights.is_some()
        && snapshot.covers(known)
    {
        return Ok(snapshot.clone());
    }
    want_realm(rows, realm_id);
    let config = config_snapshot(rows, &mut None, realm_id)?;
    let stored = realm_authorization(rows, realm_id)?.map(|stored| stored.roles);
    let state = reducer_state(rows, &AdminDocumentTarget::Realm { realm_id })?;
    let rights = RightsSnapshot {
        roles: Arc::new(stored.unwrap_or_default()),
        state: state.map(Arc::new),
    };
    let snapshot = Arc::new(ConfigSnapshot {
        rights: Some(rights),
        ..(*config).clone()
    });
    *cache = Some(snapshot.clone());
    Ok(snapshot)
}

/// Asks for the rows of a [`realm_snapshot`].
fn want_realm(rows: &mut PlanRows, realm_id: RealmId) {
    let config = DocumentTarget::RealmConfig { realm_id };
    let rights = DocumentTarget::RealmAuthorization { realm_id };
    for target in [config, rights] {
        rows.want(target.storage_keyspace(), target.storage_key());
    }
    let config = AdminDocumentTarget::RealmConfig { realm_id };
    let rights = AdminDocumentTarget::Realm { realm_id };
    for target in [config, rights] {
        rows.want(DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target));
    }
}

/// Whether this node took in every event the event names of its own document, counted or refused.
/// The checked ones that apply together with it are here too.
fn observed_here(state: Option<&AdminDocumentState>, plan: &ValidateAdminPlan) -> bool {
    let missing = (plan.event.observed.origins.iter())
        .filter(|(origin, number)| plan.ahead.sequence_for(origin) < **number)
        .map(|(origin, number)| (*origin, *number));
    let missing = AdminDocumentClock {
        origins: missing.collect(),
    };
    covered(state, &missing)
}

fn covered(state: Option<&AdminDocumentState>, clock: &AdminDocumentClock) -> bool {
    match state {
        Some(state) => state.clock.covers(clock),
        None => clock.origins.is_empty(),
    }
}

/// Whether the event already counts here. A pass that lost its last commit reads its events again,
/// and a later one of them may have taken the author's right.
fn installed(state: Option<&AdminDocumentState>, event: &AdminDocumentEvent) -> bool {
    state.is_some_and(|state| {
        state.target == event.target && state.applied_event_ids.contains(&event.event_id)
    })
}

/// Whether the reducer accepts the event; a rejected reduction is malformed
/// input, never a family authority decision.
fn accept_reducer_event(
    previous_state: Option<AdminDocumentState>,
    event: &AdminDocumentEvent,
) -> Step<AdminEventValidation> {
    let mut reducer_state =
        previous_state.unwrap_or_else(|| AdminDocumentState::new(event.target.clone()));
    match reducer_state.apply(event) {
        Ok(_) => Ok(AdminEventValidation::Accepted),
        Err(error) => Ok(AdminEventValidation::Rejected(format!(
            "admin operation is malformed: {error}"
        ))),
    }
}
