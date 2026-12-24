//! Checks replicated admin events against the realm config, group rights and their shape.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::distribution::validate_distribution_authority;
use super::reads::{
    group_authorization, realm_authorization, realm_config, reducer_state, shared_config,
};
use super::{ApplyError, Step, invalid};
use crate::admin_checks::{
    AdminOperationFamily, family_matches_targets, foreign_actor_allowed, has_write_permission,
    origin_may_publish, revocation_origin_full, service_owner, validate_event_scope,
    validate_shape,
};
use crate::admin_documents::{
    AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
    AdminRoleDefinition, KnownClocks,
};
use crate::config_authority::{AdminEventValidation, validate_config_authority};
use crate::deferred_topics::DocumentSyncDependency;
use crate::document::DocumentTarget;
use crate::keyspaces::{ADMIN_WAITING_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE};
use crate::operation::TransactionMode;
use crate::reducer::AdminDocumentState;
use crate::row_plan::{PlanRows, Planned, RowPlan};
use crate::storage_entries::reducer_state_key;
use crate::structs::identity::auth::Role;
use crate::structs::identity::group::{Group, GroupAuthorizationDocument};
use crate::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use crate::structs::identity::user::User;
use crate::structs::placement::record::PlacementRef;
use crate::types::{Key, RoleId};
use crate::user::validation::{MERGED_INTO_ATTRIBUTE, MERGED_PREFIX};

/// The realm config, its reducer state and that of the realm roles, read once for a batch of admin
/// events. Decoding them per event would be quadratic, and a buffered run applies nothing.
#[derive(Clone, Debug, PartialEq)]
pub struct ConfigSnapshot {
    realm_id: RealmId,
    config: Option<Arc<RealmConfigDocument>>,
    state: Option<Arc<AdminDocumentState>>,
    /// Read only for the changes that name their clock.
    rights: Option<Option<Arc<AdminDocumentState>>>,
}

impl ConfigSnapshot {
    /// Whether every event `known` names of the realm config and the realm roles was taken in.
    fn covers(&self, known: &KnownClocks) -> bool {
        let rights = self.rights.iter().flatten().next();
        covered(self.state.as_deref(), &known.nodes)
            && covered(rights.map(Arc::as_ref), &known.rights)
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
        // A snapshot from outside this transaction could hold old rights.
        let mut cache = None;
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
) -> Step<AdminEventValidation> {
    let AdminDocumentTarget::Realm { realm_id } = event.target else {
        return Ok(AdminEventValidation::Rejected(
            "admin event target is not a realm authorization document".to_string(),
        ));
    };
    let current_config = realm_config(rows, realm_id)?;
    if let Some(config) = current_config.as_ref() {
        if config.realm_id != realm_id {
            return Ok(AdminEventValidation::Rejected(
                "stored realm config has the wrong realm".to_string(),
            ));
        }
        if !matches!(
            config.node_kind(&event.origin_node_id),
            Some(RealmNodeKind::Management)
        ) {
            return Ok(AdminEventValidation::Rejected(
                "event origin is not a current management node".to_string(),
            ));
        }
        let stored = realm_authorization(rows, realm_id)?.map(|auth| auth.roles);
        let stored = stored.unwrap_or_default();
        let first = AdminDocumentState::new(event.target.clone());
        let state = previous_state.unwrap_or(&first);
        return Ok(match realm_author_allowed(state, &stored, event) {
            true => AdminEventValidation::Accepted,
            false => AdminEventValidation::Rejected(
                "actor lacked realm administrator authority".to_string(),
            ),
        });
    }

    let current_auth = realm_authorization(rows, realm_id)?;
    let bootstrap = previous_state.is_none()
        && current_auth.is_none()
        && event.actor.user_id.is_nil_in(realm_id)
        && matches!(
            &event.op,
            AdminDocumentOperation::RealmRoleCreated { role }
                if !role.role_id.is_nil()
                    && role.name == "realm_admin"
                    && role.permissions == BTreeMap::from([(
                        format!("/{realm_id}/admin/**"),
                        crate::structs::identity::auth::Permission::WRITE,
                    )])
        );
    Ok(if bootstrap {
        AdminEventValidation::Accepted
    } else {
        AdminEventValidation::Deferred {
            dependency: Some(DocumentSyncDependency::RealmConfig(realm_id)),
            reason: "current realm config is unavailable".to_string(),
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

pub fn validate_user_authority(
    rows: &mut PlanRows,
    event: &AdminDocumentEvent,
    previous_state: Option<&AdminDocumentState>,
) -> Step<AdminEventValidation> {
    let AdminDocumentTarget::User { user_id } = event.target else {
        return Ok(AdminEventValidation::Rejected(
            "admin event target is not a user".to_string(),
        ));
    };
    let realm_id = user_id.realm_id;
    let Some(config) = realm_config(rows, realm_id)? else {
        return Ok(AdminEventValidation::Deferred {
            dependency: Some(DocumentSyncDependency::RealmConfig(realm_id)),
            reason: "current realm config is unavailable".to_string(),
        });
    };
    if config.realm_id != realm_id {
        return Ok(AdminEventValidation::Rejected(
            "stored realm config has the wrong realm".to_string(),
        ));
    }
    let Some(origin_kind) = config
        .node_kind(&event.origin_node_id)
        .filter(|kind| kind.is_sync_eligible())
    else {
        return Ok(AdminEventValidation::Rejected(
            "user admin event origin is not a publisher-capable realm node".to_string(),
        ));
    };

    let current_user = rows
        .read(
            DocumentTarget::User { user_id }.storage_keyspace(),
            DocumentTarget::User { user_id }.storage_key(),
        )?
        .map(|bytes| User::from_bytes(&bytes))
        .transpose()
        .map_err(invalid)?;
    if current_user
        .as_ref()
        .is_some_and(|user| user.user_id != user_id)
    {
        return Ok(AdminEventValidation::Rejected(
            "stored user identity does not match the event".to_string(),
        ));
    }

    // Merge pointers move logins between accounts, so only a management node's merge sets them,
    // never a self-service or other attribute change.
    let merge_key = match &event.op {
        AdminDocumentOperation::UserAttributeSet { key, .. }
        | AdminDocumentOperation::UserAttributeRemoved { key } => {
            key == MERGED_INTO_ATTRIBUTE || key.starts_with(MERGED_PREFIX)
        }
        _ => false,
    };
    if merge_key && !matches!(origin_kind, RealmNodeKind::Management) {
        return Ok(AdminEventValidation::Rejected(
            "merge attributes come only from a management node's merge".to_string(),
        ));
    }
    let self_service = event.actor.user_id == user_id;
    // Only the account owner links a login; the owner or a realm administrator unlinks it.
    let alias = matches!(
        event.op,
        AdminDocumentOperation::UserAliasAdded { .. }
            | AdminDocumentOperation::UserAliasRemoved { .. }
    );
    let management_bootstrap = !alias
        && event.actor.user_id.is_nil_in(realm_id)
        && matches!(origin_kind, RealmNodeKind::Management)
        && event.origin_seq <= 2
        && previous_state.is_none_or(|state| {
            state
                .clock
                .origins
                .keys()
                .all(|origin| *origin == event.origin_node_id)
        });
    let realm_admin = if self_service
        || management_bootstrap
        || matches!(event.op, AdminDocumentOperation::UserAliasAdded { .. })
    {
        false
    } else {
        let Some(auth) = realm_authorization(rows, realm_id)? else {
            return Ok(AdminEventValidation::Deferred {
                dependency: Some(DocumentSyncDependency::RealmAuthorization(realm_id)),
                reason: "realm authorization state is unavailable".to_string(),
            });
        };
        if auth.realm_id != realm_id {
            return Ok(AdminEventValidation::Rejected(
                "stored realm authorization has the wrong realm".to_string(),
            ));
        }
        has_write_permission(
            event.actor.user_id,
            &format!("/{realm_id}/admin/u/{user_id}"),
            auth.roles.values(),
        )
    };
    let group_admin = if self_service || management_bootstrap || realm_admin || alias {
        false
    } else if let Some(group_id) = service_owner(event, previous_state, current_user.as_ref()) {
        let Some(auth) = group_authorization(rows, group_id)? else {
            return Ok(AdminEventValidation::Deferred {
                dependency: Some(DocumentSyncDependency::GroupAuthorization(group_id)),
                reason: "group authorization state is unavailable".to_string(),
            });
        };
        has_write_permission(
            event.actor.user_id,
            &format!("/{realm_id}/g/{group_id}/admin"),
            auth.roles.values(),
        )
    } else {
        false
    };
    if !self_service && !management_bootstrap && !realm_admin && !group_admin {
        return Ok(AdminEventValidation::Rejected(
            "actor lacks current user write authority".to_string(),
        ));
    }

    Ok(AdminEventValidation::Accepted)
}

pub fn validate_group_authority(
    rows: &mut PlanRows,
    event: &AdminDocumentEvent,
    previous_state: Option<&AdminDocumentState>,
) -> Step<AdminEventValidation> {
    let AdminDocumentTarget::Group { group_id } = event.target else {
        return Ok(AdminEventValidation::Rejected(
            "admin event target is not a group".to_string(),
        ));
    };
    let realm_id = event.actor.realm_id;
    let Some(config) = realm_config(rows, realm_id)? else {
        return Ok(AdminEventValidation::Deferred {
            dependency: Some(DocumentSyncDependency::RealmConfig(realm_id)),
            reason: "current realm config is unavailable".to_string(),
        });
    };
    if config.realm_id != realm_id || !origin_may_publish(&config, &event.origin_node_id) {
        return Ok(AdminEventValidation::Rejected(
            "group admin event origin is not a publisher-capable realm node".to_string(),
        ));
    }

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

    let Some(group) = group else {
        return Ok(AdminEventValidation::Deferred {
            dependency: None,
            reason: "group does not exist".to_string(),
        });
    };
    if group.group_id != group_id || group.realm_id != realm_id || group.owner.realm_id != realm_id
    {
        return Ok(AdminEventValidation::Rejected(
            "stored group identity does not match the event".to_string(),
        ));
    }
    if let AdminDocumentOperation::GroupDeleted { certificate } = &event.op
        && certificate.plan.owner != group.owner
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
        if certificate.plan.matches_config(&config)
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
        if let Some(existing) = previous_state
            .into_iter()
            .flat_map(|state| state.join_requests())
            .find(|entry| entry.request.request_id == request.request_id)
            && existing.request != *request
        {
            return Ok(AdminEventValidation::Rejected(
                "membership request identity is immutable".into(),
            ));
        }
        return Ok(AdminEventValidation::Accepted);
    }
    if let AdminDocumentOperation::GroupJoinDecided { decision } = &event.op {
        let Some(previous) = previous_state else {
            return Ok(AdminEventValidation::Deferred {
                dependency: None,
                reason: "membership request is unavailable".into(),
            });
        };
        let Some(request) = previous
            .join_requests()
            .into_iter()
            .find(|entry| entry.request.request_id == decision.request_id)
        else {
            return Ok(AdminEventValidation::Deferred {
                dependency: None,
                reason: "membership request is unavailable".into(),
            });
        };
        if request.request.user_id != decision.user_id {
            return Ok(AdminEventValidation::Rejected(
                "decision requester does not match the request".into(),
            ));
        }
        if !previous.applied_event_ids.contains(&event.event_id) {
            let path = crate::join_request::decision_path(decision.request_id);
            let observed = previous
                .user_subject_ids
                .get(&path)
                .is_some_and(|version| event.observed.observes(&version.dot))
                || previous.conflicts.get(&path).is_some_and(|conflict| {
                    conflict
                        .values
                        .iter()
                        .any(|value| event.observed.observes(&value.dot))
                });
            if observed {
                return Ok(AdminEventValidation::Rejected(
                    "membership request was already decided".into(),
                ));
            }
        }
        if decision.kind == crate::join_request::JoinDecisionKind::Withdrawn {
            return Ok(if decision.user_id == event.actor.user_id {
                AdminEventValidation::Accepted
            } else {
                AdminEventValidation::Rejected("only the requester may withdraw".into())
            });
        }
    }
    if group.owner == event.actor.user_id {
        return Ok(AdminEventValidation::Accepted);
    }
    if matches!(
        &event.op,
        AdminDocumentOperation::GroupAssignmentRemoved { user_id, .. }
            if *user_id == event.actor.user_id
    ) {
        return Ok(AdminEventValidation::Accepted);
    }

    let realm_auth = realm_authorization(rows, realm_id)?;
    let group_auth = rows
        .read(
            DocumentTarget::GroupAuthorization { group_id }.storage_keyspace(),
            DocumentTarget::GroupAuthorization { group_id }.storage_key(),
        )?
        .map(|bytes| GroupAuthorizationDocument::from_bytes(&bytes))
        .transpose()
        .map_err(invalid)?;
    let Some(group_auth) = group_auth else {
        return Ok(AdminEventValidation::Rejected(
            "group authorization state is unavailable".to_string(),
        ));
    };
    let Some(realm_auth) = realm_auth else {
        return Ok(AdminEventValidation::Deferred {
            dependency: Some(DocumentSyncDependency::RealmAuthorization(realm_id)),
            reason: "realm authorization state is unavailable".to_string(),
        });
    };
    if realm_auth.realm_id != realm_id || group_auth.group_id != group_id {
        return Ok(AdminEventValidation::Rejected(
            "stored authorization identity does not match the group".to_string(),
        ));
    }
    // The group's own roles count as the author had seen them, so every node gives one verdict.
    let first = AdminDocumentState::new(event.target.clone());
    let author_roles = previous_state.unwrap_or(&first).roles_known(
        event.actor.user_id,
        &group_auth.roles,
        &event.observed,
    );
    // An account merge hands each role of the merged account to the surviving account; only a
    // management node merges, after both accounts proved a fresh login.
    if let AdminDocumentOperation::GroupAssignmentAdded { role_id, .. } = &event.op
        && matches!(
            config.node_kind(&event.origin_node_id),
            Some(RealmNodeKind::Management)
        )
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
            realm_auth.roles.values().chain(&author_roles),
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
    let (target, event) = (&plan.target, &plan.event);

    let admission = validate_admin_envelope(plan);
    if !matches!(admission, AdminEventValidation::Accepted) {
        return Ok(admission);
    }

    let family = AdminOperationFamily::of(&event.op);

    if !family_matches_targets(family, target, &event.target) {
        return reject("operation, sync target, and admin event target do not match");
    }
    if let Err(reason) = validate_event_scope(event) {
        return reject(&reason);
    }

    if let Err(reason) = validate_shape(family, event, rows.now_ms() / 1_000) {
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
            let previous_state = reducer_state(rows, &event.target)?;
            if installed(previous_state.as_ref(), event) {
                return Ok(AdminEventValidation::Accepted);
            }
            // Distribution snapshots have rules of their own for a publisher not known yet.
            if family != AdminOperationFamily::Distribution {
                let here = observed_here(previous_state.as_ref(), plan);
                if !here || !realm_here(rows, cache, plan)? {
                    return Ok(AdminEventValidation::Waiting);
                }
            }
            let authorized = match family {
                AdminOperationFamily::RealmAuthorization => {
                    validate_realm_authority(rows, event, previous_state.as_ref())?
                }
                AdminOperationFamily::Group => {
                    validate_group_authority(rows, event, previous_state.as_ref())?
                }
                AdminOperationFamily::Distribution => validate_distribution_authority(rows, event)?,
                _ => validate_user_authority(rows, event, previous_state.as_ref())?,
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
fn realm_snapshot(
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
    let rights = AdminDocumentTarget::Realm { realm_id };
    rows.want(DOCUMENT_STATE_KEYSPACE, reducer_state_key(&rights));
    let mut fresh = None;
    let config = config_snapshot(rows, &mut fresh, realm_id)?;
    let rights = reducer_state(rows, &rights)?.map(Arc::new);
    let snapshot = Arc::new(ConfigSnapshot {
        rights: Some(rights),
        ..(*config).clone()
    });
    *cache = Some(snapshot.clone());
    Ok(snapshot)
}

/// Whether this node took in every event of the realm config and the realm roles that the event
/// names, counted or refused.
fn realm_here(
    rows: &mut PlanRows,
    cache: &mut Option<Arc<ConfigSnapshot>>,
    plan: &ValidateAdminPlan,
) -> Step<bool> {
    let Some(known) = &plan.event.known_clocks else {
        return Ok(true);
    };
    Ok(realm_snapshot(rows, cache, plan.realm_id, known)?.covers(known))
}

/// The same for the document the event changes, with the events that apply together with it.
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
