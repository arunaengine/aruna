//! Decides who may merge and what moves from the merged account to the surviving one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::MergeError;
use aruna_core::structs::identity::auth::{Permission, Role};
use aruna_core::structs::identity::user::User;
use aruna_core::types::RoleId;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{
    MAX_USER_ATTRIBUTES, counted_attributes, is_reserved_attribute,
};
use std::collections::{BTreeSet, HashMap};

/// Refuses accounts that may not merge; `Ok(true)` when `merged` already merged into `survivor`.
pub(super) fn check_accounts(survivor: &User, merged: &User) -> Result<bool, MergeError> {
    if merged.merged_into() == Some(survivor.user_id) {
        return Ok(true);
    }
    if survivor.user_id == merged.user_id {
        return Err(MergeError::SameAccount);
    }
    if survivor.user_id.realm_id != merged.user_id.realm_id {
        return Err(MergeError::OtherRealm);
    }
    if survivor.is_deactivated() || merged.is_deactivated() {
        return Err(MergeError::Inactive);
    }
    if survivor.service_group().is_some() || merged.service_group().is_some() {
        return Err(MergeError::ServiceAccount);
    }
    Ok(false)
}

/// Per document: the roles handed to the survivor, then the roles `merged` loses there. It keeps a
/// deny that limits neither account yet, as the grant for it may still arrive.
type Handover = (Vec<RoleId>, Vec<RoleId>);

/// The roles of `merged` per document and those handed to `survivor`, realm first: grants above
/// the survivor's level and every deny of `merged` overlapping one. A handed deny overlapping any
/// survivor grant (`others` are documents without a `merged` role) is refused, naming its role.
pub(super) fn hand_over(
    documents: &[&HashMap<RoleId, Role>],
    others: &[&HashMap<RoleId, Role>],
    survivor: UserId,
    merged: UserId,
) -> Result<Vec<Handover>, MergeError> {
    let holds = |user: UserId| {
        documents
            .iter()
            .flat_map(|roles| roles.values())
            .filter(move |role| role.assigned_users.contains(&user))
    };
    let mut own = HashMap::<&str, u8>::new();
    for (path, permission) in holds(survivor).flat_map(|role| role.permissions.iter()) {
        let best = own.entry(path.as_str()).or_default();
        *best = (*best).max(level(permission));
    }
    let grants_more = |role: &Role| {
        role.permissions.iter().any(|(path, permission)| {
            level(permission) > own.get(path.as_str()).copied().unwrap_or_default()
        })
    };
    let mut plans: Vec<(Vec<RoleId>, Vec<RoleId>)> = documents
        .iter()
        .map(|roles| {
            let mut held: Vec<RoleId> = roles
                .iter()
                .filter(|(_, role)| role.assigned_users.contains(&merged))
                .map(|(role_id, _)| *role_id)
                .collect();
            held.sort();
            let handed = held
                .iter()
                .copied()
                .filter(|role_id| grants_more(&roles[role_id]))
                .collect();
            (handed, held)
        })
        .collect();
    let granted: Vec<&str> = documents
        .iter()
        .zip(&plans)
        .flat_map(|(roles, (handed, _))| handed.iter().map(|role_id| &roles[role_id]))
        .flat_map(|role| grant_paths(role))
        .collect();
    let own_grants = held_grants(documents, others, survivor);
    let limits_own = |role: &Role| {
        (deny_paths(role).iter()).any(|deny| own_grants.iter().any(|grant| overlaps(deny, grant)))
    };
    for (roles, (handed, held)) in documents.iter().zip(plans.iter_mut()) {
        for role_id in held.iter() {
            let denies = deny_paths(&roles[role_id]);
            if !handed.contains(role_id)
                && denies
                    .iter()
                    .any(|deny| granted.iter().any(|grant| overlaps(deny, grant)))
            {
                handed.push(*role_id);
            }
        }
        handed.sort();
        held.retain(|role_id| {
            let role = &roles[role_id];
            handed.contains(role_id) || !grant_paths(role).is_empty() || limits_own(role)
        });
    }
    for (roles, (handed, _)) in documents.iter().zip(&plans) {
        for role in handed.iter().map(|role_id| &roles[role_id]) {
            if limits_own(role) {
                return Err(MergeError::RoleConflict(role.name.clone()));
            }
        }
    }
    Ok(plans)
}

/// Refuses a repeat while a deny of `merged` that arrived late overlaps a grant of `survivor`: the
/// first merge may have handed over just that grant.
pub(super) fn refuse_late(
    documents: &[&HashMap<RoleId, Role>],
    others: &[&HashMap<RoleId, Role>],
    survivor: UserId,
    merged: UserId,
) -> Result<(), MergeError> {
    let grants = held_grants(documents, others, survivor);
    let limits = |role: &&Role| {
        (deny_paths(role).iter()).any(|deny| grants.iter().any(|grant| overlaps(deny, grant)))
    };
    let mut roles = documents.iter().flat_map(|roles| roles.values());
    match roles.find(|role| role.assigned_users.contains(&merged) && limits(role)) {
        Some(role) => Err(MergeError::RoleConflict(role.name.clone())),
        None => Ok(()),
    }
}

fn held_grants<'a>(
    documents: &[&'a HashMap<RoleId, Role>],
    others: &[&'a HashMap<RoleId, Role>],
    user: UserId,
) -> Vec<&'a str> {
    documents
        .iter()
        .chain(others)
        .flat_map(|roles| roles.values())
        .filter(|role| role.assigned_users.contains(&user))
        .flat_map(grant_paths)
        .collect()
}

fn grant_paths(role: &Role) -> Vec<&str> {
    role.permissions
        .iter()
        .filter(|(_, permission)| **permission != Permission::DENY)
        .map(|(path, _)| path.as_str())
        .collect()
}

fn deny_paths(role: &Role) -> Vec<&str> {
    role.permissions
        .iter()
        .filter(|(_, permission)| **permission == Permission::DENY)
        .map(|(path, _)| path.as_str())
        .collect()
}

/// Whether two path patterns may match a common path, judged by their literal prefixes; it
/// errs towards an overlap, so a doubtful deny is kept or refused, never dropped.
fn overlaps(left: &str, right: &str) -> bool {
    let literal = |pattern: &'_ str| {
        pattern
            .split(['*', '?', '[', ']', '{', '}', '\\'])
            .next()
            .unwrap_or_default()
            .to_string()
    };
    let (left, right) = (literal(left), literal(right));
    left.starts_with(&right) || right.starts_with(&left)
}

/// Grant levels; a deny never counts as a grant and is handled apart.
fn level(permission: &Permission) -> u8 {
    match permission {
        Permission::DENY => 0,
        Permission::READ => 1,
        Permission::WRITE => 2,
    }
}

/// Attributes of `merged` that `survivor` lacks, in key order, as many as fit the survivor's
/// budget, and the keys of those that did not fit. Reserved ones never move.
pub(super) fn copied_attributes(
    survivor: &User,
    merged: &User,
) -> (Vec<(String, String)>, Vec<String>) {
    let mut copied: Vec<_> = merged
        .attributes
        .iter()
        .filter(|(key, _)| !is_reserved_attribute(key) && !survivor.attributes.contains_key(*key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    copied.sort();
    let room = MAX_USER_ATTRIBUTES.saturating_sub(counted_attributes(survivor.attributes.keys()));
    let skipped = copied
        .split_off(room.min(copied.len()))
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    (copied, skipped)
}

/// The logins of other realms linked to `user`, in id order.
pub(super) fn linked_logins(user: &User) -> Vec<UserId> {
    let logins = user.alias_user_ids.iter().copied();
    let mut logins: Vec<_> = logins
        .filter(|alias| alias.realm_id != user.user_id.realm_id)
        .collect();
    logins.sort();
    logins
}

/// The owners of one subject once it moved from `merged` to `survivor`.
pub(super) fn moved_claims(
    mut claims: BTreeSet<UserId>,
    survivor: UserId,
    merged: UserId,
) -> BTreeSet<UserId> {
    claims.remove(&merged);
    claims.insert(survivor);
    claims
}
