//! Picks the recipients of a resource event or a watch event notification.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::id_mint::IdMint;
use crate::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationRecord, ResourceEvent,
};
use crate::structs::execution::notification_watch::{
    WatchEvent, WatchSubscription, watch_notification_id, watch_path_matches,
};
use crate::structs::identity::group::GroupAuthorizationDocument;
use crate::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use crate::user::id::UserId;

pub fn group_admin_ids(auth_doc: &GroupAuthorizationDocument) -> Vec<UserId> {
    let mut ids: Vec<UserId> = auth_doc
        .roles
        .values()
        .filter(|role| role.name == "admin")
        .flat_map(|role| role.assigned_users.iter().copied())
        .filter(|id| !id.is_nil())
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

pub fn realm_admin_ids(auth_doc: &RealmAuthorizationDocument) -> Vec<UserId> {
    let mut ids: Vec<UserId> = auth_doc
        .roles
        .values()
        .filter(|role| role.name == "realm_admin")
        .flat_map(|role| role.assigned_users.iter().copied())
        .filter(|id| !id.is_nil())
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

pub struct RoutingContext<'a> {
    pub group_auth: Option<&'a GroupAuthorizationDocument>,
    pub realm_auth: Option<&'a RealmAuthorizationDocument>,
    /// The serving realm; users of other realms have no inbox here and get no record.
    pub realm_id: RealmId,
}

pub fn route_resource_event(
    event: &ResourceEvent,
    ctx: RoutingContext<'_>,
    now_ms: u64,
    ids: &mut IdMint,
) -> Vec<NotificationRecord> {
    let realm_id = ctx.realm_id;
    let mut records = Vec::new();
    match event {
        ResourceEvent::GroupJoinRequested {
            group_id,
            request_id,
            actor_user_id,
        } => {
            if let Some(group_auth) = ctx.group_auth {
                for admin in group_admin_ids(group_auth) {
                    if admin == *actor_user_id || admin.is_nil() {
                        continue;
                    }
                    records.push(NotificationRecord::new(
                        ids.mint(now_ms),
                        admin,
                        NotificationClass::Direct,
                        NotificationKind::GroupJoinRequested {
                            group_id: *group_id,
                            request_id: *request_id,
                            actor_user_id: *actor_user_id,
                        },
                        now_ms,
                    ));
                }
            }
        }
        ResourceEvent::GroupMemberAdded {
            group_id,
            affected_user,
            actor_user_id,
        } => {
            if affected_user != actor_user_id {
                records.push(NotificationRecord::new(
                    ids.mint(now_ms),
                    *affected_user,
                    NotificationClass::Direct,
                    NotificationKind::AddedToGroup {
                        group_id: *group_id,
                        actor_user_id: *actor_user_id,
                    },
                    now_ms,
                ));
            }
            if let Some(group_auth) = ctx.group_auth {
                for admin in group_admin_ids(group_auth) {
                    if admin == *affected_user || admin == *actor_user_id {
                        continue;
                    }
                    records.push(NotificationRecord::new(
                        ids.mint(now_ms),
                        admin,
                        NotificationClass::Direct,
                        NotificationKind::GroupMemberAdded {
                            group_id: *group_id,
                            member_user_id: *affected_user,
                            actor_user_id: *actor_user_id,
                        },
                        now_ms,
                    ));
                }
            }
        }
        ResourceEvent::GroupMemberRemoved {
            group_id,
            affected_user,
            actor_user_id,
        } => {
            if affected_user != actor_user_id {
                records.push(NotificationRecord::new(
                    ids.mint(now_ms),
                    *affected_user,
                    NotificationClass::Direct,
                    NotificationKind::RemovedFromGroup {
                        group_id: *group_id,
                        actor_user_id: *actor_user_id,
                    },
                    now_ms,
                ));
            }
        }
        ResourceEvent::SecretUseWidened {
            name,
            group_id,
            node_id,
            actor_user_id,
        } => {
            let mut managers = match (group_id, ctx.group_auth, ctx.realm_auth) {
                (Some(_), Some(group_auth), _) => group_admin_ids(group_auth),
                (None, _, Some(realm_auth)) => realm_admin_ids(realm_auth),
                _ => Vec::new(),
            };
            // The actor may manage through another role, such as a realm groups administrator.
            managers.push(*actor_user_id);
            managers.sort();
            managers.dedup();
            for manager in managers {
                records.push(NotificationRecord::new(
                    ids.mint(now_ms),
                    manager,
                    NotificationClass::Direct,
                    NotificationKind::SecretUseWidened {
                        name: name.clone(),
                        group_id: *group_id,
                        node_id: *node_id,
                        actor_user_id: *actor_user_id,
                    },
                    now_ms,
                ));
            }
        }
        ResourceEvent::NodeOnboarded { realm_id, node_id } => {
            if let Some(realm_auth) = ctx.realm_auth {
                for admin in realm_admin_ids(realm_auth) {
                    records.push(NotificationRecord::new(
                        ids.mint(now_ms),
                        admin,
                        NotificationClass::Direct,
                        NotificationKind::NodeOnboarded {
                            realm_id: *realm_id,
                            node_id: *node_id,
                        },
                        now_ms,
                    ));
                }
            }
        }
    }
    records.retain(|record| record.recipient.realm_id == realm_id);
    records
}

/// Expands an event for every matching subscription, including the actor's.
/// Record ids are deterministic in `(event_id, watch_id)`, so redelivery is
/// idempotent.
pub fn route_watch_event(
    event: &WatchEvent,
    subscriptions: &[WatchSubscription],
) -> Vec<NotificationRecord> {
    let mut records = Vec::new();
    for subscription in subscriptions {
        if subscription.created_at_ms > event.occurred_at_ms {
            continue;
        }
        if !watch_path_matches(event.kind, &event.path, &subscription.path_prefix) {
            continue;
        }
        if !subscription.event_mask.contains(event.kind) {
            continue;
        }
        records.push(NotificationRecord {
            notification_id: watch_notification_id(event.event_id, subscription.watch_id),
            recipient: subscription.owner,
            class: NotificationClass::Transient,
            kind: event.notification_kind(),
            created_at_ms: event.occurred_at_ms,
            read_at_ms: None,
            watch_authorization: Some(subscription.authorization.clone()),
        });
    }
    records
}

#[cfg(test)]
#[path = "notification_routing_tests.rs"]
mod pure_tests;
