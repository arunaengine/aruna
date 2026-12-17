//! Group record, the owner index key and the group authorization document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::errors::ConversionError;
use crate::id_mint::named_id;
use crate::permission_path::permission_pattern_matches;
use crate::structs::identity::auth::Actor;
use crate::structs::identity::auth::{Permission, Role};
use crate::structs::identity::realm::RealmId;
use crate::types::{GroupId, RoleId};
use crate::user::id::UserId;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct Group {
    pub display_name: String,
    pub group_id: GroupId,
    pub realm_id: RealmId,
    #[serde(serialize_with = "crate::ordered::set")]
    pub roles: HashSet<RoleId>,
    pub owner: UserId,
}

impl Group {
    pub fn to_bytes(&self, _actor: &Actor) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

/// Key in GROUP_OWNER_INDEX_KEYSPACE: owner storage key (realm + user ulid)
/// followed by the group id, so a prefix scan counts a user's owned groups.
pub fn owner_group_key(owner: UserId, group_id: GroupId) -> Vec<u8> {
    let mut bytes = owner.to_storage_key();
    bytes.extend_from_slice(&group_id.to_bytes());
    bytes
}

pub fn owner_group_prefix(owner: UserId) -> Vec<u8> {
    owner.to_storage_key()
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub struct GroupAuthorizationDocument {
    pub group_id: GroupId,
    #[serde(serialize_with = "crate::ordered::map")]
    pub roles: HashMap<RoleId, Role>,
    /// Deny-only CEL request policies scoped to this group, evaluated after the
    /// realm set. Either scope may deny; neither may grant.
    pub policies: Vec<crate::request_policy::RequestPolicy>,
}

impl GroupAuthorizationDocument {
    /// The admin, user and viewer roles of a new group; their ids follow from the group id.
    pub fn default_group_doc(user_id: UserId, realm_id: RealmId, group_id: GroupId) -> Self {
        let scope = group_id.to_bytes();
        let mut roles = HashMap::new();
        let admin = named_id(&scope, "admin");
        roles.insert(
            admin,
            Role {
                role_id: admin,
                name: "admin".to_string(),
                permissions: HashMap::from([(
                    format!("/{realm_id}/g/{group_id}/**"),
                    Permission::WRITE,
                )]),
                assigned_users: HashSet::from([(user_id)]),
            },
        );

        let user = named_id(&scope, "user");
        roles.insert(
            user,
            Role {
                role_id: user,
                name: "user".to_string(),
                assigned_users: HashSet::new(),
                permissions: HashMap::from([
                    (
                        format!("/{realm_id}/g/{group_id}/meta/**"),
                        Permission::WRITE,
                    ),
                    (
                        format!("/{realm_id}/g/{group_id}/data/**"),
                        Permission::WRITE,
                    ),
                    (
                        format!("/{realm_id}/g/{group_id}/admin/**"),
                        Permission::READ,
                    ),
                ]),
            },
        );

        let viewer = named_id(&scope, "viewer");
        roles.insert(
            viewer,
            Role {
                role_id: viewer,
                name: "viewer".to_string(),
                assigned_users: HashSet::new(),
                permissions: HashMap::from([
                    (
                        format!("/{realm_id}/g/{group_id}/meta/**"),
                        Permission::READ,
                    ),
                    (
                        format!("/{realm_id}/g/{group_id}/data/**"),
                        Permission::READ,
                    ),
                ]),
            },
        );
        GroupAuthorizationDocument {
            group_id,
            roles,
            policies: Vec::new(),
        }
    }

    /// Permission patterns of every role this user is assigned to, for callers
    /// that must reason about granted subtrees instead of a single path.
    pub fn user_permissions(&self, user_id: UserId) -> Vec<(String, Permission)> {
        self.roles
            .values()
            .filter(|role| role.assigned_users.contains(&user_id))
            .flat_map(|role| {
                role.permissions
                    .iter()
                    .map(|(pattern, permission)| (pattern.clone(), permission.clone()))
            })
            .collect()
    }

    /// Whether the user's roles here grant WRITE on the group's admin path, with DENY winning.
    pub fn is_admin(&self, realm_id: RealmId, user_id: UserId) -> bool {
        let path = format!("/{realm_id}/g/{}/admin", self.group_id);
        let mut granted = false;
        let held = self
            .roles
            .values()
            .filter(|role| !user_id.is_nil() && role.assigned_users.contains(&user_id));
        for (pattern, permission) in held.flat_map(|role| role.permissions.iter()) {
            if !permission_pattern_matches(pattern, &path) {
                continue;
            }
            match permission {
                Permission::DENY => return false,
                Permission::WRITE => granted = true,
                Permission::READ => {}
            }
        }
        granted
    }

    pub fn to_bytes(&self, _actor: &Actor) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashSet;

    use crate::structs::identity::auth::Actor;
    use crate::structs::identity::group::{Group, GroupAuthorizationDocument};
    use crate::structs::identity::realm::RealmId;
    use crate::user::id::UserId;
    use ulid::Ulid;

    #[test]
    pub fn test_group_conversion() {
        let group = Group {
            display_name: "A group".to_string(),
            group_id: Ulid::generate(),
            realm_id: RealmId([0u8; 32]),
            roles: HashSet::from([Ulid::generate(), Ulid::generate()]),
            owner: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
        };
        let actor = Actor {
            node_id: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
            user_id: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
            realm_id: RealmId([0u8; 32]),
        };
        let bytes = group.to_bytes(&actor).unwrap();
        let hydrated_group = Group::from_bytes(&bytes).unwrap();

        assert_eq!(group, hydrated_group);
    }

    #[test]
    fn admin_role_detected() {
        let realm_id = RealmId([0u8; 32]);
        let (owner, other) = (
            UserId::local(Ulid::from_parts(1, 1), realm_id),
            UserId::local(Ulid::from_parts(2, 2), realm_id),
        );
        let mut doc =
            GroupAuthorizationDocument::default_group_doc(owner, realm_id, Ulid::generate());
        let user_role = doc
            .roles
            .values_mut()
            .find(|role| role.name == "user")
            .unwrap();
        user_role.assigned_users.insert(other);
        assert!(doc.is_admin(realm_id, owner));
        assert!(!doc.is_admin(realm_id, other));
        // A deny on the admin path outweighs the admin role.
        let admin_role = doc
            .roles
            .values_mut()
            .find(|role| role.name == "admin")
            .unwrap();
        let path = format!("/{realm_id}/g/{}/admin", doc.group_id);
        admin_role
            .permissions
            .insert(path, crate::structs::identity::auth::Permission::DENY);
        assert!(!doc.is_admin(realm_id, owner));
    }

    #[test]
    pub fn group_auth_roundtrip() {
        let auth_doc = GroupAuthorizationDocument::default_group_doc(
            UserId::local(Ulid::generate(), RealmId([0u8; 32])),
            RealmId([0u8; 32]),
            Ulid::generate(),
        );
        let actor = Actor {
            node_id: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
            user_id: UserId::local(Ulid::generate(), RealmId([0u8; 32])),
            realm_id: RealmId([0u8; 32]),
        };
        let bytes = auth_doc.to_bytes(&actor).unwrap();
        let hydrated_auth_doc = GroupAuthorizationDocument::from_bytes(&bytes).unwrap();

        assert_eq!(auth_doc, hydrated_auth_doc);
    }
}
