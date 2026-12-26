//! Builds a whole document from its reducer state alone, for a node that never saw its events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};

use ulid::Ulid;

use super::AdminDocumentState;
use super::overlay::materialized_group;
use super::paths::{
    CONFIG_COMPUTE_PATH, CONFIG_DESCRIPTION_PATH, CONFIG_DISCOVERY_PATH, CONFIG_FEATURES_PATH,
    CONFIG_FEDERATION_PATH, CONFIG_POLICIES_PATH, CONFIG_PORTAL_PATH, CONFIG_QUOTA_PATH,
    CONFIG_REPLICAS_PATH, DISPLAY_NAME_PATH, GROUP_OWNER_PATH, GROUP_POLICIES_PATH,
    JOB_FAMILY_PATH, METADATA_REPLICATION_PATH, REALM_ID_PATH, USER_ALIAS_PREFIX, USER_NAME_PATH,
    parse_group_role, parse_realm_role,
};
use crate::admin_documents::AdminRoleDefinition;
use crate::structs::identity::auth::Role;
use crate::structs::identity::group::{Group, GroupAuthorizationDocument};
use crate::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use crate::structs::identity::user::User;
use crate::types::RoleId;
use crate::user::id::UserId;
use crate::user::profile::VISIBILITY_PREFIX;
use crate::user::validation::DEACTIVATED_ATTRIBUTE;

/// The values that have to be decided before a state is signed for a node that never saw its events.
const KEPT_PATHS: [&str; 15] = [
    DISPLAY_NAME_PATH,
    REALM_ID_PATH,
    GROUP_OWNER_PATH,
    GROUP_POLICIES_PATH,
    METADATA_REPLICATION_PATH,
    CONFIG_DISCOVERY_PATH,
    CONFIG_DESCRIPTION_PATH,
    CONFIG_QUOTA_PATH,
    CONFIG_POLICIES_PATH,
    CONFIG_COMPUTE_PATH,
    CONFIG_FEDERATION_PATH,
    CONFIG_PORTAL_PATH,
    CONFIG_REPLICAS_PATH,
    CONFIG_FEATURES_PATH,
    JOB_FAMILY_PATH,
];

impl AdminDocumentState {
    /// A setting that two changes gave side by side; a change that saw both settles it. Nodes show
    /// the latest of them, but nobody signs a state in which somebody may still want the other.
    pub fn undecided(&self) -> Option<&'static str> {
        (KEPT_PATHS.into_iter()).find(|path| self.conflicts.contains_key(*path))
    }

    /// The group and its roles. The error names what the state does not say.
    pub fn whole_group(
        &self,
        group_id: Ulid,
    ) -> Result<(Group, GroupAuthorizationDocument), String> {
        let group = materialized_group(group_id, self);
        let group = group.ok_or_else(|| format!("group {group_id} has no name, realm or owner"))?;
        let assigned = self.materialized_group_assignments();
        let roles = GroupAuthorizationDocument {
            group_id,
            roles: self.whole_roles(parse_group_role, assigned)?,
            policies: self.materialized_group_policies().unwrap_or_default(),
        };
        Ok((group, roles))
    }

    /// The realm roles. The error names what the state does not say.
    pub fn whole_rights(&self, realm_id: RealmId) -> Result<RealmAuthorizationDocument, String> {
        let assigned = self.materialized_realm_assignments();
        Ok(RealmAuthorizationDocument {
            realm_id,
            roles: self.whole_roles(parse_realm_role, assigned)?,
            operation_restrictions: Default::default(),
        })
    }

    pub fn whole_user(&self, user_id: UserId) -> User {
        let name = self.materialized_user_name();
        let name = name.filter(|_| !self.conflicts.contains_key(USER_NAME_PATH));
        let mut attributes: HashMap<_, _> =
            self.materialized_user_attributes().into_iter().collect();
        // Contradicting choices about who sees a part of the profile hide it.
        let hidden = self.conflicts.keys().filter_map(|path| {
            let key = path.strip_prefix("user.attributes.")?;
            key.starts_with(VISIBILITY_PREFIX).then(|| key.to_string())
        });
        attributes.extend(hidden.map(|key| (key, "private".to_string())));
        let status = self.contradicted_status();
        attributes.extend(status.map(|status| (DEACTIVATED_ATTRIBUTE.to_string(), status)));
        let aliases = self.user_subject_ids.iter().filter_map(|(path, version)| {
            let alias = path.strip_prefix(USER_ALIAS_PREFIX)?;
            (version.value.as_ref()).and_then(|_| UserId::from_string(alias).ok())
        });
        User {
            user_id,
            name: name.unwrap_or_default(),
            subject_ids: self.materialized_subject_ids().into_iter().collect(),
            alias_user_ids: aliases.collect(),
            attributes,
        }
    }

    fn whole_roles(
        &self,
        parse: fn(&str) -> Option<RoleId>,
        mut assigned: BTreeMap<RoleId, BTreeSet<UserId>>,
    ) -> Result<HashMap<RoleId, Role>, String> {
        let live = self
            .user_subject_ids
            .iter()
            .filter_map(|(path, version)| Some((parse(path)?, version.value.as_deref()?)));
        let role = |(role_id, value): (RoleId, &str)| {
            // A role that was only added names itself, and its definition lies in the document.
            let role: AdminRoleDefinition = serde_json::from_str(value)
                .map_err(|_| format!("role {role_id} has no definition"))?;
            let role = Role {
                role_id,
                name: role.name,
                permissions: role.permissions.into_iter().collect(),
                assigned_users: assigned.remove(&role_id).into_iter().flatten().collect(),
            };
            Ok((role_id, role))
        };
        live.map(role).collect()
    }

    /// Whether this state holds nothing but the clock of refused events.
    pub fn unwritten(&self) -> bool {
        let clock = self.clock.clone();
        let mut empty = Self::new(self.target.clone());
        empty.clock = clock;
        *self == empty
    }
}
