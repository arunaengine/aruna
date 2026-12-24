//! Owns the group operations and decodes stored group authorization records.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod add_member;
pub mod add_role;
pub mod admin_check;
#[cfg(test)]
mod applied_rights_tests;
pub mod backends;
pub mod create_group;
pub mod default_rule;
pub mod deletion;
pub mod fence;
mod fenced_stage;
pub mod forward;
pub mod join_request;
pub mod list_groups;
pub mod list_requests;
#[cfg(test)]
mod lost_rights_tests;
#[cfg(test)]
mod named_clocks_tests;
pub mod remove_member;
pub mod remove_role;
pub mod routing;
pub mod search_groups;
pub mod set_policies;
pub mod storage_routing;
pub mod update_group;

use aruna_core::admin_documents::KnownClocks;
use aruna_core::calls::{IoCall, IoError, IoResult};
use aruna_core::errors::ConversionError;
use aruna_core::rows::values;
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::types::{GroupId, Value};
use aruna_core::user::id::UserId;
use byteview::ByteView;

use crate::auth::check_permissions::CheckPermissionsConfig;
use crate::auth::known_clocks::{clock_reads, known_clocks};

/// Reads the group authorization, its admin reducer state, the realm config, and what the author
/// of a change knows of the realm; [`member_rows`] takes the answer.
pub fn member_reads(
    group_id: aruna_core::types::GroupId,
    realm_id: aruna_core::structs::identity::realm::RealmId,
) -> IoCall {
    let target = aruna_core::admin_documents::AdminDocumentTarget::Group { group_id };
    let rows = [
        (
            aruna_core::keyspaces::AUTH_KEYSPACE,
            ByteView::from(group_id.to_bytes()),
        ),
        (
            aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE,
            aruna_core::storage_entries::reducer_state_key(&target),
        ),
        (
            aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            ByteView::from(*realm_id.as_bytes()),
        ),
    ];
    IoCall::Read(rows.into_iter().chain(clock_reads(realm_id)).collect())
}

/// The three documents [`member_reads`] asked for, and what the author of a change knows.
fn member_rows(result: IoResult) -> Result<([Option<Value>; 3], KnownClocks), IoError> {
    let [auth_doc, reducer, realm_config, config, rights] = values::<5>(result)?;
    Ok((
        [auth_doc, reducer, realm_config],
        known_clocks(config, rights)?,
    ))
}

/// The permission `actor` needs to change the roles of `user_id` in a group.
fn member_check(actor: &Actor, group_id: GroupId, user_id: UserId) -> CheckPermissionsConfig {
    let realm_id = actor.realm_id;
    CheckPermissionsConfig {
        auth_context: AuthContext::from(actor),
        path: format!("/{realm_id}/g/{group_id}/admin/users/{user_id}"),
        required_permission: Permission::WRITE,
    }
}

/// Presence refreshes, node-info heartbeats, placement timers and synced realm config write while
/// a group change is in flight; a caller must not see their SSI conflict as a failure.
pub const CONFLICT_RETRIES: u8 = 5;

pub fn parse_auth_record(
    value: Option<ByteView>,
) -> Result<Option<GroupAuthorizationDocument>, ConversionError> {
    value
        .as_ref()
        .map(|value| GroupAuthorizationDocument::from_bytes(value.as_ref()))
        .transpose()
}
