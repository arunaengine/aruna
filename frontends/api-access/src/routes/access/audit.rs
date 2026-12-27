//! Route that reads this node's retained administrative audit rows for the realm, a group or the
//! caller's own secrets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::secrets::{Delivery, SecretScope};
use aruna_core::structs::identity::admin_audit::{
    AdminAuditAction, AdminAuditRecord, AuditIndex, SecretAudit,
};
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::placement::policy::document::policy_authority_path;
use aruna_ops_identity::users::admin_audit::{AuditPageInput, AuditPageOperation};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Query, State};
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::UnrestrictedAuth;
use crate::auth::{ensure_permission, parse_group_id};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;

const DEFAULT_LIMIT: usize = 50;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(list_admin_audit))
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AdminAuditQuery {
    /// Reads only the rows of this group; without it the realm rows are read.
    pub group_id: Option<String>,
    /// Reads only the rows about the caller's own user secrets; needs no admin grant.
    pub me: Option<bool>,
    /// The `next_cursor` of the previous page.
    pub cursor: Option<String>,
    /// Rows per page, 1 to 200, default 50.
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct AdminAuditRow {
    pub audit_id: String,
    /// `account_deactivated`, `account_reactivated`, `service_account_created`,
    /// `restricted_token_issued`, `service_credential_issued`, `guest_files_deleted`, a `secret_`
    /// action or a `plugin_` action.
    pub action: String,
    pub actor: String,
    pub target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// The secret a secret row is about; never its value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret: Option<AuditSecret>,
    /// The plugin install a plugin row is about.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plugin: Option<AuditPlugin>,
    /// The use a `secret_released` or `secret_refused` row records.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_use: Option<AuditSecretUse>,
    /// The applet and the number of files a `guest_files_deleted` row records.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guest_files: Option<AuditGuestFiles>,
    pub result: String,
    pub recorded_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct AuditSecretUse {
    /// `inject`, `verify` or `value`.
    pub delivery: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// The check step that refused the use.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refused: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct AuditGuestFiles {
    pub applet_id: String,
    pub files: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct AuditPlugin {
    pub plugin: String,
    pub version: String,
    pub install_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct AuditSecret {
    /// `node`, `realm`, `group` or `user`.
    pub scope: String,
    /// The owning group or user for `group` and `user` secrets.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct AdminAuditPage {
    pub records: Vec<AdminAuditRow>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// Always true: rows cover only the changes this node made and recorded.
    pub partial: bool,
}

#[utoipa::path(
    get,
    path = "/access/audit",
    tag = "access/audit",
    summary = "Read retained administrative audit rows",
    description = r#"Lists the administrative changes this node made, oldest first, one page at a time.

**Authentication**: realm bearer token without path restrictions. The realm rows need WRITE on
`/{realm}/admin/config`; the rows of one group need WRITE on `/{realm}/g/{group}/admin`. With
`me=true` the caller reads the rows about their own user secrets and needs no grant.

**Behavior**
- Recorded changes are account deactivation and reactivation, service account creation, the
  issuance of a token with path restrictions, and the creation, replacement, rotation, deletion
  and owner read-back of named secrets, each release of a secret to a plugin install and each
  refused use, and plugin installs, grant changes, updates, pauses, resumes and removals. Each row names the actor, the target account, the owning group when there
  is one, the session of an issued token, the secret (scope, owner, name, never its value), the
  plugin install (plugin, version, install id) and the result `succeeded`.
- `guest_files_deleted` records that this node deleted files of an applet's guests because their
  days were over: the applet and the number of files, never a file name. Its actor is the applet's
  own account.
- A row is written only after its change succeeded on this node; denied or failed attempts and
  changes made on other nodes are absent, so every page reports `partial` as true. The exception is
  `secret_refused`, a refused use of a secret. Its `result` is `succeeded` too, so count uses by
  `action` and `secret_use.refused`.
- The realm rows hold every recorded change. The rows of a group hold the changes to its service
  accounts, their tokens and its secrets and the deletions of guest files of its applets, never
  other targets. The `me` rows hold the changes to and read-backs of the caller's user secrets.
  A secret row records what this node did, also when a concurrent write on another node later
  replaced it.
- Tokens, path restrictions and secret values are never recorded.

**Limits**
- At most 200 rows per page, 50 by default; follow `next_cursor` for more.

**Errors**
- 403 when the caller may not read the requested scope; no row of it is returned."#,
    params(AdminAuditQuery),
    responses(
        (status = 200, description = "One page of retained audit rows", body = AdminAuditPage, example = json!({
            "records": [{
                "audit_id": "01JAUDT00123456789ABCDEFGH",
                "action": "service_account_created",
                "actor": "01JUSER00123456789ABCDEFGH@01JREALM0123456789ABCDEFG",
                "target": "01JSERV00123456789ABCDEFGH@01JREALM0123456789ABCDEFG",
                "group_id": "01JABCDEF0123456789ABCDEFG",
                "result": "succeeded",
                "recorded_at_ms": 1762160400000u64
            }, {
                "audit_id": "01JAUDT00123456789ABCDEFGJ",
                "action": "secret_rotated",
                "actor": "01JUSER00123456789ABCDEFGH@01JREALM0123456789ABCDEFG",
                "target": "01JUSER00123456789ABCDEFGH@01JREALM0123456789ABCDEFG",
                "group_id": "01JABCDEF0123456789ABCDEFG",
                "secret": {
                    "scope": "group",
                    "owner": "01JABCDEF0123456789ABCDEFG",
                    "name": "catalog-key",
                    "incarnation": "01JINCR00123456789ABCDEFGH",
                    "write_id": "01JWRIT00123456789ABCDEFGH"
                },
                "result": "succeeded",
                "recorded_at_ms": 1762160460000u64
            }],
            "next_cursor": "01JAUDT00123456789ABCDEFGH",
            "partial": true
        })),
        (status = 400, description = "Invalid group id or cursor, or `me` together with a group id", body = ErrorResponse),
        (status = 403, description = "A path-restricted token, or no administration grant for the scope", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_admin_audit(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Query(query): Query<AdminAuditQuery>,
) -> ServerResult<Json<AdminAuditPage>> {
    let group_id = query.group_id.as_deref().map(parse_group_id).transpose()?;
    let own = query.me.unwrap_or(false);
    if own && group_id.is_some() {
        return Err(ServerError::BadRequestReason(
            "me and group_id cannot be combined".to_string(),
        ));
    }
    let start_after = query
        .cursor
        .as_deref()
        .map(Ulid::from_string)
        .transpose()
        .map_err(|_| ServerError::BadRequestReason("cursor is not a ULID".to_string()))?;
    let index = match (own, group_id) {
        (true, _) => AuditIndex::User(auth.user_id),
        (false, Some(group_id)) => AuditIndex::Group(group_id),
        (false, None) => AuditIndex::Realm,
    };
    if !own {
        let path = policy_authority_path(state.get_realm_id(), group_id);
        ensure_permission(&state, &auth, path, Permission::WRITE).await?;
    }
    let page = drive(
        AuditPageOperation::new(AuditPageInput {
            index,
            start_after,
            limit: query.limit.unwrap_or(DEFAULT_LIMIT),
        }),
        &state.get_ctx(),
    )
    .await
    .map_err(|error| ServerError::InternalError(error.into()))?;
    Ok(Json(AdminAuditPage {
        records: page.records.into_iter().map(row).collect(),
        next_cursor: page.next.map(|id| id.to_string()),
        partial: true,
    }))
}

fn row(record: AdminAuditRecord) -> AdminAuditRow {
    let action = match record.action {
        AdminAuditAction::AccountDeactivated => "account_deactivated",
        AdminAuditAction::AccountReactivated => "account_reactivated",
        AdminAuditAction::ServiceAccountCreated => "service_account_created",
        AdminAuditAction::RestrictedTokenIssued => "restricted_token_issued",
        AdminAuditAction::ServiceCredentialIssued => "service_credential_issued",
        AdminAuditAction::SecretCreated => "secret_created",
        AdminAuditAction::SecretReplaced => "secret_replaced",
        AdminAuditAction::SecretRotated => "secret_rotated",
        AdminAuditAction::SecretDeleted => "secret_deleted",
        AdminAuditAction::SecretRead => "secret_read",
        AdminAuditAction::PluginInstalled => "plugin_installed",
        AdminAuditAction::PluginGrantsChanged => "plugin_grants_changed",
        AdminAuditAction::PluginUpdated => "plugin_updated",
        AdminAuditAction::PluginPaused => "plugin_paused",
        AdminAuditAction::PluginResumed => "plugin_resumed",
        AdminAuditAction::PluginRemoved => "plugin_removed",
        AdminAuditAction::PluginRunResolved => "plugin_run_resolved",
        AdminAuditAction::PluginRunRetried => "plugin_run_retried",
        AdminAuditAction::PluginCompletionDropped => "plugin_completion_dropped",
        AdminAuditAction::SecretReleased => "secret_released",
        AdminAuditAction::SecretRefused => "secret_refused",
        AdminAuditAction::GuestFilesDeleted { .. } => "guest_files_deleted",
    };
    let guest_files = match record.action {
        AdminAuditAction::GuestFilesDeleted { applet_id, files } => Some(AuditGuestFiles {
            applet_id: applet_id.to_string(),
            files,
        }),
        _ => None,
    };
    AdminAuditRow {
        audit_id: record.audit_id.to_string(),
        action: action.to_string(),
        actor: record.actor.to_string(),
        target: record.target.to_string(),
        group_id: record.group_id.map(|id| id.to_string()),
        session_id: record.session_id,
        secret: record.secret.map(audit_secret),
        plugin: record.plugin.map(|plugin| AuditPlugin {
            plugin: plugin.plugin,
            version: plugin.version,
            install_id: plugin.install_id.to_string(),
        }),
        secret_use: record.secret_use.map(|used| AuditSecretUse {
            delivery: match used.delivery {
                Delivery::Inject => "inject",
                Delivery::Verify => "verify",
                Delivery::Value => "value",
            }
            .to_string(),
            run_id: used.run_id.map(|id| id.to_string()),
            refused: used.refused,
        }),
        guest_files,
        result: "succeeded".to_string(),
        recorded_at_ms: record.audit_id.timestamp_ms(),
    }
}

fn audit_secret(secret: SecretAudit) -> AuditSecret {
    let (scope, owner) = match secret.scope {
        SecretScope::Node => ("node", None),
        SecretScope::Realm => ("realm", None),
        SecretScope::Group(group_id) => ("group", Some(group_id.to_string())),
        SecretScope::User(owner) => ("user", Some(owner.to_string())),
    };
    AuditSecret {
        scope: scope.to_string(),
        owner,
        name: secret.name.to_string(),
        incarnation: secret.incarnation.map(|id| id.to_string()),
        write_id: secret.write_id.map(|id| id.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;

    use super::*;

    #[test]
    fn guest_files_counted() {
        let account = UserId::nil(RealmId([1; 32]));
        let applet_id = Ulid::from_bytes([2; 16]);
        let action = AdminAuditAction::GuestFilesDeleted {
            applet_id,
            files: 3,
        };
        let record = AdminAuditRecord::new(Ulid::from_parts(5, 1), action, account, account);
        let stored = AdminAuditRecord::from_bytes(&record.to_bytes().unwrap()).unwrap();
        let shown = row(stored);
        assert_eq!(shown.action, "guest_files_deleted");
        let expected = AuditGuestFiles {
            applet_id: applet_id.to_string(),
            files: 3,
        };
        assert_eq!(shown.guest_files, Some(expected));
    }
}
