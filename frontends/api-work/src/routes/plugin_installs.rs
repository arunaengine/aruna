//! Serves plugin installs: group admins install a published plugin into their group, narrow its
//! grants, update, pause, resume and remove it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aruna_clock::unix_timestamp_millis;
use aruna_core::errors::StorageError;
use aruna_core::id::NodeId;
use aruna_core::plugin_installs::PluginInstall;
use aruna_core::reducer::targets::InstallEntry;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_identity::document_repository::GetConfigOperation;
use aruna_ops_identity::users::service_account::group_admin_path;
use aruna_ops_work::plugins::account::PluginAccount;
use aruna_ops_work::plugins::grants::GrantError;
use aruna_ops_work::plugins::install::{
    InstallCaller, InstallError, InstallPrepared, InstallRequest, PrepareInstall, Summary,
    installed_summary, pick_version, prepared_summary, read_manifest,
};
use aruna_ops_work::plugins::lifecycle::{RemoveConflicted, RemoveInstall};
use aruna_ops_work::plugins::receiver::lost_reason;
use aruna_ops_work::plugins::records::{ReadEntry, RecordError};
use aruna_runner::driver::{DriverContext, drive};
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::auth::RealmAuth;
use crate::auth::{ensure_permission, require_unrestricted_auth};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::lookup::actor;
use crate::server::state::ServerState;

const DEFAULT_LIMIT: usize = 100;
const MAX_LIMIT: usize = 1000;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(install))
        .routes(routes!(list_installs))
        .routes(routes!(get_install, remove))
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct InstallBody {
    /// The group the plugin acts in.
    pub group: String,
    /// The published digest to pin; the newest version when absent.
    pub version: Option<String>,
    /// Setting values by name; a setting left out takes its default.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub settings: Map<String, Value>,
    /// Narrowed resource patterns under `read` and `write`, below the group's `meta` or `data`.
    /// One left out gets all of the group; an empty list removes it when the plugin allows.
    #[serde(default)]
    pub grants: BTreeMap<String, Vec<String>>,
    /// The id a preview answered; sending the same request with it resumes that install.
    pub id: Option<String>,
    /// The secret of each slot as `group:<name>`, `realm:<name>` or `node:<name>` (the
    /// receiver's node vault); a slot left out uses the group secret of the slot's name.
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct InstallQuery {
    /// Checks the request and answers its summary without writing anything.
    pub preview: Option<bool>,
}

/// One grant line of the summary: `read`, or `write` when the plugin writes, and its patterns.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PermissionLine {
    pub permission: String,
    pub required: bool,
    /// Granted resource patterns; empty when not granted.
    pub granted: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ConnectionLine {
    pub name: String,
    pub url: String,
    /// The HTTP methods the plugin may use there; all six unless the manifest narrows them.
    pub methods: Vec<String>,
    pub required: bool,
    pub granted: bool,
    /// Whether whole answers of this service may be stored in buckets: the plugin downloads, and
    /// the node adds a secret to its requests.
    #[serde(default)]
    pub stored: bool,
}

/// What an admin approves: the version, the permissions and connections, and the triggers.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct InstallSummary {
    pub id: String,
    pub plugin: String,
    pub title: Option<String>,
    pub version: String,
    pub digest: String,
    pub group: String,
    pub permissions: Vec<PermissionLine>,
    pub connections: Vec<ConnectionLine>,
    /// Trigger kinds, such as `manual` or `dataset_created`.
    pub triggers: Vec<String>,
    /// The secret each slot uses.
    pub secrets: Vec<SecretLine>,
    /// What the admin should know before approving, such as a shared secret's use rule.
    pub warnings: Vec<String>,
    /// The container tasks the plugin may start on the install's receiver.
    #[serde(default)]
    pub tasks: Vec<TaskLine>,
}

/// One container task of the summary: the pinned image and its ceilings.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct TaskLine {
    pub name: String,
    pub image: String,
    pub cpu: u32,
    pub memory_bytes: u64,
    pub time_secs: u64,
    /// With an open network the container can send anything it reads anywhere.
    pub open_network: bool,
}

/// One secret slot of the summary: its kind and the secret it uses.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SecretLine {
    pub slot: String,
    /// `bearer`, `basic`, `header` or `hmac`.
    pub kind: String,
    /// `group:<name>`, `realm:<name>` or `node:<name>`.
    pub secret: String,
    /// The code may read the secret's value: the manifest lists it under `[secrets]`.
    pub value: bool,
}

impl From<Summary> for InstallSummary {
    fn from(summary: Summary) -> Self {
        Self {
            id: summary.id,
            plugin: summary.plugin,
            title: summary.title,
            version: summary.version,
            digest: summary.digest,
            group: summary.group,
            permissions: (summary.permissions.into_iter())
                .map(|line| PermissionLine {
                    permission: line.permission,
                    required: line.required,
                    granted: line.granted,
                })
                .collect(),
            connections: (summary.connections.into_iter())
                .map(|line| ConnectionLine {
                    name: line.name,
                    url: line.url,
                    methods: line.methods,
                    required: line.required,
                    granted: line.granted,
                    stored: line.stored,
                })
                .collect(),
            triggers: summary.triggers,
            secrets: (summary.secrets.into_iter())
                .map(|line| SecretLine {
                    slot: line.slot,
                    kind: line.kind,
                    secret: line.secret,
                    value: line.value,
                })
                .collect(),
            warnings: summary.warnings,
            tasks: (summary.tasks.into_iter())
                .map(|line| TaskLine {
                    name: line.name,
                    image: line.image,
                    cpu: line.cpu,
                    memory_bytes: line.memory_bytes,
                    time_secs: line.time_secs,
                    open_network: line.open_network,
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct InstallView {
    pub id: String,
    pub plugin: String,
    pub version: String,
    pub digest: String,
    pub group: String,
    /// The service account the plugin acts as.
    pub account: String,
    /// The node that runs this install's runs.
    pub receiver: String,
    /// `preparing`, `active`, `paused`, `blocked` or `removing`.
    pub status: String,
    /// Why the install is blocked while the node that runs it cannot run it.
    pub blocked_reason: Option<String>,
    /// An admin paused it; it stays paused through updates and grant changes until resumed.
    pub paused: bool,
    #[schema(value_type = Object)]
    pub settings: Value,
    pub granted_by: String,
    /// The group admin who requested a pending update that awaits grant approval.
    pub requested_by: Option<String>,
    /// When that pending update was requested, in RFC 3339.
    pub requested_at: Option<String>,
    pub revision: u64,
    pub active_since_ms: Option<u64>,
    /// The preparation step that failed last, until a retry finishes.
    pub failed: Option<String>,
    /// The path a webhook provider posts to on any node, when the plugin has a webhook trigger.
    pub webhook: Option<String>,
    pub summary: InstallSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct InstallPage {
    pub installs: Vec<InstallView>,
    /// Pass as `cursor` for the next page; absent on the last page.
    pub next: Option<String>,
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct InstallListQuery {
    /// The group whose installs to list.
    pub group: String,
    /// The id of the last install of the previous page.
    pub cursor: Option<String>,
    /// Entries per page, 1 to 1000; 100 by default.
    pub limit: Option<usize>,
}

const VIEW_EXAMPLE: &str = r#"{"id": "01JBX7Y3S5M3Q8Y1V9K2T4R6P1", "plugin": "dataset-announcer", "version": "0.1.0", "digest": "sha256:0131fc5a684b331710fa6b96517c67a15aef0881f5ef481ad0230e23cfab64d1", "group": "01JBX7Y3S5M3Q8Y1V9K2T4R6P2", "account": "01JBX7Y3S5M3Q8Y1V9K2T4R6P1@realm", "receiver": "ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6", "status": "active", "blocked_reason": null, "paused": false, "settings": {"catalog_url": "https://catalog.example.org"}, "granted_by": "01JBX7Y3S5M3Q8Y1V9K2T4R6P3@realm", "requested_by": null, "requested_at": null, "revision": 2, "active_since_ms": 1762700000000, "failed": null, "webhook": null, "summary": {"id": "01JBX7Y3S5M3Q8Y1V9K2T4R6P1", "plugin": "dataset-announcer", "title": "Announce new datasets", "version": "0.1.0", "digest": "sha256:0131fc5a684b331710fa6b96517c67a15aef0881f5ef481ad0230e23cfab64d1", "group": "01JBX7Y3S5M3Q8Y1V9K2T4R6P2", "permissions": [{"permission": "read", "required": true, "granted": ["/realm/g/01JBX7Y3S5M3Q8Y1V9K2T4R6P2/**"]}], "connections": [{"name": "catalog", "url": "{catalog_url}/api/records/", "methods": ["POST"], "required": true, "granted": true, "stored": false}], "triggers": ["dataset_created", "manual"], "secrets": [{"slot": "catalog_key", "kind": "bearer", "secret": "group:catalog-key", "value": false}], "warnings": []}}"#;

pub(crate) fn view_example() -> Value {
    serde_json::from_str(VIEW_EXAMPLE).unwrap_or(Value::Null)
}

#[utoipa::path(
    post,
    path = "/plugins/{name}/installs",
    tag = "plugins",
    summary = "Install a plugin into a group",
    description = r#"Installs a published plugin into a group, where it acts as its own service account.

**Authentication**: realm bearer token of a group admin; a session without path restrictions
when the manifest declares secret slots. A management node serves the call and every other node
relays it to one.

**Behavior**
- Checks the version, the settings and the grants. Grants default to everything the manifest
  requests on the whole group; the caller must hold every granted right now.
- With `preview=true` the call answers only the summary and an install id, and writes nothing.
  Sending the same request with that `id` and the summary's digest as `version` installs exactly
  what the summary showed; a retry with the id resumes the same install, another request with
  the id is refused. A retry without `version` keeps the existing install's version.
- The install is written `preparing`, its account and role are made right, and it becomes
  `active` as the last write. A failed step leaves it `preparing` with the step in `failed`.
- Each secret slot binds a secret by `secrets`, the group secret of the slot's name by default.
  A group or realm secret is checked here, a node secret on the receiver; it must exist with the
  slot's kind. A realm or node secret needs its use rule from a realm admin; the summary warns.
- Plugins that request `jobs.run` cannot be installed yet.
- While any enabled realm or group policy reads the request path, a grant on a subtree is
  refused, even when the policy's guard leaves plugin operations out; exact paths stay usable.

**Errors**
- 400 when a setting or grant is invalid, or the plugin cannot be installed yet.
- 403 when the caller is not a group admin or does not hold a granted right.
- 404 when no published version matches.
- 409 when the id belongs to another request or a step failed."#,
    params(("name" = String, Path, description = "The plugin name"), InstallQuery),
    request_body(content = InstallBody, example = json!({"group": "01JBX7Y3S5M3Q8Y1V9K2T4R6P2", "settings": {"catalog_url": "https://catalog.example.org"}, "grants": {"read": ["/realm/g/01JBX7Y3S5M3Q8Y1V9K2T4R6P2/data/**"], "write": ["/realm/g/01JBX7Y3S5M3Q8Y1V9K2T4R6P2/meta/runs/**"]}, "secrets": {"catalog_key": "group:catalog-key"}})),
    responses(
        (status = 200, description = "The summary of a preview", body = InstallSummary, example = json!(view_example()["summary"])),
        (status = 201, description = "The active install", body = InstallView, example = json!(view_example())),
        (status = 400, description = "Invalid settings or grants, or the plugin cannot be installed yet", body = ErrorResponse),
        (status = 403, description = "Caller is not a group admin or lacks a granted right", body = ErrorResponse),
        (status = 404, description = "No published version matches", body = ErrorResponse),
        (status = 409, description = "The id belongs to another request, or a step failed", body = ErrorResponse),
        (status = 503, description = "No management node was reachable", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn install(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(name): Path<String>,
    Query(query): Query<InstallQuery>,
    Json(body): Json<InstallBody>,
) -> ServerResult<Response> {
    let group_id = parse_id(&body.group)?;
    ensure_admin(&state, &auth, group_id).await?;
    let request = InstallRequest {
        plugin: name,
        group_id,
        version: body.version,
        settings: body.settings,
        grants: body.grants,
        install_id: body.id.as_deref().map(parse_id).transpose()?,
        secrets: body.secrets,
    };
    let ctx = state.get_ctx();
    let preview = query.preview.unwrap_or(false);
    if !preview && !request.secrets.is_empty() {
        require_unrestricted_auth(&state, Some(auth.clone()))?;
    }
    if !preview {
        let config = load_config(&state).await?;
        let chosen = pick_version(&config, &request.plugin, request.version.as_deref()).ok();
        let digest = chosen.map(|plugin| plugin.digest);
        secret_session(&state, &auth, (request.install_id, digest.as_deref())).await?;
    }
    let place = (state.get_realm_id(), local_node(&ctx));
    let prepare = PrepareInstall::new(&auth, place, &request);
    let prepared = drive(prepare, &ctx).await.map_err(ServerError::from)?;
    if preview {
        let summary = InstallSummary::from(prepared_summary(&prepared));
        return Ok(Json(summary).into_response());
    }
    let install = InstallPrepared::new(caller(&state, &auth), prepared);
    let installed = drive(install, &ctx).await.map_err(ServerError::from)?;
    let view = view(&state, installed).await?;
    Ok((StatusCode::CREATED, Json(view)).into_response())
}

#[utoipa::path(
    get,
    path = "/plugin-installs",
    tag = "plugins",
    summary = "List plugin installs of a group",
    description = r#"Lists the plugin installs of one group, sorted by install id.

**Authentication**: realm bearer token of a group admin.

**Behavior**
- Answers from this node's copy of the realm configuration, so a change made a moment ago on
  another node may appear a little later.
- Pages with `cursor` and `limit`."#,
    params(InstallListQuery),
    responses(
        (status = 200, description = "One page of installs", body = InstallPage, example = json!({"installs": [view_example()], "next": null})),
        (status = 400, description = "The group id or the limit is invalid", body = ErrorResponse),
        (status = 403, description = "Caller is not a group admin", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_installs(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(query): Query<InstallListQuery>,
) -> ServerResult<Json<InstallPage>> {
    let group_id = parse_id(&query.group)?;
    ensure_admin(&state, &auth, group_id).await?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(ServerError::BadRequestReason(
            "limit must lie between 1 and 1000".into(),
        ));
    }
    let after = query.cursor.as_deref().map(parse_id).transpose()?;
    let config = load_config(&state).await?;
    let mut selected: Vec<PluginInstall> = (config.installs.iter())
        .filter(|install| install.group_id == group_id)
        .filter(|install| after.is_none_or(|after| install.install_id > after))
        .take(limit + 1)
        .cloned()
        .collect();
    let more = selected.len() > limit;
    selected.truncate(limit);
    let next = more
        .then(|| {
            selected
                .last()
                .map(|install| install.install_id.to_string())
        })
        .flatten();
    let installs = selected
        .into_iter()
        .map(|install| view_in(&config, install))
        .collect();
    Ok(Json(InstallPage { installs, next }))
}

#[utoipa::path(
    get,
    path = "/plugin-installs/{id}",
    tag = "plugins",
    summary = "Read a plugin install",
    description = r#"Reads one plugin install with its summary.

**Authentication**: realm bearer token of an admin of the install's group.

**Behavior**
- Answers from this node's copy of the realm configuration."#,
    params(("id" = String, Path, description = "The install id")),
    responses(
        (status = 200, description = "The install", body = InstallView, example = json!(view_example())),
        (status = 403, description = "Caller is not a group admin", body = ErrorResponse),
        (status = 404, description = "No install has this id", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn get_install(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(id): Path<String>,
) -> ServerResult<Json<InstallView>> {
    let install_id = parse_id(&id)?;
    let config = load_config(&state).await?;
    let install = (config.installs.iter())
        .find(|install| install.install_id == install_id)
        .cloned()
        .ok_or(ServerError::NotFound)?;
    ensure_admin(&state, &auth, install.group_id).await?;
    Ok(Json(view_in(&config, install)))
}

#[utoipa::path(
    delete,
    path = "/plugin-installs/{id}",
    tag = "plugins",
    summary = "Remove a plugin install",
    description = r#"Removes a plugin install, deactivates its account and removes its role.

**Authentication**: realm bearer token of an admin of the install's group; a session without
path restrictions when the install's manifest declares secret slots. A management node serves
the call and every other node relays it to one.

**Behavior**
- The install is marked `removing` first, so a retry after a failure finishes the removal.
- The account id stays in audit rows.
- An install whose record is in conflict with its own removal is removed again: every candidate
  record is torn down and the conflict resolves to the removal. The caller must be an admin of
  every candidate's group; a candidate that appears meanwhile answers 409, and a retry checks it.
- A removed install's id is never installed again; a new install gets a new id."#,
    params(("id" = String, Path, description = "The install id")),
    responses(
        (status = 204, description = "The install is removed"),
        (status = 403, description = "Caller is not a group admin", body = ErrorResponse),
        (status = 404, description = "No install has this id", body = ErrorResponse),
        (status = 409, description = "The install changed meanwhile, or a step failed", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn remove(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Path(id): Path<String>,
) -> ServerResult<StatusCode> {
    let (auth, install_id) = match admin_call(&state, auth.clone(), &id).await {
        Err(ServerError::NotFound) => return remove_conflicted(&state, auth, &id).await,
        called => called?,
    };
    secret_session(&state, &auth, (Some(install_id), None)).await?;
    let remove = RemoveInstall::new(caller(&state, &auth), install_id);
    drive(remove, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Removes an install whose path holds a conflict with a deletion. The caller must be admin of
/// every candidate's group, with the same checks as a removal; any other path stays not found.
async fn remove_conflicted(
    state: &ServerState,
    auth: AuthContext,
    id: &str,
) -> ServerResult<StatusCode> {
    let install_id = parse_id(id)?;
    let read = ReadEntry::new(state.get_realm_id(), install_id);
    let entry = drive(read, &state.get_ctx()).await;
    let entry = entry.map_err(|error| ServerError::ServiceUnavailableReason(error.to_string()))?;
    let InstallEntry::Conflict {
        deletion: true,
        installs,
    } = entry
    else {
        return Err(ServerError::NotFound);
    };
    let mut proven = BTreeSet::new();
    for candidate in &installs {
        if proven.insert(candidate.group_id) {
            ensure_admin(state, &auth, candidate.group_id).await?;
        }
        secret_session(state, &auth, (None, Some(&candidate.digest))).await?;
    }
    let remove = RemoveConflicted::new(caller(state, &auth), (install_id, proven));
    drive(remove, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    Ok(StatusCode::NO_CONTENT)
}

/// The realm config as this node holds it.
pub(crate) async fn read_config(
    ctx: &DriverContext,
    realm_id: RealmId,
) -> Result<RealmConfigDocument, InstallError> {
    Ok(drive(GetConfigOperation::new(realm_id), ctx).await?)
}

/// The caller of an install change made now.
pub(crate) fn caller(state: &ServerState, auth: &AuthContext) -> InstallCaller {
    InstallCaller::new(&actor(state, auth), auth, unix_timestamp_millis())
}

/// This node as a secret binding check sees it.
pub(crate) fn local_node(ctx: &DriverContext) -> Option<NodeId> {
    ctx.net_handle.as_ref().map(|net| net.node_id())
}

pub(crate) fn parse_id(id: &str) -> ServerResult<Ulid> {
    Ulid::from_string(id).map_err(|_| ServerError::BadRequestReason(format!("`{id}` is not an id")))
}

/// Request policies live at this boundary; the operations check roles.
async fn ensure_admin(
    state: &ServerState,
    auth: &AuthContext,
    group_id: GroupId,
) -> ServerResult<()> {
    let path = group_admin_path(state.get_realm_id(), group_id);
    ensure_permission(state, auth, path, Permission::WRITE).await
}

/// A change to an install whose manifest, now or after the change, declares secret slots adds,
/// changes or removes use rules; like vault management, it needs an unrestricted session.
pub(crate) async fn secret_session(
    state: &ServerState,
    auth: &AuthContext,
    (install_id, digest): (Option<Ulid>, Option<&str>),
) -> ServerResult<()> {
    let config = load_config(state).await?;
    let install = install_id.and_then(|id| config.installs.iter().find(|i| i.install_id == id));
    let pinned = install.map(|install| (install.plugin.as_str(), install.digest.as_str()));
    let named = digest.and_then(|digest| {
        let plugin = config
            .plugins
            .iter()
            .find(|plugin| plugin.digest == digest)?;
        Some((plugin.name.as_str(), digest))
    });
    let slots = [pinned, named].into_iter().flatten().any(|(name, digest)| {
        (pick_version(&config, name, Some(digest)).ok())
            .and_then(|plugin| read_manifest(&plugin).ok())
            .is_some_and(|manifest| !manifest.secrets.is_empty())
    });
    match slots {
        true => require_unrestricted_auth(state, Some(auth.clone())).map(drop),
        false => Ok(()),
    }
}

/// The caller and install of a change, after the caller proved admin of the install's group.
pub(crate) async fn admin_call(
    state: &ServerState,
    auth: AuthContext,
    id: &str,
) -> ServerResult<(AuthContext, Ulid)> {
    let install_id = parse_id(id)?;
    let config = load_config(state).await?;
    let install = (config.installs.iter())
        .find(|install| install.install_id == install_id)
        .ok_or(ServerError::NotFound)?;
    ensure_admin(state, &auth, install.group_id).await?;
    Ok((auth, install_id))
}

async fn load_config(state: &ServerState) -> ServerResult<RealmConfigDocument> {
    read_config(&state.get_ctx(), state.get_realm_id())
        .await
        .map_err(|error| ServerError::ServiceUnavailableReason(error.to_string()))
}

pub(crate) async fn view(state: &ServerState, install: PluginInstall) -> ServerResult<InstallView> {
    Ok(view_in(&load_config(state).await?, install))
}

fn view_in(config: &RealmConfigDocument, install: PluginInstall) -> InstallView {
    let summary = InstallSummary::from(installed_summary(config, &install));
    // A lost receiver blocks the install here; its stored state stays as it is.
    let lost = lost_reason(config, install.receiver);
    let webhook = (summary.triggers.iter().any(|kind| kind == "webhook"))
        .then(|| format!("/api/v1/plugin-hooks/{}", install.install_id));
    InstallView {
        id: install.install_id.to_string(),
        plugin: install.plugin,
        version: install.version,
        digest: install.digest,
        group: install.group_id.to_string(),
        account: install.account.to_string(),
        receiver: install.receiver.to_string(),
        status: match lost {
            Some(_) => "blocked".to_string(),
            None => install.state.as_str().to_string(),
        },
        blocked_reason: lost.map(str::to_string),
        paused: install.paused,
        settings: serde_json::from_str(&install.settings).unwrap_or(Value::Null),
        granted_by: install.granted_by.to_string(),
        requested_by: install.requested_by.map(|user| user.to_string()),
        requested_at: install.requested_at_ms.and_then(|ms| {
            i64::try_from(ms)
                .ok()
                .and_then(chrono::DateTime::from_timestamp_millis)
                .map(|time| time.to_rfc3339())
        }),
        revision: install.revision,
        active_since_ms: install.active_since_ms,
        failed: install.failed,
        webhook,
        summary,
    }
}

impl From<InstallError> for ServerError {
    fn from(error: InstallError) -> Self {
        let message = error.to_string();
        match error {
            InstallError::Unauthorized | InstallError::NotHeld(_) => ServerError::Forbidden,
            InstallError::NotPublished | InstallError::NotFound => ServerError::NotFound,
            InstallError::Grant(GrantError::Unsupported(_))
            | InstallError::Grant(_)
            | InstallError::Setting(_)
            | InstallError::Binding(_) => ServerError::BadRequestReason(message),
            InstallError::Changed | InstallError::State(_) | InstallError::Step { .. } => {
                ServerError::Conflict(message)
            }
            InstallError::Record(RecordError::Unauthorized | RecordError::NotManagementNode) => {
                ServerError::Forbidden
            }
            InstallError::Record(
                RecordError::Stale(_)
                | RecordError::Retired
                | RecordError::Unproven
                | RecordError::StorageError(StorageError::TransactionConflict),
            ) => ServerError::Conflict(message),
            InstallError::Unavailable(_) => ServerError::ServiceUnavailableReason(message),
            InstallError::Manifest(_) | InstallError::Record(_) => {
                ServerError::InternalError(message.into())
            }
        }
    }
}

/// Refuses member, role, admin and token changes of a plugin account; its install manages it.
pub(crate) async fn refuse_plugin_account(
    state: &ServerState,
    user_id: UserId,
) -> ServerResult<()> {
    match drive(PluginAccount(user_id), &state.get_ctx()).await {
        Ok(false) => Ok(()),
        Ok(true) => Err(ServerError::Conflict(
            "the account acts for a plugin install; change the install instead".into(),
        )),
        Err(error) => Err(ServerError::InternalError(error.0.into())),
    }
}

/// Refuses deleting the role a plugin install computed for its account.
pub(crate) async fn refuse_plugin_role(state: &ServerState, role_id: Ulid) -> ServerResult<()> {
    let config = load_config(state).await?;
    match config
        .installs
        .iter()
        .any(|install| install.role_id == role_id)
    {
        false => Ok(()),
        true => Err(ServerError::Conflict(
            "the role belongs to a plugin install; change its grants instead".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::install_changes::{GrantsBody, VersionBody, put_grants, put_version};
    use crate::tests::routes::{
        seed_group_docs, seed_realm_auth, test_state, test_storage, write_doc,
    };
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::plugin_installs::InstallState;
    use aruna_core::plugins::PublishedPlugin;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::auth::{NodeCapabilities, PathRestriction};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_runner::testing::test_context;

    /// A state with one active install whose manifest declares a secret slot, and a session of
    /// its group admin restricted to the group's administration.
    async fn seeded_install() -> (tempfile::TempDir, Arc<ServerState>, AuthContext, Ulid) {
        let (dir, storage) = test_storage();
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
        let ctx = Arc::new(test_context(storage));
        let capabilities = NodeCapabilities::user_node(realm_id).unwrap();
        let state = Arc::new(test_state(ctx.clone(), realm_id, node_id, capabilities).await);
        let admin = UserId::new(Ulid::from_bytes([3u8; 16]), realm_id);
        let actor = Actor {
            node_id,
            user_id: admin,
            realm_id,
        };
        seed_realm_auth(&ctx, realm_id, &actor).await;
        let group_id = Ulid::from_bytes([4u8; 16]);
        seed_group_docs(&ctx, realm_id, &actor, group_id, "lab", admin).await;
        let digest = format!("sha256:{}", "ab".repeat(32));
        let manifest = serde_json::json!({
            "name": "announcer", "version": "0.1.0",
            "secrets": { "api_key": { "title": "API key" } },
        });
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        config.plugins.push(PublishedPlugin {
            name: "announcer".into(),
            version: "0.1.0".into(),
            digest: digest.clone(),
            size: 10,
            manifest: manifest.to_string(),
            published_by: admin,
            published_at_ms: 1,
        });
        let install_id = Ulid::from_parts(7, 7);
        config.installs.push(PluginInstall {
            install_id,
            group_id,
            plugin: "announcer".into(),
            version: "0.1.0".into(),
            digest: digest.clone(),
            state: InstallState::Active,
            paused: false,
            settings: "{}".into(),
            grants: Default::default(),
            account: UserId::new(install_id, realm_id),
            role_id: install_id,
            receiver: node_id,
            granted_by: admin,
            request: digest,
            revision: 1,
            active_since_ms: Some(1),
            failed: None,
            prerequisites: Vec::new(),
            activated_by: Some(node_id),
            widened: None,
            secrets: Default::default(),
            requested_by: None,
            requested_at_ms: None,
        });
        let row = config.to_bytes(&actor).unwrap();
        write_doc(
            &ctx,
            REALM_CONFIG_KEYSPACE,
            (*realm_id.as_bytes()).into(),
            row.into(),
        )
        .await;
        let restricted = AuthContext {
            user_id: admin,
            realm_id,
            path_restrictions: Some(vec![PathRestriction {
                pattern: format!("/{realm_id}/g/{group_id}/**"),
                permission: Permission::WRITE,
            }]),
            session: None,
        };
        (dir, state, restricted, install_id)
    }

    #[tokio::test]
    async fn secret_changes_unrestricted() {
        let (_dir, state, restricted, install_id) = seeded_install().await;
        let (ctx, realm_id) = (state.get_ctx(), state.get_realm_id());
        // A session restricted to the group's administration passes the admin check only.
        let id = Path(install_id.to_string());
        let body = Json(GrantsBody {
            grants: BTreeMap::new(),
            expected_revision: None,
        });
        let refused = put_grants(
            State(state.clone()),
            RealmAuth(restricted.clone()),
            id,
            body,
        );
        assert!(matches!(refused.await, Err(ServerError::Forbidden)));
        let after = read_config(&ctx, realm_id).await.unwrap();
        assert_eq!(after.installs[0].revision, 1);
        // The rule check itself: slots need an unrestricted session, no slots need none.
        let target = (Some(install_id), None);
        let checked = secret_session(&state, &restricted, target).await;
        assert!(matches!(checked, Err(ServerError::Forbidden)));
        let open = AuthContext {
            path_restrictions: None,
            ..restricted.clone()
        };
        assert!(secret_session(&state, &open, target).await.is_ok());
        assert!(
            secret_session(&state, &restricted, (None, None))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn stale_revision_conflicts() {
        let (_dir, state, restricted, install_id) = seeded_install().await;
        let (ctx, realm_id) = (state.get_ctx(), state.get_realm_id());
        let before = read_config(&ctx, realm_id).await.unwrap().installs[0].clone();
        let admin = AuthContext {
            path_restrictions: None,
            ..restricted
        };
        let grants = GrantsBody {
            grants: BTreeMap::from([("write".to_string(), Vec::new())]),
            expected_revision: Some(before.revision - 1),
        };
        let id = Path(install_id.to_string());
        let refused = put_grants(
            State(state.clone()),
            RealmAuth(admin.clone()),
            id,
            Json(grants),
        );
        assert!(matches!(refused.await, Err(ServerError::Conflict(_))));
        let version = VersionBody {
            version: before.digest.clone(),
            settings: None,
            expected_revision: Some(before.revision + 1),
        };
        let id = Path(install_id.to_string());
        let refused = put_version(State(state.clone()), RealmAuth(admin), id, Json(version));
        assert!(matches!(refused.await, Err(ServerError::Conflict(_))));
        let after = read_config(&ctx, realm_id).await.unwrap();
        assert_eq!(after.installs, vec![before]);
    }

    #[test]
    fn shows_update_requester() {
        let realm_id = RealmId::from_bytes([1u8; 32]);
        let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
        let admin = UserId::new(Ulid::from_bytes([3u8; 16]), realm_id);
        let requester = UserId::new(Ulid::from_bytes([5u8; 16]), realm_id);
        let group_id = Ulid::from_bytes([4u8; 16]);
        let install_id = Ulid::from_parts(7, 7);
        let digest = format!("sha256:{}", "ab".repeat(32));
        let config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        let install = PluginInstall {
            install_id,
            group_id,
            plugin: "announcer".into(),
            version: "0.2.0".into(),
            digest: digest.clone(),
            state: InstallState::Blocked,
            paused: false,
            settings: "{}".into(),
            grants: Default::default(),
            account: UserId::new(install_id, realm_id),
            role_id: install_id,
            receiver: node_id,
            granted_by: admin,
            request: digest,
            revision: 2,
            active_since_ms: Some(1),
            failed: None,
            prerequisites: Vec::new(),
            activated_by: Some(node_id),
            widened: None,
            secrets: Default::default(),
            requested_by: Some(requester),
            requested_at_ms: Some(1_762_700_000_000),
        };
        let shown = view_in(&config, install.clone());
        assert_eq!(
            shown.requested_by.as_deref(),
            Some(requester.to_string().as_str())
        );
        assert_eq!(
            shown.requested_at.as_deref(),
            Some("2025-11-09T14:53:20+00:00")
        );
        let cleared = view_in(
            &config,
            PluginInstall {
                requested_by: None,
                requested_at_ms: None,
                ..install
            },
        );
        assert_eq!((cleared.requested_by, cleared.requested_at), (None, None));
    }
}
