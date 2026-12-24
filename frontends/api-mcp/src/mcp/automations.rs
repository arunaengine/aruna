//! MCP tools for workflow automations: create, update, list, read, check, start, follow, pause,
//! resume, delete and request approval. Agents can never approve an automation or a stage.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use axum::extract::{Path, Query, State};
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};

use super::{JsonPayload, McpServer, server_error};
use crate::auth::{RealmAuth, UnrestrictedAuth};
use crate::error::{JsonBody, ServerError};
use crate::routes::execution::automations::{events, lifecycle, records, run_wire, runs, wire};
use aruna_core::structs::identity::auth::Permission;

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CreateInput {
    /// 26-character ULID of the group that owns the automation.
    pub group_id: String,
    /// Human-readable automation name (1 to 120 characters).
    pub name: String,
    /// Optional plain-text description of what the automation does.
    #[serde(default)]
    pub description: String,
    /// Automation spec JSON object with `triggers`, `stages` (up to 16) and `scope`.
    pub spec: JsonPayload,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct UpdateInput {
    /// 26-character ULID of the automation to update.
    pub automation_id: String,
    /// Current revision number for optimistic concurrency control.
    pub expected_revision: u64,
    /// Optional replacement name.
    pub name: Option<String>,
    /// Optional replacement description.
    pub description: Option<String>,
    /// Optional replacement spec JSON object; widening changes on an active automation wait
    /// for admin approval.
    pub spec: Option<JsonPayload>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct AutoIdInput {
    /// 26-character ULID of the automation.
    pub automation_id: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CheckInput {
    /// 26-character ULID of the automation to dry-run check.
    pub automation_id: String,
    /// Optional sample trigger values JSON object used to validate workflow input forms.
    pub sample_values: Option<JsonPayload>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct RevisionInput {
    /// 26-character ULID of the automation.
    pub automation_id: String,
    /// Optional current revision number for optimistic concurrency control.
    pub expected_revision: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ListAutosInput {
    /// 26-character ULID of the group whose automations are listed.
    pub group_id: String,
    /// Optional lifecycle filter: `draft`, `waiting_for_approval`, `active`, `paused` or
    /// `removed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<String>,
    /// Optional workflow ULID filter: the linked workflow or any `run` stage's workflow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    /// The `next_cursor` of the previous page; omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Maximum items to return, 1 to 500.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
pub struct FiringsInput {
    /// Optional 26-character ULID of a group whose automation runs are listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// Optional 26-character ULID of one automation whose runs are listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub automation_id: Option<String>,
    /// Optional state filter: `running`, `waiting_for_approval`, `needs_attention`,
    /// `cancelling`, `succeeded`, `failed`, `cancelled` or `skipped`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// The `next_cursor` of the previous page; omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Maximum items to return, 1 to 500.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct FiringInput {
    /// 26-character ULID of the automation run (firing), from `automation_list_firings`.
    pub firing_id: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct StartInput {
    /// 26-character ULID of the active automation to start by hand.
    pub automation_id: String,
    /// Optional JSON object of trigger values that fill the workflow input form.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<JsonPayload>,
}

fn payload<T: Serialize>(value: T) -> Result<Json<JsonPayload>, CallToolResult> {
    let value = serde_json::to_value(value).map_err(super::internal_error)?;
    Ok(Json(JsonPayload(value)))
}

async fn automation_state(
    server: &McpServer,
    parts: &http::request::Parts,
    tool_name: &str,
    input: RevisionInput,
    pause: bool,
) -> Result<Json<JsonPayload>, CallToolResult> {
    let auth = server
        .checked(parts, tool_name, &input, Permission::WRITE)
        .await?;
    let (state, auth) = (server.handler_state(), UnrestrictedAuth(auth));
    let path = Path(input.automation_id);
    let body = JsonBody(wire::RevisionBody {
        expected_revision: input.expected_revision,
    });
    let changed = match pause {
        true => lifecycle::pause_automation(state, auth, path, body).await,
        false => lifecycle::resume_automation(state, auth, path, body).await,
    };
    payload(changed.map_err(server_error)?.0)
}

pub fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::automation_router()
}

#[tool_router(router = automation_router)]
impl McpServer {
    #[tool(
        description = "Create a draft workflow automation in a group. Draft automations never run until a human group admin approves them.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn automation_create(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<CreateInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_create", &input, Permission::WRITE)
            .await?;
        let spec: wire::SpecBody =
            serde_json::from_value(input.spec.0).map_err(super::bad_request)?;
        let req = wire::CreateAutoRequest {
            group_id: input.group_id,
            name: input.name,
            description: input.description,
            spec,
            workflow_id: None,
        };
        let (_, axum::Json(created)) = records::create_automation(
            State(self.state.clone()),
            UnrestrictedAuth(auth),
            JsonBody(req),
        )
        .await
        .map_err(server_error)?;
        payload(created)
    }

    #[tool(
        description = "Update a workflow automation using optimistic expected_revision. Widening changes on an active automation are staged as pending until a human group admin approves them.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn automation_update(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<UpdateInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_update", &input, Permission::WRITE)
            .await?;
        let spec = input
            .spec
            .map(|p| serde_json::from_value(p.0))
            .transpose()
            .map_err(super::bad_request)?;
        let req = wire::UpdateAutoRequest {
            expected_revision: input.expected_revision,
            name: input.name,
            description: input.description,
            spec,
            workflow_id: None,
        };
        let axum::Json(updated) = records::update_automation(
            State(self.state.clone()),
            UnrestrictedAuth(auth),
            Path(input.automation_id),
            JsonBody(req),
        )
        .await
        .map_err(server_error)?;
        payload(updated)
    }

    #[tool(
        description = "Read a workflow automation record including its active spec, pending change and approval state.",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    pub async fn automation_get(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<AutoIdInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_get", &input, Permission::READ)
            .await?;
        let axum::Json(auto) = records::get_automation(
            State(self.state.clone()),
            RealmAuth(auth),
            Path(input.automation_id),
        )
        .await
        .map_err(server_error)?;
        payload(auto)
    }

    #[tool(
        description = "Dry-run check a workflow automation's DAG, scope, workflow values, copy destination previews and sandbox requirements without side effects.",
        annotations(read_only_hint = true, destructive_hint = false)
    )]
    pub async fn automation_check(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<CheckInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_check", &input, Permission::READ)
            .await?;
        let req = wire::CheckRequest {
            sample_values: input.sample_values.map(|v| v.0),
        };
        let axum::Json(report) = lifecycle::check_automation(
            State(self.state.clone()),
            RealmAuth(auth),
            Path(input.automation_id),
            JsonBody(req),
        )
        .await
        .map_err(server_error)?;
        payload(report)
    }

    #[tool(
        description = "Submit a draft or pending workflow automation change for human group admin approval. Agents cannot approve automations.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn automation_request_approval(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<RevisionInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(
                &parts,
                "automation_request_approval",
                &input,
                Permission::WRITE,
            )
            .await?;
        let req = wire::RevisionBody {
            expected_revision: input.expected_revision,
        };
        let axum::Json(auto) = lifecycle::request_approval(
            State(self.state.clone()),
            UnrestrictedAuth(auth),
            Path(input.automation_id),
            JsonBody(req),
        )
        .await
        .map_err(server_error)?;
        payload(auto)
    }

    #[tool(
        description = "Pause an active workflow automation so new matched events are kept without starting runs.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn automation_pause(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<RevisionInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        automation_state(self, &parts, "automation_pause", input, true).await
    }

    #[tool(
        description = "List the workflow automations of one group with their lifecycle, revision, triggers and stages, optionally filtered by lifecycle or workflow. Pass the answer's next_cursor as cursor for the next page.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn automation_list(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<ListAutosInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_list", &input, Permission::READ)
            .await?;
        let query = wire::ListAutoQuery {
            group_id: input.group_id,
            lifecycle: input.lifecycle,
            workflow_id: input.workflow_id,
            cursor: input.cursor,
            limit: input.limit,
        };
        let axum::Json(page) =
            records::list_automations(State(self.state.clone()), RealmAuth(auth), Query(query))
                .await
                .map_err(server_error)?;
        payload(page)
    }

    #[tool(
        description = "Resume a paused workflow automation so matched events start runs again. Only an automation a human admin approved can be active; this tool never approves.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn automation_resume(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<RevisionInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        automation_state(self, &parts, "automation_resume", input, false).await
    }

    #[tool(
        description = "Delete a workflow automation for good: it stops matching events and starting runs. Runs it already started keep running; cancel them separately.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true
        )
    )]
    pub async fn automation_delete(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<AutoIdInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_delete", &input, Permission::WRITE)
            .await?;
        let id = input.automation_id.clone();
        records::delete_automation(State(self.state.clone()), UnrestrictedAuth(auth), Path(id))
            .await
            .map_err(server_error)?;
        payload(serde_json::json!({ "automation_id": input.automation_id, "deleted": true }))
    }

    #[tool(
        description = "List automation runs (firings), newest first, filtered by group, automation or state; give group_id or automation_id. Each run carries its stage states and the workflow runs it started. Pass the answer's next_cursor as cursor for the next page.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn automation_list_firings(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<FiringsInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_list_firings", &input, Permission::READ)
            .await?;
        let query = run_wire::FiringQuery {
            group_id: input.group_id,
            automation_id: input.automation_id,
            state: input.state,
            cursor: input.cursor,
            limit: input.limit,
        };
        let axum::Json(page) =
            runs::list_firings(State(self.state.clone()), RealmAuth(auth), Query(query))
                .await
                .map_err(server_error)?;
        payload(page)
    }

    #[tool(
        description = "Read one automation run (firing) with its stage states, committed receipts, human resolutions and the workflow runs it started.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn automation_get_firing(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<FiringInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_get_firing", &input, Permission::READ)
            .await?;
        let axum::Json(firing) = runs::get_firing(
            State(self.state.clone()),
            RealmAuth(auth),
            Path(input.firing_id),
        )
        .await
        .map_err(server_error)?;
        payload(firing)
    }

    #[tool(
        description = "Start an active workflow automation by hand with optional trigger values, as its manual trigger does. Answers the new automation run; a run whose conditions do not hold, or an automation that is not active, is refused with the reason.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false
        )
    )]
    pub async fn automation_start(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<StartInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "automation_start", &input, Permission::WRITE)
            .await?;
        let body = run_wire::StartRequest {
            values: input.values.map(|values| values.0),
        };
        let response = events::start_automation(
            State(self.state.clone()),
            UnrestrictedAuth(auth),
            Path(input.automation_id),
            JsonBody(body),
        )
        .await
        .map_err(server_error)?;
        started(response).await
    }
}

/// The started run of a manual start; a refused start keeps the route's reason.
async fn started(response: axum::response::Response) -> Result<Json<JsonPayload>, CallToolResult> {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .map_err(super::internal_error)?;
    let body: serde_json::Value = serde_json::from_slice(&bytes).map_err(super::internal_error)?;
    if status.is_success() {
        return Ok(Json(JsonPayload(body)));
    }
    let reason = (body.get("message").or_else(|| body.get("error")))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("the automation was not started");
    Err(server_error(ServerError::Conflict(reason.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;

    // A refused manual start keeps the route's reason; a started one answers the run.
    #[tokio::test]
    async fn start_keeps_reason() {
        let conflict = axum::http::StatusCode::CONFLICT;
        let body = serde_json::json!({"error": "conditions_not_met", "message": "It was 22:00."});
        let refused = started((conflict, axum::Json(body)).into_response()).await;
        let refused = crate::mcp::refused(refused).structured_content.unwrap();
        assert_eq!(refused["code"], "Conflict");
        assert!(
            refused["error"]
                .as_str()
                .unwrap_or_default()
                .contains("22:00")
        );
        let accepted = axum::http::StatusCode::ACCEPTED;
        let run = serde_json::json!({"firing_id": "01K8W2A0000000000000000000"});
        let answered = started((accepted, axum::Json(run.clone())).into_response()).await;
        assert_eq!(answered.unwrap().0.0, run);
    }
}
