//! MCP tools that list the caller's own and a group's secrets as metadata only: names, kinds,
//! field names and use rules. No tool reads or returns a secret value.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{JsonPayload, McpServer, internal_error, server_error};
use crate::auth::UnrestrictedAuth;
use crate::routes::secrets::{SecretListQuery, SecretPage, SecretView, group, user};
use aruna_core::structs::identity::auth::Permission;
use axum::extract::{Path, Query, State};
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
pub struct UserSecretsInput {
    /// The `next_cursor` of the previous page; omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Secrets per page, 1 to 200; 50 when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct GroupSecretsInput {
    /// The group's bare 26-character ULID; only a group admin may list its secrets.
    pub group_id: String,
    /// The `next_cursor` of the previous page; omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Secrets per page, 1 to 200; 50 when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// What a secret is, never what it holds.
#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SecretMetadata {
    pub name: String,
    pub kind: String,
    pub description: String,
    /// Names of the stored fields; their values are never returned.
    pub field_names: Vec<String>,
    /// The rules that say which consumer may use the secret and how it is delivered.
    pub uses: Vec<JsonPayload>,
    /// Whether the owner may read the value back through the REST surface.
    pub readable: bool,
    /// The secret has not fully reached this node yet and is not usable here.
    pub incomplete: bool,
    pub revision: String,
    pub created_by: String,
    pub created_at_ms: u64,
    pub updated_by: String,
    pub updated_at_ms: u64,
}

#[derive(Debug, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SecretsOutput {
    pub secrets: Vec<SecretMetadata>,
    /// Pass it as `cursor` for the next page; absent on the last page.
    pub next_cursor: Option<String>,
}

impl SecretMetadata {
    fn of(view: SecretView) -> Result<Self, CallToolResult> {
        let uses = (view.uses.iter())
            .map(|rule| serde_json::to_value(rule).map(JsonPayload))
            .collect::<Result<_, _>>()
            .map_err(internal_error)?;
        Ok(Self {
            name: view.name,
            kind: view.kind,
            description: view.description,
            field_names: view.fields,
            uses,
            readable: view.readable,
            incomplete: view.incomplete,
            revision: view.revision,
            created_by: view.created_by,
            created_at_ms: view.created_at_ms,
            updated_by: view.updated_by,
            updated_at_ms: view.updated_at_ms,
        })
    }
}

fn metadata(page: SecretPage) -> Result<Json<SecretsOutput>, CallToolResult> {
    let secrets = (page.secrets.into_iter())
        .map(SecretMetadata::of)
        .collect::<Result<_, _>>()?;
    Ok(Json(SecretsOutput {
        secrets,
        next_cursor: page.next_cursor,
    }))
}

pub(crate) fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::secret_router()
}

#[tool_router(router = secret_router)]
impl McpServer {
    #[tool(
        description = "List the caller's own user secrets as metadata only: name, kind, description, field names, use rules, whether the owner may read the value back, revision and timestamps. Secret values are never returned. Pass the answer's next_cursor as cursor for the next page.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_user_secrets(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<UserSecretsInput>,
    ) -> Result<Json<SecretsOutput>, CallToolResult> {
        let auth = self
            .checked(&parts, "list_user_secrets", &input, Permission::READ)
            .await?;
        let query = SecretListQuery {
            cursor: input.cursor,
            limit: input.limit,
        };
        let listed = user::list_user_secrets(
            State(self.state.clone()),
            UnrestrictedAuth(auth),
            Query(query),
        )
        .await
        .map_err(server_error)?;
        metadata(listed.0)
    }

    #[tool(
        description = "List one group's secrets as metadata only: name, kind, description, field names, use rules, revision and timestamps. Only a group admin may list them. Secret values are never returned. Pass the answer's next_cursor as cursor for the next page.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_group_secrets(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<GroupSecretsInput>,
    ) -> Result<Json<SecretsOutput>, CallToolResult> {
        let auth = self
            .checked(&parts, "list_group_secrets", &input, Permission::READ)
            .await?;
        let query = SecretListQuery {
            cursor: input.cursor,
            limit: input.limit,
        };
        let listed = group::list_group_secrets(
            State(self.state.clone()),
            UnrestrictedAuth(auth),
            Path(input.group_id),
            Query(query),
        )
        .await
        .map_err(server_error)?;
        metadata(listed.0)
    }
}

#[cfg(test)]
#[path = "secrets_tests.rs"]
mod tests;
