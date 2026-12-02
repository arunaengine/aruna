//! MCP tools that list the plugin versions published to the realm and a group's plugin installs,
//! read-only, through the same handlers as the REST routes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{JsonPayload, McpServer, internal_error, server_error};
use crate::auth::RealmAuth;
use crate::routes::plugin_installs::{InstallListQuery, list_installs};
use crate::routes::plugins::{PluginQuery, list_plugins};
use aruna_core::structs::identity::auth::Permission;
use axum::extract::{Query, State};
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Deserialize, Serialize, schemars::JsonSchema)]
pub struct PluginsInput {
    /// Optional filter: only the versions of the plugin with this name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The `next` value of the previous page (`name@version`); omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Entries per page, 1 to 1000; 100 when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct InstallsInput {
    /// The group's bare 26-character ULID; only a group admin may list its installs.
    pub group_id: String,
    /// The `next` value of the previous page; omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Entries per page, 1 to 1000; 100 when left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

fn payload<T: Serialize>(value: T) -> Result<Json<JsonPayload>, CallToolResult> {
    let value = serde_json::to_value(value).map_err(internal_error)?;
    Ok(Json(JsonPayload(value)))
}

pub(crate) fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::plugin_router()
}

#[tool_router(router = plugin_router)]
impl McpServer {
    #[tool(
        description = "List the plugin versions published to the realm, sorted by name and version, each with name, version, title, digest, size and who published it when. Pass the answer's next as cursor for the next page. Installing a plugin stays a human decision in the portal.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_plugins(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<PluginsInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "list_plugins", &input, Permission::READ)
            .await?;
        let query = PluginQuery {
            name: input.name,
            cursor: input.cursor,
            limit: input.limit,
        };
        let listed = list_plugins(State(self.state.clone()), RealmAuth(auth), Query(query))
            .await
            .map_err(server_error)?;
        payload(listed.0)
    }

    #[tool(
        description = "List the plugin installs of one group, sorted by install id, each with plugin, version, status, paused state, settings, granted permissions, connections, triggers and the names of the secrets its slots use, never their values. Only a group admin may list them. Pass the answer's next as cursor for the next page.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_plugin_installs(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<InstallsInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = self
            .checked(&parts, "list_plugin_installs", &input, Permission::READ)
            .await?;
        let query = InstallListQuery {
            group: input.group_id,
            cursor: input.cursor,
            limit: input.limit,
        };
        let listed = list_installs(State(self.state.clone()), RealmAuth(auth), Query(query))
            .await
            .map_err(server_error)?;
        payload(listed.0)
    }
}

#[cfg(test)]
#[path = "plugins_tests.rs"]
mod tests;
