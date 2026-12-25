//! MCP tools that create a bucket, read its usage and metadata, describe it as a dataset, and list
//! the Iceberg namespaces, tables and schemas of a table bucket.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::compute::request_bearer;
use super::{
    JsonPayload, McpServer, authorize_tool, bad_request, explained, internal_error, parse_ulid,
    request_auth, server_error, tool_extras,
};
use crate::auth::RealmAuth;
use crate::error::ServerError;
use crate::routes::iceberg::{catalog_page, catalog_table};
use crate::routes::relay::node_directed;
use crate::routes::storage::bucket::dataset::{DescribeBucketRequest, describe_bucket};
use crate::routes::storage::bucket::metadata::{BucketIdentifierBody, get_bucket_metadata};
use crate::routes::storage::bucket::usage::{UsageQuery, get_bucket_usage};
use aruna_core::id::NodeId;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{BucketInfo, bucket_permission_path};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::group_backend::valid_bucket;
use aruna_ops_data::s3::bucket::create::{CreateBucketError, CreateBucketOperation};
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::str::FromStr;
use std::time::SystemTime;

type ToolResult = Result<Json<JsonPayload>, CallToolResult>;

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CreateBucketInput {
    /// The owning group's bare 26-character ULID; call `list_groups` for the ids the caller may
    /// use. The caller needs WRITE on the new bucket's path.
    pub group_id: String,
    /// Bucket name: 3 to 63 lowercase letters, digits, dots or hyphens, starting and ending with
    /// a letter or digit. Names are node-local, so the node must not hold one of that name yet.
    pub name: String,
    /// Optional realm node that creates and holds the bucket, as `get_realm_info` lists its
    /// nodes; the node answering this call when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct BucketInput {
    /// Bucket name as `list_buckets` reports it, without an `s3://` prefix or a key.
    pub bucket: String,
    /// Optional `node_id` from `list_buckets` that holds the bucket; found by name when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct IdentifierInput {
    /// The identifier scheme, such as `DOI`.
    pub name: String,
    /// The identifier itself, such as `10.5281/zenodo.14916843`.
    pub value: String,
    /// Its landing page, an `http` or `https` URL.
    pub url: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct DescribeInput {
    /// Bucket name as `list_buckets` reports it; it must not link a dataset yet.
    pub bucket: String,
    /// Optional `node_id` from `list_buckets` that holds the bucket; found by name when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// The dataset's title; not empty.
    pub title: String,
    /// The dataset's plain-text description; not empty.
    pub description: String,
    /// Optional version of the described data, such as `6.0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Optional license URL or SPDX id, such as `CC-BY-4.0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    /// Optional identifiers of the data, each with a landing page.
    #[serde(default)]
    pub identifiers: Vec<IdentifierInput>,
    /// Whether anyone may read the new dataset. Defaults to false.
    #[serde(default)]
    pub public: bool,
    /// Optional metadata path of the dataset in the group; `buckets/<bucket>` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct TablesInput {
    /// Name of a table bucket, as `list_buckets` reports it.
    pub bucket: String,
    /// Optional namespace whose tables to list; without it the namespaces are listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// The `next_cursor` of the previous answer; omit it for the first page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Optional `node_id` from `list_buckets` that holds the bucket; found by name when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct TableInput {
    /// Name of a table bucket, as `list_buckets` reports it.
    pub bucket: String,
    /// The table's namespace, as `list_tables` lists it.
    pub namespace: String,
    /// The table's name, as `list_tables` lists it for the namespace.
    pub table: String,
    /// Optional `node_id` from `list_buckets` that holds the bucket; found by name when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
}

fn payload<T: Serialize>(value: T) -> ToolResult {
    let value = serde_json::to_value(value).map_err(internal_error)?;
    Ok(Json(JsonPayload(value)))
}

pub(crate) fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::bucket_router()
}

#[tool_router(router = bucket_router)]
impl McpServer {
    #[tool(
        description = "Create an empty bucket for a group on one realm node, the node answering this call unless node_id names another. Answers the bucket name, group_id, node_id and creation time. A name the node already holds is refused; list_buckets shows the names in use.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false
        )
    )]
    pub async fn create_bucket(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<CreateBucketInput>,
    ) -> ToolResult {
        let auth = request_auth(&parts)?;
        let here = self.state.get_node_id();
        if let Some(node_id) = (input.node_id.as_deref()).map(parse_node).transpose()?
            && node_id != here
            && !node_directed(&self.state, &parts.headers).map_err(server_error)?
        {
            return Ok(Json(
                self.forward(&parts, node_id, "create_bucket", &input)
                    .await?,
            ));
        }
        let group_id = parse_ulid("group_id", &input.group_id, "call list_groups for ids")?;
        if !valid_bucket(&input.name) {
            return Err(bad_request(
                "name must have 3 to 63 lowercase letters, digits, dots or hyphens and start and \
                 end with a letter or digit",
            ));
        }
        let realm_id = self.state.get_realm_id();
        let path = bucket_permission_path(realm_id, group_id, here, &input.name);
        let extras = tool_extras("create_bucket", &input)?;
        authorize_tool(&self.state, &auth, path, Permission::WRITE, extras)
            .await
            .map_err(server_error)?;
        let info = new_bucket(&auth, group_id);
        let create = CreateBucketOperation::new(input.name.clone(), info).mapped();
        let created = drive(create, &self.state.get_ctx())
            .await
            .map_err(create_error)?;
        let created_at = chrono::DateTime::<chrono::Utc>::from(created.created_at).to_rfc3339();
        payload(json!({
            "bucket": input.name,
            "group_id": group_id.to_string(),
            "node_id": here.to_string(),
            "created_at": created_at,
        }))
    }

    #[tool(
        description = "Read one bucket's stored inventory: current objects, versions, delete markers, open multipart uploads, logical and referenced bytes, and whether the counters are complete. For a distributed bucket the key ranges are summed. Needs READ on the bucket.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn get_bucket_usage(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<BucketInput>,
    ) -> ToolResult {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.bucket, named, "");
        if let Some(node_id) = node.await? {
            return Ok(Json(
                self.forward(&parts, node_id, "get_bucket_usage", &input)
                    .await?,
            ));
        }
        self.allowed(&auth, "get_bucket_usage", &input, Permission::READ)
            .await?;
        let answer = get_bucket_usage(
            State(self.state.clone()),
            axum::Extension(Some(auth)),
            axum::Extension(request_bearer(&parts)),
            parts.headers.clone(),
            Path(input.bucket),
            Query(UsageQuery::default()),
        );
        payload(answer.await.map_err(server_error)?.0)
    }

    #[tool(
        description = "Read a bucket's metadata: whether it is shown as a database, its identifier rules, the dataset that describes it, and that dataset's title, description, version, license and identifiers now. Needs READ on the bucket. Use describe_bucket to link a new dataset to a bucket that has none.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn get_bucket_metadata(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<BucketInput>,
    ) -> ToolResult {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.bucket, named, "");
        if let Some(node_id) = node.await? {
            return Ok(Json(
                self.forward(&parts, node_id, "get_bucket_metadata", &input)
                    .await?,
            ));
        }
        self.allowed(&auth, "get_bucket_metadata", &input, Permission::READ)
            .await?;
        let answer = get_bucket_metadata(
            State(self.state.clone()),
            RealmAuth(auth),
            axum::Extension(request_bearer(&parts)),
            Path(input.bucket),
        );
        payload(answer.await.map_err(server_error)?.0)
    }

    #[tool(
        description = "Describe a bucket as a dataset: create a dataset in the bucket's group whose root entity carries the title, description, version, license and identifiers and has the whole bucket as its part, then link it in the bucket's metadata. Needs a group admin. A bucket that already links a dataset is refused; edit that dataset with replace_dataset instead.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false
        )
    )]
    pub async fn describe_bucket(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<DescribeInput>,
    ) -> ToolResult {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.bucket, named, "");
        if let Some(node_id) = node.await? {
            return Ok(Json(
                self.forward(&parts, node_id, "describe_bucket", &input)
                    .await?,
            ));
        }
        self.allowed(&auth, "describe_bucket", &input, Permission::WRITE)
            .await?;
        let identifiers = (input.identifiers.into_iter())
            .map(|identifier| BucketIdentifierBody {
                name: identifier.name,
                value: identifier.value,
                url: identifier.url,
            })
            .collect();
        let request = DescribeBucketRequest {
            title: input.title,
            description: input.description,
            version: input.version,
            license: input.license,
            identifiers,
            public: input.public,
            path: input.path,
        };
        let answer = describe_bucket(
            State(self.state.clone()),
            RealmAuth(auth),
            axum::Extension(request_bearer(&parts)),
            Path(input.bucket),
            Ok(axum::Json(request)),
        );
        payload(answer.await.map_err(server_error)?.1.0)
    }

    #[tool(
        description = "List the Iceberg namespaces of a table bucket, or the tables of one namespace when namespace is given. Answers the names and next_cursor when more follow. Read a table's schema with describe_table and its rows with query_sql.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_tables(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<TablesInput>,
    ) -> ToolResult {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.bucket, named, "");
        if let Some(node_id) = node.await? {
            return Ok(Json(
                self.forward(&parts, node_id, "list_tables", &input).await?,
            ));
        }
        self.allowed(&auth, "list_tables", &input, Permission::READ)
            .await?;
        let place = (input.bucket.clone(), input.namespace.clone());
        let page = catalog_page(self.state.clone(), auth, place, input.cursor.clone())
            .await
            .map_err(server_error)?;
        payload(listing(&input, &page))
    }

    #[tool(
        description = "Describe one Iceberg table of a table bucket: its location, format version, current schema with field ids, names, types and whether each is required, partition spec, current snapshot and properties. Call list_tables for the namespace and table names.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn describe_table(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        Parameters(input): Parameters<TableInput>,
    ) -> ToolResult {
        let auth = request_auth(&parts)?;
        let named = input.node_id.as_deref();
        let node = self.bucket_node((&parts, &auth), &input.bucket, named, "");
        if let Some(node_id) = node.await? {
            return Ok(Json(
                self.forward(&parts, node_id, "describe_table", &input)
                    .await?,
            ));
        }
        self.allowed(&auth, "describe_table", &input, Permission::READ)
            .await?;
        let path = (
            input.bucket.clone(),
            input.namespace.clone(),
            input.table.clone(),
        );
        let loaded = catalog_table(self.state.clone(), auth, path)
            .await
            .map_err(server_error)?;
        payload(table_summary(&input, &loaded))
    }
}

impl McpServer {
    /// Admits a bucket tool that runs here under the policies of the realm and the bucket's
    /// group; the handler checks the bucket's own permission.
    async fn allowed<T: Serialize>(
        &self,
        auth: &AuthContext,
        tool: &str,
        input: &T,
        permission: Permission,
    ) -> Result<(), CallToolResult> {
        let extras = tool_extras(tool, input)?;
        super::authorize_self(&self.state, auth, permission, extras)
            .await
            .map_err(server_error)
    }
}

fn parse_node(value: &str) -> Result<NodeId, CallToolResult> {
    NodeId::from_str(value)
        .map_err(|_| bad_request("node_id must be a node id as get_realm_info lists the nodes"))
}

fn new_bucket(auth: &AuthContext, group_id: ulid::Ulid) -> BucketInfo {
    BucketInfo {
        group_id,
        created_at: SystemTime::now(),
        created_by: auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

fn create_error(error: CreateBucketError) -> CallToolResult {
    match error {
        CreateBucketError::BucketAlreadyExists => explained(
            ServerError::Conflict("bucket exists".to_string()),
            "this node already holds a bucket of that name; pick another name",
        ),
        CreateBucketError::ProviderBucket(error) => bad_request(format!(
            "the group's default storage could not link a provider bucket: {error}"
        )),
        error => internal_error(error),
    }
}

/// The catalog page with plain names and the cursor of the next page.
fn listing(input: &TablesInput, page: &Value) -> Value {
    let next_cursor = page.get("next-page-token").cloned().unwrap_or(Value::Null);
    match &input.namespace {
        Some(namespace) => {
            let tables = (page.get("identifiers").and_then(Value::as_array))
                .into_iter()
                .flatten()
                .filter_map(|identifier| identifier.get("name").cloned())
                .collect::<Vec<_>>();
            json!({
                "bucket": input.bucket,
                "namespace": namespace,
                "tables": tables,
                "next_cursor": next_cursor,
            })
        }
        None => {
            let namespaces = (page.get("namespaces").and_then(Value::as_array))
                .into_iter()
                .flatten()
                .filter_map(|levels| levels.get(0).cloned())
                .collect::<Vec<_>>();
            json!({
                "bucket": input.bucket,
                "namespaces": namespaces,
                "next_cursor": next_cursor,
            })
        }
    }
}

/// The parts of Iceberg table metadata a caller reads to query the table.
fn table_summary(input: &TableInput, loaded: &Value) -> Value {
    let metadata = loaded.get("metadata").unwrap_or(&Value::Null);
    let field = |name: &str| metadata.get(name).cloned().unwrap_or(Value::Null);
    let schema_id = metadata.get("current-schema-id");
    let schema = (metadata.get("schemas").and_then(Value::as_array))
        .and_then(|schemas| {
            schemas
                .iter()
                .find(|schema| schema.get("schema-id") == schema_id)
        })
        .cloned()
        .unwrap_or(Value::Null);
    let spec_id = metadata.get("default-spec-id");
    let partition = (metadata.get("partition-specs").and_then(Value::as_array))
        .and_then(|specs| specs.iter().find(|spec| spec.get("spec-id") == spec_id))
        .cloned()
        .unwrap_or(Value::Null);
    json!({
        "bucket": input.bucket,
        "namespace": input.namespace,
        "table": input.table,
        "metadata_location": loaded.get("metadata-location").cloned().unwrap_or(Value::Null),
        "format_version": field("format-version"),
        "table_uuid": field("table-uuid"),
        "location": field("location"),
        "schema": schema,
        "partition_spec": partition,
        "current_snapshot_id": field("current-snapshot-id"),
        "properties": field("properties"),
    })
}

#[cfg(test)]
#[path = "buckets_tests.rs"]
mod tests;
