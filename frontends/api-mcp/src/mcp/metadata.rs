//! MCP metadata tools for profiles, dataset search, validation, writes, deletes and SPARQL
//! queries. They go through the shared metadata adapter instead of calling REST handlers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::data::{ReadObjectInput, ReadObjectOutput, read_text};
use super::{
    JsonPayload, McpServer, authorize_tool, bad_request, empty_extras, explained, internal_error,
    parse_ulid, request_auth, server_error, tool_extras,
};
use crate::error::ServerError;
use crate::lookup::actor;
use aruna_core::metadata::api::{CreateDocumentPayload, RoCrateExportView, UpdateDocumentMutation};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_ops_data::metadata::api::document_query::DocumentQueryOperation;
use aruna_ops_data::metadata::api::export_types::ExportMetadataRequest;
use aruna_ops_data::metadata::api::read::query_metadata;
use aruna_ops_data::metadata::api::read_types::{
    DocumentQueryRequest, MetadataQueryRequest, MetadataReferencesRequest,
};
use aruna_ops_data::metadata::api::realm_search::search_metadata;
use aruna_ops_data::metadata::api::references::ReferencesOperation;
use aruna_ops_data::metadata::api::search_types::MetadataSearchRequest;
use aruna_ops_data::metadata::forward::authorized_create::DocumentCreate;
use aruna_ops_data::metadata::forward::routed::export::RoutedExportOperation;
use aruna_ops_data::metadata::forward::routed::update::{DocumentUpdate, RouteUpdateOperation};
use aruna_ops_data::metadata::forward::routed::write::RouteDeleteOperation;
use aruna_ops_data::metadata::profile::validation::ProfileAssessOperation;
use aruna_ops_identity::auth::request_authorization::AuthorizeDocumentOperation;
use aruna_runner::driver::drive;
use rmcp::Json;
use rmcp::handler::server::tool::Extension;
use rmcp::model::CallToolResult;
use rmcp::{schemars, tool, tool_router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use ulid::Ulid;

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct IdInput {
    /// Bare metadata document ULID from search, profile listing, or dataset creation.
    /// Do not pass the permission-path form or a graph IRI.
    pub id: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ProfileInput {
    /// The Profile's bare 26-character document ULID, its path `profiles/<slug>`, or the slug
    /// alone. A path or slug resolves to the Profile visible at that path.
    pub id: String,
    /// Optional group ULID holding the Profile, to pick one when several groups keep a Profile
    /// at the same path. Ignored for a document ULID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CreateProfileInput {
    /// Owning group's bare 26-character ULID; the caller needs write permission on its
    /// metadata. Call `list_groups` for the ids the caller may use.
    pub group_id: String,
    /// The Profile's slug, such as `microscopy`; it is stored at `profiles/<slug>`.
    pub slug: String,
    /// The Profile as one RO-Crate JSON-LD object with a top-level `@context` and a `@graph`
    /// array. Its root declares the type `http://www.w3.org/ns/dx/prof/Profile` and its rules
    /// are entities with `encodingFormat` `text/turtle` and the Turtle in `text`.
    pub rocrate: JsonPayload,
    /// Whether every realm user may read and use the Profile. Defaults to false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct UpdateProfileInput {
    /// The Profile's bare 26-character document ULID, its path `profiles/<slug>`, or the slug.
    pub id: String,
    /// Optional group ULID holding the Profile, to pick one when a slug is ambiguous.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// The complete replacement Profile crate; read the current one with `get_profile` first.
    pub rocrate: JsonPayload,
    /// New visibility for the Profile. Omit to keep the current one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct DatasetSearchInput {
    /// Plain-text query over indexed names, descriptions, keywords, and identifiers.
    /// Operators are stripped and terms use OR. It may be empty with `conforms_to`.
    pub q: String,
    /// Exact absolute `conformsTo` IRI declared by the root entity.
    /// Use an RO-Crate specification IRI or a Profile IRI from `list_profiles`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conforms_to: Option<String>,
    /// Restrict hits to one group's bare 26-character ULID. Call `list_groups`
    /// for the ids the caller may use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    /// Maximum hits to return. Defaults to 25 and is silently clamped to the
    /// range 1 to 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ValidateInput {
    /// RO-Crate JSON-LD object with `@context`, `@graph`, a complete `./` Dataset, and descriptor.
    /// The descriptor targets `./`; one Profile may be named. Files use their content address as
    /// `@id` and `s3://bucket/key` as `contentUrl`.
    pub rocrate: JsonPayload,
    /// Target group from `list_groups`. Its private Profile is eligible during validation.
    /// Without a group, only public Profiles resolve.
    #[serde(default)]
    pub group_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CreateDatasetInput {
    /// Owning group's bare 26-character ULID, for example
    /// `01JZ8Y6T0K4W7M2N9Q5R3S8V1X`. Call `list_groups` for the ids the caller
    /// may use; the caller needs write permission on the group.
    pub group_id: String,
    /// Metadata document path inside the group. Surrounding slashes are trimmed.
    /// It must be nonempty and is distinct from a bucket key or URL.
    pub path: String,
    /// The crate to store, as one RO-Crate JSON-LD object with a top-level
    /// `@context` and a `@graph` array. Check it with `validate_dataset` first:
    /// the same structural and Profile rules decide this write.
    pub rocrate: JsonPayload,
    /// Whether the document is readable outside the owning group. Defaults to
    /// false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ReplaceDatasetInput {
    /// The document's bare 26-character ULID, for example
    /// `01JZ8Y6T0K4W7M2N9Q5R3S8V1X`, from `search_datasets`, `get_dataset`, or
    /// the `create_dataset` answer.
    pub id: String,
    /// The complete replacement crate as one RO-Crate JSON-LD object with a
    /// top-level `@context` and a `@graph` array. It replaces the stored crate
    /// rather than merging into it, so start from `get_dataset`.
    pub rocrate: JsonPayload,
    /// New visibility for the document. Omit to keep the current one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct SparqlInput {
    /// SPARQL SELECT or ASK query of at most 65536 bytes and LIMIT at most 10000.
    /// Realm-wide SELECT must be DISTINCT over one triple pattern with no OFFSET or SERVICE,
    /// or over two patterns that share a variable with no modifier but LIMIT.
    pub query: String,
    /// Run the query against one document's graph instead of all visible
    /// metadata, given as that document's bare 26-character ULID from
    /// `search_datasets`. The single-pattern restriction does not apply then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ReferencesInput {
    /// Absolute IRI to find backlinks for, matched as the object of a triple,
    /// for example `https://w3id.org/aruna/profile/01JZ8Y6T0K4W7M2N9Q5R3S8V1X`.
    /// A relative or malformed IRI is refused.
    pub iri: String,
    /// Absolute predicate IRI to match exactly, for example
    /// `http://purl.org/dc/terms/conformsTo`. Omit to accept any predicate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicate: Option<String>,
    /// Maximum references to return. Defaults to 25 and is silently clamped to
    /// the range 1 to 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

pub(crate) fn toolset() -> rmcp::handler::server::router::tool::ToolRouter<McpServer> {
    McpServer::metadata_router()
}

#[tool_router(router = metadata_router)]
impl McpServer {
    #[tool(
        description = "List the Aruna Profile documents under `profiles/` that the caller may read, each with document_id, group_id, document_path, visibility, timestamps, and an RO-Crate summary. Call it to find the Profile a dataset should conform to: a Profile's conformsTo IRI is `https://w3id.org/aruna/profile/<document_id>`. Use get_profile for the full crate and its SHACL rules. Takes no arguments and returns at most 1000 entries.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn list_profiles(
        &self,
        Extension(parts): Extension<http::request::Parts>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        metadata_probe(self, &auth, "list_profiles", empty_extras("list_profiles")).await?;
        let response = crate::metadata::run_document_list(
            &self.state,
            Some(auth.clone()),
            crate::metadata::model::ListMetadataQuery {
                group_id: None,
                path_prefix: Some("profiles/".to_string()),
                include: Some("summary".to_string()),
                limit: Some(1_000),
                offset: Some(0),
                order: None,
            },
            None,
        )
        .await
        .map_err(server_error)?;
        for document in &response.documents {
            authorize_summary(
                self,
                &auth,
                (&document.group_id, &document.document_path),
                (&document.document_id, document.public),
                empty_extras("list_profiles"),
            )
            .await?;
        }
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }

    #[tool(
        description = "Read one Profile by document id, by its path profiles/<slug> or by the slug, and return its raw RO-Crate with every SHACL Turtle rule (shacl_turtle), every mode.json artifact (mode_json, application/json) and every JSON Schema artifact (schema_json, application/schema+json), including artifacts stored as separate objects on any node. Call list_profiles for valid ids. Read the rules to learn what a conforming crate must carry, then check a draft with validate_dataset. A document outside `profiles/` answers Not found.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn get_profile(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<ProfileInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("get_profile", &input)?;
        let id = IdInput {
            id: profile_id(self, &auth, (&input.id, input.group_id.as_deref())).await?,
        };
        let bearer = request_bearer(&parts);
        let (record, crate_value) = load_raw(self, &auth, bearer, &id, "get_profile").await?;
        if !record.document_path.starts_with("profiles/") {
            return Err(explained(
                crate::error::ServerError::NotFound,
                "that document is not stored under profiles/, so it is not a Profile; call \
                 list_profiles for Profile ids or get_dataset for a plain document",
            ));
        }
        let call = (&parts, &auth, &extras);
        let turtle = self.artifacts(call, &crate_value, Artifact::Turtle).await?;
        let mode = self.artifacts(call, &crate_value, Artifact::Mode).await?;
        let schema = self.artifacts(call, &crate_value, Artifact::Schema).await?;
        Ok(Json(JsonPayload(json!({
            "profile": crate_value,
            "shacl_turtle": turtle,
            "mode_json": mode.iter().map(|text| json_text(text)).collect::<Vec<_>>(),
            "schema_json": schema.iter().map(|text| json_text(text)).collect::<Vec<_>>(),
        }))))
    }

    #[tool(
        description = "Search visible dataset metadata by free text, exact conformance IRI, and group, returning ranked hits with document_id, document_path, graph_iri, subject_iri, subject_types, title, and snippet. One hit is one matched RDF subject, so a crate's root dataset and its file entities match separately and subject_types carries the subject's rdf:type IRIs. Give q, conforms_to, or both; an empty q with no conforms_to is refused. Pass a hit's document_id to get_dataset for the full crate. Use search when the target may be a bucket, group, or user instead, and count_datasets to count the caller's datasets rather than paging hits, since this returns at most 100 ranked hits, not a total.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn search_datasets(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<DatasetSearchInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("search_datasets", &input)?;
        let group_id = input.group_id.as_deref().map(parse_group).transpose()?;
        // As in REST, a group filter only narrows the hits, each checked for the caller.
        metadata_probe(self, &auth, "search_datasets", extras).await?;
        let result = drive(
            search_metadata(
                self.state.get_realm_id(),
                self.state.get_node_id(),
                MetadataSearchRequest {
                    auth: Some(auth),
                    bearer_token: request_bearer(&parts)
                        .map(|carrier| carrier.as_str().to_string()),
                    graph_iris: None,
                    query: input.q,
                    conforms_to: input.conforms_to,
                    group_id,
                    limit: input.limit,
                    cursor: None,
                    mode: None,
                    target_nodes: None,
                },
            ),
            self.state.get_ctx().as_ref(),
        )
        .await
        .map_err(ServerError::from)
        .map_err(search_error)?;
        let response = crate::metadata::model::SearchResultsResponse {
            hits: result
                .hits
                .into_iter()
                .map(crate::metadata::map_search_hit)
                .collect(),
            next_cursor: result.next_cursor,
            nodes_queried: result.fanout_stats.nodes_queried,
            nodes_failed: result.fanout_stats.nodes_failed,
            truncated: result.truncated,
        };
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }

    #[tool(
        description = "Read one metadata document and return its raw accepted RO-Crate revision with the projection state. Call search_datasets or list_profiles for a valid document_id. The answer is the stored crate, so use it as the starting point for replace_dataset rather than rebuilding a crate from a summary.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn get_dataset(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<IdInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let (_, value) =
            load_raw(self, &auth, request_bearer(&parts), &input, "get_dataset").await?;
        Ok(Json(JsonPayload(value)))
    }

    #[tool(
        description = "Run the structural and Profile checks a metadata write applies and return the verdict without storing anything. Call it before create_dataset and replace_dataset and repair every reported item until `accepted` is true. Pass the group_id the dataset will be saved in, otherwise only public Profiles are resolved; the caller must be able to read that group's metadata. Structural violations carry a code and a JSON pointer, Profile findings carry the failing SHACL rule and its focus node. It creates and changes nothing.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn validate_dataset(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<ValidateInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("validate_dataset", &input)?;
        let group_id = input.group_id.as_deref().map(parse_group).transpose()?;
        // A group scope resolves that group's non-public Profiles.
        match group_id {
            Some(group_id) => {
                authorize_tool(
                    &self.state,
                    &auth,
                    metadata_group_path(self, group_id),
                    Permission::READ,
                    extras,
                )
                .await
                .map_err(server_error)?;
            }
            None => metadata_probe(self, &auth, "validate_dataset", extras).await?,
        }
        let jsonld = rocrate_json(&input.rocrate.0)?;
        let context = self.state.get_ctx();
        let local_node = context.net_handle.as_ref().map(|net| net.node_id());
        let preview = ProfileAssessOperation::preview(local_node, group_id, jsonld);
        let preview = drive(preview, &context)
            .await
            .map_err(ServerError::from)
            .map_err(server_error)?;
        let response = crate::metadata::model::ProfilePreviewResponse::from(preview);
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }

    #[tool(
        description = "Create a new metadata document from an RO-Crate and return the accepted registry summary, including the new document_id. Check the crate with validate_dataset first and call list_groups for a group_id the caller may write to. Use replace_dataset to change an existing document instead of creating a second one at another path. Acceptance is durable, but the document may need a moment before get_dataset can read it. When the group has a default storage location, the new dataset stores its files there, and an unusable default refuses the create with the reason.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn create_dataset(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<CreateDatasetInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let extras = tool_extras("create_dataset", &input)?;
        self.create_document(&parts, input, extras).await
    }

    #[tool(
        description = "Create a Profile: store an RO-Crate as a metadata document at profiles/<slug> in a group and return its registry summary with the new document_id. A Profile's root declares the type http://www.w3.org/ns/dx/prof/Profile and carries its SHACL rules as text/turtle entities; it may add mode.json and schema.json artifacts. Datasets name it in conformsTo as https://w3id.org/aruna/profile/<document_id>. Use update_profile to change an existing Profile.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn create_profile(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<CreateProfileInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let extras = tool_extras("create_profile", &input)?;
        let slug = profile_slug(&input.slug)?;
        let document = CreateDatasetInput {
            group_id: input.group_id,
            path: format!("profiles/{slug}"),
            rocrate: input.rocrate,
            public: input.public,
        };
        self.create_document(&parts, document, extras).await
    }

    #[tool(
        description = "Replace one document's entire RO-Crate and optionally change its visibility, returning the updated registry summary. The crate is replaced, not merged, so read the current one with get_dataset and edit that. Validate the result with validate_dataset before writing. Use create_dataset when the document does not exist yet.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn replace_dataset(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<ReplaceDatasetInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let extras = tool_extras("replace_dataset", &input)?;
        self.replace_document(&parts, input, extras).await
    }

    #[tool(
        description = "Replace one Profile's entire RO-Crate and optionally its visibility, found by document id, profiles/<slug> path or slug, and return the updated registry summary. The crate is replaced, not merged, so read the current one with get_profile and edit that. Datasets that conform to the Profile are checked against the new revision on their next write. A document outside profiles/ is refused.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    pub async fn update_profile(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<UpdateProfileInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("update_profile", &input)?;
        let id = profile_id(self, &auth, (&input.id, input.group_id.as_deref())).await?;
        let record = crate::metadata::load_document_record(&self.state, parse_document(&id)?)
            .await
            .map_err(document_error)?;
        if !record.document_path.starts_with("profiles/") {
            return Err(explained(
                crate::error::ServerError::BadRequest,
                "that document is not stored under profiles/, so it is not a Profile; use \
                 replace_dataset for a plain document",
            ));
        }
        let document = ReplaceDatasetInput {
            id,
            rocrate: input.rocrate,
            public: input.public,
        };
        self.replace_document(&parts, document, extras).await
    }

    #[tool(
        description = "Delete one metadata document, a dataset or a Profile, by its document ULID: its RO-Crate graph is tombstoned and it leaves listings, search and queries shortly after. Needs write permission on the document's group. The objects a dataset names stay in their buckets. This cannot be undone.",
        annotations(
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false
        )
    )]
    pub async fn delete_dataset(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<IdInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let document_id = parse_document(&input.id)?;
        let extras = tool_extras("delete_dataset", &input)?;
        let record =
            crate::metadata::local_write_record(&self.state, &auth, document_id, extras.clone())
                .await
                .map_err(update_error)?;
        if record.is_none() {
            metadata_probe(self, &auth, "delete_dataset", extras).await?;
        }
        let ctx = self.state.get_ctx();
        let local_node = ctx.net_handle.as_ref().map(|net| net.node_id());
        let token =
            crate::metadata::forwarded_auth_token(request_bearer(&parts)).map_err(server_error)?;
        let delete = RouteDeleteOperation::new(
            (actor(&self.state, &auth), local_node),
            record,
            document_id,
            token,
        );
        drive(delete, ctx.as_ref())
            .await
            .map_err(ServerError::from)
            .map_err(update_error)?;
        Ok(Json(JsonPayload(json!({
            "document_id": document_id.to_string(),
            "deleted": true,
        }))))
    }

    #[tool(
        description = "Run a read-only SPARQL SELECT or ASK query over visible metadata, or over one document when document_id is given, and return the solutions or the boolean with the fan-out counters. Use search_datasets for plain text lookup and this tool only for questions the typed tools cannot answer, such as relationships between entities. Do not use it to count datasets or documents: count_datasets returns the caller's dataset, Profile, and process-run totals, get_group_usage one group's counts, and get_realm_info the realm-wide document count. Without document_id the query fans out across realm nodes and must be an ASK, a SELECT DISTINCT over a single triple pattern with no OFFSET, or a SELECT DISTINCT over two triple patterns that share a variable with at most a LIMIT (each pattern at most 5000 rows); with document_id it runs locally without that restriction. At most 10000 rows are returned and the query is cut off after ten seconds.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn sparql_query(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<SparqlInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        let extras = tool_extras("sparql_query", &input)?;
        let bearer = request_bearer(&parts).map(|carrier| carrier.as_str().to_string());
        let document_scoped = input.document_id.is_some();
        let execution = if let Some(document_id) = input.document_id.as_deref() {
            let document_id = parse_document(document_id)?;
            let record = crate::metadata::load_document_record(&self.state, document_id)
                .await
                .map_err(|error| query_error(error, true))?;
            let document = (record.permission_path.as_str(), record.public);
            authorize_document(self, &auth, document, extras)
                .await
                .map_err(server_error)?;
            drive(
                DocumentQueryOperation::new(
                    self.state.get_realm_id(),
                    self.state.get_node_id(),
                    DocumentQueryRequest {
                        document_id,
                        auth: Some(auth.clone()),
                        bearer_token: bearer,
                        query: input.query,
                        mode: None,
                        allow_partial: true,
                    },
                ),
                self.state.get_ctx().as_ref(),
            )
            .await
        } else {
            metadata_probe(self, &auth, "sparql_query", extras).await?;
            drive(
                query_metadata(
                    self.state.get_realm_id(),
                    self.state.get_node_id(),
                    MetadataQueryRequest {
                        auth: Some(auth),
                        bearer_token: bearer,
                        graph_iris: None,
                        query: input.query,
                        mode: None,
                        target_nodes: None,
                        allow_partial: true,
                    },
                ),
                self.state.get_ctx().as_ref(),
            )
            .await
        }
        .map_err(ServerError::from)
        .map_err(|error| query_error(error, document_scoped))?;
        let response =
            crate::metadata::map_query_results(execution.results, execution.fanout_stats)
                .map_err(server_error)?;
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }

    #[tool(
        description = "Find the visible metadata documents that reference an absolute IRI, optionally through one predicate, returning document_id, document_path, graph_iri, and the referring subjects. Use it to answer which datasets conform to a Profile or cite a given entity, and sparql_query for anything more structured. It scans this node only and returns at most 100 references.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    pub async fn find_references(
        &self,
        Extension(parts): Extension<http::request::Parts>,
        rmcp::handler::server::wrapper::Parameters(input): rmcp::handler::server::wrapper::Parameters<ReferencesInput>,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(&parts)?;
        metadata_probe(
            self,
            &auth,
            "find_references",
            tool_extras("find_references", &input)?,
        )
        .await?;
        let execution = drive(
            ReferencesOperation::new(
                self.state.get_realm_id(),
                MetadataReferencesRequest {
                    auth: Some(auth),
                    iri: input.iri,
                    predicate: input.predicate,
                    limit: input.limit,
                    resolve: false,
                    after: None,
                },
            ),
            self.state.get_ctx().as_ref(),
        )
        .await
        .map_err(ServerError::from)
        .map_err(references_error)?;
        let response = crate::metadata::map_references_response(execution);
        Ok(Json(JsonPayload(
            serde_json::to_value(response).map_err(internal_error)?,
        )))
    }
}

impl McpServer {
    /// Creates a document as `create_dataset` does, under the calling tool's policy context.
    async fn create_document(
        &self,
        parts: &http::request::Parts,
        input: CreateDatasetInput,
        extras: aruna_core::request_policy::PolicyRequestExtras,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(parts)?;
        let group_id = parse_group(&input.group_id)?;
        let jsonld = stored_crate(self, &auth, &input.rocrate.0).await?;
        let ctx = self.state.get_ctx();
        let resolved = drive(
            aruna_ops_data::git::location::resolve(ctx.node_id(), &auth, group_id, None),
            &ctx,
        )
        .await
        .map_err(crate::routes::metadata::documents::map_location_error)
        .map_err(server_error)?;
        let record = crate::metadata::run_create_metadata(
            &self.state,
            &auth,
            extras,
            request_bearer(parts),
            DocumentCreate {
                group_id,
                path: input.path,
                public: input.public.unwrap_or(false),
                payload: CreateDocumentPayload::RoCrate { jsonld },
                commit_message: None,
            },
        )
        .await
        .map_err(|error| match error {
            crate::error::ServerError::BadRequest => bad_request(
                "path must name a document inside the group, such as \
                 datasets/mouse-liver-2026; it is empty once leading and trailing slashes are \
                 trimmed",
            ),
            error => write_error(error),
        })?;
        drive(
            aruna_ops_data::git::location::establish(ctx.node_id(), &auth, &record, resolved),
            &ctx,
        )
        .await
        .ok();
        let summary = crate::metadata::model::MetadataDocumentSummary::from(&record);
        Ok(Json(JsonPayload(
            serde_json::to_value(summary).map_err(internal_error)?,
        )))
    }

    /// Replaces a document's crate as `replace_dataset` does, under the calling tool's policy
    /// context.
    async fn replace_document(
        &self,
        parts: &http::request::Parts,
        input: ReplaceDatasetInput,
        extras: aruna_core::request_policy::PolicyRequestExtras,
    ) -> Result<Json<JsonPayload>, CallToolResult> {
        let auth = request_auth(parts)?;
        let document_id = parse_document(&input.id)?;
        let entities = crate::metadata::crate_entities(&input.rocrate.0);
        crate::metadata::ensure_readable_files(&self.state, &auth, &entities)
            .await
            .map_err(files_error)?;
        let record =
            crate::metadata::local_write_record(&self.state, &auth, document_id, extras.clone())
                .await
                .map_err(update_error)?;
        if record.is_none() {
            metadata_probe(self, &auth, "replace_dataset", extras).await?;
        }
        crate::features::profile_write(&self.state, document_id)
            .await
            .map_err(update_error)?;
        let normalized = crate::metadata::with_global_ids(&self.state, &input.rocrate.0)
            .await
            .map_err(server_error)?;
        let jsonld = rocrate_json(&normalized)?;
        let updated = aruna_runner::driver::drive(
            RouteUpdateOperation::new(
                (
                    actor(&self.state, &auth),
                    (self.state.get_ctx())
                        .net_handle
                        .as_ref()
                        .map(|net| net.node_id()),
                ),
                (record.clone(), document_id),
                DocumentUpdate {
                    public: input.public,
                    mutation: UpdateDocumentMutation::ReplaceRoCrate { jsonld },
                    expected_revision: None,
                    commit_message: None,
                },
                crate::metadata::forwarded_auth_token(request_bearer(parts))
                    .map_err(server_error)?,
            ),
            &self.state.get_ctx(),
        )
        .await
        .map_err(ServerError::from)
        .map_err(update_error)?;
        let summary = crate::metadata::model::MetadataDocumentSummary::from(&updated);
        Ok(Json(JsonPayload(
            serde_json::to_value(summary).map_err(internal_error)?,
        )))
    }

    /// The texts of every `kind` artifact of a Profile crate, inline or stored as an object on
    /// whichever node holds its bucket.
    async fn artifacts(
        &self,
        (parts, auth, extras): (
            &http::request::Parts,
            &AuthContext,
            &aruna_core::request_policy::PolicyRequestExtras,
        ),
        crate_value: &Value,
        kind: Artifact,
    ) -> Result<Vec<String>, CallToolResult> {
        let mut texts = Vec::new();
        let mut artifact_urls = Vec::new();
        collect_artifacts(crate_value, kind, &mut texts, &mut artifact_urls);
        for artifact_url in artifact_urls {
            let (bucket, key) = artifact_location(&artifact_url).ok_or_else(|| {
                bad_request(format!(
                    "Profile artifact contentUrl is not an S3 object URL: {artifact_url}"
                ))
            })?;
            let node = self.bucket_node((parts, auth), &bucket, None, &key).await?;
            let read = ReadObjectInput {
                node_id: node.map(|node_id| node_id.to_string()),
                bucket,
                key,
                offset: None,
                max_bytes: Some(1024 * 1024),
            };
            let artifact: ReadObjectOutput = match node {
                Some(node_id) => self.forward(parts, node_id, "read_object", &read).await?,
                None => read_text(self, auth, read, extras.clone()).await?,
            };
            if artifact.truncated {
                return Err(server_error(crate::error::ServerError::PayloadTooLarge(
                    "Profile artifact exceeds 1 MiB".to_string(),
                )));
            }
            if !texts.iter().any(|text| text == &artifact.text) {
                texts.push(artifact.text);
            }
        }
        Ok(texts)
    }
}

/// The REST parsers answer a malformed id or crate with a bare "Bad request",
/// which leaves a tool caller nothing to correct.
fn parse_document(id: &str) -> Result<Ulid, CallToolResult> {
    crate::metadata::parse_document_id(id).map_err(|_| {
        bad_request(
            "document id must be a bare 26-character ULID such as 01JZ8Y6T0K4W7M2N9Q5R3S8V1X; read \
             document_id from search_datasets, list_profiles, or a create_dataset answer",
        )
    })
}

fn parse_group(group_id: &str) -> Result<Ulid, CallToolResult> {
    parse_ulid(
        "group_id",
        group_id,
        "call list_groups for the ids the caller may use",
    )
}

fn rocrate_json(value: &Value) -> Result<String, CallToolResult> {
    crate::metadata::serialize_jsonld_object(value).map_err(|_| {
        bad_request(
            "rocrate must be one JSON object holding a top-level @context and a @graph array; send \
             the object itself, not a bare array of entities and not a JSON string",
        )
    })
}

/// The crate as the REST routes store it: a restricted token may name only files it can read,
/// and local objects are named by their global ids.
async fn stored_crate(
    server: &McpServer,
    auth: &AuthContext,
    rocrate: &Value,
) -> Result<String, CallToolResult> {
    let entities = crate::metadata::crate_entities(rocrate);
    let readable = crate::metadata::ensure_readable_files(&server.state, auth, &entities).await;
    readable.map_err(files_error)?;
    let normalized = crate::metadata::with_global_ids(&server.state, rocrate).await;
    rocrate_json(&normalized.map_err(server_error)?)
}

fn files_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::Forbidden => explained(
            error,
            "the token's path restrictions do not let it read every file the crate names; name \
             only objects it may read",
        ),
        error => server_error(error),
    }
}

fn missing_document() -> CallToolResult {
    explained(
        crate::error::ServerError::NotFound,
        "no metadata document with that id is visible to the caller; call search_datasets or \
         list_profiles for ids that are",
    )
}

fn update_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::NotFound => explained(
            error,
            "no metadata document with that id exists here; call search_datasets for an existing \
             id, or create_dataset when the document is new",
        ),
        crate::error::ServerError::Forbidden => explained(
            error,
            "the caller holds no write permission on that document's group; call list_groups for \
             the groups it belongs to",
        ),
        error => server_error(error),
    }
}

fn write_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::Forbidden => explained(
            error,
            "the caller holds no write permission on that group's metadata; call list_groups for \
             the groups it belongs to",
        ),
        error => server_error(error),
    }
}

fn document_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::NotFound => missing_document(),
        crate::error::ServerError::Forbidden => explained(
            error,
            "the caller may not read that document; a document is visible to its group and, when \
             public, to the realm",
        ),
        error => server_error(error),
    }
}

/// The metadata API refuses an unsupported query with a bare "Bad request".
fn query_error(error: crate::error::ServerError, document_scoped: bool) -> CallToolResult {
    match error {
        crate::error::ServerError::BadRequest if document_scoped => explained(
            error,
            "query must be a SELECT or ASK SPARQL query of at most 65536 bytes, with every prefix \
             declared, no SERVICE clause, and no LIMIT above 10000",
        ),
        crate::error::ServerError::BadRequest => explained(
            error,
            "a query over all visible metadata must be an ASK, a SELECT DISTINCT over a single \
             triple pattern with no OFFSET, or a SELECT DISTINCT over two triple patterns that \
             share a variable with at most a LIMIT, at most 65536 bytes, with every prefix declared, no \
             SERVICE clause, and no LIMIT above 10000; pass document_id to run a full query \
             against one document",
        ),
        crate::error::ServerError::NotFound => missing_document(),
        error => server_error(error),
    }
}

fn search_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::BadRequest => explained(
            error,
            "give a non-empty q, a conforms_to IRI, or both; conforms_to must be an absolute IRI \
             such as https://w3id.org/ro/crate/1.3",
        ),
        error => server_error(error),
    }
}

fn references_error(error: crate::error::ServerError) -> CallToolResult {
    match error {
        crate::error::ServerError::BadRequest => explained(
            error,
            "iri must be a non-empty absolute IRI such as \
             https://w3id.org/aruna/profile/01JZ8Y6T0K4W7M2N9Q5R3S8V1X, and predicate, when given, \
             must be an absolute IRI too",
        ),
        error => server_error(error),
    }
}

pub(crate) fn request_bearer(parts: &http::request::Parts) -> Option<crate::auth::ValidatedBearer> {
    parts
        .extensions
        .get::<Option<crate::auth::ValidatedBearer>>()
        .cloned()
        .flatten()
}

async fn metadata_probe(
    server: &McpServer,
    auth: &AuthContext,
    _tool: &str,
    extras: aruna_core::request_policy::PolicyRequestExtras,
) -> Result<(), CallToolResult> {
    super::authorize_self(&server.state, auth, Permission::READ, extras)
        .await
        .map_err(server_error)
}

fn metadata_group_path(server: &McpServer, group_id: Ulid) -> String {
    format!("/{}/g/{group_id}/meta/**", server.state.get_realm_id())
}

async fn authorize_summary(
    server: &McpServer,
    auth: &AuthContext,
    (group_id, path): (&str, &str),
    (document_id, public): (&str, bool),
    extras: aruna_core::request_policy::PolicyRequestExtras,
) -> Result<(), CallToolResult> {
    let group_id = crate::auth::parse_group_id(group_id).map_err(server_error)?;
    let document_id = crate::metadata::parse_document_id(document_id).map_err(server_error)?;
    let path = MetadataRegistryRecord::permission_path_for(
        &server.state.get_realm_id(),
        group_id,
        path,
        document_id,
    );
    authorize_document(server, auth, (&path, public), extras)
        .await
        .map_err(server_error)
}

/// A public document needs only the request policies, as for the REST metadata reads.
async fn authorize_document(
    server: &McpServer,
    auth: &AuthContext,
    document: (&str, bool),
    extras: aruna_core::request_policy::PolicyRequestExtras,
) -> Result<(), crate::error::ServerError> {
    let (context, realm_id) = (server.state.get_ctx(), server.state.get_realm_id());
    drive(
        AuthorizeDocumentOperation::new(realm_id, auth, document, extras),
        &context,
    )
    .await
    .map_err(ServerError::from)
}

pub(crate) async fn load_raw(
    server: &McpServer,
    auth: &AuthContext,
    bearer: Option<crate::auth::ValidatedBearer>,
    input: &IdInput,
    tool: &str,
) -> Result<(MetadataRegistryRecord, Value), CallToolResult> {
    let document_id = parse_document(&input.id)?;
    let record = crate::metadata::load_document_record(&server.state, document_id)
        .await
        .map_err(document_error)?;
    let document = (record.permission_path.as_str(), record.public);
    authorize_document(server, auth, document, tool_extras(tool, input)?)
        .await
        .map_err(document_error)?;
    let params = crate::metadata::model::RoCrateExportParams {
        view: Some(crate::metadata::model::MetadataRoCrateView::Raw),
        limit: None,
        offset: None,
        after: None,
        here: false,
    };
    let export = drive(
        RoutedExportOperation::new(
            server
                .state
                .get_ctx()
                .net_handle
                .as_ref()
                .map(|net| net.node_id()),
            server.state.get_realm_id(),
            ExportMetadataRequest {
                document_id,
                auth: Some(auth.clone()),
                view: RoCrateExportView::Raw,
                limit: None,
                offset: None,
                after: None,
            },
            crate::metadata::forwarded_auth_token(bearer).map_err(server_error)?,
            server.state.rocrate_limits().metadata_bytes,
        ),
        &server.state.get_ctx(),
    )
    .await
    .map_err(ServerError::from)
    .map_err(server_error)?;
    let response = crate::metadata::map_export_response(
        export,
        &params,
        crate::metadata::model::MetadataRoCrateView::Raw,
    )
    .map_err(server_error)?;
    Ok((
        record,
        serde_json::to_value(response).map_err(internal_error)?,
    ))
}

/// A kind of Profile artifact the crate names by its encoding format.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Artifact {
    Turtle,
    Mode,
    Schema,
}

impl Artifact {
    fn matches(self, object: &serde_json::Map<String, Value>) -> bool {
        let format = (object.get("encodingFormat").map(Value::to_string)).unwrap_or_default();
        let named = |suffix: &str| {
            ["@id", "name", "contentUrl"].iter().any(|field| {
                (object.get(*field).and_then(resource_id))
                    .is_some_and(|text| text.ends_with(suffix))
            })
        };
        let json = format.contains("application/json");
        match self {
            Self::Turtle => format.contains("text/turtle"),
            Self::Mode => json && named("mode.json"),
            Self::Schema => {
                format.contains("application/schema+json") || (json && named("schema.json"))
            }
        }
    }
}

fn collect_artifacts(
    value: &Value,
    kind: Artifact,
    texts: &mut Vec<String>,
    artifact_urls: &mut Vec<String>,
) {
    match value {
        Value::Object(object) => {
            let matched = kind.matches(object);
            let text = object.get("text").and_then(Value::as_str);
            if matched
                && let Some(text) = text
                && !texts.iter().any(|existing| existing == text)
            {
                texts.push(text.to_string());
            }
            if matched
                && text.is_none()
                && let Some(url) = object.get("contentUrl").and_then(resource_id)
                && !artifact_urls.iter().any(|existing| existing == url)
            {
                artifact_urls.push(url.to_string());
            }
            for value in object.values() {
                collect_artifacts(value, kind, texts, artifact_urls);
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_artifacts(value, kind, texts, artifact_urls);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

/// A JSON artifact's text as JSON, or as the text itself when it does not parse.
fn json_text(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()))
}

/// The slug of a Profile path or slug, without the `profiles/` prefix.
fn profile_slug(id: &str) -> Result<&str, CallToolResult> {
    let slug = id.trim_start_matches('/');
    let slug = slug
        .strip_prefix("profiles/")
        .unwrap_or(slug)
        .trim_matches('/');
    if slug.is_empty() || slug.contains('/') {
        return Err(bad_request(
            "a Profile slug is one non-empty path segment such as microscopy, alone or as \
             profiles/microscopy",
        ));
    }
    Ok(slug)
}

/// The document id of a Profile named by its id, its `profiles/<slug>` path or its slug.
async fn profile_id(
    server: &McpServer,
    auth: &AuthContext,
    (id, group_id): (&str, Option<&str>),
) -> Result<String, CallToolResult> {
    if crate::metadata::parse_document_id(id).is_ok() {
        return Ok(id.to_string());
    }
    let path = format!("profiles/{}", profile_slug(id)?);
    let group_id = group_id.map(parse_group).transpose()?;
    let query = crate::metadata::model::ListMetadataQuery {
        group_id: group_id.map(|group_id| group_id.to_string()),
        path_prefix: Some(path.clone()),
        include: None,
        limit: Some(1_000),
        offset: Some(0),
        order: None,
    };
    let listed = crate::metadata::run_document_list(&server.state, Some(auth.clone()), query, None)
        .await
        .map_err(server_error)?;
    let found = (listed.documents.iter())
        .filter(|document| document.document_path == path)
        .map(|document| (document.document_id.clone(), document.group_id.clone()))
        .collect::<Vec<_>>();
    match found.as_slice() {
        [(document_id, _)] => Ok(document_id.clone()),
        [] => Err(explained(
            crate::error::ServerError::NotFound,
            format!("no Profile at {path} is visible to the caller; call list_profiles"),
        )),
        _ => Err(bad_request(format!(
            "several groups hold a Profile at {path}: {found:?} as (document_id, group_id); pass \
             group_id or the document id"
        ))),
    }
}

fn resource_id(value: &Value) -> Option<&str> {
    value
        .as_str()
        .or_else(|| value.as_object()?.get("@id")?.as_str())
}

fn artifact_location(value: &str) -> Option<(String, String)> {
    let url = url::Url::parse(value).ok()?;
    if url.scheme() == "s3" {
        let bucket = url.host_str()?.to_string();
        let key = url.path().trim_start_matches('/').to_string();
        return (!key.is_empty()).then_some((bucket, key));
    }
    if !matches!(url.scheme(), "http" | "https") {
        return None;
    }
    let mut segments = url.path_segments()?;
    let bucket = segments.next()?.to_string();
    let key = segments.collect::<Vec<_>>().join("/");
    (!bucket.is_empty() && !key.is_empty()).then_some((bucket, key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ServerError;

    fn body(result: CallToolResult) -> Value {
        assert_eq!(result.is_error, Some(true));
        result
            .structured_content
            .expect("a tool error carries the structured body")
    }

    #[test]
    fn parse_document_reasons() {
        // A bare "Bad request" leaves the model unable to fix the id shape.
        let text = body(parse_document("not-a-ulid").unwrap_err());
        assert_eq!(text["code"], "Bad request");
        assert!(
            text["error"]
                .as_str()
                .unwrap_or_default()
                .contains("26-character ULID")
        );
        assert!(
            parse_document("01JZ8Y6T0K4W7M2N9Q5R3S8V1X").is_ok(),
            "the documented bare 26-character ULID shape must parse"
        );
    }

    #[test]
    fn rocrate_rejects_array() {
        let text = body(rocrate_json(&json!([{ "@id": "./" }])).unwrap_err());
        assert_eq!(text["code"], "Bad request");
        assert!(
            text["error"]
                .as_str()
                .unwrap_or_default()
                .contains("@graph")
        );
        assert!(rocrate_json(&json!({ "@context": {}, "@graph": [] })).is_ok());
    }

    #[test]
    fn document_error_maps() {
        assert_eq!(
            body(document_error(ServerError::NotFound))["code"],
            "Not found"
        );
        let forbidden = body(document_error(ServerError::Forbidden));
        assert_eq!(forbidden["code"], "Forbidden");
        assert!(
            forbidden["error"]
                .as_str()
                .unwrap_or_default()
                .contains("visible to its group")
        );
    }

    #[test]
    fn update_error_maps() {
        let missing = body(update_error(ServerError::NotFound));
        assert!(
            missing["error"]
                .as_str()
                .unwrap_or_default()
                .contains("create_dataset")
        );
        let forbidden = body(update_error(ServerError::Forbidden));
        assert!(
            forbidden["error"]
                .as_str()
                .unwrap_or_default()
                .contains("write permission")
        );
    }

    #[test]
    fn query_error_scoping() {
        // The single-pattern restriction only applies to the realm-wide form.
        let scoped = body(query_error(ServerError::BadRequest, true));
        assert!(
            !scoped["error"]
                .as_str()
                .unwrap_or_default()
                .contains("single triple pattern")
        );
        let wide = body(query_error(ServerError::BadRequest, false));
        assert!(
            wide["error"]
                .as_str()
                .unwrap_or_default()
                .contains("single triple pattern")
        );
        assert_eq!(
            body(query_error(ServerError::NotFound, true))["code"],
            "Not found"
        );
    }

    #[test]
    fn search_reference_errors() {
        assert!(
            body(search_error(ServerError::BadRequest))["error"]
                .as_str()
                .unwrap_or_default()
                .contains("conforms_to")
        );
        assert!(
            body(references_error(ServerError::BadRequest))["error"]
                .as_str()
                .unwrap_or_default()
                .contains("absolute IRI")
        );
    }

    #[test]
    fn collects_artifacts() {
        let crate_value = json!({
            "@graph": [
                { "encodingFormat": "text/turtle", "text": "@prefix ex: <x> ." },
                { "encodingFormat": "text/turtle", "text": "@prefix ex: <x> ." },
                { "encodingFormat": "text/turtle", "contentUrl": "s3://rules/shapes.ttl" }
            ]
        });
        let mut turtle = Vec::new();
        let mut urls = Vec::new();
        collect_artifacts(&crate_value, Artifact::Turtle, &mut turtle, &mut urls);
        assert_eq!(turtle, vec!["@prefix ex: <x> .".to_string()]);
        assert_eq!(urls, vec!["s3://rules/shapes.ttl".to_string()]);

        // mode.json is named by its id or name, JSON Schema by its own media type.
        let crate_value = json!({
            "@graph": [
                { "@id": "#mode", "name": "mode.json", "encodingFormat": "application/json",
                  "text": "{\"mode\":\"strict\"}" },
                { "@id": "#other", "name": "other.json", "encodingFormat": "application/json",
                  "text": "{}" },
                { "@id": "s3://rules/schema.json", "encodingFormat": "application/schema+json",
                  "contentUrl": "s3://rules/schema.json" }
            ]
        });
        let (mut mode, mut urls) = (Vec::new(), Vec::new());
        collect_artifacts(&crate_value, Artifact::Mode, &mut mode, &mut urls);
        assert_eq!(mode, vec!["{\"mode\":\"strict\"}".to_string()]);
        assert!(urls.is_empty());
        let (mut schema, mut urls) = (Vec::new(), Vec::new());
        collect_artifacts(&crate_value, Artifact::Schema, &mut schema, &mut urls);
        assert!(schema.is_empty());
        assert_eq!(urls, vec!["s3://rules/schema.json".to_string()]);
    }

    #[test]
    fn artifact_location_schemes() {
        assert_eq!(
            artifact_location("s3://bucket/path/shapes.ttl"),
            Some(("bucket".to_string(), "path/shapes.ttl".to_string()))
        );
        assert_eq!(
            artifact_location("https://host/bucket/nested/key.ttl"),
            Some(("bucket".to_string(), "nested/key.ttl".to_string()))
        );
        assert_eq!(artifact_location("s3://bucket/"), None);
        assert_eq!(artifact_location("ftp://host/bucket/key"), None);
    }

    #[test]
    fn profile_slug_forms() {
        assert_eq!(profile_slug("profiles/microscopy").ok(), Some("microscopy"));
        assert_eq!(profile_slug("/microscopy/").ok(), Some("microscopy"));
        assert!(profile_slug("profiles/").is_err());
        assert!(profile_slug("a/b").is_err());
    }

    #[test]
    fn resource_id_reads() {
        assert_eq!(resource_id(&json!("s3://a/b")), Some("s3://a/b"));
        assert_eq!(resource_id(&json!({ "@id": "s3://a/b" })), Some("s3://a/b"));
        assert_eq!(resource_id(&json!({ "other": 1 })), None);
    }
}

/// In-process tool contract tests for D016/D017: metadata tools run for the
/// unauthenticated, wrong-actor, wrong-scope, and allowed cases, and a refusal
/// must be exactly the authorization error, proving the operation was not reached.
#[cfg(test)]
mod authorization_tests {
    use super::*;
    use crate::server::state::ServerState;
    use crate::tests::routes::{
        seed_group_docs, seed_realm_auth, test_state, test_storage, write_doc,
    };
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::metadata::api::CreateDocumentPayload;
    use aruna_core::structs::identity::auth::{
        Actor, NodeCapabilities, PathRestriction, Permission,
    };
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
    use aruna_ops_identity::realm::announce_presence::{
        AnnouncePresenceConfig, AnnouncePresenceOperation,
    };
    use aruna_p2p::NetHandle;
    use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
    use aruna_runner::driver::drive;
    use aruna_runner::testing::test_context;
    use aruna_scheduler::TaskHandle;
    use ed25519_dalek::SigningKey;
    use rmcp::handler::server::tool::Extension;
    use rmcp::handler::server::wrapper::Parameters;
    use rmcp::model::CallToolResult;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use tempfile::TempDir;

    struct Fixture {
        _storage_dir: TempDir,
        _metadata_dir: TempDir,
        server: McpServer,
        auth: AuthContext,
        group_id: Ulid,
    }

    fn parts_with(auth: Option<AuthContext>) -> http::request::Parts {
        let (mut parts, _) = http::Request::builder().body(()).unwrap().into_parts();
        parts.extensions.insert(auth);
        parts
    }

    fn error_body(result: CallToolResult) -> Value {
        assert_eq!(result.is_error, Some(true));
        result
            .structured_content
            .expect("a tool error carries the structured body")
    }

    fn denied_body(
        result: Result<rmcp::Json<JsonPayload>, CallToolResult>,
        message: &str,
    ) -> Value {
        match result {
            Err(error) => error_body(error),
            Ok(_) => panic!("{message}"),
        }
    }

    async fn fixture() -> Fixture {
        let (storage_dir, storage_handle) = test_storage();
        let metadata_dir = tempfile::tempdir().unwrap();
        let realm_id = RealmId::from_bytes(
            SigningKey::from_bytes(&[3u8; 32])
                .verifying_key()
                .to_bytes(),
        );
        let net = NetHandle::new(
            NetConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                secret_key: Some(iroh::SecretKey::from_bytes(&[11u8; 32])),
                realm_id,
                discovery_method: DiscoveryMethod::None,
                relay_method: RelayMethod::None,
                ..NetConfig::default()
            },
            storage_handle.clone(),
        )
        .await
        .unwrap();
        let node_id = net.node_id();
        let user_id = aruna_core::user::id::UserId::local(Ulid::from_parts(3, 3), realm_id);
        let actor = Actor {
            node_id,
            user_id,
            realm_id,
        };
        let graph_handle = aruna_rdf_graph::GraphHandle::open(
            metadata_dir.path(),
            node_id,
            None,
            None,
            aruna_rdf_graph::GraphOptions::default(),
        )
        .unwrap();
        storage_handle.install_metadata_indexes(metadata_dir.path());
        let mut context = test_context(storage_handle);
        context.net_handle = Some(net);
        context.graph_handle = Some(graph_handle);
        context.task_handle = Some(TaskHandle::new());
        let driver_ctx = Arc::new(context);
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        config.seed_default_placement();
        config.ensure_node(node_id, RealmNodeKind::Server);
        config.seed_job_control(node_id, 0);
        write_doc(
            &driver_ctx,
            REALM_CONFIG_KEYSPACE,
            (*realm_id.as_bytes()).into(),
            config.to_bytes(&actor).unwrap().into(),
        )
        .await;
        drive(
            AnnouncePresenceOperation::new(AnnouncePresenceConfig {
                realm_id,
                node_id,
                schedule_refresh: false,
            }),
            driver_ctx.as_ref(),
        )
        .await
        .unwrap();
        let group_id = Ulid::from_parts(4, 4);
        seed_group_docs(
            &driver_ctx,
            realm_id,
            &actor,
            group_id,
            "mcp-group",
            user_id,
        )
        .await;
        seed_realm_auth(&driver_ctx, realm_id, &actor).await;

        let state = test_state(
            driver_ctx,
            realm_id,
            node_id,
            NodeCapabilities::user_node(realm_id).unwrap(),
        )
        .await;
        Fixture {
            _storage_dir: storage_dir,
            _metadata_dir: metadata_dir,
            server: McpServer::new(Arc::new(state)),
            auth: AuthContext {
                user_id,
                realm_id,
                path_restrictions: None,
                session: None,
            },
            group_id,
        }
    }

    fn stranger(fixture: &Fixture) -> AuthContext {
        AuthContext {
            user_id: aruna_core::user::id::UserId::local(
                Ulid::from_parts(5, 5),
                fixture.auth.realm_id,
            ),
            realm_id: fixture.auth.realm_id,
            path_restrictions: None,
            session: None,
        }
    }

    async fn drain_metadata_background(state: &ServerState) {
        let ctx = state.get_ctx();
        let drained = aruna_test_harness::projection::drain_projection_queue(ctx.as_ref())
            .await
            .unwrap();
        if drained.markers_examined == 0 {
            aruna_test_harness::projection::replay_event_log(ctx.as_ref())
                .await
                .unwrap();
        }
        aruna_test_harness::metadata::process_materialization_batch(ctx.as_ref())
            .await
            .unwrap();
        // A text search sees only committed index updates.
        let graph = ctx.graph_handle.as_ref().unwrap();
        graph.flush_search_updates().await.unwrap();
    }

    fn draft_crate(name: &str) -> Value {
        json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                    "about": { "@id": "./" }
                },
                {
                    "@id": "./",
                    "@type": "Dataset",
                    "name": name,
                    "description": "seeded through the shared metadata adapter",
                    "datePublished": "2026-01-01"
                }
            ]
        })
    }

    async fn seed_document(fixture: &Fixture, path: &str) -> Ulid {
        seed_visible(fixture, path, false).await
    }

    async fn seed_visible(fixture: &Fixture, path: &str, public: bool) -> Ulid {
        let record = crate::metadata::run_create_metadata(
            &fixture.server.state,
            &fixture.auth,
            crate::mcp::empty_extras("seed"),
            None,
            DocumentCreate {
                group_id: fixture.group_id,
                path: path.to_string(),
                public,
                payload: CreateDocumentPayload::RoCrate {
                    jsonld: serde_json::to_string(&draft_crate("MCP authorization fixture"))
                        .unwrap(),
                },
                commit_message: None,
            },
        )
        .await
        .expect("owner can seed a private document");
        drain_metadata_background(&fixture.server.state).await;
        record.document_id
    }

    #[tokio::test]
    async fn get_requires_authentication() {
        let fixture = fixture().await;
        let result = fixture
            .server
            .get_dataset(
                Extension(parts_with(None)),
                Parameters(IdInput {
                    id: Ulid::from_parts(6, 6).to_string(),
                }),
            )
            .await;
        let body = denied_body(result, "unauthenticated tool call must fail");
        assert_eq!(body["code"], "Not authorized");
    }

    #[tokio::test]
    async fn get_denies_stranger() {
        let fixture = fixture().await;
        let document_id = seed_document(&fixture, "datasets/mcp-private").await;

        let denied = fixture
            .server
            .get_dataset(
                Extension(parts_with(Some(stranger(&fixture)))),
                Parameters(IdInput {
                    id: document_id.to_string(),
                }),
            )
            .await;
        let body = denied_body(denied, "a stranger must not read the document");
        assert_eq!(body["code"], "Forbidden");

        let allowed = fixture
            .server
            .get_dataset(
                Extension(parts_with(Some(fixture.auth.clone()))),
                Parameters(IdInput {
                    id: document_id.to_string(),
                }),
            )
            .await
            .expect("the owner may read the document");
        assert!(allowed.0.0["raw"].is_object());
    }

    // A public document reads for every realm user, as through REST, and a public Profile
    // lists for them, while a private document stays refused.
    #[tokio::test]
    async fn public_document_reads() {
        let fixture = fixture().await;
        let private = seed_document(&fixture, "datasets/mcp-private").await;
        let open = seed_visible(&fixture, "profiles/mcp-open", true).await;
        let server = &fixture.server;
        let caller = || Extension(parts_with(Some(stranger(&fixture))));
        let id = |document_id: Ulid| {
            Parameters(IdInput {
                id: document_id.to_string(),
            })
        };
        let read = server.get_dataset(caller(), id(open)).await;
        assert!(read.expect("a public document reads").0.0["raw"].is_object());
        let open_id = ProfileInput {
            id: open.to_string(),
            group_id: None,
        };
        let profile = server.get_profile(caller(), Parameters(open_id)).await;
        assert!(profile.expect("a public Profile reads").0.0["profile"].is_object());
        let listed = server.list_profiles(caller()).await;
        let listed = listed.expect("a public Profile lists").0.0.to_string();
        assert!(listed.contains(&open.to_string()), "{listed}");
        let query = SparqlInput {
            query: "ASK { ?s ?p ?o }".to_string(),
            document_id: Some(open.to_string()),
        };
        let asked = server.sparql_query(caller(), Parameters(query)).await;
        asked.expect("a public document answers a query");
        let search = DatasetSearchInput {
            q: "authorization".to_string(),
            conforms_to: None,
            group_id: Some(fixture.group_id.to_string()),
            limit: None,
        };
        let found = server.search_datasets(caller(), Parameters(search)).await;
        let found = found
            .expect("a group filter narrows the hits")
            .0
            .0
            .to_string();
        assert!(found.contains(&open.to_string()), "{found}");
        assert!(!found.contains(&private.to_string()), "{found}");
        let denied = server.get_dataset(caller(), id(private)).await;
        let body = denied_body(denied, "a stranger must not read a private document");
        assert_eq!(body["code"], "Forbidden");
    }

    #[tokio::test]
    async fn scope_mismatch_denied() {
        let fixture = fixture().await;
        let document_id = seed_document(&fixture, "datasets/mcp-scoped").await;
        let restricted = AuthContext {
            path_restrictions: Some(vec![PathRestriction {
                pattern: format!(
                    "/{}/g/{}/meta/other/**",
                    fixture.auth.realm_id, fixture.group_id
                ),
                permission: Permission::READ,
            }]),
            ..fixture.auth.clone()
        };

        let denied = fixture
            .server
            .get_dataset(
                Extension(parts_with(Some(restricted))),
                Parameters(IdInput {
                    id: document_id.to_string(),
                }),
            )
            .await;
        let body = denied_body(denied, "a path-restricted token must be refused");
        assert_eq!(body["code"], "Forbidden");
    }

    #[tokio::test]
    async fn replace_denies_stranger() {
        let fixture = fixture().await;
        let document_id = seed_document(&fixture, "datasets/mcp-guarded").await;

        let denied = fixture
            .server
            .replace_dataset(
                Extension(parts_with(Some(stranger(&fixture)))),
                Parameters(ReplaceDatasetInput {
                    id: document_id.to_string(),
                    rocrate: crate::mcp::JsonPayload(json!({
                        "@context": "https://w3id.org/ro/crate/1.2/context",
                        "@graph": [
                            {
                                "@id": "ro-crate-metadata.json",
                                "@type": "CreativeWork",
                                "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                                "about": { "@id": "./" }
                            },
                            {
                                "@id": "./",
                                "@type": "Dataset",
                                "name": "Tampered",
                                "description": "must not be stored",
                                "datePublished": "2026-01-01"
                            }
                        ]
                    })),
                    public: None,
                }),
            )
            .await;
        let body = denied_body(denied, "a stranger must not replace the document");
        assert_eq!(body["code"], "Forbidden");

        let owner_view = fixture
            .server
            .get_dataset(
                Extension(parts_with(Some(fixture.auth.clone()))),
                Parameters(IdInput {
                    id: document_id.to_string(),
                }),
            )
            .await
            .expect("the owner still reads the untouched document");
        assert!(
            !owner_view.0.0.to_string().contains("Tampered"),
            "the refused replace left the stored crate unchanged"
        );
    }

    #[tokio::test]
    async fn list_profiles_allowed() {
        let fixture = fixture().await;
        let allowed = fixture
            .server
            .list_profiles(Extension(parts_with(Some(fixture.auth.clone()))))
            .await
            .expect("a realm member may probe visible profiles");
        assert!(allowed.0.0.is_object());
    }

    #[tokio::test]
    async fn create_dataset_allowed() {
        let fixture = fixture().await;
        let created = fixture
            .server
            .create_dataset(
                Extension(parts_with(Some(fixture.auth.clone()))),
                Parameters(CreateDatasetInput {
                    group_id: fixture.group_id.to_string(),
                    path: "datasets/mcp-created".to_string(),
                    rocrate: crate::mcp::JsonPayload(json!({
                        "@context": "https://w3id.org/ro/crate/1.2/context",
                        "@graph": [
                            {
                                "@id": "ro-crate-metadata.json",
                                "@type": "CreativeWork",
                                "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                                "about": { "@id": "./" }
                            },
                            {
                                "@id": "./",
                                "@type": "Dataset",
                                "name": "MCP created",
                                "description": "created through the MCP tool",
                                "datePublished": "2026-01-01"
                            }
                        ]
                    })),
                    public: None,
                }),
            )
            .await
            .expect("a group member may create a dataset");
        assert_eq!(created.0.0["group_id"], fixture.group_id.to_string());
    }

    fn profile_crate() -> Value {
        let mut value = draft_crate("MCP Profile");
        let graph = value["@graph"].as_array_mut().unwrap();
        graph.push(json!({
            "@id": "#mode", "@type": "CreativeWork", "name": "mode.json",
            "encodingFormat": "application/json", "text": "{\"mode\":\"strict\"}"
        }));
        graph.push(json!({
            "@id": "#schema", "@type": "CreativeWork", "name": "schema.json",
            "encodingFormat": "application/schema+json", "text": "{\"type\":\"object\"}"
        }));
        value
    }

    // A Profile made by create_profile reads by its slug and path with its JSON artifacts,
    // update_profile refuses a plain dataset, and delete_dataset refuses a stranger.
    #[tokio::test]
    async fn profile_tools_apply() {
        let fixture = fixture().await;
        let server = &fixture.server;
        let owner = || Extension(parts_with(Some(fixture.auth.clone())));
        let create = CreateProfileInput {
            group_id: fixture.group_id.to_string(),
            slug: "mcp-modes".to_string(),
            rocrate: JsonPayload(profile_crate()),
            public: None,
        };
        let created = server.create_profile(owner(), Parameters(create)).await;
        let created = created.expect("a group member may create a Profile").0.0;
        assert_eq!(created["document_path"], "profiles/mcp-modes");
        drain_metadata_background(&server.state).await;
        for id in [
            "mcp-modes",
            "profiles/mcp-modes",
            created["document_id"].as_str().unwrap(),
        ] {
            let input = ProfileInput {
                id: id.to_string(),
                group_id: None,
            };
            let profile = server.get_profile(owner(), Parameters(input)).await;
            let profile = profile.expect("the Profile reads by id, path and slug").0.0;
            assert_eq!(profile["mode_json"], json!([{"mode": "strict"}]), "{id}");
            assert_eq!(profile["schema_json"], json!([{"type": "object"}]), "{id}");
        }
        let missing = ProfileInput {
            id: "no-such-profile".to_string(),
            group_id: None,
        };
        let missing = server.get_profile(owner(), Parameters(missing)).await;
        assert_eq!(
            denied_body(missing, "no Profile at that path")["code"],
            "Not found"
        );

        let plain = seed_document(&fixture, "datasets/mcp-plain").await;
        let update = UpdateProfileInput {
            id: plain.to_string(),
            group_id: None,
            rocrate: JsonPayload(profile_crate()),
            public: None,
        };
        let refused = server.update_profile(owner(), Parameters(update)).await;
        assert_eq!(
            denied_body(refused, "a dataset is no Profile")["code"],
            "Bad request"
        );

        let id = || {
            Parameters(IdInput {
                id: plain.to_string(),
            })
        };
        let stranger = Extension(parts_with(Some(stranger(&fixture))));
        let denied = server.delete_dataset(stranger, id()).await;
        assert_eq!(
            denied_body(denied, "a stranger may not delete")["code"],
            "Forbidden"
        );
        let deleted = server.delete_dataset(owner(), id()).await;
        assert_eq!(deleted.expect("the owner may delete").0.0["deleted"], true);
    }
}
