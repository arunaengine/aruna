//! Shared metadata adapter that both the REST and MCP transports call for metadata work.
//! It maps operation errors, finds the local write target, and builds the response bodies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod model;

use model::*;

use crate::auth::ValidatedBearer;
use crate::error::{ServerError, ServerResult};
use crate::lookup::origin_holds;
use crate::server::state::ServerState;
use aruna_core::errors::StorageError;
use aruna_core::metadata::api::{
    ExportMetadataResult, RoCrateExportView as OperationMetadataRoCrateExportView,
};
use aruna_core::metadata::{
    MetadataError, MetadataQueryResults, MetadataRoCratePage, MetadataSearchHit,
};
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, NodeCapabilities, Permission};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structured_id::{MetaResourceId, StructuredId};
use aruna_ops_data::git::linked::unreadable_file;
use aruna_ops_data::metadata::api::MetadataApiError;
use aruna_ops_data::metadata::api::fanout_types::{MetadataFanoutStats, forwarded_bearer};
use aruna_ops_data::metadata::api::find_record::FindRecordOperation;
use aruna_ops_data::metadata::api::list::ListVisibleOperation;
use aruna_ops_data::metadata::api::list_types::{
    ListVisibleRequest, MetadataListOrder, encode_cursor, parse_cursor,
};
use aruna_ops_data::metadata::api::read_types::{
    ApiQueryMode, MetadataReferenceEntry, MetadataReferencesExecution,
};
use aruna_ops_data::metadata::create_document::CreateDocumentError;
use aruna_ops_data::metadata::delete_document::DeleteDocumentError;
use aruna_ops_data::metadata::forward::authorized_create::CreateAuthorizedError;
use aruna_ops_data::metadata::forward::authorized_create::{
    AuthorizedCreateOperation, DocumentCreate,
};
use aruna_ops_data::metadata::forward::write::MetadataWriteError;
use aruna_ops_data::metadata::left_out::{UnknownProperties, check_dropped};
use aruna_ops_data::metadata::profile::validation::MetadataProfilePreview;
use aruna_ops_data::metadata::record_reads::DocumentRecordOperation;
use aruna_ops_data::metadata::update_document::UpdateDocumentError;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_runner::driver::drive;
use chrono::{TimeZone, Utc};
use serde_json::Value;
use std::collections::HashMap;
use ulid::Ulid;
use url::form_urlencoded::Serializer;

/// Longest commit message a metadata write accepts, in bytes.
pub(crate) const MAX_COMMIT_MESSAGE: usize = 4096;

/// A write that could neither be applied locally nor forwarded to a holder is a
/// loud failure: the caller is told it was not accepted, rather than being
/// answered `201` for a record that can never replicate.
impl From<MetadataWriteError> for ServerError {
    fn from(error: MetadataWriteError) -> Self {
        match error {
            MetadataWriteError::Unauthorized => ServerError::Unauthorized,
            MetadataWriteError::Forbidden => ServerError::Forbidden,
            MetadataWriteError::NotFound => ServerError::NotFound,
            MetadataWriteError::Create(error) => ServerError::from(error),
            MetadataWriteError::Update(error) => ServerError::from(error),
            MetadataWriteError::Delete(error) => ServerError::from(error),
            MetadataWriteError::Undeliverable(error) | MetadataWriteError::Unreachable(error) => {
                ServerError::ServiceUnavailableReason(format!(
                    "metadata write is undeliverable: {error}"
                ))
            }
        }
    }
}

impl From<CreateDocumentError> for ServerError {
    fn from(error: CreateDocumentError) -> Self {
        match error {
            CreateDocumentError::MetadataError(metadata_error) => ServerError::from(metadata_error),
            CreateDocumentError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict("concurrent metadata create conflict; retry".to_string())
            }
            CreateDocumentError::StorageError(error) => ServerError::from(error),
            CreateDocumentError::PlacementBinding(
                aruna_core::structs::placement::binding_directory::BindingError::Conflicted(_),
            ) => ServerError::ServiceUnavailableReason("placement_binding_conflict".to_string()),
            CreateDocumentError::PlacementBinding(_)
            | CreateDocumentError::PlacementBindingUnavailable(_) => {
                ServerError::ServiceUnavailableReason("placement_binding_unavailable".to_string())
            }
            CreateDocumentError::ClockHealth(_) => {
                ServerError::ServiceUnavailableReason("structured_id_clock_unhealthy".to_string())
            }
            CreateDocumentError::RawLimit => ServerError::ServiceUnavailable,
            CreateDocumentError::PlacementFenced => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<UpdateDocumentError> for ServerError {
    fn from(error: UpdateDocumentError) -> Self {
        match error {
            UpdateDocumentError::DocumentNotFound => ServerError::NotFound,
            UpdateDocumentError::RawLimit => ServerError::ServiceUnavailable,
            UpdateDocumentError::MetadataError(metadata_error) => ServerError::from(metadata_error),
            UpdateDocumentError::RevisionConflict { .. } | UpdateDocumentError::GraphChanged => {
                ServerError::PreconditionFailed(error.to_string())
            }
            // Nothing is stored yet, so a client can send the same change again.
            UpdateDocumentError::GraphPending { .. } => {
                let busy = axum::http::StatusCode::SERVICE_UNAVAILABLE;
                ServerError::Refused(busy, "dataset_busy", error.to_string())
            }
            UpdateDocumentError::PlacementFenced => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            UpdateDocumentError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict("concurrent metadata update conflict; retry".to_string())
            }
            UpdateDocumentError::StorageError(error) => ServerError::from(error),
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<DeleteDocumentError> for ServerError {
    fn from(error: DeleteDocumentError) -> Self {
        match error {
            DeleteDocumentError::DocumentNotFound => ServerError::NotFound,
            DeleteDocumentError::MetadataError(metadata_error) => ServerError::from(metadata_error),
            DeleteDocumentError::StorageError(StorageError::TransactionConflict) => {
                ServerError::Conflict("concurrent metadata delete conflict; retry".to_string())
            }
            DeleteDocumentError::StorageError(error) => ServerError::from(error),
            DeleteDocumentError::PlacementFenced => {
                ServerError::ServiceUnavailableReason(error.to_string())
            }
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<MetadataError> for ServerError {
    fn from(error: MetadataError) -> Self {
        match error {
            MetadataError::InvalidInput(reason) => ServerError::BadRequestReason(reason),
            MetadataError::Validation(violations) => ServerError::MetadataValidation(violations),
            MetadataError::ProfileValidation(findings) => {
                ServerError::MetadataProfileValidation(findings)
            }
            MetadataError::GraphNotFound | MetadataError::LocalUnavailable(_) => {
                ServerError::ServiceUnavailable
            }
            MetadataError::NodeBusy => ServerError::NodeBusy,
            other => ServerError::InternalError(other.into()),
        }
    }
}

impl From<MetadataApiError> for ServerError {
    fn from(error: MetadataApiError) -> Self {
        match error {
            MetadataApiError::BadRequest => ServerError::BadRequest,
            MetadataApiError::Unauthorized => ServerError::Unauthorized,
            MetadataApiError::Forbidden => ServerError::Forbidden,
            MetadataApiError::NotFound => ServerError::NotFound,
            MetadataApiError::ServiceUnavailable | MetadataApiError::TooLarge => {
                ServerError::ServiceUnavailable
            }
            MetadataApiError::SearchIncomplete(reason) => {
                ServerError::ServiceUnavailableReason(reason)
            }
            MetadataApiError::PlacementUnavailable(
                aruna_core::placement::PlacementResolveError::ActivationConflicted(_),
            ) => ServerError::ServiceUnavailableReason("placement_activation_conflict".to_string()),
            MetadataApiError::PlacementUnavailable(_) => ServerError::ServiceUnavailableReason(
                "placement_activation_unavailable".to_string(),
            ),
            MetadataApiError::InvalidCursor(message) | MetadataApiError::InvalidQuery(message) => {
                ServerError::BadRequestMessage(message)
            }
            MetadataApiError::Internal(message) => ServerError::InternalError(message.into()),
        }
    }
}

/// Trims a commit message; an empty one means none. Refuses control characters other than
/// line breaks and tabs, and messages over [`MAX_COMMIT_MESSAGE`] bytes.
pub fn commit_message(message: Option<String>) -> ServerResult<Option<String>> {
    let Some(message) = message
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
    else {
        return Ok(None);
    };
    if message.len() > MAX_COMMIT_MESSAGE {
        return Err(ServerError::BadRequestMessage(format!(
            "message exceeds {MAX_COMMIT_MESSAGE} bytes"
        )));
    }
    if message
        .chars()
        .any(|character| character.is_control() && !matches!(character, '\n' | '\r' | '\t'))
    {
        return Err(ServerError::BadRequestMessage(
            "message must be plain text without control characters".into(),
        ));
    }
    Ok(Some(message.to_string()))
}

/// Checks a whole crate as the caller sent it, before its save: refuses values that the save would
/// drop as invalid and answers the property names that it does not keep. A crate with global ids
/// would tell a caller without rights which files exist.
pub async fn unknown_properties(rocrate: &Value) -> ServerResult<Option<UnknownProperties>> {
    let jsonld = serialize_jsonld_object(rocrate)?;
    // Large crates do not hold up other requests.
    let checked = tokio::task::spawn_blocking(move || check_dropped(&jsonld)).await;
    Ok(checked.map_err(|error| ServerError::InternalError(error.into()))??)
}

/// Adds to the `preview` of a crate the values for which its save is refused.
pub async fn refused_values(
    rocrate: &Value,
    preview: &mut MetadataProfilePreview,
) -> ServerResult<()> {
    match unknown_properties(rocrate).await {
        Err(ServerError::MetadataValidation(violations)) => {
            preview.structural_violations.extend(violations);
        }
        checked => _ = checked?,
    }
    Ok(())
}

pub async fn run_create_metadata(
    state: &ServerState,
    auth: &AuthContext,
    extras: PolicyRequestExtras,
    bearer_token: Option<ValidatedBearer>,
    create: DocumentCreate,
) -> ServerResult<MetadataRegistryRecord> {
    crate::features::profile_create(state, create.group_id, &create.path).await?;
    let ctx = state.get_ctx();
    let node = (
        state.get_realm_id(),
        state.get_node_id(),
        ctx.net_handle.is_some(),
    );
    let caller = (auth.clone(), extras, forwarded_auth_token(bearer_token)?);
    let create = AuthorizedCreateOperation::new(node, caller, create);
    drive(create, ctx.as_ref())
        .await
        .map_err(|error| match error {
            CreateAuthorizedError::EmptyPath => ServerError::BadRequest,
            CreateAuthorizedError::Forbidden => ServerError::Forbidden,
            CreateAuthorizedError::Api(error) => ServerError::from(error),
            CreateAuthorizedError::Create(error) => ServerError::from(error),
            CreateAuthorizedError::Authorize(error) => ServerError::from(error),
            CreateAuthorizedError::Write(error) => ServerError::from(error),
        })
}

pub fn map_references_response(
    execution: MetadataReferencesExecution,
) -> MetadataReferencesResponse {
    MetadataReferencesResponse {
        references: execution
            .references
            .into_iter()
            .map(map_reference_entry)
            .collect(),
        next_after: execution.next_after.map(|id| id.to_string()),
    }
}

pub fn parse_document_id(document_id: &str) -> ServerResult<Ulid> {
    MetaResourceId::parse(document_id)
        .map(|id| id.as_ulid())
        .map_err(|_| ServerError::BadRequest)
}

pub async fn run_document_list(
    state: &ServerState,
    (auth, bearer_token): (Option<AuthContext>, Option<ValidatedBearer>),
    query: ListMetadataQuery,
    group_id: Option<Ulid>,
) -> ServerResult<ListMetadataResponse> {
    let include = parse_include_flags(query.include.as_deref())?;
    let order = parse_metadata_order(query.order.as_deref())?;
    let ctx = state.get_ctx();
    let after = (query.cursor.as_deref())
        .map(|cursor| parse_cursor(order, cursor).ok_or(ServerError::BadRequest))
        .transpose()?;
    let request = ListVisibleRequest {
        group_id,
        path_prefix: query.path_prefix,
        include_summary: include.summary,
        limit: query.limit,
        after,
        offset: query.offset,
        order,
        auth,
        bearer_token: bearer_token_string(bearer_token),
    };
    let list = ListVisibleOperation::new((state.get_realm_id(), ctx.node_id()), request);
    let result = drive(list, ctx.as_ref()).await.map_err(ServerError::from)?;

    let mut documents = Vec::with_capacity(result.documents.len());
    for document in result.documents {
        let rocrate_summary = document
            .rocrate_summary_jsonld
            .map(parse_jsonld)
            .transpose()?;
        documents.push(DocumentListItem::from_record(
            &document.record,
            rocrate_summary,
        ));
    }
    Ok(ListMetadataResponse {
        documents,
        limit: result.limit,
        offset: result.offset,
        total_returned: result.total_returned,
        total_estimate: result.total_estimate,
        next_cursor: result.next.map(|place| encode_cursor(order, place)),
        complete: result.complete,
    })
}

/// The crate or entity with objects of local distributed member buckets named by global id.
pub async fn with_global_ids(state: &ServerState, value: &Value) -> ServerResult<Value> {
    use aruna_ops_data::metadata::global_entries::NormalizeEntriesOperation;
    let (realm_id, node_id) = (state.get_realm_id(), state.get_node_id());
    let normalize = NormalizeEntriesOperation::new(realm_id, node_id, value.clone());
    let (value, _) = drive(normalize, state.get_ctx().as_ref())
        .await
        .map_err(|error| ServerError::InternalError(error.to_string().into()))?;
    Ok(value)
}

pub fn serialize_jsonld_object(value: &Value) -> ServerResult<String> {
    if !value.is_object() {
        return Err(ServerError::BadRequest);
    }
    serde_json::to_string(value).map_err(|_| ServerError::BadRequest)
}

/// The caller's own bearer token, carried to the holder a write is forwarded to
/// so it re-runs the same permission checks under the same authority.
pub fn forwarded_auth_token(
    bearer_token: Option<ValidatedBearer>,
) -> ServerResult<Option<aruna_core::metadata::AuthToken>> {
    forwarded_bearer(bearer_token_string(bearer_token).as_deref()).map_err(ServerError::from)
}

pub fn map_query_mode(mode: Option<MetadataQueryMode>) -> Option<ApiQueryMode> {
    mode.map(|mode| match mode {
        MetadataQueryMode::Local => ApiQueryMode::Local,
        MetadataQueryMode::Distributed => ApiQueryMode::Distributed,
    })
}

pub fn bearer_token_string(bearer_token: Option<ValidatedBearer>) -> Option<String> {
    bearer_token.map(|carrier| carrier.as_str().to_string())
}

pub async fn ensure_metadata_scope(
    state: &ServerState,
    auth: &AuthContext,
    group_id: Ulid,
    permission: Permission,
) -> ServerResult<()> {
    let path = format!("/{}/g/{group_id}/meta/**", state.get_realm_id());
    ensure_permission(state, auth.clone(), path, permission).await
}

/// A restricted writer may name only objects it can read, since the ARC links them as the author.
pub async fn ensure_readable_files(
    state: &ServerState,
    auth: &AuthContext,
    entities: &[serde_json::Value],
) -> ServerResult<()> {
    if auth.path_restrictions.is_none() {
        return Ok(());
    }
    let context = state.get_ctx();
    let realm_id = state.get_realm_id();
    let ids = Some((state.get_node_id(), realm_id));
    match drive(unreadable_file(ids, realm_id, auth, entities), &context).await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(ServerError::Forbidden),
        Err(_) => Err(ServerError::ServiceUnavailable),
    }
}

/// The entities of a crate, or the single entity a route adds.
pub fn crate_entities(value: &serde_json::Value) -> Vec<serde_json::Value> {
    match value["@graph"].as_array() {
        Some(graph) => graph.clone(),
        None => vec![value.clone()],
    }
}

pub async fn local_write_record(
    state: &ServerState,
    auth: &AuthContext,
    document_id: Ulid,
    extras: PolicyRequestExtras,
) -> ServerResult<Option<MetadataRegistryRecord>> {
    ensure_device_owner(state, auth).await?;
    let context = state.get_ctx();
    if !origin_holds(state, document_id)
        .await
        .ok_or(ServerError::ServiceUnavailable)?
    {
        return Ok(None);
    }
    let record = match drive(DocumentRecordOperation::new(document_id), context.as_ref()).await {
        Ok(Some(record)) => record,
        Ok(None) => return Ok(None),
        Err(ReadError::Storage(error)) => {
            return Err(ServerError::InternalError(error.into()));
        }
        Err(ReadError::Conversion(error)) => {
            return Err(ServerError::InternalError(error.into()));
        }
    };
    ensure_record_writable(state, auth, &record, extras).await?;
    Ok(Some(record))
}

/// The record of a document from this node or a holder; no answer of any holder is unavailable.
pub async fn load_document_record(
    state: &ServerState,
    document_id: Ulid,
) -> ServerResult<MetadataRegistryRecord> {
    let ctx = state.get_ctx();
    match drive(FindRecordOperation::new(document_id), ctx.as_ref()).await {
        Ok(Some(record)) => Ok(record),
        Ok(None) => Err(ServerError::NotFound),
        Err(ReadError::Storage(StorageError::Timeout)) => Err(ServerError::ServiceUnavailable),
        Err(ReadError::Storage(error)) => Err(ServerError::InternalError(error.into())),
        Err(ReadError::Conversion(error)) => Err(ServerError::InternalError(error.into())),
    }
}

pub fn map_export_view(view: &MetadataRoCrateView) -> OperationMetadataRoCrateExportView {
    match view {
        MetadataRoCrateView::Full => OperationMetadataRoCrateExportView::Full,
        MetadataRoCrateView::Summary => OperationMetadataRoCrateExportView::Summary,
        MetadataRoCrateView::Page => OperationMetadataRoCrateExportView::Page,
        MetadataRoCrateView::Raw => OperationMetadataRoCrateExportView::Raw,
    }
}

pub fn map_export_response(
    export: ExportMetadataResult,
    params: &RoCrateExportParams,
    view: MetadataRoCrateView,
) -> ServerResult<MetadataRoCrateResponse> {
    match export {
        ExportMetadataResult::Full { record, jsonld } => Ok(MetadataRoCrateResponse::Projected(
            ProjectedRoCrateResponse {
                rocrate: parse_jsonld(jsonld)?,
                total_data_entities: None,
                returned_data_entities: None,
                next_offset: None,
                next_cursor: None,
                revision: Some(record.last_event_id.to_string()),
            },
        )),
        ExportMetadataResult::Summary { record, jsonld } => Ok(MetadataRoCrateResponse::Projected(
            ProjectedRoCrateResponse {
                rocrate: rewrite_view_jsonld(
                    parse_jsonld(jsonld)?,
                    &record.graph_iri,
                    &build_view_id(&record.graph_iri, params, view),
                )?,
                total_data_entities: None,
                returned_data_entities: None,
                next_offset: None,
                next_cursor: None,
                revision: None,
            },
        )),
        ExportMetadataResult::Page { record, page } => map_page_response(
            page,
            &record.graph_iri,
            &build_view_id(&record.graph_iri, params, view),
        ),
        ExportMetadataResult::Raw {
            raw,
            dataset_digest,
            ..
        } => Ok(MetadataRoCrateResponse::Raw(RawRoCrateResponse {
            raw: parse_jsonld(raw.revision.jsonld)?,
            winning_event_id: raw.revision.winning_event_id.to_string(),
            projection_state: match raw.projection_state {
                aruna_core::metadata::MaterializationState::Pending => "pending",
                aruna_core::metadata::MaterializationState::Materialized => "materialized",
                aruna_core::metadata::MaterializationState::Failed => "failed",
            }
            .to_string(),
            projected_event_id: raw.projected_event_id.map(|event_id| event_id.to_string()),
            context_digest: hex::encode(raw.revision.context_digest),
            dataset_digest: dataset_digest.map(hex::encode),
            merged: raw
                .revision
                .merged
                .map(|merged| {
                    Ok::<_, ServerError>(MergedRoCrateResponse {
                        rocrate: parse_jsonld(merged.jsonld)?,
                        findings: merged.findings,
                    })
                })
                .transpose()?,
        })),
    }
}

pub fn map_query_results(
    results: MetadataQueryResults,
    fanout_stats: MetadataFanoutStats,
) -> ServerResult<MetadataQueryResponse> {
    let result = match results {
        MetadataQueryResults::Solutions(rows) => MetadataQueryResult::Solutions(
            rows.into_iter()
                .map(|row| row.into_iter().collect::<HashMap<_, _>>())
                .collect(),
        ),
        MetadataQueryResults::Boolean(value) => MetadataQueryResult::Boolean(value),
        MetadataQueryResults::Graph(_) => return Err(ServerError::BadRequest),
    };
    let mut failed_partitions = fanout_stats
        .failed_partitions
        .into_iter()
        .map(|node_id| node_id.to_string())
        .collect::<Vec<_>>();
    if fanout_stats.discovery_failed {
        failed_partitions.push("partition-discovery".to_string());
    }
    Ok(MetadataQueryResponse {
        result,
        nodes_queried: fanout_stats.nodes_queried,
        nodes_failed: fanout_stats.nodes_failed,
        complete: fanout_stats.nodes_failed == 0,
        failed_partitions,
    })
}

pub fn map_search_hit(hit: MetadataSearchHit) -> SearchHitResponse {
    SearchHitResponse {
        document_id: hit.document_id,
        group_id: hit.group_id,
        document_path: hit.document_path,
        graph_iri: hit.graph_iri,
        subject_iri: hit.subject_iri,
        score: hit.score,
        title: hit.title,
        snippet: hit.snippet,
        subject_types: hit.subject_types,
    }
}

type ReadError = aruna_core::errors::StorageReadError;

fn map_reference_entry(entry: MetadataReferenceEntry) -> MetadataReferenceItem {
    MetadataReferenceItem {
        document_id: entry.document_id,
        group_id: entry.group_id,
        document_path: entry.document_path,
        graph_iri: entry.graph_iri,
        predicate: entry.predicate,
        subject_iris: entry.subject_iris,
        title: entry.title,
    }
}

fn parse_include_flags(include: Option<&str>) -> ServerResult<MetadataIncludeFlags> {
    let mut flags = MetadataIncludeFlags::default();
    let Some(include) = include else {
        return Ok(flags);
    };
    for value in include.split(',').map(str::trim) {
        if value.is_empty() {
            continue;
        }
        match value {
            "summary" => flags.summary = true,
            _ => return Err(ServerError::BadRequest),
        }
    }
    Ok(flags)
}

fn parse_metadata_order(order: Option<&str>) -> ServerResult<MetadataListOrder> {
    match order.map(str::trim) {
        None | Some("") | Some("created") => Ok(MetadataListOrder::Created),
        Some("recent") => Ok(MetadataListOrder::Recent),
        Some(_) => Err(ServerError::BadRequestMessage(
            "order must be created or recent".to_string(),
        )),
    }
}

async fn ensure_permission(
    state: &ServerState,
    auth: AuthContext,
    path: String,
    required_permission: Permission,
) -> ServerResult<()> {
    if auth.realm_id != state.get_realm_id() {
        return Err(ServerError::Forbidden);
    }
    // Route metadata writes through the single authorization boundary so realm
    // and group request policies apply here as on every other REST path.
    crate::auth::ensure_permission(state, &auth, path, required_permission).await
}

/// A device edits its replica without a holder's check, so only its unrestricted owner may write.
async fn ensure_device_owner(state: &ServerState, auth: &AuthContext) -> ServerResult<()> {
    if !matches!(state.node_capabilities(), NodeCapabilities::User { .. }) {
        return Ok(());
    }
    let config = match drive(
        GetConfigOperation::new(state.get_realm_id()),
        &state.get_ctx(),
    )
    .await
    {
        Ok(config) => config,
        Err(GetConfigError::DocumentNotFound) => return Ok(()),
        Err(_) => return Err(ServerError::ServiceUnavailable),
    };
    let node_id = state.get_node_id().to_string();
    let owner = config
        .nodes
        .iter()
        .find(|node| node.node_id == node_id)
        .and_then(|node| node.kind.owner());
    match owner {
        Some(owner) if owner != auth.user_id || auth.path_restrictions.is_some() => {
            Err(ServerError::Forbidden)
        }
        _ => Ok(()),
    }
}

async fn ensure_record_writable(
    state: &ServerState,
    auth: &AuthContext,
    record: &MetadataRegistryRecord,
    extras: PolicyRequestExtras,
) -> ServerResult<()> {
    crate::auth::ensure_permission_with(
        state,
        auth,
        record.permission_path.clone(),
        Permission::WRITE,
        extras,
    )
    .await
}

fn map_page_response(
    page: MetadataRoCratePage,
    graph_iri: &str,
    view_id: &str,
) -> ServerResult<MetadataRoCrateResponse> {
    Ok(MetadataRoCrateResponse::Projected(
        ProjectedRoCrateResponse {
            rocrate: rewrite_view_jsonld(parse_jsonld(page.jsonld)?, graph_iri, view_id)?,
            total_data_entities: Some(page.total_data_entities),
            returned_data_entities: Some(page.returned_data_entities),
            next_offset: page.next_offset,
            next_cursor: page.next_cursor,
            revision: None,
        },
    ))
}

fn build_view_id(
    graph_iri: &str,
    params: &RoCrateExportParams,
    view: MetadataRoCrateView,
) -> String {
    let mut serializer = Serializer::new(String::new());
    let view = match view {
        MetadataRoCrateView::Full => "full",
        MetadataRoCrateView::Summary => "summary",
        MetadataRoCrateView::Page => "page",
        MetadataRoCrateView::Raw => "raw",
    };
    serializer.append_pair("view", view);
    if let Some(limit) = params.limit {
        serializer.append_pair("limit", &limit.to_string());
    }
    if let Some(offset) = params.offset {
        serializer.append_pair("offset", &offset.to_string());
    }
    if let Some(after) = params.after.as_deref() {
        serializer.append_pair("after", after);
    }
    let query = serializer.finish();
    if query.is_empty() {
        graph_iri.to_string()
    } else {
        format!("{graph_iri}?{query}")
    }
}

fn rewrite_view_jsonld(mut value: Value, graph_iri: &str, view_id: &str) -> ServerResult<Value> {
    rewrite_identifier_value(&mut value, None, graph_iri, view_id);
    Ok(value)
}

fn rewrite_identifier_value(
    value: &mut serde_json::Value,
    key: Option<&str>,
    canonical_id: &str,
    replacement_id: &str,
) {
    match value {
        serde_json::Value::String(current)
            if matches!(key, Some("@id") | Some("id") | Some("about"))
                && current == canonical_id =>
        {
            *current = replacement_id.to_string();
        }
        serde_json::Value::Array(values) => {
            for entry in values {
                rewrite_identifier_value(entry, key, canonical_id, replacement_id);
            }
        }
        serde_json::Value::Object(object) => {
            for (child_key, child_value) in object.iter_mut() {
                rewrite_identifier_value(
                    child_value,
                    Some(child_key),
                    canonical_id,
                    replacement_id,
                );
            }
        }
        _ => {}
    }
}

fn parse_jsonld(jsonld: String) -> ServerResult<Value> {
    serde_json::from_str(&jsonld)
        .map_err(|_| ServerError::InternalError("invalid jsonld export".to_string().into()))
}

fn format_timestamp_ms(timestamp_ms: u64) -> String {
    i64::try_from(timestamp_ms)
        .ok()
        .and_then(|timestamp_ms| Utc.timestamp_millis_opt(timestamp_ms).single())
        .map(|timestamp| timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| "1970-01-01T00:00:00.000Z".to_string())
}

#[cfg(test)]
mod pure_tests;
#[cfg(test)]
mod tests;
