//! Serves the routes that create, list, read, delete and path-resolve metadata documents.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::RealmAuth;
use crate::auth::{ValidatedBearer, parse_group_id};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::actor;
use crate::metadata::model::{
    CreateMetadataRequest, CreateMetadataResponse, ListMetadataQuery, ListMetadataResponse,
    MetadataDocumentSummary, MetadataPathQuery, MetadataPathResponse,
};
use crate::metadata::{
    commit_message, crate_entities, ensure_readable_files, forwarded_auth_token,
    local_write_record, parse_document_id, run_create_metadata, run_document_list,
    serialize_jsonld_object, unknown_properties, with_global_ids,
};
use crate::server::state::ServerState;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_data::git::GitError;
use aruna_ops_data::metadata::api::export_types::GetVisibleRequest;
use aruna_ops_data::metadata::api::path::LookupPathOperation;
use aruna_ops_data::metadata::api::path_types::MetadataLookupRequest;
use aruna_ops_data::metadata::forward::authorized_create::DocumentCreate;
use aruna_ops_data::metadata::forward::routed::read::RoutedReadOperation;
use aruna_ops_data::metadata::forward::routed::write::RouteDeleteOperation;
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use std::sync::Arc;

#[utoipa::path(
    post,
    path = "/metadata",
    tag = "metadata/documents",
    summary = "Create a metadata document",
    description = r#"Creates a metadata document from scaffold fields or a submitted RO-Crate.

**Authentication**: realm bearer token with WRITE on the group's metadata path and on the new
document's permission path. A user-kind node holds no metadata bucket, so it forwards the create to
a holder that re-runs both checks under the caller's own token.

**Behavior**
- Acceptance is durable but asynchronous: the graph may not be materialized, queryable, searchable
  or present on every replica yet, so a follow-up read can answer 404 or 503 for a moment.
- A write that can neither be applied locally nor delivered to a holder is refused rather than
  accepted.
- The optional `message` becomes the Git commit message of the document's ARC snapshot for this
  revision. The `Aruna-Revision` trailer is always added, and lines starting with `Aruna-` are
  dropped from the message. Without a message the snapshot is named after the change, such as
  `Create <name>` or `Update <name>: add Ada Lovelace, change details`.
- The optional `storage_location` chooses where files pushed through Git are stored, as with
  `PUT /metadata/{document_id}/storage-location`. The bucket must exist on this node and allow
  WRITE under the prefix, except the default `datasets-<group id>` bucket. Without it the group's
  default storage location applies, with `<document id>/` appended to its prefix; its bucket must
  exist on this node, belong to the group and allow WRITE. When this node cannot record the location for the new document, the
  document is still created; check it with `GET /metadata/{document_id}/storage-location`.

- A property name of a full RO-Crate that no context defines is not kept. `unknown_properties` in
  the answer names the first 50 and how many there are; it is left out when there are none.

**Limits**: the document path is normalized before use and must not be empty. `message` is plain
text of at most 4096 bytes after trimming; an empty message counts as none."#,
    request_body(
        content = CreateMetadataRequest,
        description = "Scaffold fields or a full RO-Crate JSON-LD object. Scaffold creation emits RO-Crate 1.3; the RO-Crate form accepts 1.2 and 1.3 contexts and specification IRIs and preserves the submitted version. Both forms reject unknown fields.",
        examples(
            (
                "ScaffoldCreate" = (
                    summary = "Create from scaffold fields",
                    value = json!({
                        "group_id": "01JABCDEF0123456789ABCDEFG",
                        "path": "datasets/proteomics/run-42",
                        "name": "Proteomics Run 42",
                        "description": "Metadata record for LC-MS run 42",
                        "date_published": "2026-04-09",
                        "license": "https://creativecommons.org/licenses/by/4.0/",
                        "public": true,
                        "message": "Add LC-MS run 42",
                        "storage_location": { "bucket": "lab-data", "prefix": "proteomics/run-42/" }
                    })
                )
            ),
            (
                "RoCrateCreate" = (
                    summary = "Create from inline RO-Crate",
                    value = json!({
                        "group_id": "01JABCDEF0123456789ABCDEFG",
                        "path": "datasets/proteomics/run-42",
                        "public": true,
                        "rocrate": {
                            "@context": "https://w3id.org/ro/crate/1.2/context",
                            "@graph": [
                                {
                                    "@id": "ro-crate-metadata.json",
                                    "@type": "CreativeWork",
                                    "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                                    "about": { "@id": "urn:dataset:run-42" }
                                },
                                {
                                    "@id": "urn:dataset:run-42",
                                    "@type": "Dataset",
                                    "name": "Proteomics Run 42",
                                    "description": "Metadata record for LC-MS run 42",
                                    "datePublished": "2026-04-09",
                                    "license": { "@id": "https://creativecommons.org/licenses/by/4.0/" }
                                }
                            ]
                        }
                    })
                )
            )
        )
    ),
    responses(
        (
            status = 201,
            description = "Accepted into the durable event/projection pipeline; not necessarily fully materialized, queryable, searchable or replicated yet",
            body = CreateMetadataResponse,
            examples(
                (
                    "Created" = (
                        summary = "Created metadata summary",
                        value = json!({
                            "document_id": "01JMETADATA0123456789ABCDE",
                            "group_id": "01JABCDEF0123456789ABCDEFG",
                            "document_path": "datasets/proteomics/run-42",
                            "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                            "public": true,
                            "replicas": 3,
                            "created_at": "2026-04-09T14:23:11.123Z",
                            "updated_at": "2026-04-09T14:23:11.123Z"
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Malformed body, unknown fields, a group id that is not a ULID, an empty document path, a message over 4096 bytes or with control characters other than line breaks and tabs, a non-object RO-Crate, an invalid storage location bucket or prefix, a Profile root (prof:Profile) at a path outside profiles/, or RO-Crate validation violations, which are listed in the error body: also types, language tags and property addresses that are not valid", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or WRITE is denied on the group's metadata path, the new document's path or the chosen storage location, or a path-restricted token names a file of Aruna that it may not read or that this node does not know", body = ErrorResponse),
        (status = 404, description = "The chosen storage location names a bucket this node does not have", body = ErrorResponse),
        (status = 409, description = "Concurrent create conflict; the create was not accepted and may be retried. Or the group's default storage location is unusable on this node, which the message explains; choose a storage location or change the group default", body = ErrorResponse),
        (status = 503, description = "With the code `node_busy`: the node cannot keep up with new documents and stored nothing of this create, which is safe to send again. Otherwise: placement binding unavailable or conflicted, realm configuration unreadable, local clock unhealthy, or no holder confirmed the forwarded write; a holder may have stored it then, and a repeated create gets a new id. The response carries Retry-After", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn create_metadata_document(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    JsonBody(request): JsonBody<CreateMetadataRequest>,
) -> ServerResult<(StatusCode, Json<CreateMetadataResponse>)> {
    let message = commit_message(match &request {
        CreateMetadataRequest::Scaffold(request) => request.message.clone(),
        CreateMetadataRequest::RoCrate(request) => request.message.clone(),
    })?;
    let chosen = match &request {
        CreateMetadataRequest::Scaffold(request) => request.storage_location.as_ref(),
        CreateMetadataRequest::RoCrate(request) => request.storage_location.as_ref(),
    }
    .map(|location| location.location())
    .transpose()?;
    let unknown = match &request {
        CreateMetadataRequest::Scaffold(_) => None,
        CreateMetadataRequest::RoCrate(request) => unknown_properties(&request.rocrate).await?,
    };
    let (group_id, path, public, payload) = match request {
        CreateMetadataRequest::Scaffold(request) => (
            parse_group_id(&request.group_id)?,
            request.path,
            request.public,
            CreateDocumentPayload::Scaffold {
                name: request.name,
                description: request.description,
                date_published: request.date_published,
                license: request.license,
            },
        ),
        CreateMetadataRequest::RoCrate(request) => (
            {
                ensure_readable_files(&state, &auth, &crate_entities(&request.rocrate)).await?;
                parse_group_id(&request.group_id)?
            },
            request.path,
            request.public,
            CreateDocumentPayload::RoCrate {
                jsonld: serialize_jsonld_object(&with_global_ids(&state, &request.rocrate).await?)?,
            },
        ),
    };
    let resolved = drive(
        aruna_ops_data::git::location::resolve(state.get_ctx().node_id(), &auth, group_id, chosen),
        &state.get_ctx(),
    )
    .await
    .map_err(map_location_error)?;
    let result = run_create_metadata(
        &state,
        &auth,
        PolicyRequestExtras::rest(),
        bearer_token,
        DocumentCreate {
            group_id,
            path,
            public,
            payload,
            commit_message: message,
        },
    )
    .await?;
    drive(
        aruna_ops_data::git::location::establish(
            state.get_ctx().node_id(),
            &auth,
            &result,
            resolved,
        ),
        &state.get_ctx(),
    )
    .await
    .ok();

    Ok((
        StatusCode::CREATED,
        Json(CreateMetadataResponse {
            summary: MetadataDocumentSummary::saved(&result, unknown),
        }),
    ))
}

/// Maps a refused storage location at create; a refused group default says what to change.
pub fn map_location_error(error: GitError) -> ServerError {
    match error {
        GitError::NotFound => ServerError::NotFound,
        GitError::Refused(reason) => ServerError::Conflict(reason),
        GitError::Authorization(error) => ServerError::from(error),
        _ => ServerError::ServiceUnavailable,
    }
}

#[utoipa::path(
    get,
    path = "/metadata",
    tag = "metadata/documents",
    summary = "List visible metadata documents across groups",
    description = r#"Lists metadata documents from every group the caller may see.

**Authentication**: optional bearer token; an authenticated caller sees every document their
identity may read, an anonymous caller only public documents.

**Behavior**
- Merged from the nodes that hold the documents. Their registries are eventually consistent, so a
  just-accepted create can be missing for a moment, and a document whose graph is not materialized
  yet is listed without its RO-Crate summary.
- `complete` is false when no holder of some documents answered, so documents may be missing.
- `next_cursor` names where the next page starts. Pass it as `cursor` with the same filter and
  order. Its time does not depend on how many documents come before. Without it the page was the
  last one. A page can hold fewer documents than asked for, or none, and still name a next one,
  because the server looks at a bounded number of documents per request.
- `offset` skips visible documents and gets slower the larger it is.
- `limit` and `offset` echo the values actually applied after clamping.
- `total_estimate` is only present on a first page of 24 documents or more. It counts the
  documents visible to the caller across all pages of the same filter, and is up to a few seconds
  old when there are many. It is absent when the caller may read only a part of the private
  documents of a group, when a path prefix matches many documents, or when the documents of a
  node belong to more than 1,024 groups."#,
    params(
        ("group_id" = Option<String>, Query, description = "Optional group ULID filter. Restricts the listing to that group; omitted lists every group visible to the caller"),
        ("path_prefix" = Option<String>, Query, description = "Normalized metadata path prefix, for example profiles/. Matches the prefix itself and any path directly below it, never a partial path segment"),
        ("include" = Option<String>, Query, description = "Comma-separated includes. Currently supports summary, which adds a compact RO-Crate summary per document. Any other value is rejected with 400"),
        ("limit" = Option<usize>, Query, description = "Maximum documents to return. Default 50, clamped to 1..1000 for an authenticated caller and to 1..100 for an anonymous one"),
        ("offset" = Option<usize>, Query, description = "Number of filtered, visible documents to skip. Default 0"),
        ("cursor" = Option<String>, Query, description = "The next_cursor of the page before, with the same filter and order. One of another order is rejected with 400"),
        ("order" = Option<String>, Query, description = "Page order: created (default, ascending document id) or recent (descending updated_at, tie-broken by descending document id). Any other value is rejected with 400")
    ),
    responses(
        (
            status = 200,
            description = "Metadata documents visible to the caller, with the applied page size, offset and counts",
            body = ListMetadataResponse,
            examples(
                (
                    "SummaryPage" = (
                        summary = "First page with RO-Crate summaries",
                        value = json!({
                            "documents": [
                                {
                                    "document_id": "01JMETADATA0123456789ABCDE",
                                    "group_id": "01JABCDEF0123456789ABCDEFG",
                                    "document_path": "datasets/proteomics/run-42",
                                    "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                                    "public": true,
                                    "replicas": 3,
                                    "created_at": "2026-04-09T14:23:11.123Z",
                                    "updated_at": "2026-04-09T14:25:54.221Z",
                                    "rocrate_summary": {
                                        "@context": "https://w3id.org/ro/crate/1.2/context",
                                        "@graph": [
                                            {
                                                "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                                                "@type": "Dataset",
                                                "name": "Proteomics Run 42",
                                                "datePublished": "2026-04-09"
                                            }
                                        ]
                                    }
                                }
                            ],
                            "limit": 50,
                            "offset": 0,
                            "total_returned": 1,
                            "total_estimate": 1,
                            "complete": true
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Group id that is not a ULID, unknown include value, unknown order value, or a cursor of another order", body = ErrorResponse)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn list_all_documents(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Query(query): Query<ListMetadataQuery>,
) -> ServerResult<(StatusCode, Json<ListMetadataResponse>)> {
    let group_id = query.group_id.as_deref().map(parse_group_id).transpose()?;
    Ok((
        StatusCode::OK,
        Json(run_document_list(&state, (auth, bearer_token), query, group_id).await?),
    ))
}

#[utoipa::path(
    get,
    path = "/metadata/groups/{group_id}",
    tag = "metadata/documents",
    summary = "List a group's visible metadata documents",
    description = r#"Lists the metadata documents of one group that the caller may see.

**Authentication**: optional bearer token; an authenticated caller sees every document of the
group their identity may read, an anonymous caller only public documents.

**Behavior**
- Merged from the nodes that hold the documents. Their registries are eventually consistent, so a
  just-accepted create can be missing for a moment, and a document whose graph is not materialized
  yet is listed without its RO-Crate summary.
- `complete` is false when no holder of some documents answered, so documents may be missing.
- `next_cursor` names where the next page starts. Pass it as `cursor` with the same filter and
  order. A page can hold fewer documents than asked for, or none, and still name a next one.
- `limit` and `offset` echo the values actually applied after clamping.
- `total_estimate` is only present on a first page of 24 documents or more, and is absent when the
  caller may read only a part of the private documents of the group."#,
    params(
        ("group_id" = String, Path, description = "Group ULID whose metadata documents are listed"),
        ("path_prefix" = Option<String>, Query, description = "Normalized metadata path prefix, for example profiles/. Matches the prefix itself and any path directly below it, never a partial path segment"),
        ("include" = Option<String>, Query, description = "Comma-separated includes. Currently supports summary, which adds a compact RO-Crate summary per document. Any other value is rejected with 400"),
        ("limit" = Option<usize>, Query, description = "Maximum documents to return. Default 50, clamped to 1..1000 for an authenticated caller and to 1..100 for an anonymous one"),
        ("offset" = Option<usize>, Query, description = "Number of filtered, visible documents to skip. Default 0"),
        ("cursor" = Option<String>, Query, description = "The next_cursor of the page before, with the same filter and order. One of another order is rejected with 400"),
        ("order" = Option<String>, Query, description = "Page order: created (default, ascending document id) or recent (descending updated_at, tie-broken by descending document id). Any other value is rejected with 400")
    ),
    responses(
        (
            status = 200,
            description = "Metadata documents of the group visible to the caller, with the applied page size, offset and counts",
            body = ListMetadataResponse,
            examples(
                (
                    "GroupPage" = (
                        summary = "First page without summaries",
                        value = json!({
                            "documents": [
                                {
                                    "document_id": "01JMETADATA0123456789ABCDE",
                                    "group_id": "01JABCDEF0123456789ABCDEFG",
                                    "document_path": "datasets/proteomics/run-42",
                                    "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                                    "public": true,
                                    "replicas": 3,
                                    "created_at": "2026-04-09T14:23:11.123Z",
                                    "updated_at": "2026-04-09T14:25:54.221Z"
                                }
                            ],
                            "limit": 50,
                            "offset": 0,
                            "total_returned": 1,
                            "total_estimate": 1,
                            "complete": true
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Group id that is not a ULID, unknown include value, unknown order value, or a cursor of another order", body = ErrorResponse)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn list_metadata_documents(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(group_id): Path<String>,
    Query(query): Query<ListMetadataQuery>,
) -> ServerResult<(StatusCode, Json<ListMetadataResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    Ok((
        StatusCode::OK,
        Json(run_document_list(&state, (auth, bearer_token), query, Some(group_id)).await?),
    ))
}

#[utoipa::path(
    get,
    path = "/metadata/groups/{group_id}/path",
    tag = "metadata/documents",
    summary = "Resolve a metadata path to its winning document",
    description = r#"Resolves one normalized metadata path to its visible winning document.

**Authentication**: optional bearer token; only claims the caller may read are considered, so an
anonymous caller resolves the winner among public documents only.

**Behavior**
- The claims come from nodes that together hold every document of the group, under a deadline of
  a few seconds, and every node picks the same winner among them.
- A path whose only claims are invisible answers 404 rather than disclosing that it is taken."#,
    params(
        ("group_id" = String, Path, description = "Group ULID that owns the path"),
        ("path" = String, Query, description = "Exact metadata path, normalized before lookup (surrounding slashes trimmed); an empty path is rejected with 400. Prefix matching is not applied")
    ),
    responses(
        (
            status = 200,
            description = "The winning document plus the ids of visible losing claims, which stay reachable by id",
            body = MetadataPathResponse,
            examples(
                (
                    "PathWinner" = (
                        summary = "Winner with one conflicting claim",
                        value = json!({
                            "winner": {
                                "document_id": "01JMETADATA0123456789ABCDE",
                                "group_id": "01JABCDEF0123456789ABCDEFG",
                                "document_path": "datasets/proteomics/run-42",
                                "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                                "public": true,
                                "replicas": 3,
                                "created_at": "2026-04-09T14:23:11.123Z",
                                "updated_at": "2026-04-09T14:25:54.221Z"
                            },
                            "conflicts": ["01JMETADATA9876543210ZYXWV"]
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Group id that is not a ULID, an empty path, or an unusable bearer forwarding carrier", body = ErrorResponse),
        (status = 401, description = "A replica rejected the forwarded credential as unauthenticated", body = ErrorResponse),
        (status = 403, description = "A replica denied READ for this caller on the path's documents", body = ErrorResponse),
        (status = 404, description = "No claim for the path is visible to the caller, which is also the answer when the path is taken by claims the caller may not read", body = ErrorResponse),
        (status = 503, description = "No holder of some documents answered before the lookup deadline, so the lookup fails instead of answering from a partial view; retryable", body = ErrorResponse)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn get_metadata_path(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(group_id): Path<String>,
    Query(query): Query<MetadataPathQuery>,
) -> ServerResult<(StatusCode, Json<MetadataPathResponse>)> {
    let group_id = parse_group_id(&group_id)?;
    let ctx = state.get_ctx();
    let request = MetadataLookupRequest {
        group_id,
        document_path: query.path,
        auth,
    };
    let local_node = ctx.net_handle.as_ref().map(|net| net.node_id());
    let auth_token = forwarded_auth_token(bearer_token)?;
    let lookup = LookupPathOperation::new(state.get_realm_id(), request, auth_token, local_node);
    let result = drive(lookup, ctx.as_ref())
        .await
        .map_err(ServerError::from)?;
    Ok((
        StatusCode::OK,
        Json(MetadataPathResponse {
            winner: MetadataDocumentSummary::from(&result.winner),
            conflicts: result.conflicts.iter().map(ToString::to_string).collect(),
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/metadata/{document_id}",
    tag = "metadata/documents",
    summary = "Get a metadata document summary",
    description = r#"Returns the registry summary of one metadata document.

**Authentication**: optional bearer token; a document that is not public is only returned to a
caller whose identity may read it, and existence is hidden, so an anonymous caller is never told
401 or 403 for a private document.

**Behavior**
- The read is routed to the document's current holders and answered by the first holder that
  returns a matching record.
- A record whose create was only just accepted may still answer 404 until it lands on a holder."#,
    params(("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list")),
    responses(
        (
            status = 200,
            description = "Registry summary; `replicas` counts the holders that currently carry the document",
            body = MetadataDocumentSummary,
            examples(
                (
                    "DocumentSummary" = (
                        summary = "Metadata document summary",
                        value = json!({
                            "document_id": "01JMETADATA0123456789ABCDE",
                            "group_id": "01JABCDEF0123456789ABCDEFG",
                            "document_path": "datasets/proteomics/run-42",
                            "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                            "public": true,
                            "replicas": 3,
                            "created_at": "2026-04-09T14:23:11.123Z",
                            "updated_at": "2026-04-09T14:25:54.221Z"
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Document id that is not a structured metadata id, or an unusable bearer forwarding carrier", body = ErrorResponse),
        (status = 401, description = "A holder rejected the forwarded credential as unauthenticated", body = ErrorResponse),
        (status = 403, description = "A holder denied READ for this caller on the document", body = ErrorResponse),
        (status = 404, description = "The document does not exist or is not readable by the caller; the two cases are deliberately indistinguishable", body = ErrorResponse),
        (status = 503, description = "Placement view unreadable, no holder answered, or holders disagreed about the document; retryable", body = ErrorResponse)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn get_metadata_document(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
) -> ServerResult<(StatusCode, Json<MetadataDocumentSummary>)> {
    let document_id = parse_document_id(&document_id)?;
    let ctx = state.get_ctx();
    let local_node = ctx.net_handle.as_ref().map(|net| net.node_id());
    let request = GetVisibleRequest { document_id, auth };
    let token = forwarded_auth_token(bearer_token)?;
    let read = RoutedReadOperation::new(local_node, state.get_realm_id(), request, token);
    let record = drive(read, ctx.as_ref()).await.map_err(ServerError::from)?;
    Ok((StatusCode::OK, Json(MetadataDocumentSummary::from(&record))))
}

#[utoipa::path(
    delete,
    path = "/metadata/{document_id}",
    tag = "metadata/documents",
    summary = "Delete a metadata document",
    description = r#"Deletes a metadata document as far as the answering holder knows its changes.

**Authentication**: realm bearer token with WRITE on the document's permission path. A node that
does not hold the document forwards the delete to a holder that re-runs that check under the
caller's own token.

**Behavior**
- Any holder of the document applies the delete. It covers every change that this holder had
  accepted.
- If another holder had accepted a create or edit that no delete covers, at most 7 days before or
  after the delete, the document comes back with all its changes on every holder. The user who
  deleted it gets a `dataset.kept` notification. After several deletes, each needs such a change.
- Otherwise a change that no delete covers goes with the document, and its author gets a
  `change.dropped` notification.
- Until it comes back the document answers like a deleted one in reads, listings, search and queries, and
  its persistent identifier answers 404.
- Acceptance is durable but asynchronous: the other holders follow, so the document can still
  answer reads for a short window.

**Limits**
- A draft that no server has accepted is no change and does not keep a document.
- Only the server that accepted a save is certain to know it right after. A delete that another
  server answers may not cover that save, and the document then comes back.
- The 7 days are counted by the clocks of the servers that accepted the save and the delete. If one
  of them is off by more than that, the document stays deleted and the author of the save is told.
- Whoever operates a server of the realm can state a false time for its saves and deletes, and so
  bring a document back or keep a delete from being overruled."#,
    params(("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list")),
    responses(
        (status = 204, description = "Delete durably accepted; other holders, listings and query visibility may still be catching up"),
        (status = 400, description = "Document id that is not a structured metadata id, or an unusable bearer forwarding carrier", body = ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token, or a holder rejected the forwarded credential", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or WRITE is denied on the document", body = ErrorResponse),
        (status = 404, description = "No holder knows this document", body = ErrorResponse),
        (status = 503, description = "Realm placement view unreadable, the document has no usable holder, or no holder accepted the forwarded delete; the delete was not accepted and may be retried", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn delete_metadata_document(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
) -> ServerResult<StatusCode> {
    let document_id = parse_document_id(&document_id)?;
    let ctx = state.get_ctx();
    let record =
        local_write_record(&state, &auth, document_id, PolicyRequestExtras::rest()).await?;
    let local_node = ctx.net_handle.as_ref().map(|net| net.node_id());
    let token = forwarded_auth_token(bearer_token)?;
    let delete = RouteDeleteOperation::new(
        (actor(&state, &auth), local_node),
        record,
        document_id,
        token,
    );
    drive(delete, ctx.as_ref())
        .await
        .map_err(ServerError::from)?;

    Ok(StatusCode::NO_CONTENT)
}
