//! Serves the RO-Crate routes to export, replace and upsert entities of one document.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::ValidatedBearer;
use crate::auth::{RealmAuth, UnrestrictedAuth};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::job_service::submit_export_job;
use crate::jobs::job_urls;
use crate::lookup::actor;
use crate::metadata::model::{
    JsonLdObject, MetadataDocumentSummary, MetadataRoCrateResponse, MetadataRoCrateView,
    ReplaceRoCrateRequest, RoCrateExportParams, SubmitExportRequest, SubmitExportResponse,
};
use crate::metadata::{
    commit_message, crate_entities, ensure_readable_files, forwarded_auth_token,
    load_document_record, local_write_record, map_export_response, map_export_view,
    parse_document_id, serialize_jsonld_object, unknown_properties, with_global_ids,
};
use crate::routes::repository::links::{
    connector, ensure_capable, ensure_requirements, validate_record_id,
};
use crate::server::state::ServerState;
use aruna_core::metadata::api::UpdateDocumentMutation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::execution::job::input::ExportRoCrateSpec;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_ops_data::metadata::api::export::ExportOperation;
use aruna_ops_data::metadata::api::export_types::ExportMetadataRequest;
use aruna_ops_data::metadata::forward::routed::export::{
    RoutedExportOperation, ensure_export_limit,
};
use aruna_ops_data::metadata::forward::routed::update::{DocumentUpdate, RouteUpdateOperation};
use aruna_ops_identity::auth::request_authorization::AuthorizeDocumentOperation;
use aruna_ops_work::jobs::repository::{Action, TransferError, seal_token};
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use utoipa::IntoParams;

#[utoipa::path(
    get,
    path = "/metadata/{document_id}/rocrate",
    operation_id = "export_metadata_rocrate",
    tag = "metadata/rocrate",
    summary = "Export a metadata document as RO-Crate",
    description = r#"Exports a metadata document as an RO-Crate in the requested view.

**Authentication**: optional bearer token; a document that is not public is only exported to a
caller whose identity may read it, and an unknown document is indistinguishable from an
unreadable one because both answer 404.

**Behavior**
- The export is routed to the document's current holders and answered by the first holder that
  succeeds.
- RO-Crate 1.2 and 1.3 documents retain their stored context and specification version in every
  export view.
- The projected views (`full`, `summary`, `page`) need the document's graph to be materialized. The
  `raw` view returns the displayed revision with the last event merged into it, the projection
  state (`pending`, `materialized` or `failed`) and digests, so it stays readable while a recently
  accepted write is still being projected.
- A document created from fields (`name`, `description`, `date_published`) has no stored RO-Crate
  revision until its first replacement or merged edit. Until then its `raw` view returns the
  projected crate that `full` returns, with `projection_state` `materialized` and
  `winning_event_id` and `projected_event_id` naming the event the graph reflects; like the
  projected views it answers 503 while that graph is not materialized.
- Metadata graphs merge as OR-Sets, and every view shows the joined crate of all saves, on every
  holder. Two saves at the same time can each fit the Profile of the dataset and break it together.
  While the shown crate does not fit, the `raw` view also carries `merged`, with the same crate as
  `rocrate` and the number of `findings`; `GET /metadata/{document_id}/profile/validation` lists
  them. Without `merged` the crate fits, names no Profile or could not be checked yet.
- The pagination fields are only populated for the `page` view, and in the `summary` and `page`
  views the crate's root identifier is rewritten to carry the requested view and cursor, so a
  partial crate is not mistaken for the full one.
- A client whose `Accept` ranks `application/ld+json` above `application/json` gets a projected
  view as the bare RO-Crate document, typed `application/ld+json`, without the wrapper object.

**Limits**: an export larger than this node's configured metadata byte limit is refused rather than
truncated."#,
    params(
        ("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list"),
        ("view" = Option<MetadataRoCrateView>, Query, description = "Export view, default full: full for the whole projected crate, summary for the root entity, page for a window over root-linked data entities, raw for the last accepted revision, or the projected crate of a document that has no stored revision yet"),
        ("limit" = Option<usize>, Query, description = "Maximum number of root-linked data entities for page view. Default 100, clamped to 1..1000. Ignored by the other views"),
        ("offset" = Option<usize>, Query, description = "Offset cursor for page view: number of root-linked data entities to skip. Mutually exclusive with after, and sending both is rejected with 400"),
        ("after" = Option<String>, Query, description = "Entity id cursor for page view: continue after this data entity id, taken from a previous response's next_cursor. Mutually exclusive with offset"),
        ("here" = Option<bool>, Query, description = "Serve this node's own copy and never ask another holder; set by w3id redirects to a chosen holder. A node that holds no current copy answers an error")
    ),
    responses(
        (
            status = 200,
            description = "RO-Crate export in the requested view: a projected rocrate object, or for the raw view the stored revision, or the projected crate while a document created from fields has none; a projected view negotiated as `application/ld+json` is the bare crate",
            content(
                (MetadataRoCrateResponse = "application/json", examples(
                    (
                        "FullRoCrate" = (
                            summary = "Full RO-Crate export",
                            value = json!({
                                "rocrate": {
                                    "@context": "https://w3id.org/ro/crate/1.2/context",
                                    "@graph": [
                                        {
                                            "@id": "ro-crate-metadata.json",
                                            "@type": "CreativeWork",
                                            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                                            "about": { "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE" }
                                        },
                                        {
                                            "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                                            "@type": "Dataset",
                                            "name": "Proteomics Run 42",
                                            "description": "Metadata record for LC-MS run 42",
                                            "datePublished": "2026-04-09",
                                            "license": { "@id": "https://creativecommons.org/licenses/by/4.0/" },
                                            "hasPart": [{ "@id": "./data/run-42.raw" }]
                                        },
                                        {
                                            "@id": "./data/run-42.raw",
                                            "@type": "File",
                                            "name": "run-42.raw"
                                        }
                                    ]
                                },
                                "total_data_entities": null,
                                "returned_data_entities": null,
                                "next_offset": null,
                                "next_cursor": null,
                                "revision": "01JEVENT00123456789ABCDEFG"
                            })
                        )
                    ),
                    (
                        "PagedRoCrate" = (
                            summary = "One page of root-linked data entities",
                            value = json!({
                                "rocrate": {
                                    "@context": "https://w3id.org/ro/crate/1.2/context",
                                    "@graph": [
                                        {
                                            "@id": "ro-crate-metadata.json",
                                            "@type": "CreativeWork",
                                            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                                            "about": { "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE?view=page&limit=1" }
                                        },
                                        {
                                            "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE?view=page&limit=1",
                                            "@type": "Dataset",
                                            "name": "Proteomics Run 42",
                                            "hasPart": [{ "@id": "./data/run-42.raw" }]
                                        },
                                        {
                                            "@id": "./data/run-42.raw",
                                            "@type": "File",
                                            "name": "run-42.raw"
                                        }
                                    ]
                                },
                                "total_data_entities": 128,
                                "returned_data_entities": 1,
                                "next_offset": 1,
                                "next_cursor": "./data/run-42.raw"
                            })
                        )
                    ),
                    (
                        "RawRevision" = (
                            summary = "Last accepted revision with its projection state",
                            value = json!({
                                "raw": {
                                    "@context": "https://w3id.org/ro/crate/1.2/context",
                                    "@graph": [
                                        {
                                            "@id": "ro-crate-metadata.json",
                                            "@type": "CreativeWork",
                                            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                                            "about": { "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE" }
                                        },
                                        {
                                            "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                                            "@type": "Dataset",
                                            "name": "Proteomics Run 42"
                                        }
                                    ]
                                },
                                "winning_event_id": "01JEVENT00123456789ABCDEFG",
                                "projection_state": "pending",
                                "context_digest": "3f5a1c9d8e7b6a4f2d0c1b3a5e7f90813f5a1c9d8e7b6a4f2d0c1b3a5e7f9081",
                                "dataset_digest": "0b1c2d3e4f5a69788796a5b4c3d2e1f00b1c2d3e4f5a69788796a5b4c3d2e1f0"
                            })
                        )
                    ),
                    (
                        "RawProjectedCrate" = (
                            summary = "Raw view of a document created from fields, before its first replacement",
                            value = json!({
                                "raw": {
                                    "@context": "https://w3id.org/ro/crate/1.2/context",
                                    "@graph": [
                                        {
                                            "@id": "ro-crate-metadata.json",
                                            "@type": "CreativeWork",
                                            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                                            "about": { "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE" }
                                        },
                                        {
                                            "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                                            "@type": "Dataset",
                                            "name": "Proteomics Run 42",
                                            "description": "Metadata record for LC-MS run 42",
                                            "datePublished": "2026-04-09"
                                        }
                                    ]
                                },
                                "winning_event_id": "01JEVENT00123456789ABCDEFG",
                                "projection_state": "materialized",
                                "projected_event_id": "01JEVENT00123456789ABCDEFG",
                                "context_digest": "3f5a1c9d8e7b6a4f2d0c1b3a5e7f90813f5a1c9d8e7b6a4f2d0c1b3a5e7f9081",
                                "dataset_digest": "7c2e4a6b8d0f1e3c5a7b9d1f3e5c7a9b7c2e4a6b8d0f1e3c5a7b9d1f3e5c7a9b"
                            })
                        )
                    )
                )),
                (Object = "application/ld+json", example = json!({
                    "@context": "https://w3id.org/ro/crate/1.2/context",
                    "@graph": [
                        {
                            "@id": "ro-crate-metadata.json",
                            "@type": "CreativeWork",
                            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
                            "about": { "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE" }
                        },
                        {
                            "@id": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                            "@type": "Dataset",
                            "name": "Proteomics Run 42"
                        }
                    ]
                }))
            )
        ),
        (status = 400, description = "Document id that is not a structured metadata id, or both offset and after sent for the page view", body = ErrorResponse),
        (status = 401, description = "A holder rejected the forwarded credential as unauthenticated", body = ErrorResponse),
        (status = 403, description = "A holder denied READ for this caller on the document", body = ErrorResponse),
        (status = 404, description = "The document does not exist or is not readable by the caller; the two cases are deliberately indistinguishable", body = ErrorResponse),
        (status = 503, description = "The graph is not materialized yet for a projected view, which `view=raw` can read meanwhile unless the document has no stored revision yet, the export exceeds this node's metadata byte limit, or no holder answered", body = ErrorResponse)
    ),
    security((), ("bearer_auth" = []))
)]
pub async fn negotiated_rocrate(
    state: State<Arc<ServerState>>,
    auth: Extension<Option<AuthContext>>,
    bearer_token: Extension<Option<ValidatedBearer>>,
    headers: axum::http::HeaderMap,
    document_id: Path<String>,
    params: Query<RoCrateExportParams>,
) -> ServerResult<axum::response::Response> {
    use axum::http::header::{CONTENT_TYPE, VARY};
    use axum::response::IntoResponse;
    let bare = crate::routes::pid::ranks_above(&headers, "application/ld+json", "application/json");
    let vary = [(VARY, "accept")];
    match export_metadata_rocrate(state, auth, bearer_token, document_id, params).await? {
        (_, Json(MetadataRoCrateResponse::Projected(projected))) if bare => {
            let typed = [(CONTENT_TYPE, "application/ld+json")];
            Ok((vary, typed, Json(projected.rocrate)).into_response())
        }
        (status, response) => Ok((status, vary, response).into_response()),
    }
}

pub async fn export_metadata_rocrate(
    State(state): State<Arc<ServerState>>,
    Extension(auth): Extension<Option<AuthContext>>,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
    Query(params): Query<RoCrateExportParams>,
) -> ServerResult<(StatusCode, Json<MetadataRoCrateResponse>)> {
    let document_id = parse_document_id(&document_id)?;
    let view = params.view.clone().unwrap_or(MetadataRoCrateView::Full);
    let ctx = state.get_ctx();
    let request = ExportMetadataRequest {
        document_id,
        auth,
        view: map_export_view(&view),
        limit: params.limit,
        offset: params.offset,
        after: params.after.clone(),
    };
    let metadata_bytes = state.rocrate_limits().metadata_bytes;
    let export = match params.here {
        true => {
            // This node's own copy only, for a w3id redirect that chose it.
            drive(
                ExportOperation::new(state.get_realm_id(), request),
                ctx.as_ref(),
            )
            .await
            .and_then(|export| ensure_export_limit(&export, metadata_bytes).map(|()| export))
        }
        false => {
            let local_node = ctx.net_handle.as_ref().map(|net| net.node_id());
            let export = RoutedExportOperation::new(
                local_node,
                state.get_realm_id(),
                request,
                forwarded_auth_token(bearer_token)?,
                metadata_bytes,
            );
            drive(export, ctx.as_ref()).await
        }
    }
    .map_err(ServerError::from)?;
    let response = map_export_response(export, &params, view)?;
    Ok((StatusCode::OK, Json(response)))
}

#[utoipa::path(
    post,
    path = "/metadata/{document_id}/rocrate/exports",
    tag = "metadata/rocrate",
    summary = "Submit an RO-Crate export job",
    description = r#"Submits an asynchronous job that assembles the document's RO-Crate.

**Authentication**: realm bearer token with READ on the document, resolved from this node's
registry view; a public document needs no role. A path-restricted delegated token is refused even
when it would pass that check.

**Behavior**
- The job is durably accepted and owned by this node; the crate is assembled asynchronously, so
  the artifact does not exist yet.
- The artifact preserves whether the source document is RO-Crate 1.2 or 1.3.
- `status_url`, `report_url` and `artifact_url` are absolute and point at the owning node, the only
  node that can serve them.
- Submissions are idempotent per caller when `idempotency_key` is set: replaying the same key
  returns the same job with `created` false, while reusing it for a different document conflicts.
- Repository exports use `POST /metadata/{document_id}/repository/exports`; a `destination` field
  here is refused as an unknown field."#,
    params(("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list")),
    request_body(
        content = SubmitExportRequest,
        description = "Optional idempotency key, scoped to the calling user. Rejects unknown fields; an empty object submits a new job unconditionally.",
        example = json!({
            "idempotency_key": "export-run-42-2026-04-09"
        })
    ),
    responses(
        (
            status = 202,
            description = "Export job durably accepted and queued on this node; `created` is false when an existing job was replayed",
            body = SubmitExportResponse,
            examples(
                (
                    "Accepted" = (
                        summary = "Newly queued export job",
                        value = json!({
                            "job_id": "01JJOB0123456789ABCDEFGHJK",
                            "created": true,
                            "owner_node_url": "https://node.example.test/api/v1",
                            "status_url": "https://node.example.test/api/v1/compute/jobs/01JJOB0123456789ABCDEFGHJK",
                            "report_url": "https://node.example.test/api/v1/compute/jobs/01JJOB0123456789ABCDEFGHJK/report",
                            "artifact_url": "https://node.example.test/api/v1/compute/jobs/01JJOB0123456789ABCDEFGHJK/artifacts/rocrate"
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Malformed body, unknown fields, or a document id that is not a structured metadata id", body = ErrorResponse),
        (status = 403, description = "READ denied on the document, the token belongs to another realm, or the token is path-restricted", body = ErrorResponse),
        (status = 404, description = "This node's registry view has no such metadata document", body = ErrorResponse),
        (status = 409, description = "The idempotency key is already bound to a job with a different plan, or the caller's active RO-Crate job limit is reached", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn submit_rocrate_export(
    State(state): State<Arc<ServerState>>,
    UnrestrictedAuth(auth): UnrestrictedAuth,
    Path(document_id): Path<String>,
    JsonBody(request): JsonBody<SubmitExportRequest>,
) -> ServerResult<(StatusCode, Json<SubmitExportResponse>)> {
    let document_id = parse_document_id(&document_id)?;
    let record = load_document_record(&state, document_id).await?;
    let access = AuthorizeDocumentOperation::new(
        state.get_realm_id(),
        &auth,
        (&record.permission_path, record.public),
        PolicyRequestExtras::operation("metadata.read"),
    );
    drive(access, &state.get_ctx())
        .await
        .map_err(ServerError::from)?;
    // Publishing the dataset as a repository record needs WRITE on it.
    if request.destination.is_some() {
        Box::pin(crate::auth::ensure_permission(
            &state,
            &auth,
            record.permission_path,
            Permission::WRITE,
        ))
        .await?;
    }
    let mut access_token = None;
    let mut destination = request
        .destination
        .map(|destination| {
            access_token = Some(
                destination
                    .access_token
                    .filter(|token| !token.is_empty())
                    .ok_or_else(|| {
                        ServerError::BadRequestReason(
                            "a personal repository access_token is required".into(),
                        )
                    })?,
            );
            if destination.metadata.to_string().len() as u64 > state.rocrate_limits().metadata_bytes
            {
                return Err(ServerError::BadRequestReason(
                    "repository metadata exceeds limit".into(),
                ));
            }
            if !destination.metadata.is_null() && !destination.metadata.is_object() {
                return Err(ServerError::BadRequestReason(
                    "metadata overrides must be an object".into(),
                ));
            }
            Ok(aruna_core::repository::RepositoryDestination {
                group_id: ulid::Ulid::from_string(&destination.group_id)
                    .map_err(|_| ServerError::BadRequest)?,
                connector_id: ulid::Ulid::from_string(&destination.connector_id)
                    .map_err(|_| ServerError::BadRequest)?,
                draft_id: destination.draft_id,
                published_id: destination.published_id,
                metadata_json: destination.metadata.to_string(),
                publish: destination.publish,
                public_files: destination.public_files,
                credential: None,
                link: None,
            })
        })
        .transpose()?;
    if let Some(destination) = &mut destination {
        crate::metadata::ensure_metadata_scope(
            &state,
            &auth,
            destination.group_id,
            Permission::WRITE,
        )
        .await?;
        let view = connector(&state, destination.group_id, destination.connector_id).await?;
        let kind = view.connector.kind;
        ensure_capable(kind, Action::Publish)?;
        if destination.published_id.is_some() {
            ensure_capable(kind, Action::Versions)?;
        }
        for id in destination
            .draft_id
            .iter()
            .chain(destination.published_id.iter())
        {
            validate_record_id(kind, id)?;
        }
        Box::pin(ensure_requirements(&state, &auth, document_id, &view)).await?;
        destination.credential = Some(
            seal_token(
                state.get_ctx().credential_key(),
                auth.user_id,
                &view,
                None,
                access_token.as_deref().unwrap_or_default(),
                rand::random::<[u8; 24]>(),
            )
            .map_err(|error| match error {
                TransferError::Permanent(message) => ServerError::BadRequestReason(message),
                _ => ServerError::ServiceUnavailableReason(
                    "repository login could not be prepared".into(),
                ),
            })?,
        );
    }
    let result = submit_export_job(
        &state.get_ctx(),
        ExportRoCrateSpec {
            selection: None,
            destination,
            auth_context: auth,
            document_id,
            limits: state.rocrate_limits().clone(),
        },
        state.get_node_id(),
        request.idempotency_key,
    )
    .await
    .map_err(ServerError::from)?;
    let urls = job_urls(&state, result.job_id).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(SubmitExportResponse {
            job_id: result.job_id.to_string(),
            created: result.created,
            owner_node_url: urls.owner_node_url,
            status_url: urls.status_url,
            report_url: urls.report_url,
            artifact_url: urls.artifact_url,
        }),
    ))
}

#[utoipa::path(
    put,
    path = "/metadata/{document_id}/rocrate",
    tag = "metadata/rocrate",
    summary = "Replace a document's RO-Crate",
    description = r#"Replaces a document's stored RO-Crate with the submitted crate.

**Authentication**: realm bearer token with WRITE on the document's permission path. A node that
does not hold the document forwards the write to a holder that re-runs that check under the
caller's own token.

**Behavior**
- The submitted crate replaces the stored one wholesale, so any entity omitted from it is
  dropped.
- Omitting `public` leaves the current visibility unchanged.
- A property name that no context defines is not kept. `unknown_properties` in the answer names
  the first 50 and how many there are; it is left out when there are none.
- The optional `message` becomes the Git commit message of the document's ARC snapshot for this
  revision. The `Aruna-Revision` trailer is always added, and lines starting with `Aruna-` are
  dropped from the message. Without a message the snapshot is named after the change; earlier
  snapshots keep their messages.
- Acceptance is durable but asynchronous: the revision may not be materialized, queryable,
  searchable or present on every replica yet.

**Limits**: `message` is plain text of at most 4096 bytes after trimming; an empty message counts
as none."#,
    params(("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list")),
    request_body(
        content = ReplaceRoCrateRequest,
        description = "The full replacement RO-Crate with a 1.2 or 1.3 context and specification IRI; the submitted version is preserved. Use the entity routes for small incremental changes. Omitting public keeps the current visibility.",
        examples(
            (
                "ReplaceRoCrate" = (
                    summary = "Replace entire RO-Crate",
                    value = json!({
                        "public": true,
                        "message": "Update the dataset description",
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
                                    "description": "Updated dataset description",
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
            status = 200,
            description = "Accepted into the durable event/projection pipeline; not necessarily fully materialized, queryable, searchable or replicated yet",
            body = MetadataDocumentSummary,
            examples(
                (
                    "UpdatedSummary" = (
                        summary = "Updated metadata summary",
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
        (status = 400, description = "Malformed body, unknown fields, a missing `rocrate` field, a document id that is not a structured metadata id, a message over 4096 bytes or with control characters other than line breaks and tabs, a non-object RO-Crate, a Profile root (prof:Profile) for a document outside profiles/, or RO-Crate validation violations, which are listed in the error body: also types, language tags and property addresses that are not valid", body = ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token, or a holder rejected the forwarded credential", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or WRITE is denied on the document, or a path-restricted token names a file of Aruna that it may not read or that this node does not know", body = ErrorResponse),
        (status = 404, description = "No holder knows this document", body = ErrorResponse),
        (status = 412, description = "A newer edit landed after `expected_revision`; nothing was written", body = ErrorResponse),
        (status = 503, description = "With the code `dataset_busy`: other changes to this document took too long, and nothing of this one was stored. Otherwise: realm placement view unreadable, the document has no usable holder, the revision exceeds the stored-document limit, or no holder confirmed the forwarded write, which may still be stored: read the document before you send it again", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn replace_metadata_rocrate(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
    JsonBody(request): JsonBody<ReplaceRoCrateRequest>,
) -> ServerResult<(StatusCode, Json<MetadataDocumentSummary>)> {
    let document_id = parse_document_id(&document_id)?;
    let message = commit_message(request.message)?;
    ensure_readable_files(&state, &auth, &crate_entities(&request.rocrate)).await?;
    let ctx = state.get_ctx();
    let record =
        local_write_record(&state, &auth, document_id, PolicyRequestExtras::rest()).await?;
    let expected_revision = request
        .expected_revision
        .as_deref()
        .map(str::parse::<ulid::Ulid>)
        .transpose()
        .map_err(|_| ServerError::BadRequestMessage("expected_revision is not a ULID".into()))?;
    let jsonld = serialize_jsonld_object(&with_global_ids(&state, &request.rocrate).await?)?;
    let unknown = unknown_properties(&request.rocrate).await?;
    let updated = aruna_runner::driver::drive(
        RouteUpdateOperation::new(
            (
                actor(&state, &auth),
                ctx.net_handle.as_ref().map(|net| net.node_id()),
            ),
            (record.clone(), document_id),
            DocumentUpdate {
                public: request.public,
                mutation: UpdateDocumentMutation::ReplaceRoCrate { jsonld },
                expected_revision,
                commit_message: message,
            },
            forwarded_auth_token(bearer_token)?,
        ),
        &ctx,
    )
    .await
    .map_err(ServerError::from)?;

    Ok((
        StatusCode::OK,
        Json(MetadataDocumentSummary::saved(&updated, unknown)),
    ))
}

#[utoipa::path(
    post,
    path = "/metadata/{document_id}/rocrate/entities/data",
    tag = "metadata/rocrate",
    summary = "Upsert an RO-Crate data entity",
    description = r#"Adds or updates one root-linked data entity in a document's RO-Crate.

**Authentication**: realm bearer token with WRITE on the document's permission path. A node that
does not hold the document forwards the write to a holder that re-runs that check under the
caller's own token.

**Behavior**
- The entity is matched by its `@id`. Every request needs `@type` and `name`, also for an existing
  data entity, and both replace the stored ones. An entity with a new id is added and linked from
  the crate's root dataset.
- Of the other properties, those sent replace the stored ones and omitted properties stay. One
  sent as `null` or `[]` is removed.
- The rest of the crate, including its RO-Crate 1.2 or 1.3 version, is left untouched, and the
  document's visibility is unchanged.
- Acceptance is durable but asynchronous: the revision may not be materialized, queryable,
  searchable or present on every replica yet."#,
    params(("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list")),
    request_body(
        content = inline(JsonLdObject),
        description = "One root-linked RO-Crate data entity as a single JSON-LD object carrying its own @id; a body containing @graph is rejected.",
        examples(
            (
                "DataEntity" = (
                    summary = "Add a file data entity",
                    value = json!({
                        "@id": "./data/run-42.raw",
                        "@type": "File",
                        "name": "run-42.raw",
                        "description": "Raw instrument output",
                        "encodingFormat": "application/octet-stream",
                        "creator": { "@id": "#person-ada" },
                        "keywords": ["proteomics", "orbitrap", "raw-data"],
                        "license": { "@id": "https://creativecommons.org/licenses/by/4.0/" }
                    })
                )
            )
        )
    ),
    responses(
        (
            status = 200,
            description = "Accepted into the durable event/projection pipeline; not necessarily fully materialized, queryable, searchable or replicated yet",
            body = MetadataDocumentSummary,
            examples(
                (
                    "UpdatedSummary" = (
                        summary = "Metadata summary after data entity upsert",
                        value = json!({
                            "document_id": "01JMETADATA0123456789ABCDE",
                            "group_id": "01JABCDEF0123456789ABCDEFG",
                            "document_path": "datasets/proteomics/run-42",
                            "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                            "public": true,
                            "replicas": 3,
                            "created_at": "2026-04-09T14:23:11.123Z",
                            "updated_at": "2026-04-09T14:26:37.904Z"
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Malformed body, a body that is not a single JSON-LD object or that contains @graph, a document id that is not a structured metadata id, a property name, type or language tag that is not valid, such as one with a space, a Profile type (prof:Profile) on the root of a document outside profiles/, or RO-Crate violations listed in the error body", body = ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token, or a holder rejected the forwarded credential", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or WRITE is denied on the document, or a path-restricted token names a file of Aruna that it may not read or that this node does not know", body = ErrorResponse),
        (status = 404, description = "No holder knows this document", body = ErrorResponse),
        (status = 503, description = "With the code `dataset_busy`: other changes to this document took too long, and nothing of this one was stored. Otherwise: realm placement view unreadable, the document has no usable holder, the revision exceeds the stored-document limit, or no holder confirmed the forwarded write, which may still be stored: read the document before you send it again", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn add_data_entity(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
    JsonBody(entity): JsonBody<Value>,
) -> ServerResult<(StatusCode, Json<MetadataDocumentSummary>)> {
    let document_id = parse_document_id(&document_id)?;
    ensure_readable_files(&state, &auth, &crate_entities(&entity)).await?;
    let ctx = state.get_ctx();
    let record =
        local_write_record(&state, &auth, document_id, PolicyRequestExtras::rest()).await?;
    let updated = aruna_runner::driver::drive(
        RouteUpdateOperation::new(
            (
                actor(&state, &auth),
                ctx.net_handle.as_ref().map(|net| net.node_id()),
            ),
            (record.clone(), document_id),
            DocumentUpdate {
                public: None,
                mutation: UpdateDocumentMutation::UpsertDataEntity {
                    jsonld: serialize_jsonld_entity(&with_global_ids(&state, &entity).await?)?,
                },
                expected_revision: None,
                commit_message: None,
            },
            forwarded_auth_token(bearer_token)?,
        ),
        &ctx,
    )
    .await
    .map_err(ServerError::from)?;

    Ok((
        StatusCode::OK,
        Json(MetadataDocumentSummary::from(&updated)),
    ))
}

/// Which root-linked `File` entity a removal names, and the revision it is based on.
#[derive(Debug, Deserialize, IntoParams)]
pub struct RemovalQuery {
    /// The `@id` of the root-linked `File` entity to remove.
    pub id: String,
    /// The newest event id the caller read the crate at; a newer edit answers 412.
    pub expected_revision: String,
}

#[utoipa::path(
    delete,
    path = "/metadata/{document_id}/rocrate/entities/data",
    tag = "metadata/rocrate",
    summary = "Remove an RO-Crate data entity",
    description = r#"Removes one root-linked `File` entity and the root dataset's link to it.

**Authentication**: realm bearer token with WRITE on the document's permission path. A node that
does not hold the document forwards the write to a holder that re-runs that check under the
caller's own token.

**Behavior**
- The removal is checked against `expected_revision`: if a newer edit landed, nothing changes and
  the call answers 412, so the caller reads the crate again.
- Only a `File` entity linked from the root dataset is removed, with every property it holds.
  Other entities stay, also those that still reference it; the root, the metadata descriptor and
  contextual entities are refused.
- Acceptance is durable but asynchronous: the revision may not be materialized, queryable,
  searchable or present on every replica yet."#,
    params(
        ("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list"),
        RemovalQuery
    ),
    responses(
        (
            status = 200,
            description = "Accepted into the durable event/projection pipeline; not necessarily fully materialized, queryable, searchable or replicated yet",
            body = MetadataDocumentSummary,
            examples(
                (
                    "UpdatedSummary" = (
                        summary = "Metadata summary after a data entity removal",
                        value = json!({
                            "document_id": "01JMETADATA0123456789ABCDE",
                            "group_id": "01JABCDEF0123456789ABCDEFG",
                            "document_path": "datasets/proteomics/run-42",
                            "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                            "public": true,
                            "replicas": 3,
                            "created_at": "2026-04-09T14:23:11.123Z",
                            "updated_at": "2026-04-09T14:31:02.410Z",
                            "revision": "01JMETADATA0123456789ABCDF"
                        })
                    )
                )
            )
        ),
        (status = 400, description = "A document id that is not a structured metadata id, an `expected_revision` that is not a ULID, or an `id` that names no root-linked File entity (the root, the descriptor or a contextual entity included)", body = ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token, or a holder rejected the forwarded credential", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or WRITE is denied on the document", body = ErrorResponse),
        (status = 404, description = "No holder knows this document", body = ErrorResponse),
        (status = 412, description = "A newer edit landed after `expected_revision`; nothing was removed", body = ErrorResponse),
        (status = 503, description = "With the code `dataset_busy`: other changes to this document took too long, and nothing of this one was stored. Otherwise: realm placement view unreadable, the document has no usable holder, the revision exceeds the stored-document limit, or no holder confirmed the forwarded write, which may still be stored: read the document before you send it again", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn remove_data_entity(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
    Query(query): Query<RemovalQuery>,
) -> ServerResult<(StatusCode, Json<MetadataDocumentSummary>)> {
    let document_id = parse_document_id(&document_id)?;
    let expected_revision = (query.expected_revision.parse::<ulid::Ulid>())
        .map_err(|_| ServerError::BadRequestMessage("expected_revision is not a ULID".into()))?;
    let ctx = state.get_ctx();
    let record =
        local_write_record(&state, &auth, document_id, PolicyRequestExtras::rest()).await?;
    let updated = aruna_runner::driver::drive(
        RouteUpdateOperation::new(
            (
                actor(&state, &auth),
                ctx.net_handle.as_ref().map(|net| net.node_id()),
            ),
            (record.clone(), document_id),
            DocumentUpdate {
                public: None,
                mutation: UpdateDocumentMutation::RemoveDataEntity { id: query.id },
                expected_revision: Some(expected_revision),
                commit_message: None,
            },
            forwarded_auth_token(bearer_token)?,
        ),
        &ctx,
    )
    .await
    .map_err(ServerError::from)?;

    Ok((
        StatusCode::OK,
        Json(MetadataDocumentSummary::from(&updated)),
    ))
}

#[utoipa::path(
    post,
    path = "/metadata/{document_id}/rocrate/entities/contextual",
    tag = "metadata/rocrate",
    summary = "Upsert an RO-Crate contextual entity",
    description = r#"Adds or updates one contextual entity in a document's RO-Crate.

**Authentication**: realm bearer token with WRITE on the document's permission path. A node that
does not hold the document forwards the write to a holder that re-runs that check under the
caller's own token.

**Behavior**
- The entity is matched by its `@id`. Every request needs `@type` and `name`, also for an existing
  contextual entity, and both replace the stored ones. An entity with a new id is added.
- Of the other properties, those sent replace the stored ones and omitted properties stay. One
  sent as `null` or `[]` is removed.
- Contextual entities describe people, organizations, licenses and the like and are not linked
  from the root dataset as parts.
- The surrounding crate retains its RO-Crate 1.2 or 1.3 version.
- Acceptance is durable but asynchronous: the revision may not be materialized, queryable,
  searchable or present on every replica yet."#,
    params(("document_id" = String, Path, description = "Metadata document id, a structured document ULID as returned by create or list")),
    request_body(
        content = inline(JsonLdObject),
        description = "One RO-Crate contextual entity as a single JSON-LD object carrying its own @id; a body containing @graph is rejected.",
        examples(
            (
                "ContextualEntity" = (
                    summary = "Add a person contextual entity",
                    value = json!({
                        "@id": "#person-ada",
                        "@type": "Person",
                        "name": "Ada Lovelace",
                        "affiliation": { "@id": "#org-aruna" }
                    })
                )
            )
        )
    ),
    responses(
        (
            status = 200,
            description = "Accepted into the durable event/projection pipeline; not necessarily fully materialized, queryable, searchable or replicated yet",
            body = MetadataDocumentSummary,
            examples(
                (
                    "UpdatedSummary" = (
                        summary = "Metadata summary after contextual entity upsert",
                        value = json!({
                            "document_id": "01JMETADATA0123456789ABCDE",
                            "group_id": "01JABCDEF0123456789ABCDEFG",
                            "document_path": "datasets/proteomics/run-42",
                            "graph_iri": "https://w3id.org/aruna/01JMETADATA0123456789ABCDE",
                            "public": true,
                            "replicas": 3,
                            "created_at": "2026-04-09T14:23:11.123Z",
                            "updated_at": "2026-04-09T14:24:05.011Z"
                        })
                    )
                )
            )
        ),
        (status = 400, description = "Malformed body, a body that is not a single JSON-LD object or that contains @graph, a document id that is not a structured metadata id, a property name, type or language tag that is not valid, such as one with a space, or RO-Crate violations listed in the error body", body = ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token, or a holder rejected the forwarded credential", body = ErrorResponse),
        (status = 403, description = "Token belongs to another realm, or WRITE is denied on the document, or a path-restricted token names a file of Aruna that it may not read or that this node does not know", body = ErrorResponse),
        (status = 404, description = "No holder knows this document", body = ErrorResponse),
        (status = 503, description = "With the code `dataset_busy`: other changes to this document took too long, and nothing of this one was stored. Otherwise: realm placement view unreadable, the document has no usable holder, the revision exceeds the stored-document limit, or no holder confirmed the forwarded write, which may still be stored: read the document before you send it again", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn add_contextual_entity(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Extension(bearer_token): Extension<Option<ValidatedBearer>>,
    Path(document_id): Path<String>,
    JsonBody(entity): JsonBody<Value>,
) -> ServerResult<(StatusCode, Json<MetadataDocumentSummary>)> {
    let document_id = parse_document_id(&document_id)?;
    ensure_readable_files(&state, &auth, &crate_entities(&entity)).await?;
    let ctx = state.get_ctx();
    let record =
        local_write_record(&state, &auth, document_id, PolicyRequestExtras::rest()).await?;
    let updated = aruna_runner::driver::drive(
        RouteUpdateOperation::new(
            (
                actor(&state, &auth),
                ctx.net_handle.as_ref().map(|net| net.node_id()),
            ),
            (record.clone(), document_id),
            DocumentUpdate {
                public: None,
                mutation: UpdateDocumentMutation::UpsertContextualEntity {
                    jsonld: serialize_jsonld_entity(&entity)?,
                },
                expected_revision: None,
                commit_message: None,
            },
            forwarded_auth_token(bearer_token)?,
        ),
        &ctx,
    )
    .await
    .map_err(ServerError::from)?;

    Ok((
        StatusCode::OK,
        Json(MetadataDocumentSummary::from(&updated)),
    ))
}

fn serialize_jsonld_entity(value: &Value) -> ServerResult<String> {
    let Some(object) = value.as_object() else {
        return Err(ServerError::BadRequest);
    };
    if object.contains_key("@graph") || object.contains_key("graph") {
        return Err(ServerError::BadRequest);
    }
    serde_json::to_string(value).map_err(|_| ServerError::BadRequest)
}
