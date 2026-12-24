//! Serves paged entity summaries from the local readable RDF projection.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::cursor;
use aruna_core::metadata::MetadataError;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_ops_data::metadata::entities::{EntityScope, entity_query, entity_rows};
use aruna_ops_data::metadata::local_query::LocalQueryOperation;
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Query, State};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::auth::{RealmAuth, parse_group_id};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;

#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct EntityQuery {
    /// Search readable datasets of this group. Omit for readable public datasets.
    pub group_id: Option<String>,
    /// Exact RDF type IRI.
    pub entity_type: Option<String>,
    /// Case-insensitive substring of the subject IRI or its name.
    pub q: Option<String>,
    /// Opaque continuation from the preceding page.
    pub cursor: Option<String>,
    /// Page size, default 25 and clamped to 1 through 100.
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EntityItem {
    pub document_id: String,
    pub subject_iri: String,
    pub name: Option<String>,
    pub types: Vec<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EntityPage {
    pub entities: Vec<EntityItem>,
    pub next_cursor: Option<String>,
}

#[utoipa::path(
    get, path = "/metadata/entities/search", tag = "metadata/query",
    summary = "Find reusable entities in readable datasets",
    description = r#"Lists typed, non-root RDF subjects projected on this node, ordered by graph and subject IRI.

**Authentication**: realm bearer token with READ on the source dataset. Without a group, only public datasets are searched.

**Behavior**: Profile and entity registry datasets are excluded. Fetch the selected document to read its crate.

**Limits**: results reflect the local projection and its query budget. Use the same filters with each cursor."#,
    params(EntityQuery),
    responses(
        (status = 200, description = "One page of entity summaries", body = EntityPage,
         example = json!({"entities":[{"document_id":"01JABCDEF0123456789ABCDEFG","subject_iri":"https://example.org/ada","name":"Ada","types":["http://schema.org/Person"]}],"next_cursor":null})),
        (status = 400, description = "Invalid type IRI, group or cursor", body = ErrorResponse),
        (status = 503, description = "The graph store could not complete the query", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn search_entities(
    State(state): State<Arc<ServerState>>,
    RealmAuth(auth): RealmAuth,
    Query(params): Query<EntityQuery>,
) -> ServerResult<Json<EntityPage>> {
    let group = params.group_id.as_deref().map(parse_group_id).transpose()?;
    let scope = group.map_or(EntityScope::Public, EntityScope::Group);
    let text = params.q.as_deref().unwrap_or_default();
    let filters = (group, &params.entity_type, text);
    let fingerprint: [u8; 32] = blake3::hash(
        &postcard::to_allocvec(&filters)
            .map_err(|error| ServerError::InternalError(error.into()))?,
    )
    .into();
    let after = match params.cursor {
        None => None,
        Some(raw) => {
            let (saved, graph, subject): ([u8; 32], String, String) =
                cursor::decode_value(raw).map_err(|_| ServerError::BadRequest)?;
            if saved != fingerprint {
                return Err(ServerError::BadRequest);
            }
            Some((graph, subject))
        }
    };
    let limit = params.limit.unwrap_or(25).clamp(1, 100);
    let query = entity_query(params.entity_type.as_deref(), text, after, limit + 1)
        .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
    let op = LocalQueryOperation::new((state.get_realm_id(), Some(auth)), None, query)
        .for_entities(scope);
    let result = drive(op, &state.get_ctx())
        .await
        .map_err(|error| match error {
            MetadataError::InvalidInput(reason) | MetadataError::TimedOut(reason) => {
                ServerError::BadRequestReason(reason)
            }
            _ => ServerError::ServiceUnavailable,
        })?;
    let mut rows = entity_rows(result).map_err(|error| ServerError::InternalError(error.into()))?;
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = rows
        .last()
        .filter(|_| more)
        .map(|row| cursor::encode_value(&(fingerprint, &row.graph, &row.subject)))
        .transpose()
        .map_err(|error| ServerError::InternalError(error.into()))?;
    let entities = rows
        .into_iter()
        .map(|row| {
            let document = MetadataRegistryRecord::graph_document(&row.graph)
                .ok_or_else(|| ServerError::InternalError("invalid document graph IRI".into()))?;
            Ok(EntityItem {
                document_id: document.to_string(),
                subject_iri: row.subject,
                name: row.title,
                types: row.types,
            })
        })
        .collect::<ServerResult<_>>()?;
    Ok(Json(EntityPage {
        entities,
        next_cursor,
    }))
}
