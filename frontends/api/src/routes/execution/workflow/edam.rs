//! Serves embedded EDAM format ontology terms for workflow and tool port authoring.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::workflow::edam::{EdamFormat, search_formats};
use axum::Json;
use axum::extract::Query;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::limit;
use crate::auth::RealmAuth;
use crate::error::{ErrorResponse, ServerResult};
use crate::server::state::ServerState;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new().routes(routes!(list_formats))
}

#[derive(Clone, Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct EdamFormatQuery {
    /// Words matching the format id, URI, or label in any case.
    pub q: Option<String>,
    /// The `next_cursor` of the previous page (an EDAM format id such as `format_1930`).
    pub cursor: Option<String>,
    /// Items per page, 1 to 500; 50 when left out.
    pub limit: Option<usize>,
}

/// One EDAM format term.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EdamFormatBody {
    pub id: String,
    pub uri: String,
    pub label: String,
    pub parents: Vec<String>,
}

/// One page of EDAM format terms.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct EdamFormatsPage {
    pub items: Vec<EdamFormatBody>,
    pub next_cursor: Option<String>,
    pub total: u64,
}

impl From<&EdamFormat> for EdamFormatBody {
    fn from(term: &EdamFormat) -> Self {
        Self {
            id: term.id.clone(),
            uri: term.uri.clone(),
            label: term.label.clone(),
            parents: term.parents.clone(),
        }
    }
}

#[utoipa::path(
    get,
    path = "/compute/edam/formats",
    tag = "compute/tools",
    summary = "Search EDAM format terms",
    description = r#"Lists and searches the embedded EDAM format ontology used by tool and workflow ports.

**Authentication**: realm bearer token.

**Behavior**
- Matches whitespace-separated words in `q` case-insensitively against `id`, `uri`, and `label`.
- Results sort by `id`; pass `next_cursor` as `cursor` to continue paging."#,
    params(EdamFormatQuery),
    responses(
        (status = 200, description = "One page of EDAM format terms", body = EdamFormatsPage, example = json!({
            "items": [{
                "id": "format_1930",
                "uri": "http://edamontology.org/format_1930",
                "label": "FASTQ",
                "parents": ["format_2182"]
            }],
            "next_cursor": "format_1930",
            "total": 633
        })),
        (status = 401, description = "Missing or invalid realm bearer token", body = ErrorResponse)
    ),
    security(("bearer_auth" = []))
)]
pub async fn list_formats(
    RealmAuth(_auth): RealmAuth,
    Query(query): Query<EdamFormatQuery>,
) -> ServerResult<Json<EdamFormatsPage>> {
    let page = search_formats(
        query.q.as_deref(),
        query.cursor.as_deref(),
        limit(query.limit),
    );
    Ok(Json(EdamFormatsPage {
        items: page.items.into_iter().map(EdamFormatBody::from).collect(),
        next_cursor: page.next_cursor,
        total: page.total as u64,
    }))
}
