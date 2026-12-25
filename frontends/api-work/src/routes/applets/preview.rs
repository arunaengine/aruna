//! Preview-only edge reads: build drafts and source maps, served only to an applet's creator
//! and approvers in an authenticated preview session.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::applet::record::{Applet, PinnedObject, VersionState};
use aruna_ops_work::applets::reads::LoadAppletOperation;
use aruna_runner::driver::drive;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::Response;
use ulid::Ulid;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::edge::{FileQuery, edge_auth, previewer, read_manifest, serve_pinned, visitor};
use super::{applet_error, applet_id, effective_hosting};
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::server::state::ServerState;

const SOURCE_MAP_TYPE: &str = "application/json";

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(version_map))
        .routes(routes!(draft_file))
        .routes(routes!(draft_map))
}

/// The applet when the edge key is valid and the visitor previews it; anyone else learns
/// nothing, so a missing preview right reads as a missing applet.
async fn previewed(state: &ServerState, headers: &HeaderMap, id: &str) -> ServerResult<Applet> {
    edge_auth(state, headers)?;
    effective_hosting(state).await?;
    let id = applet_id(id)?;
    let load = drive(LoadAppletOperation::new(id), &state.get_ctx()).await;
    let applet = load.map_err(applet_error)?.ok_or(ServerError::NotFound)?;
    let visitor = visitor(state, headers, id).await;
    if !previewer(state, &applet, visitor.as_ref()).await {
        return Err(ServerError::NotFound);
    }
    super::readable(state, &applet).await?;
    Ok(applet)
}

/// The manifest of draft `build` once its build was captured.
fn draft_manifest(applet: &Applet, build: &str) -> ServerResult<PinnedObject> {
    let build = Ulid::from_string(build).map_err(|_| ServerError::NotFound)?;
    (applet.draft(build))
        .and_then(|draft| draft.manifest.clone())
        .ok_or(ServerError::NotFound)
}

async fn serve_map(
    state: &ServerState,
    (applet, headers): (&Applet, &HeaderMap),
    manifest: &PinnedObject,
) -> ServerResult<Response> {
    let manifest = read_manifest(state, applet, manifest).await?;
    let map = manifest.source_map.ok_or(ServerError::NotFound)?;
    serve_pinned(state, (applet, headers), &map, (SOURCE_MAP_TYPE, None)).await
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/versions/{version}/source-map",
    tag = "applets",
    summary = "Read a version's source map in a preview",
    description = r#"Streams the builder's `aruna-source-map.json` of one version to a preview session.

**Authentication**: the configured edge key in `X-Aruna-Edge-Key`, plus the sealed token of the
applet's creator or an approver in `X-Aruna-Visitor`.

**Behavior**
- The source map is never a served file of the version; only this route reads it.
- Any other visitor, and a version without a source map, answers 404."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("version" = u32, Path, description = "Version number")
    ),
    responses(
        (status = 200, description = "The source map", content_type = "application/json", body = Object,
            example = json!({"version": 3, "sources": ["src/App.vue"], "mappings": "AAAA"})),
        (status = 304, description = "The edge holds this source map already"),
        (status = 401, description = "No valid edge key", body = ErrorResponse),
        (status = 404, description = "No such applet, version or source map, or no preview right", body = ErrorResponse),
        (status = 503, description = "Applets are switched off, or this node hosts none", body = ErrorResponse)
    )
)]
pub async fn version_map(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path((id, version)): Path<(String, u32)>,
) -> ServerResult<Response> {
    let applet = previewed(&state, &headers, &id).await?;
    let entry = applet.version(version).ok_or(ServerError::NotFound)?;
    if entry.state == VersionState::TakenDown {
        return Err(ServerError::NotFound);
    }
    let manifest = entry.manifest.clone();
    serve_map(&state, (&applet, &headers), &manifest).await
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/drafts/{build_id}/file",
    tag = "applets",
    summary = "Read a draft file in a preview",
    description = r#"Streams one file of a captured build draft to a preview session.

**Authentication**: the configured edge key in `X-Aruna-Edge-Key`, plus the sealed token of the
applet's creator or an approver in `X-Aruna-Visitor`.

**Behavior**
- A folder serves its `index.html`. `ETag` is the file's BLAKE3 digest, and an `If-None-Match`
  that names it answers 304.
- Any other visitor, and a draft whose build was not captured, answers 404."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("build_id" = String, Path, description = "Build id; an unparseable id is 404"),
        FileQuery
    ),
    responses(
        (status = 200, description = "The file bytes with their content type", content_type = "application/octet-stream", body = Vec<u8>),
        (status = 304, description = "The edge holds this file already"),
        (status = 401, description = "No valid edge key", body = ErrorResponse),
        (status = 404, description = "No such applet, draft or file, or no preview right", body = ErrorResponse),
        (status = 503, description = "Applets are switched off, or this node hosts none", body = ErrorResponse)
    )
)]
pub async fn draft_file(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path((id, build)): Path<(String, String)>,
    Query(query): Query<FileQuery>,
) -> ServerResult<Response> {
    let applet = previewed(&state, &headers, &id).await?;
    let manifest = read_manifest(&state, &applet, &draft_manifest(&applet, &build)?).await?;
    let file = manifest.resolve(&query.path).ok_or(ServerError::NotFound)?;
    let pinned = file.pinned();
    let typed = (file.content_type.as_str(), Some(file.size_bytes));
    serve_pinned(&state, (&applet, &headers), &pinned, typed).await
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/drafts/{build_id}/source-map",
    tag = "applets",
    summary = "Read a draft's source map in a preview",
    description = r#"Streams the builder's `aruna-source-map.json` of a captured draft to a preview session.

**Authentication**: the configured edge key in `X-Aruna-Edge-Key`, plus the sealed token of the
applet's creator or an approver in `X-Aruna-Visitor`.

**Behavior**
- Any other visitor, and a draft without a source map, answers 404."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("build_id" = String, Path, description = "Build id; an unparseable id is 404")
    ),
    responses(
        (status = 200, description = "The source map", content_type = "application/json", body = Object,
            example = json!({"version": 3, "sources": ["src/App.vue"], "mappings": "AAAA"})),
        (status = 304, description = "The edge holds this source map already"),
        (status = 401, description = "No valid edge key", body = ErrorResponse),
        (status = 404, description = "No such applet, draft or source map, or no preview right", body = ErrorResponse),
        (status = 503, description = "Applets are switched off, or this node hosts none", body = ErrorResponse)
    )
)]
pub async fn draft_map(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path((id, build)): Path<(String, String)>,
) -> ServerResult<Response> {
    let applet = previewed(&state, &headers, &id).await?;
    let manifest = draft_manifest(&applet, &build)?;
    serve_map(&state, (&applet, &headers), &manifest).await
}

#[cfg(test)]
mod tests {
    use super::super::signin::{CodeRequest, RedeemRequest, redeem_code, signin_code};
    use super::super::tests::EDGE_SECRET_SHA256;
    use super::*;
    use crate::auth::UnrestrictedAuth;
    use crate::error::JsonBody;
    use crate::tests::realms::admin_state;
    use aruna_core::applet::record::{Access, Embedding, Grants, Lifecycle, Serving, applet_key};
    use aruna_core::applet::settings::{AppletSettings, DEFAULT_ORIGINS, HostingSettings};
    use aruna_core::keyspaces::{APPLETS_KEYSPACE, REALM_CONFIG_KEYSPACE};
    use aruna_core::structs::identity::auth::{Actor, AuthContext};
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_runner::testing::write_value;

    // A private or paused applet still previews, not once applets are switched off or it is
    // taken down.
    #[tokio::test]
    async fn previews_private_applet() {
        let (_dir, base, admin) = admin_state().await;
        let hosting = HostingSettings {
            applet_domain: "apps.example.net".into(),
            edge_key_sha256: EDGE_SECRET_SHA256,
            custom_domains: true,
            guests: false,
            embedding: false,
            max_origins: DEFAULT_ORIGINS,
            portal_origin: Some("https://portal.example.org".into()),
            protected_hosts: Vec::new(),
        };
        let state = Arc::new((*base).clone().with_applets(AppletSettings {
            hosting: Some(hosting),
            building: None,
        }));
        let actor = Actor {
            node_id: state.get_node_id(),
            user_id: admin,
            realm_id: state.get_realm_id(),
        };
        let mut config = super::super::realm_config(&state).await.unwrap();
        config.features.insert(
            Feature::Applets,
            FeatureMode::Scoped {
                default: true,
                groups: Default::default(),
            },
        );
        write_value(
            &state.get_ctx().storage_handle,
            REALM_CONFIG_KEYSPACE,
            state.get_realm_id().as_bytes().to_vec(),
            config.to_bytes(&actor).unwrap(),
        )
        .await;

        let mut applet = Applet {
            applet_id: Ulid::generate(),
            group_id: Ulid::generate(),
            name: "Bakta".into(),
            slug: "bakta".into(),
            host: "bakta.apps.example.net".into(),
            repository: None,
            host_node: state.get_node_id(),
            lifecycle: Lifecycle::Private,
            access: Access::Private,
            live: None,
            versions: Vec::new(),
            drafts: Vec::new(),
            grants: Grants::default(),
            embedding: Embedding::default(),
            guests: None,
            domains: Vec::new(),
            pending: None,
            account: None,
            role_id: None,
            visitor_salt: [0; 32],
            created_by: admin,
            created_at_ms: 0,
            revision: 1,
            automations: Vec::new(),
        };
        let key = applet_key(applet.applet_id);
        write_value(
            &state.get_ctx().storage_handle,
            APPLETS_KEYSPACE,
            key.clone(),
            applet.to_bytes().unwrap(),
        )
        .await;
        assert_eq!(
            super::super::serving(&state, &applet).await.unwrap(),
            Serving::Gone
        );

        let auth = AuthContext::new(admin, state.get_realm_id());
        let minted = signin_code(
            State(state.clone()),
            UnrestrictedAuth(auth),
            Path(applet.applet_id.to_string()),
            JsonBody(CodeRequest {
                host: applet.host.clone(),
                preview: true,
            }),
        )
        .await
        .unwrap()
        .0;
        let mut headers = HeaderMap::new();
        headers.insert("x-aruna-edge-key", "edge-secret".parse().unwrap());
        let redeemed = redeem_code(
            State(state.clone()),
            headers.clone(),
            JsonBody(RedeemRequest {
                code: minted.code,
                host: applet.host.clone(),
            }),
        )
        .await
        .unwrap()
        .0;
        headers.insert("x-aruna-visitor", redeemed.visitor_token.parse().unwrap());

        let id = applet.applet_id.to_string();
        assert!(previewed(&state, &headers, &id).await.is_ok());

        applet.lifecycle = Lifecycle::Paused;
        write_value(
            &state.get_ctx().storage_handle,
            APPLETS_KEYSPACE,
            key.clone(),
            applet.to_bytes().unwrap(),
        )
        .await;
        assert!(previewed(&state, &headers, &id).await.is_ok());

        let off = FeatureMode::Scoped {
            default: false,
            groups: Default::default(),
        };
        config.features.insert(Feature::Applets, off);
        write_value(
            &state.get_ctx().storage_handle,
            REALM_CONFIG_KEYSPACE,
            state.get_realm_id().as_bytes().to_vec(),
            config.to_bytes(&actor).unwrap(),
        )
        .await;
        assert!(matches!(
            previewed(&state, &headers, &id).await,
            Err(ServerError::ServiceUnavailableReason(_))
        ));

        applet.take_down(None).unwrap();
        write_value(
            &state.get_ctx().storage_handle,
            APPLETS_KEYSPACE,
            key,
            applet.to_bytes().unwrap(),
        )
        .await;
        assert!(matches!(
            previewed(&state, &headers, &id).await,
            Err(ServerError::NotFound)
        ));
    }
}
