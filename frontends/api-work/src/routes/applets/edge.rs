//! The decision interface of the stateless applet edge: host lookup and pinned files. Only a
//! caller with the configured edge key reaches it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::IpAddr;
use std::sync::Arc;

use aruna_core::applet::hosts::{HostKind, normalize_host};
use aruna_core::applet::manifest::VersionManifest;
use aruna_core::applet::record::{Access, Applet, PinnedObject, Serving, VersionState};
use aruna_core::applet::settings::{HostingSettings, visitor_marker};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_ops_data::s3::object::get::{GetObjectInput, GetObjectOperation};
use aruna_ops_work::applets::reads::{HostLookupOperation, LoadAppletOperation};
use aruna_ops_work::applets::{AppletAccessOperation, Need};
use aruna_runner::driver::drive;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::{applet_error, applet_id, effective_hosting, hosting};
use crate::auth::bearer_auth;
use crate::error::{ErrorResponse, ServerError, ServerResult};
use crate::rate_limit::LocalKey;
use crate::server::state::ServerState;

/// Bytes a version manifest may hold.
pub(super) const MAX_MANIFEST: usize = 16 << 20;
/// How long the edge may cache a host decision.
const MAX_AGE_SECONDS: u32 = 30;

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(host_decision))
        .routes(routes!(version_file))
}

/// The hosting settings when the caller sent the configured edge key.
pub(super) fn edge_auth<'a>(
    state: &'a ServerState,
    headers: &HeaderMap,
) -> ServerResult<&'a HostingSettings> {
    let hosting = hosting(state)?;
    let key = (headers.get("x-aruna-edge-key"))
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    match hosting.edge_key_valid(key) {
        true => Ok(hosting),
        false => Err(ServerError::Unauthorized),
    }
}

/// The visitor a sealed visitor token names, only when that token was made for `applet_id`; the
/// returned context drops the marker, so checks see the visitor's own rights.
pub(super) async fn visitor(
    state: &ServerState,
    headers: &HeaderMap,
    applet_id: Ulid,
) -> Option<AuthContext> {
    let token = headers.get("x-aruna-visitor")?.to_str().ok()?;
    let (auth, _) = bearer_auth(state, token).await.ok()??;
    let marker = visitor_marker(auth.realm_id, applet_id);
    let restrictions = auth.path_restrictions.as_deref()?;
    let bound = restrictions.len() == 1 && restrictions[0].pattern == marker;
    (bound && auth.realm_id == state.get_realm_id()).then_some(AuthContext {
        path_restrictions: None,
        ..auth
    })
}

/// Whether `visitor` may see the applet's private versions: its creator or an approver.
pub(super) async fn previewer(
    state: &ServerState,
    applet: &Applet,
    visitor: Option<&AuthContext>,
) -> bool {
    let Some(visitor) = visitor else {
        return false;
    };
    if visitor.user_id == applet.created_by {
        return true;
    }
    let check = AppletAccessOperation::new(visitor, applet.applet_id, Need::Publish);
    drive(check, &state.get_ctx()).await.is_ok()
}

#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(example = json!({
    "applet_id": "01K8W1B3D5F7H9KMQ1S3V5X7Z2", "group_id": "01JABCDEF0123456789ABCDEFG",
    "host_node": "f3a1b2c3d4e5f60718293a4b5c6d7e8f9091a2b3c4d5e6f708192a3b4c5d6e7f",
    "custom_domain": false, "serving": "live", "version": 3, "access": "public",
    "frame_ancestors": ["https://lab.example.org"], "guests": false, "guests_in_frames": false,
    "portal_origin": "https://portal.example.org", "max_age_s": 30
}))]
pub struct HostDecision {
    pub applet_id: String,
    pub group_id: String,
    pub host_node: String,
    pub custom_domain: bool,
    pub serving: super::wire::ServingBody,
    /// The version the host serves: the live one, or the newest private one for a preview.
    pub version: Option<u32>,
    pub access: super::wire::AccessBody,
    /// Exact origins for `frame-ancestors`; empty means `'none'` and `X-Frame-Options: DENY`.
    pub frame_ancestors: Vec<String>,
    pub guests: bool,
    pub guests_in_frames: bool,
    /// The portal origin that may frame private previews.
    pub portal_origin: Option<String>,
    /// Seconds the edge may cache this answer.
    pub max_age_s: u32,
}

#[utoipa::path(
    get,
    path = "/edge/v1/hosts/{host}",
    tag = "applets",
    summary = "Decide what an applet host serves",
    description = r#"Answers which applet and version a host serves and the browser policy the edge sets for it.

**Authentication**: the configured edge key in `X-Aruna-Edge-Key`; no user token.

**Behavior**
- A custom domain answers only while its DNS checks pass, so the edge can also back an operator
  proxy's on-demand TLS check with this route.
- `frame_ancestors` stays empty unless the applet is live and not private; then it holds the
  configured `portal_origin` on the applet's own host plus approved embedding origins when
  embedding is on.
- The edge caches the answer for at most `max_age_s` seconds."#,
    params(("host" = String, Path, description = "The requested host name")),
    responses(
        (status = 200, description = "The decision for the host", body = HostDecision),
        (status = 401, description = "No valid edge key", body = ErrorResponse),
        (status = 404, description = "No applet serves this host", body = ErrorResponse),
        (status = 503, description = "This node hosts no applets", body = ErrorResponse)
    )
)]
pub async fn host_decision(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path(host): Path<String>,
) -> ServerResult<Json<HostDecision>> {
    let settings = edge_auth(&state, &headers)?.clone();
    let host = normalize_host(&host).map_err(|_| ServerError::NotFound)?;
    let lookup = drive(HostLookupOperation::new(&host), &state.get_ctx()).await;
    let (row, applet) = lookup.map_err(applet_error)?.ok_or(ServerError::NotFound)?;
    if applet.host_node != state.get_node_id() {
        return Err(ServerError::NotFound);
    }
    let serving = super::serving(&state, &applet).await?;
    let version = match serving {
        Serving::Live { version } | Serving::Preview { version } => Some(version),
        _ => None,
    };
    let custom_domain = row.kind == HostKind::Custom;
    let guests = applet.guests.as_ref();
    let origins = frame_ancestors(&applet, &settings, serving, custom_domain);
    Ok(Json(HostDecision {
        applet_id: applet.applet_id.to_string(),
        group_id: applet.group_id.to_string(),
        host_node: applet.host_node.to_string(),
        custom_domain,
        serving: serving.into(),
        version,
        access: applet.access.into(),
        frame_ancestors: origins,
        guests: guests.is_some() && settings.guests,
        guests_in_frames: guests.is_some_and(|policy| policy.in_frames),
        portal_origin: settings.portal_origin,
        max_age_s: MAX_AGE_SECONDS,
    }))
}

/// Exact origins that may frame this host: approved embedding origins when enabled, plus this
/// node's portal origin for live non-private applets on their own applet host.
fn frame_ancestors(
    applet: &Applet,
    settings: &HostingSettings,
    serving: Serving,
    custom_domain: bool,
) -> Vec<String> {
    if !matches!(serving, Serving::Live { .. }) || applet.access == Access::Private {
        return Vec::new();
    }
    let mut origins = match applet.embedding.enabled && settings.embedding {
        true => applet.embedding.origins.clone(),
        false => Vec::new(),
    };
    if custom_domain {
        if let Some(portal) = settings.portal_origin.as_ref() {
            origins.retain(|origin| origin != portal);
        }
    } else if let Some(portal) = settings.portal_origin.as_ref()
        && !origins.contains(portal)
    {
        origins.push(portal.clone());
    }
    origins
}

#[derive(Clone, Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct FileQuery {
    /// The request path; a folder serves its `index.html`.
    pub path: String,
}

/// Reads one pinned object version of the held bucket as the node.
async fn read_pinned(
    state: &ServerState,
    applet: &Applet,
    (bucket, key, version_id): (&str, &str, &str),
) -> ServerResult<aruna_ops_data::s3::object::get::GetObjectResult> {
    let version_id = Ulid::from_string(version_id).map_err(|_| ServerError::NotFound)?;
    let read = GetObjectOperation::new(GetObjectInput {
        bucket: bucket.to_string(),
        key: key.to_string(),
        version_id: Some(version_id),
        range: None,
        group_id: applet.group_id,
        user_identity: applet.created_by,
        realm_id: state.get_realm_id(),
        node_id: state.get_node_id(),
    });
    drive(read, &state.get_ctx())
        .await
        .map_err(|error| ServerError::ServiceUnavailableReason(error.to_string()))
}

/// The bytes of a small pinned object, at most `max` of them.
pub(super) async fn read_bytes(
    state: &ServerState,
    applet: &Applet,
    pinned: &PinnedObject,
    max: usize,
) -> ServerResult<Vec<u8>> {
    let object = (
        pinned.bucket.as_str(),
        pinned.key.as_str(),
        pinned.version_id.as_str(),
    );
    let mut blob = read_pinned(state, applet, object).await?.blob;
    let mut bytes = Vec::new();
    while let Some(chunk) = blob.next().await {
        let chunk =
            chunk.map_err(|error| ServerError::ServiceUnavailableReason(error.to_string()))?;
        bytes.extend_from_slice(&chunk);
        if bytes.len() > max {
            return Err(ServerError::InternalError("the object is too large".into()));
        }
    }
    Ok(bytes)
}

pub(super) async fn read_manifest(
    state: &ServerState,
    applet: &Applet,
    pinned: &PinnedObject,
) -> ServerResult<VersionManifest> {
    let bytes = read_bytes(state, applet, pinned, MAX_MANIFEST).await?;
    VersionManifest::from_bytes(&bytes).map_err(|error| ServerError::InternalError(error.into()))
}

#[utoipa::path(
    get,
    path = "/edge/v1/applets/{applet_id}/versions/{version}/file",
    tag = "applets",
    summary = "Read a pinned file of a version",
    description = r#"Streams one file of an applet version exactly as it was pinned when the version was made.

**Authentication**: the configured edge key in `X-Aruna-Edge-Key`, plus the visitor's sealed
token in `X-Aruna-Visitor` where the version needs a visitor.

**Behavior**
- The live version of a public applet needs no visitor. A group members applet needs a visitor
  who may read the group's data; a private applet and every private version need the applet's
  creator or an approver.
- `ETag` is the file's BLAKE3 digest, so the edge can cache it for good. An `If-None-Match`
  that names it answers 304 without reading the file."#,
    params(
        ("applet_id" = String, Path, description = "Applet id; an unparseable id is 404"),
        ("version" = u32, Path, description = "Version number"),
        FileQuery
    ),
    responses(
        (status = 200, description = "The file bytes with their content type", content_type = "application/octet-stream", body = Vec<u8>),
        (status = 304, description = "The edge holds this file already"),
        (status = 401, description = "No valid edge key", body = ErrorResponse),
        (status = 403, description = "The visitor may not see this version", body = ErrorResponse),
        (status = 404, description = "No such applet, version or file", body = ErrorResponse),
        (status = 503, description = "Applets are switched off, or this node hosts none", body = ErrorResponse)
    )
)]
pub async fn version_file(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Path((id, version)): Path<(String, u32)>,
    Query(query): Query<FileQuery>,
) -> ServerResult<Response> {
    edge_auth(&state, &headers)?;
    effective_hosting(&state).await?;
    let id = applet_id(&id)?;
    let load = drive(LoadAppletOperation::new(id), &state.get_ctx()).await;
    let applet = load.map_err(applet_error)?.ok_or(ServerError::NotFound)?;
    let serving = super::readable(&state, &applet).await?;
    let entry = applet
        .version(version)
        .ok_or(ServerError::NotFound)?
        .clone();
    let visitor = visitor(&state, &headers, id).await;
    let live = matches!(serving, Serving::Live { version: live } if live == version)
        && entry.state == VersionState::Approved;
    let allowed = match (live, applet.access) {
        (_, _) if entry.state == VersionState::TakenDown => false,
        (true, Access::Public) => true,
        (true, Access::GroupMembers) => match &visitor {
            Some(visitor) => {
                let check = AppletAccessOperation::new(visitor, id, Need::Read);
                drive(check, &state.get_ctx()).await.is_ok()
            }
            None => false,
        },
        _ => previewer(&state, &applet, visitor.as_ref()).await,
    };
    if !allowed {
        return Err(ServerError::Forbidden);
    }
    let manifest = read_manifest(&state, &applet, &entry.manifest).await?;
    let file = manifest.resolve(&query.path).ok_or(ServerError::NotFound)?;
    let pinned = file.pinned();
    let typed = (file.content_type.as_str(), Some(file.size_bytes));
    serve_pinned(&state, (&applet, &headers), &pinned, typed).await
}

/// The visitor's address as the edge names it; the edge key vouches for the header.
fn visitor_ip(headers: &HeaderMap) -> Option<IpAddr> {
    let named = headers.get("x-forwarded-for")?.to_str().ok()?;
    named.split(',').next()?.trim().parse().ok()
}

/// Whether the edge already holds the object tagged `blake3`, per its `If-None-Match`.
fn held_by_edge(headers: &HeaderMap, blake3: &str) -> bool {
    let tag = format!("\"{blake3}\"");
    (headers.get(header::IF_NONE_MATCH))
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            (value.split(',').map(str::trim))
                .any(|held| held.trim_start_matches("W/") == tag || held == "*")
        })
}

/// Streams one pinned object with its digest as `ETag`, or answers 304 without reading it
/// when the edge already holds that digest.
pub(super) async fn serve_pinned(
    state: &ServerState,
    (applet, request): (&Applet, &HeaderMap),
    pinned: &PinnedObject,
    (content_type, size): (&str, Option<u64>),
) -> ServerResult<Response> {
    let tag = header::HeaderValue::from_str(&format!("\"{}\"", pinned.blake3))
        .map_err(|error| ServerError::InternalError(error.to_string().into()))?;
    if held_by_edge(request, &pinned.blake3) {
        let mut response = Response::new(axum::body::Body::empty());
        *response.status_mut() = StatusCode::NOT_MODIFIED;
        response.headers_mut().insert(header::ETAG, tag);
        return Ok(response);
    }
    let object = (
        pinned.bucket.as_str(),
        pinned.key.as_str(),
        pinned.version_id.as_str(),
    );
    let read = read_pinned(state, applet, object).await?;
    let visitor = visitor_ip(request).map_or(LocalKey::User(applet.created_by), LocalKey::Ip);
    let permit = crate::download::admit(state, visitor)
        .map_err(|_| ServerError::ServiceUnavailableReason("too many downloads".to_string()))?;
    let mut response = Response::new(crate::download::body(read.blob, permit));
    let headers = response.headers_mut();
    if let Ok(typed) = header::HeaderValue::from_str(content_type) {
        headers.insert(header::CONTENT_TYPE, typed);
    }
    headers.insert(header::ETAG, tag);
    if let Some(size) = size {
        headers.insert(header::CONTENT_LENGTH, size.into());
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::super::tests::EDGE_SECRET_SHA256;
    use super::*;
    use crate::routes::storage::writes::{WriteObjectInput, store_text};
    use crate::tests::distributed::{BUCKET, node_state, write};
    use aruna_core::applet::manifest::ManifestFile;
    use aruna_core::applet::record::{Embedding, Grants, Lifecycle, VersionRef, applet_key};
    use aruna_core::applet::settings::AppletSettings;
    use aruna_core::keyspaces::APPLETS_KEYSPACE;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;

    fn sample(access: Access) -> Applet {
        let realm = RealmId([1; 32]);
        let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
        Applet {
            applet_id: Ulid::nil(),
            group_id: Ulid::nil(),
            name: "Bakta".into(),
            slug: "bakta".into(),
            host: "bakta.apps.example.net".into(),
            repository: None,
            host_node: node,
            lifecycle: Lifecycle::Live,
            access,
            live: Some(1),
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
            created_by: UserId::nil(realm),
            created_at_ms: 0,
            revision: 1,
            automations: Vec::new(),
        }
    }

    fn settings(portal: Option<&str>, embedding: bool) -> HostingSettings {
        HostingSettings {
            applet_domain: "apps.example.net".into(),
            edge_key_sha256: [1; 32],
            custom_domains: true,
            guests: false,
            embedding,
            max_origins: 8,
            portal_origin: portal.map(str::to_string),
            protected_hosts: Vec::new(),
        }
    }

    #[test]
    fn portal_frames_live() {
        let portal = "https://portal.example.org";
        let live = Serving::Live { version: 1 };
        let with_portal = settings(Some(portal), false);
        for access in [Access::Public, Access::GroupMembers] {
            let applet = sample(access);
            assert_eq!(
                frame_ancestors(&applet, &with_portal, live, false),
                vec![portal]
            );
            assert!(frame_ancestors(&applet, &with_portal, live, true).is_empty());
        }
        let private = sample(Access::Private);
        assert!(frame_ancestors(&private, &with_portal, live, false).is_empty());
        let public = sample(Access::Public);
        for blocked in [
            Serving::Preview { version: 1 },
            Serving::Paused,
            Serving::FeaturePaused,
            Serving::Gone,
        ] {
            assert!(frame_ancestors(&public, &with_portal, blocked, false).is_empty());
        }
        let none = settings(None, false);
        assert!(frame_ancestors(&public, &none, live, false).is_empty());

        let mut embedded = sample(Access::Public);
        embedded.embedding = Embedding {
            enabled: true,
            origins: vec!["https://lab.example.org".into(), portal.into()],
        };
        let both = settings(Some(portal), true);
        assert_eq!(
            frame_ancestors(&embedded, &both, live, false),
            vec!["https://lab.example.org", portal]
        );
        assert_eq!(
            frame_ancestors(&embedded, &both, live, true),
            vec!["https://lab.example.org"]
        );
    }

    // A page loads while the applet's creator has no download slot left; one visitor address
    // still gets only its own slots.
    #[tokio::test]
    async fn visitor_slots_counted() {
        use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
        use aruna_core::structs::identity::auth::Actor;
        use aruna_core::structs::identity::features::{Feature, FeatureMode};

        let node = node_state().await;
        let mut hosting = settings(None, false);
        hosting.edge_key_sha256 = EDGE_SECRET_SHA256;
        let state = Arc::new((*node.state).clone().with_applets(AppletSettings {
            hosting: Some(hosting),
            building: None,
        }));
        let actor = Actor {
            node_id: state.get_node_id(),
            user_id: node.owner.user_id,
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
        write(
            &state,
            REALM_CONFIG_KEYSPACE,
            state.get_realm_id().as_bytes().to_vec(),
            config.to_bytes(&actor).unwrap(),
        )
        .await;
        let info = crate::lookup::bucket_info(&state, BUCKET).await.unwrap();
        let store = |key: &str, text: String| {
            let input = WriteObjectInput {
                node_id: None,
                bucket: BUCKET.into(),
                key: key.into(),
                text,
                content_type: None,
            };
            let (state, owner, info) = (&state, &node.owner, &info);
            async move {
                let stored = store_text(state, owner, info, input, Default::default());
                stored.await.unwrap()
            }
        };
        let script = store("app.js", "run()".into()).await;
        let mut applet = sample(Access::Public);
        applet.host_node = state.get_node_id();
        applet.created_by = node.owner.user_id;
        let manifest = VersionManifest {
            applet_id: applet.applet_id,
            version: 1,
            commit: None,
            lockfile_blake3: None,
            packages: Vec::new(),
            files: vec![ManifestFile {
                path: "app.js".into(),
                node: applet.host_node,
                bucket: script.bucket,
                key: script.key,
                version_id: script.version_id,
                blake3: "00".into(),
                content_type: "text/javascript".into(),
                size_bytes: script.size,
            }],
            source_map: None,
        };
        let manifest = store("manifest.json", serde_json::to_string(&manifest).unwrap()).await;
        applet.versions.push(VersionRef {
            version: 1,
            commit: None,
            manifest: PinnedObject {
                node: applet.host_node,
                bucket: manifest.bucket,
                key: manifest.key,
                version_id: manifest.version_id,
                blake3: "00".into(),
            },
            state: VersionState::Approved,
            created_by: applet.created_by,
            created_at_ms: 0,
            approved_by: Some(applet.created_by),
        });
        let (key, row) = (applet_key(applet.applet_id), applet.to_bytes().unwrap());
        write(&state, APPLETS_KEYSPACE, key.to_vec(), row).await;

        let hold = |key| {
            let limits = state.rate_limits();
            std::iter::from_fn(move || limits.try_acquire_local(key)).collect::<Vec<_>>()
        };
        let read = |visitor: &str| {
            let mut headers = HeaderMap::new();
            headers.insert("x-aruna-edge-key", "edge-secret".parse().unwrap());
            headers.insert("x-forwarded-for", visitor.parse().unwrap());
            let path = Path((applet.applet_id.to_string(), 1));
            let query = Query(FileQuery {
                path: "/app.js".into(),
            });
            version_file(State(state.clone()), headers, path, query)
        };
        let creator = hold(LocalKey::User(applet.created_by));
        let busy = hold(LocalKey::Ip("203.0.113.8".parse().unwrap()));
        assert_eq!((creator.len(), busy.len()), (16, 16));
        let served = read("203.0.113.9").await.map(|response| response.status());
        assert!(matches!(served, Ok(StatusCode::OK)), "{served:?}");
        let refused = read("203.0.113.8").await.map(|response| response.status());
        let full = matches!(refused, Err(ServerError::ServiceUnavailableReason(_)));
        assert!(full, "{refused:?}");
    }

    #[tokio::test]
    async fn refuses_taken_down() {
        use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
        use aruna_core::structs::identity::auth::Actor;
        use aruna_core::structs::identity::features::{Feature, FeatureMode};

        let node = node_state().await;
        let mut hosting = settings(None, false);
        hosting.edge_key_sha256 = EDGE_SECRET_SHA256;
        let state = Arc::new((*node.state).clone().with_applets(AppletSettings {
            hosting: Some(hosting),
            building: None,
        }));
        let actor = Actor {
            node_id: state.get_node_id(),
            user_id: node.owner.user_id,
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
        write(
            &state,
            REALM_CONFIG_KEYSPACE,
            state.get_realm_id().as_bytes().to_vec(),
            config.to_bytes(&actor).unwrap(),
        )
        .await;
        let info = crate::lookup::bucket_info(&state, BUCKET).await.unwrap();
        let store = |key: &str, text: String| {
            let input = WriteObjectInput {
                node_id: None,
                bucket: BUCKET.into(),
                key: key.into(),
                text,
                content_type: None,
            };
            let (state, owner, info) = (&state, &node.owner, &info);
            async move {
                store_text(state, owner, info, input, Default::default())
                    .await
                    .unwrap()
            }
        };
        let script = store("app.js", "run()".into()).await;
        let mut applet = sample(Access::Public);
        applet.host_node = state.get_node_id();
        applet.created_by = node.owner.user_id;
        let manifest = VersionManifest {
            applet_id: applet.applet_id,
            version: 1,
            commit: None,
            lockfile_blake3: None,
            packages: Vec::new(),
            files: vec![ManifestFile {
                path: "app.js".into(),
                node: applet.host_node,
                bucket: script.bucket,
                key: script.key,
                version_id: script.version_id,
                blake3: "00".into(),
                content_type: "text/javascript".into(),
                size_bytes: script.size,
            }],
            source_map: None,
        };
        let manifest = store("manifest.json", serde_json::to_string(&manifest).unwrap()).await;
        applet.versions.push(VersionRef {
            version: 1,
            commit: None,
            manifest: PinnedObject {
                node: applet.host_node,
                bucket: manifest.bucket,
                key: manifest.key,
                version_id: manifest.version_id,
                blake3: "00".into(),
            },
            state: VersionState::Approved,
            created_by: applet.created_by,
            created_at_ms: 0,
            approved_by: Some(applet.created_by),
        });
        let key = applet_key(applet.applet_id).to_vec();
        write(
            &state,
            APPLETS_KEYSPACE,
            key.clone(),
            applet.to_bytes().unwrap(),
        )
        .await;

        let applet_id = applet.applet_id;
        let read = || {
            let mut headers = HeaderMap::new();
            headers.insert("x-aruna-edge-key", "edge-secret".parse().unwrap());
            let path = Path((applet_id.to_string(), 1));
            let query = Query(FileQuery {
                path: "/app.js".into(),
            });
            version_file(State(state.clone()), headers, path, query)
        };
        assert!(matches!(
            read().await.map(|r| r.status()),
            Ok(StatusCode::OK)
        ));
        applet.take_down(None).unwrap();
        write(&state, APPLETS_KEYSPACE, key, applet.to_bytes().unwrap()).await;
        let taken = read().await.map(|response| response.status());
        assert!(matches!(taken, Err(ServerError::NotFound)), "{taken:?}");
    }
}
