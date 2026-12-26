//! Dataset share links: visitors read the dataset this node holds and download the files,
//! folders and buckets it names on this node, each checked as the link's creator.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::sync::Arc;

use aruna_core::blob_paths::ResolvePathsOperation;
use aruna_core::metadata::api::{ExportMetadataResult, RoCrateExportView};
use aruna_core::structs::identity::auth::{AuthContext, Permission, SessionKind, SessionRef};
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::data::identity::ObjectLocation;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::share::{ShareLink, ShareTarget, TicketBody};
use aruna_ops_data::distribution::resolve::{
    GlobalResolution, content_resolved, resolve_content, resolve_version, resolved,
};
use aruna_ops_data::distribution::routing::bound_view;
use aruna_ops_data::metadata::api::MetadataApiError;
use aruna_ops_data::metadata::api::export::ExportOperation;
use aruna_ops_data::metadata::api::export_types::ExportMetadataRequest;
use aruna_ops_data::metadata::forward::routed::export::ensure_export_limit;
use aruna_ops_data::s3::object::head::{HeadObjectInput, HeadObjectOperation};
use aruna_ops_data::shares::dataset::{
    DatasetFile, FilePlace, MemberSet, NamedSets, dataset_files, named_sets,
};
use aruna_ops_data::shares::rules::{
    NodeScope, bucket_pattern, exact_pattern, opens_place, relative_path, visit_context,
};
use aruna_ops_data::transfer::status::read_view;
use aruna_runner::driver::{drive, drive_until};
use axum::Json;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use ulid::Ulid;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::relay::share_access;
use super::visit::{
    TicketResponse, VisitListQuery, VisitListing, authorize_object, head_version, linked_bucket,
    list_below, sign_ticket, unavailable, visit_scope, visited_link,
};
use crate::error::{ErrorResponse, JsonBody, ServerError, ServerResult};
use crate::lookup::bucket_info;
use crate::server::state::ServerState;

/// How long resolving one global version or content hash of a dataset may take.
const RESOLVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

pub fn router() -> OpenApiRouter<Arc<ServerState>> {
    OpenApiRouter::new()
        .routes(routes!(read_dataset))
        .routes(routes!(list_part))
        .routes(routes!(dataset_ticket))
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct DatasetFileView {
    pub entity_id: String,
    pub name: Option<String>,
    /// `file`, or `folder` for a folder or bucket part listed with `/shares/visit/dataset/files`.
    pub kind: String,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct DatasetView {
    pub dataset_id: String,
    /// The dataset's RO-Crate metadata as JSON-LD.
    #[schema(value_type = Object)]
    pub rocrate: serde_json::Value,
    /// The files and folders visitors can download from this node.
    pub files: Vec<DatasetFileView>,
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct PartQuery {
    /// The `entity_id` of a listed folder.
    pub part: String,
    /// A folder below the part, ending with `/`; empty for the part itself.
    pub prefix: Option<String>,
    /// The `next_cursor` of the previous page.
    pub cursor: Option<String>,
    /// Entries per page, 1 to 1000; defaults to 100.
    pub limit: Option<usize>,
}

#[derive(Clone, Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DatasetTicketRequest {
    /// The `entity_id` of a listed file or folder.
    pub entity_id: String,
    /// For a folder: the file's path below it, as its listing shows.
    pub name: Option<String>,
}

#[utoipa::path(
    get,
    path = "/shares/visit/dataset",
    tag = "shares",
    summary = "Read the dataset of an open share link",
    description = r#"Returns the shared dataset's RO-Crate metadata and the parts visitors can download here.

**Authentication**: `Authorization: Share <visit token>` of a dataset link.

**Behavior**
- Files and folder or bucket parts on this node are listed; a folder part is browsed with
  `/shares/visit/dataset/files`.
- Parts of distributed buckets this node is a member of are listed too, named by set, by
  global version, by content hash or by another member's ARN; other members serve their keys.
- Parts on other nodes, in other distributed buckets or outside Aruna stay in the metadata
  only.
- A file whose `@id` is a content hash is served with that content only, also when the path or
  version beside it holds other bytes.
- Of the dataset's own group only buckets that held a part when the link was made are listed, of
  other groups only places and content the dataset named then.
- Files the creator can no longer read, and parts in buckets this node lacks, are left out."#,
    responses(
        (status = 200, description = "The dataset and its local parts", body = DatasetView, example = json!({"dataset_id": "01JMETADATA0123456789ABCDE", "rocrate": {"@context": "https://w3id.org/ro/crate/1.2/context", "@graph": []}, "files": [{"entity_id": "https://w3id.org/aruna/data/<blake3>", "name": "table.csv", "kind": "file"}]})),
        (status = 400, description = "`not_dataset`", body = ErrorResponse),
        (status = 404, description = "`share_unavailable`", body = ErrorResponse)
    ),
    security(("share_token" = []))
)]
pub async fn read_dataset(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> ServerResult<Json<DatasetView>> {
    let (link, _) = visited_link(&state, &headers).await?;
    let (document_id, rocrate, parts) = local_parts(&state, &link, None).await?;
    let mut visible = Vec::new();
    for part in parts {
        // A part in a bucket this node does not hold is skipped, never the whole dataset.
        let readable = match part.folder {
            true => part_scope(&state, &link, &part.bucket, &part.key, None, true)
                .await
                .is_ok(),
            false => reads_object(&state, &link, &part.bucket, &part.key, part.content()).await,
        };
        if readable {
            visible.push(DatasetFileView {
                entity_id: part.file.entity_id,
                name: part.file.name,
                kind: if part.folder { "folder" } else { "file" }.to_string(),
            });
        }
    }
    Ok(Json(DatasetView {
        dataset_id: document_id.to_string(),
        rocrate,
        files: visible,
    }))
}

#[utoipa::path(
    get,
    path = "/shares/visit/dataset/files",
    tag = "shares",
    summary = "List a folder part of a shared dataset",
    description = r#"Lists one folder level below a folder or bucket part of the shared dataset.

**Authentication**: `Authorization: Share <visit token>` of a dataset link.

**Behavior**: names are relative to the part; only what the creator may still read shows."#,
    params(PartQuery),
    responses(
        (status = 200, description = "One page of the folder", body = VisitListing, example = json!({"files": [{"name": "run-1/table.csv", "size": 2048, "last_modified": "2026-10-30T08:00:00Z"}], "folders": ["run-1/plots/"], "next_cursor": null})),
        (status = 400, description = "Malformed prefix, cursor or limit, a file part, or `not_dataset`", body = ErrorResponse),
        (status = 404, description = "`share_unavailable`, or no such part here", body = ErrorResponse)
    ),
    security(("share_token" = []))
)]
pub async fn list_part(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Query(query): Query<PartQuery>,
) -> ServerResult<Json<VisitListing>> {
    let (link, visit_end) = visited_link(&state, &headers).await?;
    let part = named_part(&state, &link, &query.part).await?;
    if !part.folder {
        return Err(ServerError::BadRequestReason(
            "this part is a file; request a ticket for it".into(),
        ));
    }
    let (bucket, info, auth) =
        part_scope(&state, &link, &part.bucket, &part.key, None, true).await?;
    let list = VisitListQuery {
        prefix: query.prefix,
        cursor: query.cursor,
        limit: query.limit,
    };
    let covers = |key: &str| key.starts_with(&part.key);
    let scope = (bucket.as_str(), &info, &auth);
    let visit = (&link, visit_end);
    let listing = list_below(&state, scope, &part.key, list, visit, covers).await?;
    Ok(Json(listing))
}

#[utoipa::path(
    post,
    path = "/shares/visit/dataset/tickets",
    tag = "shares",
    summary = "Get a download URL for a dataset file",
    description = r#"Returns a single-use download URL, valid for one minute, for one dataset file here.

**Authentication**: `Authorization: Share <visit token>` of a dataset link.

**Behavior**: a file inside a folder part is named by the part's `entity_id` and its `name`."#,
    request_body(content = DatasetTicketRequest, example = json!({"entity_id": "https://w3id.org/aruna/data/<blake3>"})),
    responses(
        (status = 200, description = "The download URL path", body = TicketResponse, example = json!({"path": "/api/v1/shares/download?ticket=<single-use-ticket>", "expires_at": "2026-10-31T10:01:00Z"})),
        (status = 400, description = "Malformed body, malformed name, or `not_dataset`", body = ErrorResponse),
        (status = 404, description = "`share_unavailable`, or the dataset names no such file here", body = ErrorResponse)
    ),
    security(("share_token" = []))
)]
pub async fn dataset_ticket(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    JsonBody(request): JsonBody<DatasetTicketRequest>,
) -> ServerResult<Json<TicketResponse>> {
    let (link, visit_end) = visited_link(&state, &headers).await?;
    let part = named_part(&state, &link, &request.entity_id).await?;
    let key = match (part.folder, request.name.as_deref()) {
        (true, Some(name)) => {
            relative_path(name)
                .map_err(|error| ServerError::BadRequestReason(error.to_string()))?;
            format!("{}{name}", part.key)
        }
        (false, None) => part.key.clone(),
        _ => {
            return Err(ServerError::BadRequestReason(
                "name a file below a folder part, and only there".into(),
            ));
        }
    };
    let (bucket, info, auth) =
        object_scope(&state, &link, &part.bucket, &key, part.content()).await?;
    let permission = (Permission::READ, "share.read");
    authorize_object(&state, &auth, (&bucket, &info), &key, permission).await?;
    let version = match part.version_id {
        Some(version) => Some(version),
        None => {
            let user = share_access(&state, &link, (&auth, &info), visit_end);
            head_version(&state, (&bucket, &info), &key, &user).await?
        }
    };
    Ok(Json(sign_ticket(
        (&link, visit_end),
        (&bucket, &key),
        (version, Some(request.entity_id)),
    )?))
}

/// The group, target and permission path of a new dataset link; this node must hold it.
pub(crate) async fn resolve_dataset(
    state: &ServerState,
    auth: &AuthContext,
    dataset_id: &str,
) -> ServerResult<(Ulid, ShareTarget, String)> {
    let document_id = Ulid::from_string(dataset_id)
        .map_err(|_| ServerError::BadRequestReason("dataset_id is not a dataset id".into()))?;
    let (record, _) = export_here(state, auth.clone(), document_id)
        .await
        .map_err(export_error)?;
    let target = ShareTarget::Dataset {
        document_id,
        places: None,
        contents: Vec::new(),
    };
    Ok((record.group_id, target, record.permission_path))
}

/// Notes on a new dataset link the buckets of its group that hold parts, and where the dataset
/// names data in buckets of other groups.
pub(crate) async fn note_places(state: &ServerState, link: &mut ShareLink) -> ServerResult<()> {
    let ShareTarget::Dataset { document_id, .. } = link.target else {
        return Ok(());
    };
    // The dataset itself says that the buckets of its own group are noted, too.
    let dataset = ShareTarget::Dataset {
        document_id,
        places: None,
        contents: Vec::new(),
    };
    let (mut noted, mut contents, mut own) = (vec![dataset], Vec::new(), BTreeSet::new());
    for part in local_parts(state, link, None).await?.2 {
        let (bucket, key) = (part.bucket, part.key);
        if let Ok(info) = bucket_info(state, &bucket).await {
            let mine = info.group_id == link.group_id;
            // The key of a copy that the hash or version led to is no place the dataset names.
            if let FilePlace::Hash(hash, path, version) = &part.file.place {
                contents.push(*hash);
                let named = |path: &ObjectLocation| path.bucket == bucket && path.key == key;
                // Saving turns the path of a file in a distributed bucket into its version.
                let moved = version.is_some() && *version == part.version_id;
                let moved = mine && info.distribution.is_some() && moved;
                if !moved && !path.as_ref().is_some_and(named) {
                    continue;
                }
            }
            if mine {
                own.insert(bucket);
                continue;
            }
            noted.push(match part.folder {
                true => ShareTarget::Folder {
                    bucket,
                    prefix: key,
                },
                false => ShareTarget::Object { bucket, key },
            });
        }
    }
    noted.extend((own.into_iter()).map(|bucket| ShareTarget::Bucket { bucket }));
    link.target = ShareTarget::Dataset {
        document_id,
        places: Some(noted),
        contents,
    };
    Ok(())
}

/// Checks that a ticket names an object the link still covers, and returns its scope.
pub(crate) async fn ticket_scope(
    state: &ServerState,
    link: &ShareLink,
    ticket: &TicketBody,
) -> ServerResult<(String, BucketInfo, AuthContext)> {
    if !matches!(link.target, ShareTarget::Dataset { .. }) {
        let (bucket, info, auth) = visit_scope(state, link).await?;
        let covered = link.target.covers(&bucket, &ticket.key) && bucket == ticket.bucket;
        return match covered {
            true => Ok((bucket, info, auth)),
            false => Err(unavailable()),
        };
    }
    let entity_id = ticket.entity_id.as_deref().ok_or_else(unavailable)?;
    let part = named_part(state, link, entity_id)
        .await
        .map_err(|_| unavailable())?;
    match part.covers(&ticket.bucket, &ticket.key, ticket.version_id) {
        true => object_scope(state, link, &ticket.bucket, &ticket.key, part.content()).await,
        false => Err(unavailable()),
    }
}

/// A local part of the dataset: one object, or every key below a prefix.
struct LocalPart {
    file: DatasetFile,
    bucket: String,
    key: String,
    version_id: Option<Ulid>,
    folder: bool,
}

impl LocalPart {
    /// The content hash the dataset names this file by.
    fn content(&self) -> Option<[u8; 32]> {
        match self.file.place {
            FilePlace::Hash(hash, ..) => Some(hash),
            _ => None,
        }
    }

    fn covers(&self, bucket: &str, key: &str, version_id: Option<Ulid>) -> bool {
        self.bucket == bucket
            && match self.folder {
                true => key.starts_with(&self.key),
                false => {
                    self.key == key && (self.version_id.is_none() || self.version_id == version_id)
                }
            }
    }
}

/// The dataset's crate and its parts on this node, as the creator may read them now; with
/// `only`, the parts of that entity id, so a ticket does not look up every file.
async fn local_parts(
    state: &ServerState,
    link: &ShareLink,
    only: Option<&str>,
) -> ServerResult<(Ulid, serde_json::Value, Vec<LocalPart>)> {
    let ShareTarget::Dataset { document_id, .. } = link.target else {
        return Err(ServerError::Refused(
            StatusCode::BAD_REQUEST,
            "not_dataset",
            "this link does not share a dataset".to_string(),
        ));
    };
    let (record, jsonld) = export_here(state, dataset_reader(link, state), document_id)
        .await
        .map_err(|_| unavailable())?;
    let rocrate: serde_json::Value =
        serde_json::from_str(&jsonld).map_err(|error| ServerError::InternalError(error.into()))?;
    let (realm, node) = (state.get_realm_id(), state.get_node_id());
    let named = named_sets(&rocrate, &record.graph_iri, realm);
    let sets = member_sets(state, named).await;
    let mut parts = Vec::new();
    let files = dataset_files(&rocrate, &record.graph_iri, (realm, node), &sets);
    let asked = |file: &DatasetFile| only.is_none_or(|entity_id| file.entity_id == entity_id);
    for file in files.into_iter().filter(asked) {
        let (bucket, key, version_id, folder) = match &file.place {
            FilePlace::Object {
                bucket,
                key,
                version_id,
            } => (bucket.clone(), key.clone(), *version_id, false),
            FilePlace::Prefix { bucket, prefix } => (bucket.clone(), prefix.clone(), None, true),
            FilePlace::Hash(hash, path, version) => {
                let held = held_content(state, link, *hash, (path.as_ref(), *version)).await;
                let Some((bucket, key, version_id)) = held else {
                    continue;
                };
                (bucket, key, Some(version_id), false)
            }
            FilePlace::Version(version_id) => {
                let deadline = Instant::now() + RESOLVE_TIMEOUT;
                let resolved = resolved(
                    drive_until(
                        resolve_version(
                            state.get_ctx().node_and_realm(),
                            *version_id,
                            RESOLVE_TIMEOUT,
                        ),
                        &state.get_ctx(),
                        deadline,
                    )
                    .await,
                );
                let GlobalResolution::Found(found) = resolved else {
                    continue;
                };
                if !bound_here(state, found.set_id, &found.bucket).await {
                    continue;
                }
                (found.bucket, found.key, Some(found.version_id), false)
            }
        };
        parts.push(LocalPart {
            file,
            bucket,
            key,
            version_id,
            folder,
        });
    }
    Ok((document_id, rocrate, parts))
}

async fn export_here(
    state: &ServerState,
    auth: AuthContext,
    document_id: Ulid,
) -> Result<(MetadataRegistryRecord, String), MetadataApiError> {
    let request = ExportMetadataRequest {
        document_id,
        auth: Some(auth),
        view: RoCrateExportView::Full,
        limit: None,
        offset: None,
        after: None,
    };
    let metadata_bytes = state.rocrate_limits().metadata_bytes;
    let context = state.get_ctx();
    let export = drive(
        ExportOperation::new(state.get_realm_id(), request),
        &context,
    )
    .await?;
    ensure_export_limit(&export, metadata_bytes)?;
    match export {
        ExportMetadataResult::Full { record, jsonld } => Ok((record, jsonld)),
        _ => Err(MetadataApiError::ServiceUnavailable),
    }
}

/// The creator acting for a dataset visit; the document id itself confines the read.
fn dataset_reader(link: &ShareLink, state: &ServerState) -> AuthContext {
    AuthContext {
        user_id: link.created_by,
        realm_id: state.get_realm_id(),
        path_restrictions: None,
        session: Some(SessionRef {
            sid: link.id.to_string(),
            kind: SessionKind::Share,
            name: None,
            via: None,
        }),
    }
}

/// The member sets among the buckets and sets a dataset names: distributed buckets this node is
/// a bound member of. A bucket or set this node cannot read is left out.
async fn member_sets(state: &ServerState, named: NamedSets) -> Vec<MemberSet> {
    let context = state.get_ctx();
    let mut buckets = named.buckets;
    for set_id in named.sets {
        if let Ok(Some(view)) = drive(read_view(set_id), &context).await {
            buckets.insert(view.snapshot().config.bucket.clone());
        }
    }
    let mut sets = Vec::new();
    for bucket in buckets {
        let Ok(info) = bucket_info(state, &bucket).await else {
            continue;
        };
        let Some(binding) = info.distribution.as_ref() else {
            continue;
        };
        if let Ok(view) = drive(bound_view(binding), &context).await {
            let members = &view.snapshot().config.members;
            sets.push(MemberSet {
                set_id: binding.set_id,
                bucket,
                nodes: members.iter().map(|member| member.node_id).collect(),
            });
        }
    }
    sets
}

/// A copy of `hash` that the link's creator may read: the current version at `path` when it holds
/// that content, else one on this node or in a set it is a member of, `version` before others.
async fn held_content(
    state: &ServerState,
    link: &ShareLink,
    hash: [u8; 32],
    (path, version): (Option<&ObjectLocation>, Option<Ulid>),
) -> Option<(String, String, Ulid)> {
    let context = state.get_ctx();
    if let Some(ObjectLocation { bucket, key }) = path {
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: bucket.clone(),
            key: key.clone(),
            version_id: None,
        });
        if let Ok(head) = drive(head, &context).await
            && let (Some(version_id), Some(found)) = (head.version_id, head.location)
            && found.get_blake3() == Some(hash.as_slice())
            && reads_object(state, link, bucket, key, Some(hash)).await
        {
            return Some((bucket.clone(), key.clone(), version_id));
        }
    }
    let mut copies = drive(ResolvePathsOperation::new(hash), &context)
        .await
        .unwrap_or_default();
    // The named version, then an older one at the path come first: the download keeps its name.
    copies.sort_by_key(|copy| {
        let at = |path: &ObjectLocation| path.bucket == copy.bucket && path.key == copy.key;
        (Some(copy.version_id) != version, !path.is_some_and(at))
    });
    // The named version leads to its set, though other sets are many or out of reach. No other
    // copy goes before it.
    let near = match version {
        Some(_) => member_content(state, link, hash, version).await,
        None => None,
    };
    if near.as_ref().is_some_and(|found| Some(found.2) == version) {
        return near;
    }
    for copy in copies {
        let here = copy.realm_id == state.get_realm_id() && copy.node_id == state.get_node_id();
        if here && reads_object(state, link, &copy.bucket, &copy.key, Some(hash)).await {
            return Some((copy.bucket, copy.key, copy.version_id));
        }
    }
    match near {
        Some(found) => Some(found),
        None => member_content(state, link, hash, None).await,
    }
}

/// The first version of `hash` in a set this node is a bound member of that the link's
/// creator may read, by the sets' content indexes; `near` first, and then only in its sets.
async fn member_content(
    state: &ServerState,
    link: &ShareLink,
    hash: [u8; 32],
    near: Option<Ulid>,
) -> Option<(String, String, Ulid)> {
    let deadline = Instant::now() + RESOLVE_TIMEOUT;
    let mut found = content_resolved(
        drive_until(
            resolve_content(state.get_ctx().node_and_realm(), hash, RESOLVE_TIMEOUT).near(near),
            &state.get_ctx(),
            deadline,
        )
        .await,
    );
    (found.versions).sort_by_key(|found| Some(found.version_id) != near);
    for found in found.versions {
        let (bucket, key) = (found.bucket.as_str(), found.key.as_str());
        if bound_here(state, found.set_id, bucket).await
            && reads_object(state, link, bucket, key, Some(hash)).await
        {
            return Some((found.bucket, found.key, found.version_id));
        }
    }
    None
}

/// Whether this node's bucket `bucket` is the admitted member of `set_id`.
async fn bound_here(state: &ServerState, set_id: Ulid, bucket: &str) -> bool {
    let Ok(info) = bucket_info(state, bucket).await else {
        return false;
    };
    let binding = info.distribution.as_ref();
    match binding.filter(|binding| binding.set_id == set_id) {
        Some(binding) => drive(bound_view(binding), &state.get_ctx()).await.is_ok(),
        None => false,
    }
}

/// Whether the link's creator may read `key` of `bucket` for this visit now.
async fn reads_object(
    state: &ServerState,
    link: &ShareLink,
    bucket: &str,
    key: &str,
    content: Option<[u8; 32]>,
) -> bool {
    let Ok((bucket, info, auth)) = object_scope(state, link, bucket, key, content).await else {
        return false;
    };
    let permission = (Permission::READ, "share.read");
    authorize_object(state, &auth, (&bucket, &info), key, permission)
        .await
        .is_ok()
}

/// The scope of one object of a part: the creator narrowed to exactly that object.
async fn object_scope(
    state: &ServerState,
    link: &ShareLink,
    bucket: &str,
    key: &str,
    content: Option<[u8; 32]>,
) -> ServerResult<(String, BucketInfo, AuthContext)> {
    part_scope(state, link, bucket, key, content, false).await
}

/// The bucket of one part, a file of `content` if given, and the creator narrowed to `key` in it,
/// or to every key below a `folder`, on every member of a distributed one.
async fn part_scope(
    state: &ServerState,
    link: &ShareLink,
    bucket: &str,
    key: &str,
    content: Option<[u8; 32]>,
    folder: bool,
) -> ServerResult<(String, BucketInfo, AuthContext)> {
    let (info, known) = linked_bucket(state, link, bucket).await?;
    let scope = (info.group_id, known);
    if !opens_place(link, scope, (bucket, key), content, folder) {
        return Err(unavailable());
    }
    let nodes = NodeScope::of(&info, state.get_node_id());
    let base = bucket_pattern(state.get_realm_id(), info.group_id, nodes, bucket);
    let below = if folder { "**" } else { "" };
    let pattern = format!("{base}/{}{below}", exact_pattern(key));
    let auth = visit_context(link, state.get_realm_id(), pattern);
    Ok((bucket.to_string(), info, auth))
}

/// The local part a visitor names by entity id.
async fn named_part(
    state: &ServerState,
    link: &ShareLink,
    entity_id: &str,
) -> ServerResult<LocalPart> {
    let (_, _, parts) = local_parts(state, link, Some(entity_id)).await?;
    parts.into_iter().next().ok_or(ServerError::NotFound)
}

fn export_error(error: MetadataApiError) -> ServerError {
    match error {
        MetadataApiError::NotFound => ServerError::Refused(
            StatusCode::NOT_FOUND,
            "dataset_not_here",
            "this node holds no readable copy of the dataset".to_string(),
        ),
        MetadataApiError::Forbidden | MetadataApiError::Unauthorized => ServerError::Forbidden,
        error => ServerError::ServiceUnavailableReason(error.to_string()),
    }
}
