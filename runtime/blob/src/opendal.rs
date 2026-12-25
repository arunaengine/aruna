//! Builds opendal operators for backends and staging sources, and reads or lists a source.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::egress::EgressGuard;
use crate::folder_sync::FolderSync;
use crate::local_fs::LocalFsBuilder;
use crate::walk::{Child, Step, Walk, walk_after, walk_page};
use aruna_core::egress::EgressError;
use aruna_core::errors::{BlobError, StagingSourceError};
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::source_access::{
    ListCursor, ListRequest, ResolvedSourceAccess, SourceEntry, SourceEntryKind, SourceMetadata,
};
use aruna_core::structs::execution::source_connector::SourceConnectorKind;
use aruna_core::structs::storage::blob::Backend;
use aruna_core::structs::storage::group_backend::GroupBackendKind;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use opendal::layers::{DefaultLoggingInterceptor, LoggingInterceptor, LoggingLayer, RetryLayer};
use opendal::raw::{Operation, ServiceInfo};
use opendal::{Builder, EntryMode, OperationContext, Operator, services};
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::timeout;

pub(crate) async fn abort_partial_writer(
    writer: &mut opendal::Writer,
    timeout_duration: Duration,
) -> Result<(), BlobError> {
    abort_writer(writer, timeout_duration, UnsupportedAbort::Uncertain).await
}

/// How an abort reports a backend that does not support aborting partial writes.
pub(crate) enum UnsupportedAbort {
    /// Report a delete error: the partial object may still exist.
    Uncertain,
    /// Report `CleanupUnsupported`, so the caller deletes the final path.
    DeletePath,
}

pub(crate) async fn abort_writer(
    writer: &mut opendal::Writer,
    timeout_duration: Duration,
    unsupported: UnsupportedAbort,
) -> Result<(), BlobError> {
    match timeout(timeout_duration, writer.abort()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => {
            if matches!(unsupported, UnsupportedAbort::Uncertain) {
                tracing::warn!(error = %error, "failed to abort partial blob writer");
            } else if error.kind() == opendal::ErrorKind::Unsupported {
                return Err(BlobError::CleanupUnsupported);
            }
            Err(BlobError::DeleteError(format!(
                "partial blob cleanup is uncertain: {error}"
            )))
        }
        Err(_) => Err(BlobError::DeleteError(
            "partial blob cleanup is uncertain: timed out aborting partial blob writer".to_string(),
        )),
    }
}

/// Tenant backends always build through the guarded client; operator backends
/// are node-local topology and keep the direct one.
pub(crate) fn init_operator(
    backend_type: Backend,
    config: HashMap<String, String>,
    guard: &EgressGuard,
) -> Result<Operator, BlobError> {
    match backend_type {
        Backend::S3 => {
            let context = Some(guard.direct_context());
            build_service::<services::S3>(s3_operator_config(config), context)
                .map_err(blob_creation_error)
        }
        // The service syncs written files but not their folders; the layer adds that.
        Backend::FileSystem => build_service::<services::Fs>(config, None)
            .map(|operator| operator.layer(FolderSync))
            .map_err(blob_creation_error),
        Backend::Group(kind) => {
            build_group_service(kind, config, guard).map_err(blob_creation_error)
        }
    }
}

/// Every tenant build pins the provider's ambient-credential switches where the
/// service exposes them; the others rely on the mandatory static credential.
pub(crate) fn build_group_service(
    kind: GroupBackendKind,
    config: HashMap<String, String>,
    guard: &EgressGuard,
) -> Result<Operator, String> {
    let layer = Some(guard.context());
    match kind {
        GroupBackendKind::S3 => build_service::<services::S3>(s3_operator_config(config), layer),
        GroupBackendKind::Gcs => build_service::<services::Gcs>(gcs_operator_config(config), layer),
        GroupBackendKind::Azblob => build_service::<services::Azblob>(config, layer),
        GroupBackendKind::Azdls => build_service::<services::Azdls>(config, layer),
        GroupBackendKind::B2 => build_service::<services::B2>(config, layer),
        GroupBackendKind::Fs => build_service::<LocalFsBuilder>(folder_config(config), None),
    }
}

/// A folder storage serves its folder, the operator's `root`, below the import root's `path`.
fn folder_config(mut config: HashMap<String, String>) -> HashMap<String, String> {
    let folder = config.remove("root").unwrap_or_default();
    let path = config.remove("path").unwrap_or_default();
    let writable = config
        .remove("writable")
        .unwrap_or_else(|| false.to_string());
    HashMap::from([
        ("root".to_string(), path),
        ("folder".to_string(), folder),
        ("writable".to_string(), writable),
    ])
}

/// Resolves the root path, served subfolder and writability for a local filesystem backend,
/// matching the operator config built by [`BackendRegistry::operator_for`].
pub(crate) fn local_folder_target(
    config: &aruna_core::structs::storage::blob::BackendConfig,
    location_root: &str,
) -> Option<(String, String, bool)> {
    match config.backend_type {
        Backend::Group(GroupBackendKind::Fs) => {
            let mut merged = config.service_config.clone();
            merged.insert("root".to_string(), location_root.to_string());
            let mapped = folder_config(merged);
            Some((
                mapped.get("root").cloned().unwrap_or_default(),
                mapped.get("folder").cloned().unwrap_or_default(),
                mapped.get("writable").is_some_and(|value| value == "true"),
            ))
        }
        Backend::FileSystem => {
            let root = if !location_root.is_empty() {
                location_root.to_string()
            } else {
                config
                    .service_config
                    .get("root")
                    .cloned()
                    .unwrap_or_else(|| config.root.clone())
            };
            Some((root, String::new(), true))
        }
        _ => None,
    }
}

// gcs is the only tenant kind with explicit kill-switches; both are forced so
// neither the node's gcloud config nor its VM metadata identity can be used.
fn gcs_operator_config(mut config: HashMap<String, String>) -> HashMap<String, String> {
    config.insert("disable_config_load".to_string(), "true".to_string());
    config.insert("disable_vm_metadata".to_string(), "true".to_string());
    config
}

pub(crate) async fn check_staging_source(
    guard: &EgressGuard,
    access: &ResolvedSourceAccess,
) -> Result<(), StagingSourceError> {
    if crate::fs_source::is_local_access(access) {
        return crate::fs_source::check_local(access).await;
    }
    let (operator, ..) = build_source_operator(guard, access).await?;
    let ResolvedSourceAccess::OpenDal { kind, .. } = access;
    check_operator(&operator, *kind).await
}

async fn check_operator(
    operator: &Operator,
    kind: SourceConnectorKind,
) -> Result<(), StagingSourceError> {
    let result = if kind == SourceConnectorKind::Http {
        match operator.stat("__aruna_connector_check__").await {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == opendal::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    } else {
        operator.check().await
    };
    result.map_err(|error| StagingSourceError::CheckError(error.to_string()))
}

pub(crate) async fn head_staging_source(
    guard: &EgressGuard,
    access: &ResolvedSourceAccess,
) -> Result<SourceMetadata, StagingSourceError> {
    if crate::fs_source::is_local_access(access) {
        return crate::fs_source::head_local(access).await;
    }
    if is_invenio(access) {
        return crate::invenio::head_reference(guard, access).await;
    }
    let (operator, path, version) = build_source_operator(guard, access).await?;
    let metadata = match version {
        Some(version) => operator.stat_with(path).version(version).await,
        None => operator.stat(path).await,
    }
    .map_err(|error| map_source_error(error, true))?;

    Ok(SourceMetadata {
        content_length: metadata.content_length(),
        content_type: metadata.content_type().map(ToOwned::to_owned),
        etag: metadata.etag().map(ToOwned::to_owned),
        last_modified: metadata.last_modified().map(Into::into),
        source_version: metadata.version().map(ToOwned::to_owned),
        digests: Default::default(),
    })
}

pub(crate) async fn read_staging_source(
    guard: &EgressGuard,
    access: &ResolvedSourceAccess,
    range: Option<std::ops::Range<u64>>,
    expected: Option<&SourceMetadata>,
) -> Result<
    (
        SourceMetadata,
        BackendStream<Result<Bytes, aruna_core::stream::StreamError>>,
    ),
    StagingSourceError,
> {
    if crate::fs_source::is_local_access(access) {
        return crate::fs_source::read_local(access, range).await;
    }
    if is_invenio(access) {
        return crate::invenio::read_reference(guard, access, range).await;
    }
    let (operator, path, version) = build_source_operator(guard, access).await?;
    let capability = operator.info().capability();
    if let Some(expected) = expected
        && let Some(etag) = strong_etag(expected.etag.as_deref())
        && capability.read_with_if_match()
    {
        return read_bound(&operator, path, version, range, expected, etag).await;
    }
    let metadata = head_staging_source(guard, access).await?;
    let mut reader = operator.reader_with(path);
    // Pinning is preferred, not required: an unpinnable source reads unpinned
    // with a warning so any source stays integrateable (user decision 2026-08-10).
    let pinned_version = version
        .or(metadata.source_version.as_deref())
        .filter(|version| !version.is_empty());
    let strong_etag = strong_etag(metadata.etag.as_deref());
    let mut unpinned = false;
    if let Some(version) = pinned_version.filter(|_| capability.read_with_version()) {
        reader = reader.version(version);
    } else if let Some(etag) = strong_etag.filter(|_| capability.read_with_if_match()) {
        reader = reader.if_match(etag);
    } else {
        unpinned = true;
        tracing::warn!(
            source = %path,
            has_version = pinned_version.is_some(),
            has_strong_etag = strong_etag.is_some(),
            "reading a staging source unpinned; drift is only caught after the read"
        );
    }
    let reader = reader
        .await
        .map_err(|error| map_source_error(error, false))?;
    let mut stream = match range {
        Some(range) => reader
            .into_bytes_stream(range)
            .await
            .map_err(|error| map_source_error(error, false))?,
        None => reader
            .into_bytes_stream(..)
            .await
            .map_err(|error| map_source_error(error, false))?,
    };
    // Nothing pinned this GET, so only its own answer shows which bytes it serves.
    let metadata = match unpinned {
        true => read_metadata(stream.metadata().await.ok(), metadata),
        false => metadata,
    };
    // A file the HEAD shows may still refuse its GET, such as an archived one, or be gone.
    let first = stream.next().await;
    if let Some(Err(error)) = &first
        && let Some(error) = provider_error(error)
        && let opendal::ErrorKind::PermissionDenied | opendal::ErrorKind::NotFound = error.kind()
    {
        return Err(bound_read_error(error));
    }
    let stream = futures::stream::iter(first).chain(stream);

    Ok((metadata, BackendStream::new(stream)))
}

/// The HEAD's metadata with the validators the GET itself answered; without them the read
/// carries none, so it never proves an observation.
fn read_metadata(read: Option<opendal::Metadata>, head: SourceMetadata) -> SourceMetadata {
    match read {
        Some(read) => SourceMetadata {
            content_length: read.content_length(),
            etag: read.etag().map(ToOwned::to_owned),
            last_modified: read.last_modified().map(Into::into),
            ..head
        },
        None => SourceMetadata {
            etag: None,
            last_modified: None,
            ..head
        },
    }
}

fn strong_etag(etag: Option<&str>) -> Option<&str> {
    etag.map(str::trim)
        .filter(|etag| !etag.is_empty() && !etag.starts_with("W/"))
}

/// Reads with the recorded ETag as `If-Match` and no HEAD first, so the bytes are the
/// registered representation or the read fails with `ConditionFailed`.
async fn read_bound(
    operator: &Operator,
    path: &str,
    version: Option<&str>,
    range: Option<std::ops::Range<u64>>,
    expected: &SourceMetadata,
    etag: &str,
) -> Result<
    (
        SourceMetadata,
        BackendStream<Result<Bytes, aruna_core::stream::StreamError>>,
    ),
    StagingSourceError,
> {
    let mut reader = operator.reader_with(path).if_match(etag);
    if let Some(version) = version.filter(|_| operator.info().capability().read_with_version()) {
        reader = reader.version(version);
    }
    let reader = reader.await.map_err(|error| bound_read_error(&error))?;
    let stream = match range {
        Some(range) => reader.into_bytes_stream(range).await,
        None => reader.into_bytes_stream(..).await,
    }
    .map_err(|error| bound_read_error(&error))?;
    // The first chunk carries the provider's answer to the condition.
    let mut stream = Box::pin(stream);
    let first = (stream.try_next().await).map_err(|error| match provider_error(&error) {
        Some(inner) => bound_read_error(inner),
        None => StagingSourceError::ReadError(error.to_string()),
    })?;
    let stream = futures::stream::iter(first.map(Ok)).chain(stream);
    Ok((expected.clone(), BackendStream::new(stream)))
}

/// The provider's answer behind an error of a read stream.
fn provider_error(error: &std::io::Error) -> Option<&opendal::Error> {
    error.get_ref()?.downcast_ref()
}

fn bound_read_error(error: &opendal::Error) -> StagingSourceError {
    match error.kind() {
        opendal::ErrorKind::ConditionNotMatch => StagingSourceError::ConditionFailed,
        opendal::ErrorKind::NotFound => StagingSourceError::NotFound,
        opendal::ErrorKind::PermissionDenied => refusal(error),
        _ => StagingSourceError::ReadError(error.to_string()),
    }
}

pub(crate) async fn list_staging_source(
    guard: &EgressGuard,
    access: &ResolvedSourceAccess,
    request: &ListRequest,
) -> Result<(Vec<SourceEntry>, Option<ListCursor>), StagingSourceError> {
    let ResolvedSourceAccess::OpenDal {
        kind, config, path, ..
    } = access;
    if crate::fs_source::is_local_access(access) {
        let after = walk_after(request, path)?;
        let (entries, truncated) = crate::fs_source::list_local(
            access,
            after,
            request.limit,
            request.recursive,
            request.files_only,
        )
        .await?;
        return Ok(walk_page(entries, truncated));
    }
    if *kind == SourceConnectorKind::Http {
        // opendal's Http service cannot list; walk autoindex pages instead.
        let after = walk_after(request, path)?;
        let (entries, truncated) = crate::autoindex::list_http_autoindex(
            guard,
            config,
            path,
            after,
            request.limit,
            request.recursive,
            request.files_only,
        )
        .await?;
        return Ok(walk_page(entries, truncated));
    }
    let (operator, path, ..) = build_source_operator(guard, access).await?;
    list_operator(&operator, path, request).await
}

/// Entries, directories included, a fallback page may read before it fails: the directories on
/// the cursor path are listed again for every page.
const MAX_FALLBACK_EXAMINED: usize = 250_000;
/// Largest page a provider answers in one request, so a page never needs a second request.
const PROVIDER_PAGE_LIMIT: usize = 1000;

async fn list_operator(
    operator: &Operator,
    path: &str,
    request: &ListRequest,
) -> Result<(Vec<SourceEntry>, Option<ListCursor>), StagingSourceError> {
    let capability = operator.info().capability();
    if !(lists_in_order(operator) && capability.list_with_recursive()) {
        let walk = Walk::new(path, walk_after(request, path)?, request.recursive);
        let listed = list_walking(operator, walk, request, MAX_FALLBACK_EXAMINED).await?;
        return Ok(walk_page(listed.0, listed.1));
    }
    if !request.recursive && (request.lower.is_some() || request.stop.is_some()) {
        return Err(StagingSourceError::InvalidListing(
            "key bounds need a recursive listing".to_string(),
        ));
    }
    let floor = match &request.cursor {
        Some(ListCursor::After(key) | ListCursor::At(key)) => Some(key.clone()),
        Some(ListCursor::Walk(_)) => {
            return Err(StagingSourceError::InvalidListing(
                "this source continues by key, not after a walked path".to_string(),
            ));
        }
        None => request.lower.clone(),
    };
    let limit = request.limit.clamp(1, PROVIDER_PAGE_LIMIT);
    let mut entries = Vec::with_capacity(limit);
    let inclusive = match &request.cursor {
        None => request.lower.as_deref(),
        Some(ListCursor::At(key)) => Some(key.as_str()),
        Some(_) => None,
    };
    if let Some(lower) = inclusive
        && let Some(entry) = probe_lower(operator, path, lower, request).await?
    {
        entries.push(entry);
        // The probe takes one entry of the page budget.
        if limit == 1 {
            return Ok((entries, Some(ListCursor::After(lower.to_string()))));
        }
    }
    // One level is listed as flat keys rolled up into directories, so the cursor is always a key
    // of one sorted listing and never depends on how a provider orders a page. After a new
    // directory the listing seeks to the first key after its subtree instead of reading its keys.
    let budget = limit - entries.len();
    let mut start = floor.clone();
    let mut highest = floor.clone();
    // A directory the previous page already listed, from the key the cursor names.
    let mut last_directory = floor.as_deref().and_then(|key| child_directory(path, key));
    let mut consumed = 0usize;
    let mut seeks = 0usize;
    'listing: loop {
        let mut lister = operator
            .lister_with(path)
            .recursive(true)
            .limit(budget - consumed);
        if let Some(start) = start.as_deref() {
            lister = lister.start_after(start);
        }
        let mut lister = lister.await.map_err(list_error)?;
        // A provider page holds the remaining budget, so stopping there never reads ahead.
        while consumed < budget {
            let Some(entry) = lister.try_next().await.map_err(list_error)? else {
                return Ok((entries, None));
            };
            // The root's own marker object comes as `/`, which is no key and out of key order.
            if entry.path() == "/" {
                continue;
            }
            consumed += 1;
            let entry_path = entry.path();
            if request
                .stop
                .as_deref()
                .is_some_and(|stop| entry_path >= stop)
            {
                return Ok((entries, None));
            }
            // A provider may repeat the key a listing started after; it was served.
            if start.as_deref().is_some_and(|start| entry_path <= start) {
                continue;
            }
            if highest
                .as_deref()
                .is_none_or(|highest| entry_path > highest)
            {
                highest = Some(entry_path.to_string());
            }
            let directory = (!request.recursive)
                .then(|| child_directory(path, entry_path))
                .flatten();
            let Some(directory) = directory else {
                if let Some(entry) =
                    source_entry(entry_path, entry.metadata(), path, request.files_only)
                {
                    entries.push(entry);
                }
                continue;
            };
            if last_directory.as_deref() == Some(directory.as_str()) {
                continue;
            }
            // A double slash yields an unnamed child (`/` or `d//`); skip its subtree unseen.
            let empty_dir = directory.strip_prefix(path) == Some("/");
            if empty_dir {
                consumed -= 1;
            } else if !request.files_only {
                entries.push(directory_entry(&directory));
            }
            // `start_after` skips the successor itself, so it is read on its own; a full page
            // leaves it to the next page, which starts at it.
            let successor = subtree_successor(&directory);
            if consumed >= budget {
                return Ok((entries, Some(ListCursor::At(successor))));
            }
            if let Some(entry) = probe_lower(operator, path, &successor, request).await? {
                entries.push(entry);
                consumed += 1;
            }
            last_directory = Some(directory);
            highest = Some(successor.clone());
            start = Some(successor);
            seeks += 1;
            if seeks < MAX_PAGE_SEEKS && consumed < budget {
                continue 'listing;
            }
            break;
        }
        return Ok((entries, highest.map(ListCursor::After)));
    }
}

/// Provider requests one browse page may spend seeking past directories.
const MAX_PAGE_SEEKS: usize = 32;

/// Whether a listing returns keys in order, so a page can resume after a key. The OpenDAL fs
/// service sorts only after a `start_after` key, so its first page comes in folder order.
pub(crate) fn lists_in_order(operator: &Operator) -> bool {
    let info = operator.info();
    info.capability().list_with_start_after() && info.scheme() != services::FS_SCHEME
}

/// The smallest key after every descendant of `directory`: its trailing `/` becomes `0`.
fn subtree_successor(directory: &str) -> String {
    let parent = directory.strip_suffix('/').unwrap_or(directory);
    format!("{parent}0")
}

/// The direct child directory of `path` that `key` lies in, with a trailing slash.
fn child_directory(path: &str, key: &str) -> Option<String> {
    let relative = key.strip_prefix(path)?;
    let end = relative.find('/')?;
    Some(format!("{path}{}", &relative[..=end]))
}

fn directory_entry(directory: &str) -> SourceEntry {
    let trimmed = directory.trim_end_matches('/');
    SourceEntry {
        name: trimmed.rsplit('/').next().unwrap_or(trimmed).to_string(),
        path: trimmed.to_string(),
        kind: SourceEntryKind::Directory,
        size: None,
        modified: None,
        etag: None,
        stat: None,
    }
}

/// Reads the inclusive lower key itself, since `start_after` skips it.
async fn probe_lower(
    operator: &Operator,
    path: &str,
    lower: &str,
    request: &ListRequest,
) -> Result<Option<SourceEntry>, StagingSourceError> {
    if lower.ends_with('/') || !lower.starts_with(path.trim_start_matches('/')) {
        return Ok(None);
    }
    if request.stop.as_deref().is_some_and(|stop| lower >= stop) {
        return Ok(None);
    }
    let metadata = match operator.stat(lower).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == opendal::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(list_error(error)),
    };
    if !metadata.is_file() {
        return Ok(None);
    }
    Ok(source_entry(lower, &metadata, path, request.files_only))
}

/// The fallback for a provider without `start_after`: it lists directory by directory in walk
/// order and fails once it read more than `max_examined` listed entries.
async fn list_walking(
    operator: &Operator,
    mut walk: Walk<opendal::Metadata>,
    request: &ListRequest,
    max_examined: usize,
) -> Result<(Vec<SourceEntry>, bool), StagingSourceError> {
    let mut entries = Vec::new();
    let mut examined = 0usize;
    loop {
        let (path, child) = match walk.step() {
            Step::List(directory) => {
                let listed = match directory.is_empty() {
                    true => String::new(),
                    false => format!("{directory}/"),
                };
                let mut lister = operator.lister(&listed).await.map_err(folder_error)?;
                let mut children = Vec::new();
                while let Some(entry) = lister.try_next().await.map_err(folder_error)? {
                    examined += 1;
                    if examined > max_examined {
                        return Err(StagingSourceError::InvalidListing(format!(
                            "this source lists more than {max_examined} entries for one page; \
                             list a narrower path"
                        )));
                    }
                    let trimmed = entry.path().trim_end_matches('/');
                    // The listing names the listed directory itself as well.
                    if trimmed == directory {
                        continue;
                    }
                    let name = trimmed.rsplit('/').next().unwrap_or(trimmed).to_string();
                    let metadata = entry.metadata().clone();
                    let is_dir = metadata.is_dir();
                    children.push(Child {
                        name,
                        is_dir,
                        value: metadata,
                    });
                }
                walk.listed(children);
                continue;
            }
            Step::Entry { path, child } => (path, child),
            Step::Done => return Ok((entries, false)),
        };
        let Some(entry) = source_entry(&path, &child.value, "", request.files_only) else {
            continue;
        };
        if entries.len() == request.limit {
            return Ok((entries, true));
        }
        entries.push(entry);
    }
}

/// The listed entry as a source entry; `None` for the listed directory itself and for kinds
/// the request leaves out.
fn source_entry(
    entry_path: &str,
    metadata: &opendal::Metadata,
    path: &str,
    files_only: bool,
) -> Option<SourceEntry> {
    let trimmed = entry_path.trim_end_matches('/');
    if metadata.is_dir() && trimmed == path.trim_end_matches('/') {
        return None;
    }
    let kind = match metadata.mode() {
        EntryMode::FILE => SourceEntryKind::File,
        EntryMode::DIR if !files_only => SourceEntryKind::Directory,
        EntryMode::DIR | EntryMode::Unknown => return None,
    };
    let file = kind == SourceEntryKind::File;
    Some(SourceEntry {
        name: trimmed.rsplit('/').next().unwrap_or(trimmed).to_string(),
        path: trimmed.to_string(),
        kind,
        size: file.then(|| metadata.content_length()),
        modified: metadata.last_modified().map(Into::into),
        etag: metadata.etag().filter(|_| file).map(ToOwned::to_owned),
        stat: None,
    })
}

fn list_error(error: opendal::Error) -> StagingSourceError {
    StagingSourceError::ListError(error.to_string())
}

/// A walked folder may be refused alone. A keyed listing covers the whole prefix, so a refusal
/// there stays an error to retry instead of ending the import as done.
fn folder_error(error: opendal::Error) -> StagingSourceError {
    match error.kind() {
        opendal::ErrorKind::PermissionDenied => refusal(&error),
        _ => list_error(error),
    }
}

/// Builds the guarded opendal operator for one resolved staging source.
async fn build_source_operator<'access>(
    guard: &EgressGuard,
    access: &'access ResolvedSourceAccess,
) -> Result<(Operator, &'access str, Option<&'access str>), StagingSourceError> {
    match access {
        ResolvedSourceAccess::OpenDal {
            kind,
            config,
            path,
            version,
        } => {
            let operator = match kind {
                SourceConnectorKind::Http => {
                    build_service::<services::Http>(config.clone(), Some(guard.context()))
                        .map_err(staging_creation_error)?
                }
                SourceConnectorKind::S3 if s3_region(config, environment_variable).is_none() => {
                    return Err(StagingSourceError::MissingSetting("region"));
                }
                SourceConnectorKind::S3 => build_service::<services::S3>(
                    s3_operator_config(config.clone()),
                    Some(guard.context()),
                )
                .map_err(staging_creation_error)?,
                SourceConnectorKind::Webdav => {
                    build_service::<services::Webdav>(config.clone(), Some(guard.context()))
                        .map_err(staging_creation_error)?
                }
                // opendal's ftp service cannot constrain the passive data
                // address, so the data socket cannot be screened.
                SourceConnectorKind::Ftp
                | SourceConnectorKind::ArunaNative
                | SourceConnectorKind::LocalDirectory
                | SourceConnectorKind::Invenio
                | SourceConnectorKind::ArunaLink => {
                    return Err(StagingSourceError::UnsupportedKind(kind.to_string()));
                }
            };
            Ok((operator, path.as_str(), version.as_deref()))
        }
    }
}

fn is_invenio(access: &ResolvedSourceAccess) -> bool {
    let ResolvedSourceAccess::OpenDal { kind, .. } = access;
    *kind == SourceConnectorKind::Invenio
}

/// Logs like opendal's default, except a stat of a missing object: listings probe their
/// inclusive lower key that way, so that miss is expected and logged at debug level only.
#[derive(Clone, Copy, Debug)]
struct QuietMissing;

impl LoggingInterceptor for QuietMissing {
    fn log(
        &self,
        info: &ServiceInfo,
        operation: Operation,
        context: &[(&str, &str)],
        message: &str,
        err: Option<&opendal::Error>,
    ) {
        match err {
            Some(error)
                if operation == Operation::Stat && error.kind() == opendal::ErrorKind::NotFound =>
            {
                tracing::debug!(service = %info.scheme(), %operation, %error, "Source object not found");
            }
            _ => DefaultLoggingInterceptor.log(info, operation, context, message, err),
        }
    }
}

fn build_service<B>(
    config: HashMap<String, String>,
    guard: Option<OperationContext>,
) -> Result<Operator, String>
where
    B: Builder,
{
    let operator = Operator::from_iter::<B>(config)
        .map_err(|error| error.to_string())?
        .layer(LoggingLayer::new(QuietMissing))
        .layer(RetryLayer::new());
    Ok(match guard {
        Some(guard) => operator.with_context(guard),
        None => operator,
    })
}

/// The signing region every S3 client of a backend uses: the configured one, else the region
/// variables opendal itself reads. `None` makes both clients refuse the backend alike.
pub(crate) fn s3_region(
    config: &HashMap<String, String>,
    variable: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    config
        .get("region")
        .filter(|region| !region.trim().is_empty())
        .cloned()
        .or_else(|| variable("AWS_REGION"))
        .or_else(|| variable("AWS_DEFAULT_REGION"))
}

pub(crate) fn environment_variable(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

// reqsign resolves lazily, so the switches live in the config; sso, web
// identity, process and ecs stay in the chain, gated by the credentials.
fn s3_operator_config(mut config: HashMap<String, String>) -> HashMap<String, String> {
    if let Some(region) = s3_region(&config, environment_variable) {
        config.insert("region".to_string(), region);
    }
    config.insert("disable_config_load".to_string(), "true".to_string());
    config.insert("disable_ec2_metadata".to_string(), "true".to_string());
    // `force_path_style` is our key; opendal speaks `enable_virtual_host_style`.
    let path_style = config
        .remove("force_path_style")
        .map(|value| value.trim().parse::<bool>().unwrap_or(true))
        .unwrap_or(true);
    config.insert(
        "enable_virtual_host_style".to_string(),
        (!path_style).to_string(),
    );
    config
}

fn blob_creation_error(error: String) -> BlobError {
    BlobError::OperatorCreationFailed(error)
}

fn staging_creation_error(error: String) -> StagingSourceError {
    StagingSourceError::OperatorCreationFailed(error)
}

fn map_source_error(error: opendal::Error, stat: bool) -> StagingSourceError {
    match error.kind() {
        opendal::ErrorKind::NotFound => StagingSourceError::NotFound,
        opendal::ErrorKind::PermissionDenied => refusal(&error),
        _ if stat => StagingSourceError::StatError(error.to_string()),
        _ => StagingSourceError::ReadError(error.to_string()),
    }
}

/// A refused request: by the source itself, or by this node's egress guard before it was sent.
fn refusal(error: &opendal::Error) -> StagingSourceError {
    let cause = std::error::Error::source(error);
    match cause.and_then(|cause| cause.downcast_ref::<EgressError>()) {
        Some(blocked) => blocked.clone().into(),
        None => StagingSourceError::AccessDenied,
    }
}

#[cfg(test)]
#[path = "opendal_tests.rs"]
mod tests;
