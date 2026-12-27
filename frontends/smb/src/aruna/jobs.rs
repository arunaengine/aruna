//! Read-only `in-<job_id>` shares: the live record of a nonterminal run read again on every
//! request, its immutable input tree, per-caller visibility and exact captured versions.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::vfs_effects::VfsProtocol;
use aruna_ops_data::vfs::path::{JOB_ROOT, fold_case, marker_key, representable};
use aruna_ops_data::vfs::{JobEntry, JobNodeKind, JobTree, JobTreeItem};
use aruna_ops_work::jobs::workflow::input_view::{
    LoadViewOperation, LoadedView, MAX_VIEW_KEYS, ShowNodeOperation, ViewEntry, ViewEntryOperation,
    ViewFrom, ViewLister, ViewLocality, view_bucket, view_job,
};
use aruna_runner::driver::drive;
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use ulid::Ulid;

use super::{ArunaSmbBackend, Entry, ViewOpen, file_info, view_failure};
use crate::access::{
    DELETE, FILE_APPEND_DATA, FILE_WRITE_ATTRIBUTES, FILE_WRITE_DATA, FILE_WRITE_EA, Rights,
};
use crate::backend::{
    BackendError, CreateAction, Credential, DirectoryEntry, FileInfo, ListPage, Lookup, ObjectKind,
    OpenGrant, OpenRequest, Scope, TreeGrant,
};

/// Rights an open of an immutable view may never hold.
const CHANGE_RIGHTS: u32 =
    FILE_WRITE_DATA | FILE_APPEND_DATA | FILE_WRITE_ATTRIBUTES | FILE_WRITE_EA | DELETE;
const AFTER_MARK: char = 'a';
const HIDDEN_MARK: char = 'h';
const PENDING_MARK: char = 'p';

impl ArunaSmbBackend {
    /// The run behind an `in-<job_id>` share, only for that run's own attempt credential and
    /// only while the run is not finished.
    async fn view(&self, credential: &Credential, job: Ulid) -> Result<View, BackendError> {
        let job_id = JobId::from_bytes(job.to_bytes());
        if view_job(&credential.access_key, &view_bucket(job_id)) != Some(job_id) {
            return Err(BackendError::Denied);
        }
        let serving_realm = self.driver.node_and_realm().map(|(_, realm)| realm);
        let mut loaded = drive(
            LoadViewOperation::new(job_id, serving_realm).with_tree(),
            &self.driver,
        )
        .await
        .map_err(view_failure)?;
        let tree = loaded.tree.take().ok_or(BackendError::Denied)?;
        Ok(View { loaded, tree })
    }

    /// Whether the run's creator may still read `entry` here; another node's copy is not served.
    async fn shows(&self, view: &View, entry: &ViewEntry) -> Result<bool, BackendError> {
        let op = ShowNodeOperation::entry(
            view.loaded.creator.clone(),
            entry.clone(),
            self.node_id,
            ViewLocality::LocalOnly,
        );
        drive(op, &self.driver).await.map_err(view_failure)
    }

    /// A file shows when its entry shows; a directory once any file below it shows.
    async fn node_shows(&self, view: &View, node: &JobTreeItem) -> Result<bool, BackendError> {
        let op = ShowNodeOperation::node(
            view.loaded.creator.clone(),
            &view.loaded.entries,
            node,
            self.node_id,
            ViewLocality::LocalOnly,
        );
        drive(op, &self.driver).await.map_err(view_failure)
    }

    pub(super) async fn connect_view(
        &self,
        credential: &Credential,
        job: Ulid,
    ) -> Result<TreeGrant, BackendError> {
        let view = self.view(credential, job).await?;
        self.admit_live(credential).await?;
        let total: u64 = view
            .loaded
            .entries
            .iter()
            .map(|entry| entry.captured.bytes)
            .sum();
        Ok(TreeGrant {
            read_only: true,
            capacity: total,
            available: 0,
            incarnation: None,
        })
    }

    pub(super) async fn lookup_view(
        &self,
        scope: &Scope,
        job: Ulid,
        path: &str,
    ) -> Result<Lookup, BackendError> {
        let view = self.view(&scope.credential, job).await?;
        let hidden = Lookup {
            kind: None,
            rights: Rights::default(),
        };
        let Some(node) = self.resolve_node(&view, path).await? else {
            return Ok(hidden);
        };
        Ok(Lookup {
            kind: Some(job_kind(node.kind)),
            rights: Rights {
                read: true,
                write: false,
                delete: false,
            },
        })
    }

    pub(super) async fn open_view(
        &self,
        scope: &Scope,
        job: Ulid,
        request: OpenRequest,
    ) -> Result<OpenGrant, BackendError> {
        let changes = request.granted & CHANGE_RIGHTS != 0 || request.delete_on_close;
        if changes || request.disposition.truncates() {
            return Err(BackendError::ReadOnly);
        }
        let view = self.view(&scope.credential, job).await?;
        let node = match self.resolve_node(&view, &request.path).await? {
            Some(node) => node,
            None if request.disposition.creates() => return Err(BackendError::ReadOnly),
            None => return Err(BackendError::NotFound),
        };
        if request.disposition == crate::backend::Disposition::Create {
            return Err(BackendError::ReadOnly);
        }
        let open = ViewOpen {
            access_key: scope.credential.access_key.clone(),
            job,
            path: node.path.clone(),
            kind: job_kind(node.kind),
        };
        let info = self.entry_info(&view, &open)?;
        let handle = self.store(Entry::Job(open));
        Ok(OpenGrant {
            handle,
            action: CreateAction::Opened,
            info,
        })
    }

    /// Resolves a share-relative path over visible entries: exact spelling first, then one fold.
    async fn resolve_node(
        &self,
        view: &View,
        path: &str,
    ) -> Result<Option<JobTreeItem>, BackendError> {
        let Some(mut node) = view.tree.item(JOB_ROOT) else {
            return Ok(None);
        };
        if path.is_empty() {
            return Ok(self.node_shows(view, node).await?.then(|| node.clone()));
        }
        for part in path.split('/') {
            let at_root = node.node_id == JOB_ROOT;
            if representable(part, VfsProtocol::Smb, at_root)
                && let Some(found) = view.tree.lookup(node.node_id, part)
                && self.node_shows(view, found).await?
            {
                node = found;
                continue;
            }
            let (folded, mut matched) = (fold_case(part), None);
            for child in view.tree.children(node.node_id, |_: &JobEntry| true) {
                if child.name != part
                    && representable(&child.name, VfsProtocol::Smb, at_root)
                    && fold_case(&child.name) == folded
                    && self.node_shows(view, child).await?
                    && matched.replace(child).is_some()
                {
                    return Ok(None);
                }
            }
            let Some(found) = matched else {
                return Ok(None);
            };
            node = found;
        }
        Ok(Some(node.clone()))
    }

    fn entry_info(&self, view: &View, open: &ViewOpen) -> Result<FileInfo, BackendError> {
        let created = view.loaded.record.created_at_ms;
        match open.kind {
            ObjectKind::Directory => Ok(file_info(ObjectKind::Directory, 0, created, false)),
            ObjectKind::File => {
                let entry = view.entry(&open.path).ok_or(BackendError::NotFound)?;
                let size = entry.captured.bytes;
                Ok(file_info(ObjectKind::File, size, created, false))
            }
        }
    }

    pub(super) async fn view_info(
        &self,
        scope: &Scope,
        open: &ViewOpen,
    ) -> Result<FileInfo, BackendError> {
        let view = self.view(&scope.credential, open.job).await?;
        let node = view.exact(&open.path).ok_or(BackendError::NotFound)?;
        if !self.node_shows(&view, node).await? {
            return Err(BackendError::NotFound);
        }
        self.entry_info(&view, open)
    }

    /// Reads a range of the exact captured version stored on this node, never a current head,
    /// another attempt's input or a remote copy.
    pub(super) async fn read_view(
        &self,
        scope: &Scope,
        open: &ViewOpen,
        offset: u64,
        length: u32,
    ) -> Result<Bytes, BackendError> {
        if open.kind == ObjectKind::Directory {
            return Err(BackendError::IsDirectory);
        }
        let view = self.view(&scope.credential, open.job).await?;
        let entry = view.entry(&open.path).ok_or(BackendError::NotFound)?;
        if !self.shows(&view, entry).await? {
            return Err(BackendError::NotFound);
        }
        let size = entry.captured.bytes;
        let end = offset.saturating_add(u64::from(length)).min(size);
        if offset >= end {
            return Ok(Bytes::new());
        }
        let auth = view.loaded.creator.clone();
        let read = ViewEntryOperation::read(auth, entry.clone(), self.node_id, Some(offset..end));
        let read = read.local_only().ok_or(BackendError::Unsupported)?;
        let stream = drive(read, &self.driver).await.map_err(view_failure)?;
        let mut stream = stream.ok_or(BackendError::NotFound)?;
        let wanted = usize::try_from(end - offset).map_err(|_| BackendError::Invalid)?;
        let mut data = BytesMut::with_capacity(wanted);
        while data.len() < wanted {
            let Some(chunk) = stream.next().await else {
                break;
            };
            let chunk = chunk.map_err(|error| BackendError::Internal(error.to_string()))?;
            data.extend_from_slice(&chunk);
        }
        data.truncate(wanted);
        Ok(data.freeze())
    }

    /// One page of a view directory: names the caller may not read add nothing.
    pub(super) async fn list_view(
        &self,
        scope: &Scope,
        open: &ViewOpen,
        cursor: Option<String>,
    ) -> Result<ListPage, BackendError> {
        if open.kind != ObjectKind::Directory {
            return Err(BackendError::NotDirectory);
        }
        let view = self.view(&scope.credential, open.job).await?;
        let prefix = match open.path.is_empty() {
            true => String::new(),
            false => marker_key(&open.path),
        };
        let from = cursor.as_deref().map(view_resume).transpose()?;
        let slice = (prefix.as_str(), Some("/"));
        let mut lister = ViewLister::new(&view.loaded.entries, slice, from, MAX_VIEW_KEYS);
        while let Some(candidate) = lister.candidate() {
            let shown = self.shows(&view, candidate).await?;
            lister.answer(shown);
        }
        let listing = lister.finish();
        let at_root = open.path.is_empty();
        let created = view.loaded.record.created_at_ms;
        let mut entries = Vec::new();
        for index in listing.objects {
            let entry = view
                .loaded
                .entries
                .get(index)
                .ok_or(BackendError::NotFound)?;
            let Some(name) = entry.key.strip_prefix(&prefix) else {
                continue;
            };
            if representable(name, VfsProtocol::Smb, at_root) {
                let info = file_info(ObjectKind::File, entry.captured.bytes, created, false);
                let name = name.to_string();
                entries.push(DirectoryEntry { name, info });
            }
        }
        for group in listing.prefixes {
            let name = group
                .strip_prefix(&prefix)
                .and_then(|rest| rest.strip_suffix('/'));
            if let Some(name) = name.filter(|name| representable(name, VfsProtocol::Smb, at_root)) {
                let info = file_info(ObjectKind::Directory, 0, created, false);
                let name = name.to_string();
                entries.push(DirectoryEntry { name, info });
            }
        }
        entries.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(ListPage {
            entries,
            next: listing.next.as_ref().map(view_cursor),
        })
    }
}

pub(super) fn view_cursor(from: &ViewFrom) -> String {
    match from {
        ViewFrom::After(marker) => format!("{AFTER_MARK}{marker}"),
        ViewFrom::Hidden { at, pending: None } => format!("{HIDDEN_MARK}{}:{at}", at.len()),
        ViewFrom::Hidden {
            at,
            pending: Some(pending),
        } => format!("{PENDING_MARK}{}:{at}{pending}", at.len()),
    }
}

pub(super) fn view_resume(cursor: &str) -> Result<ViewFrom, BackendError> {
    if let Some(marker) = cursor.strip_prefix(AFTER_MARK) {
        return Ok(ViewFrom::After(marker.to_string()));
    }
    let (pending, rest) = match (
        cursor.strip_prefix(HIDDEN_MARK),
        cursor.strip_prefix(PENDING_MARK),
    ) {
        (Some(rest), _) => (false, rest),
        (_, Some(rest)) => (true, rest),
        _ => return Err(BackendError::Invalid),
    };
    let (length, rest) = rest.split_once(':').ok_or(BackendError::Invalid)?;
    let length = length.parse::<usize>().map_err(|_| BackendError::Invalid)?;
    let (at, tail) = rest.split_at_checked(length).ok_or(BackendError::Invalid)?;
    Ok(ViewFrom::Hidden {
        at: at.to_string(),
        pending: pending.then(|| tail.to_string()),
    })
}

/// One request's reading of a run: its loaded view and deterministic tree.
struct View {
    loaded: LoadedView,
    tree: JobTree,
}

impl View {
    fn entry(&self, path: &str) -> Option<&ViewEntry> {
        self.loaded.entry(path)
    }

    /// The tree node of an already-opened exact canonical path.
    fn exact(&self, path: &str) -> Option<&JobTreeItem> {
        let mut node = self.tree.item(JOB_ROOT)?;
        for part in path.split('/').filter(|part| !part.is_empty()) {
            node = self.tree.lookup(node.node_id, part)?;
        }
        Some(node)
    }
}

fn job_kind(kind: JobNodeKind) -> ObjectKind {
    match kind {
        JobNodeKind::File => ObjectKind::File,
        JobNodeKind::Directory => ObjectKind::Directory,
    }
}
