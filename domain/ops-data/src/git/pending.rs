//! Applies the metadata of accepted pushes to main, retrying until the graph takes it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::calls::{configured_call, git_call, git_event, has_store, metadata_event};
use super::dataset::{self, PushTarget};
use super::snapshot::held_refresh;
use super::{GitError, records};
use crate::metadata::deletion_guard::metadata_call;
use crate::metadata::profile::validation::{
    MetadataProfilePreview, ProfileAssessOperation, submission_verdict,
};
use crate::metadata::record_reads::DocumentRecordOperation;
use crate::metadata::update_document::{
    UpdateDocumentConfig, UpdateDocumentError, UpdateDocumentOperation,
};
use crate::metadata::update_entry::UpdateEntryOperation;
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::StorageReadError;
use aruna_core::git::{GitEffect, GitEvent, GitNode, PENDING, PendingMerge, ZERO_OID};
use aruna_core::id::NodeId;
use aruna_core::metadata::api::UpdateDocumentMutation;
use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use std::collections::{BTreeSet, VecDeque};
use tracing::warn;
use ulid::Ulid;

type Document = MetadataRegistryRecord;
type PendingRows = Vec<(Vec<u8>, PendingMerge)>;

/// How often a merge is planned again after the graph moved under it.
const MERGE_ATTEMPTS: usize = 8;

/// Refreshes every document with a pending merge, the same way Git traffic does: that rebuilds
/// a missing cache and applies the merges, so one left by a restart still lands.
pub fn drain_merges(node: &GitNode) -> DrainMergesOperation {
    DrainMergesOperation {
        node: node.clone(),
        step: DrainStep::Store,
        documents: VecDeque::new(),
    }
}

#[derive(Debug, PartialEq)]
pub struct DrainMergesOperation {
    node: GitNode,
    step: DrainStep,
    documents: VecDeque<Ulid>,
}

/// What the pending call of draining pending merges answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DrainStep {
    Store,
    Rows,
    Document,
    Refresh,
}

impl Operation for DrainMergesOperation {
    type Output = ();
    type Error = GitError;

    fn first(&mut self) -> Result<Next<()>, GitError> {
        Ok(Next::Call(configured_call(Ulid::nil())))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, GitError> {
        match self.step {
            DrainStep::Store => {
                if !has_store(result)? {
                    return Ok(Next::Done(()));
                }
                self.step = DrainStep::Rows;
                let rows = records::prefixed::<PendingMerge>(PENDING, Vec::new());
                Ok(Next::Call(IoCall::child(rows)))
            }
            DrainStep::Rows => {
                let rows = match result.child::<PendingRows, GitError>()? {
                    Ok(rows) => rows,
                    Err(error) => {
                        warn!(%error, "Pending metadata merges unreadable");
                        return Ok(Next::Done(()));
                    }
                };
                let mut documents = BTreeSet::new();
                for (key, _) in &rows {
                    match <[u8; 16]>::try_from(key.get(..16).unwrap_or_default()) {
                        Ok(bytes) => {
                            documents.insert(Ulid::from_bytes(bytes));
                        }
                        Err(_) => {
                            warn!(
                                key_len = key.len(),
                                "Skipping pending Git row with short key"
                            );
                        }
                    }
                }
                self.documents = documents.into_iter().collect();
                self.next_document()
            }
            DrainStep::Document => {
                let found = result.child::<Option<Document>, StorageReadError>()?;
                let Ok(Some(document)) = found else {
                    return self.next_document();
                };
                self.step = DrainStep::Refresh;
                let refresh = held_refresh(&self.node, &document);
                Ok(Next::Call(IoCall::child(refresh)))
            }
            DrainStep::Refresh => {
                if let Err(error) = result.child::<(), GitError>()? {
                    warn!(%error, "Pending Git merge refresh failed");
                }
                self.next_document()
            }
        }
    }
}

impl DrainMergesOperation {
    fn next_document(&mut self) -> Result<Next<()>, GitError> {
        let Some(id) = self.documents.pop_front() else {
            return Ok(Next::Done(()));
        };
        self.step = DrainStep::Document;
        Ok(Next::Call(IoCall::child(DocumentRecordOperation::new(id))))
    }
}

/// The local row of a pending merge, written with the push record that brings it. Keys
/// sort by `sequence`, so merges apply in the order their pushes moved `main`.
pub fn entry(
    document_id: Ulid,
    sequence: Ulid,
    merge: &PendingMerge,
) -> Result<(&'static str, byteview::ByteView, byteview::ByteView), GitError> {
    let mut key = document_id.to_bytes().to_vec();
    key.extend_from_slice(&sequence.to_bytes());
    let value = postcard::to_allocvec(merge).map_err(|_| GitError::Invalid)?;
    Ok((PENDING, key.into(), value.into()))
}

/// Applies every pending merge of the document. A merge that cannot apply yet stays for the
/// next call; one the metadata refuses is dropped and logged, since retrying cannot help.
pub(super) fn apply(node: &GitNode, document: &Document) -> ApplyPendingOperation {
    ApplyPendingOperation {
        node: node.clone(),
        document: document.clone(),
        step: ApplyStep::Rows,
        rows: VecDeque::new(),
        key: None,
        commit: String::new(),
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct ApplyPendingOperation {
    node: GitNode,
    document: Document,
    step: ApplyStep,
    rows: VecDeque<(Vec<u8>, PendingMerge)>,
    key: Option<Vec<u8>>,
    commit: String,
}

/// What the pending call of applying a document's merges answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ApplyStep {
    Rows,
    Merge,
    Remove,
}

impl Operation for ApplyPendingOperation {
    type Output = ();
    type Error = GitError;

    fn first(&mut self) -> Result<Next<()>, GitError> {
        let prefix = self.document.document_id.to_bytes().to_vec();
        let rows = records::prefixed::<PendingMerge>(PENDING, prefix);
        Ok(Next::Call(IoCall::child(rows)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, GitError> {
        match self.step {
            ApplyStep::Rows => {
                self.rows = result.child::<PendingRows, GitError>()??.into();
                self.next_row()
            }
            ApplyStep::Merge => match result.child::<(), GitError>()? {
                Ok(()) => self.remove_row(),
                Err(GitError::Refused(reason)) => {
                    warn!(document_id = %self.document.document_id, commit = %self.commit, %reason,
                        "Pushed metadata could not be merged into the document");
                    self.remove_row()
                }
                // Later merges build on this one, so they wait too.
                Err(error) => Err(error),
            },
            ApplyStep::Remove => {
                result.child::<(), GitError>()??;
                self.next_row()
            }
        }
    }
}

impl ApplyPendingOperation {
    fn next_row(&mut self) -> Result<Next<()>, GitError> {
        let Some((key, merge)) = self.rows.pop_front() else {
            return Ok(Next::Done(()));
        };
        self.key = Some(key);
        self.commit.clone_from(&merge.new);
        self.step = ApplyStep::Merge;
        let run = apply_merge(&self.node, &self.document, merge);
        Ok(Next::Call(IoCall::child(run)))
    }

    fn remove_row(&mut self) -> Result<Next<()>, GitError> {
        let key = self.key.take().ok_or(IoError::Unfinished)?;
        self.step = ApplyStep::Remove;
        Ok(Next::Call(IoCall::child(records::remove(PENDING, key))))
    }
}

/// Asks for the verdict that a write of `jsonld` to the document would get.
pub(super) fn assess_call(node: Option<NodeId>, document: &Document, jsonld: &str) -> IoCall {
    let (id, group_id) = (document.document_id, document.group_id);
    IoCall::child(ProfileAssessOperation::write(
        node,
        id,
        group_id,
        jsonld.to_string(),
    ))
}

/// The answer of an [`assess_call`]: a verdict refuses the metadata, a failure is tried again.
pub(super) fn assess_answer(result: IoResult, id: Ulid, jsonld: &str) -> Result<(), GitError> {
    let assessed = result.child::<MetadataProfilePreview, MetadataError>()?;
    match submission_verdict(assessed, id, jsonld) {
        Ok(_) => Ok(()),
        Err(error) if is_final(&error) => Err(GitError::Refused(error.to_string())),
        Err(_) => Err(GitError::Unavailable),
    }
}

/// Only a verdict on the merged crate itself is final; anything else is retried.
fn is_final(error: &MetadataError) -> bool {
    let verdict = matches!(
        error,
        MetadataError::InvalidInput(_)
            | MetadataError::Validation(_)
            | MetadataError::ProfileValidation(_)
    );
    verdict && !error.is_transient()
}

/// Whether the document would take the metadata of `merge`; changes nothing in it.
pub(super) fn check_merge(
    node: &GitNode,
    document: &Document,
    merge: PendingMerge,
) -> ApplyMergeOperation {
    ApplyMergeOperation {
        checking: true,
        ..apply_merge(node, document, merge)
    }
}

/// Merges the values `merge` changed onto the current graph. The update is planned against
/// the exact graph version it was merged with, so a concurrent or late edit is never removed.
fn apply_merge(node: &GitNode, document: &Document, merge: PendingMerge) -> ApplyMergeOperation {
    ApplyMergeOperation {
        node: node.clone(),
        document: document.clone(),
        merge,
        checking: false,
        step: MergeStep::Target,
        target: None,
        attempts: 0,
        graph: String::new(),
        version: String::new(),
        merged: None,
        unstored: false,
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct ApplyMergeOperation {
    node: GitNode,
    document: Document,
    merge: PendingMerge,
    /// Stops at the verdict on the merged metadata, before anything is stored.
    checking: bool,
    step: MergeStep,
    target: Option<PushTarget>,
    attempts: usize,
    graph: String,
    version: String,
    merged: Option<String>,
    /// The update names changed files as new, since they cannot be stored here.
    unstored: bool,
}

type MergeTurn = Result<Next<()>, GitError>;

/// What the pending call of applying one merge answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MergeStep {
    Target,
    Export,
    Merge,
    Assess,
    Store,
    Update,
}

impl Operation for ApplyMergeOperation {
    type Output = ();
    type Error = GitError;

    fn first(&mut self) -> MergeTurn {
        self.node.node().ok_or(GitError::Unavailable)?;
        let find = match self.checking {
            true => dataset::planned_target,
            false => dataset::target,
        };
        let target = find(&self.node, &self.document, &self.merge);
        Ok(Next::Call(IoCall::child(target)))
    }

    fn next(&mut self, result: IoResult) -> MergeTurn {
        match self.step {
            MergeStep::Target => {
                self.target = result.child::<Option<PushTarget>, GitError>()??;
                self.export()
            }
            MergeStep::Export => {
                let MetadataEvent::VersionedExport {
                    jsonld, version, ..
                } = metadata_event(result)?
                else {
                    return Err(GitError::Unavailable);
                };
                let merge = &self.merge;
                let effect = GitEffect::MergeMetadata {
                    document_id: self.document.document_id,
                    old: (merge.old != ZERO_OID).then(|| merge.old.clone()),
                    new: merge.new.clone(),
                    graph: jsonld.clone(),
                    location: (self.target.as_ref()).map(|target| target.location().clone()),
                };
                let actor = merge.user_id;
                self.graph = jsonld;
                self.version = version;
                self.step = MergeStep::Merge;
                Ok(Next::Call(git_call(effect, actor)))
            }
            MergeStep::Merge => match git_event(result)? {
                GitEvent::MetadataMerged(Ok(merged)) => {
                    self.merged = merged;
                    match self.checking {
                        true => self.assess(),
                        false => self.store_files(),
                    }
                }
                GitEvent::MetadataMerged(Err(error)) => Err(GitError::Refused(error)),
                _ => Err(GitError::Unavailable),
            },
            MergeStep::Assess => {
                let jsonld = self.merged.take().ok_or(IoError::Unfinished)?;
                assess_answer(result, self.document.document_id, &jsonld)?;
                Ok(Next::Done(()))
            }
            MergeStep::Store => {
                let (target, stored) = result.child::<dataset::StoredFiles, GitError>()??;
                self.unstored = stored.is_some() && !target.stores();
                self.target = Some(target);
                self.update(stored)
            }
            MergeStep::Update => match result.child::<Document, UpdateDocumentError>()? {
                Ok(_) => Ok(Next::Done(())),
                Err(UpdateDocumentError::GraphChanged) => self.export(),
                Err(UpdateDocumentError::MetadataError(error)) if is_final(&error) => {
                    // A Profile can ask for the address of each file; the pushed metadata still counts.
                    if std::mem::take(&mut self.unstored) {
                        let document_id = self.document.document_id;
                        warn!(%document_id, %error, "Pushed files stay unnamed");
                        return self.update(None);
                    }
                    Err(GitError::Refused(error.to_string()))
                }
                Err(error) => {
                    let document_id = self.document.document_id;
                    warn!(%document_id, %error, "Pushed metadata waits");
                    Err(GitError::Unavailable)
                }
            },
        }
    }
}

impl ApplyMergeOperation {
    fn export(&mut self) -> MergeTurn {
        if self.attempts >= MERGE_ATTEMPTS {
            return Err(GitError::Stale);
        }
        self.attempts += 1;
        self.step = MergeStep::Export;
        Ok(Next::Call(metadata_call(MetadataEffect::ExportVersioned {
            graph_iri: self.document.graph_iri.clone(),
        })))
    }

    fn assess(&mut self) -> MergeTurn {
        let Some(jsonld) = self.merged.take() else {
            return Ok(Next::Done(()));
        };
        let jsonld = match &self.target {
            Some(target) => target.named(&jsonld)?,
            None => jsonld,
        };
        self.step = MergeStep::Assess;
        let assess = assess_call(self.node.node(), &self.document, &jsonld);
        self.merged = Some(jsonld);
        Ok(Next::Call(assess))
    }

    /// Pushed files are stored and named by content even when no metadata changed.
    fn store_files(&mut self) -> MergeTurn {
        let Some(target) = self.target.take() else {
            return self.update(None);
        };
        let graph = self.merged.as_deref().unwrap_or(&self.graph);
        let store = dataset::store_files(&self.node, &self.document, &self.merge, target, graph);
        self.step = MergeStep::Store;
        Ok(Next::Call(IoCall::child(store)))
    }

    fn update(&mut self, stored: Option<String>) -> MergeTurn {
        let Some(jsonld) = stored.or_else(|| self.merged.take()) else {
            return Ok(Next::Done(()));
        };
        let node_id = self.node.node().ok_or(GitError::Unavailable)?;
        let document = &self.document;
        let operation = UpdateDocumentOperation::new(UpdateDocumentConfig {
            actor: Actor {
                node_id,
                user_id: self.merge.user_id,
                realm_id: document.realm_id,
            },
            group_id: document.group_id,
            document_id: document.document_id,
            public: None,
            mutation: UpdateDocumentMutation::ReplaceRoCrate { jsonld },
            expected_revision: None,
        })
        .with_expected_graph(self.version.clone());
        self.step = MergeStep::Update;
        let update = UpdateEntryOperation::new(operation, Some(node_id));
        Ok(Next::Call(IoCall::child(update)))
    }
}

#[cfg(test)]
mod tests {
    use super::super::testing::{
        self, answered, asks_child, asks_store, child, dataset, git_node, ran,
    };
    use super::*;
    use aruna_core::git::GitAnswer;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_runner::driver::{DriverContext, drive};

    // Rows sort by the order the store handed out, whatever the commit ids are.
    #[test]
    fn rows_keep_order() {
        let merge = |new: char| PendingMerge {
            user_id: aruna_core::user::id::UserId::new(Ulid::from(1), RealmId([1; 32])),
            old: ZERO_OID.into(),
            new: new.to_string().repeat(40),
        };
        let document = Ulid::from(9);
        let keys: Vec<_> = ['f', 'a', 'c']
            .into_iter()
            .enumerate()
            .map(|(sequence, new)| {
                let row = entry(document, Ulid::from(sequence as u128), &merge(new));
                row.expect("row").1.to_vec()
            })
            .collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
    }

    #[tokio::test]
    async fn drain_reads_all() {
        let context = DriverContext {
            storage_handle: aruna_storage::storage::memory::MemoryStorage::open(),
            net_handle: None,
            blob_handle: None,
            graph_handle: None,
            task_handle: None,
            compute_handle: None,
            outbound_handle: None,
            vfs_handle: None,
            jobs_runtime: None,
            query_handle: None,
        };
        let merge = PendingMerge {
            user_id: aruna_core::user::id::UserId::new(Ulid::from(1), RealmId([1; 32])),
            old: ZERO_OID.into(),
            new: "a".repeat(40),
        };
        // More rows than one storage page, as a backlog of blocked documents would leave.
        let rows: Vec<_> = (0..1100u128)
            .map(|id| entry(Ulid::from(id), Ulid::from(id), &merge).expect("row"))
            .collect();
        let keys: Vec<_> = rows.iter().map(|row| row.1.to_vec()).collect();
        drive(records::commit(rows, &Default::default()), &context)
            .await
            .expect("commit");
        let read = drive(
            records::prefixed::<PendingMerge>(PENDING, Vec::new()),
            &context,
        )
        .await
        .expect("read");
        assert_eq!(read.into_iter().map(|row| row.0).collect::<Vec<_>>(), keys);
    }

    fn merge() -> PendingMerge {
        PendingMerge {
            user_id: testing::auth().user_id,
            old: ZERO_OID.into(),
            new: "a".repeat(40),
        }
    }

    fn rows() -> IoResult {
        child(Ok::<PendingRows, GitError>(vec![(vec![1; 32], merge())]))
    }

    fn applying() -> ApplyPendingOperation {
        let mut run = apply(&git_node(), &dataset());
        assert!(asks_child(&run.first()));
        assert!(asks_child(&run.next(rows())));
        run
    }

    // An applied merge loses its row, and the pass ends with the last one.
    #[test]
    fn applied_row_removed() {
        let mut run = applying();
        assert!(asks_child(&run.next(child(Ok::<(), GitError>(())))));
        assert_eq!(run.step, ApplyStep::Remove);
        assert_eq!(run.next(child(Ok::<(), GitError>(()))), Ok(Next::Done(())));
    }

    // Metadata the document refuses cannot succeed later, so its row goes too.
    #[test]
    fn refused_row_dropped() {
        let mut run = applying();
        let refused = GitError::Refused("invalid".to_string());
        assert!(asks_child(&run.next(child(Err::<(), _>(refused)))));
        assert_eq!(run.step, ApplyStep::Remove);
    }

    // Later merges build on this one, so a passing failure stops the pass.
    #[test]
    fn failure_keeps_order() {
        let failed = child(Err::<(), _>(GitError::Unavailable));
        assert_eq!(applying().next(failed), Err(GitError::Unavailable));
        // A full group has room again later, so its merge is never dropped.
        let full = || GitError::WriteRefused("full".to_string());
        assert_eq!(applying().next(child(Err::<(), _>(full()))), Err(full()));
    }

    fn exported() -> IoResult {
        let event = MetadataEvent::VersionedExport {
            graph_iri: "graph".to_string(),
            jsonld: "{}".to_string(),
            version: "v1".to_string(),
        };
        IoResult::Event(Box::new(aruna_core::events::Event::Metadata(event)))
    }

    /// A merge stepped to the answer of its Git metadata merge.
    fn merging() -> ApplyMergeOperation {
        let mut run = apply_merge(&git_node(), &dataset(), merge());
        assert!(asks_child(&run.first()));
        let arc = child(Ok::<Option<PushTarget>, GitError>(None));
        assert!(run.next(arc).is_ok());
        assert!(asks_store(&run.next(exported())));
        run
    }

    #[test]
    fn merge_needs_node() {
        let mut run = apply_merge(&GitNode::default(), &dataset(), merge());
        assert_eq!(run.first(), Err(GitError::Unavailable));
    }

    // Nothing to change in the graph ends the merge.
    #[test]
    fn unchanged_graph_done() {
        let same = ran(GitEvent::MetadataMerged(Ok(None)));
        assert_eq!(merging().next(same), Ok(Next::Done(())));
    }

    #[test]
    fn git_refusal_final() {
        let refused = ran(GitEvent::MetadataMerged(Err("conflict".to_string())));
        let expected = GitError::Refused("conflict".to_string());
        assert_eq!(merging().next(refused), Err(expected));
    }

    fn refused() -> IoResult {
        let error = MetadataError::ProfileValidation(Vec::new());
        child(Err::<MetadataProfilePreview, _>(error))
    }

    // A check ends at the verdict on the merged metadata, before a file is stored.
    #[test]
    fn check_stops_early() {
        let check = || {
            let mut run = merging();
            run.checking = true;
            let merged = ran(GitEvent::MetadataMerged(Ok(Some("{}".to_string()))));
            assert!(asks_child(&run.next(merged)));
            assert_eq!(run.step, MergeStep::Assess);
            run
        };
        assert!(matches!(check().next(refused()), Err(GitError::Refused(_))));
        // A Profile that cannot be read now is no verdict.
        let busy = MetadataError::Backend("busy".to_string());
        let busy = child(Err::<MetadataProfilePreview, _>(busy));
        assert_eq!(check().next(busy), Err(GitError::Unavailable));
    }

    // A graph that moved is merged again, and only a few times.
    #[test]
    fn moved_graph_retries() {
        let mut run = merging();
        let merged = ran(GitEvent::MetadataMerged(Ok(Some("{}".to_string()))));
        assert!(asks_child(&run.next(merged)));
        let moved = || child(Err::<Document, _>(UpdateDocumentError::GraphChanged));
        assert!(run.next(moved()).is_ok());
        assert_eq!(run.step, MergeStep::Export);
        run.attempts = MERGE_ATTEMPTS;
        run.step = MergeStep::Update;
        assert_eq!(run.next(moved()), Err(GitError::Stale));
    }

    // A Profile that asks for the address of every file refuses changed files named as new, but
    // not the rest of the push.
    #[test]
    fn refused_names_dropped() {
        let mut run = merging();
        run.step = MergeStep::Update;
        run.merged = Some("{}".to_string());
        run.unstored = true;
        let refused = || {
            let error = MetadataError::InvalidInput("contentUrl is missing".to_string());
            child(Err::<Document, _>(UpdateDocumentError::MetadataError(
                error,
            )))
        };
        assert!(asks_child(&run.next(refused())));
        assert_eq!(run.merged, None);
        assert!(matches!(run.next(refused()), Err(GitError::Refused(_))));
    }

    // A node without a Git store has nothing to drain.
    #[test]
    fn drain_needs_store() {
        let mut run = drain_merges(&git_node());
        assert!(asks_store(&run.first()));
        let none = answered(GitAnswer::Failed("no store".to_string()));
        assert_eq!(run.next(none), Ok(Next::Done(())));
    }

    // Each document with waiting merges is refreshed once.
    #[test]
    fn drain_refreshes_documents() {
        let mut run = drain_merges(&git_node());
        run.first().unwrap();
        assert!(asks_child(
            &run.next(answered(GitAnswer::Configured(false)))
        ));
        let key = dataset().document_id.to_bytes().to_vec();
        let found = vec![(key.clone(), merge()), (key, merge())];
        let listed = child(Ok::<PendingRows, GitError>(found));
        assert!(asks_child(&run.next(listed)));
        assert!(run.documents.is_empty());
        let document = child(Ok::<_, StorageReadError>(Some(dataset())));
        assert!(asks_child(&run.next(document)));
        assert_eq!(run.step, DrainStep::Refresh);
        assert_eq!(run.next(child(Ok::<(), GitError>(()))), Ok(Next::Done(())));
    }

    // One document whose refresh fails or a short key row does not stop later documents.
    #[test]
    fn drain_skips_failed() {
        let mut run = drain_merges(&git_node());
        run.first().unwrap();
        run.next(answered(GitAnswer::Configured(false))).unwrap();
        let first = Ulid::from(1);
        let second = Ulid::from(2);
        let found = vec![
            (vec![1, 2], merge()),
            (first.to_bytes().to_vec(), merge()),
            (second.to_bytes().to_vec(), merge()),
        ];
        assert!(asks_child(
            &run.next(child(Ok::<PendingRows, GitError>(found)))
        ));
        let document = child(Ok::<_, StorageReadError>(Some(dataset())));
        assert!(asks_child(&run.next(document)));
        let failed = child(Err::<(), GitError>(GitError::Unavailable));
        assert!(asks_child(&run.next(failed)));
        assert_eq!(run.step, DrainStep::Document);
        let document = child(Ok::<_, StorageReadError>(Some(dataset())));
        assert!(asks_child(&run.next(document)));
        assert_eq!(run.next(child(Ok::<(), GitError>(()))), Ok(Next::Done(())));
    }
}
