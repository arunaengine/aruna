//! Owns the device's two-way synced folders and drives the repeated reconcile passes.
//! Local files form a read-only bucket the realm node pulls from, and local data wins.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub mod actions;
pub mod download;
pub mod folders;
pub mod materialize;
pub mod outbox;
pub mod pull;
pub mod reconcile;
pub mod remove;
pub mod repository;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{SYNC_UPLOAD_KEYSPACE, SYNCED_FOLDER_KEYSPACE};
use aruna_core::operation::{HoldScope, Operation};
use aruna_core::rows::{outside_answer, outside_call};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::synced_folder::{
    FolderMode, FolderState, Observed, RemoteBinding, RemoteHead, SyncListCursor, SyncPageLimit,
    SyncRefusal, SyncVersionPage, SyncedFolder,
};
use aruna_core::task::TaskKey;
use aruna_core::types::Key;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::device::sync_status::ArmTimerOperation;
use crate::replication::managed_read::LocalUserOperation;
use crate::staging::offer::root_guard::RootGuard;
use crate::staging::offer::run::offer_directory;
use crate::staging::offered_directory::{
    OfferDirectoryInput, OfferDirectoryResult, OfferedDirectoryError,
};

use download::ApplyDownloadsOperation;
use folders::bind::RequestVersionsOperation;
use folders::reads::{SyncedPath, read_bound, synced_paths};
use folders::{FolderError, OwnedFolderOperation, store_progress};
use reconcile::{ReconcileError, ReconcileFolderOperation, ReconcileInput, ReconcilePlan};
use repository::SYNC_PAGE_SIZE;

/// Delay before the next pass when every folder is settled.
pub const RECONCILE_IDLE_AFTER: Duration = Duration::from_secs(30);

/// Delay before a deferred pass looks for the realm again.
pub const RECONCILE_RETRY_AFTER: Duration = Duration::from_secs(15);

/// Delay between passes while a folder still has work.
pub const RECONCILE_CONTINUE_AFTER: Duration = Duration::from_millis(250);

/// Remote heads one pass holds in memory. A folder beyond this converges over
/// several passes instead of building one unbounded listing.
const MAX_REMOTE_HEADS: usize = 16_384;

#[derive(Debug, Error, PartialEq)]
pub enum ReconcileFolderError {
    #[error(transparent)]
    Sweep(#[from] OfferedDirectoryError),
    #[error("the realm node refused the folder sync: {0:?}")]
    Refused(SyncRefusal),
    #[error("the realm node is unreachable: {0}")]
    Unreachable(String),
    #[error("could not decide the folder: {0}")]
    Decide(#[from] ReconcileError),
    #[error("the folder sync is unavailable")]
    Unavailable,
}

impl From<IoError> for ReconcileFolderError {
    fn from(_: IoError) -> Self {
        Self::Unavailable
    }
}

impl ReconcileFolderError {
    /// The owner-facing reason, naming the remote the folder is bound to.
    pub fn describe(&self, remote: &RemoteBinding) -> String {
        match self {
            Self::Refused(SyncRefusal::NotFound) => format!(
                "the bucket \"{}\" does not exist on node {}",
                remote.bucket, remote.node_id
            ),
            Self::Refused(SyncRefusal::Unauthorized | SyncRefusal::Forbidden) => {
                format!("access to bucket \"{}\" is forbidden", remote.bucket)
            }
            Self::Unreachable(reason) => {
                format!("node {} is unreachable: {reason}", remote.node_id)
            }
            other => other.to_string(),
        }
    }
}

/// Held by a folder's pass, binding or cleanup for its whole run, so an unbind waits for a pass
/// in flight. Folders share 64 shards of it.
pub fn folder_scope(folder_id: Ulid) -> HoldScope {
    HoldScope::FolderPass(folder_id.to_bytes()[15] % 64)
}

/// Reconciles one folder: observes the directory, lists the realm heads, decides every entry,
/// then writes what the decisions allow, holding the folder's pass scope.
pub fn folder_pass(ids: Option<(NodeId, RealmId)>, folder: SyncedFolder) -> FolderPassOperation {
    let ids = ids.map(|(node_id, realm_id)| (realm_id, node_id));
    FolderPassOperation {
        now_ms: 0,
        ids,
        stored: folder.clone(),
        folder,
        step: PassStep::Current,
        local: BTreeMap::new(),
        removed: BTreeSet::new(),
        view: RemoteView::default(),
        pages: VecDeque::new(),
        plan: ReconcilePlan::default(),
        failure: None,
    }
}

#[derive(Debug, PartialEq)]
pub struct FolderPassOperation {
    ids: Option<(RealmId, NodeId)>,
    folder: SyncedFolder,
    stored: SyncedFolder,
    step: PassStep,
    local: BTreeMap<String, Observed>,
    /// Synced paths a complete walk of an upload-only folder no longer saw.
    removed: BTreeSet<String>,
    view: RemoteView,
    pages: VecDeque<Vec<String>>,
    plan: ReconcilePlan,
    failure: Option<ReconcileFolderError>,
    now_ms: u64,
}

/// What the pending call of a folder pass answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PassStep {
    Current,
    Sweep,
    Bases,
    Heads,
    Decide,
    Download,
    Store,
    Arm,
    StoreFailure,
}

type PassTurn = Result<Next<ReconcilePlan>, ReconcileFolderError>;

impl Operation for FolderPassOperation {
    type Output = ReconcilePlan;
    type Error = ReconcileFolderError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn hold_scope(&self) -> Option<HoldScope> {
        Some(folder_scope(self.folder.folder_id))
    }

    fn first(&mut self) -> PassTurn {
        let folder_id = self.folder.folder_id;
        Ok(Next::Call(match self.ids {
            Some(ids) => IoCall::child(OwnedFolderOperation::new(ids, folder_id)),
            None => IoCall::child(read_bound(folder_id)),
        }))
    }

    fn next(&mut self, result: IoResult) -> PassTurn {
        match self.step {
            // A folder unbound or paused since the pass listed it is left alone.
            PassStep::Current => match result.child::<SyncedFolder, FolderError>()? {
                Ok(current) if current.state == FolderState::Active => {
                    self.folder.created_by = current.created_by;
                    self.sweep()
                }
                _ => self.finish(),
            },
            PassStep::Sweep => {
                match result.child::<OfferDirectoryResult, OfferedDirectoryError>()? {
                    Ok(sweep) => self.swept(sweep),
                    Err(error) => self.fail(error.into()),
                }
            }
            PassStep::Bases => match result.child::<Vec<SyncedPath>, FolderError>()? {
                Ok(paths) => {
                    self.removed = (paths.into_iter())
                        .map(|path| path.0)
                        .filter(|path| !self.local.contains_key(path))
                        .collect();
                    self.decide_all()
                }
                Err(_) => self.fail(ReconcileFolderError::Unavailable),
            },
            PassStep::Heads => match result.child::<RemoteView, ReconcileFolderError>()? {
                Ok(view) => {
                    self.view = view;
                    self.decide_all()
                }
                Err(error) => self.fail(error),
            },
            PassStep::Decide => match result.child::<ReconcilePlan, ReconcileError>()? {
                Ok(page) => {
                    self.plan.absorb(page);
                    self.decide_next()
                }
                Err(error) => self.fail(error.into()),
            },
            PassStep::Download => {
                self.plan.uploads += result.child::<usize, IoError>()?.unwrap_or_default();
                self.store()
            }
            PassStep::Store => {
                let stored = result.child::<SyncedFolder, FolderError>()?;
                stored.map_err(|_| ReconcileFolderError::Unavailable)?;
                if self.plan.uploads == 0 && !self.plan.postponed {
                    return self.finish();
                }
                self.step = PassStep::Arm;
                let arm = ArmTimerOperation::new(TaskKey::DrainUploadOutbox);
                Ok(Next::Call(IoCall::child(arm)))
            }
            PassStep::Arm => {
                result.child::<(), IoError>()?.ok();
                self.finish()
            }
            PassStep::StoreFailure => {
                if let Err(error) = result.child::<SyncedFolder, FolderError>()? {
                    let folder = self.folder.folder_id;
                    warn!(%folder, reason = %error, "Could not store the folder error");
                }
                Err(self
                    .failure
                    .take()
                    .unwrap_or(ReconcileFolderError::Unavailable))
            }
        }
    }
}

impl FolderPassOperation {
    fn realm_id(&self) -> Result<RealmId, IoError> {
        (self.ids.map(|(realm_id, _)| realm_id)).ok_or(IoError::Unfinished)
    }

    /// Stops the pass and stores why on the folder row.
    fn fail(&mut self, error: ReconcileFolderError) -> PassTurn {
        self.stored.last_error = Some(error.describe(&self.folder.remote));
        self.stored.last_error_ms = Some(self.now_ms);
        self.failure = Some(error);
        self.step = PassStep::StoreFailure;
        Ok(Next::Call(IoCall::child(store_progress(&self.stored))))
    }

    fn sweep(&mut self) -> PassTurn {
        let Some((realm_id, node_id)) = self.ids else {
            return self.fail(ReconcileFolderError::Unavailable);
        };
        let folder = &self.folder;
        let mut offer = offer_directory(OfferDirectoryInput {
            bucket: folder.local_bucket.clone(),
            root: folder.root.clone(),
            group_id: folder.group_id,
            realm_id,
            node_id,
            user_id: folder.created_by,
        });
        offer.recover_kept = folder.mode != FolderMode::UploadOnly;
        offer.guard = Some(RootGuard {
            folder_id: folder.folder_id,
        });
        self.step = PassStep::Sweep;
        Ok(Next::Call(IoCall::child(offer)))
    }

    fn swept(&mut self, sweep: OfferDirectoryResult) -> PassTurn {
        self.stored.observed_files = sweep.files as u64;
        self.local = (sweep.observed.into_iter())
            .map(|file| {
                let observed = Observed {
                    fingerprint: file.fingerprint,
                    size: file.size,
                    blake3: None,
                    modified_at_ms: file.modified_at_ms,
                    version_id: Some(file.version_id),
                    stat: file.stat,
                };
                (file.relative, observed)
            })
            .collect();
        // Only a complete walk gets here, so a synced path it did not see was removed locally.
        if self.folder.mode == FolderMode::UploadOnly {
            self.step = PassStep::Bases;
            let bases = synced_paths(self.folder.folder_id);
            return Ok(Next::Call(IoCall::child(bases)));
        }
        let auth = AuthContext {
            user_id: self.folder.created_by,
            realm_id: self.realm_id()?,
            path_restrictions: None,
            session: None,
        };
        self.step = PassStep::Heads;
        let heads = RemoteHeadsOperation::new(&self.folder, auth);
        Ok(Next::Call(IoCall::child(heads)))
    }

    /// Splits the keys this pass may judge into pages. It never judges a key it did not list:
    /// that is how a folder larger than one listing converges without inventing deletions.
    fn decide_all(&mut self) -> PassTurn {
        let mut keys: Vec<String> = (self.local.keys())
            .chain(self.view.heads.keys())
            .chain(self.removed.iter())
            .filter(|key| self.view.covers(key))
            .cloned()
            .collect();
        keys.sort();
        keys.dedup();
        self.pages = keys
            .chunks(SYNC_PAGE_SIZE)
            .map(<[String]>::to_vec)
            .collect();
        self.plan.truncated = self.view.next_cursor.is_some();
        self.decide_next()
    }

    fn decide_next(&mut self) -> PassTurn {
        let Some(page) = self.pages.pop_front() else {
            return self.download();
        };
        let input = ReconcileInput {
            folder: self.folder.clone(),
            local: subset(&self.local, &page),
            remote: subset(&self.view.heads, &page),
            removed: (page.iter())
                .filter(|key| self.removed.contains(*key))
                .cloned()
                .collect(),
            now_ms: self.now_ms,
        };
        self.step = PassStep::Decide;
        let node = self.ids.map(|(realm_id, node_id)| (node_id, realm_id));
        let decide = ReconcileFolderOperation::new(input).on_node(node);
        Ok(Next::Call(IoCall::child(decide)))
    }

    fn download(&mut self) -> PassTurn {
        let downloads = std::mem::take(&mut self.plan.downloads);
        let apply = ApplyDownloadsOperation::new(self.realm_id()?, self.folder.clone(), downloads);
        self.step = PassStep::Download;
        Ok(Next::Call(IoCall::child(apply)))
    }

    fn store(&mut self) -> PassTurn {
        self.stored.last_reconcile_ms = Some(self.now_ms);
        self.stored.last_error = None;
        self.stored.last_error_ms = None;
        self.stored.list_cursor = self.view.next_cursor.take();
        self.step = PassStep::Store;
        Ok(Next::Call(IoCall::child(store_progress(&self.stored))))
    }

    fn finish(&mut self) -> PassTurn {
        Ok(Next::Done(std::mem::take(&mut self.plan)))
    }
}

/// Which device timers a starting node arms.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SyncTimers {
    pub folders: bool,
    pub uploads: bool,
}

/// Finds the device timers to arm. The folder pass is armed for a bound folder and on every
/// device, because it is also the beat a device fetches the realm-wide documents on.
pub fn sync_timers(ids: Option<(NodeId, RealmId)>) -> SyncTimersOperation {
    SyncTimersOperation {
        realm_id: ids.map(|(_, realm_id)| realm_id),
        step: TimerStep::Folders,
        timers: SyncTimers::default(),
    }
}

#[derive(Debug, PartialEq)]
pub struct SyncTimersOperation {
    realm_id: Option<RealmId>,
    step: TimerStep,
    timers: SyncTimers,
}

/// What the pending call of finding the timers answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TimerStep {
    Folders,
    Device,
    Uploads,
}

type TimerTurn = Result<Next<SyncTimers>, IoError>;

impl Operation for SyncTimersOperation {
    type Output = SyncTimers;
    type Error = IoError;

    fn first(&mut self) -> TimerTurn {
        Ok(Next::Call(any_row(SYNCED_FOLDER_KEYSPACE)))
    }

    fn next(&mut self, result: IoResult) -> TimerTurn {
        match self.step {
            TimerStep::Folders => {
                self.timers.folders = has_row(result);
                match self.realm_id.filter(|_| !self.timers.folders) {
                    Some(realm_id) => {
                        self.step = TimerStep::Device;
                        let local = LocalUserOperation::new(realm_id);
                        Ok(Next::Call(IoCall::child(local)))
                    }
                    None => self.uploads(),
                }
            }
            TimerStep::Device => {
                self.timers.folders = result.child::<bool, IoError>()?.unwrap_or(false);
                self.uploads()
            }
            TimerStep::Uploads => {
                self.timers.uploads = has_row(result);
                Ok(Next::Done(self.timers))
            }
        }
    }
}

impl SyncTimersOperation {
    fn uploads(&mut self) -> TimerTurn {
        self.step = TimerStep::Uploads;
        Ok(Next::Call(any_row(SYNC_UPLOAD_KEYSPACE)))
    }
}

/// Every current head under the folder's bound prefix, as bounded pages served by the folder's
/// realm node with the owner's authority.
#[derive(Debug, PartialEq)]
struct RemoteHeadsOperation {
    remote: RemoteBinding,
    auth: AuthContext,
    cursor: Option<SyncListCursor>,
    view: RemoteView,
}

type HeadsTurn = Result<Next<RemoteView>, ReconcileFolderError>;

impl Operation for RemoteHeadsOperation {
    type Output = RemoteView;
    type Error = ReconcileFolderError;

    fn first(&mut self) -> HeadsTurn {
        self.page()
    }

    fn next(&mut self, result: IoResult) -> HeadsTurn {
        let page = result.child::<SyncVersionPage, ReconcileFolderError>()??;
        let (heads, next) = page.into_parts();
        for head in heads {
            self.view.boundary = Some(head.relative.clone());
            // A folder marker is no file. The device makes the folder with the first file in it.
            if !head.relative.is_empty() && !head.relative.ends_with('/') {
                self.view.heads.insert(head.relative.clone(), head);
            }
        }
        // A folder past the in-memory bound stops here and resumes next pass; the boundary
        // keeps this pass from judging the keys it never saw.
        if self.view.heads.len() >= MAX_REMOTE_HEADS || next.is_none() {
            return self.close(next);
        }
        self.cursor = next;
        self.page()
    }
}

impl RemoteHeadsOperation {
    fn new(folder: &SyncedFolder, auth: AuthContext) -> Self {
        let cursor = folder.list_cursor.clone();
        let resume_after =
            (cursor.as_ref()).and_then(|cursor| folder.remote.relative_path(&cursor.key));
        Self {
            remote: folder.remote.clone(),
            auth,
            cursor,
            view: RemoteView {
                resume_after,
                ..RemoteView::default()
            },
        }
    }

    fn page(&mut self) -> HeadsTurn {
        let page = RequestVersionsOperation::new(
            (&self.remote, self.auth.clone()),
            self.cursor.take(),
            SyncPageLimit::default(),
        );
        Ok(Next::Call(IoCall::child(page)))
    }

    fn close(&mut self, next: Option<SyncListCursor>) -> HeadsTurn {
        let bound = self.view.boundary.as_deref();
        let next = next.map(|next| match (next.version_id, bound) {
            // Such a cursor starts at its key, but a pass judges only the names after its cursor.
            (Some(version_id), Some(bound)) if version_id.is_nil() => SyncListCursor {
                key: self.remote.remote_key(bound),
                version_id: None,
            },
            _ => next,
        });
        close_window(&mut self.view, next);
        Ok(Next::Done(std::mem::take(&mut self.view)))
    }
}

/// What one pass listed of the realm side, and the window it may decide about.
#[derive(Debug, Default, PartialEq)]
struct RemoteView {
    heads: BTreeMap<String, RemoteHead>,
    /// Exclusive lower bound this pass resumed from.
    resume_after: Option<String>,
    /// Inclusive upper bound the listing reached, when it was cut short.
    boundary: Option<String>,
    /// Where the next pass resumes. `None` restarts from the beginning.
    next_cursor: Option<SyncListCursor>,
}

impl RemoteView {
    /// Whether this pass listed far enough to decide about `key`.
    fn covers(&self, key: &str) -> bool {
        self.resume_after.as_deref().is_none_or(|after| key > after)
            && self.boundary.as_deref().is_none_or(|bound| key <= bound)
    }
}

fn subset<T: Clone>(source: &BTreeMap<String, T>, keys: &[String]) -> BTreeMap<String, T> {
    keys.iter()
        .filter_map(|key| source.get_key_value(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Asks for one row of a keyspace; a failed read counts as an empty one.
fn any_row(space: &'static str) -> IoCall {
    outside_call(IoCall::Page {
        space,
        prefix: Key::from(Vec::new()),
        after: None,
        limit: 1,
    })
}

fn has_row(result: IoResult) -> bool {
    (outside_answer(result).and_then(IoResult::page)).is_ok_and(|(rows, _)| !rows.is_empty())
}

/// Closes one listing window. An exhausted listing covers every remaining key,
/// so its boundary clears and the next pass starts over instead of repeating
/// exactly this window.
fn close_window(view: &mut RemoteView, next: Option<SyncListCursor>) {
    if next.is_none() {
        view.boundary = None;
    }
    view.next_cursor = next;
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    #[test]
    fn recovery_obeys_mode() {
        use aruna_core::calls::ChildOutcome;
        use aruna_core::effects::{Effect, StagingSourceEffect};

        for mode in [
            FolderMode::TwoWay,
            FolderMode::DownloadOnly,
            FolderMode::UploadOnly,
        ] {
            let mut folder = reconcile::pure_tests::folder();
            folder.mode = mode;
            let ids = Some((folder.remote.node_id, folder.created_by.realm_id));
            let mut pass = folder_pass(ids, folder.clone());
            pass.first().unwrap();
            let current = ChildOutcome::new(Ok::<_, FolderError>(folder));
            let Next::Call(IoCall::Child(mut offer)) = pass.next(IoResult::Child(current)).unwrap()
            else {
                panic!("an active folder offers its directory");
            };
            let mut opening = offer.start();
            let [Effect::SubOperation(check)] = opening.as_mut_slice() else {
                panic!("the offer checks the root before listing it");
            };
            match check.start().first().and_then(Effect::as_staging) {
                Some(StagingSourceEffect::Check { .. }) => {
                    assert_eq!(mode, FolderMode::UploadOnly)
                }
                Some(StagingSourceEffect::PrepareFolder { .. }) => {
                    assert_ne!(mode, FolderMode::UploadOnly)
                }
                _ => panic!("expected a folder check"),
            }
        }
    }

    /// An upload-only pass that walked `seen` completely and now pages its synced base paths.
    fn swept_pass(seen: &[String]) -> FolderPassOperation {
        use aruna_core::calls::ChildOutcome;

        use crate::staging::offered_directory::ObservedFile;

        let mut folder = reconcile::pure_tests::folder();
        folder.mode = FolderMode::UploadOnly;
        let ids = Some((folder.remote.node_id, folder.created_by.realm_id));
        let mut pass = folder_pass(ids, folder.clone());
        pass.first().unwrap();
        let current = ChildOutcome::new(Ok::<_, FolderError>(folder));
        pass.next(IoResult::Child(current)).unwrap();
        let observed = (seen.iter())
            .map(|relative| ObservedFile {
                relative: relative.clone(),
                fingerprint: "5-1-1-1".to_string(),
                size: 5,
                modified_at_ms: Some(3),
                version_id: Ulid::from_bytes([6u8; 16]),
                stat: None,
            })
            .collect();
        let sweep = OfferDirectoryResult {
            bucket: "folder-x".to_string(),
            files: seen.len(),
            removed: 0,
            observed,
        };
        let swept = ChildOutcome::new(Ok::<_, OfferedDirectoryError>(sweep));
        let bases = pass.next(IoResult::Child(swept)).unwrap();
        assert!(matches!(bases, Next::Call(IoCall::Child(_))));
        assert_eq!(pass.step, PassStep::Bases);
        pass
    }

    /// Every path the pass decides once it read `synced`, the first page through its base reads.
    fn decided_paths(pass: &mut FolderPassOperation, synced: &[String]) -> Vec<String> {
        use aruna_core::calls::ChildOutcome;
        use aruna_core::effects::{Effect, StorageEffect};
        use aruna_core::keyspaces::SYNC_BASE_KEYSPACE;

        let paths = synced.iter().cloned().map(SyncedPath).collect::<Vec<_>>();
        let read = ChildOutcome::new(Ok::<_, FolderError>(paths));
        let Next::Call(IoCall::Child(mut decide)) = pass.next(IoResult::Child(read)).unwrap()
        else {
            panic!("the pass decides a page");
        };
        let mut decided: Vec<String> = (decide.start().iter())
            .flat_map(|effect| match effect {
                Effect::Storage(StorageEffect::BatchRead { reads, .. }) => reads.clone(),
                _ => Vec::new(),
            })
            .filter(|(space, _)| *space == SYNC_BASE_KEYSPACE)
            .filter_map(|(_, key)| repository::key_path(&key[..]))
            .collect();
        decided.extend(pass.pages.iter().flatten().cloned());
        decided
    }

    // A refused upload is tried again later, also when no other file wakes the queue. The same goes
    // for one that became due while its folder was paused.
    #[test]
    fn refused_upload_wakes() {
        use aruna_core::calls::ChildOutcome;
        use reconcile::pure_tests::{refused_plan, waiting_plan};

        let folder = reconcile::pure_tests::folder();
        for (plan, step) in [
            (refused_plan(), PassStep::Arm),
            (waiting_plan(1), PassStep::Arm),
            (waiting_plan(u64::MAX), PassStep::Store),
            (ReconcilePlan::default(), PassStep::Store),
        ] {
            let mut pass = folder_pass(None, folder.clone());
            pass.step = PassStep::Store;
            pass.plan = plan;
            let stored = ChildOutcome::new(Ok::<_, FolderError>(folder.clone()));
            pass.next(IoResult::Child(stored)).unwrap();
            assert_eq!(pass.step, step);
        }
    }

    // A complete walk that no longer sees a synced path decides it, on any page of the folder.
    #[test]
    fn pages_removed_paths() {
        let synced: Vec<String> = (0..300).map(|index| format!("f-{index:03}")).collect();
        let seen: Vec<String> = synced
            .iter()
            .filter(|path| *path != "f-150")
            .cloned()
            .collect();
        let mut pass = swept_pass(&seen);
        let synced = [synced, vec!["g.txt".to_string()]].concat();
        let decided = decided_paths(&mut pass, &synced);
        assert_eq!(decided.len(), 301);
        assert!(decided.iter().any(|item| item == "f-150"));
        assert!(decided.iter().any(|item| item == "g.txt"));
        assert_eq!(
            pass.removed,
            BTreeSet::from(["f-150".to_string(), "g.txt".to_string()])
        );

        // The last file of the folder is gone: the walk sees nothing, the base still names it.
        let mut pass = swept_pass(&[]);
        let decided = decided_paths(&mut pass, &["paper.txt".to_string()]);
        assert_eq!(decided, vec!["paper.txt".to_string()]);
    }

    fn view(boundary: &str) -> RemoteView {
        RemoteView {
            boundary: Some(boundary.to_string()),
            ..RemoteView::default()
        }
    }

    #[test]
    fn covers_range_boundary() {
        // A page may end between two ranges of a distributed bucket. The next pass judges all
        // names after the last file of this one.
        let mut folder = reconcile::pure_tests::folder();
        let auth = AuthContext {
            user_id: folder.created_by,
            realm_id: folder.created_by.realm_id,
            path_restrictions: None,
            session: None,
        };
        let mut first = RemoteHeadsOperation::new(&folder, auth.clone());
        first.view = view("a99999");
        let cursor = SyncListCursor {
            key: folder.remote.remote_key("m"),
            version_id: Some(ulid::Ulid::nil()),
        };
        let Next::Done(listed) = first.close(Some(cursor)).unwrap() else {
            panic!("expected a closed window");
        };
        folder.list_cursor = listed.next_cursor;
        let resumed = RemoteHeadsOperation::new(&folder, auth);
        for (name, covered) in [("a99999", false), ("b", true), ("m", true)] {
            assert_eq!(resumed.view.covers(name), covered, "{name}");
        }
    }

    // The in-memory bound and the listing end can coincide: the window must cover
    // the keys after the last head, and the next pass restarts instead of repeating it.
    #[test]
    fn clears_final_boundary() {
        let mut exhausted = view("m.txt");
        close_window(&mut exhausted, None);
        assert!(exhausted.next_cursor.is_none());
        assert!(exhausted.covers("z.txt"));

        let mut truncated = view("m.txt");
        close_window(
            &mut truncated,
            Some(SyncListCursor {
                key: "m.txt".to_string(),
                version_id: None,
            }),
        );
        assert!(truncated.next_cursor.is_some());
        assert!(!truncated.covers("z.txt"));
        assert!(truncated.covers("a.txt"));
    }

    // A resumed pass never re-decides the keys the previous one already passed.
    #[test]
    fn window_skips_resumed() {
        let resumed = RemoteView {
            resume_after: Some("m.txt".to_string()),
            ..RemoteView::default()
        };
        assert!(!resumed.covers("a.txt"));
        assert!(resumed.covers("z.txt"));
    }
}
