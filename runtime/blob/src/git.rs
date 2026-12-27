//! Executes Git's native HTTP backend in node-local bare repositories.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::git_cache::GitCaches;
use aruna_core::extra_roots::ExtraRoots;
use aruna_core::git::{GitEffect, GitEvent, MAX_GIT_BYTES};
use aruna_core::repo_layout::Layout;
use aruna_core::telemetry::record_stage;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::Semaphore;
use ulid::Ulid;

#[derive(Debug)]
pub struct GitStore {
    root: PathBuf,
    helper: PathBuf,
    /// Held while one effect runs on a repository.
    locks: DocumentLocks,
    /// Held across a projection, snapshot or push of one document, which runs several effects.
    documents: DocumentLocks,
    slots: Semaphore,
    /// The layout of each seen commit; a commit never changes, so the answer stays valid.
    layouts: std::sync::Mutex<lru::LruCache<(ulid::Ulid, String), Layout>>,
    caches: GitCaches,
}

/// Commits whose layout is kept; older answers are read from the repository again.
const LAYOUTS: std::num::NonZeroUsize = std::num::NonZeroUsize::new(4096).unwrap();

/// One async lock per document, created on first use and dropped once nobody holds it.
#[derive(Debug, Default)]
struct DocumentLocks(
    std::sync::Mutex<std::collections::HashMap<Ulid, std::sync::Weak<tokio::sync::Mutex<()>>>>,
);

impl DocumentLocks {
    async fn lock(&self, document_id: Ulid) -> tokio::sync::OwnedMutexGuard<()> {
        self.mutex(document_id).lock_owned().await
    }

    /// The lock when no one holds it, without waiting.
    fn try_lock(&self, document_id: Ulid) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.mutex(document_id).try_lock_owned().ok()
    }

    fn mutex(&self, document_id: Ulid) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        locks.retain(|_, lock| lock.strong_count() > 0);
        match locks.get(&document_id).and_then(std::sync::Weak::upgrade) {
            Some(lock) => lock,
            None => {
                let lock = std::sync::Arc::new(tokio::sync::Mutex::new(()));
                locks.insert(document_id, std::sync::Arc::downgrade(&lock));
                lock
            }
        }
    }
}

impl GitStore {
    pub fn new(root: PathBuf, helper: PathBuf) -> Self {
        Self {
            root,
            helper,
            locks: DocumentLocks::default(),
            documents: DocumentLocks::default(),
            slots: Semaphore::new(2),
            layouts: std::sync::Mutex::new(lru::LruCache::new(LAYOUTS)),
            caches: GitCaches::default(),
        }
    }

    /// What this node remembers about its repositories between operations.
    pub fn caches(&self) -> &GitCaches {
        &self.caches
    }

    /// The stored layout when `revision` is a full commit id seen before.
    fn known_layout(&self, document_id: ulid::Ulid, revision: &str) -> Option<Layout> {
        let full = revision.len() == 40 && revision.bytes().all(|byte| byte.is_ascii_hexdigit());
        if !full {
            return None;
        }
        let mut layouts = self.layouts.lock().ok()?;
        layouts.get(&(document_id, revision.to_string())).copied()
    }

    /// Serializes projection, snapshots and pushes of one document on this node.
    pub async fn lock(&self, document_id: ulid::Ulid) -> tokio::sync::OwnedMutexGuard<()> {
        time_stage("git_document_lock", self.documents.lock(document_id)).await
    }

    /// Waits from blocking code for the lock every effect on repository `id` runs under.
    pub fn hold_repository(&self, id: Ulid) -> tokio::sync::OwnedMutexGuard<()> {
        self.locks.mutex(id).blocking_lock_owned()
    }

    /// The document lock when it is free; reads use it to avoid waiting for a running snapshot.
    pub fn try_lock(&self, document_id: ulid::Ulid) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.documents.try_lock(document_id)
    }

    /// Whether the local repository still has the required files and settings.
    pub async fn configured(&self, id: ulid::Ulid) -> bool {
        configured(&self.root.join(format!("{id}.git")), &self.helper).await
    }

    pub async fn execute(
        &self,
        effect: GitEffect,
        actor: aruna_core::user::id::UserId,
    ) -> std::io::Result<GitEvent> {
        if let GitEffect::Layout {
            document_id,
            revision,
        } = &effect
            && let Some(layout) = self.known_layout(*document_id, revision)
        {
            return Ok(GitEvent::Layout(Some(layout)));
        }
        let id = match &effect {
            GitEffect::Initialize(id) | GitEffect::Refs(id) | GitEffect::Imported(id) => *id,
            GitEffect::Generate { snapshot, .. } | GitEffect::Edit { snapshot, .. } => {
                snapshot.document_id
            }
            GitEffect::Import { document_id, .. }
            | GitEffect::MarkImported { document_id, .. }
            | GitEffect::Resolve { document_id, .. }
            | GitEffect::Peel { document_id, .. }
            | GitEffect::Commits { document_id, .. }
            | GitEffect::MergeBase { document_id, .. }
            | GitEffect::Log { document_id, .. }
            | GitEffect::Diff { document_id, .. }
            | GitEffect::Merge { document_id, .. }
            | GitEffect::MergeMetadata { document_id, .. }
            | GitEffect::Ancestry { document_id, .. }
            | GitEffect::SetRefs { document_id, .. }
            | GitEffect::Pack { document_id, .. }
            | GitEffect::Commit { document_id, .. }
            | GitEffect::Export { document_id, .. }
            | GitEffect::ReadFile { document_id, .. }
            | GitEffect::Layout { document_id, .. } => *document_id,
            GitEffect::Http(request) => request.repository.document_id,
        };
        let _lock = time_stage("git_repository_lock", self.locks.lock(id)).await;
        // Taken after the repository lock, so waiters on one repository keep no slot.
        let _slot = time_stage("git_slot", self.slots.acquire())
            .await
            .map_err(std::io::Error::other)?;
        let repository = self.root.join(format!("{id}.git"));
        let started = std::time::Instant::now();
        let result = match effect {
            GitEffect::Generate { snapshot, refs } => Ok(
                match crate::arc::generate(&repository, snapshot, &refs).await? {
                    Ok((aruna, main)) => GitEvent::Generated { aruna, main },
                    Err(error) => GitEvent::GenerateFailed(error),
                },
            ),
            GitEffect::Resolve { revision, .. } => Ok(GitEvent::Resolved(
                crate::repo::resolve(&repository, &revision).await,
            )),
            GitEffect::Peel { revisions, .. } => crate::repo::peel(&repository, &revisions)
                .await
                .map(GitEvent::Peeled),
            GitEffect::Commits { revisions, .. } => crate::repo::commits(&repository, &revisions)
                .await
                .map(GitEvent::Log),
            GitEffect::MergeBase { first, second, .. } => Ok(GitEvent::Resolved(
                crate::repo::merge_base(&repository, &first, &second).await,
            )),
            GitEffect::Log {
                revision,
                exclude,
                skip,
                limit,
                ..
            } => crate::repo::log(&repository, (&revision, exclude.as_deref()), skip, limit)
                .await
                .map(GitEvent::Log),
            GitEffect::Diff { from, to, .. } => {
                crate::repo::diff(&repository, from.as_deref(), &to)
                    .await
                    .map(GitEvent::Diff)
            }
            GitEffect::Edit {
                head,
                snapshot,
                message,
            } => crate::arc::edit(&repository, &head, snapshot, message)
                .await
                .map(GitEvent::Edited),
            GitEffect::Commit {
                head,
                files,
                message,
                occurred_at_ms,
                ..
            } => crate::arc::commit_files(&repository, &head, files, (message, occurred_at_ms))
                .await
                .map(GitEvent::Edited),
            GitEffect::Merge {
                target,
                source,
                message,
                ..
            } => {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_err(std::io::Error::other)?;
                let occurred_at_ms =
                    u64::try_from(now.as_millis()).map_err(std::io::Error::other)?;
                crate::arc::merge(&repository, id, &target, &source, message, occurred_at_ms)
                    .await
                    .map(GitEvent::Merged)
            }
            GitEffect::MergeMetadata {
                old,
                new,
                graph,
                location,
                ..
            } => crate::arc::merge_metadata(
                &repository,
                (old.as_deref(), &new),
                &graph,
                location.as_ref(),
            )
            .await
            .map(GitEvent::MetadataMerged),
            GitEffect::ReadFile { revision, path, .. } => {
                if revision.starts_with('-') || !aruna_core::git::valid_path(&path) {
                    return Ok(GitEvent::File(None));
                }
                let spec = format!("{revision}:{path}");
                let arguments = ["cat-file", "blob", &spec];
                Ok(GitEvent::File(command(&repository, &arguments).await.ok()))
            }
            GitEffect::Imported(_) => crate::repo::imported(&repository)
                .await
                .map(GitEvent::Imported),
            GitEffect::Import { digest, pack, .. } => {
                crate::repo::import(&repository, &digest, pack)
                    .await
                    .map(|_| GitEvent::Initialized)
            }
            GitEffect::MarkImported { digest, .. } => crate::repo::remember(&repository, &digest)
                .await
                .map(|_| GitEvent::Initialized),
            GitEffect::Refs(_) => crate::repo::refs(&repository).await.map(GitEvent::Refs),
            GitEffect::Ancestry { pairs, .. } => Ok(GitEvent::Ancestry(
                crate::repo::ancestry(&repository, &pairs).await,
            )),
            GitEffect::SetRefs {
                expected, target, ..
            } => crate::repo::set_refs(&repository, &expected, &target)
                .await
                .map(|_| GitEvent::Refs(target)),
            GitEffect::Pack {
                include, exclude, ..
            } => crate::repo::pack(&repository, &include, &exclude)
                .await
                .map(GitEvent::Packed),
            GitEffect::Export { revision, .. } => {
                let result = crate::arc::export(&repository, &revision).await?;
                Ok(GitEvent::Exported(
                    serde_json::to_vec(&result)
                        .map_err(std::io::Error::other)?
                        .into(),
                ))
            }
            GitEffect::Layout { revision, .. } => {
                match crate::repo::resolve(&repository, &revision).await {
                    Some(commit) => {
                        let layout = crate::rocrate::layout(&repository, &commit).await?;
                        if let Ok(mut layouts) = self.layouts.lock() {
                            layouts.put((id, commit), layout);
                        }
                        Ok(GitEvent::Layout(Some(layout)))
                    }
                    None => Ok(GitEvent::Layout(None)),
                }
            }
            GitEffect::Initialize(_) => {
                if configured(&repository, &self.helper).await {
                    return Ok(GitEvent::Initialized);
                }
                tokio::fs::create_dir_all(&self.root).await?;
                let root = tokio::fs::canonicalize(&self.root).await?;
                command(
                    &root,
                    &[
                        "init",
                        "--bare",
                        "--template=",
                        "--object-format=sha1",
                        "--initial-branch=main",
                        &format!("{id}.git"),
                    ],
                )
                .await?;
                tokio::fs::create_dir_all(repository.join("hooks")).await?;
                let hooks = tokio::fs::canonicalize(repository.join("hooks")).await?;
                let hook = hooks.join("pre-receive");
                #[cfg(unix)]
                {
                    if tokio::fs::symlink_metadata(&hook).await.is_ok() {
                        if tokio::fs::read_link(&hook).await? != self.helper {
                            return Err(std::io::Error::other(
                                "repository has a different receive hook",
                            ));
                        }
                    } else {
                        tokio::fs::symlink(&self.helper, &hook).await?;
                    }
                }
                #[cfg(not(unix))]
                return Err(std::io::Error::other("native Git hosting requires Unix"));
                let hooks = hooks
                    .to_str()
                    .ok_or_else(|| std::io::Error::other("invalid hook path"))?;
                for (key, value) in settings(hooks) {
                    command(&repository, &["config", key, value]).await?;
                }
                tokio::fs::write(repository.join("git-daemon-export-ok"), []).await?;
                tokio::fs::write(repository.join(SETTINGS), applied(hooks)).await?;
                Ok(GitEvent::Initialized)
            }
            GitEffect::Http(request) => {
                let mut process = Command::new("git");
                process.arg("http-backend");
                for (key, _) in
                    std::env::vars_os().filter(|(key, _)| key.to_string_lossy().starts_with("GIT_"))
                {
                    process.env_remove(key);
                }
                process
                    .env(
                        "GIT_PROJECT_ROOT",
                        tokio::fs::canonicalize(&self.root).await?,
                    )
                    .env("PATH_INFO", format!("/{id}.git/{}", request.action))
                    .env("REQUEST_METHOD", request.method)
                    .env("QUERY_STRING", request.query)
                    .env("CONTENT_TYPE", request.content_type)
                    .env("HTTP_CONTENT_ENCODING", request.content_encoding)
                    .env("CONTENT_LENGTH", request.body.len().to_string())
                    .env("GIT_PROTOCOL", request.protocol)
                    .env("REMOTE_USER", actor.to_string())
                    .env("ARUNA_GIT_HELPER", &self.helper)
                    .env("ARUNA_GIT_TOKEN", request.token)
                    .env("ARUNA_GIT_LFS_URL", request.lfs_url)
                    .env("ARUNA_GIT_METADATA_URL", request.metadata_url)
                    .env("ARUNA_GIT_PUSH_KEY", request.push_key);
                let output = exchange(process, request.body, true).await?;
                let boundary = output
                    .windows(4)
                    .position(|value| value == b"\r\n\r\n")
                    .ok_or_else(|| std::io::Error::other("invalid Git HTTP response"))?;
                let text =
                    std::str::from_utf8(&output[..boundary]).map_err(std::io::Error::other)?;
                let mut status = 200;
                let mut headers = Vec::new();
                for line in text.lines() {
                    let (key, value) = line
                        .split_once(':')
                        .ok_or_else(|| std::io::Error::other("invalid Git header"))?;
                    if key.eq_ignore_ascii_case("status") {
                        status = value
                            .trim()
                            .split(' ')
                            .next()
                            .unwrap_or("")
                            .parse()
                            .map_err(std::io::Error::other)?;
                    } else {
                        headers.push((key.to_string(), value.trim().to_string()));
                    }
                }
                Ok(GitEvent::Response {
                    status,
                    headers,
                    body: output.slice(boundary + 4..),
                })
            }
        };
        record_stage("git_process", started.elapsed());
        result
    }
}

/// Records the settings last applied, so a configured repository needs no Git process.
const SETTINGS: &str = "aruna-settings";

fn settings(hooks: &str) -> [(&'static str, &str); 8] {
    [
        ("core.hooksPath", hooks),
        ("http.receivepack", "true"),
        ("http.getanyfile", "false"),
        ("receive.fsckObjects", "true"),
        ("receive.denyNonFastForwards", "true"),
        ("core.logAllRefUpdates", "true"),
        // The repository is a cache rebuilt from the replicated records, so it skips disk syncs.
        ("core.fsync", "none"),
        // An automatic repack after a push runs inside the push, under the repository lock.
        ("gc.autoDetach", "false"),
    ]
}

fn applied(hooks: &str) -> String {
    settings(hooks)
        .map(|(key, value)| format!("{key}={value}\n"))
        .concat()
}

/// Whether an earlier setup with the current settings and receive hook is still in place.
async fn configured(repository: &Path, helper: &Path) -> bool {
    let Ok(hooks) = tokio::fs::canonicalize(repository.join("hooks")).await else {
        return false;
    };
    let Some(path) = hooks.to_str() else {
        return false;
    };
    for name in ["HEAD", "config", "objects", "refs", "git-daemon-export-ok"] {
        if tokio::fs::metadata(repository.join(name)).await.is_err() {
            return false;
        }
    }
    tokio::fs::read_link(hooks.join("pre-receive"))
        .await
        .is_ok_and(|link| link == helper)
        && tokio::fs::read_to_string(repository.join(SETTINGS))
            .await
            .is_ok_and(|text| text == applied(path))
}

pub async fn command(directory: &Path, args: &[&str]) -> std::io::Result<Bytes> {
    let mut command = Command::new("git");
    command.current_dir(directory).args(args);
    exchange(command, Bytes::new(), false).await
}

pub async fn lfs_exchange(
    url: &str,
    token: &str,
    body: Vec<u8>,
    roots: &ExtraRoots,
) -> std::io::Result<Bytes> {
    api_client(Duration::from_secs(120), roots)?
        .post(url)
        .bearer_auth(token)
        .header("Content-Type", "application/vnd.git-lfs+json")
        .body(body)
        .send()
        .await
        .map_err(std::io::Error::other)?
        .error_for_status()
        .map_err(std::io::Error::other)?
        .bytes()
        .await
        .map_err(std::io::Error::other)
}

/// Calls the node's own metadata API as the pushing user: `GET` without a body, otherwise
/// `PUT` for JSON or `POST` for other content.
pub async fn metadata_request(
    url: &str,
    token: &str,
    body: Option<(&str, Vec<u8>)>,
    roots: &ExtraRoots,
) -> std::io::Result<Bytes> {
    let client = api_client(Duration::from_secs(300), roots)?;
    let request = match body {
        Some(("application/json", body)) => client
            .put(url)
            .header("Content-Type", "application/json")
            .body(body),
        Some((content_type, body)) => client
            .post(url)
            .header("Content-Type", content_type)
            .body(body),
        None => client.get(url),
    };
    // Inside a receive hook the push key goes along; the node accepts pushes only with it.
    let request = match std::env::var("ARUNA_GIT_PUSH_KEY") {
        Ok(key) if !key.is_empty() => request.header("x-aruna-push-key", key),
        _ => request,
    };
    let response = request
        .bearer_auth(token)
        .send()
        .await
        .map_err(std::io::Error::other)?;
    let status = response.status();
    let bytes = response.bytes().await.map_err(std::io::Error::other)?;
    if !status.is_success() {
        let detail = String::from_utf8_lossy(&bytes[..bytes.len().min(1000)]).into_owned();
        return Err(std::io::Error::other(format!(
            "metadata update refused with {status}: {detail}"
        )));
    }
    Ok(bytes)
}

/// A client for the node's own API, which may serve a certificate of an extra CA.
fn api_client(timeout: Duration, roots: &ExtraRoots) -> std::io::Result<reqwest::Client> {
    (roots.parsed(reqwest::Certificate::from_der))
        .and_then(|roots| {
            reqwest::Client::builder()
                .timeout(timeout)
                .redirect(reqwest::redirect::Policy::none())
                .tls_certs_merge(roots)
                .build()
        })
        .map_err(std::io::Error::other)
}

#[cfg(unix)]
struct ProcessGroup(Option<rustix::process::Pid>);

#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
    }
}

pub(crate) async fn exchange(
    mut process: Command,
    body: Bytes,
    grouped: bool,
) -> std::io::Result<Bytes> {
    #[cfg(unix)]
    if grouped {
        process.process_group(0);
    }
    let mut child = process
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    #[cfg(unix)]
    let _group = ProcessGroup(if grouped {
        child
            .id()
            .and_then(|pid| i32::try_from(pid).ok())
            .and_then(rustix::process::Pid::from_raw)
    } else {
        None
    });
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| std::io::Error::other("Git stdin missing"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::other("Git stdout missing"))?;
    tokio::time::timeout(Duration::from_secs(300), async {
        let send = async move {
            stdin.write_all(&body).await?;
            stdin.shutdown().await?;
            drop(stdin);
            Ok::<_, std::io::Error>(())
        };
        let receive = async {
            let mut bytes = Vec::new();
            stdout
                .take(MAX_GIT_BYTES as u64 + 1)
                .read_to_end(&mut bytes)
                .await?;
            if bytes.len() > MAX_GIT_BYTES {
                return Err(std::io::Error::other("Git response exceeds limit"));
            }
            Ok::<_, std::io::Error>(bytes)
        };
        let (_, bytes) = tokio::try_join!(send, receive)?;
        if !child.wait().await?.success() {
            return Err(std::io::Error::other("Git backend failed"));
        }
        Ok(Bytes::from(bytes))
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Awaits `future` and attributes its wall time to the named request stage.
async fn time_stage<F: Future>(name: &'static str, future: F) -> F::Output {
    let started = Instant::now();
    let output = future.await;
    record_stage(name, started.elapsed());
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stdin_closes() {
        let mut process = Command::new("git");
        process.args(["hash-object", "--stdin"]);
        let result = exchange(process, Bytes::from_static(b"test content\n"), false)
            .await
            .expect("EOF-dependent Git command completes");
        assert_eq!(
            result.as_ref(),
            b"d670460b4b4aece5915caf5c68d12f560a9fe3e4\n"
        );
    }

    #[tokio::test]
    async fn busy_repository_waits() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let store = std::sync::Arc::new(GitStore::new(
            directory.path().to_path_buf(),
            "helper".into(),
        ));
        let actor = aruna_core::user::id::UserId::nil(
            aruna_core::structs::identity::realm::RealmId([1; 32]),
        );
        let busy = ulid::Ulid::from(1);
        let held = store.locks.lock(busy).await;
        let waiting = (0..2)
            .map(|_| {
                let store = store.clone();
                tokio::spawn(async move { store.execute(GitEffect::Refs(busy), actor).await })
            })
            .collect::<Vec<_>>();
        tokio::task::yield_now().await;
        // Deadlock guard only: the other repository needs no free slot from the waiters.
        tokio::time::timeout(
            Duration::from_secs(120),
            store.execute(GitEffect::Refs(ulid::Ulid::from(2)), actor),
        )
        .await
        .expect("another repository progresses")
        .ok();
        drop(held);
        for task in waiting {
            task.await.expect("waiting request finishes").ok();
        }
    }

    #[tokio::test]
    async fn layouts_stay_known() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let store = GitStore::new(directory.path().to_path_buf(), "helper".into());
        let actor = aruna_core::user::id::UserId::nil(
            aruna_core::structs::identity::realm::RealmId([1; 32]),
        );
        let id = ulid::Ulid::from(3);
        let repository = directory.path().join(format!("{id}.git"));
        let run = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .args(args)
                .current_dir(directory.path())
                .output()
                .expect("git runs");
            String::from_utf8(output.stdout)
                .expect("utf-8")
                .trim()
                .to_string()
        };
        let path = repository.to_str().expect("path");
        run(&["init", "-q", "--bare", path]);
        let tree = run(&[
            "--git-dir",
            path,
            "hash-object",
            "-w",
            "-t",
            "tree",
            "/dev/null",
        ]);
        let commit = run(&[
            "--git-dir",
            path,
            "-c",
            "user.name=A",
            "-c",
            "user.email=a@b",
            "commit-tree",
            &tree,
            "-m",
            "empty",
        ]);
        let layout = || GitEffect::Layout {
            document_id: id,
            revision: commit.clone(),
        };
        let first = store.execute(layout(), actor).await.expect("layout read");
        assert!(matches!(first, GitEvent::Layout(Some(Layout::RoCrate))));
        std::fs::remove_dir_all(&repository).expect("repository removed");
        // A commit never changes, so the answer no longer needs the repository.
        let again = store.execute(layout(), actor).await.expect("layout known");
        assert!(matches!(again, GitEvent::Layout(Some(Layout::RoCrate))));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn setup_runs_once() {
        use std::os::unix::fs::MetadataExt;
        let directory = tempfile::tempdir().expect("temporary directory");
        let helper = directory.path().join("helper");
        let store = GitStore::new(directory.path().join("git"), helper);
        let id = ulid::Ulid::from(7);
        let actor = aruna_core::user::id::UserId::nil(
            aruna_core::structs::identity::realm::RealmId([1; 32]),
        );
        let repository = directory.path().join("git").join(format!("{id}.git"));
        let config = || async {
            tokio::fs::metadata(repository.join("config"))
                .await
                .expect("config exists")
                .ino()
        };
        store
            .execute(GitEffect::Initialize(id), actor)
            .await
            .expect("repository is set up");
        // Keep the original inode allocated while Git replaces the config file.
        let original = tokio::fs::File::open(repository.join("config"))
            .await
            .expect("config exists");
        let first = original.metadata().await.expect("config metadata").ino();
        store
            .execute(GitEffect::Initialize(id), actor)
            .await
            .expect("configured repository is accepted");
        // Git rewrites the config file on every change, so an unchanged file ran no setup.
        assert_eq!(config().await, first);

        tokio::fs::write(repository.join(SETTINGS), "core.fsync=committed\n")
            .await
            .expect("older settings");
        store
            .execute(GitEffect::Initialize(id), actor)
            .await
            .expect("changed settings are applied");
        assert_ne!(config().await, first);

        tokio::fs::remove_file(repository.join("HEAD"))
            .await
            .expect("broken repository");
        assert!(!store.configured(id).await);
        store
            .execute(GitEffect::Initialize(id), actor)
            .await
            .expect("broken repository is repaired");
        assert!(repository.join("HEAD").exists());
        assert!(store.configured(id).await);
    }

    #[tokio::test]
    async fn reads_skip_busy() {
        let locks = DocumentLocks::default();
        let id = ulid::Ulid::from(1);
        let held = locks.lock(id).await;
        assert!(
            locks.try_lock(id).is_none(),
            "a held lock is not handed out"
        );
        assert!(
            locks.try_lock(ulid::Ulid::from(2)).is_some(),
            "other documents stay free"
        );
        drop(held);
        assert!(locks.try_lock(id).is_some());
    }
}
