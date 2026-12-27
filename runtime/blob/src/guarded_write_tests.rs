//! Tests guarded folder writes: conflicts, replaced targets, recovery, spools and escapes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

/// The longest file name in bytes that every supported file system accepts.
const MAX_NAME_BYTES: usize = 255;
use crate::fs_source::list_local;
use aruna_core::structs::execution::source_access::ResolvedSourceAccess;

fn access(root: &Path, path: &str) -> ResolvedSourceAccess {
    crate::fs_source::tests::access(root, path)
}

fn body(bytes: &'static [u8]) -> BackendStream<Result<Bytes, StreamError>> {
    BackendStream::new(tokio_util::io::ReaderStream::new(bytes))
}

async fn identity(path: &Path) -> (String, [u8; 32]) {
    let (fingerprint, blake3, _) = hash_stable(path).await.expect("file must hash");
    (fingerprint, blake3)
}

// A displaced owner file that could not be put aside survives the cleanup.
#[tokio::test]
async fn keeps_unrescued_file() {
    let root = tempfile::tempdir().unwrap();
    let kept = root.path().join("displaced");
    tokio::fs::write(&kept, b"owner edit").await.unwrap();
    let spooled = Spooled {
        path: kept.clone(),
        blake3: [0; 32],
        size: 10,
    };
    let placed = Err(PlaceError::Kept(kept.clone()));
    let event = finish_write(spooled, placed, &root.path().join("target"), |_, _| {
        LocalFileEvent::Error {
            message: "not published".to_string(),
        }
    })
    .await;
    assert!(matches!(event, LocalFileEvent::Error { .. }));
    assert_eq!(tokio::fs::read(&kept).await.unwrap(), b"owner edit");
}

#[tokio::test]
async fn writes_new_file() {
    // A path whose directories do not exist yet is created under the root.
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let event = write_guarded(
        &path,
        "nested/new.txt",
        &WriteGuard::MustNotExist,
        body(b"new"),
    )
    .await;
    assert!(matches!(event, LocalFileEvent::Written { size: 3, .. }));
    assert_eq!(
        tokio::fs::read(root.path().join("nested/new.txt"))
            .await
            .unwrap(),
        b"new"
    );
}

// A guard that forbids replacement must never overwrite, whatever is there.
#[tokio::test]
async fn refuses_existing_target() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let file = root.path().join("note.txt");
    tokio::fs::write(&file, b"mine").await.unwrap();

    let event = write_guarded(
        &path,
        "note.txt",
        &WriteGuard::MustNotExist,
        body(b"theirs"),
    )
    .await;
    assert_eq!(
        event,
        LocalFileEvent::Refused {
            reason: LocalFileRefusal::Exists
        }
    );
    assert_eq!(tokio::fs::read(&file).await.unwrap(), b"mine");
}

#[tokio::test]
async fn replaces_matching_base() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let file = root.path().join("note.txt");
    tokio::fs::write(&file, b"base").await.unwrap();
    let (fingerprint, blake3) = identity(&file).await;

    let event = write_guarded(
        &path,
        "note.txt",
        &WriteGuard::MatchesBase {
            fingerprint,
            blake3,
        },
        body(b"newer"),
    )
    .await;
    assert!(matches!(event, LocalFileEvent::Written { size: 5, .. }));
    assert_eq!(tokio::fs::read(&file).await.unwrap(), b"newer");
}

// The fingerprint a write reports must match the next observation, or
// every synced file would look changed and upload again.
#[tokio::test]
async fn write_matches_listing() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();

    let LocalFileEvent::Written { fingerprint, .. } =
        write_guarded(&path, "note.txt", &WriteGuard::MustNotExist, body(b"hello")).await
    else {
        panic!("the file must be written");
    };

    let (entries, _) = list_local(&access(root.path(), ""), Vec::new(), 10, true, true)
        .await
        .unwrap();
    let observed = entries
        .iter()
        .find(|entry| entry.path == "note.txt")
        .and_then(|entry| entry.stat)
        .expect("the listing stats the file it lists");
    assert_eq!(fingerprint, weak_fingerprint(&observed));
}

// A guarded replace answers for the base by its strong hash: the swap moves
// the displaced file's name, so its weak fingerprint cannot answer here.
#[tokio::test]
async fn replaces_under_guard() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let file = root.path().join("note.txt");
    tokio::fs::write(&file, b"base").await.unwrap();
    let (fingerprint, blake3) = identity(&file).await;

    let event = write_guarded(
        &path,
        "note.txt",
        &WriteGuard::MatchesBase {
            fingerprint,
            blake3,
        },
        body(b"newer"),
    )
    .await;

    let LocalFileEvent::Written { fingerprint, .. } = event else {
        panic!("an unchanged base must be replaced");
    };
    assert_eq!(tokio::fs::read(&file).await.unwrap(), b"newer");
    let (entries, _) = list_local(&access(root.path(), ""), Vec::new(), 10, true, true)
        .await
        .unwrap();
    let observed = entries
        .iter()
        .find(|entry| entry.path == "note.txt")
        .and_then(|entry| entry.stat)
        .expect("the listing stats the file it lists");
    assert_eq!(fingerprint, weak_fingerprint(&observed));
}

// The one rule the whole design rests on: bytes that no longer equal the
// recorded base are kept, even though the operation asked for a replace.
// Windows keeps the download at the target and the owner's edit beside it.
#[tokio::test]
async fn refuses_drifted_target() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let file = root.path().join("note.txt");
    tokio::fs::write(&file, b"base").await.unwrap();
    let (fingerprint, blake3) = identity(&file).await;
    tokio::fs::write(&file, b"the owner's own edit")
        .await
        .unwrap();

    let event = write_guarded(
        &path,
        "note.txt",
        &WriteGuard::MatchesBase {
            fingerprint,
            blake3,
        },
        body(b"newer"),
    )
    .await;
    assert_eq!(
        event,
        LocalFileEvent::Refused {
            reason: LocalFileRefusal::Drifted
        }
    );
    let live: &[u8] = match cfg!(windows) {
        true => b"newer",
        false => b"the owner's own edit",
    };
    assert_eq!(tokio::fs::read(&file).await.unwrap(), live);
    for directory in [SPOOL_DIR, KEPT_DIR] {
        let left = std::fs::read_dir(root.path().join(directory))
            .map(|entries| entries.filter_map(Result::ok).count())
            .unwrap_or_default();
        assert_eq!(left, 0, "{directory} must be empty");
    }
    // The displaced version stays beside the live file as a visible copy.
    assert_eq!(
        listed_bytes(root.path()).await,
        vec![b"newer".to_vec(), b"the owner's own edit".to_vec()]
    );
}

// A valid name at the length limit still gets a visible copy on a drift, and a
// restart pass finds both versions in the listing.
#[tokio::test]
async fn keeps_long_name() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let name = format!("{}.txt", "n".repeat(MAX_NAME_BYTES - 4));
    let file = root.path().join(&name);
    tokio::fs::write(&file, b"base").await.unwrap();
    let (fingerprint, blake3) = identity(&file).await;
    tokio::fs::write(&file, b"owner edit").await.unwrap();

    let guard = WriteGuard::MatchesBase {
        fingerprint,
        blake3,
    };
    let event = write_guarded(&path, &name, &guard, body(b"newer")).await;
    assert_eq!(
        event,
        LocalFileEvent::Refused {
            reason: LocalFileRefusal::Drifted
        }
    );
    crate::fs_source::check_root(&path, true).await.unwrap();
    assert_eq!(
        listed_bytes(root.path()).await,
        vec![b"newer".to_vec(), b"owner edit".to_vec()]
    );
    assert_eq!(
        std::fs::read_dir(root.path().join(KEPT_DIR))
            .unwrap()
            .count(),
        0
    );
}

/// Saves `bytes` the way an editor does: a new file renamed over the target.
async fn editor_save(target: &Path, bytes: &[u8]) {
    let save = target.with_extension("save");
    tokio::fs::write(&save, bytes).await.unwrap();
    tokio::fs::rename(&save, target).await.unwrap();
}

/// The paths a listing of the whole folder reports, sorted.
async fn listed_paths(root: &Path) -> Vec<String> {
    let (entries, _) = list_local(&access(root, ""), Vec::new(), 10, true, true)
        .await
        .unwrap();
    let mut paths: Vec<String> = entries.into_iter().map(|entry| entry.path).collect();
    paths.sort();
    paths
}

/// The bytes of every file a listing of the whole folder reports, sorted.
async fn listed_bytes(root: &Path) -> Vec<Vec<u8>> {
    let mut versions = Vec::new();
    for path in listed_paths(root).await {
        versions.push(tokio::fs::read(root.join(path)).await.unwrap());
    }
    versions.sort();
    versions
}

/// A target holding `first save` with the incoming download swapped in.
async fn swapped_folder(path: &str) -> (PathBuf, PathBuf) {
    let target = Path::new(path).join("note.txt");
    tokio::fs::write(&target, b"first save").await.unwrap();
    let spool = reserved_file(path, SPOOL_DIR).await.unwrap();
    tokio::fs::write(&spool, b"incoming").await.unwrap();
    let kept = reserved_file(path, KEPT_DIR).await.unwrap();
    assert!(swap_in(&spool, &kept, &target).await.is_ok());
    (target, kept)
}

/// The end of a rollback: the first save at the target, `beside` as its one
/// visible copy, and nothing left hidden in the kept directory.
#[cfg(not(windows))]
async fn assert_rolled_back(root: &Path, beside: &[u8]) {
    let target = root.join("note.txt");
    assert_eq!(tokio::fs::read(&target).await.unwrap(), b"first save");
    let paths = listed_paths(root).await;
    assert_eq!(paths.len(), 2, "{paths:?}");
    assert!(paths[0].starts_with("note (conflicted copy "));
    assert_eq!(paths[1], "note.txt");
    assert_eq!(tokio::fs::read(root.join(&paths[0])).await.unwrap(), beside);
    assert_eq!(std::fs::read_dir(root.join(KEPT_DIR)).unwrap().count(), 0);
}

// A save the owner makes before the rollback is what the swap back displaces.
// The target is never vacant, and a restart pass finds both versions visible.
#[cfg(not(windows))]
#[tokio::test]
async fn keeps_second_save() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let (target, kept) = swapped_folder(&path).await;
    editor_save(&target, b"second save").await;

    let refusal = swap_back(&kept, &target).await;
    assert!(matches!(
        refusal,
        PlaceError::Refused(LocalFileRefusal::Drifted)
    ));
    assert_rolled_back(root.path(), b"second save").await;
    crate::fs_source::check_root(&path, true).await.unwrap();
    assert_rolled_back(root.path(), b"second save").await;
}

// An editor that rewrites the live download in place and closes it while the
// rollback runs keeps its bytes: the rollback never deletes a file.
#[cfg(not(windows))]
#[tokio::test]
async fn keeps_rewritten_file() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let (target, kept) = swapped_folder(&path).await;
    let mut editor = tokio::fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&target)
        .await
        .unwrap();
    editor.write_all(b"in place ").await.unwrap();

    let refusal = swap_back(&kept, &target).await;
    editor.write_all(b"save").await.unwrap();
    editor.sync_all().await.unwrap();
    drop(editor);

    assert!(matches!(
        refusal,
        PlaceError::Refused(LocalFileRefusal::Drifted)
    ));
    assert_eq!(
        listed_bytes(root.path()).await,
        vec![b"first save".to_vec(), b"in place save".to_vec()]
    );
    assert_eq!(
        std::fs::read_dir(root.path().join(KEPT_DIR))
            .unwrap()
            .count(),
        0
    );
}

// A new file holding exactly the incoming bytes is still the owner's save:
// no hash decides about deleting it, so it stays beside the first save.
#[cfg(not(windows))]
#[tokio::test]
async fn keeps_identical_save() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let (target, kept) = swapped_folder(&path).await;
    editor_save(&target, b"incoming").await;

    let refusal = swap_back(&kept, &target).await;
    assert!(matches!(
        refusal,
        PlaceError::Refused(LocalFileRefusal::Drifted)
    ));
    assert_rolled_back(root.path(), b"incoming").await;
}

// A populated directory a local tool put at the target keeps its place and its
// children; the owner's file waits beside it as a visible copy.
#[cfg(not(windows))]
#[tokio::test]
async fn keeps_replaced_directory() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let (target, kept) = swapped_folder(&path).await;
    tokio::fs::rename(&target, root.path().join("download.txt"))
        .await
        .unwrap();
    tokio::fs::create_dir(&target).await.unwrap();
    tokio::fs::write(target.join("child.txt"), b"child")
        .await
        .unwrap();

    let refusal = swap_back(&kept, &target).await;
    assert!(matches!(
        refusal,
        PlaceError::Refused(LocalFileRefusal::Drifted)
    ));
    assert_eq!(
        tokio::fs::read(target.join("child.txt")).await.unwrap(),
        b"child"
    );
    assert_eq!(
        listed_bytes(root.path()).await,
        vec![
            b"child".to_vec(),
            b"first save".to_vec(),
            b"incoming".to_vec()
        ]
    );
    assert_eq!(
        std::fs::read_dir(root.path().join(KEPT_DIR))
            .unwrap()
            .count(),
        0
    );
}

// The Windows rollback: the live file keeps the target name, and the owner's
// file takes the first free copy name, so a copy already there stays.
#[tokio::test]
async fn keeps_live_file() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let (target, kept) = swapped_folder(&path).await;
    editor_save(&target, b"second save").await;
    let stamp = conflict_stamp(aruna_clock::unix_timestamp_millis());
    let Some(name) = copy_name("note.txt", &stamp, 1, 0) else {
        panic!("no copy name");
    };
    let taken = target.with_file_name(name);
    tokio::fs::write(&taken, b"other copy").await.unwrap();

    let refusal = keep_displaced(&kept, &target).await;
    assert!(matches!(
        refusal,
        PlaceError::Refused(LocalFileRefusal::Drifted)
    ));
    crate::fs_source::check_root(&path, true).await.unwrap();
    assert_eq!(tokio::fs::read(&target).await.unwrap(), b"second save");
    assert_eq!(tokio::fs::read(&taken).await.unwrap(), b"other copy");
    assert_eq!(
        listed_bytes(root.path()).await,
        vec![
            b"first save".to_vec(),
            b"other copy".to_vec(),
            b"second save".to_vec()
        ]
    );
    assert_eq!(
        std::fs::read_dir(root.path().join(KEPT_DIR))
            .unwrap()
            .count(),
        0
    );
}

// A partial replace (Windows error 1177) left the owner's file at the backup
// name and the target vacant: the file goes back to the target, not beside it.
#[tokio::test]
async fn restores_partial_replace() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let target = root.path().join("note.txt");
    let spool = reserved_file(&path, SPOOL_DIR).await.unwrap();
    tokio::fs::write(&spool, b"incoming").await.unwrap();
    let kept = reserved_file(&path, KEPT_DIR).await.unwrap();
    tokio::fs::write(&kept, b"owner edit").await.unwrap();

    let refusal = undo_replace(&kept, &target, "partial".to_string()).await;
    assert!(matches!(refusal, PlaceError::Failed(_)));
    assert_eq!(tokio::fs::read(&target).await.unwrap(), b"owner edit");
    assert!(!kept.exists());
    assert_eq!(
        listed_paths(root.path()).await,
        vec!["note.txt".to_string()]
    );
}

// A replace that failed before moving anything leaves the owner's file alone.
#[tokio::test]
async fn keeps_unmoved_target() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let target = root.path().join("note.txt");
    tokio::fs::write(&target, b"owner edit").await.unwrap();
    let kept = reserved_file(&path, KEPT_DIR).await.unwrap();

    let refusal = undo_replace(&kept, &target, "refused".to_string()).await;
    assert!(matches!(refusal, PlaceError::Failed(_)));
    assert_eq!(tokio::fs::read(&target).await.unwrap(), b"owner edit");
    assert_eq!(
        listed_paths(root.path()).await,
        vec!["note.txt".to_string()]
    );
}

// A process that exited mid swap left the owner's file in the kept directory:
// the restart pass lists it beside the download, and a write in flight stays.
#[tokio::test]
async fn publishes_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let target = root.path().join("docs/note.txt");
    tokio::fs::create_dir(root.path().join("docs"))
        .await
        .unwrap();
    tokio::fs::write(&target, b"owner edit").await.unwrap();
    let spool = reserved_file(&path, SPOOL_DIR).await.unwrap();
    tokio::fs::write(&spool, b"incoming").await.unwrap();
    let earlier = format!("{KEPT_DIR}/{}/docs/note.txt", Ulid::from_parts(1, 0));
    let (_, kept) = jailed_target(&path, &earlier).await.unwrap();
    assert!(swap_in(&spool, &kept, &target).await.is_ok());
    let running = kept_file(&path, "other.txt").await.unwrap();
    tokio::fs::write(&running.path, b"in flight").await.unwrap();

    crate::fs_source::check_root(&path, true).await.unwrap();
    let paths = listed_paths(root.path()).await;
    assert_eq!(paths.len(), 2, "{paths:?}");
    assert!(paths[0].starts_with("docs/note (conflicted copy "));
    assert_eq!(paths[1], "docs/note.txt");
    let copy = tokio::fs::read(root.path().join(&paths[0])).await;
    assert_eq!(copy.unwrap(), b"owner edit");
    assert_eq!(tokio::fs::read(&target).await.unwrap(), b"incoming");
    assert_eq!(tokio::fs::read(&running.path).await.unwrap(), b"in flight");
    let ids = std::fs::read_dir(root.path().join(KEPT_DIR)).unwrap();
    assert_eq!(ids.count(), 1, "only the write in flight keeps its id");
}

// A write of this process whose rescue failed has ended: a later pass publishes
// its kept file, while the kept file of a write still running stays.
#[tokio::test]
async fn recovers_ended_write() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let docs = root.path().join("docs");
    tokio::fs::create_dir(&docs).await.unwrap();
    let target = docs.join("note.txt");
    tokio::fs::write(&target, b"owner edit").await.unwrap();
    let spool = reserved_file(&path, SPOOL_DIR).await.unwrap();
    tokio::fs::write(&spool, b"incoming").await.unwrap();
    let kept = kept_file(&path, "docs/note.txt").await.unwrap();
    let hidden = kept.path.clone();
    assert!(swap_in(&spool, &hidden, &target).await.is_ok());
    tokio::fs::rename(&docs, root.path().join("moved"))
        .await
        .unwrap();
    tokio::fs::write(&docs, b"obstacle").await.unwrap();
    let refusal = keep_displaced(&hidden, &target).await;
    assert!(matches!(refusal, PlaceError::Kept(_)));
    tokio::fs::remove_file(&docs).await.unwrap();

    crate::fs_source::check_root(&path, true).await.unwrap();
    assert_eq!(tokio::fs::read(&hidden).await.unwrap(), b"owner edit");
    drop(kept);
    crate::fs_source::check_local(&access(root.path(), ""))
        .await
        .unwrap();
    assert_eq!(tokio::fs::read(&hidden).await.unwrap(), b"owner edit");
    assert_eq!(listed_paths(root.path()).await, vec!["moved/note.txt"]);
    crate::fs_source::check_root(&path, true).await.unwrap();
    let paths = listed_paths(root.path()).await;
    assert_eq!(paths.len(), 2, "{paths:?}");
    assert!(paths[0].starts_with("docs/note (conflicted copy "));
    assert_eq!(paths[1], "moved/note.txt");
    let copy = tokio::fs::read(root.path().join(&paths[0])).await;
    assert_eq!(copy.unwrap(), b"owner edit");
    let ids = std::fs::read_dir(root.path().join(KEPT_DIR)).unwrap();
    assert_eq!(ids.count(), 0);
}

// A kept file whose parent is now a file fails the check with both paths
// named, and the pass after the obstacle is gone publishes it.
#[tokio::test]
async fn reports_blocked_recovery() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let earlier = format!("{KEPT_DIR}/{}/docs/note.txt", Ulid::from_parts(1, 0));
    let (_, kept) = jailed_target(&path, &earlier).await.unwrap();
    tokio::fs::write(&kept, b"owner edit").await.unwrap();
    let docs = root.path().join("docs");
    tokio::fs::write(&docs, b"obstacle").await.unwrap();

    let checked = crate::fs_source::check_root(&path, true).await;
    let Err(StagingSourceError::CheckError(message)) = checked else {
        panic!("the blocked recovery must fail the check: {checked:?}");
    };
    assert!(message.contains("docs/note.txt"), "{message}");
    assert!(message.contains(&kept.display().to_string()), "{message}");
    assert_eq!(tokio::fs::read(&kept).await.unwrap(), b"owner edit");
    tokio::fs::remove_file(&docs).await.unwrap();
    crate::fs_source::check_root(&path, true).await.unwrap();
    let paths = listed_paths(root.path()).await;
    assert_eq!(paths.len(), 1, "{paths:?}");
    assert!(paths[0].starts_with("docs/note (conflicted copy "));
    let copy = tokio::fs::read(root.path().join(&paths[0])).await;
    assert_eq!(copy.unwrap(), b"owner edit");
    let ids = std::fs::read_dir(root.path().join(KEPT_DIR)).unwrap();
    assert_eq!(ids.count(), 0);
}

#[tokio::test]
async fn reports_blocked_scan() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_str().unwrap();
    crate::fs_source::check_root(path, true).await.unwrap();
    let kept = tokio::fs::canonicalize(root.path())
        .await
        .unwrap()
        .join(KEPT_DIR);
    tokio::fs::create_dir(kept.parent().unwrap()).await.unwrap();
    tokio::fs::write(&kept, b"obstacle").await.unwrap();
    let error = crate::fs_source::check_root(path, true).await.unwrap_err();
    assert!(error.to_string().contains(&kept.display().to_string()));
    assert_eq!(tokio::fs::read(&kept).await.unwrap(), b"obstacle");
    tokio::fs::remove_file(&kept).await.unwrap();
    crate::fs_source::check_root(path, true).await.unwrap();
}

#[tokio::test]
async fn names_conflicted_copies() {
    // A second conflict for the same file must not overwrite the first.
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    tokio::fs::write(root.path().join("note.txt"), b"mine")
        .await
        .unwrap();

    let first = write_conflicted(&path, "note.txt", 1_756_000_000_000, body(b"a")).await;
    let second = write_conflicted(&path, "note.txt", 1_756_000_000_000, body(b"b")).await;
    let (
        LocalFileEvent::Copied {
            relative: first, ..
        },
        LocalFileEvent::Copied {
            relative: second, ..
        },
    ) = (first, second)
    else {
        panic!("both copies must land beside the file");
    };
    assert_ne!(first, second);
    assert!(first.starts_with("note (conflicted copy "));
    assert!(first.ends_with(", realm).txt"));
    assert!(second.ends_with(", realm) (2).txt"));
    assert_eq!(
        tokio::fs::read(root.path().join("note.txt")).await.unwrap(),
        b"mine"
    );
    assert_eq!(
        tokio::fs::read(root.path().join(&first)).await.unwrap(),
        b"a"
    );
}

#[tokio::test]
async fn moves_file_aside() {
    // Removing a file is a move into the trash; the bytes stay on disk.
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    tokio::fs::write(root.path().join("gone.txt"), b"kept")
        .await
        .unwrap();

    let LocalFileEvent::Moved { to } =
        move_aside(&path, "gone.txt", &WriteGuard::MustNotExist).await
    else {
        panic!("the file must move into the trash");
    };
    assert_eq!(to, format!("{SYNC_TRASH_DIR}/gone.txt"));
    assert!(!root.path().join("gone.txt").exists());
    assert_eq!(
        tokio::fs::read(root.path().join(&to)).await.unwrap(),
        b"kept"
    );
    assert_eq!(
        move_aside(&path, "gone.txt", &WriteGuard::MustNotExist).await,
        LocalFileEvent::Refused {
            reason: LocalFileRefusal::Missing
        }
    );
}

// A newer edit that raced into the file before the move to trash goes back to the owner's folder.
#[tokio::test]
async fn restores_drifted_move() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let trash = root.path().join(SYNC_TRASH_DIR);
    tokio::fs::create_dir_all(&trash).await.unwrap();
    let source = root.path().join("note.txt");
    let moved = trash.join("note.txt");
    let guard = WriteGuard::MatchesBase {
        fingerprint: String::new(),
        blake3: *::blake3::hash(b"base").as_bytes(),
    };

    tokio::fs::write(&moved, b"owner edit").await.unwrap();
    let to = format!("{SYNC_TRASH_DIR}/note.txt");
    let event = finish_move(&source, &moved, to.clone(), &guard).await;
    assert_eq!(
        event,
        LocalFileEvent::Refused {
            reason: LocalFileRefusal::Drifted
        }
    );
    assert!(!moved.exists());
    assert_eq!(tokio::fs::read(&source).await.unwrap(), b"owner edit");

    // If another save already took the name, the raced edit lands beside it instead of in trash.
    tokio::fs::write(&source, b"newer save").await.unwrap();
    tokio::fs::write(&moved, b"raced edit").await.unwrap();
    let event = finish_move(&source, &moved, to, &guard).await;
    assert_eq!(
        event,
        LocalFileEvent::Refused {
            reason: LocalFileRefusal::Drifted
        }
    );
    assert!(!moved.exists());
    assert_eq!(tokio::fs::read(&source).await.unwrap(), b"newer save");
    assert_eq!(
        listed_bytes(root.path()).await,
        vec![b"newer save".to_vec(), b"raced edit".to_vec()]
    );

    // An unchanged file under a base guard still moves into trash.
    let kept = root.path().join("kept.txt");
    tokio::fs::write(&kept, b"base").await.unwrap();
    let (fingerprint, blake3) = identity(&kept).await;
    let matched = WriteGuard::MatchesBase {
        fingerprint,
        blake3,
    };
    let LocalFileEvent::Moved { to } = move_aside(&path, "kept.txt", &matched).await else {
        panic!("a matching file must move into trash");
    };
    assert!(!kept.exists());
    assert_eq!(
        tokio::fs::read(root.path().join(&to)).await.unwrap(),
        b"base"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn refuses_escaping_write() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    std::os::unix::fs::symlink(outside.path(), root.path().join("away")).unwrap();

    let escaped = LocalFileEvent::Refused {
        reason: LocalFileRefusal::Escaped,
    };
    assert_eq!(
        write_guarded(&path, "../out.txt", &WriteGuard::MustNotExist, body(b"x")).await,
        escaped
    );
    assert_eq!(
        write_guarded(&path, "away/out.txt", &WriteGuard::MustNotExist, body(b"x")).await,
        escaped
    );
    // A link deeper in the path must not be extended either.
    std::fs::create_dir(root.path().join("nested")).unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("nested/away")).unwrap();
    assert_eq!(
        write_guarded(
            &path,
            "nested/away/deep/out.txt",
            &WriteGuard::MustNotExist,
            body(b"x")
        )
        .await,
        escaped
    );
    assert!(!outside.path().join("out.txt").exists());
    assert!(!outside.path().join("deep").exists());
}

/// Writes one spool file and dates it past the sweep's grace.
async fn age_spool(path: &std::path::Path) {
    tokio::fs::write(path, b"spool").await.unwrap();
    let file = std::fs::File::options().write(true).open(path).unwrap();
    let stale = std::time::SystemTime::now() - SPOOL_GRACE - std::time::Duration::from_secs(60);
    file.set_times(std::fs::FileTimes::new().set_modified(stale))
        .unwrap();
}

// A write in flight spools into the same directory every sweep reads, so a
// fresh file is left alone and only a leftover is removed.
#[tokio::test]
async fn spares_fresh_spool() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let spool = root.path().join(SPOOL_DIR);
    tokio::fs::create_dir_all(&spool).await.unwrap();
    tokio::fs::write(spool.join("in-flight"), b"streaming")
        .await
        .unwrap();
    age_spool(&spool.join("leftover")).await;

    assert_eq!(sweep_spool(&path).await, 1);
    assert!(spool.join("in-flight").exists());
    assert!(!spool.join("leftover").exists());
}

// A write that goes on while a sweep runs dates its file after the start of the sweep.
#[tokio::test]
async fn spares_later_write() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let spool = root.path().join(SPOOL_DIR);
    tokio::fs::create_dir_all(&spool).await.unwrap();
    let live = spool.join("live");
    age_spool(&live).await;
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(60);
    let file = std::fs::File::options().write(true).open(&live).unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(later))
        .unwrap();

    assert_eq!(sweep_spool(&path).await, 0);
    assert!(live.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn refuses_linked_spool() {
    // Reserved bookkeeping must never follow an owner-created symlink.
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    tokio::fs::create_dir(root.path().join(".aruna"))
        .await
        .unwrap();
    age_spool(&outside.path().join("stale")).await;
    std::os::unix::fs::symlink(outside.path(), root.path().join(SPOOL_DIR)).unwrap();

    assert_eq!(sweep_spool(&path).await, 0);
    assert!(outside.path().join("stale").exists());
    assert!(matches!(
        write_guarded(&path, "note.txt", &WriteGuard::MustNotExist, body(b"new")).await,
        LocalFileEvent::Error { .. }
    ));
    assert!(!outside.path().join("note.txt").exists());
}

// Trash and write spool are this node's bookkeeping in the reserved
// directory; a sweep must never remove the owner's other files.
#[tokio::test]
async fn hides_reserved_entries() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    tokio::fs::write(root.path().join("keep.txt"), b"keep")
        .await
        .unwrap();
    move_aside(&path, "keep.txt", &WriteGuard::MustNotExist).await;
    tokio::fs::write(root.path().join("keep.txt"), b"again")
        .await
        .unwrap();

    for name in [".aruna-notes", ".aruna-tmp-notes"] {
        tokio::fs::write(root.path().join(name), b"mine")
            .await
            .unwrap();
    }
    tokio::fs::create_dir_all(root.path().join(SPOOL_DIR))
        .await
        .unwrap();
    age_spool(&root.path().join(SPOOL_DIR).join("stale")).await;

    let (entries, _) = list_local(&access(root.path(), ""), Vec::new(), 10, true, true)
        .await
        .unwrap();
    let mut paths: Vec<&str> = entries.iter().map(|entry| entry.path.as_str()).collect();
    paths.sort();
    assert_eq!(paths, vec![".aruna-notes", ".aruna-tmp-notes", "keep.txt"]);
    assert_eq!(sweep_spool(&path).await, 1);
    assert!(root.path().join(".aruna-notes").exists());
    assert!(root.path().join(".aruna-tmp-notes").exists());
}

// A sweep runs on every folder check, so a file the owner named like an
// older spool must survive it and stay listed as their own data.
#[tokio::test]
async fn keeps_owner_files() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    tokio::fs::write(root.path().join(".aruna-tmp-notes"), b"mine")
        .await
        .unwrap();

    assert_eq!(sweep_spool(&path).await, 0);
    assert_eq!(
        tokio::fs::read(root.path().join(".aruna-tmp-notes"))
            .await
            .unwrap(),
        b"mine"
    );
}

// Every spooled byte lands in the reserved directory, so a write never
// creates a name inside the owner's own tree.
#[tokio::test]
async fn spools_in_reserved() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let event = write_guarded(
        &path,
        "nested/note.txt",
        &WriteGuard::MustNotExist,
        body(b"hello"),
    )
    .await;

    assert!(matches!(event, LocalFileEvent::Written { .. }));
    assert!(root.path().join(SPOOL_DIR).is_dir());
    let leftovers = std::fs::read_dir(root.path().join(SPOOL_DIR))
        .unwrap()
        .filter_map(Result::ok)
        .count();
    assert_eq!(leftovers, 0);
    let nested = std::fs::read_dir(root.path().join("nested"))
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().to_string())
        .collect::<Vec<_>>();
    assert_eq!(nested, vec!["note.txt".to_string()]);
}

#[tokio::test]
async fn hashes_stable_source() {
    // The identity the serve path checks a file against comes from here, so
    // the fingerprint and the hash must describe the same read.
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("note.txt");
    tokio::fs::write(&file, b"hello").await.unwrap();
    let (fingerprint, blake3, size) = hash_stable(&file).await.expect("file hashes");
    assert_eq!(size, 5);
    assert_eq!(blake3, *::blake3::hash(b"hello").as_bytes());
    assert_eq!(
        crate::fs_source::current_fingerprint(&tokio::fs::File::open(&file).await.unwrap())
            .await
            .as_deref(),
        Some(fingerprint.as_str())
    );
}

// The reported hash is the spool's, so it may only be paired with a file
// that still holds exactly those bytes, even one of the same length.
#[tokio::test]
async fn refuses_replaced_publish() {
    let root = tempfile::tempdir().unwrap();
    let spooled = Spooled {
        path: root.path().join("spool"),
        blake3: *::blake3::hash(b"hello").as_bytes(),
        size: 5,
    };
    let published = root.path().join("note.txt");
    tokio::fs::write(&published, b"olleh").await.unwrap();

    let event = finish_write(spooled, Ok(()), &published, |fingerprint, spooled| {
        LocalFileEvent::Written {
            fingerprint,
            blake3: spooled.blake3,
            size: spooled.size,
        }
    })
    .await;

    assert!(matches!(event, LocalFileEvent::Error { .. }));
}

// A file that changed since it was observed must not be resolvable under
// the identity it had then.
#[tokio::test]
async fn detects_changed_source() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("note.txt");
    tokio::fs::write(&file, b"before").await.unwrap();
    let (_, before) = crate::fs_source::stable_source(&access(root.path(), "note.txt"))
        .await
        .expect("source resolves");
    tokio::fs::write(&file, b"after-and-longer").await.unwrap();
    let (_, after) = crate::fs_source::stable_source(&access(root.path(), "note.txt"))
        .await
        .expect("source resolves");
    assert_ne!(before, after);
}

// A link out of the offered directory must not resolve for a serve either.
#[cfg(unix)]
#[tokio::test]
async fn refuses_escaping_source() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    tokio::fs::write(outside.path().join("secret"), b"secret")
        .await
        .unwrap();
    std::os::unix::fs::symlink(outside.path().join("secret"), root.path().join("link")).unwrap();
    assert!(
        crate::fs_source::stable_source(&access(root.path(), "link"))
            .await
            .is_err()
    );
}

// Long names with one extension and one stamp still get their own first copy
// name: the short form keeps a digest of each original name.
#[tokio::test]
async fn separates_long_names() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_string_lossy().to_string();
    let mut copies = Vec::new();
    for letter in ["a", "b"] {
        let name = format!("{}.txt", letter.repeat(MAX_NAME_BYTES - 4));
        tokio::fs::write(root.path().join(&name), b"mine")
            .await
            .unwrap();
        let event = write_conflicted(&path, &name, 1_756_000_000_000, body(b"theirs")).await;
        let LocalFileEvent::Copied { relative, .. } = event else {
            panic!("the copy must land beside {name}: {event:?}");
        };
        let digest = blake3::hash(name.as_bytes()).to_hex()[..8].to_string();
        assert_eq!(relative, copy_name(&name, "2025-08-24 0146", 1, 1).unwrap());
        assert!(relative.starts_with(&digest), "{relative}");
        copies.push(relative);
    }
    assert_ne!(copies[0], copies[1]);
}

#[test]
fn splits_copy_names() {
    assert_eq!(
        copy_name("a/note.txt", "s", 1, 0).unwrap(),
        "note (conflicted copy s, realm).txt"
    );
    assert_eq!(
        copy_name("note", "s", 2, 0).unwrap(),
        "note (conflicted copy s, realm) (2)"
    );
    let digest = blake3::hash(b"note.txt").to_hex()[..8].to_string();
    assert_eq!(
        copy_name("a/note.txt", "s", 1, 1).unwrap(),
        format!("{digest} (conflicted copy s, realm).txt")
    );
    assert_eq!(
        copy_name("a/note.txt", "s", 2, 2).unwrap(),
        format!("{digest} (conflicted copy s, realm) (2)")
    );
    assert_eq!(copy_name("a/note.txt", "s", 1, 3), None);
    assert_eq!(suffixed_name("a/note.txt", 3), "note (3).txt");
    assert_eq!(sibling_path("a/note.txt", "other.txt"), "a/other.txt");
    assert_eq!(sibling_path("note.txt", "other.txt"), "other.txt");
}
