//! Tests portal artifact unpacking limits, safe replacement and restore at startup.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    BACKUP_DIR, CHECKSUM_FILE, DownloadedChecksumFile, PortalArtifactError, TempInstallDir,
    claim_backup, existing_install, install_parent, install_verified_artifact, installed_status,
    lock_install, portal_dir, prepare_artifact_status, previous_install, rename_new,
    replace_portable, restore_backup, safe_archive_path, unpack_archive, unpack_bounded,
    verify_sha256,
};
use crate::PortalArtifactConfig;
use aruna_core::extra_roots::ExtraRoots;
use flate2::Compression;
use flate2::write::GzEncoder;
use sha2::Digest;
use std::fs;
use std::io::Cursor;
use std::path::Path;
use tar::{Builder, EntryType, Header};
use tempfile::tempdir;

fn config(portal_dir: &Path) -> PortalArtifactConfig {
    PortalArtifactConfig {
        artifact_url: Some("https://example.test/portal.tar.gz".to_string()),
        artifact_sha256: Some(
            "0dca71f9a1193b09a55843b1d5abc1e99445a9e1226ce42fba05edbc80b5db61".to_string(),
        ),
        portal_dir: portal_dir.to_path_buf(),
    }
}

#[test]
fn path_rejects_traversal() {
    assert!(matches!(
        safe_archive_path(Path::new("/index.html")),
        Err(PortalArtifactError::UnsafeArchivePath { .. })
    ));
    assert!(matches!(
        safe_archive_path(Path::new("assets/../index.html")),
        Err(PortalArtifactError::UnsafeArchivePath { .. })
    ));
    assert_eq!(
        safe_archive_path(Path::new("./assets/app.js")).unwrap(),
        Some(Path::new("assets/app.js").to_path_buf())
    );
    assert_eq!(safe_archive_path(Path::new("./")).unwrap(), None);
}

#[test]
fn unpack_rejects_links() {
    let archive = archive_with_entry("index.html", b"ok", EntryType::Symlink);
    let tempdir = tempdir().unwrap();

    assert!(matches!(
        unpack_archive(&archive, tempdir.path()),
        Err(PortalArtifactError::ArchiveLink(_))
    ));
}

#[test]
fn unpack_limits_entries() {
    let archive = archive_of(&["a.txt", "b.txt", "c.txt", "d.txt"], 1);
    let tempdir = tempdir().unwrap();

    assert!(matches!(
        unpack_bounded(&archive, tempdir.path(), 1 << 20, 3),
        Err(PortalArtifactError::TooManyEntries(3))
    ));
    unpack_bounded(&archive, tempdir.path().join("all").as_path(), 1 << 20, 4).unwrap();
}

#[test]
fn unpack_limits_bytes() {
    // Zeros compress to almost nothing, like an archive bomb, yet unpack past the limit.
    let archive = archive_of(&["index.html"], 64 << 10);
    let tempdir = tempdir().unwrap();

    assert!(archive.len() < 1 << 10);
    assert!(matches!(
        unpack_bounded(&archive, tempdir.path(), 1 << 10, 16),
        Err(PortalArtifactError::ArchiveTooLarge(1024))
    ));
    let unpacked = fs::metadata(tempdir.path().join("index.html")).map_or(0, |file| file.len());
    assert!(unpacked <= 1 << 10);
}

#[test]
fn unpack_skips_root() {
    let archive = archive_with_entry("./", b"", EntryType::Directory);
    let tempdir = tempdir().unwrap();

    unpack_archive(&archive, tempdir.path()).unwrap();
}

#[test]
fn parent_rejects_targets() {
    for path in ["", ".", "..", "../portal", "/", "/run", "/tmp"] {
        assert!(
            matches!(
                install_parent(Path::new(path)),
                Err(PortalArtifactError::InvalidPortalDirectory(_))
            ),
            "expected {path:?} to be rejected"
        );
    }

    assert_eq!(install_parent(Path::new("portal")).unwrap(), Path::new("."));
    assert_eq!(
        install_parent(Path::new("target/portal")).unwrap(),
        Path::new("target")
    );
    assert_eq!(
        install_parent(Path::new("/run/portal")).unwrap(),
        Path::new("/run")
    );
}

#[test]
fn replace_rejects_files() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    fs::write(&target, "important data").unwrap();

    assert!(matches!(
        existing_install(&target),
        Err(PortalArtifactError::InvalidPortalDirectory(_))
    ));
    assert_eq!(fs::read_to_string(&target).unwrap(), "important data");
}

#[test]
fn replace_rejects_nonempty() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    fs::create_dir_all(&target).unwrap();
    fs::write(target.join("important.txt"), "important data").unwrap();

    assert!(matches!(
        existing_install(&target),
        Err(PortalArtifactError::InvalidPortalDirectory(_))
    ));
    assert_eq!(
        fs::read_to_string(target.join("important.txt")).unwrap(),
        "important data"
    );
}

#[test]
fn replace_allows_owned() {
    let tempdir = tempdir().unwrap();
    let empty = tempdir.path().join("empty-portal");
    fs::create_dir_all(&empty).unwrap();
    assert!(existing_install(&empty).unwrap());

    let installed = tempdir.path().join("installed-portal");
    write_portal(&installed, "old");
    assert!(existing_install(&installed).unwrap());
    assert!(!existing_install(&tempdir.path().join("missing")).unwrap());
}

#[test]
fn rename_allows_deep() {
    let tempdir = tempdir().unwrap();
    let parent = (0..4).fold(tempdir.path().to_path_buf(), |dir, _| {
        dir.join("d".repeat(80))
    });
    let (from, to) = (parent.join("staged"), parent.join("portal"));
    write_portal(&from, "new");
    assert!(to.as_os_str().len() > 260);

    rename_new(&from, &to).unwrap();

    assert_eq!(fs::read_to_string(to.join("index.html")).unwrap(), "new");
    assert!(!from.exists());
}

#[cfg(windows)]
#[test]
fn parent_allows_drive() {
    for path in [r"C:portal", r"C:\", r"C:\run", r"\\server\share\portal"] {
        assert!(
            matches!(
                install_parent(Path::new(path)),
                Err(PortalArtifactError::InvalidPortalDirectory(_))
            ),
            "expected {path:?} to be rejected"
        );
    }
    assert_eq!(
        install_parent(Path::new(r"C:\run\portal")).unwrap(),
        Path::new(r"C:\run")
    );
}

#[tokio::test]
async fn startup_restores_previous() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    write_portal(&target, "old");
    claim_backup(&previous).unwrap();
    fs::rename(&target, previous.join(BACKUP_DIR)).unwrap();
    let mut config = config(&target);
    config.artifact_url = None;

    let status = prepare_artifact_status(config, &ExtraRoots::default()).await;

    assert!(status.installed, "{:?}", status.last_error);
    assert_eq!(
        fs::read_to_string(target.join("index.html")).unwrap(),
        "old"
    );
    assert!(!previous.exists());
}

#[tokio::test]
async fn startup_ignores_sibling() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    fs::create_dir_all(&previous).unwrap();
    fs::write(previous.join("index.html"), "saved site").unwrap();
    let mut config = config(&target);
    config.artifact_url = None;

    let status = prepare_artifact_status(config, &ExtraRoots::default()).await;

    assert!(!status.installed);
    assert!(!target.exists());
    assert_eq!(
        fs::read_to_string(previous.join("index.html")).unwrap(),
        "saved site"
    );
}

#[tokio::test]
async fn foreign_directory_first() {
    // A directory with other files is refused before anything is downloaded.
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    fs::create_dir_all(&target).unwrap();
    fs::write(target.join("notes.txt"), "mine").unwrap();
    let mut config = config(&target);
    config.artifact_url = Some("http://127.0.0.1:0/portal.tar.gz".to_string());

    let status = prepare_artifact_status(config, &ExtraRoots::default()).await;

    let refused = PortalArtifactError::InvalidPortalDirectory(target.clone()).to_string();
    assert_eq!(status.last_error, Some(refused));
    assert!(target.join("notes.txt").is_file());
}

#[test]
fn replace_keeps_backup() {
    // An operator's backup at the recovery name stays, and so does the live portal.
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    write_portal(&target, "old");
    write_portal(&previous, "backup");
    let staged = tempdir.path().join("staged");
    write_portal(&staged, "new");
    let staged = TempInstallDir {
        path: staged,
        cleanup: true,
    };

    assert!(matches!(
        replace_portable(staged, &target, &previous),
        Err(PortalArtifactError::InvalidPortalDirectory(_))
    ));
    for (dir, index) in [(&target, "old"), (&previous, "backup")] {
        assert_eq!(fs::read_to_string(dir.join("index.html")).unwrap(), index);
    }
}

#[test]
fn replace_reuses_backup() {
    // A recovery directory this installer left behind does not block the next replacement.
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    write_portal(&target, "old");
    claim_backup(&previous).unwrap();
    let staged = tempdir.path().join("staged");
    write_portal(&staged, "new");
    let staged = TempInstallDir {
        path: staged,
        cleanup: true,
    };

    replace_portable(staged, &target, &previous).unwrap();

    assert_eq!(
        fs::read_to_string(target.join("index.html")).unwrap(),
        "new"
    );
    assert!(!previous.exists());
}

#[test]
fn install_replaces_portal() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    write_portal(&target, "old");
    let archive = archive_with_entry("index.html", b"new", EntryType::Regular);
    let checksum = DownloadedChecksumFile {
        bytes: b"sum".to_vec(),
        checksum: "sum".to_string(),
    };

    install_verified_artifact(&config(&target), &archive, checksum, "now".to_string()).unwrap();

    assert_eq!(
        fs::read_to_string(target.join("index.html")).unwrap(),
        "new"
    );
    // The portal and its lock file.
    assert_eq!(fs::read_dir(tempdir.path()).unwrap().count(), 2);
}

// The install lock refuses a second handle on its file until the guard closes.
// The headless image holds an empty portal folder. Its overlay file system cannot exchange that
// folder, which this test cannot show; the install makes room for the new portal instead.
#[test]
fn install_fills_folder() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    fs::create_dir(&target).unwrap();
    let archive = archive_with_entry("index.html", b"new", EntryType::Regular);
    let checksum = DownloadedChecksumFile {
        bytes: b"sum".to_vec(),
        checksum: "sum".to_string(),
    };

    install_verified_artifact(&config(&target), &archive, checksum, "now".to_string()).unwrap();

    let index = fs::read_to_string(target.join("index.html")).unwrap();
    assert_eq!(index, "new");
}

#[test]
fn lock_excludes_others() {
    let tempdir = tempdir().unwrap();
    let previous = previous_install(&tempdir.path().join("portal")).unwrap();
    let locked = lock_install(&previous).unwrap();
    let other = fs::File::open(previous.with_extension("lock")).unwrap();

    assert!(matches!(
        other.try_lock(),
        Err(fs::TryLockError::WouldBlock)
    ));
    drop(locked);
    other.try_lock().unwrap();
}

// An update that starts while another one has moved the old portal away still ends with the
// old portal recovered and the new one installed.
#[test]
fn overlapping_install_waits() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    write_portal(&target, "old");
    let locked = lock_install(&previous).unwrap();
    claim_backup(&previous).unwrap();
    let backup = previous.join(BACKUP_DIR);
    fs::rename(&target, &backup).unwrap();
    let second_config = config(&target);
    let second = std::thread::spawn(move || {
        let archive = archive_with_entry("index.html", b"new", EntryType::Regular);
        let checksum = DownloadedChecksumFile {
            bytes: b"sum".to_vec(),
            checksum: "sum".to_string(),
        };
        install_verified_artifact(&second_config, &archive, checksum, "now".to_string())
    });

    // The first install fails and restores its backup, as `replace_portable` does.
    fs::rename(&backup, &target).unwrap();
    fs::remove_dir_all(&previous).unwrap();
    drop(locked);
    second.join().unwrap().unwrap();

    assert_eq!(
        fs::read_to_string(target.join("index.html")).unwrap(),
        "new"
    );
    assert!(!previous.exists());
}

// A directory another tool creates at the recovery name after the absence check stays.
#[test]
fn claim_keeps_directory() {
    let tempdir = tempdir().unwrap();
    let previous = tempdir.path().join(".portal.previous");
    let staged = TempInstallDir::create(tempdir.path()).unwrap();
    let path = staged.path().to_path_buf();
    fs::create_dir(&previous).unwrap();

    let error = staged.persist(&previous).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert!(previous.is_dir());
    assert!(!path.exists());
}

// A claim interrupted before its marker leaves only its staging directory, so the next
// replacement still claims the recovery directory.
#[test]
fn interrupted_claim_recovers() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    write_portal(&target, "old");
    std::mem::forget(TempInstallDir::create(tempdir.path()).unwrap());
    let staged = tempdir.path().join("staged");
    write_portal(&staged, "new");
    let staged = TempInstallDir {
        path: staged,
        cleanup: true,
    };

    replace_portable(staged, &target, &previous).unwrap();

    assert_eq!(
        fs::read_to_string(target.join("index.html")).unwrap(),
        "new"
    );
    assert!(!previous.exists());
}

// A directory another tool creates at the live name before the rollback stays, and the old
// portal waits in its backup.
#[test]
fn rollback_keeps_occupant() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    write_portal(&target, "old");
    claim_backup(&previous).unwrap();
    fs::rename(&target, previous.join(BACKUP_DIR)).unwrap();
    fs::create_dir(&target).unwrap();

    let error = restore_backup(&previous, &target, std::io::Error::other("install"));
    assert!(matches!(error, PortalArtifactError::RollbackFailed { .. }));
    assert_eq!(fs::read_dir(&target).unwrap().count(), 0);
    assert_eq!(
        fs::read_to_string(previous.join(BACKUP_DIR).join("index.html")).unwrap(),
        "old"
    );

    // The next portable install refuses to discard that backup while the occupant stays.
    let staged = TempInstallDir::create(tempdir.path()).unwrap();
    write_portal(staged.path(), "new");
    assert!(matches!(
        replace_portable(staged, &target, &previous),
        Err(PortalArtifactError::BackupKept { .. })
    ));
    assert_eq!(fs::read_dir(&target).unwrap().count(), 0);
    assert_eq!(
        fs::read_to_string(previous.join(BACKUP_DIR).join("index.html")).unwrap(),
        "old"
    );
}

#[test]
fn failed_replace_restores() {
    let tempdir = tempdir().unwrap();
    let target = tempdir.path().join("portal");
    let previous = previous_install(&target).unwrap();
    write_portal(&target, "old");
    let staged = TempInstallDir {
        path: tempdir.path().join("missing"),
        cleanup: false,
    };

    assert!(matches!(
        replace_portable(staged, &target, &previous),
        Err(PortalArtifactError::Io(_))
    ));
    assert_eq!(
        fs::read_to_string(target.join("index.html")).unwrap(),
        "old"
    );
    assert!(!previous.exists());
}

fn write_portal(dir: &Path, index: &str) {
    fs::create_dir_all(dir).unwrap();
    fs::write(dir.join("index.html"), index).unwrap();
    fs::write(
        dir.join(CHECKSUM_FILE),
        "0dca71f9a1193b09a55843b1d5abc1e99445a9e1226ce42fba05edbc80b5db61  aruna-portal-dist.tar.gz\n",
    )
    .unwrap();
}

#[test]
fn manifest_status_safe() {
    let tempdir = tempdir().unwrap();
    let config = config(tempdir.path());
    let dir = portal_dir(&config);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("index.html"), "<html></html>").unwrap();
    fs::write(
        dir.join(CHECKSUM_FILE),
        "0dca71f9a1193b09a55843b1d5abc1e99445a9e1226ce42fba05edbc80b5db61  aruna-portal-dist.tar.gz\n",
    )
    .unwrap();
    fs::write(
        dir.join("portal-manifest.json"),
        r#"{
                "version": "0.1.0-portal.1",
                "source": "github-release",
                "checksum": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "fetched_at": "2026-07-01T00:00:00Z"
            }"#,
    )
    .unwrap();

    let status = installed_status(&config, &dir);

    assert!(status.installed);
    assert_eq!(status.mode, "artifact");
    assert_eq!(status.version.as_deref(), Some("0.1.0-portal.1"));
    assert_eq!(status.source.as_deref(), Some("github-release"));
    assert_eq!(
        status.checksum.as_deref(),
        config.artifact_sha256.as_deref()
    );
    assert_eq!(status.fetched_at.as_deref(), Some("2026-07-01T00:00:00Z"));
}

#[test]
fn checksum_requires_exact() {
    let bytes = b"portal artifact";
    let expected = hex::encode(sha2::Sha256::digest(bytes));

    verify_sha256(bytes, &expected).unwrap();
    assert!(matches!(
        verify_sha256(bytes, &"0".repeat(64)),
        Err(PortalArtifactError::ChecksumMismatch { .. })
    ));
}

/// A gzip tar of regular files, each holding `size` zero bytes.
fn archive_of(paths: &[&str], size: usize) -> Vec<u8> {
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut builder = Builder::new(&mut gz);
        for path in paths {
            let mut header = Header::new_gnu();
            header.set_entry_type(EntryType::Regular);
            header.set_path(path).unwrap();
            header.set_size(size as u64);
            header.set_cksum();
            builder.append(&header, Cursor::new(vec![0; size])).unwrap();
        }
        builder.finish().unwrap();
    }
    gz.finish().unwrap()
}

fn archive_with_entry(path: &str, data: &[u8], entry_type: EntryType) -> Vec<u8> {
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut builder = Builder::new(&mut gz);
        let mut header = Header::new_gnu();
        header.set_entry_type(entry_type);
        header.set_path(path).unwrap();
        header.set_size(if entry_type.is_file() {
            data.len() as u64
        } else {
            0
        });
        header.set_cksum();
        builder.append(&header, Cursor::new(data)).unwrap();
        builder.finish().unwrap();
    }
    gz.finish().unwrap()
}
