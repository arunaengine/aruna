//! Tests that a quiesced bundle restores a whole node and that damaged bundles publish nothing.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{BundleSources, CONFIG_KEYSPACE, CONTENT_KEYSPACE, MANIFEST_KEYSPACE, write_bundle};
use crate::backup::restore_backup;
use crate::tests::fixtures::{BUCKET, OBJECT_DATA, OBJECT_KEY};
use crate::tests::fixtures::{env_lock, node_env, open_database, open_graphs, open_sync};
use crate::tests::fixtures::{named_kind, seed_node, start_node};
use aruna_core::keyspaces::{
    BLOB_LOCATIONS_KEYSPACE, NODE_STATE_KEY, NODE_STATE_KEYSPACE, RETIRED_KEYSPACES,
};
use aruna_core::structs::identity::node_state::{
    BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
use aruna_core::structs::storage::format::StoredFormat;
use aruna_core::testing::EnvGuard;
use aruna_ops_data::s3::access::get::GetAccessOperation;
use aruna_ops_data::s3::object::get::{GetObjectInput, GetObjectOperation};
use aruna_runner::driver::drive;
use commonstorage::backup::{BackupError, BackupReader, BackupRecord, BackupWriter};
use commonstorage::{Database, KeyspaceOptions, Readable};
use futures_util::StreamExt;
use std::path::Path;

const NODE_SECRET: [u8; 32] = [7; 32];
const BLOB: &[u8] = b"stored object bytes";

pub(crate) fn insert(db: &Database, keyspace: &str, key: &[u8], value: &[u8]) {
    let keyspace = db.keyspace(keyspace, KeyspaceOptions::default()).unwrap();
    keyspace.insert(key, value).unwrap();
}

fn read_value(db: &Database, keyspace: &str, key: &[u8]) -> Option<Vec<u8>> {
    let keyspace = db.keyspace(keyspace, KeyspaceOptions::default()).unwrap();
    let value = db.snapshot().get(&keyspace, key).unwrap();
    value.map(|value| value.to_vec())
}

pub(crate) fn identity() -> Vec<u8> {
    let realm_id = RealmId([3; 32]);
    let state = PersistedNodeState {
        boot_origin: BootOrigin::InitializedRealm,
        status: PersistedNodeStatus::Complete,
        realm_id,
        net_secret_key: NODE_SECRET,
        onboarding_phase: None,
        onboarding_sync_ticket: None,
        identity: PersistedNodeIdentity::User {
            owner: aruna_core::user::id::UserId::nil(realm_id),
        },
    };
    postcard::to_allocvec(&state).unwrap()
}

/// A stopped node below `root`: its database with an identity record, a Git repository,
/// local blobs, `.env` and `backends.toml`.
pub(crate) fn stopped_node(root: &Path) -> BundleSources {
    let data = root.join("data");
    let main = open_database(&data);
    insert(&main, NODE_STATE_KEYSPACE, NODE_STATE_KEY, &identity());
    insert(&main, "bundle-test", b"key", b"main");
    open_sync(&main);
    insert(&main, "sync/bundle-test", b"key", b"sync");
    drop(open_graphs(&main, &data.join("craqle")));
    insert(&main, "graph/bundle-test", b"key", b"metadata");
    let repo = data.join("git/one.git");
    std::fs::create_dir_all(repo.join("refs/heads")).unwrap();
    std::fs::write(repo.join("refs/heads/main"), "abc\n").unwrap();
    std::fs::write(repo.join("index.lock"), "partial").unwrap();
    std::fs::create_dir(repo.join("hooks")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("/run/aruna", repo.join("hooks/pre-receive")).unwrap();
    let blobs = data.join("blobstore/aruna-1/objects");
    std::fs::create_dir_all(&blobs).unwrap();
    std::fs::write(blobs.join("blob.lock"), BLOB).unwrap();
    std::fs::write(root.join(".env"), "DATABASE_DIR=/data\n").unwrap();
    std::fs::write(root.join("backends.toml"), "[backend.default]\n").unwrap();
    BundleSources {
        content_dir: data.join("blobstore"),
        craqle_path: data.join("craqle"),
        database_dir: data,
        env_file: root.join(".env"),
        backends_file: Some(root.join("backends.toml")),
    }
}

/// Whether `dir` holds a restore staging folder or a partial bundle file.
pub(crate) fn leftovers(dir: &Path) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        let is_folder = [".restore-", ".migrate-"]
            .iter()
            .any(|prefix| name.starts_with(prefix));
        is_folder || name.ends_with(".partial")
    })
}

// An empty content folder is whole only while the node store names no file in it.
#[test]
fn rejects_unmounted_content() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    std::fs::rename(&sources.content_dir, dir.path().join("aside")).unwrap();
    std::fs::create_dir(&sources.content_dir).unwrap();
    let file = dir.path().join("node.bundle");
    write_bundle(&sources, &file).unwrap();
    std::fs::remove_file(&file).unwrap();

    let elsewhere = dir.path().join("bucket").display().to_string();
    let fallback = "/data/blobstore".to_string();
    // The folder as the `.env` of the node names it, by the present and the old names.
    for (settings, root, refused) in [
        ("DATABASE_DIR=/data", elsewhere, false),
        ("DATABASE_DIR=/data", fallback.clone(), true),
        ("STORAGE_PATH=/data", fallback.clone(), true),
        ("DATABASE_DIR=/data\nCONTENT_DIR=/blobs", fallback, false),
        (
            "DATABASE_DIR=/data\nCONTENT_DIR=/blobs",
            "/blobs".into(),
            true,
        ),
        (
            "DATABASE_DIR=/data\nBLOB_ROOT=/blobs",
            "/blobs".into(),
            true,
        ),
        (
            "CONTENT_DIR=/blobs\nCONTENT_DIR=/new",
            "/blobs".into(),
            true,
        ),
    ] {
        std::fs::write(&sources.env_file, settings).unwrap();
        let location = BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root,
            storage_bucket: "aruna-1".to_string(),
            backend_path: "objects/blob".to_string(),
            ulid: ulid::Ulid::from_bytes([1; 16]),
            format: StoredFormat::default(),
            created_by: aruna_core::user::id::UserId::nil(RealmId([3; 32])),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 1,
            hashes: Default::default(),
        };
        let main = open_database(&sources.database_dir);
        let value = location.to_bytes().unwrap();
        insert(&main, BLOB_LOCATIONS_KEYSPACE, b"file", &value);
        drop(main);
        assert_eq!(
            write_bundle(&sources, &file).is_err(),
            refused,
            "{settings}"
        );
        assert_eq!(file.exists(), !refused);
        let _ = std::fs::remove_file(&file);
    }
}

#[test]
fn restores_whole_node() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let file = dir.path().join("node.bundle");
    let (bytes, stats) = write_bundle(&sources, &file).unwrap();
    assert_eq!(bytes, std::fs::metadata(&file).unwrap().len());

    let target = dir.path().join("restored");
    let restored = restore_backup(&file, &target, named_kind()).unwrap();
    assert!(restored.bundle);
    assert_eq!(restored.stats, stats);
    assert!(!leftovers(dir.path()));

    let main = open_database(&target);
    let state = read_value(&main, NODE_STATE_KEYSPACE, NODE_STATE_KEY);
    assert_eq!(state, Some(identity()), "the identity record and its keys");
    assert_eq!(read_value(&main, "bundle-test", b"key").unwrap(), b"main");
    let sync = read_value(&main, "sync/bundle-test", b"key");
    assert_eq!(sync.unwrap(), b"sync");
    let graphs = open_graphs(&main, &target.join("craqle"));
    let value = read_value(&graphs.store_database(), "graph/bundle-test", b"key");
    assert_eq!(value.unwrap(), b"metadata");

    let repo = target.join("git/one.git");
    assert_eq!(
        std::fs::read(repo.join("refs/heads/main")).unwrap(),
        b"abc\n"
    );
    assert!(!repo.join("index.lock").exists(), "Git locks stay behind");
    assert!(repo.join("hooks").is_dir() && !repo.join("hooks/pre-receive").is_symlink());
    let blob = target.join("blobstore/aruna-1/objects/blob.lock");
    assert_eq!(
        std::fs::read(blob).unwrap(),
        BLOB,
        "every blob name is kept"
    );
    let config = target.join("config");
    assert_eq!(
        std::fs::read(config.join(".env")).unwrap(),
        b"DATABASE_DIR=/data\n"
    );
    assert!(config.join("backends.toml").is_file());
}

// The restored node looks for its folder also when it holds no file yet.
#[test]
fn restores_empty_content() {
    let dir = tempfile::tempdir().unwrap();
    let mut sources = stopped_node(dir.path());
    sources.content_dir = dir.path().join("empty");
    std::fs::create_dir(&sources.content_dir).unwrap();
    let file = dir.path().join("node.bundle");
    write_bundle(&sources, &file).unwrap();
    let target = dir.path().join("restored");
    restore_backup(&file, &target, named_kind()).unwrap();
    assert!(target.join("blobstore").is_dir());
}

#[test]
fn refuses_running_node() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let running = open_database(&sources.database_dir);
    let file = dir.path().join("node.bundle");
    let refused = write_bundle(&sources, &file);
    assert!(
        matches!(&refused, Err(BackupError::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock),
        "{refused:?}"
    );
    assert!(!file.exists() && !leftovers(dir.path()));
    drop(running);
    write_bundle(&sources, &file).unwrap();
}

// A retained checkpoint lives in the stage folder, which a bundle does not hold.
#[test]
fn refuses_retained_checkpoint() {
    use aruna_core::keyspaces::NFS_STATE_KEYSPACE;
    use aruna_core::structs::storage::vfs::{BucketScope, VfsKey};

    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let main = open_database(&sources.database_dir);
    let stage = VfsKey::RetainedStage(BucketScope::new("photos", 1), ulid::Ulid::from(9_u128));
    let stage = stage.to_bytes().unwrap();
    insert(&main, NFS_STATE_KEYSPACE, &stage, b"stage");
    drop(main);
    let file = dir.path().join("node.bundle");
    let refused = write_bundle(&sources, &file);
    assert!(
        matches!(&refused, Err(BackupError::Io(error)) if error.to_string().contains("(count 1)")),
        "{refused:?}"
    );
    assert!(!file.exists() && !leftovers(dir.path()));
}

/// `bytes` written again without the section `skip`, with the manifest naming `node` if given.
fn rewrite(bytes: &[u8], skip: &str, node: Option<&[u8]>) -> Vec<u8> {
    let mut reader = BackupReader::new(bytes).unwrap();
    let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
    let mut section = String::new();
    while let Some(record) = reader.next_record().unwrap() {
        match record {
            BackupRecord::Keyspace(name) => {
                section = name;
                if section != skip {
                    writer.begin_keyspace(&section).unwrap();
                }
            }
            _ if section == skip => {}
            BackupRecord::Entry { key, value } if section == MANIFEST_KEYSPACE => {
                writer.entry(&key, node.unwrap_or(&value)).unwrap();
            }
            BackupRecord::Entry { key, value } => writer.entry(&key, &value).unwrap(),
            BackupRecord::EndKeyspace => writer.end_keyspace().unwrap(),
        }
    }
    writer.finish().unwrap().0
}

// Cut, corrupt, incomplete and mismatched bundles fail before the target is published.
#[test]
fn rejects_damaged_bundles() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let file = dir.path().join("node.bundle");
    write_bundle(&sources, &file).unwrap();
    let bytes = std::fs::read(&file).unwrap();
    let mut corrupt = bytes.clone();
    let blob = corrupt.windows(BLOB.len()).position(|bytes| bytes == BLOB);
    corrupt[blob.unwrap()] ^= 1;

    let damaged = [
        ("cut", bytes[..bytes.len() - 1].to_vec()),
        ("corrupt", corrupt),
        ("no blobs", rewrite(&bytes, CONTENT_KEYSPACE, None)),
        ("no config", rewrite(&bytes, CONFIG_KEYSPACE, None)),
        ("no manifest", rewrite(&bytes, MANIFEST_KEYSPACE, None)),
        ("other node", rewrite(&bytes, "", Some(&[9; 32]))),
    ];
    for (name, bytes) in damaged {
        let file = dir.path().join(format!("{name}.bundle"));
        std::fs::write(&file, bytes).unwrap();
        let target = dir.path().join("restored");
        assert!(
            restore_backup(&file, &target, named_kind()).is_err(),
            "{name} restored"
        );
        assert!(!target.exists(), "{name} published a target");
        assert!(!leftovers(dir.path()), "{name} left a staging folder");
    }
    let file = dir.path().join("whole.bundle");
    std::fs::write(&file, rewrite(&bytes, "", None)).unwrap();
    restore_backup(&file, &dir.path().join("restored"), named_kind()).unwrap();
}

const CHILD_ENV: &str = "ARUNA_DOCTOR_BUNDLE_CHILD";
const CHILD_TEST: &str = "bundle::tests::child_seeds_node";

/// Seeds a node in its own process, whose exit releases every store, and records what the
/// restored node must still serve: the access key, a hash of its secret and the node id.
#[tokio::test]
#[ignore = "spawned by restored_node_serves"]
async fn child_seeds_node() {
    let Some(dir) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let node = start_node().await;
    let seeded = seed_node(&node).await;
    let craqle = node.config.metadata_storage_path.clone();
    let facts = format!(
        "{}\n{}\n{}\n",
        seeded.access_key,
        blake3::hash(seeded.secret.as_bytes()).to_hex(),
        node.config.node_id,
    );
    let main = node.context.storage_handle.database().unwrap();
    drop(open_graphs(&main, Path::new(&craqle)));
    insert(&main, "graph/bundle-test", b"key", b"metadata");
    // The process ends without dropping the store worker, so its writes are synced first.
    node.context.storage_handle.sync_all().await.unwrap();
    node.stop().await;
    std::fs::write(Path::new(&dir).join("seeded"), facts).unwrap();
}

/// Seeds a node in `source` and `blobs` below `dir` through [`child_seeds_node`] and answers what
/// the child recorded. The caller holds the environment lock.
pub(crate) fn seed_stopped(dir: &Path, source: &Path, blobs: &Path) -> String {
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", CHILD_TEST, "--nocapture"])
        .env(CHILD_ENV, dir)
        .envs(node_env(source, blobs))
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    std::fs::read_to_string(dir.join("seeded")).unwrap()
}

/// Starts the node `env` names and checks that it keeps the identity in `facts`, opens its stored
/// credentials and serves its object. The caller holds the environment lock.
pub(crate) async fn check_serves(env: &[(&str, String)], facts: &str) {
    let [access_key, secret_hash, node_id] = facts.lines().collect::<Vec<_>>()[..] else {
        panic!("the child records three facts");
    };
    let _env = EnvGuard::set(env);
    let node = start_node().await;
    assert_eq!(node.config.node_id.to_string(), node_id);
    let context = node.context.as_ref();
    let access = drive(GetAccessOperation::new(access_key.to_string()), context)
        .await
        .unwrap();
    let secret = access
        .open_secret(&node.net.credential_encryption_key())
        .unwrap();
    assert_eq!(
        blake3::hash(secret.as_bytes()).to_hex().as_str(),
        secret_hash
    );
    let object = GetObjectInput {
        bucket: BUCKET.to_string(),
        key: OBJECT_KEY.to_string(),
        version_id: None,
        range: None,
        group_id: access.group_id,
        user_identity: access.user_identity,
        realm_id: node.config.realm_id,
        node_id: node.config.node_id,
    };
    let mut blob = drive(GetObjectOperation::new(object), context)
        .await
        .unwrap()
        .blob;
    let mut read = Vec::new();
    while let Some(chunk) = blob.next().await {
        read.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(read, OBJECT_DATA);
    node.stop().await;
}

// A node restored into a fresh directory keeps its identity, opens its stored credentials with
// the restored key and serves its object, while the source directories are gone.
#[tokio::test]
async fn restored_node_serves() {
    let _guard = env_lock().lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (source, blobs) = (dir.path().join("source"), dir.path().join("blobs"));
    let facts = seed_stopped(dir.path(), &source, &blobs);

    std::fs::write(dir.path().join(".env"), "DATABASE_DIR=/data\n").unwrap();
    let sources = BundleSources {
        database_dir: source.clone(),
        craqle_path: source.join("craqle"),
        content_dir: blobs.clone(),
        env_file: dir.path().join(".env"),
        backends_file: None,
    };
    let file = dir.path().join("node.bundle");
    write_bundle(&sources, &file).unwrap();
    std::fs::remove_dir_all(&source).unwrap();
    std::fs::remove_dir_all(&blobs).unwrap();
    let target = dir.path().join("restored");
    assert!(restore_backup(&file, &target, named_kind()).unwrap().bundle);
    // Stored blob locations name the blob folder, so the blobs return to `CONTENT_DIR`.
    std::fs::rename(target.join("blobstore"), &blobs).unwrap();

    let main = open_database(&target);
    let value = read_value(&main, "graph/bundle-test", b"key");
    assert_eq!(value.unwrap(), b"metadata");
    drop(main);
    check_serves(&node_env(&target, &blobs), &facts).await;
}

// A database an earlier release kept beside that of the node is never left out silently.
#[test]
fn refuses_old_stores() {
    for store in ["document-sync", "craqle/store"] {
        let dir = tempfile::tempdir().unwrap();
        let sources = stopped_node(dir.path());
        drop(open_database(sources.database_dir.join(store)));
        let file = dir.path().join("node.bundle");
        let refused = write_bundle(&sources, &file).unwrap_err().to_string();
        assert!(refused.contains("aruna-doctor migrate"), "{refused}");
        assert!(!file.exists());
    }
}

// Neither are rows that no code of this release reads.
#[test]
fn refuses_retired_rows() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let retired = RETIRED_KEYSPACES[1];
    insert(
        &open_database(&sources.database_dir),
        retired,
        b"key",
        b"row",
    );
    let file = dir.path().join("node.bundle");
    let refused = write_bundle(&sources, &file).unwrap_err().to_string();
    for part in [retired, "aruna-doctor migrate"] {
        assert!(refused.contains(part), "{refused}");
    }
    assert!(!file.exists());
}

#[test]
fn rejects_nested_target() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    let file = sources.content_dir.join("nested.bundle");

    let error = write_bundle(&sources, &file).expect_err("nested target must be rejected");
    assert!(
        matches!(error, BackupError::Io(ref io) if io.kind() == std::io::ErrorKind::InvalidInput),
        "unexpected error: {error}"
    );
    assert!(!leftovers(&sources.content_dir));
}

// A database that an earlier release kept outside the node folder is found where it is named.
#[test]
fn refuses_moved_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut sources = stopped_node(dir.path());
    sources.craqle_path = dir.path().join("moved-craqle");
    drop(open_database(sources.craqle_path.join("store")));
    let file = dir.path().join("moved.bundle");
    let refused = write_bundle(&sources, &file).unwrap_err().to_string();
    assert!(refused.contains("moved-craqle"), "{refused}");
}

#[cfg(unix)]
#[test]
fn rejects_dangling_git() {
    let dir = tempfile::tempdir().unwrap();
    let sources = stopped_node(dir.path());
    std::fs::remove_dir_all(sources.database_dir.join("git")).unwrap();
    std::os::unix::fs::symlink(
        dir.path().join("missing-git"),
        sources.database_dir.join("git"),
    )
    .unwrap();

    let file = dir.path().join("node.bundle");
    let error = write_bundle(&sources, &file).expect_err("dangling git symlink must fail");
    assert!(
        matches!(error, BackupError::Io(ref io) if io.kind() == std::io::ErrorKind::Unsupported),
        "unexpected error: {error}"
    );
    assert!(!file.exists());
}
