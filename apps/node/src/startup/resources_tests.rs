//! Tests resource acquisition: counter rebuilds, cleanup after failed stages and boot resumption.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::shutdown::MIN_SHUTDOWN_GRACE;
use crate::startup::layout::old_stores;
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentEffect, DocumentSyncPublish, DocumentSyncRevision,
    DocumentTarget, shard_topic_id,
};
use aruna_core::document_apply::reconcile::ReconcileTopicsOperation;
use aruna_core::effects::{Effect, NetEffect, StorageEffect};
use aruna_core::errors::StorageError;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::Handle;
use aruna_core::keyspaces::{
    DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_QUARANTINE_KEYSPACE, USAGE_STATS_KEYSPACE,
};
use aruna_core::placement::transition::{TransitionRequest, plan_transition};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::reducer::placement::overlay_placement;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::node_layout::{NEW_NODE, PLACED_NODE};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::placement::record::{PlacementRef, PlacementStrategy};
use aruna_core::structs::placement::transition::{DrainLimit, ProofClaim, TransitionLimits};
use aruna_core::structs::storage::usage::{UsageCounters, global_shard_keys};
use aruna_core::structs::sync_quarantine::SyncQuarantineRecord;
use aruna_core::user::id::UserId;
use aruna_ops_work::node::counter_check::CounterCheckError;
use aruna_runner::testing::{local_net, test_context};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tempfile::tempdir;
use ulid::Ulid;

fn open_storage(dir: &tempfile::TempDir) -> StorageHandle {
    aruna_storage::storage::worker::FjallStorage::open(dir.path().to_str().expect("utf8 path"))
        .expect("storage opens")
}

/// The database that [`open_storage`] opens, for the settings of a node.
fn named_database() -> String {
    std::env::var("ARUNA_DATABASE").unwrap_or_else(|_| DatabaseKind::default().to_string())
}

async fn read_usage(storage_handle: &StorageHandle, key: Vec<u8>) -> Option<Vec<u8>> {
    let event = storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: USAGE_STATS_KEYSPACE,
            key: key.into(),
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
        panic!("expected a usage read result, got {event:?}");
    };
    value.map(|value| value.to_vec())
}

async fn ensure_usage_counters(driver_ctx: &DriverContext) -> Result<bool, CounterCheckError> {
    drive(CounterCheckOperation::new(), driver_ctx).await
}

async fn rebuild(driver_ctx: &DriverContext) {
    use aruna_ops_data::s3::usage_rebuild::RebuildStatsOperation;
    drive(RebuildStatsOperation::new(), driver_ctx)
        .await
        .expect("usage rebuild finishes");
}

// Startup only marks the counters incomplete and returns; the rebuild runs later.
#[tokio::test]
async fn counters_rebuild_shards() {
    use aruna_core::structs::storage::usage::USAGE_REBUILD_KEY;
    let temp = tempdir().expect("temp dir");
    let storage_handle = open_storage(&temp);
    let driver_ctx = test_context(storage_handle.clone());

    assert!(
        ensure_usage_counters(&driver_ctx).await.unwrap(),
        "missing shards must report a rebuild"
    );
    let marker = read_usage(&storage_handle, USAGE_REBUILD_KEY.to_vec()).await;
    assert!(marker.is_some(), "the counters must count as incomplete");
    let shard = read_usage(&storage_handle, global_shard_keys()[0].clone()).await;
    assert!(shard.is_none(), "startup must not wait for the rebuild");
    assert!(
        ensure_usage_counters(&driver_ctx).await.unwrap(),
        "an unfinished rebuild must be started again"
    );

    rebuild(&driver_ctx).await;
    assert!(
        read_usage(&storage_handle, USAGE_REBUILD_KEY.to_vec())
            .await
            .is_none()
    );
    assert!(
        !ensure_usage_counters(&driver_ctx).await.unwrap(),
        "intact shards must report no rebuild"
    );

    for key in global_shard_keys() {
        let event = storage_handle
            .send_storage_effect(StorageEffect::Read {
                key_space: USAGE_STATS_KEYSPACE,
                key: key.into(),
                txn_id: None,
            })
            .await;
        let Event::Storage(StorageEvent::ReadResult {
            value: Some(bytes), ..
        }) = event
        else {
            panic!("expected rebuilt usage shard, got {event:?}");
        };
        assert_eq!(
            UsageCounters::from_bytes(bytes.as_ref()).unwrap(),
            UsageCounters::default()
        );
    }
}

#[tokio::test]
async fn counters_rebuild_buckets() {
    use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::usage::usage_bucket_key;

    let temp = tempdir().expect("temp dir");
    let storage_handle = open_storage(&temp);
    let driver_ctx = test_context(storage_handle.clone());
    assert!(ensure_usage_counters(&driver_ctx).await.unwrap());
    rebuild(&driver_ctx).await;
    // A bucket from before bucket rows existed has shards but no row of its own.
    let info = BucketInfo {
        group_id: ulid::Ulid::from_bytes([3; 16]),
        created_at: std::time::SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: S3_BUCKET_KEYSPACE,
            key: b"older".to_vec().into(),
            value: info.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;

    assert!(
        ensure_usage_counters(&driver_ctx).await.unwrap(),
        "a bucket without a row must report a rebuild"
    );
    rebuild(&driver_ctx).await;
    let event = storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: USAGE_STATS_KEYSPACE,
            key: usage_bucket_key("older").into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::ReadResult { value: Some(_), .. })
    ));
    assert!(!ensure_usage_counters(&driver_ctx).await.unwrap());
}

// A failure with nothing fallible acquired still releases storage; later
// acquisitions stay absent rather than faked. The smallest supported grace
// funds writer phases rather than racing their acknowledgements against a zero budget.
#[tokio::test]
async fn cleanup_releases_subset() {
    let temp = tempdir().expect("temp dir");
    let storage_handle = open_storage(&temp);
    let task_handle = TaskHandle::new();
    let acquired = Acquired::new(storage_handle.clone(), task_handle);
    assert!(acquired.net_handle.is_none());
    assert!(acquired.graph_handle.is_none());
    assert!(acquired.ops_handle.is_none());

    let outcome = acquired.cleanup(MIN_SHUTDOWN_GRACE).await;
    assert!(
        outcome.complete(),
        "an idle acquired subset must release cleanly: {outcome:?}"
    );

    let event = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: "late",
            key: b"key".to_vec().into(),
            value: b"value".to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
}

// A tracked child that ignores cancellation makes the cleanup outcome
// incomplete even though the store is still closed behind the bounded
// drain; the caller must not report a clean startup cancellation.
#[tokio::test]
async fn cleanup_reports_incomplete() {
    let temp = tempdir().expect("temp dir");
    let storage_handle = open_storage(&temp);
    let task_handle = TaskHandle::new();
    let acquired = Acquired::new(storage_handle.clone(), task_handle);
    acquired.shutdown.spawn(std::future::pending());
    assert_eq!(acquired.shutdown.tracked_children(), 1);

    let outcome = acquired.cleanup(Duration::from_millis(200)).await;

    assert!(
        !outcome.background_drained,
        "a pending tracked child must not be reported drained: {outcome:?}"
    );
    assert!(!outcome.complete());

    let event = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: "late",
            key: b"key".to_vec().into(),
            value: b"value".to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));
}

// A grace below `MIN_SHUTDOWN_GRACE` cannot fund the protected tail, so the
// writer phases get no budget. A held tracked child keeps the outcome
// incomplete; it is released before the test returns.
#[tokio::test]
async fn budget_exhausted_incomplete() {
    let temp = tempdir().expect("temp dir");
    let storage_handle = open_storage(&temp);
    let task_handle = TaskHandle::new();
    let acquired = Acquired::new(storage_handle.clone(), task_handle);
    // Documented too-small grace: one second instead of the supported
    // minimum, so no writer phase has a usable budget.
    let too_small = Duration::from_secs(1);

    // The tracked child holds the background drain at its real join: it
    // reports that it started and finishes only once the test releases it.
    let (started, started_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel::<()>();
    let (finished, finished_rx) = tokio::sync::oneshot::channel();
    acquired.shutdown.spawn(async move {
        let _ = started.send(());
        let _ = release_rx.await;
        let _ = finished.send(());
    });
    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .expect("the boundary child must start")
        .expect("the boundary child must signal");

    let outcome = acquired.cleanup(too_small).await;

    assert!(
        !outcome.background_drained,
        "a held background child must not be reported drained: {outcome:?}"
    );
    assert!(
        !outcome.complete(),
        "an exhausted writer budget must not report a clean release: {outcome:?}"
    );

    let event = storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: "late",
            key: b"key".to_vec().into(),
            value: b"value".to_vec().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::Error {
            error: StorageError::Closed
        })
    ));

    release
        .send(())
        .expect("the boundary child must still wait");
    tokio::time::timeout(Duration::from_secs(5), finished_rx)
        .await
        .expect("the released boundary child must finish")
        .expect("the boundary child must report completion");
}

// A failure after any acquisition stage must release exactly the acquired
// subset: every later stage is absent and the store lock is given back.
// An unreadable stage folder must stop the start, not hide its scratch files from fences.
#[tokio::test]
async fn stage_inspection_fails() {
    use aruna_config::settings::read_settings_from;

    let temp = tempdir().expect("temp dir");
    let path = temp.path().to_str().expect("utf8 path").to_string();
    let map: std::collections::BTreeMap<String, String> = [
        ("DATABASE_DIR".to_string(), path),
        ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("S3_HOST".to_string(), "127.0.0.1:0".to_string()),
        ("S3_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("PORTAL_MODE".to_string(), "disabled".to_string()),
        ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
    ]
    .into_iter()
    .collect();
    let (config, _storage) = resolve_settings(read_settings_from(&map).unwrap())
        .await
        .expect("test settings resolve");
    // A regular file as parent makes the metadata lookup fail with ENOTDIR, even as root.
    let file = temp.path().join("not-a-folder");
    std::fs::write(&file, b"").expect("file written");
    let vfs = VfsSettings {
        stage_dir: Some(file.join("vfs-stage")),
        ..VfsSettings::default()
    };
    let error = open_vfs(&vfs, &config).expect_err("inspection error propagates");
    assert!(
        error
            .to_string()
            .contains("failed to inspect VFS stage directory")
    );
}

#[tokio::test]
async fn stage_failure_releases() {
    use aruna_config::settings::read_settings_from;

    let stages = [
        StartupStage::Net,
        StartupStage::Metadata,
        StartupStage::Blob,
        StartupStage::Compute,
        StartupStage::Ops,
        StartupStage::UsageCounters,
        StartupStage::TaskQueues,
    ];
    for stage in stages {
        let temp = tempdir().expect("temp dir");
        let path = temp.path().to_str().expect("utf8 path").to_string();
        let map: std::collections::BTreeMap<String, String> = [
            ("DATABASE_DIR".to_string(), path.clone()),
            ("ARUNA_DATABASE".to_string(), named_database()),
            ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("OPS_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("S3_HOST".to_string(), "127.0.0.1:0".to_string()),
            ("S3_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
            ("PORTAL_MODE".to_string(), "disabled".to_string()),
            ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
        ]
        .into_iter()
        .collect();

        let (config, storage) = resolve_settings(read_settings_from(&map).unwrap())
            .await
            .expect("test settings resolve");
        let task_handle = TaskHandle::new();
        let error = match acquire_resources(config, storage, task_handle, |observed| {
            if observed == stage {
                Err(format!("injected failure after {stage:?}").into())
            } else {
                Ok(())
            }
        })
        .await
        {
            Ok(_) => panic!("the injected stage failure must stop acquisition"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("injected failure"),
            "{stage:?}: {error}"
        );

        // Cleanup released every store handle: reopening the same root works. This runtime drops an
        // aborted task, and the handle in it, only once the test yields.
        let reopen = || aruna_storage::storage::worker::FjallStorage::open(&path);
        let mut reopened = reopen();
        for _ in 0..100 {
            if reopened.is_ok() {
                break;
            }
            tokio::task::yield_now().await;
            reopened = reopen();
        }
        assert!(
            reopened.is_ok(),
            "{stage:?}: storage stayed locked after cleanup: {:?}",
            reopened.err()
        );
    }
}

// A pre-cancelled startup must release the store without loading,
// generating, or persisting an identity or sending enrollment traffic.
#[tokio::test]
async fn cancelled_startup_skips() {
    use aruna_config::settings::read_settings_from;

    let temp = tempdir().expect("temp dir");
    let path = temp.path().to_str().expect("utf8 path").to_string();
    let map: std::collections::BTreeMap<String, String> = [
        ("DATABASE_DIR".to_string(), path.clone()),
        ("ARUNA_DATABASE".to_string(), named_database()),
        ("SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("P2P_SOCKET_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("S3_HOST".to_string(), "127.0.0.1:0".to_string()),
        ("S3_ADDRESS".to_string(), "127.0.0.1:0".to_string()),
        ("PORTAL_MODE".to_string(), "disabled".to_string()),
        ("ARUNA_FJALL_PERSIST_MODE".to_string(), "buffer".to_string()),
    ]
    .into_iter()
    .collect();
    let settings = read_settings_from(&map).expect("settings parse");
    let storage = super::open_storage(&settings).expect("storage opens");
    let task_handle = TaskHandle::new();
    let stop = tokio_util::sync::CancellationToken::new();
    stop.cancel();

    let outcome = acquire_with_storage(
        settings,
        storage,
        task_handle,
        &stop,
        |_| Ok(()),
        &mut || {},
    )
    .await
    .expect("an accepted stop is not a failure");
    assert!(outcome.is_none());

    let reopened = aruna_storage::storage::worker::FjallStorage::open(&path)
        .expect("cleanup released the store");
    let identity = aruna_config::identity::IdentityStore::from_storage(reopened);
    assert!(
        identity.load().await.unwrap().is_none(),
        "a pre-cancelled startup must not generate or persist an identity"
    );
}

/// Settings of a store under `path` that resolve without a network.
fn reopen_settings(path: &str) -> Settings {
    let map: std::collections::BTreeMap<String, String> = [
        ("DATABASE_DIR", path),
        ("ARUNA_DATABASE", named_database().as_str()),
        ("SOCKET_ADDRESS", "127.0.0.1:0"),
        ("S3_HOST", "127.0.0.1:0"),
        ("S3_ADDRESS", "127.0.0.1:0"),
        ("PORTAL_MODE", "disabled"),
        ("ARUNA_FJALL_PERSIST_MODE", "buffer"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect();
    aruna_config::settings::read_settings_from(&map).expect("settings parse")
}

/// Every file and folder below `root`, files with their bytes.
fn folder_files(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(root).expect("folder lists") {
        let path = entry.expect("entry reads").path();
        let bytes = match path.is_dir() {
            true => {
                found.append(&mut folder_files(&path));
                None
            }
            false => Some(std::fs::read(&path).expect("file reads")),
        };
        found.insert(path, bytes);
    }
    found
}

// The database folder is checked before it is opened, and a refused start writes nothing.
#[test]
fn refuses_other_database() {
    let kinds = [DatabaseKind::Fjall, DatabaseKind::Sqlite];
    for (held, named) in [(kinds[0], kinds[1]), (kinds[1], kinds[0])] {
        let temp = tempdir().expect("temp dir");
        drop(Database::open(held, temp.path(), OpenOptions::new()).expect("database opens"));
        let before = folder_files(temp.path());
        let mut settings = reopen_settings(temp.path().to_str().expect("utf8 path"));
        settings.database = named;

        let refused = super::open_storage(&settings).expect_err("start refused");

        let refused = refused.to_string();
        let folder = temp.path().display();
        for part in [
            format!("The folder {folder} holds a {held} database"),
            format!("Set ARUNA_DATABASE={held} to start"),
            format!("--to <new folder> --database {named}`"),
        ] {
            assert!(refused.contains(&part), "{part:?} is missing in {refused}");
        }
        let unchanged = folder_files(temp.path()) == before;
        assert!(unchanged, "the refused start wrote below {folder}");
    }
}

// The copy command names a metadata folder outside the node folder.
#[test]
fn refusal_names_paths() {
    let temp = tempdir().expect("temp dir");
    let place = |name: &str| temp.path().join(name);
    let mut settings = reopen_settings(place("node").to_str().expect("utf8 path"));
    settings.metadata_storage_path = place("graph").to_str().expect("utf8 path").to_string();
    settings.database = DatabaseKind::Sqlite;
    let held = place("node");
    drop(Database::open(DatabaseKind::Fjall, &held, OpenOptions::new()).expect("database opens"));

    let refused = super::open_storage(&settings).expect_err("start refused");

    let refused = refused.to_string();
    for part in [
        format!("The folder {} holds a fjall database", held.display()),
        format!("--craqle-path {}", place("graph").display()),
    ] {
        assert!(refused.contains(&part), "{part:?} is missing in {refused}");
    }
    assert!(!place("graph").exists(), "the refused start made a folder");
}

// Databases of an earlier release are found beside the node database or where the settings name
// them. The node then stays up, fails its health check with the reason, and starts nothing.
#[tokio::test]
async fn old_stores_hold() {
    for kind in [DatabaseKind::Fjall, DatabaseKind::Sqlite] {
        let temp = tempdir().expect("temp dir");
        let mut settings = reopen_settings(temp.path().to_str().expect("utf8 path"));
        let find = |settings: &Settings| old_stores(settings, None).expect("folders read");
        let place = |folder: &str| {
            let folder = temp.path().join(folder);
            drop(Database::open(kind, &folder, OpenOptions::new()).expect("database opens"));
            folder
        };
        assert_eq!(find(&settings), Vec::<PathBuf>::new());
        let graph = [place("craqle/store")];
        assert_eq!(find(&settings), graph);
        let both = [vec![place("document-sync")], graph.to_vec()].concat();
        assert_eq!(find(&settings), both);
        let moved = [place("moved"), place("graphs/store")];
        settings.old_sync_path = Some(moved[0].clone());
        let graphs = temp.path().join("graphs");
        settings.metadata_storage_path = graphs.to_str().expect("utf8 path").to_string();
        assert_eq!(find(&settings), moved);

        let storage = super::open_storage(&settings).expect("the node database opens");
        let main = storage.database();
        assert_eq!(
            old_stores(&settings, main.as_ref()).expect("folders read"),
            moved
        );
        let acquired = Acquired::new(storage, TaskHandle::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("port binds");
        let health = format!("http://{}/healthz", listener.local_addr().expect("address"));
        let stop = tokio_util::sync::CancellationToken::new();
        let mut drained = false;
        let mut on_drain = || drained = true;
        let held = hold_start(listener, &moved, acquired, &stop, &mut on_drain);
        let probe = async {
            let answer = reqwest::get(health).await.expect("the ops server answers");
            let status = answer.status().as_u16();
            let reason = answer.text().await.expect("the answer has a body");
            stop.cancel();
            (status, reason)
        };
        let (held, (status, reason)) = tokio::join!(held, probe);
        assert_eq!(status, 503);
        for part in ["3.0.0-alpha.159", "aruna-doctor migrate"] {
            assert!(reason.contains(part), "{part:?} is missing in {reason}");
        }
        assert!(matches!(held, Ok(None)) && drained);
    }
}

// A migrated node has its graphs in its own database, so an old folder that its settings still name
// stops nothing. One whose entries only have half of their places does not start.
#[test]
fn old_settings_ignored() {
    let temp = tempdir().expect("temp dir");
    let mut settings = reopen_settings(temp.path().to_str().expect("utf8 path"));
    let sync = temp.path().join("sync");
    settings.old_sync_path = Some(sync.clone());
    drop(Database::open(DatabaseKind::Fjall, &sync, OpenOptions::new()).expect("database opens"));
    let storage = super::open_storage(&settings).expect("the setting has no effect");
    let main = storage.database().expect("a database");
    let find = || old_stores(&settings, Some(&main)).expect("folders read");
    assert_eq!(find(), [sync]);
    let graphs = main.keyspace("graph/quads", KeyspaceOptions::default());
    graphs.expect("keyspace opens");
    assert_eq!(find(), Vec::<PathBuf>::new());
    for name in [NEW_NODE, PLACED_NODE] {
        let begun = temp.path().join(name);
        std::fs::create_dir(&begun).expect("folder is made");
        let refused = super::open_storage(&settings).expect_err("start refused");
        assert!(refused.to_string().contains("`aruna-doctor migrate` again"));
        std::fs::remove_dir(&begun).expect("folder goes");
    }
}

// The named database holds every store of the node, and a restart finds the node's identity in it.
#[tokio::test]
async fn setting_reaches_stores() {
    for kind in [DatabaseKind::Fjall, DatabaseKind::Sqlite] {
        let temp = tempdir().expect("temp dir");
        let first = start_stores(kind, temp.path()).await;
        assert_eq!(start_stores(kind, temp.path()).await, first, "{kind}");
    }
}

/// Starts a node on `kind` below `root` until its stores are open, stops it, and answers the
/// identity it started with.
async fn start_stores(kind: DatabaseKind, root: &Path) -> PersistedNodeState {
    let mut settings = reopen_settings(root.to_str().expect("utf8 path"));
    settings.database = kind;
    settings.p2p_addr = "127.0.0.1:0".parse().expect("loopback address");
    let (config, storage) = resolve_settings(settings).await.expect("settings resolve");
    let identity = config.node_state.clone();
    let opened = acquire_resources(config, storage, TaskHandle::new(), |stage| match stage {
        StartupStage::Metadata => Err("every store is open".into()),
        _ => Ok(()),
    })
    .await;
    assert!(opened.is_err_and(|error| error.to_string() == "every store is open"));
    for (store, held) in [
        ("", Some(kind)),
        ("craqle/store", None),
        ("document-sync", None),
    ] {
        let found = DatabaseKind::detect(root.join(store)).expect("folder reads");
        assert_eq!(found, held, "{store:?}");
    }
    identity
}

// A persisted identity loads unchanged from a reopened store on the repeat boot.
#[tokio::test]
async fn boot_reuses_identity() {
    use aruna_config::identity::IdentityStore;
    use aruna_config::identity::enrollment::{EnrollmentPlan, plan_enrollment};
    use aruna_core::structs::identity::auth::NodeCapabilities;

    let dir = tempdir().expect("temp dir");
    let storage = open_storage(&dir);
    let store = IdentityStore::from_storage(storage.clone());
    assert!(store.load().await.unwrap().is_none());
    let generated = store.generate().unwrap();
    store.persist(&generated).await.unwrap();
    let (derived_realm, capabilities) = store.capabilities(&generated).unwrap();
    assert_eq!(derived_realm, generated.realm_id);
    assert!(matches!(capabilities, NodeCapabilities::Management { .. }));
    drop(store);
    storage.close().await;

    let store = IdentityStore::from_storage(open_storage(&dir));
    let loaded = store
        .load()
        .await
        .unwrap()
        .expect("a persisted identity must load on the repeat boot");
    assert_eq!(loaded, generated);
    assert_eq!(
        plan_enrollment(Some(&loaded), false).unwrap(),
        EnrollmentPlan::Ready
    );
}

// An incomplete first startup must resume realm initialization after a
// reopen rather than mint a second identity.
#[tokio::test]
async fn incomplete_boot_resumes() {
    use aruna_config::StartupMode;
    use aruna_config::identity::IdentityStore;
    use aruna_core::structs::identity::node_state::PersistedNodeStatus;

    let dir = tempdir().expect("temp dir");
    let storage = open_storage(&dir);
    let store = IdentityStore::from_storage(storage.clone());
    let generated = store.generate().unwrap();
    assert!(matches!(
        generated.status,
        PersistedNodeStatus::PendingInitialization
    ));
    store.persist(&generated).await.unwrap();
    drop(store);
    storage.close().await;

    let path = dir.path().to_str().expect("utf8 path");
    let (config, _storage) = resolve_settings(reopen_settings(path))
        .await
        .expect("settings resolve");
    assert!(matches!(
        config.startup_mode,
        StartupMode::InitializeRealm { .. }
    ));
    assert_eq!(config.node_state, generated);
}

// A storage that never answers times the raise out on every try; a refusal is not tried again.
#[tokio::test(start_paused = true)]
async fn fence_retries_timeouts() {
    let node_id = iroh::SecretKey::from_bytes(&[2u8; 32]).public();
    let realm_id = RealmId::from_bytes([8u8; 32]);
    let (silent, _receivers) = StorageHandle::new();
    let context = DriverContext::storage_only(silent.clone());
    let raised = raise_fence(&context, node_id, realm_id).await;
    assert_eq!(raised, Err(IoError::Storage(StorageError::Timeout)));
    assert_eq!(silent.in_flight(), 3, "each try queued its first read");

    let (closed, receivers) = StorageHandle::new();
    drop(receivers);
    let context = DriverContext::storage_only(closed.clone());
    let raised = raise_fence(&context, node_id, realm_id).await;
    assert_eq!(raised, Err(IoError::Storage(StorageError::ChannelClosed)));
    assert_eq!(closed.get_errors(), 1, "only the first try ran");
}

// The node takes streams of its peers before the realm step of the start runs, which can wait for a
// long replay. What a former holder wrote after its report is refused in that time too.
#[tokio::test]
async fn start_knows_limits() {
    let temp = tempdir().expect("temp dir");
    let (config, storage) = resolved_store(&temp).await;
    let (realm_id, topic) = (config.realm_id, store_moved_shard(&config, &storage).await);
    let started = acquire_resources(config, storage.clone(), TaskHandle::new(), |_| Ok(())).await;
    let started = started.expect("the node starts");
    let pass = ReconcileTopicsOperation::new(realm_id, vec![topic]);
    drive(pass, &started.driver_ctx)
        .await
        .expect("the pass ends");
    let page = storage.send_storage_effect(StorageEffect::Iter {
        key_space: SYNC_QUARANTINE_KEYSPACE,
        prefix: None,
        start: None,
        limit: 8,
        txn_id: None,
    });
    let Event::Storage(StorageEvent::IterResult { values, .. }) = page.await else {
        panic!("the refused changes read");
    };
    let refused: Vec<SyncQuarantineRecord> = (values.iter())
        .map(|(_, value)| postcard::from_bytes(value).expect("the row decodes"))
        .collect();
    let reasons: Vec<_> = refused.iter().map(|row| row.reason.as_str()).collect();
    assert_eq!(
        reasons,
        ["shard publisher is outside the current holder set"]
    );
    started.net_handle.shutdown().await;
}

// A server comes up all the same when the state with the reports cannot be read.
#[tokio::test]
async fn start_survives_state() {
    let temp = tempdir().expect("temp dir");
    let (config, storage) = resolved_store(&temp).await;
    store_moved_shard(&config, &storage).await;
    let realm_id = config.realm_id;
    let key = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id }).to_vec();
    write_row(&storage, DOCUMENT_STATE_KEYSPACE, key, vec![0xff]).await;
    let started = acquire_resources(config, storage, TaskHandle::new(), |_| Ok(())).await;
    let started = started.expect("the node starts");
    started.net_handle.shutdown().await;
}

/// The settings and the open store of a new node below `temp`.
async fn resolved_store(temp: &tempfile::TempDir) -> (Config, StorageHandle) {
    let mut settings = reopen_settings(temp.path().to_str().expect("utf8 path"));
    settings.p2p_addr = "127.0.0.1:0".parse().expect("loopback address");
    settings.ops_socket_addr = "127.0.0.1:0".parse().expect("loopback address");
    resolve_settings(settings).await.expect("settings resolve")
}

async fn write_row(storage: &StorageHandle, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    let written = storage.send_storage_effect(StorageEffect::Write {
        key_space,
        key: key.into(),
        value: value.into(),
        txn_id: None,
    });
    let written = written.await;
    assert!(matches!(
        written,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn open_net(secret: iroh::SecretKey, realm_id: RealmId, storage: StorageHandle) -> NetHandle {
    let config = NetConfig {
        secret_key: Some(secret),
        realm_id,
        ..local_net()
    };
    NetHandle::new(config, storage)
        .await
        .expect("the net opens")
}

/// The key of the node that gave its only shard to the starting node and reported.
const FORMER: [u8; 32] = [5; 32];

/// Stores a realm in which this node of `config` took the only shard over from [`FORMER`], whose
/// report names no change at all, and leaves a change of that node unused in the log. Answers the
/// topic of the shard.
async fn store_moved_shard(config: &Config, storage: &StorageHandle) -> irokle::TopicId {
    use aruna_core::admin_documents::AdminDocumentOperation as Op;
    let (realm_id, former) = (config.realm_id, iroh::SecretKey::from_bytes(&FORMER));
    let mut realm = RealmConfigDocument::new(realm_id, Vec::new(), 3);
    let strategy_id = Ulid::from_bytes([9; 16]);
    let strategy = PlacementStrategy {
        strategy_id,
        name: "default".to_string(),
        replica_count: None,
        distinct_locations: false,
        affinity: Vec::new(),
        shard_count: 1,
    };
    realm.strategies = vec![strategy.clone()];
    realm.ensure_node(former.public(), RealmNodeKind::Server);
    let first = realm.freeze_map(1);
    realm.nodes.clear();
    realm.ensure_node(config.node_id, RealmNodeKind::Management);
    let second = realm.freeze_map(2);
    realm.ensure_node(former.public(), RealmNodeKind::Server);

    let topic = shard_topic_id(
        realm_id,
        &PlacementRef {
            strategy_id,
            shard: 0,
        },
    );
    let own = open_net(config.net_secret_key.clone(), realm_id, storage.clone()).await;
    own.ensure_sync_topics(&[topic], vec![former.public()])
        .await
        .unwrap();
    let sender = open_net(former.clone(), realm_id, MemoryStorage::open()).await;
    let bring = |from: &NetHandle, to: &NetHandle| {
        let ops = irokle::oplog::topological(from.document_sync_node().storage(), &topic).unwrap();
        let peer = irokle::PeerId::from_bytes(*from.node_id().as_bytes());
        let data = irokle::sync::SyncData {
            topic_id: topic,
            ops,
        };
        (to.document_sync_node()
            .receive_sync_data_from_evicting(peer, data))
        .unwrap();
    };
    bring(&own, &sender);
    let genesis = own.own_position(topic).unwrap().unwrap().genesis;
    let last = irokle::ActorClock::new();
    let limit = postcard::to_allocvec(&DrainLimit { genesis, last }).unwrap();

    let target = AdminDocumentTarget::RealmConfig { realm_id };
    let mut state = AdminDocumentState::new(target.clone());
    let mut make = |realm: &mut RealmConfigDocument, node_id, op| {
        let actor = Actor {
            node_id,
            user_id: UserId::nil(realm_id),
            realm_id,
        };
        state.apply_operation(&actor, op, Ulid::generate()).unwrap();
        overlay_placement(realm, &state, 0);
    };
    make(
        &mut realm,
        config.node_id,
        Op::PlacementStrategyUpserted { strategy },
    );
    make(
        &mut realm,
        config.node_id,
        Op::CandidateMapPublished { map: first },
    );
    let initialized = Op::ConfigActivationsInitialized {
        strategy_id,
        candidate_map_epoch: 1,
    };
    make(&mut realm, config.node_id, initialized);
    make(
        &mut realm,
        config.node_id,
        Op::CandidateMapPublished { map: second },
    );
    let request = TransitionRequest {
        transition_id: Ulid::generate(),
        strategy_id,
        buckets: vec![0],
        target_map_epoch: 2,
        limits: TransitionLimits {
            max_incomplete_buckets: 1,
            grace_ms: 0,
        },
        created_by: config.node_id,
        created_at_ms: 1,
    };
    let transition_id = request.transition_id;
    let plan = plan_transition(&realm, request).unwrap();
    make(
        &mut realm,
        config.node_id,
        Op::ConfigTransitionStarted { plan },
    );
    let barrier = Op::TransitionBarrierReported {
        transition_id,
        bucket: 0,
        reported_by: former.public(),
        frontier: Vec::new(),
    };
    make(&mut realm, former.public(), barrier);
    let claim = ProofClaim {
        realm_id,
        transition_id,
        strategy_id,
        bucket: 0,
        old_activation_epoch: 1,
        target_map_epoch: 2,
        barrier_digest: realm.transition(&transition_id).unwrap().barrier_digest(0),
        checkpoint_root: [7; 32],
        holder: config.node_id,
    };
    let proof = claim.sign(&config.net_secret_key);
    let proved = Op::TransitionProofSubmitted {
        transition_id,
        strategy_id,
        proof,
    };
    make(&mut realm, config.node_id, proved);
    let left = Op::TransitionDrainCounted {
        transition_id,
        bucket: 0,
        reported_by: former.public(),
        limit,
    };
    make(&mut realm, former.public(), left);

    let document_id = Ulid::from_parts(1, 1);
    let change = DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id: Ulid::from_parts(2, 1),
            actor: former.public(),
            updated_at_ms: 1,
        },
        kind: DocumentChangeKind::Delete,
        placement: PlacementRef {
            strategy_id,
            shard: 0,
        },
    };
    let late = DocumentSyncPublish::Delete {
        event_id: change.current.event_id,
        target: DocumentTarget::MetadataDocumentLifecycle { document_id },
        change,
        allow_genesis: false,
    };
    let publish = DocumentEffect::PublishDocuments {
        documents: vec![late],
        peers: Vec::new(),
        expected: Vec::new(),
        rows: Vec::new(),
    };
    sender
        .send_effect(Effect::Net(NetEffect::DocumentSync(publish)))
        .await;
    bring(&sender, &own);
    sender.shutdown().await;
    own.shutdown().await;

    let rows = [
        (
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            postcard::to_allocvec(&realm),
        ),
        (
            DOCUMENT_STATE_KEYSPACE,
            reducer_state_key(&target).to_vec(),
            postcard::to_allocvec(&state),
        ),
    ];
    for (key_space, key, value) in rows {
        write_row(storage, key_space, key, value.unwrap()).await;
    }
    topic
}

// Managed startup seals pending holders with published keys; lookup failures keep startup open.
#[tokio::test]
async fn managed_startup_seals() {
    use crate::startup::sweeps::seal_waiting_holders;
    use aruna_core::compute::SecretBytes;
    use aruna_core::key_seal::{SealedSecret, open_sealed};
    use aruna_core::keyspaces::{
        AUTH_KEYSPACE, REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE, USER_KEY_KEYSPACE,
    };
    use aruna_core::node::vault::NodeVaultKey;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::GroupAuthorizationDocument;
    use aruna_core::structs::identity::realm::{
        RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
    };
    use aruna_core::structs::identity::user::vault::{UserKeyRecord, user_record_key};
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::structs::storage::blob::{Backend, BackendConfig, BucketInfo};
    use aruna_core::structs::storage::encryption::{
        BlockCipher, BlockKeys, EncryptionMode, GrantState, copy_info, public_key_of,
    };
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::holders::KeyLookup;
    use aruna_core::user::id::UserId;
    use aruna_core::vault_format::key_fingerprint;
    use aruna_ops_data::s3::bucket::encryption::{EnableEncryptionOperation, EnableInput};
    use aruna_ops_data::s3::bucket::key::grant::{GrantHolderOperation, GrantInput};
    use aruna_ops_data::s3::bucket::key::install::{InstallInput, InstallKeyOperation};
    use aruna_ops_data::s3::bucket::key::lock::{LockBucketOperation, LockInput};
    use aruna_ops_data::transfer::key_status::KeyStatusOperation;
    use aruna_p2p::config::{DiscoveryMethod, RelayMethod};
    use std::collections::{BTreeMap, HashMap};
    use std::time::SystemTime;
    use ulid::Ulid;

    let dir = tempdir().expect("temp dir");
    let path = dir.path().to_str().expect("utf8 path");
    let (config, storage) = resolve_settings(reopen_settings(path))
        .await
        .expect("settings resolve");
    storage.open_vault(NodeVaultKey::derive(&config.node_state.net_secret_key));
    let net = NetHandle::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            secret_key: Some(config.net_secret_key.clone()),
            realm_id: config.realm_id,
            discovery_method: DiscoveryMethod::None,
            relay_method: RelayMethod::None,
            ..NetConfig::default()
        },
        storage.clone(),
    )
    .await
    .unwrap();
    let backend = BackendConfig {
        backend_type: Backend::FileSystem,
        root: format!("{path}/blobs"),
        service_config: HashMap::new(),
        bucket_prefix: Some("aruna-".to_string()),
        max_bucket_size: Some(1_000_000),
        multipart_bucket: Some("multipart".to_string()),
        timeouts: Default::default(),
    };
    let blob = BlobHandler::new(backend, storage.clone(), net.clone())
        .await
        .unwrap();
    let driver_ctx = DriverContext {
        storage_handle: storage.clone(),
        net_handle: Some(net),
        blob_handle: Some(blob),
        graph_handle: None,
        task_handle: Some(TaskHandle::new()),
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };

    let (realm_id, node_id) = (config.realm_id, config.node_id);
    let admin = UserId::local(Ulid::generate(), realm_id);
    let grantee = UserId::local(Ulid::generate(), realm_id);
    let other = UserId::local(Ulid::generate(), realm_id);
    let group_id = Ulid::generate();
    let actor = Actor {
        node_id,
        user_id: admin,
        realm_id,
    };
    let mut realm = RealmConfigDocument::new(realm_id, Vec::new(), 1);
    realm.seed_default_placement();
    realm.ensure_node(node_id, RealmNodeKind::Management);
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: admin,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let pub_key = |seed: u8, user_id: UserId| {
        let public_key = public_key_of(&SecretBytes::new(vec![seed; 32])).unwrap();
        UserKeyRecord {
            realm_id,
            user_id,
            record_id: Ulid::from_bytes([seed; 16]),
            key_id: format!("slot-{seed}"),
            public_key,
            fingerprint: key_fingerprint(&public_key),
            has_recovery: true,
            node_id,
            placement: PlacementRef::NIL,
            created_at_ms: 1,
            signature: None,
        }
    };
    let admin_key = pub_key(5, admin);
    let grantee_key = pub_key(6, grantee);
    let other_key = pub_key(7, other);
    let rows = [
        (
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            realm.to_bytes(&actor).unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            RealmAuthorizationDocument::default_realm_doc(realm_id)
                .to_bytes(&actor)
                .unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec(),
            GroupAuthorizationDocument::default_group_doc(admin, realm_id, group_id)
                .to_bytes(&actor)
                .unwrap(),
        ),
        (
            S3_BUCKET_KEYSPACE,
            b"managed".to_vec(),
            info.to_bytes().unwrap(),
        ),
        (
            USER_KEY_KEYSPACE,
            user_record_key(grantee, grantee_key.record_id).to_vec(),
            grantee_key.to_bytes().unwrap(),
        ),
        (
            USER_KEY_KEYSPACE,
            user_record_key(other, other_key.record_id).to_vec(),
            other_key.to_bytes().unwrap(),
        ),
    ];
    for (key_space, key, value) in rows {
        storage
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
    }

    let enabled = drive(
        EnableEncryptionOperation::new(EnableInput {
            bucket: "managed".to_string(),
            group_id,
            realm_id,
            node_id,
            caller: admin,
            mode: EncryptionMode::NodeManaged,
            cipher: BlockCipher::ChaCha20Poly1305,
            block_keys: BlockKeys::ContentDerived,
            max_unlock_ms: None,
            expected_generation: 0,
            lookups: BTreeMap::from([(admin, KeyLookup::Keys(vec![admin_key]))]),
            now_ms: 1,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();
    let key = enabled.key.key;
    drive(
        InstallKeyOperation::new(InstallInput {
            key,
            public_key: enabled.key.public_key,
            private_key: enabled.private_key,
            duration: None,
            max: None,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();

    // Lock the bucket, grant to a user with a published key, then run startup open.
    let lock = |now_ms| {
        LockBucketOperation::new(LockInput {
            bucket: "managed".to_string(),
            group_id,
            realm_id,
            node_id,
            caller: Some(admin),
            accounts: vec![admin],
            session: None,
            now_ms,
        })
    };
    drive(lock(2), &driver_ctx).await.unwrap();
    let granted = drive(
        GrantHolderOperation::new(GrantInput {
            bucket: "managed".to_string(),
            group_id,
            realm_id,
            node_id,
            user_id: grantee,
            granted_by: admin,
            lookup: KeyLookup::Keys(vec![grantee_key.clone()]),
            now_ms: 3,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();
    assert_eq!(granted.grant.state, GrantState::Pending);

    let opened = open_managed_keys(&driver_ctx, &config).await.unwrap();
    assert_eq!(opened, [("managed".to_string(), key)]);
    seal_waiting_holders(&driver_ctx, (realm_id, node_id), opened).await;
    let status = drive(
        KeyStatusOperation::new("managed".to_string(), realm_id, group_id),
        &driver_ctx,
    )
    .await
    .unwrap();
    assert!(status.unlocks.iter().any(|u| u.key == key && u.active));
    let copy = status
        .copies
        .iter()
        .find(|copy| copy.key == key && copy.user_id == grantee)
        .expect("startup must seal the active generation for the pending holder");
    let sealed = SealedSecret {
        enc: copy.enc,
        ciphertext: copy.ciphertext.clone(),
    };
    let aad = copy_info(realm_id, node_id, key, grantee, grantee_key.record_id);
    assert!(open_sealed(&[6; 32], &sealed, &aad, &[]).is_ok());
    assert!(
        status
            .grants
            .iter()
            .any(|g| g.user_id == grantee && g.state == GrantState::Ready)
    );

    // A failed key directory lookup leaves startup succeeding and the bucket unlocked.
    drive(lock(4), &driver_ctx).await.unwrap();
    drive(
        GrantHolderOperation::new(GrantInput {
            bucket: "managed".to_string(),
            group_id,
            realm_id,
            node_id,
            user_id: other,
            granted_by: admin,
            lookup: KeyLookup::Keys(vec![other_key]),
            now_ms: 5,
        }),
        &driver_ctx,
    )
    .await
    .unwrap();
    storage
        .send_storage_effect(StorageEffect::Delete {
            key_space: REALM_CONFIG_KEYSPACE,
            key: realm_id.as_bytes().to_vec().into(),
            txn_id: None,
        })
        .await;
    let opened = open_managed_keys(&driver_ctx, &config).await.unwrap();
    assert_eq!(opened, [("managed".to_string(), key)]);
    seal_waiting_holders(&driver_ctx, (realm_id, node_id), opened).await;
    let status = drive(
        KeyStatusOperation::new("managed".to_string(), realm_id, group_id),
        &driver_ctx,
    )
    .await
    .unwrap();
    assert!(status.unlocks.iter().any(|u| u.key == key && u.active));
    assert!(status.copies.iter().all(|copy| copy.user_id != other));
}
