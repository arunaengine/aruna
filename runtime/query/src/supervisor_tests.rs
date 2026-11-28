//! Tests the supervisor with stand-in executables: a worker that never answers is killed at its
//! deadline, one that dies is reported, slots refuse excess work, and credentials are revoked.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};

use aruna_core::query::{FileCompression, FileFormat, InputFile};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;

use super::*;

#[derive(Default)]
struct Counting {
    issued: AtomicUsize,
    revoked: Mutex<Vec<String>>,
}

impl QueryCredentialRegistrar for Counting {
    fn register(&self, _grant: QueryGrant) -> QueryCredential {
        let number = self.issued.fetch_add(1, Ordering::SeqCst);
        QueryCredential {
            access_key: format!("AQRY{number}"),
            secret: "secret".to_string(),
        }
    }

    fn revoke(&self, access_key: &str) {
        self.revoked.lock().unwrap().push(access_key.to_string());
    }
}

fn script(dir: &tempfile::TempDir, body: &str) -> PathBuf {
    let path = dir.path().join("worker.sh");
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}

fn supervisor(
    dir: &tempfile::TempDir,
    body: &str,
    slots: usize,
) -> (QuerySupervisor, Arc<Counting>) {
    let mut config = SupervisorConfig::server(
        script(dir, body),
        "http://127.0.0.1:9".to_string(),
        dir.path().join("spill"),
    );
    for limits in config.classes.values_mut() {
        (limits.slots, limits.deadline) = (slots, Duration::from_millis(300));
    }
    let registrar = Arc::new(Counting::default());
    (QuerySupervisor::new(config, registrar.clone()), registrar)
}

fn grant() -> QueryGrant {
    let realm = RealmId::from_bytes([1; 32]);
    QueryGrant {
        auth: AuthContext::new(UserId::nil(realm), realm),
        reads: Vec::new(),
        write: None,
        expires_at_ms: u64::MAX,
        owner: aruna_core::query::GrantOwner::Node,
    }
}

fn task() -> QueryTask {
    QueryTask::Inspect {
        file: InputFile {
            bucket: "data".to_string(),
            key: "a.csv".to_string(),
            version_id: None,
            format: FileFormat::Csv,
            compression: FileCompression::None,
        },
        offset: 0,
        rows: 1,
    }
}

#[tokio::test]
async fn silent_worker_killed() {
    let dir = tempfile::tempdir().unwrap();
    let (supervisor, registrar) = supervisor(&dir, "exec /bin/sleep 30", 1);

    let answer = supervisor
        .run(WorkClass::Interactive, grant(), task())
        .await;

    assert_eq!(answer, Err(QueryError::Deadline));
    assert_eq!(*registrar.revoked.lock().unwrap(), ["AQRY0"]);
    // The private spill directory goes with the worker.
    let spill = std::fs::read_dir(dir.path().join("spill")).unwrap();
    assert_eq!(spill.count(), 0);
}

#[tokio::test]
async fn dead_worker_reported() {
    // A worker that panics or is killed for memory leaves the node with an error, not a crash.
    let dir = tempfile::tempdir().unwrap();
    let (supervisor, registrar) = supervisor(&dir, "echo boom >&2; exit 101", 1);

    let answer = supervisor
        .run(WorkClass::Interactive, grant(), task())
        .await;

    assert!(
        matches!(answer, Err(QueryError::Unavailable(_))),
        "{answer:?}"
    );
    assert_eq!(registrar.revoked.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn full_slots_refuse() {
    let dir = tempfile::tempdir().unwrap();
    let (supervisor, registrar) = supervisor(&dir, "exec /bin/sleep 30", 1);
    let limits = supervisor.config.classes[&WorkClass::Interactive].clone();
    let _held = supervisor.admit(WorkClass::Interactive, &limits).unwrap();

    let refused = supervisor
        .run(WorkClass::Interactive, grant(), task())
        .await;
    // Catalog work keeps its own slots.
    let catalog = supervisor.run(WorkClass::Catalog, grant(), task()).await;

    assert_eq!(refused, Err(QueryError::Busy));
    assert_eq!(catalog, Err(QueryError::Deadline));
    assert_eq!(
        registrar.issued.load(Ordering::SeqCst),
        1,
        "a refused task gets no credential"
    );
}
