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

/// A supervisor with the slots, memory and deadlines `limits` gives a node.
fn node_supervisor(
    dir: &tempfile::TempDir,
    body: &str,
    limits: fn(PathBuf, String, PathBuf) -> SupervisorConfig,
) -> QuerySupervisor {
    let endpoint = "http://127.0.0.1:9".to_string();
    let config = limits(script(dir, body), endpoint, dir.path().join("spill"));
    QuerySupervisor::new(config, Arc::new(Counting::default()))
}

/// Starts one worker of each class at the same moment and answers the classes refused as busy.
async fn refused(supervisor: &QuerySupervisor, classes: &[WorkClass]) -> Vec<WorkClass> {
    let runs = (classes.iter()).map(|class| supervisor.run(*class, grant(), task()));
    let answers = futures::future::join_all(runs).await;
    let busy = (classes.iter().zip(answers)).filter(|(_, answer)| *answer == Err(QueryError::Busy));
    busy.map(|(class, _)| *class).collect()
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
async fn names_memory_limit() {
    // Only the watchdog's own code means memory: a panic aborts too, and a kill may come from
    // outside, so those stay worth another try.
    for (end, limited) in [
        ("exit 5", true),
        ("kill -ABRT $$", false),
        ("kill -KILL $$", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = node_supervisor(&dir, end, SupervisorConfig::server);
        let answer = (supervisor.run(WorkClass::Interactive, grant(), task())).await;
        let matched = match &answer {
            Err(QueryError::Failed(reason)) => limited && reason.contains("memory"),
            Err(QueryError::Unavailable(_)) => !limited,
            _ => false,
        };
        assert!(matched, "{end}: {answer:?}");
    }
}

#[tokio::test]
async fn full_slots_refuse() {
    let dir = tempfile::tempdir().unwrap();
    let (supervisor, registrar) = supervisor(&dir, "exec /bin/sleep 30", 1);
    let limits = supervisor.config.classes[&WorkClass::Interactive].clone();
    let held = supervisor.admit(WorkClass::Interactive, &limits).await;
    let _held = held.unwrap();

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

#[tokio::test]
async fn third_commit_waits() {
    // Every append is checked in this class, so several writers meet its slots at once.
    let dir = tempfile::tempdir().unwrap();
    let supervisor = node_supervisor(&dir, "exit 101", SupervisorConfig::server);

    let busy = refused(&supervisor, &[WorkClass::Maintenance; 3]).await;

    assert!(busy.is_empty(), "refused as busy: {busy:?}");
}

#[tokio::test(start_paused = true)]
async fn commit_wait_ends() {
    let dir = tempfile::tempdir().unwrap();
    let supervisor = node_supervisor(&dir, "exit 101", SupervisorConfig::server);
    let slots = supervisor.slots[&WorkClass::Maintenance].clone();
    let _held = slots.try_acquire_many_owned(2).unwrap();
    let started = tokio::time::Instant::now();

    let answer = (supervisor.run(WorkClass::Maintenance, grant(), task())).await;

    assert_eq!(answer, Err(QueryError::Busy));
    // A SQL query may hold its memory this long, and a commit has to outwait it.
    assert!(started.elapsed() > supervisor.config.classes[&WorkClass::Interactive].deadline);
}

#[tokio::test]
async fn queries_delay_commits() {
    use WorkClass::{Catalog, Interactive, Maintenance};
    let dir = tempfile::tempdir().unwrap();
    let server = node_supervisor(&dir, "exit 101", SupervisorConfig::server);
    let desktop = node_supervisor(&dir, "exit 101", SupervisorConfig::desktop);
    let queries = [Interactive, Interactive, Interactive, Catalog, Maintenance];

    let on_server = refused(&server, &queries).await;
    let on_desktop = refused(&desktop, &[Interactive, Catalog, Maintenance]).await;

    assert_eq!((on_server, on_desktop), (vec![], vec![]));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn abandoned_worker_ends() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pid");
    let body = format!("echo $$ > {}; exec /bin/sleep 30", file.display());
    let supervisor = node_supervisor(&dir, &body, SupervisorConfig::server);
    let started = async {
        loop {
            let text = std::fs::read_to_string(&file).unwrap_or_default();
            if let Some(pid) = text.strip_suffix('\n') {
                break PathBuf::from("/proc").join(pid);
            }
            tokio::task::yield_now().await;
        }
    };

    // The caller goes away while its worker runs.
    let process = tokio::select! {
        answer = supervisor.run(WorkClass::Interactive, grant(), task()) => panic!("{answer:?}"),
        process = started => process,
    };

    let ended = async {
        while process.exists() {
            tokio::task::yield_now().await;
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(10), ended).await;
    let state = std::fs::read_to_string(process.join("stat"));
    assert!(ended.is_ok(), "the worker is still there: {state:?}");
}
