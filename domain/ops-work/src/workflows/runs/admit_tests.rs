//! Tests how a resumed or repeated run reuses or renews the remote input grants it inherits, and
//! that a realm server without a job family shard refuses a start.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::family::SubmissionId;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::input::InputContent;
use aruna_core::structs::identity::auth::SessionKind;
use aruna_core::structs::identity::realm::{RealmNode, RealmNodeKind};
use aruna_core::structs::storage::read_grant::{GrantScope, ReadGrant};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_runner::driver::drive;
use aruna_runner::testing::{RowChanges, child_changes};
use serde_json::json;

use super::super::tests::{Runs, child, runs};
use super::*;

const VERSION: Ulid = Ulid::from_bytes([6; 16]);

// A resume or repeat reuses an unexpired grant of the caller's own session and asks only for the
// input it lacks; a caller in another session drops the grant and asks its holder again.
#[tokio::test]
async fn reuses_same_session() {
    let runs = runs().await;
    let (first, second) = holders();
    let api = session(SessionKind::Api, "api-session");
    let callers = [
        (SessionKind::Api, "api-session", true),
        (SessionKind::Portal, "portal-session", false),
    ];
    for resumes in [true, false] {
        for (kind, sid, reused) in callers {
            let mut caller = runs.fixture.alice.clone();
            caller.session = session(kind, sid);
            let inherited = granted(&runs, first, api.clone());
            let mut start = follow(&runs, &caller, resumes, inherited.clone());
            start.queue_remote(&config(&runs), false).unwrap();
            let kept = if reused { vec![inherited] } else { Vec::new() };
            assert_eq!(start.captured, kept, "resumes {resumes}, {sid}");
            assert_eq!(start.remote.contains_key(&first), !reused, "{sid}");
            assert!(start.remote.contains_key(&second));
        }
    }
}

// A caller in another session gets a new grant from the holder, which the run keeps; a holder
// that declines the new read fails the start, which never falls back to the old grant.
#[tokio::test]
async fn renews_other_session() {
    let runs = runs().await;
    let read = GetVersionOperation::new(&runs.fixture.alice, runs.workflow_id, 1);
    let view = drive(read, &runs.fixture.context).await.unwrap();
    let (first, _) = holders();
    let mut caller = runs.fixture.alice.clone();
    caller.session = session(SessionKind::Portal, "portal-session");
    for resumes in [true, false] {
        let fresh = granted(&runs, first, caller.session.clone());
        let answers = vec![(fresh.resolved.clone(), fresh.captured.clone())];
        let accepted = child(Ok::<_, SubmitJobError>(answers));
        let denied = SubmitJobError::InputDenied("s3://data/f.bin".into());
        let declined = child(Err::<Vec<(InputSelection, CapturedInput)>, _>(denied));
        for (answer, renewed) in [(accepted, true), (declined, false)] {
            let api = session(SessionKind::Api, "api-session");
            let mut start = follow(&runs, &caller, resumes, granted(&runs, first, api));
            start.queue_remote(&config(&runs), false).unwrap();
            let asked = start.next_remote(view.clone(), false, false);
            assert!(
                matches!(asked, Ok(Next::Call(IoCall::Child(_)))),
                "{asked:?}"
            );
            let pins: Vec<_> = (start.asked.iter())
                .map(|pin| (pin.source_node_id, pin.key.as_str()))
                .collect();
            assert_eq!(pins, [(Some(first), "f.bin")]);
            let stored = start.capture_remote(Box::new(view.clone()), false, false, answer);
            if renewed {
                assert!(
                    matches!(stored, Ok(Next::Call(IoCall::Child(_)))),
                    "{stored:?}"
                );
                let expected = std::slice::from_ref(&fresh);
                assert_eq!(start.captured, expected, "resumes {resumes}");
            } else {
                assert_eq!(stored, Err(CatalogError::Forbidden), "resumes {resumes}");
                assert!(start.captured.is_empty(), "resumes {resumes}");
            }
        }
    }
}

// A realm server that joined after the job family placement was frozen holds no family shard, so
// its tasks could admit no child: it refuses the start with the reason, and a holder admits it.
#[tokio::test]
async fn refuses_without_shard() {
    let runs = runs().await;
    let read = GetVersionOperation::new(&runs.fixture.alice, runs.workflow_id, 1);
    let view = drive(read, &runs.fixture.context).await.unwrap();
    let (other, _) = holders();
    let realm = |late: bool| {
        let mut config = RealmConfigDocument::new(runs.fixture.alice.realm_id, Vec::new(), 2);
        config.ensure_node(other, RealmNodeKind::Server);
        if !late {
            config.ensure_node(runs.fixture.node, RealmNodeKind::Server);
        }
        config.seed_default_placement();
        config.snapshot_candidate_map();
        config.ensure_node(runs.fixture.node, RealmNodeKind::Server);
        child(Ok::<_, GetConfigError>(config))
    };
    let request = || runs.request(None, json!({}));
    let mut newcomer = StartRunOperation::new(&runs.fixture.alice, runs.serving(), request());
    let refused = newcomer.check_node(Box::new(view.clone()), false, realm(true));
    assert_eq!(
        refused,
        Err(CatalogError::Unavailable(NO_FAMILY_SHARD.into()))
    );
    let mut holder = StartRunOperation::new(&runs.fixture.alice, runs.serving(), request());
    let admitted = holder.check_node(Box::new(view), false, realm(false));
    assert!(matches!(admitted, Ok(Next::Call(_))), "{admitted:?}");
}

// The first starts of a group may make the bucket for its task files at the same moment. The one that
// loses asks again and finds the bucket.
#[tokio::test]
async fn shares_new_area() {
    let runs = runs().await;
    let read = GetVersionOperation::new(&runs.fixture.alice, runs.workflow_id, 1);
    let view = drive(read, &runs.fixture.context).await.unwrap();
    let request = runs.request(None, json!({}));
    let mut start = StartRunOperation::new(&runs.fixture.alice, runs.serving(), request);
    start.ask_area(Box::new(view), "area".into()).unwrap();
    let made = |error: CreateBucketError| child(Err::<BucketInfo, _>(error));
    let lost = CreateBucketError::StorageError(StorageError::TransactionConflict);
    let again = format!("{:?}", start.next(made(lost)).unwrap());
    assert!(again.contains("CreateBucketOperation"), "{again}");
    let found = start.next(made(CreateBucketError::BucketAlreadyExists));
    assert!(matches!(start.step, AdmitStep::AreaRight(..)), "{found:?}");
}

/// Two holders in node order; the inherited grant names the first.
fn holders() -> (NodeId, NodeId) {
    let one = aruna_ops_identity::testing::node(8);
    let two = aruna_ops_identity::testing::node(9);
    (one.min(two), one.max(two))
}

fn session(kind: SessionKind, sid: &str) -> Option<SessionRef> {
    Some(SessionRef {
        sid: sid.into(),
        kind,
        name: None,
        via: None,
    })
}

/// A resume or a repeat of an earlier run, by `caller` with a bearer token and the capture
/// `inherited`, that reads `f.bin` at the first holder and `g.bin` at the second.
fn follow(
    runs: &Runs,
    caller: &AuthContext,
    resumes: bool,
    inherited: PrecapturedInput,
) -> StartRunOperation {
    let (first, second) = holders();
    let values = json!({
        "file": format!("aruna://data/f.bin?version={VERSION}&node={first}"),
        "other": format!("aruna://data/g.bin?version={VERSION}&node={second}"),
    });
    let earlier = Some(Ulid::from_bytes([7; 16]));
    let lineage = Lineage {
        first: earlier,
        resumes: earlier.filter(|_| resumes),
        repeats: earlier.filter(|_| !resumes),
        ..Lineage::default()
    };
    let token = Some(AuthToken::bearer("fresh-token").unwrap());
    let mut start = StartRunOperation::new(caller, runs.serving(), runs.request(None, values))
        .with_token(token)
        .with_captured(vec![inherited])
        .in_lineage(lineage);
    start.stamp(10_000);
    start
}

/// The realm with this node and both holders as servers.
fn config(runs: &Runs) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::new(runs.fixture.alice.realm_id, Vec::new(), 1);
    let (first, second) = holders();
    for node in [runs.fixture.node, first, second] {
        config.nodes.push(RealmNode {
            node_id: node.to_string(),
            kind: RealmNodeKind::Server,
        });
    }
    config
}

/// A reference capture of `data/f.bin` at `holder`, granted to Alice in `session` until long
/// after the start.
fn granted(runs: &Runs, holder: NodeId, session: Option<SessionRef>) -> PrecapturedInput {
    let realm_id = runs.fixture.alice.realm_id;
    let grant = ReadGrant {
        realm_id,
        issuer: holder,
        submission_id: SubmissionId([1; 32]),
        user_id: runs.fixture.alice.user_id,
        restrictions: None,
        scope: GrantScope::Version(VersionedObjectArn {
            realm_id,
            node_id: holder,
            bucket: "data".into(),
            key: "f.bin".into(),
            version: VERSION,
        }),
        operations: vec!["s3.GetObject".into()],
        expires_at: 999,
        session,
    }
    .sign(&iroh::SecretKey::from_bytes(&[8; 32]))
    .unwrap();
    let resolved = InputSelection {
        source: InputSource::S3 {
            bucket: "data".into(),
            key: "f.bin".into(),
            version_id: Some(VERSION.to_string()),
        },
        source_node_id: Some(holder),
        dest_key: "data/f.bin".into(),
        mode: InputMode::Snapshot,
        container_path: Some("/data/f.bin".into()),
        name: None,
        description: None,
    };
    PrecapturedInput {
        pin_node_id: holder,
        pin_bucket: "data".into(),
        pin_key: "f.bin".into(),
        pin_version_id: VERSION,
        resolved,
        captured: CapturedInput {
            destination_key: "data/f.bin".into(),
            source_node_id: holder,
            version_id: VERSION,
            content: InputContent::Reference {
                etag: None,
                range_bound: false,
            },
            bytes: 10,
            policies: Vec::new(),
            source_group_id: runs.fixture.group_a,
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: Some(grant),
        },
    }
}

// A run whose job was refused goes with its key, unless a repeat queued it meanwhile.
#[test]
fn queued_run_stays() {
    let record = super::super::tests::sample_run();
    let key = Key::from(b"key".to_vec());
    let drop = || drop_run(&record, Some(key.clone())).unwrap();
    let stored = ByteView::from(record.to_bytes().unwrap());
    let dropped = child_changes(drop(), |_| Some(stored.clone())).deletes;
    let spaces: Vec<_> = dropped.iter().map(|(space, _)| *space).collect();
    let expected = [
        WORKFLOW_RUN_KEYSPACE,
        RUN_EVENT_KEYSPACE,
        RUN_IDEMPOTENCY_KEYSPACE,
    ];
    assert_eq!(spaces, expected);
    let mut queued = record.clone();
    queued.parent_job_id = Some(JobId::from_bytes([8; 16]));
    let queued = ByteView::from(queued.to_bytes().unwrap());
    let kept = child_changes(drop(), |_| Some(queued.clone()));
    assert_eq!(kept, RowChanges::default());
}

// A run that was queued meanwhile stays when its first try finds no place.
#[test]
fn full_queue_keeps() {
    let mut record = super::super::tests::sample_run();
    (record.state, record.attempts) = (RunState::Queued, 0);
    let mut queued = record.clone();
    queued.parent_job_id = Some(JobId::from_bytes([8; 16]));
    let queued = ByteView::from(queued.to_bytes().unwrap());
    let limit = Err::<SubmitJobResult, _>(SubmitJobError::ActiveJobLimit { limit: 1 });
    let answer = IoResult::Child(aruna_core::calls::ChildOutcome::new(limit));

    let node = (record.node_id, record.realm_id);
    let mut reconcile = ReconcileRunOperation::new(record.run_id, node, false, None);
    reconcile.step = ReconcileStep::SubmitJob(Box::new(record.clone()));
    let Ok(Next::Call(drop)) = reconcile.next(answer) else {
        panic!("expected the held rollback");
    };
    assert_eq!(
        child_changes(drop, |_| Some(queued.clone())),
        RowChanges::default()
    );
}
