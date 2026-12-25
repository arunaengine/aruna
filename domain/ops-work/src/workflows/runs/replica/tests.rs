//! Tests of run copies on the holders of a group's records: the frames the run's node sends,
//! what a holder keeps or refuses, the resume of a copy and the resend of a missed final copy.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    RUN_DELIVERY_KEYSPACE, RUN_LOG_KEYSPACE, WORKFLOW_SOURCE_KEYSPACE, WORKFLOW_TOOL_KEYSPACE,
};
use aruna_core::metadata::protocol::{MetadataReadError, MetadataTransportMessage, decode_message};
use aruna_core::operation::Operation;
use aruna_core::structs::execution::workflow::{
    StoredWorkflowLanguage, ToolRecord, WorkflowRecord, WorkflowVersionRecord, tool_key,
    version_key,
};
use aruna_core::structs::execution::workflow_run::{
    ChunkKind, LogHead, ReplicatedWorkflow, RunState, WorkflowRunRecord, encode_owed, encode_page,
    head_key, page_key, run_key,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::placement::transition::CandidatePlacementMap;
use aruna_ops_identity::document_repository::GetConfigError;
use aruna_runner::driver::drive;
use aruna_workflow_contract::preflight::{RunLogEntry, RunLogPage};
use serde_json::json;
use ulid::Ulid;

use super::super::control::{Follow, FollowRunOperation};
use super::super::log::{LineageLogOperation, LoadLogOperation};
use super::super::run::FinalizeRunOperation;
use super::super::tests::runs;
use super::write::WriteStep;
use super::*;
use crate::tests::peers::peer_answer;
use crate::workflows::{Access, CatalogError};

fn pages(changes: u64) -> Vec<RunLogPage> {
    let begin = RunLogEntry::Begin {
        run_start_json: json!({"run": "start"}),
    };
    let mut entries = vec![begin];
    entries.extend((1..=changes).map(|seq| RunLogEntry::Change {
        seq,
        change_json: json!({"task": seq}),
    }));
    entries
        .chunks(2)
        .map(|entries| RunLogPage {
            entries: entries.to_vec(),
        })
        .collect()
}

fn encoded(pages: &[RunLogPage]) -> Vec<Vec<u8>> {
    pages
        .iter()
        .map(|page| encode_page(page).unwrap())
        .collect()
}

/// A copy of a run that `node` coordinates, from a run this node started.
fn copy_of(record: &WorkflowRunRecord, node: NodeId) -> WorkflowRunRecord {
    WorkflowRunRecord {
        run_id: Ulid::from_bytes([42; 16]),
        lineage: Ulid::from_bytes([42; 16]),
        node_id: node,
        state: RunState::Running,
        ..record.clone()
    }
}

// The run's node sends its run and log pages from the last sent page on, in bounded frames.
#[test]
fn frames_log_pages() {
    let record = super::super::tests::sample_run();
    let local = (record.node_id, record.realm_id);
    let pages = pages(5);
    let send = ReplicateLogOperation::new(record.run_id, local, 1);
    let frames = send.frames(&record, &pages, None).unwrap();
    assert_eq!(frames.len(), 1);
    let MetadataTransportMessage::StoreRunLog {
        run,
        first_page,
        pages: sent,
        workflow: None,
    } = decode_message(&frames[0]).unwrap()
    else {
        panic!("a store request");
    };
    assert_eq!((*run, first_page), (record.clone(), 1));
    assert_eq!(sent, encoded(&pages[1..]));
    // A node that is not the run's own never hands its copy on.
    let mut copy = ReplicateLogOperation::new(
        record.run_id,
        (aruna_ops_identity::testing::node(9), record.realm_id),
        0,
    );
    copy.first().unwrap();
    let stored = IoResult::Values(vec![Some(record.to_bytes().unwrap().into())]);
    let nothing = Next::Done(SendReport::default());
    assert_eq!(copy.next(stored).unwrap(), nothing);
    // A local device run never replicates and a holder refuses it.
    let mut local_run = record.clone();
    local_run.local_only = true;
    let mut send_local = ReplicateLogOperation::new(local_run.run_id, local, 0);
    send_local.first().unwrap();
    let stored = IoResult::Values(vec![Some(local_run.to_bytes().unwrap().into())]);
    assert_eq!(send_local.next(stored).unwrap(), nothing);
    let mut store_local = StoreReplicaOperation::new(
        local_run.node_id,
        local,
        Box::new(local_run),
        0,
        Vec::new(),
        None,
    );
    assert_eq!(store_local.first(), Err(MetadataReadError::Forbidden));
    // A sender that is not the run's node is refused before anything is read.
    let peer = aruna_ops_identity::testing::node(9);
    let mut store = StoreReplicaOperation::new(peer, local, Box::new(record), 0, Vec::new(), None);
    assert_eq!(store.first(), Err(MetadataReadError::Forbidden));
}

// A later pass reads only the log pages from its start page on. A holder that lacks the earlier
// pages makes it read those too, and that holder gets every page from page 0.
#[test]
fn reads_log_tail() {
    let record = super::super::tests::sample_run();
    let (run_id, local) = (record.run_id, (record.node_id, record.realm_id));
    let mut config = RealmConfigDocument::new(record.realm_id, Vec::new(), 3);
    let others = [1, 2].map(aruna_ops_identity::testing::node);
    for node_id in others.into_iter().chain([record.node_id]) {
        config.ensure_node(node_id, RealmNodeKind::Server);
    }
    config.seed_default_placement();
    let holders = record_holders(&config, record.group_id, record.node_id);
    assert!(!holders.is_empty(), "the run group has other holders");
    let pages = pages(9);
    let child =
        |result: Result<Vec<RunLogPage>, CatalogError>| IoResult::Child(ChildOutcome::new(result));
    let mut send = ReplicateLogOperation::new(run_id, local, 3);
    send.first().unwrap();
    let stored = IoResult::Values(vec![Some(record.to_bytes().unwrap().into())]);
    assert!(matches!(
        send.next(stored),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let configured = IoResult::Child(ChildOutcome::new(Ok::<_, GetConfigError>(config)));
    let tail = LoadLogOperation::from_page(run_id, 3, None);
    assert_eq!(send.next(configured), Ok(Next::Call(IoCall::child(tail))));
    let mut next = send.next(child(Ok(pages[3..].to_vec())));
    for (index, holder) in holders.iter().enumerate() {
        let (peer, first_page, sent) = store_request(next);
        assert_eq!((peer, first_page, sent), (*holder, 3, encoded(&pages[3..])));
        let result = match index {
            0 => Err(MetadataReadError::NotFound),
            _ => Ok(5),
        };
        next = send.next(peer_answer(
            peer,
            &MetadataTransportMessage::RunLogStored { result },
        ));
    }
    let prefix = LoadLogOperation::from_page(run_id, 0, Some(3));
    assert_eq!(next, Ok(Next::Call(IoCall::child(prefix))));
    let workflow = send.next(child(Ok(pages[..3].to_vec())));
    assert!(matches!(workflow, Ok(Next::Call(IoCall::Read(_)))));
    let full = store_request(send.next(IoResult::Values(vec![None, None, None])));
    assert_eq!(full, (holders[0], 0, encoded(&pages)));
    let stored = MetadataTransportMessage::RunLogStored { result: Ok(5) };
    let done = SendReport {
        next_page: 4,
        ..SendReport::default()
    };
    assert_eq!(
        send.next(peer_answer(holders[0], &stored)),
        Ok(Next::Done(done))
    );
}

// A range read takes the head first, then only the pages of its range that the head names.
#[test]
fn reads_page_range() {
    let run_id = Ulid::from_bytes([3; 16]);
    let head = LogHead {
        pages: 5,
        ..LogHead::default()
    };
    for (first, end, read) in [(3, None, 3..5), (0, Some(3), 0..3), (0, Some(9), 0..5)] {
        let mut load = LoadLogOperation::from_page(run_id, first, end);
        load.first().unwrap();
        let stored = IoResult::Values(vec![Some(head.to_bytes().unwrap().into())]);
        let keys = read.map(|page| (RUN_LOG_KEYSPACE, page_key(run_id, page)));
        assert_eq!(
            load.next(stored),
            Ok(Next::Call(IoCall::Read(keys.collect())))
        );
    }
}

/// The holder, first page and encoded pages of the store request in `next`.
fn store_request(next: Result<Next<SendReport>, CatalogError>) -> (NodeId, u32, Vec<Vec<u8>>) {
    let Ok(Next::Call(IoCall::Effect(effect))) = next else {
        panic!("a peer request");
    };
    let Effect::Net(NetEffect::MetadataRequest(request)) = *effect else {
        panic!("a metadata request");
    };
    let message = decode_message(&request.frame).unwrap();
    let MetadataTransportMessage::StoreRunLog {
        first_page, pages, ..
    } = message
    else {
        panic!("a store request");
    };
    (request.peer, first_page, pages)
}

// A holder keeps the copy and its pages; when the run's node is gone, the owner resumes the
// copy on the holder, and the new run replays the copied log so finished tasks are not rerun.
#[tokio::test]
async fn resumes_copied_run() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let here = runs.fixture.node;
    let gone = aruna_ops_identity::testing::node(9);
    let own = runs.started().await;
    let copy = copy_of(&own, gone);
    let pages = pages(5);
    let write =
        |run: &WorkflowRunRecord, first_page: u32, pages: Vec<Vec<u8>>| WriteReplicaOperation {
            peer: gone,
            local: here,
            run: Box::new(run.clone()),
            first_page,
            pages,
            workflow: None,
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        };
    let kept = drive(write(&copy, 0, encoded(&pages[..2])), context)
        .await
        .unwrap();
    assert_eq!(kept, 2);
    let kept = drive(write(&copy, 1, encoded(&pages[1..])), context)
        .await
        .unwrap();
    assert_eq!(kept, 3);
    let loaded = drive(LoadLogOperation::new(copy.run_id), context)
        .await
        .unwrap();
    assert_eq!(loaded, pages);
    // This node's own run is never overwritten by a copy.
    let refused = drive(write(&own, 0, Vec::new()), context).await;
    assert_eq!(refused, Err(CatalogError::Forbidden));
    let (silent, heard) = (BTreeSet::new(), BTreeSet::from([gone]));
    assert_eq!(replica_note(&copy, here, Some(&silent)), Some(UNREACHABLE));
    assert_eq!(replica_note(&copy, here, Some(&heard)), None);
    assert_eq!(replica_note(&copy, here, None), None);
    assert_eq!(replica_note(&own, here, Some(&silent)), None);

    // While the coordinator sends heartbeats, or before a just started node could hear any, its
    // run is not resumed here; the answer names it.
    let named = gone.to_string();
    for evidence in [Some(heard), None] {
        let follow = FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            copy.run_id,
            Follow::Resume,
        );
        let refused = drive(follow.with_heard(evidence), context).await;
        assert!(
            matches!(&refused, Err(CatalogError::Conflict(text)) if text.contains(&named)),
            "{refused:?}"
        );
    }
    let follow = FollowRunOperation::new(
        &runs.fixture.alice,
        runs.serving(),
        copy.run_id,
        Follow::Resume,
    );
    let resumed = drive(follow, context).await.unwrap();
    assert_eq!(resumed.resumes_run_id, Some(copy.run_id));
    assert_eq!((resumed.lineage, resumed.node_id), (copy.lineage, here));
    let replayed = drive(LineageLogOperation::new(resumed.run_id), context)
        .await
        .unwrap();
    assert_eq!(replayed, pages);
    // A run this node coordinates itself is not resumed while it runs.
    let follow = FollowRunOperation::new(
        &runs.fixture.alice,
        runs.serving(),
        own.run_id,
        Follow::Resume,
    );
    assert!(matches!(
        drive(follow, context).await,
        Err(CatalogError::Conflict(_))
    ));
}

// Someone other than the owner resumes a copy only as a realm admin.
#[test]
fn admin_resumes_copy() {
    let mut record = super::super::tests::sample_run();
    record.node_id = aruna_ops_identity::testing::node(9);
    record.created_by =
        aruna_core::user::id::UserId::new(Ulid::from_bytes([1; 16]), record.realm_id);
    let auth = AuthContext::new(
        aruna_core::user::id::UserId::new(Ulid::from_bytes([2; 16]), record.realm_id),
        record.realm_id,
    );
    let node = (aruna_ops_identity::testing::node(3), record.realm_id);
    let access = Access {
        read: true,
        write: true,
    };
    let answer = |record: &WorkflowRunRecord| {
        IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>((
            record.clone(),
            access,
        ))))
    };
    for (admin, resumed) in [(false, false), (true, true)] {
        let mut follow = FollowRunOperation::new(&auth, node, record.run_id, Follow::Resume);
        follow.first().unwrap();
        let check = follow.next(answer(&record)).unwrap();
        assert!(matches!(check, Next::Call(IoCall::Child(_))), "{check:?}");
        let decided = IoResult::Child(ChildOutcome::new(Ok::<
            _,
            aruna_core::errors::AuthorizationError,
        >(admin)));
        match follow.next(decided) {
            Ok(Next::Call(IoCall::Child(_))) => assert!(resumed),
            Err(CatalogError::Forbidden) => assert!(!resumed),
            other => panic!("{other:?}"),
        }
    }
    // A repeat never takes a copy that has not ended.
    let mut follow = FollowRunOperation::new(&auth, node, record.run_id, Follow::Repeat);
    follow.first().unwrap();
    assert!(matches!(
        follow.next(answer(&record)),
        Err(CatalogError::Conflict(_))
    ));
}

// A replica refuses a page gap and never lets an older shorter tail overwrite a newer tail page.
#[tokio::test]
async fn guards_replica_gaps() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let here = runs.fixture.node;
    let gone = aruna_ops_identity::testing::node(9);
    let own = runs.started().await;
    let copy = copy_of(&own, gone);
    let write =
        |run: &WorkflowRunRecord, first_page: u32, pages: Vec<Vec<u8>>| WriteReplicaOperation {
            peer: gone,
            local: here,
            run: Box::new(run.clone()),
            first_page,
            pages,
            workflow: None,
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        };
    let page = |entries: Vec<RunLogEntry>| vec![encode_page(&RunLogPage { entries }).unwrap()];
    // Page 1 before page 0 is a gap and must return NotFound so the sender backfills from 0.
    let gap = drive(write(&copy, 1, page(vec![])), context).await;
    assert_eq!(gap, Err(CatalogError::NotFound));

    // Write a 2-entry tail page, then try to overwrite it with an older 1-entry snapshot.
    let newer = vec![
        RunLogEntry::Begin {
            run_start_json: serde_json::json!({"run": 1}),
        },
        RunLogEntry::Change {
            seq: 1,
            change_json: serde_json::json!({"task": 1}),
        },
    ];
    let older = vec![newer[0].clone()];
    drive(write(&copy, 0, page(newer.clone())), context)
        .await
        .unwrap();
    drive(write(&copy, 0, page(older)), context).await.unwrap();
    let loaded = drive(LoadLogOperation::new(copy.run_id), context)
        .await
        .unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].entries, newer);

    // Delayed non-terminal snapshots never overwrite a terminal run record on the replica.
    let mut done_copy = copy.clone();
    done_copy.state = RunState::Succeeded;
    done_copy.last_event_seq = 5;
    drive(write(&done_copy, 0, Vec::new()), context)
        .await
        .unwrap();
    let mut stale = copy.clone();
    stale.state = RunState::Running;
    stale.last_event_seq = 2;
    drive(write(&stale, 0, Vec::new()), context).await.unwrap();
    let stored = drive(
        super::super::reads::RunSnapshotOperation::new(&runs.fixture.alice, copy.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(stored.record.state, RunState::Succeeded);
    assert_eq!(stored.record.last_event_seq, 5);

    // Cross-node Repeat never silently rebinds an output pinned to the original coordinator.
    let mut pinned = done_copy.clone();
    pinned.run_id = Ulid::from_bytes([43; 16]);
    pinned.lineage = pinned.run_id;
    pinned.output = Some(aruna_core::structs::execution::workflow_run::RunOutput {
        bucket: "results".into(),
        prefix: "out/".into(),
        node_id: Some(gone),
        dataset_json: None,
    });
    drive(write(&pinned, 0, Vec::new()), context).await.unwrap();
    let repeated = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            pinned.run_id,
            Follow::Repeat,
        ),
        context,
    )
    .await;
    assert!(
        matches!(repeated, Err(CatalogError::Invalid(_))),
        "{repeated:?}"
    );
    let resumed = drive(
        FollowRunOperation::new(
            &runs.fixture.alice,
            runs.serving(),
            pinned.run_id,
            Follow::Resume,
        ),
        context,
    )
    .await
    .unwrap();
    assert_eq!(resumed.output.unwrap().node_id, Some(here));
}

// Large workflow sources and updated tools transfer across bounded frames and only expose the
// copy as resumable once the final metadata frame commits.
#[tokio::test]
async fn chunks_large_replicas() {
    use aruna_core::effects::StorageEffect;
    use aruna_core::structs::execution::workflow::{StoredFile, WorkflowFiles};

    let runs = runs().await;
    let context = &runs.fixture.context;
    let here = runs.fixture.node;
    let gone = aruna_ops_identity::testing::node(9);
    let own = runs.started().await;
    let copy = copy_of(&own, gone);
    let wf_id = Ulid::from_bytes([77; 16]);
    let mut remote = copy.clone();
    remote.run_id = Ulid::from_bytes([78; 16]);
    remote.lineage = remote.run_id;
    remote.workflow_id = wf_id;
    remote.version = 1;
    remote.values_json = serde_json::json!({"big": "r".repeat(2600)}).to_string();

    let wf = WorkflowRecord {
        workflow_id: wf_id,
        group_id: remote.group_id,
        name: "chunked".into(),
        description: Some("w".repeat(2300)),
        language: StoredWorkflowLanguage::Uwe,
        visibility: aruna_core::structs::execution::workflow::WorkflowVisibility::Group,
        version_count: 1,
        edam_formats: Vec::new(),
        created_by: remote.created_by,
        created_at_ms: 1,
        updated_at_ms: 1,
        automation_id: None,
    };
    let source_files = WorkflowFiles {
        files: vec![StoredFile {
            path: "workflow.uwe.yaml".into(),
            content: vec![b'x'; 2500],
            executable: false,
        }],
    };
    let ver = WorkflowVersionRecord {
        workflow_id: wf_id,
        version: 1,
        language: StoredWorkflowLanguage::Uwe,
        entrypoint: "workflow.uwe.yaml".into(),
        files: vec!["workflow.uwe.yaml".into()],
        digest: aruna_core::workflow::source_digest(&source_files.source()),
        commit: None,
        message: Some("v".repeat(2300)),
        uwe_yaml: Some("steps:\n  a:\n    tool: bigtool\n".into()),
        images: Default::default(),
        inspection: Default::default(),
        created_by: remote.created_by,
        created_at_ms: 1,
    };
    let tool_v1 = ToolRecord {
        tool_id: "bigtool".into(),
        version: "1.0".into(),
        group_id: remote.group_id,
        title: "bigtool".into(),
        curation: Default::default(),
        definition: serde_json::json!({"id": "bigtool", "rev": 1}).to_string(),
        files: vec![StoredFile {
            path: "run.sh".into(),
            content: vec![b't'; 2200],
            executable: true,
        }],
        created_by: remote.created_by,
        created_at_ms: 10,
    };
    let mut tool_v2 = tool_v1.clone();
    tool_v2.definition = serde_json::json!({"id": "bigtool", "rev": 2}).to_string();
    tool_v2.created_at_ms = 20;

    // Seed an older tool definition first to verify replica updates replace stale tool rows.
    context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: WORKFLOW_TOOL_KEYSPACE,
            key: tool_key(&tool_v1.tool_id, &tool_v1.version, tool_v1.group_id),
            value: tool_v1.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;

    let bundle = ReplicatedWorkflow {
        workflow: wf.to_bytes().unwrap(),
        version: ver.to_bytes().unwrap(),
        source: Some(source_files.to_bytes().unwrap()),
        tools: vec![tool_v2.to_bytes().unwrap()],
        chunks: Vec::new(),
        more: false,
        stub_run: false,
        transfer_id: 0,
    };
    let send = ReplicateLogOperation::new(remote.run_id, (gone, remote.realm_id), 0);
    let mut log = pages(3);
    // Include one oversized log page (> limit) so page chunking and frame bounds are exercised.
    log.push(RunLogPage {
        entries: vec![RunLogEntry::Change {
            seq: 99,
            change_json: serde_json::json!({ "blob": "z".repeat(2600) }),
        }],
    });
    let limit = 2048;
    let frames = send
        .frames_bounded(0, &remote, &log, Some(bundle), limit)
        .unwrap();
    assert!(frames.len() >= 6, "expected bounded multi-frame transfer");
    for frame in &frames {
        assert!(
            frame.len() <= limit,
            "frame {} exceeds limit {limit}",
            frame.len()
        );
    }

    // Apply all frames in order; `more: true` frames before the commit must keep the run hidden.
    let mut applied_more = 0;
    let mut committed = false;
    for frame in &frames {
        let MetadataTransportMessage::StoreRunLog {
            run,
            first_page,
            pages,
            workflow,
        } = decode_message(frame).unwrap()
        else {
            panic!("expected StoreRunLog");
        };
        let is_more = workflow.as_ref().is_some_and(|w| w.more);
        drive(
            WriteReplicaOperation {
                peer: gone,
                local: here,
                run,
                first_page,
                pages,
                workflow,
                now_ms: 0,
                step: WriteStep::Read(Vec::new()),
                kept: 0,
            },
            context,
        )
        .await
        .unwrap();
        if is_more {
            applied_more += 1;
            if !committed {
                let hidden = drive(
                    super::super::reads::RunSnapshotOperation::new(
                        &runs.fixture.alice,
                        remote.run_id,
                    ),
                    context,
                )
                .await;
                assert_eq!(hidden, Err(CatalogError::NotFound));
                let hidden_ver = drive(
                    crate::workflows::versions::GetVersionOperation::new(
                        &runs.fixture.alice,
                        wf_id,
                        1,
                    )
                    .with_files(),
                    context,
                )
                .await;
                assert_eq!(hidden_ver, Err(CatalogError::NotFound));
                let live_tools = drive(
                    crate::workflows::ScanOperation::<ToolRecord>::of_groups(Some(
                        [remote.group_id].into(),
                    )),
                    context,
                )
                .await
                .unwrap();
                let live = live_tools
                    .into_iter()
                    .find(|(_, t)| t.tool_id == "bigtool")
                    .unwrap()
                    .1;
                assert_eq!(live.definition, tool_v1.definition);
            }
        } else {
            committed = true;
        }
    }
    assert!(applied_more >= 3);
    let stored = drive(
        super::super::reads::RunSnapshotOperation::new(&runs.fixture.alice, remote.run_id),
        context,
    )
    .await
    .unwrap();
    assert_eq!(stored.record.run_id, remote.run_id);
    assert_eq!(stored.record.values_json, remote.values_json);
    let stored_ver = drive(
        crate::workflows::versions::GetVersionOperation::new(&runs.fixture.alice, wf_id, 1)
            .with_files(),
        context,
    )
    .await
    .unwrap();
    assert_eq!(stored_ver.workflow.description, wf.description);
    assert_eq!(stored_ver.version.message, ver.message);
    assert_eq!(stored_ver.files.as_ref(), Some(&source_files));
    assert_eq!(
        drive(LoadLogOperation::new(remote.run_id), context)
            .await
            .unwrap(),
        log
    );
    let stored_tool = drive(
        crate::workflows::ScanOperation::<ToolRecord>::of_groups(Some([remote.group_id].into())),
        context,
    )
    .await
    .unwrap();
    let updated = stored_tool
        .into_iter()
        .find(|(_, t)| t.tool_id == "bigtool")
        .unwrap()
        .1;
    assert_eq!(updated.definition, tool_v2.definition);

    // Reimporting identical bytes with a newer timestamp advances the timestamp so a delayed
    // intermediate definition cannot regress it; equal timestamps converge deterministically.
    let mut tool_reimport = tool_v2.clone();
    tool_reimport.created_at_ms = 40;
    let mut tool_mid = tool_v2.clone();
    tool_mid.definition = serde_json::json!({"id": "bigtool", "rev": 25}).to_string();
    tool_mid.created_at_ms = 30;
    let v2_bytes = tool_v2.to_bytes().unwrap();
    let v3_bytes = tool_reimport.to_bytes().unwrap();
    let mid_bytes = tool_mid.to_bytes().unwrap();
    assert!(
        tool_update(Some(&v2_bytes), &v3_bytes, remote.group_id)
            .unwrap()
            .is_some(),
        "newer reimport of identical definition must advance stored timestamp"
    );
    assert!(
        tool_update(Some(&v3_bytes), &mid_bytes, remote.group_id)
            .unwrap()
            .is_none(),
        "delayed intermediate timestamp must not overwrite newer reimport"
    );
    let mut tool_tie_a = tool_reimport.clone();
    tool_tie_a.definition = serde_json::json!({"id": "bigtool", "rev": "a"}).to_string();
    let mut tool_tie_b = tool_reimport.clone();
    tool_tie_b.definition = serde_json::json!({"id": "bigtool", "rev": "z"}).to_string();
    let tie_a = tool_tie_a.to_bytes().unwrap();
    let tie_b = tool_tie_b.to_bytes().unwrap();
    assert!(
        tool_update(Some(&tie_a), &tie_b, remote.group_id)
            .unwrap()
            .is_some(),
        "equal timestamp converges to the lexicographically larger record"
    );
    assert!(
        tool_update(Some(&tie_b), &tie_a, remote.group_id)
            .unwrap()
            .is_none(),
        "equal timestamp does not oscillate back to the smaller record"
    );

    // Composed tool selection uses parsed graph references and exact/latest version rules.
    let graph = crate::workflows::GraphView {
        graph: aruna_workflow_contract::preflight::WorkflowGraph {
            nodes: vec![
                aruna_workflow_contract::preflight::GraphNode {
                    id: "s1".into(),
                    label: "s1".into(),
                    kind: NodeKind::Step,
                    tool: Some("bigtool".into()),
                    version: Some("1.0".into()),
                    file: None,
                    line: None,
                },
                aruna_workflow_contract::preflight::GraphNode {
                    id: "s2".into(),
                    label: "s2".into(),
                    kind: NodeKind::Step,
                    tool: Some("unpinned".into()),
                    version: None,
                    file: None,
                    line: None,
                },
            ],
            edges: Vec::new(),
        },
        complete: true,
    };
    let graph_json = serde_json::to_string(&graph).unwrap();
    let mut big_v2_ver = tool_v1.clone();
    big_v2_ver.version = "2.0".into();
    let mut unpinned_v1 = tool_v1.clone();
    unpinned_v1.tool_id = "unpinned".into();
    unpinned_v1.version = "1.0".into();
    let mut unpinned_v2 = unpinned_v1.clone();
    unpinned_v2.version = "2.0".into();
    let mut unrelated = tool_v1.clone();
    unrelated.tool_id = "other".into();
    let picked = used_tools(
        &[],
        Some(&graph_json),
        vec![
            tool_v1.clone(),
            big_v2_ver.clone(),
            unpinned_v1,
            unpinned_v2.clone(),
            unrelated,
        ],
    );
    let picked_ids: Vec<(String, String)> =
        picked.into_iter().map(|t| (t.tool_id, t.version)).collect();
    assert_eq!(
        picked_ids,
        vec![
            ("bigtool".to_string(), "1.0".to_string()),
            ("unpinned".to_string(), "2.0".to_string()),
        ]
    );
    let override_picked = used_tools(
        &[("bigtool".to_string(), "2.0".to_string())],
        Some(&graph_json),
        vec![tool_v1, big_v2_ver],
    );
    assert_eq!(override_picked.len(), 1);
    assert_eq!(override_picked[0].version, "2.0");

    // An existing source row must still reject a malformed or mismatched incoming source payload.
    let wrong_files = WorkflowFiles {
        files: vec![StoredFile {
            path: "workflow.uwe.yaml".into(),
            content: b"tampered".to_vec(),
            executable: false,
        }],
    };
    for bad_source in [b"not-postcard".to_vec(), wrong_files.to_bytes().unwrap()] {
        let bad_bundle = ReplicatedWorkflow {
            source: Some(bad_source),
            ..ReplicatedWorkflow::default()
        };
        let rejected = drive(
            WriteReplicaOperation {
                peer: gone,
                local: here,
                run: Box::new(remote.clone()),
                first_page: 0,
                pages: Vec::new(),
                workflow: Some(bad_bundle),
                now_ms: 0,
                step: WriteStep::Read(Vec::new()),
                kept: 0,
            },
            context,
        )
        .await;
        assert_eq!(rejected, Err(CatalogError::Forbidden));
    }

    // Zero-ID frames carrying chunks are rejected even when `more` is false.
    let zero_chunk = ReplicatedWorkflow {
        chunks: vec![ReplicatedChunk {
            kind: ChunkKind::Source,
            index: 0,
            total: 2,
            data: b"part".to_vec(),
        }],
        more: false,
        transfer_id: 0,
        ..ReplicatedWorkflow::default()
    };
    assert_eq!(
        drive(
            WriteReplicaOperation {
                peer: gone,
                local: here,
                run: Box::new(remote.clone()),
                first_page: 0,
                pages: Vec::new(),
                workflow: Some(zero_chunk),
                now_ms: 0,
                step: WriteStep::Read(Vec::new()),
                kept: 0,
            },
            context,
        )
        .await,
        Err(CatalogError::Forbidden)
    );

    // Duplicate source representations (assembled chunk plus inline source) are rejected.
    let good_src = source_files.to_bytes().unwrap();
    let dup_source = ReplicatedWorkflow {
        source: Some(b"tampered".to_vec()),
        chunks: vec![ReplicatedChunk {
            kind: ChunkKind::Source,
            index: 0,
            total: 1,
            data: good_src.clone(),
        }],
        more: false,
        transfer_id: 90,
        ..ReplicatedWorkflow::default()
    };
    assert_eq!(
        drive(
            WriteReplicaOperation {
                peer: gone,
                local: here,
                run: Box::new(remote.clone()),
                first_page: 0,
                pages: Vec::new(),
                workflow: Some(dup_source),
                now_ms: 0,
                step: WriteStep::Read(Vec::new()),
                kept: 0,
            },
            context,
        )
        .await,
        Err(CatalogError::Forbidden)
    );

    // Duplicate completed chunks for the same target within an intermediate frame are rejected.
    let dup_more = ReplicatedWorkflow {
        chunks: vec![
            ReplicatedChunk {
                kind: ChunkKind::Source,
                index: 0,
                total: 1,
                data: good_src.clone(),
            },
            ReplicatedChunk {
                kind: ChunkKind::Source,
                index: 0,
                total: 1,
                data: wrong_files.to_bytes().unwrap(),
            },
        ],
        more: true,
        transfer_id: 90,
        ..ReplicatedWorkflow::default()
    };
    assert_eq!(
        drive(
            WriteReplicaOperation {
                peer: gone,
                local: here,
                run: Box::new(remote.clone()),
                first_page: 0,
                pages: Vec::new(),
                workflow: Some(dup_more),
                now_ms: 0,
                step: WriteStep::Read(Vec::new()),
                kept: 0,
            },
            context,
        )
        .await,
        Err(CatalogError::Forbidden)
    );

    // LoadLogOperation reads head_key and numbered page keys directly without scanning manifests.
    let mut loader = LoadLogOperation::new(remote.run_id);
    assert!(matches!(
        loader.first().unwrap(),
        Next::Call(IoCall::Read(keys)) if keys.len() == 1 && keys[0].1 == head_key(remote.run_id)
    ));

    // An expired staged transfer is reclaimed when a new transfer begins, and finalization
    // deletes all remaining staged rows for the peer.
    let expired_key = staged_key(remote.run_id, gone, 80, ChunkKind::Source);
    let expired_meta = stage_meta_key(remote.run_id, gone, 80);
    context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: RUN_LOG_KEYSPACE,
            key: expired_key.clone(),
            value: good_src.clone().into(),
            txn_id: None,
        })
        .await;
    context
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: RUN_LOG_KEYSPACE,
            key: expired_meta.clone(),
            value: 1u64.to_be_bytes().to_vec().into(),
            txn_id: None,
        })
        .await;

    // An abandoned intermediate transfer's staged tool must never publish on a later transfer.
    let mut abandoned = tool_v2.clone();
    abandoned.tool_id = "abandoned".into();
    abandoned.version = "1.0".into();
    let stage_old = ReplicatedWorkflow {
        tools: vec![abandoned.to_bytes().unwrap()],
        more: true,
        transfer_id: 91,
        ..ReplicatedWorkflow::default()
    };
    drive(
        WriteReplicaOperation {
            peer: gone,
            local: here,
            run: Box::new(remote.clone()),
            first_page: 0,
            pages: Vec::new(),
            workflow: Some(stage_old),
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        },
        context,
    )
    .await
    .unwrap();
    // Transfer 91 starting must have reclaimed expired transfer 80.
    let gone_old = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: RUN_LOG_KEYSPACE,
            key: expired_key,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        gone_old,
        aruna_core::events::Event::Storage(aruna_core::events::StorageEvent::ReadResult {
            value: None,
            ..
        })
    ));
    let retry_commit = ReplicatedWorkflow {
        more: false,
        transfer_id: 92,
        ..ReplicatedWorkflow::default()
    };
    drive(
        WriteReplicaOperation {
            peer: gone,
            local: here,
            run: Box::new(remote.clone()),
            first_page: 0,
            pages: Vec::new(),
            workflow: Some(retry_commit),
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        },
        context,
    )
    .await
    .unwrap();
    let after_retry = drive(
        crate::workflows::ScanOperation::<ToolRecord>::of_groups(Some([remote.group_id].into())),
        context,
    )
    .await
    .unwrap();
    assert!(
        after_retry.iter().all(|(_, t)| t.tool_id != "abandoned"),
        "abandoned tool from transfer 91 must not publish under transfer 92"
    );
    // Transfer 92 committing must also delete abandoned transfer 91's durable staged rows.
    let staged_left = context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: RUN_LOG_KEYSPACE,
            prefix: Some(stage_prefix(remote.run_id, gone)),
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        staged_left,
        aruna_core::events::Event::Storage(aruna_core::events::StorageEvent::IterResult {
            values,
            ..
        }) if values.is_empty()
    ));

    // Missing source row on a replacement holder triggers NotFound so sender backfills from 0.
    context
        .storage_handle
        .send_storage_effect(StorageEffect::Delete {
            key_space: WORKFLOW_SOURCE_KEYSPACE,
            key: version_key(wf_id, 1),
            txn_id: None,
        })
        .await;
    let missing_src = drive(
        WriteReplicaOperation {
            peer: gone,
            local: here,
            run: Box::new(remote.clone()),
            first_page: 0,
            pages: Vec::new(),
            workflow: None,
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        },
        context,
    )
    .await;
    assert_eq!(missing_src, Err(CatalogError::NotFound));

    // Malformed source bytes or a digest mismatch with the stored version are rejected.
    for bad_source in [b"not-postcard".to_vec(), wrong_files.to_bytes().unwrap()] {
        let bad_bundle = ReplicatedWorkflow {
            source: Some(bad_source),
            ..ReplicatedWorkflow::default()
        };
        let rejected = drive(
            WriteReplicaOperation {
                peer: gone,
                local: here,
                run: Box::new(remote.clone()),
                first_page: 0,
                pages: Vec::new(),
                workflow: Some(bad_bundle),
                now_ms: 0,
                step: WriteStep::Read(Vec::new()),
                kept: 0,
            },
            context,
        )
        .await;
        assert_eq!(rejected, Err(CatalogError::Forbidden));
    }
}

// Existing remote run copies stay bound to their original coordinator node and group_id.
#[tokio::test]
async fn binds_replica_owner() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let here = runs.fixture.node;
    let owner = aruna_ops_identity::testing::node(9);
    let spoof = aruna_ops_identity::testing::node(10);
    let own = runs.started().await;
    let copy = copy_of(&own, owner);
    drive(
        WriteReplicaOperation {
            peer: owner,
            local: here,
            run: Box::new(copy.clone()),
            first_page: 0,
            pages: Vec::new(),
            workflow: None,
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        },
        context,
    )
    .await
    .unwrap();

    // Another peer claiming to own the run cannot hijack or overwrite the stored copy.
    let mut hijacked = copy.clone();
    hijacked.node_id = spoof;
    let err = drive(
        WriteReplicaOperation {
            peer: spoof,
            local: here,
            run: Box::new(hijacked),
            first_page: 0,
            pages: Vec::new(),
            workflow: None,
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        },
        context,
    )
    .await;
    assert_eq!(err, Err(CatalogError::Forbidden));

    // Even the original coordinator cannot move an existing run copy into another group.
    let mut moved = copy.clone();
    moved.group_id = runs.fixture.group_b;
    let err = drive(
        WriteReplicaOperation {
            peer: owner,
            local: here,
            run: Box::new(moved),
            first_page: 0,
            pages: Vec::new(),
            workflow: None,
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        },
        context,
    )
    .await;
    assert_eq!(err, Err(CatalogError::Forbidden));

    // A brand-new incremental run referencing an existing workflow cannot claim another group.
    let mut cross_group = copy_of(&own, owner);
    cross_group.run_id = Ulid::from_bytes([99; 16]);
    cross_group.lineage = cross_group.run_id;
    cross_group.group_id = runs.fixture.group_b;
    let err = drive(
        WriteReplicaOperation {
            peer: owner,
            local: here,
            run: Box::new(cross_group),
            first_page: 0,
            pages: Vec::new(),
            workflow: None,
            now_ms: 0,
            step: WriteStep::Read(Vec::new()),
            kept: 0,
        },
        context,
    )
    .await;
    assert_eq!(err, Err(CatalogError::Forbidden));
}

// A holder still refuses a foreign non-public workflow, a group reassignment on a stored workflow,
// and a tool whose group does not match the workflow's group.
#[tokio::test]
async fn refuses_private_foreign() {
    use aruna_core::structs::execution::workflow::{StoredFile, WorkflowFiles, WorkflowVisibility};

    let runs = runs().await;
    let context = &runs.fixture.context;
    let (here, gone) = (runs.fixture.node, aruna_ops_identity::testing::node(9));
    let mut copy = copy_of(&runs.started().await, gone);
    let wf_id = Ulid::from_bytes([81; 16]);
    copy.workflow_id = wf_id;
    copy.group_id = runs.fixture.group_b;
    let files = WorkflowFiles {
        files: vec![StoredFile {
            path: "hello.cwl".into(),
            content: b"cwlVersion: v1.2\n".to_vec(),
            executable: false,
        }],
    };
    let ver = WorkflowVersionRecord {
        workflow_id: wf_id,
        version: 1,
        language: StoredWorkflowLanguage::Cwl,
        entrypoint: "hello.cwl".into(),
        files: vec!["hello.cwl".into()],
        digest: aruna_core::workflow::source_digest(&files.source()),
        commit: None,
        message: None,
        uwe_yaml: None,
        images: Default::default(),
        inspection: Default::default(),
        created_by: copy.created_by,
        created_at_ms: 1,
    };
    let mut wf = WorkflowRecord {
        workflow_id: wf_id,
        group_id: runs.fixture.group_a,
        name: "foreign".into(),
        description: None,
        language: StoredWorkflowLanguage::Cwl,
        visibility: WorkflowVisibility::Group,
        version_count: 1,
        edam_formats: Vec::new(),
        created_by: copy.created_by,
        created_at_ms: 1,
        updated_at_ms: 1,
        automation_id: None,
    };
    let write = |workflow: ReplicatedWorkflow| WriteReplicaOperation {
        peer: gone,
        local: here,
        run: Box::new(copy.clone()),
        first_page: 0,
        pages: encoded(&pages(1)),
        workflow: Some(workflow),
        now_ms: 0,
        step: WriteStep::Read(Vec::new()),
        kept: 0,
    };
    let bundle = |wf: &WorkflowRecord, tools: Vec<Vec<u8>>| ReplicatedWorkflow {
        workflow: wf.to_bytes().unwrap(),
        version: ver.to_bytes().unwrap(),
        source: Some(files.to_bytes().unwrap()),
        tools,
        ..ReplicatedWorkflow::default()
    };
    // A foreign workflow with Group visibility stays refused.
    assert_eq!(
        drive(write(bundle(&wf, Vec::new())), context).await,
        Err(CatalogError::Forbidden)
    );
    // A public foreign workflow carrying a tool of the run's group instead of its own is refused.
    wf.visibility = WorkflowVisibility::Public;
    let wrong_tool = ToolRecord {
        tool_id: "echo".into(),
        version: "1".into(),
        group_id: copy.group_id,
        title: "echo".into(),
        curation: Default::default(),
        definition: "{}".into(),
        files: Vec::new(),
        created_by: copy.created_by,
        created_at_ms: 1,
    };
    assert_eq!(
        drive(
            write(bundle(&wf, vec![wrong_tool.to_bytes().unwrap()])),
            context,
        )
        .await,
        Err(CatalogError::Forbidden)
    );
    // Once stored as group_a's public workflow, a row moving it to group_b is refused.
    assert_eq!(drive(write(bundle(&wf, Vec::new())), context).await, Ok(1));
    let mut moved = wf;
    moved.group_id = copy.group_id;
    assert_eq!(
        drive(write(bundle(&moved, Vec::new())), context).await,
        Err(CatalogError::Forbidden)
    );
}

// The run's session survives its stored encoding and the frame that copies the run to a holder.
#[test]
fn copies_keep_session() {
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};

    let mut record = super::super::tests::sample_run();
    record.session = Some(SessionRef {
        sid: "portal-session".into(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    });
    let stored = WorkflowRunRecord::from_bytes(&record.to_bytes().unwrap()).unwrap();
    assert_eq!(stored, record);
    let local = (record.node_id, record.realm_id);
    let send = ReplicateLogOperation::new(record.run_id, local, 0);
    let frames = send.frames(&record, &pages(1), None).unwrap();
    let MetadataTransportMessage::StoreRunLog { run, .. } = decode_message(&frames[0]).unwrap()
    else {
        panic!("a store request");
    };
    assert_eq!(run.session, record.session);
}

// A finalize that misses a holder writes the run's delivery row with that holder, one that
// reaches every holder writes no row, and one whose send fails returns the error to its job.
#[test]
fn finalize_owes_copy() {
    let record = super::super::tests::sample_run();
    let local = (record.node_id, record.realm_id);
    let away = BTreeSet::from([aruna_ops_identity::testing::node(7)]);
    for missed in [Some(away.clone()), Some(BTreeSet::new()), None] {
        let mut finalize = FinalizeRunOperation::new(record.run_id, local);
        assert!(matches!(finalize.first(), Ok(Next::Call(IoCall::Child(_)))));
        let written = ChildOutcome::new(Ok::<_, CatalogError>(record.clone()));
        let sent = finalize.next(IoResult::Child(written));
        assert!(matches!(sent, Ok(Next::Call(IoCall::Child(_)))), "{sent:?}");
        let report = missed.clone().map(|missed| SendReport {
            missed,
            ..SendReport::default()
        });
        let report = report.ok_or_else(|| CatalogError::Unavailable("no placement".into()));
        let owed = finalize.next(IoResult::Child(ChildOutcome::new(report)));
        match missed {
            None => assert!(
                matches!(owed, Err(CatalogError::Unavailable(_))),
                "{owed:?}"
            ),
            Some(missed) if missed.is_empty() => assert_eq!(owed.unwrap(), Next::Done(())),
            Some(_) => {
                let value = ByteView::from(encode_owed(&away));
                let row = (RUN_DELIVERY_KEYSPACE, run_key(record.run_id), value);
                assert_eq!(owed.unwrap(), Next::Call(IoCall::Write(vec![row])));
                assert_eq!(finalize.next(IoResult::Done).unwrap(), Next::Done(()));
            }
        }
    }
}

// The prune pass sends each owed copy again: a row keeps only the holders that still lack it and
// an empty row is deleted. A holder without answer is skipped for the later rows of the pass, a
// holder that refused one copy still gets the others, and a failed send keeps its row.
#[test]
fn resends_owed_copies() {
    let node = aruna_ops_identity::testing::node;
    let (away, took, refused) = (node(7), node(8), node(9));
    let local = (
        node(3),
        aruna_core::structs::identity::realm::RealmId([5; 32]),
    );
    let runs: Vec<Ulid> = (1..=6).map(|run| Ulid::from_parts(run, 0)).collect();
    let owed = |peers: Vec<NodeId>| ByteView::from(encode_owed(&peers.into_iter().collect()));
    let lacking = [
        vec![away, took],
        vec![away],
        vec![took, refused],
        vec![refused],
        vec![took],
        vec![took],
    ];
    let rows = (runs.iter().zip(lacking))
        .map(|(run, peers)| (run_key(*run), owed(peers)))
        .collect();
    let sent = |missed: Vec<NodeId>, unreached: Vec<NodeId>| {
        let report = SendReport {
            next_page: 0,
            missed: missed.into_iter().collect(),
            unreached: unreached.into_iter().collect(),
        };
        IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(report)))
    };
    let failed =
        |error: CatalogError| IoResult::Child(ChildOutcome::new(Err::<SendReport, _>(error)));
    let kept = |run: Ulid, peers| {
        let row = (RUN_DELIVERY_KEYSPACE, run_key(run), owed(peers));
        Next::Call(IoCall::Write(vec![row]))
    };
    let gone = |run: Ulid| Next::Call(IoCall::Delete(vec![(RUN_DELIVERY_KEYSPACE, run_key(run))]));
    let child =
        |next: Result<Next<()>, CatalogError>| matches!(next, Ok(Next::Call(IoCall::Child(_))));
    let mut resend = ResendOwedOperation::new(local);
    assert!(matches!(
        resend.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    assert!(child(resend.next(IoResult::Page { rows, next: None })));
    // The first run reached `took`; `away` gave no answer and stays in the row.
    assert_eq!(
        resend.next(sent(vec![away], vec![away])).unwrap(),
        kept(runs[0], vec![away])
    );
    // The second run owes only `away`, skipped in this pass; `refused` refuses the third run.
    assert!(child(resend.next(IoResult::Done)));
    assert_eq!(
        resend.next(sent(vec![refused], Vec::new())).unwrap(),
        kept(runs[2], vec![refused])
    );
    // `refused` still gets the fourth run's copy and takes it.
    assert!(child(resend.next(IoResult::Done)));
    assert_eq!(
        resend.next(sent(Vec::new(), Vec::new())).unwrap(),
        gone(runs[3])
    );
    // The fifth run was deleted meanwhile; the sixth has no resolved placement, so its row stays.
    assert!(child(resend.next(IoResult::Done)));
    let deleted = failed(CatalogError::NotFound);
    assert_eq!(resend.next(deleted).unwrap(), gone(runs[4]));
    assert!(child(resend.next(IoResult::Done)));
    let unresolved = failed(CatalogError::Unavailable("no placement".into()));
    assert_eq!(resend.next(unresolved).unwrap(), Next::Done(()));
}

// A resend goes only to holders of the group's records now: a peer that left the realm gets no
// copy and does not count as missed, so the delivery row lets it go. A placement that does not
// resolve yet is an error, never an empty list of holders.
#[test]
fn drops_departed_peer() {
    let record = super::super::tests::sample_run();
    let local = (record.node_id, record.realm_id);
    let holder = aruna_ops_identity::testing::node(4);
    let departed = aruna_ops_identity::testing::node(5);
    let mut config = RealmConfigDocument::default_for_realm(record.realm_id, Vec::new());
    config.ensure_node(local.0, RealmNodeKind::Server);
    config.ensure_node(holder, RealmNodeKind::Server);
    config.seed_default_placement();
    assert!(record_holders(&config, record.group_id, local.0).contains(&holder));
    let configured = |peers: Vec<NodeId>, config: &RealmConfigDocument| {
        let peers = peers.into_iter().collect();
        let mut send = ReplicateLogOperation::new(record.run_id, local, 0).with_peers(peers);
        send.first().unwrap();
        let stored = IoResult::Values(vec![Some(record.to_bytes().unwrap().into())]);
        assert!(matches!(
            send.next(stored),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let config = ChildOutcome::new(Ok::<_, GetConfigError>(config.clone()));
        send.next(IoResult::Child(config))
    };
    let alone = configured(vec![departed], &config).unwrap();
    assert_eq!(alone, Next::Done(SendReport::default()));
    let next = configured(vec![holder, departed], &config).unwrap();
    assert!(matches!(next, Next::Call(IoCall::Read(_))), "{next:?}");
    config.candidate_maps.push(CandidatePlacementMap {
        epoch: 1,
        nodes: Vec::new(),
        selectors: Vec::new(),
        shard_overrides: Vec::new(),
    });
    let unresolved = configured(vec![holder], &config);
    assert!(
        matches!(unresolved, Err(CatalogError::Unavailable(_))),
        "{unresolved:?}"
    );
}

// A holder takes the history of an ended run whose workflow was deleted without catalog rows; a
// run that has not ended still needs its catalog.
#[tokio::test]
async fn keeps_ended_history() {
    let runs = runs().await;
    let context = &runs.fixture.context;
    let (here, gone) = (runs.fixture.node, aruna_ops_identity::testing::node(9));
    let mut copy = copy_of(&runs.started().await, gone);
    copy.workflow_id = Ulid::from_bytes([77; 16]);
    let write = |run: &WorkflowRunRecord| WriteReplicaOperation {
        peer: gone,
        local: here,
        run: Box::new(run.clone()),
        first_page: 0,
        pages: encoded(&pages(1)),
        workflow: None,
        now_ms: 0,
        step: WriteStep::Read(Vec::new()),
        kept: 0,
    };
    let active = drive(write(&copy), context).await;
    assert_eq!(active, Err(CatalogError::NotFound));
    copy.state = RunState::Unknown;
    assert_eq!(drive(write(&copy), context).await, Ok(1));
    copy.state = RunState::Succeeded;
    assert_eq!(drive(write(&copy), context).await, Ok(1));
}

// A holder must accept a replicated run of a public workflow owned by another group.
#[tokio::test]
async fn copies_public_run() {
    use crate::workflows::tests::{new_workflow, upload};
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::{WORKFLOW_KEYSPACE, WORKFLOW_VERSION_KEYSPACE};
    use aruna_core::structs::execution::workflow::{WorkflowVisibility, workflow_key};
    use aruna_core::structs::execution::workflow_run::RunOutput;
    use aruna_runner::testing::{read_value, seed_bucket};

    let runs = runs().await;
    let context = &runs.fixture.context;
    let (here, gone) = (runs.fixture.node, aruna_ops_identity::testing::node(9));
    let mut input = new_workflow(
        runs.fixture.group_a,
        "public",
        upload("cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n"),
    );
    input.visibility = WorkflowVisibility::Public;
    let created = runs
        .fixture
        .create(&runs.fixture.alice, input)
        .await
        .unwrap();
    seed_bucket(
        context,
        "results-b",
        runs.fixture.group_b,
        runs.fixture.bob.user_id,
        Vec::new(),
    )
    .await;
    let mut req = runs.request(None, json!({"message": "hi"}));
    req.group_id = runs.fixture.group_b;
    req.workflow_id = created.workflow_id;
    req.output = Some(RunOutput {
        bucket: "results-b".into(),
        prefix: "out/".into(),
        node_id: None,
        dataset_json: None,
    });
    let started = runs.start(&runs.fixture.bob, req).await.unwrap().record;
    let wf_key = workflow_key(created.workflow_id);
    let ver_key = version_key(created.workflow_id, 1);
    let storage = &context.storage_handle;
    let bundle = ReplicatedWorkflow {
        workflow: read_value(storage, WORKFLOW_KEYSPACE, wf_key.to_vec())
            .await
            .unwrap()
            .to_vec(),
        version: read_value(storage, WORKFLOW_VERSION_KEYSPACE, ver_key.to_vec())
            .await
            .unwrap()
            .to_vec(),
        source: Some(
            read_value(storage, WORKFLOW_SOURCE_KEYSPACE, ver_key.to_vec())
                .await
                .unwrap()
                .to_vec(),
        ),
        ..ReplicatedWorkflow::default()
    };
    let _ = storage
        .send_storage_effect(StorageEffect::BatchDelete {
            deletes: vec![
                (WORKFLOW_KEYSPACE, wf_key),
                (WORKFLOW_VERSION_KEYSPACE, ver_key.clone()),
                (WORKFLOW_SOURCE_KEYSPACE, ver_key),
            ],
            txn_id: None,
        })
        .await;
    let copy = copy_of(&started, gone);
    let write = WriteReplicaOperation {
        peer: gone,
        local: here,
        run: Box::new(copy),
        first_page: 0,
        pages: encoded(&pages(1)),
        workflow: Some(bundle),
        now_ms: 0,
        step: WriteStep::Read(Vec::new()),
        kept: 0,
    };
    assert_eq!(drive(write, context).await, Ok(1));
}
