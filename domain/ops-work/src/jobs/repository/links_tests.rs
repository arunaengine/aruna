//! Drives link changes through their calls and results without storage I/O.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::credential_encryption::CredentialEncryptionKey;
use aruna_core::keyspaces::{
    SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE, WRITE_FENCE_KEYSPACE,
};
use aruna_core::repository::RepositoryRecord;
use aruna_core::repository::link::{LinkDirection, LinkFailure, LinkPull, LinkRemote};
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::user::id::UserId;

const NOW_MS: u64 = 1_700_000_000_000;

fn now() -> SystemTime {
    SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(NOW_MS)
}

fn job(nonce: u64) -> JobId {
    aruna_core::testing::job_at(1_700_000_000_000, nonce)
}

fn link() -> RepositoryLink {
    RepositoryLink {
        link_id: Ulid::from_bytes([1; 16]),
        document_id: Ulid::from_bytes([2; 16]),
        group_id: Ulid::from_bytes([4; 16]),
        connector_id: Ulid::from_bytes([5; 16]),
        endpoint: "https://zenodo.org/api/".into(),
        owner_node: iroh::SecretKey::from_bytes(&[7; 32]).public(),
        owner_node_url: "https://node.example/api/v1".into(),
        created_by: UserId::local(Ulid::from_bytes([6; 16]), RealmId::from_bytes([3; 32])),
        status: LinkStatus::Enabled,
        auto_publish: false,
        public_files: false,
        metadata_json: "{}".into(),
        remote: LinkRemote::default(),
        last_push: None,
        active_job: None,
        sequence: 0,
        limits: RoCrateLimits::default(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        generation: 0,
        warning: None,
        direction: aruna_core::repository::link::LinkDirection::Push,
        kind: aruna_core::structs::execution::harvest::RepositoryConnectorKind::Invenio,
    }
}

fn secret(link_id: Ulid) -> RepositoryCredential {
    let link = link();
    RepositoryCredential::seal_link(
        (&CredentialEncryptionKey::derive(&[1; 32]), [3; 24]),
        link.created_by,
        link.group_id,
        link.connector_id,
        Some(link_id),
        link.endpoint,
        "link-token",
    )
    .unwrap()
}

fn operation(change: LinkChange) -> ChangeLinkOperation {
    let link = link();
    ChangeLinkOperation::new(link.document_id, link.link_id, change, now())
}

/// Runs the operation up to the step that follows reading the stored link.
fn read(op: &mut ChangeLinkOperation, stored: Option<&RepositoryLink>) -> Step {
    read_queued(op, stored, None)
}

/// Like `read`, with a push check already queued for the link.
fn read_queued(
    op: &mut ChangeLinkOperation,
    stored: Option<&RepositoryLink>,
    queued: Option<&LinkQueueEntry>,
) -> Step {
    assert_eq!(op.transaction(), TransactionMode::Write);
    let Ok(Next::Call(IoCall::Read(reads))) = op.first() else {
        panic!("expected the link and queue read");
    };
    let read = reads.iter().map(|row| row.0).collect::<Vec<_>>();
    assert_eq!(read, [REPOSITORY_LINK_KEYSPACE, LINK_QUEUE_KEYSPACE]);
    op.next(IoResult::Values(vec![
        stored.map(|link| ByteView::from(link.to_bytes().unwrap())),
        queued.map(|entry| ByteView::from(postcard::to_allocvec(entry).unwrap())),
    ]))
}

fn queued_entry(step: &Step) -> Option<LinkQueueEntry> {
    written(step)
        .into_iter()
        .find(|row| row.0 == LINK_QUEUE_KEYSPACE)
        .map(|row| postcard::from_bytes(&row.2).unwrap())
}

fn keyspaces<T>(rows: &[(&'static str, Key, T)]) -> Vec<&'static str> {
    rows.iter().map(|row| row.0).collect()
}

fn written(step: &Step) -> Vec<(&'static str, Key, Value)> {
    match step {
        Ok(Next::Call(IoCall::Write(writes))) => writes.clone(),
        other => panic!("expected one batch write, got {other:?}"),
    }
}

/// The delete that follows the written rows.
fn deleted(op: &mut ChangeLinkOperation, step: &Step) -> Vec<(&'static str, Key)> {
    written(step);
    match op.next(IoResult::Done) {
        Ok(Next::Call(IoCall::Delete(deletes))) => deletes,
        other => panic!("expected one batch delete, got {other:?}"),
    }
}

/// Answers the write and the delete; the result is the operation's last step.
fn commit(op: &mut ChangeLinkOperation, step: Step) -> Step {
    written(&step);
    let step = op.next(IoResult::Done);
    assert!(matches!(step, Ok(Next::Call(IoCall::Delete(_)))));
    op.next(IoResult::Done)
}

/// The link as the change left it, or the error that ended it.
fn outcome(step: Step) -> Result<Option<RepositoryLink>, LinkError> {
    match step {
        Ok(Next::Done(link) | Next::Then { output: link, .. }) => Ok(link),
        Ok(other) => panic!("expected an outcome, got {other:?}"),
        Err(error) => Err(error),
    }
}

fn schedules(step: &Step) -> bool {
    let drain = IoCall::Effect(Box::new(schedule_drain(Duration::ZERO)));
    matches!(step, Ok(Next::Then { calls, .. }) if calls.first() == Some(&drain))
}

#[test]
fn create_writes_rows() {
    let link = link();
    let mut op = operation(LinkChange::Create {
        link: Box::new(link.clone()),
        secret: Some(secret(link.link_id)),
    });
    let step = read(&mut op, None);
    let rows = written(&step);
    assert_eq!(
        keyspaces(&rows),
        [
            LINK_SECRET_KEYSPACE,
            LINK_CONNECTOR_KEYSPACE,
            REPOSITORY_LINK_KEYSPACE,
            LINK_QUEUE_KEYSPACE
        ]
    );
    assert!(
        rows.iter()
            .all(|row| !String::from_utf8_lossy(&row.2).contains("link-token"))
    );
    let step = commit(&mut op, step);
    assert!(schedules(&step));
    let created = outcome(step).unwrap().unwrap();
    assert!(
        created.generation > 0,
        "the stored row carries a sync generation"
    );
    assert_eq!(
        RepositoryLink {
            generation: 0,
            ..created
        },
        link
    );
}

#[test]
fn create_refuses_duplicates() {
    let link = link();
    let mut op = operation(LinkChange::Create {
        link: Box::new(link.clone()),
        secret: Some(secret(link.link_id)),
    });
    assert_eq!(outcome(read(&mut op, Some(&link))), Err(LinkError::Exists));

    let mut foreign = operation(LinkChange::Create {
        link: Box::new(link),
        secret: Some(secret(Ulid::from_bytes([9; 16]))),
    });
    assert_eq!(
        outcome(read(&mut foreign, None)),
        Err(LinkError::ForeignToken)
    );
}

#[test]
fn delete_removes_secret() {
    let link = link();
    let mut op = operation(LinkChange::Delete);
    let step = read(&mut op, Some(&link));
    let deletes = deleted(&mut op, &step);
    let spaces = deletes.iter().map(|row| row.0).collect::<Vec<_>>();
    assert_eq!(
        spaces,
        [
            REPOSITORY_LINK_KEYSPACE,
            LINK_QUEUE_KEYSPACE,
            LINK_SECRET_KEYSPACE,
            LINK_CONNECTOR_KEYSPACE
        ]
    );
    assert_eq!(outcome(op.next(IoResult::Done)), Ok(None));

    let mut missing = operation(LinkChange::Delete);
    assert_eq!(outcome(read(&mut missing, None)), Err(LinkError::NotFound));
}

#[test]
fn rejects_unexpected_results() {
    let mut op = operation(LinkChange::Delete);
    op.first().expect("link read");
    assert!(matches!(
        outcome(op.next(IoResult::Done)),
        Err(LinkError::Unexpected(_))
    ));

    let mut op = operation(LinkChange::Delete);
    let step = read(&mut op, Some(&link()));
    written(&step);
    assert!(matches!(
        outcome(op.next(IoResult::Values(Vec::new()))),
        Err(LinkError::Unexpected(_))
    ));
}

#[test]
fn begin_keeps_check() {
    let mut stored = link();
    let due = LinkQueueEntry {
        document_id: stored.document_id,
        due_at_ms: 0,
        first_at_ms: 0,
        settle_only: false,
    };
    let mut op = operation(LinkChange::Begin(job(1)));
    let step = read_queued(&mut op, Some(&stored), Some(&due));
    let rows = written(&step);
    assert_eq!(
        keyspaces(&rows),
        [REPOSITORY_LINK_KEYSPACE, LINK_QUEUE_KEYSPACE]
    );
    // The due check is replaced by one that settles the push once its job ended.
    let entry: LinkQueueEntry = postcard::from_bytes(&rows[1].2).unwrap();
    assert_eq!(entry.due_at_ms, NOW_MS + ACTIVE_RETRY_MS);
    assert!(entry.settle_only);
    assert!(schedules(&commit(&mut op, step)));

    stored.active_job = Some(job(1));
    // The push ends without anything to look at, so its kept check goes too.
    let mut op = operation(LinkChange::Finish {
        job_id: job(1),
        outcome: Box::new(PushOutcome::Cancelled),
        requeue: false,
    });
    let step = read_queued(&mut op, Some(&stored), Some(&entry));
    assert_eq!(keyspaces(&written(&step)), [REPOSITORY_LINK_KEYSPACE]);
    let deletes = deleted(&mut op, &step);
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].0, LINK_QUEUE_KEYSPACE);

    let mut busy = operation(LinkChange::Begin(job(2)));
    assert_eq!(
        outcome(read(&mut busy, Some(&stored))),
        Err(LinkError::Busy(LinkBusy))
    );
}

#[test]
fn finish_requeues_enabled() {
    let record = RepositoryRecord {
        id: "draft-1".into(),
        url: "https://zenodo.org/api/records/draft-1/draft".into(),
        published: false,
        parent_id: "parent-1".into(),
        revision_id: 2,
        identifier: None,
        html_url: None,
        concept_identifier: None,
        in_review: false,
        identifiers: Vec::new(),
        warning: None,
    };
    for (paused, requeue, queued) in [
        (false, true, true),
        (true, true, false),
        (false, false, false),
    ] {
        let mut stored = link();
        stored.active_job = Some(job(1));
        if paused {
            stored.status = LinkStatus::Paused;
        }
        let mut op = operation(LinkChange::Finish {
            job_id: job(1),
            outcome: Box::new(PushOutcome::Pushed {
                record: Box::new(record.clone()),
                event_id: Ulid::from_bytes([9; 16]),
                dataset_digest: None,
                files: Vec::new(),
            }),
            requeue,
        });
        let step = read(&mut op, Some(&stored));
        let rows = written(&step);
        assert_eq!(rows.iter().any(|row| row.0 == LINK_QUEUE_KEYSPACE), queued);
        let step = commit(&mut op, step);
        assert_eq!(schedules(&step), queued);
        let link = outcome(step).unwrap().unwrap();
        assert_eq!(link.remote.draft_id.as_deref(), Some("draft-1"));
        assert_eq!(link.active_job, None);
    }
}

#[test]
fn rotate_resumes_rejected() {
    let mut stored = link();
    stored.status = LinkStatus::Failed {
        reason: LinkFailure::TokenRejected,
    };
    let mut op = operation(LinkChange::Rotate(secret(stored.link_id)));
    let step = read(&mut op, Some(&stored));
    assert_eq!(
        keyspaces(&written(&step)),
        [
            LINK_SECRET_KEYSPACE,
            REPOSITORY_LINK_KEYSPACE,
            LINK_QUEUE_KEYSPACE
        ]
    );
    let mut foreign = operation(LinkChange::Rotate(secret(Ulid::from_bytes([9; 16]))));
    assert_eq!(
        outcome(read(&mut foreign, Some(&stored))),
        Err(LinkError::ForeignToken)
    );
}

#[test]
fn patch_pauses_quietly() {
    let stored = link();
    let mut op = operation(LinkChange::Patch(LinkPatch {
        paused: Some(true),
        ..LinkPatch::default()
    }));
    let step = read(&mut op, Some(&stored));
    assert_eq!(keyspaces(&written(&step)), [REPOSITORY_LINK_KEYSPACE]);
    let step = commit(&mut op, step);
    assert!(matches!(step, Ok(Next::Done(_))));
    assert_eq!(outcome(step).unwrap().unwrap().status, LinkStatus::Paused);
}

fn route(generation: u64) -> MappingRoute {
    MappingRoute {
        realm_id: RealmId::from_bytes([3; 32]),
        placement: PlacementRef {
            strategy_id: Ulid::from_bytes([8; 16]),
            shard: 2,
        },
        peers: vec![iroh::SecretKey::from_bytes(&[9; 32]).public()],
        actor: link().owner_node,
        generation,
        leaving: false,
    }
}

/// Answers the fence read of a routed change with the stored fence value.
fn fenced(
    op: &mut ChangeLinkOperation,
    stored: Option<&RepositoryLink>,
    fence: Option<u64>,
) -> Step {
    let step = read(op, stored);
    assert!(matches!(
        &step,
        Ok(Next::Call(IoCall::Read(reads))) if reads[0].0 == WRITE_FENCE_KEYSPACE
    ));
    op.next(IoResult::Values(vec![
        fence.map(|closed| ByteView::from(closed.to_be_bytes().to_vec())),
    ]))
}

fn outbox_event(rows: &[(&'static str, Key, Value)]) -> DocumentOutboxEvent {
    let row = rows
        .iter()
        .find(|row| row.0 == SYNC_OUTBOX_KEYSPACE)
        .expect("outbox row");
    postcard::from_bytes::<aruna_core::document::DocumentOutboxRecord>(&row.2)
        .unwrap()
        .event
}

#[test]
fn routed_changes_replicate() {
    let link = link();
    let route = route(3);
    let mut op = operation(LinkChange::Create {
        link: Box::new(link.clone()),
        secret: Some(secret(link.link_id)),
    })
    .routed(Some(route.clone()));
    let step = fenced(&mut op, None, Some(2));
    let rows = written(&step);
    for keyspace in [
        SYNC_REVISION_KEYSPACE,
        SHARD_MANIFEST_KEYSPACE,
        SYNC_OUTBOX_KEYSPACE,
    ] {
        assert!(
            keyspaces(&rows).contains(&keyspace),
            "{keyspace} row missing"
        );
    }
    let step = commit(&mut op, step);
    assert!(
        matches!(&step, Ok(Next::Then { calls, .. }) if calls.len() == 2),
        "link and outbox drains are scheduled"
    );
    let created = outcome(step).unwrap().unwrap();
    assert!(created.generation > 0);
    let DocumentOutboxEvent::Upsert { bytes, change } = outbox_event(&rows) else {
        panic!("create publishes an upsert");
    };
    assert_eq!(RepositoryLink::from_bytes(&bytes).unwrap(), created);
    assert_eq!(change, created.sync_change(route.placement));

    // A delete keeps a tombstone that orders after the last stored change.
    let mut op = operation(LinkChange::Delete).routed(Some(route.clone()));
    let step = fenced(&mut op, Some(&created), None);
    let rows = written(&step);
    let DocumentOutboxEvent::Delete { change } = outbox_event(&rows) else {
        panic!("delete publishes a delete");
    };
    assert_eq!(change, created.delete_change(route.placement));
    assert!(keyspaces(&rows).contains(&SHARD_MANIFEST_KEYSPACE));
    assert!(!keyspaces(&rows).contains(&REPOSITORY_LINK_KEYSPACE));
}

#[test]
fn closed_fence_refuses() {
    let link = link();
    let mut op = operation(LinkChange::Patch(LinkPatch::default())).routed(Some(route(3)));
    let step = fenced(&mut op, Some(&link), Some(3));
    assert_eq!(outcome(step), Err(LinkError::Fenced));
}

// A server that left the shard closes a second fence before it reports its last change. A link
// changed behind that report would count on some servers only.
#[test]
fn leaving_node_refuses() {
    let link = link();
    let mut route = route(3);
    route.leaving = true;
    for (closed, refused) in [(2u64, false), (3, true)] {
        let change = LinkChange::Patch(LinkPatch::default());
        let mut op = operation(change).routed(Some(route.clone()));
        let step = read(&mut op, Some(&link));
        assert!(matches!(&step, Ok(Next::Call(IoCall::Read(reads))) if reads.len() == 2));
        let closed = ByteView::from(closed.to_be_bytes().to_vec());
        let step = op.next(IoResult::Values(vec![None, Some(closed)]));
        assert_eq!(step == Err(LinkError::Fenced), refused);
    }
}

#[test]
fn finish_requeues_link() {
    let mut record = RepositoryRecord {
        id: "draft-1".into(),
        url: "https://zenodo.org/api/records/draft-1/draft".into(),
        published: false,
        parent_id: "parent-1".into(),
        revision_id: 2,
        identifier: Some("10.5281/zenodo.2".into()),
        html_url: None,
        concept_identifier: None,
        in_review: true,
        identifiers: Vec::new(),
        warning: None,
    };
    let finish = |record: &RepositoryRecord| LinkChange::Finish {
        job_id: job(1),
        outcome: Box::new(PushOutcome::Pushed {
            record: Box::new(record.clone()),
            event_id: Ulid::from_bytes([9; 16]),
            dataset_digest: None,
            files: vec!["data.txt".into()],
        }),
        requeue: false,
    };
    let mut stored = link();
    stored.active_job = Some(job(1));
    let step = read(&mut operation(finish(&record)), Some(&stored));
    let entry = queued_entry(&step).expect("a pending review is polled");
    assert_eq!(entry.due_at_ms, NOW_MS + REVIEW_POLL_MS);

    record.in_review = false;
    stored.auto_publish = true;
    let step = read(&mut operation(finish(&record)), Some(&stored));
    let entry = queued_entry(&step).expect("auto_publish waits for a quiet draft");
    assert_eq!(
        entry.due_at_ms,
        NOW_MS + aruna_core::repository::link::PUBLISH_QUIET_MS
    );

    // A change queued during the push keeps its earlier check.
    let earlier = LinkQueueEntry {
        document_id: stored.document_id,
        due_at_ms: NOW_MS + 5,
        first_at_ms: NOW_MS - 5,
        settle_only: false,
    };
    let mut op = operation(finish(&record));
    let step = read_queued(&mut op, Some(&stored), Some(&earlier));
    assert_eq!(queued_entry(&step), Some(earlier));
}

#[test]
fn draft_needs_push() {
    let record = RepositoryRecord {
        id: "draft-1".into(),
        url: "https://zenodo.org/api/records/draft-1/draft".into(),
        published: false,
        parent_id: "parent-1".into(),
        revision_id: 4,
        identifier: None,
        html_url: None,
        concept_identifier: None,
        in_review: false,
        identifiers: Vec::new(),
        warning: None,
    };
    let change = || LinkChange::Draft {
        job_id: job(1),
        record: Box::new(record.clone()),
    };
    let mut op = operation(change());
    assert_eq!(
        outcome(read(&mut op, Some(&link()))),
        Err(LinkError::Busy(LinkBusy))
    );

    let mut stored = link();
    stored.active_job = Some(job(1));
    let mut op = operation(change());
    let step = read(&mut op, Some(&stored));
    assert_eq!(keyspaces(&written(&step)), [REPOSITORY_LINK_KEYSPACE]);
    let link = outcome(commit(&mut op, step)).unwrap().unwrap();
    assert_eq!(link.remote.draft_id.as_deref(), Some("draft-1"));
    assert_eq!(link.remote.revision_id, Some(4));
}

#[test]
fn newer_push_stays() {
    let state = RemoteState {
        draft: None,
        latest: None,
        review: LinkReview::None,
        files: Vec::new(),
    };
    let accept = || operation(LinkChange::Accept(Box::new(state.clone()))).observed(0);
    let mut stored = link();
    assert!(outcome(read_commit(accept(), &stored)).is_ok());
    // A push that began since the state was read stays, whether it still runs or has ended.
    stored.begin(job(1), now()).unwrap();
    for active in [Some(job(1)), None] {
        stored.active_job = active;
        assert_eq!(
            outcome(read(&mut accept(), Some(&stored))),
            Err(LinkError::Busy(LinkBusy))
        );
    }
}

fn read_commit(mut op: ChangeLinkOperation, stored: &RepositoryLink) -> Step {
    let step = read(&mut op, Some(stored));
    commit(&mut op, step)
}

fn pulling() -> RepositoryLink {
    let mut link = link();
    link.direction = LinkDirection::Pull(Box::new(LinkPull {
        auto_update: false,
        options: Default::default(),
        target: aruna_core::structs::execution::job::input::ImportRoCrateTarget {
            bucket: "research".into(),
            prefix: "zenodo".into(),
        },
        latest_remote_id: None,
        latest_revision: None,
        last_checked_at: None,
        next_check_ms: u64::MAX,
        failures: 0,
        revision: None,
        local_changed: false,
    }));
    link
}

#[test]
fn pull_never_pushes() {
    let mut link = pulling();
    link.pull_mut().unwrap().next_check_ms = 5_000;
    let mut op = operation(LinkChange::Create {
        link: Box::new(link.clone()),
        secret: None,
    });
    let step = read(&mut op, None);
    let rows = written(&step);
    assert_eq!(
        keyspaces(&rows),
        [
            LINK_CONNECTOR_KEYSPACE,
            REPOSITORY_LINK_KEYSPACE,
            LINK_QUEUE_KEYSPACE
        ]
    );
    // The queue row holds the first repository check, not a push.
    let entry: LinkQueueEntry = postcard::from_bytes(&rows[2].2).unwrap();
    assert_eq!(entry.due_at_ms, 5_000);
    assert!(schedules(&commit(&mut op, step)));
    // Resuming a pull link checks the repository now instead of queueing a push.
    let mut paused = link.clone();
    paused.status = LinkStatus::Paused;
    let mut op = operation(LinkChange::Patch(LinkPatch {
        paused: Some(false),
        ..LinkPatch::default()
    }));
    let step = read(&mut op, Some(&paused));
    let rows = written(&step);
    assert_eq!(
        keyspaces(&rows),
        [REPOSITORY_LINK_KEYSPACE, LINK_QUEUE_KEYSPACE]
    );
    let now_ms = now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let stored = RepositoryLink::from_bytes(&rows[0].2).unwrap();
    assert_eq!(stored.pull().unwrap().next_check_ms, 5_000.min(now_ms));
    assert!(schedules(&commit(&mut op, step)));
}

#[test]
fn check_replaces_row() {
    // A finished check moves the queued check to its next due time, even when it is later.
    let mut op = operation(LinkChange::Checked(PullCheck::Unavailable));
    let queued = LinkQueueEntry {
        document_id: pulling().document_id,
        due_at_ms: 1_000,
        first_at_ms: 1_000,
        settle_only: false,
    };
    let step = read_queued(&mut op, Some(&pulling()), Some(&queued));
    let rows = written(&step);
    assert_eq!(
        keyspaces(&rows),
        [REPOSITORY_LINK_KEYSPACE, LINK_QUEUE_KEYSPACE]
    );
    let stored = RepositoryLink::from_bytes(&rows[0].2).unwrap();
    let entry: LinkQueueEntry = postcard::from_bytes(&rows[1].2).unwrap();
    assert_eq!(entry.due_at_ms, stored.pull().unwrap().next_check_ms);
    assert!(entry.due_at_ms > 1_000);

    // A paused pull link has no queued check.
    let mut paused = pulling();
    paused.status = LinkStatus::Paused;
    let mut op = operation(LinkChange::Checked(PullCheck::Unavailable));
    let step = read_queued(&mut op, Some(&paused), Some(&queued));
    assert_eq!(keyspaces(&written(&step)), [REPOSITORY_LINK_KEYSPACE]);
    let deletes = deleted(&mut op, &step);
    assert!(deletes.iter().map(|row| row.0).eq([LINK_QUEUE_KEYSPACE]));
}

#[test]
fn local_changed_reschedules() {
    let mut stored = pulling();
    stored.active_job = Some(job(1));
    let pull = stored.pull_mut().unwrap();
    pull.latest_remote_id = Some("v2".into());
    pull.next_check_ms = NOW_MS + 10_000;
    let mut op = operation(LinkChange::LocalChanged { job_id: job(1) });
    let step = read(&mut op, Some(&stored));
    let rows = written(&step);
    assert_eq!(
        keyspaces(&rows),
        [REPOSITORY_LINK_KEYSPACE, LINK_QUEUE_KEYSPACE]
    );
    let entry: LinkQueueEntry = postcard::from_bytes(&rows[1].2).unwrap();
    assert_eq!(entry.due_at_ms, NOW_MS + 10_000);
    let step = commit(&mut op, step);
    assert!(schedules(&step));
    let saved = outcome(step).unwrap().unwrap();
    assert_eq!(saved.status, LinkStatus::Enabled);
    assert_eq!(saved.active_job, None);
    assert_eq!(saved.pull_reason(), Some("local_changed"));
}

fn queue_entry(due_at_ms: u64) -> LinkQueueEntry {
    LinkQueueEntry {
        document_id: Ulid::from_bytes([4u8; 16]),
        due_at_ms,
        first_at_ms: 90,
        settle_only: false,
    }
}

// An unchanged check goes; a rewritten one stays, due no later than the retry; a removed one stays
// removed.
#[test]
fn settles_queued_check() {
    use crate::jobs::store::mutation::{Rows, run_in_memory};
    let link_id = Ulid::from_bytes([5u8; 16]);
    let (space, key, queued) = queue_row(link_id, &queue_entry(100)).unwrap();
    let row = (space, key.to_vec());
    let mut rows = Rows::from([(row.clone(), queued.to_vec())]);
    let delete = SettleCheckOperation::new(link_id, queued.clone(), None);
    assert_eq!(delete.transaction(), TransactionMode::Write);
    assert_eq!(run_in_memory(delete, &mut rows), Ok(()));
    assert!(rows.is_empty());
    let gone = SettleCheckOperation::new(link_id, queued.clone(), Some(500));
    assert_eq!(run_in_memory(gone, &mut rows), Ok(()));
    assert!(rows.is_empty());

    let (_, _, newer) = queue_row(link_id, &queue_entry(300)).unwrap();
    let mut rows = Rows::from([(row.clone(), newer.to_vec())]);
    let kept = SettleCheckOperation::new(link_id, queued.clone(), None);
    assert_eq!(run_in_memory(kept, &mut rows), Ok(()));
    assert_eq!(rows[&row], newer.to_vec());
    let retry = SettleCheckOperation::new(link_id, queued, Some(200));
    assert_eq!(run_in_memory(retry, &mut rows), Ok(()));
    let moved: LinkQueueEntry = postcard::from_bytes(&rows[&row]).unwrap();
    assert_eq!(moved.due_at_ms, 200);
}
