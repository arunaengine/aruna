//! Tests moving inbox notices after a join: idempotency, offline holders, read marks, deletes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::node::peer_metadata::MetadataNode;
use crate::notifications::deliver::{DeliverBatchOperation, DeliverError, DeliverInput};
use crate::notifications::holder::{HolderAnswer, HolderRead, HolderReadOperation};
use crate::notifications::inbox::UpsertInboxOperation;
use crate::notifications::mark_read::{MarkReadInput, MarkReadOperation};
use crate::notifications::placement::resolve_inbox_holder;
use crate::tests::locations::node_id;
use crate::tests::notifications::{context, record, seed, user};
use crate::triggers::{
    PeerInput, PeerOperation, PeerRequest, TimerInput, TimerOperation, peer_operation,
    timer_operation,
};
use aruna_core::alpn::Alpn;
use aruna_core::effects::{IterStart, StorageEffect};
use aruna_core::events::StorageEvent;
use aruna_core::keyspaces::{JOB_KEYSPACE, PRUNE_INDEX_KEYSPACE};
use aruna_core::operation::SubOperation;
use aruna_core::structs::execution::notification::{
    DIRECT_TTL_MS, NotificationClass, NotificationKind, TRANSIENT_USER_CAP,
};
use aruna_core::structs::execution::notification_watch::{
    WatchAuthorizationBinding, watch_resource_path,
};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::RealmNodeKind;
use aruna_core::task::TaskKey;
use aruna_core::user::id::UserId;
use aruna_runner::driver::drive;
use aruna_runner::testing::{scan_prefix, write_value};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use ulid::Ulid;

const NOW_MS: u64 = 1_700_000_000_000;

#[derive(Clone, Copy)]
enum RouteMode {
    Live,
    DropAnswer,
    Offline,
}

#[derive(Debug, PartialEq)]
struct LocalDeliver(DeliverBatchOperation);

impl Operation for LocalDeliver {
    type Output = NotificationTransportMessage;
    type Error = DeliverError;

    fn first(&mut self) -> Result<Next<Self::Output>, Self::Error> {
        let turn = self.0.first();
        self.skip_wakes(turn)
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, Self::Error> {
        let turn = self.0.next(result);
        self.skip_wakes(turn)
    }
}

impl LocalDeliver {
    fn skip_wakes(
        &mut self,
        mut turn: Result<Next<NotificationTransportMessage>, DeliverError>,
    ) -> Result<Next<NotificationTransportMessage>, DeliverError> {
        while let Ok(Next::Call(IoCall::Effect(ref effect))) = turn {
            if matches!(effect.as_ref(), Effect::Net(NetEffect::WakeInbox(_))) {
                let woken = IoResult::Event(Box::new(Event::Net(NetEvent::InboxWoken)));
                turn = self.0.next(woken);
            } else {
                break;
            }
        }
        turn
    }
}

#[derive(Debug, PartialEq)]
struct RunChild(Option<Box<dyn SubOperation>>);

impl Operation for RunChild {
    type Output = IoResult;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<IoResult>, IoError> {
        let child = self.0.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::Child(child)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<IoResult>, IoError> {
        Ok(Next::Done(result))
    }
}

fn realm_config(realm_id: RealmId, nodes: &[(NodeId, RealmNodeKind)]) -> RealmConfigDocument {
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    for (node, kind) in nodes {
        config.ensure_node(*node, kind.clone());
    }
    if let Some((first, _)) = nodes.first() {
        config.seed_job_control(*first, 0);
    }
    config
}

async fn store_config(storage: &StorageHandle, config: &RealmConfigDocument, signer: NodeId) {
    let actor = Actor {
        node_id: signer,
        user_id: UserId::nil(config.realm_id),
        realm_id: config.realm_id,
    };
    let bytes = config.to_bytes(&actor).expect("config encodes");
    let key = config.realm_id.as_bytes().to_vec();
    write_value(storage, REALM_CONFIG_KEYSPACE, key, bytes).await;
}

fn pick_user(realm_id: RealmId, config: &RealmConfigDocument, holder: NodeId) -> UserId {
    for seed in 1..=255u8 {
        let candidate = UserId::new(Ulid::from_bytes([seed; 16]), realm_id);
        if resolve_inbox_holder(&candidate, config).unwrap() == Some(holder) {
            return candidate;
        }
    }
    panic!("no user maps to holder");
}

async fn read_inbox(storage: &StorageHandle) -> Vec<NotificationRecord> {
    scan_prefix(storage, NOTIFICATION_INBOX_KEYSPACE, &[])
        .await
        .into_iter()
        .map(|(_, value)| NotificationRecord::from_bytes(&value).expect("record decodes"))
        .collect()
}

async fn unread_of(storage: &StorageHandle, recipient: UserId) -> u32 {
    let read = HolderReadOperation::new(recipient, HolderRead::Unread);
    let Ok(HolderAnswer::Unread { count, .. }) = drive(read, &context(storage)).await else {
        panic!("expected unread count");
    };
    count
}

async fn run_move(
    old_storage: &StorageHandle,
    old_node: NodeId,
    new_storage: &StorageHandle,
    new_node: NodeId,
    realm_id: RealmId,
    now_ms: u64,
    mode: RouteMode,
) -> Duration {
    let mut op = MoveInboxOperation::new(Some(old_node), now_ms);
    let old_ctx = context(old_storage);
    let new_ctx = context(new_storage);
    let mut turn = op.first().expect("first step");
    loop {
        match turn {
            Next::Done(after) => return after,
            Next::Call(IoCall::Page {
                space,
                prefix,
                after,
                limit,
            }) => {
                let iter = StorageEffect::Iter {
                    key_space: space,
                    prefix: (!prefix.is_empty()).then_some(prefix),
                    start: after.map(IterStart::After),
                    limit,
                    txn_id: None,
                };
                let Event::Storage(StorageEvent::IterResult {
                    values,
                    next_start_after,
                }) = old_storage.send_storage_effect(iter).await
                else {
                    panic!("expected iter result");
                };
                let page = IoResult::Page {
                    rows: values,
                    next: next_start_after,
                };
                turn = op.next(page).expect("page step");
            }
            Next::Call(IoCall::Read(reads)) => {
                let read = StorageEffect::BatchRead {
                    reads,
                    txn_id: None,
                };
                let Event::Storage(StorageEvent::BatchReadResult { values }) =
                    old_storage.send_storage_effect(read).await
                else {
                    panic!("expected read result");
                };
                let values = values.into_iter().map(|(_, value)| value).collect();
                turn = op.next(IoResult::Values(values)).expect("read step");
            }
            Next::Call(IoCall::Child(child)) => {
                let outcome = drive(RunChild(Some(child)), &old_ctx)
                    .await
                    .expect("child runs");
                turn = op.next(outcome).expect("child step");
            }
            Next::Call(IoCall::Effect(effect)) => {
                let Effect::Net(NetEffect::Notification(request)) = *effect else {
                    panic!("unexpected effect: {effect:?}");
                };
                assert_eq!(request.node, new_node);
                let answer = match mode {
                    RouteMode::Offline => Err("peer unreachable".to_string()),
                    RouteMode::Live | RouteMode::DropAnswer => {
                        let NotificationTransportMessage::MoveInbox { records } = request.message
                        else {
                            panic!("expected MoveInbox");
                        };
                        let input = DeliverInput {
                            peer: old_node,
                            local: new_node,
                            local_realm: realm_id,
                            now_ms,
                        };
                        let deliver = DeliverBatchOperation::moved(input, records);
                        let reply = drive(LocalDeliver(deliver), &new_ctx)
                            .await
                            .expect("receiver runs");
                        match mode {
                            RouteMode::Live => Ok(Box::new(reply)),
                            RouteMode::DropAnswer => Err("answer lost".to_string()),
                            RouteMode::Offline => unreachable!(),
                        }
                    }
                };
                let event = Event::Net(NetEvent::Notification(answer));
                turn = op.next(IoResult::Event(Box::new(event))).expect("net step");
            }
            other => panic!("unexpected turn: {other:?}"),
        }
    }
}

fn share_notice(recipient: UserId, bucket: &str, created_at_ms: u64) -> NotificationRecord {
    NotificationRecord::new(
        Ulid::generate(),
        recipient,
        NotificationClass::Direct,
        NotificationKind::ShareUpload {
            share_id: Ulid::from_parts(1, 1),
            node_id: node_id(9),
            group_id: Ulid::from_parts(2, 2),
            bucket: bucket.to_string(),
            key: "file.bin".to_string(),
            size_bytes: 12,
        },
        created_at_ms,
    )
}

fn watch_notice(recipient: UserId, created_at_ms: u64) -> NotificationRecord {
    let group_id = Ulid::from_parts(3, 3);
    let origin = node_id(9);
    let path = watch_resource_path(group_id, origin, "lab", "run.csv");
    let binding = WatchAuthorizationBinding {
        watch_path_prefix: format!("s3/{group_id}/{origin}/lab/"),
        ..Default::default()
    };
    let mut notice = NotificationRecord::new(
        Ulid::generate(),
        recipient,
        NotificationClass::Transient,
        NotificationKind::DataUploaded {
            path,
            group_id,
            node_id: origin,
            bucket: "lab".to_string(),
            key: "run.csv".to_string(),
            size_bytes: 5,
            actor_user_id: user(9, 4),
        },
        created_at_ms,
    );
    notice.watch_authorization = Some(binding);
    notice
}

#[tokio::test]
async fn moves_after_join() {
    let realm_id = RealmId([1; 32]);
    let (old_node, new_node) = (node_id(1), node_id(2));
    let (old_storage, new_storage) = (MemoryStorage::open(), MemoryStorage::open());

    let joined = realm_config(
        realm_id,
        &[
            (new_node, RealmNodeKind::Server),
            (old_node, RealmNodeKind::Server),
        ],
    );
    let moved_user = pick_user(realm_id, &joined, new_node);
    let kept_user = pick_user(realm_id, &joined, old_node);

    let upload = share_notice(moved_user, "raw", NOW_MS - 2_000);
    let watch = watch_notice(moved_user, NOW_MS - 1_000);
    let stayed = record(kept_user, NotificationClass::Direct, NOW_MS - 500);
    // One that the new holder would refuse keeps nothing else from moving.
    let odd = share_notice(moved_user, "", NOW_MS - 1_500);
    let stored = [&upload, &watch, &stayed, &odd].map(Clone::clone);
    seed(&old_storage, &stored).await;

    store_config(&old_storage, &joined, old_node).await;
    store_config(&new_storage, &joined, new_node).await;

    let after = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS,
        RouteMode::Live,
    )
    .await;
    assert_eq!(after, MOVE_POLL_AFTER);

    let on_new = read_inbox(&new_storage).await;
    assert_eq!(on_new.len(), 2);
    assert!(on_new.contains(&upload));
    assert!(on_new.contains(&watch));
    let on_old = read_inbox(&old_storage).await;
    assert_eq!(on_old.len(), 2);
    assert!(on_old.contains(&stayed) && on_old.contains(&odd));
    assert_eq!(
        scan_prefix(&old_storage, PRUNE_INDEX_KEYSPACE, &[])
            .await
            .len(),
        2
    );
    assert_eq!(
        scan_prefix(&new_storage, PRUNE_INDEX_KEYSPACE, &[])
            .await
            .len(),
        2
    );
    // Moved notices must not queue webhooks or email delivery jobs again.
    assert!(
        scan_prefix(&new_storage, JOB_KEYSPACE, &[])
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn lost_answer_idempotent() {
    let realm_id = RealmId([2; 32]);
    let (old_node, new_node) = (node_id(1), node_id(2));
    let (old_storage, new_storage) = (MemoryStorage::open(), MemoryStorage::open());
    let config = realm_config(
        realm_id,
        &[
            (new_node, RealmNodeKind::Server),
            (old_node, RealmNodeKind::Server),
        ],
    );
    store_config(&old_storage, &config, old_node).await;
    store_config(&new_storage, &config, new_node).await;

    let recipient = pick_user(realm_id, &config, new_node);
    let notice = record(recipient, NotificationClass::Direct, NOW_MS - 1_000);
    seed(&old_storage, std::slice::from_ref(&notice)).await;

    let retry = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS,
        RouteMode::DropAnswer,
    )
    .await;
    assert_eq!(retry, MOVE_RETRY_AFTER);
    assert_eq!(read_inbox(&old_storage).await, vec![notice.clone()]);
    assert_eq!(read_inbox(&new_storage).await, vec![notice.clone()]);

    // The recipient marks the notice read at the new holder before the retry arrives.
    let mark = MarkReadOperation::new(MarkReadInput {
        recipient,
        ids: vec![notice.notification_id],
        up_to_ms: None,
        now_ms: NOW_MS + 50,
    });
    assert_eq!(drive(mark, &context(&new_storage)).await.unwrap().marked, 1);

    let done = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS + 100,
        RouteMode::Live,
    )
    .await;
    assert_eq!(done, MOVE_POLL_AFTER);
    assert!(read_inbox(&old_storage).await.is_empty());
    let stored = read_inbox(&new_storage).await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].notification_id, notice.notification_id);
    assert_eq!(stored[0].read_at_ms, Some(NOW_MS + 50));
    assert_eq!(unread_of(&new_storage, recipient).await, 0);
}

#[tokio::test]
async fn returned_inbox_stays() {
    // The inbox came back before the other holder's answer, which may have sent its copy back.
    let realm_id = RealmId([8; 32]);
    let (old_node, new_node) = (node_id(1), node_id(2));
    let storage = MemoryStorage::open();
    let server = |node| (node, RealmNodeKind::Server);
    let both = realm_config(realm_id, &[server(new_node), server(old_node)]);
    let recipient = pick_user(realm_id, &both, new_node);
    let notice = record(recipient, NotificationClass::Direct, NOW_MS - 1_000);
    seed(&storage, std::slice::from_ref(&notice)).await;
    let mut rows = scan_prefix(&storage, NOTIFICATION_INBOX_KEYSPACE, &[]).await;
    let moved = MovedRow {
        record: notice,
        raw: rows.remove(0).1,
    };
    for (config, stays) in [
        (realm_config(realm_id, &[server(old_node)]), true),
        (both, false),
    ] {
        store_config(&storage, &config, old_node).await;
        let delete = DeleteMovedOperation::new(new_node, vec![moved.clone()]);
        assert_eq!(drive(delete, &context(&storage)).await.unwrap(), stays);
        assert_eq!(read_inbox(&storage).await.len(), usize::from(stays));
    }
}

#[tokio::test]
async fn offline_holder_keeps() {
    let realm_id = RealmId([3; 32]);
    let (old_node, new_node) = (node_id(1), node_id(2));
    let (old_storage, new_storage) = (MemoryStorage::open(), MemoryStorage::open());
    let config = realm_config(
        realm_id,
        &[
            (new_node, RealmNodeKind::Server),
            (old_node, RealmNodeKind::Server),
        ],
    );
    store_config(&old_storage, &config, old_node).await;
    store_config(&new_storage, &config, new_node).await;

    let recipient = pick_user(realm_id, &config, new_node);
    let notice = record(recipient, NotificationClass::Direct, NOW_MS - 1_000);
    seed(&old_storage, std::slice::from_ref(&notice)).await;

    let retry = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS,
        RouteMode::Offline,
    )
    .await;
    assert_eq!(retry, MOVE_RETRY_AFTER);
    assert_eq!(read_inbox(&old_storage).await, vec![notice.clone()]);
    assert!(read_inbox(&new_storage).await.is_empty());

    let done = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS,
        RouteMode::Live,
    )
    .await;
    assert_eq!(done, MOVE_POLL_AFTER);
    assert!(read_inbox(&old_storage).await.is_empty());
    assert_eq!(read_inbox(&new_storage).await, vec![notice]);
}

#[tokio::test]
async fn read_mark_kept() {
    let realm_id = RealmId([4; 32]);
    let (old_node, new_node) = (node_id(1), node_id(2));
    let (old_storage, new_storage) = (MemoryStorage::open(), MemoryStorage::open());
    let config = realm_config(
        realm_id,
        &[
            (new_node, RealmNodeKind::Server),
            (old_node, RealmNodeKind::Server),
        ],
    );
    store_config(&old_storage, &config, old_node).await;
    store_config(&new_storage, &config, new_node).await;

    let recipient = pick_user(realm_id, &config, new_node);
    let mut read_old = record(recipient, NotificationClass::Direct, NOW_MS - 3_000);
    read_old.read_at_ms = Some(NOW_MS - 2_000);
    let mut read_dup = record(recipient, NotificationClass::Direct, NOW_MS - 2_500);
    let unread_copy = read_dup.clone();
    read_dup.read_at_ms = Some(NOW_MS - 1_500);
    let unread_old = record(recipient, NotificationClass::Direct, NOW_MS - 1_000);
    seed(
        &old_storage,
        &[read_old.clone(), read_dup.clone(), unread_old.clone()],
    )
    .await;
    // An unread copy already on the new holder adopts the read mark from the moved copy.
    seed(&new_storage, &[unread_copy]).await;

    let after = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS,
        RouteMode::Live,
    )
    .await;
    assert_eq!(after, MOVE_POLL_AFTER);
    assert!(read_inbox(&old_storage).await.is_empty());

    let stored = read_inbox(&new_storage).await;
    assert_eq!(stored.len(), 3);
    assert!(stored.contains(&read_old));
    assert!(stored.contains(&read_dup));
    assert!(stored.contains(&unread_old));
    assert_eq!(unread_of(&new_storage, recipient).await, 1);
}

#[tokio::test]
async fn deleted_stays_gone() {
    let realm_id = RealmId([5; 32]);
    let (old_node, new_node) = (node_id(1), node_id(2));
    let (old_storage, new_storage) = (MemoryStorage::open(), MemoryStorage::open());
    let config = realm_config(
        realm_id,
        &[
            (new_node, RealmNodeKind::Server),
            (old_node, RealmNodeKind::Server),
        ],
    );
    store_config(&old_storage, &config, old_node).await;
    store_config(&new_storage, &config, new_node).await;

    let recipient = pick_user(realm_id, &config, new_node);
    let gone = share_notice(recipient, "raw", NOW_MS - 5_000);
    let kept = record(recipient, NotificationClass::Direct, NOW_MS - 1_000);
    seed(&old_storage, &[gone.clone(), kept.clone()]).await;

    // A bucket deletion already ran at the new holder, recording its cutoff.
    let purge = NotificationRecord::new(
        Ulid::generate(),
        recipient,
        NotificationClass::Direct,
        NotificationKind::BucketDeleted {
            bucket: "raw".to_string(),
            node_id: node_id(9),
            group_id: Ulid::from_parts(2, 2),
        },
        NOW_MS - 2_000,
    );
    let outcome = drive(
        UpsertInboxOperation::new(vec![purge]),
        &context(&new_storage),
    )
    .await
    .expect("cutoff writes");
    assert_eq!(outcome.cutoffs, 1);

    let after = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS,
        RouteMode::Live,
    )
    .await;
    assert_eq!(after, MOVE_POLL_AFTER);
    assert!(read_inbox(&old_storage).await.is_empty());
    assert_eq!(read_inbox(&new_storage).await, vec![kept]);

    // An expired notice sent directly to the receiver is dropped without returning.
    let expired = record(
        recipient,
        NotificationClass::Direct,
        NOW_MS - DIRECT_TTL_MS - 1,
    );
    let input = DeliverInput {
        peer: old_node,
        local: new_node,
        local_realm: realm_id,
        now_ms: NOW_MS,
    };
    let reply = drive(
        LocalDeliver(DeliverBatchOperation::moved(input, vec![expired])),
        &context(&new_storage),
    )
    .await
    .expect("receiver runs");
    assert_eq!(
        reply,
        NotificationTransportMessage::DeliverAck { written: 0 }
    );
    assert_eq!(read_inbox(&new_storage).await.len(), 1);
}

#[tokio::test]
async fn cap_keeps_newer() {
    let realm_id = RealmId([6; 32]);
    let (old_node, new_node) = (node_id(1), node_id(2));
    let (old_storage, new_storage) = (MemoryStorage::open(), MemoryStorage::open());
    let config = realm_config(
        realm_id,
        &[
            (new_node, RealmNodeKind::Server),
            (old_node, RealmNodeKind::Server),
        ],
    );
    store_config(&old_storage, &config, old_node).await;
    store_config(&new_storage, &config, new_node).await;

    let recipient = pick_user(realm_id, &config, new_node);
    let newer: Vec<_> = (0..TRANSIENT_USER_CAP as u64)
        .map(|at| watch_notice(recipient, NOW_MS - 1_000 + at))
        .collect();
    seed(&new_storage, &newer).await;
    let older = watch_notice(recipient, NOW_MS - 50_000);
    seed(&old_storage, std::slice::from_ref(&older)).await;

    let after = run_move(
        &old_storage,
        old_node,
        &new_storage,
        new_node,
        realm_id,
        NOW_MS,
        RouteMode::Live,
    )
    .await;
    assert_eq!(after, MOVE_POLL_AFTER);
    assert!(read_inbox(&old_storage).await.is_empty());
    let stored = read_inbox(&new_storage).await;
    assert_eq!(stored.len(), TRANSIENT_USER_CAP);
    assert!(!stored.contains(&older));
}

#[tokio::test]
async fn receiver_checks_peer() {
    let realm_id = RealmId([7; 32]);
    let (old_node, new_node, device, outsider) = (node_id(1), node_id(2), node_id(3), node_id(4));
    let new_storage = MemoryStorage::open();
    let config = realm_config(
        realm_id,
        &[
            (new_node, RealmNodeKind::Server),
            (old_node, RealmNodeKind::Server),
            (
                device,
                RealmNodeKind::User {
                    owner: UserId::nil(realm_id),
                },
            ),
        ],
    );
    store_config(&new_storage, &config, new_node).await;

    let for_new = pick_user(realm_id, &config, new_node);
    let for_old = pick_user(realm_id, &config, old_node);
    let valid = record(for_new, NotificationClass::Direct, NOW_MS - 100);

    for bad_peer in [device, outsider] {
        let input = DeliverInput {
            peer: bad_peer,
            local: new_node,
            local_realm: realm_id,
            now_ms: NOW_MS,
        };
        let reply = drive(
            LocalDeliver(DeliverBatchOperation::moved(input, vec![valid.clone()])),
            &context(&new_storage),
        )
        .await
        .expect("receiver runs");
        assert!(matches!(reply, NotificationTransportMessage::Reject(_)));
    }

    // A valid peer cannot push notices of a recipient whose holder is another node.
    let wrong_holder = DeliverInput {
        peer: old_node,
        local: new_node,
        local_realm: realm_id,
        now_ms: NOW_MS,
    };
    let wrong_user = record(for_old, NotificationClass::Direct, NOW_MS - 100);
    let reply = drive(
        LocalDeliver(DeliverBatchOperation::moved(wrong_holder, vec![wrong_user])),
        &context(&new_storage),
    )
    .await
    .expect("receiver runs");
    assert!(matches!(reply, NotificationTransportMessage::Reject(_)));

    // Bucket deletion notices cannot bypass origin checks through MoveInbox.
    let purge = NotificationRecord::new(
        Ulid::generate(),
        for_new,
        NotificationClass::Direct,
        NotificationKind::BucketDeleted {
            bucket: "raw".to_string(),
            node_id: node_id(9),
            group_id: Ulid::from_parts(2, 2),
        },
        NOW_MS - 100,
    );
    let reply = drive(
        LocalDeliver(DeliverBatchOperation::moved(wrong_holder, vec![purge])),
        &context(&new_storage),
    )
    .await
    .expect("receiver runs");
    assert!(matches!(reply, NotificationTransportMessage::Reject(_)));
    assert!(read_inbox(&new_storage).await.is_empty());
}

#[test]
fn triggers_name_move() {
    let input = TimerInput::new(NOW_MS, Some(node_id(1)));
    let timer = timer_operation(&TaskKey::MoveInboxes, &input);
    assert!(matches!(timer, Some(TimerOperation::MoveInboxes(_))));

    let frame = postcard::to_allocvec(&NotificationTransportMessage::MoveInbox {
        records: Vec::new(),
    })
    .expect("frame encodes");
    let peer = PeerInput {
        alpn: Alpn::Notification,
        peer: node_id(2),
        local_node: node_id(1),
        local_realm: RealmId([1; 32]),
        now_ms: NOW_MS,
        request: PeerRequest::Frame(frame),
        metadata: MetadataNode::default(),
    };
    assert!(matches!(
        peer_operation(&peer),
        Some(PeerOperation::DeliverNotifications(_))
    ));
}
