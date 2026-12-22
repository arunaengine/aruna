//! Tests that a running family moves to a new holder that shares no node with the former ones.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::effects::{JobRecordFrame, StorageEffect};
use aruna_core::events::JobRecordRejection;
use aruna_core::keyspaces::{FAMILY_OUTBOX_KEYSPACE, FAMILY_RECORD_KEYSPACE, NODE_STATE_KEYSPACE};
use aruna_core::metadata::protocol::MetadataTransportMessage;
use aruna_core::structs::execution::job::family::{
    JobRecordEnvelope, JobRecordKind, PhysicalExecutionState,
};
use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::job::record_keys::handover_key;
use aruna_core::structs::execution::job::record_rows::from_bytes;
use aruna_core::types::Key;

use super::terminal::node_context;
use super::{cancel_family, family_status};
use crate::jobs::lifecycle::handover::QueueFamiliesOperation;
use crate::jobs::records::admit::Admission;
use crate::jobs::records::append::{AppendRecordConfig, AppendRecordOperation, RecordOrigin};
use crate::jobs::records::family::LoadFamilyOperation;
use crate::tests::records::{
    CUTOVER, Family, REALM, context, node, read_row, secret, serve_job_record, store_config,
    user_auth,
};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::scan::iter_prefix_page;

/// The keys of the queued job records, in the order a pass offers them.
async fn queued(ctx: &DriverContext) -> Vec<Key> {
    let storage = &ctx.storage_handle;
    let page = iter_prefix_page(storage, FAMILY_OUTBOX_KEYSPACE, None, None, 64, None);
    let (rows, _) = page.await.expect("outbox scan");
    rows.into_iter().map(|(key, _)| key).collect()
}

/// Clears the outbox, as the passes before the cutover did once every holder had the records.
async fn deliver_all(ctx: &DriverContext) {
    let keys = queued(ctx).await.into_iter();
    let effect = StorageEffect::BatchDelete {
        deletes: keys.map(|key| (FAMILY_OUTBOX_KEYSPACE, key)).collect(),
        txn_id: None,
    };
    ctx.storage_handle.send_storage_effect(effect).await;
    assert!(queued(ctx).await.is_empty());
}

/// Stores a record at node 1 while it still holds the family.
async fn append(ctx: &DriverContext, record: &JobRecordEnvelope) {
    let append = AppendRecordOperation::new(AppendRecordConfig {
        realm_id: REALM,
        local_node_id: node(1),
        record: JobRecordFrame::new(record.clone()).expect("bounded record"),
        local: None,
        origin: RecordOrigin::Peer(record.published_by),
        now_ms: 3_000,
    });
    let outcome = drive(append, ctx).await.expect("append completes");
    assert_eq!(outcome.admission, Admission::Authentic);
}

/// Node 1 hands the record stored under `key` over to the node of `target`.
async fn hand_over(
    source: &DriverContext,
    target: &DriverContext,
    family: &Family,
    key: &Key,
) -> MetadataTransportMessage {
    let stored = read_row(source, FAMILY_RECORD_KEYSPACE, key.to_vec()).await;
    let stored = stored.expect("record read").expect("a queued record");
    let record = from_bytes::<JobRecordEnvelope>(&stored).expect("record decodes");
    let message = MetadataTransportMessage::HandoverJobRecord {
        placement: family.placement,
        record: Box::new(JobRecordFrame::new(record).expect("bounded record")),
        attached: Vec::new(),
    };
    serve_job_record(target, node(1), message).await
}

#[tokio::test]
async fn family_changes_holders() {
    // Nodes 1 and 2 hold a job that runs on node 4 when a cutover gives its bucket to node 3.
    let before = Family::new([80u8; 32]);
    let run = before.run(1, 0, PhysicalExecutionState::Running);
    let (_old_dir, former) = context(&before.config, node(1)).await;
    for record in [&run[0], &run[1], &run[2], &run[3], &run[4], &run[6]] {
        append(&former, record).await;
    }
    let moved = Family::new([80u8; 32]).moved(&[1, 2], &[3]);
    store_config(&former.storage_handle, &moved.config).await;
    let (_new_dir, newcomer) = node_context(&moved, &secret(3)).await;

    // The records left the outbox before the cutover; the queue step brings all of them back.
    deliver_all(&former).await;
    let queue = QueueFamiliesOperation::new(&moved.config, node(1), 5).expect("a hand over");
    drive(queue, &former).await.expect("the family is queued");
    let rows = queued(&former).await;
    assert_eq!(rows.len(), 6);
    let mark = handover_key(CUTOVER, moved.placement.shard);
    let marked = read_row(&former, NODE_STATE_KEYSPACE, mark.to_vec()).await;
    assert!(marked.expect("mark read").is_some());

    // The same record as an ordinary publish has no author the new holder knows.
    let spec = JobRecordFrame::new(run[0].clone()).expect("bounded record");
    let publish = MetadataTransportMessage::ForwardJobRecord {
        placement: moved.placement,
        record: Box::new(spec),
        attached: Vec::new(),
    };
    assert_eq!(
        serve_job_record(&newcomer, node(1), publish).await,
        MetadataTransportMessage::ForwardedWriteUnavailable
    );
    let outsider = MetadataTransportMessage::HandoverJobRecord {
        placement: moved.placement,
        record: Box::new(JobRecordFrame::new(run[1].clone()).expect("bounded record")),
        attached: Vec::new(),
    };
    assert_eq!(
        serve_job_record(&newcomer, node(9), outsider).await,
        MetadataTransportMessage::ForwardedJobRecord {
            result: Err(JobRecordRejection::Unauthorized),
        }
    );
    let accepted = MetadataTransportMessage::ForwardedJobRecord { result: Ok(()) };
    for key in &rows {
        let answer = hand_over(&former, &newcomer, &moved, key).await;
        assert_eq!(answer, accepted);
    }

    // The new holder answers for the running job and signs its cancel itself.
    let job_id = moved.job_id;
    let status = family_status(&newcomer, &user_auth(), job_id).await;
    let status = status.expect("the alias moved").expect("a status");
    assert_eq!(status.job.state, JobState::Running);
    cancel_family(&newcomer, &user_auth(), job_id, None)
        .await
        .expect("the alias moved")
        .expect("the cancel is published");
    let cancels = LoadFamilyOperation::kind(moved.family(), JobRecordKind::Cancel);
    let cancels = drive(cancels, &newcomer).await.expect("cancel read");
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0].published_by, node(3));
    let status = family_status(&newcomer, &user_auth(), job_id).await;
    assert!(
        status
            .expect("known")
            .expect("a status")
            .job
            .cancel_requested
    );
    if let Some(net) = &newcomer.net_handle {
        net.shutdown().await;
    }
}
