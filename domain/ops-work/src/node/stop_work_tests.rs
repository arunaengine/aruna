//! Tests on memory storage whose jobs the pass cancels, which go on, and that one failed cancel
//! holds up no other.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::execution::job::identity::JobState;
use aruna_core::structs::execution::workflow_run::WorkflowRunSpec;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::storage_purge::{StoragePurgeScope, StoragePurgeSpec};
use aruna_core::user::id::UserId;
use aruna_core::user::validation::{
    DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE, SERVICE_GROUP_ATTRIBUTE, STOPPED_BY_INSTALL,
};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{insert_job, memory_context, write_value};
use ulid::Ulid;

use super::*;
use crate::jobs::job::reads::tests::probe;
use crate::jobs::store::job_calls::{ClaimOutcome, claim_job};
use crate::jobs::store::row_calls::read_job_record;
use crate::tests::records::{REALM, account_row, node, payload, store_config};

const OFF: (&str, &str) = (DEACTIVATED_ATTRIBUTE, "true");

fn person(seed: u8) -> UserId {
    UserId::local(Ulid::from_bytes([seed; 16]), REALM)
}

async fn write_account(context: &DriverContext, user_id: UserId, row: Vec<u8>) {
    let key = user_id.to_bytes().to_vec();
    write_value(&context.storage_handle, USER_KEYSPACE, key, row).await;
}

/// Queues a job of `creator` under an id of `seed`.
async fn queue(context: &DriverContext, seed: u8, creator: UserId, payload: JobPayload) -> JobId {
    let job_id = JobId::from_bytes([seed; 16]);
    let job = JobRecord::new(job_id, payload, creator, node(1), 1, 1, None);
    insert_job(&context.storage_handle, &job).await;
    job_id
}

async fn stored(context: &DriverContext, job_id: JobId) -> JobRecord {
    let read = drive(read_job_record(job_id), context).await;
    read.unwrap().expect("the job")
}

async fn pass(context: &DriverContext) {
    let stop = StopWorkOperation::new(node(1), REALM);
    drive(stop, context).await.expect("the pass ends");
}

// Only the job of a person whose account was switched off ends. An account that this node does
// not have, or cannot read, stops nothing.
#[tokio::test]
async fn stops_persons_jobs() {
    let context = memory_context();
    let config = RealmConfigDocument::new(REALM, Vec::new(), 5);
    store_config(&context.storage_handle, &config).await;
    let (other, group) = (person(9).to_string(), Ulid::from_bytes([7; 16]).to_string());
    let paused = (DEACTIVATED_ATTRIBUTE, STOPPED_BY_INSTALL);
    let service = (SERVICE_GROUP_ATTRIBUTE, group.as_str());
    let merged = (MERGED_INTO_ATTRIBUTE, other.as_str());
    type Marks<'a> = Option<&'a [(&'a str, &'a str)]>;
    let accounts: [(Marks, JobState); 6] = [
        (Some(&[OFF]), JobState::Cancelled),
        (Some(&[]), JobState::Queued),
        (Some(&[OFF, merged]), JobState::Queued),
        (Some(&[paused, service]), JobState::Queued),
        (Some(&[OFF, service]), JobState::Queued),
        (None, JobState::Queued),
    ];
    let mut jobs = Vec::new();
    for (seed, (marks, state)) in (1..).zip(accounts) {
        let user_id = person(seed);
        if let Some(marks) = marks {
            write_account(&context, user_id, account_row(user_id, marks)).await;
        }
        jobs.push((queue(&context, seed, user_id, probe()).await, state, marks));
    }
    write_account(&context, person(8), b"x".to_vec()).await;
    let unread = queue(&context, 8, person(8), probe()).await;
    jobs.push((unread, JobState::Queued, None));

    pass(&context).await;
    for (job_id, state, marks) in jobs {
        assert_eq!(stored(&context, job_id).await.state, state, "{marks:?}");
    }
}

// A running job is asked to stop, also a deletion, which ends between two of its batches. What
// follows up on finished work goes on.
#[tokio::test]
async fn follow_ups_continue() {
    let context = memory_context();
    let alice = person(1);
    write_account(&context, alice, account_row(alice, &[OFF])).await;
    let for_job = JobId::from_bytes([40; 16]);
    let purge = JobPayload::StoragePurge(StoragePurgeSpec {
        scope: StoragePurgeScope::Bucket {
            bucket: "bucket".into(),
        },
        group_id: Ulid::from_bytes([7; 16]),
        auth_context: AuthContext::new(alice, REALM),
        node_id: node(1),
    });
    let cleanup = JobPayload::TerminalCleanup {
        for_job,
        attempt: None,
        access_key: "key".into(),
    };
    let payloads = [
        (probe(), true),
        (purge, true),
        (cleanup, false),
        (JobPayload::WriteRunCrate { for_job }, false),
    ];
    let mut jobs = Vec::new();
    for (seed, (payload, stops)) in (1..).zip(payloads) {
        let job_id = queue(&context, seed, alice, payload).await;
        let claimed = drive(claim_job(job_id, node(1), 2), &context).await;
        assert!(matches!(claimed, Ok(ClaimOutcome::Claimed(_))));
        jobs.push((job_id, stops));
    }

    pass(&context).await;
    for (job_id, stops) in jobs {
        let job = stored(&context, job_id).await;
        let kind = job.payload.kind();
        assert_eq!(
            (job.state, job.cancel_requested),
            (JobState::Claimed, stops),
            "{kind}"
        );
    }
}

// A job that waits for the key of a bucket ends as well, before the key can wake it. One that began
// a moment ago may come from a person who is active again.
#[tokio::test]
async fn parked_job_ends() {
    use aruna_core::structs::execution::job::key_wait::{KeyWait, job_wait_key};
    let context = memory_context();
    let alice = person(1);
    write_account(&context, alice, account_row(alice, &[OFF])).await;
    let now = aruna_core::time::unix_timestamp_millis();
    let mut jobs = Vec::new();
    for (seed, created, state) in [(1, 1, JobState::Cancelled), (2, now, JobState::AwaitingKey)] {
        let job_id = JobId::from_bytes([seed; 16]);
        let mut job = JobRecord::new(job_id, probe(), alice, node(1), created, created, None);
        job.state = JobState::AwaitingKey;
        insert_job(&context.storage_handle, &job).await;
        let list = postcard::to_allocvec(&Vec::<KeyWait>::new()).unwrap();
        let key = job_wait_key(job_id).to_vec();
        write_value(&context.storage_handle, KEY_WAIT_KEYSPACE, key, list).await;
        jobs.push((job_id, state));
    }

    pass(&context).await;
    for (job_id, state) in jobs {
        assert_eq!(stored(&context, job_id).await.state, state);
    }
}

// A container job waits in a queue of its own; that of a person who is active stays there.
#[tokio::test]
async fn queued_container_ends() {
    let context = memory_context();
    let accounts = [
        (person(1), vec![OFF], JobState::Cancelled),
        (person(2), Vec::new(), JobState::Queued),
    ];
    for (seed, (user_id, marks, state)) in (1..).zip(accounts) {
        write_account(&context, user_id, account_row(user_id, &marks)).await;
        let container = JobPayload::Execution(payload());
        let job_id = queue(&context, seed, user_id, container).await;
        pass(&context).await;
        assert_eq!(stored(&context, job_id).await.state, state, "{marks:?}");
    }
}

// The run of the first job is gone, so its cancel fails; the job after it is still cancelled.
#[tokio::test]
async fn failed_cancel_continues() {
    let context = memory_context();
    let alice = person(1);
    write_account(&context, alice, account_row(alice, &[OFF])).await;
    let run = JobPayload::WorkflowRun(Box::new(WorkflowRunSpec {
        run_id: Ulid::from_bytes([5; 16]),
        group_id: Ulid::from_bytes([7; 16]),
        created_by: alice,
        realm_id: REALM,
    }));
    let next = queue(&context, 1, alice, probe()).await;
    let lost = queue(&context, 2, alice, run).await;

    pass(&context).await;
    assert_eq!(stored(&context, lost).await.state, JobState::Queued);
    assert_eq!(stored(&context, next).await.state, JobState::Cancelled);
}
