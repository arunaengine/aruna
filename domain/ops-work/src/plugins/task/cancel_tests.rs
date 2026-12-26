//! Tests the task cancels as calls and results: the holders asked in order, a cancel published or
//! pulled here, the removal proof, and the pass over orphans and over switched-off accounts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::jobs::JobStatusView;
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::JobRecord;

use super::*;
use crate::jobs::lifecycle::screen::tests::install;
use crate::jobs::records::reduce::reduce_family;
use crate::plugins::fixtures::is_child;
use crate::plugins::rows::tests::child_result;
use crate::tests::records::{Family, REALM, account_row, node, user};
use aruna_core::structs::execution::job::record_keys::family_prefix;
use aruna_core::structs::execution::job::record_rows::to_bytes;
use aruna_core::user::validation::{
    DEACTIVATED_ATTRIBUTE, MERGED_INTO_ATTRIBUTE, SERVICE_GROUP_ATTRIBUTE, STOPPED_BY_INSTALL,
};
use ulid::Ulid;

fn cancel(family: &Family, local: NodeId) -> CancelTask {
    let task = (user(), family.job_id, family.family());
    let mut cancel = CancelTask::new(Arc::new(family.config.clone()), local, task);
    cancel.stamp(5);
    cancel
}

#[test]
fn holders_in_turn() {
    let family = Family::new([4; 32]);
    let mut cancel = cancel(&family, node(9));
    assert!(is_child(&cancel.first()));
    // Every refusal asks the next holder; none accepting still stops the local runs.
    while matches!(cancel.phase, CancelPhase::Holder(_)) {
        let refused = JobRouteOutcome::Remote(JobResponse::Forbidden);
        assert!(is_child(
            &cancel.next(child_result(Ok::<_, JobRouteError>(refused)))
        ));
    }
    assert_eq!(cancel.phase, CancelPhase::Local);
    let stopped = child_result(Ok::<_, IoError>(()));
    assert_eq!(cancel.next(stopped), Ok(Next::Done(false)));
}

#[test]
fn accepted_cancel_pulled() {
    // The records come from the holder that accepted, so a launch admitted here meanwhile reads
    // the cancel before the runs are looked up. A failed pull still stops the runs.
    let family = Family::new([4; 32]);
    let mut cancel = cancel(&family, node(9));
    assert!(is_child(&cancel.first()));
    let answer = |response| child_result(Ok::<_, JobRouteError>(JobRouteOutcome::Remote(response)));
    assert!(is_child(&cancel.next(answer(JobResponse::Forbidden))));
    let spec = family.spec();
    let payload = JobPayload::Execution(spec.payload);
    let record = JobRecord::new(family.job_id, payload, spec.created_by, node(1), 1, 1, None);
    let taken = JobResponse::Cancelled {
        job: JobStatusView::from(&record),
        terminal: false,
    };
    let ids = (family.submission_id, Some(family.request_digest));
    let pull = PullFamilyOperation::new(&family.config, node(9), ids, 5, 1).expect("a pull");
    assert_eq!(
        cancel.next(answer(taken)),
        Ok(Next::Call(IoCall::child(pull)))
    );
    let stop = CancelRunsOperation::new(family.family(), Some((node(9), REALM)), 5);
    let failed = child_result(Err::<(), _>(IoError::Unfinished));
    assert_eq!(cancel.next(failed), Ok(Next::Call(IoCall::child(stop))));
    let stopped = child_result(Ok::<_, IoError>(()));
    assert_eq!(cancel.next(stopped), Ok(Next::Done(true)));
}

#[test]
fn holder_publishes_here() {
    let family = Family::with_local([4; 32], Some(node(9)));
    let mut cancel = cancel(&family, node(9));
    assert!(is_child(&cancel.first()));
    assert_eq!(cancel.phase, CancelPhase::Family);
    let published = child_result(Ok::<_, JobRouteError>(Some(())));
    assert!(is_child(&cancel.next(published)));
    let stopped = child_result(Ok::<_, IoError>(()));
    assert_eq!(cancel.next(stopped), Ok(Next::Done(true)));
}

#[test]
fn failed_stop_passed() {
    // An accepted cancel whose local stop failed is not acknowledged, so the pass repeats it.
    let family = Family::new([4; 32]);
    let mut cancel = cancel(&family, node(9));
    cancel.accepted = true;
    let failed = child_result(Err::<(), _>(IoError::Unfinished));
    assert_eq!(cancel.next(failed), Err(IoError::Unfinished));
}

#[test]
fn removal_needs_settled() {
    let mut removing = install();
    removing.state = InstallState::Removing;
    let account = removing.account;
    let settled = InstallEntry::Settled(Some(Box::new(removing.clone())));
    assert!(removal_confirmed(&settled, account));
    assert!(removal_confirmed(&InstallEntry::Settled(None), account));
    // Another account, an active install, no entry or a conflict prove nothing.
    assert!(!removal_confirmed(&settled, user()));
    let active = InstallEntry::Settled(Some(Box::new(install())));
    assert!(!removal_confirmed(&active, account));
    assert!(!removal_confirmed(&InstallEntry::Absent, account));
    let conflict = InstallEntry::Conflict {
        deletion: true,
        installs: vec![removing],
    };
    assert!(!removal_confirmed(&conflict, account));
}

#[test]
fn reads_family_keys() {
    let family = Family::new([4; 32]).family();
    let mut key = family.submission_id.0.to_vec();
    key.extend(family.request_digest);
    assert_eq!(family_at(&key), Some(family));
    assert_eq!(family_at(&key[..40]), None);
}

#[test]
fn empty_orphan_pass() {
    let family = Family::new([4; 32]);
    let mut orphans = CancelOrphans::new(Arc::new(family.config), node(9));
    assert!(matches!(
        orphans.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let empty = IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    assert_eq!(orphans.next(empty), Ok(Next::Done(0)));
}

/// A pass that found the open `family` twice and reads the account of its first one.
/// The time of a pass that every server's accounts have reached.
const SETTLED_MS: u64 = 1_000 + CLOCK_MARGIN_MS;

fn account_read(family: &Family) -> CancelOrphans {
    let config = Arc::new(family.config.clone());
    let mut orphans = CancelOrphans::new(config, family.holder.public());
    orphans.stamp(SETTLED_MS);
    orphans.first().unwrap();
    let claim = JobFamilyRecord::Claim(family.claim(&family.spec()));
    let claim = family.sign(&family.holder, claim);
    let projection = reduce_family(family.family(), &[claim]).unwrap();
    let cache = ProjectionCache::invalidated(None).updated(projection);
    let row = to_bytes(&cache).unwrap();
    let row = (family_prefix(&family.family()), Value::from(row));
    let open = IoResult::Page {
        rows: vec![row.clone(), row],
        next: None,
    };
    assert!(matches!(
        orphans.next(open),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let read = read_user_call(user());
    assert_eq!(orphans.next(spec_page(family)), Ok(Next::Call(read)));
    orphans
}

fn spec_page(family: &Family) -> IoResult {
    let spec = JobFamilyRecord::Spec(Box::new(family.spec()));
    let envelope = family.sign(&family.holder, spec);
    let row = to_bytes(&envelope).unwrap();
    IoResult::Page {
        rows: vec![(Key::from(Vec::new()), Value::from(row))],
        next: None,
    }
}

fn account(marks: &[(&str, &str)]) -> IoResult {
    IoResult::Values(vec![Some(account_row(user(), marks).into())])
}

// A family ends in the name of its creator once that account was switched off, and a cancel that
// failed does not hold up the family after it.
#[test]
fn switched_off_cancelled() {
    let family = Family::new([4; 32]);
    let mut orphans = account_read(&family);
    let auth = account_auth(user());
    let cancel = || {
        let token = Some(AuthToken::internal(auth.clone()));
        let serving = Some((family.holder.public(), REALM));
        IoCall::child(CancelFamilyOperation::new(
            &auth,
            family.job_id,
            token,
            serving,
            SETTLED_MS,
        ))
    };
    let off = [(DEACTIVATED_ATTRIBUTE, "true")];
    assert_eq!(orphans.next(account(&off)), Ok(Next::Call(cancel())));
    let failed = JobRouteError::Unavailable("down".to_string());
    let failed = child_result(Err::<Option<()>, _>(failed));
    assert!(matches!(
        orphans.next(failed),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    orphans.next(spec_page(&family)).unwrap();
    assert_eq!(orphans.next(account(&off)), Ok(Next::Call(cancel())));
    let cancelled = child_result(Ok::<_, JobRouteError>(Some(())));
    assert_eq!(orphans.next(cancelled), Ok(Next::Done(1)));
}

// A job that started a moment ago may come from a person who is active again.
#[test]
fn young_family_waits() {
    let mut orphans = account_read(&Family::new([4; 32]));
    orphans.stamp(SETTLED_MS - 1);
    let next = orphans.next(account(&[(DEACTIVATED_ATTRIBUTE, "true")]));
    assert!(matches!(next, Ok(Next::Call(IoCall::Page { .. }))));
}

// The families of every other account go on, also of one that this node cannot read or lacks.
#[test]
fn other_accounts_continue() {
    let family = Family::new([4; 32]);
    let other = UserId::new(Ulid::from_bytes([6; 16]), REALM).to_string();
    let group = Ulid::nil().to_string();
    let off = (DEACTIVATED_ATTRIBUTE, "true");
    let paused = (DEACTIVATED_ATTRIBUTE, STOPPED_BY_INSTALL);
    let service = (SERVICE_GROUP_ATTRIBUTE, group.as_str());
    for answer in [
        account(&[]),
        account(&[off, (MERGED_INTO_ATTRIBUTE, other.as_str())]),
        account(&[paused, service]),
        IoResult::Values(vec![None]),
        IoResult::Values(vec![Some(Value::from(&b"x"[..]))]),
    ] {
        let shown = format!("{answer:?}");
        let mut orphans = account_read(&family);
        let next = orphans.next(answer);
        assert!(
            matches!(next, Ok(Next::Call(IoCall::Page { .. }))),
            "{shown}"
        );
    }
}
