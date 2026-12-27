//! Tests global version resolution: probe targets and the bounded content page.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{probe_targets, range_holders};
use crate::distribution::test_record::{member, replicated, secret};
use aruna_core::structs::storage::distribution::snapshot::{DistributionSnapshot, RangeFill};
use aruna_core::structs::storage::distribution::{DataStrategy, MemberState, MetadataCoverage};
use aruna_runner::driver::drive;
use ulid::Ulid;

/// The two shards split at "m", each replicated on the other member, every member ready.
fn ready_set() -> DistributionSnapshot {
    let (mut snapshot, _) = replicated(true, 1);
    for member in &mut snapshot.config.members {
        member.state = MemberState::Ready;
    }
    snapshot
}

#[test]
fn holders_are_copies() {
    let mut snapshot = ready_set();
    // Member 1 coordinates "a", member 2 keeps a copy of it.
    assert_eq!(
        range_holders(&snapshot, "a"),
        vec![secret(1).public(), secret(2).public()]
    );
    // A replica that keeps copies on use may serve one, after the coordinator.
    snapshot.config.members[1].strategy = DataStrategy::CacheOnUse;
    assert_eq!(
        range_holders(&snapshot, "a"),
        vec![secret(1).public(), secret(2).public()]
    );
    // A streaming replica keeps no bytes to serve from.
    snapshot.config.members[1].strategy = DataStrategy::Stream;
    assert_eq!(range_holders(&snapshot, "a"), vec![secret(1).public()]);
    // A member that is not ready serves nothing.
    snapshot.config.members[0].state = MemberState::CatchingUp;
    assert!(range_holders(&snapshot, "a").is_empty());
}

#[test]
fn probes_full_member() {
    let mut snapshot = ready_set();
    // Assigned coverage: the holders of each range are asked, never this node.
    assert_eq!(
        probe_targets(&snapshot, secret(1).public()),
        vec![vec![secret(2).public()]]
    );
    // Each range's coordinator first, then its replica answers when the coordinator is down.
    assert_eq!(
        probe_targets(&snapshot, secret(3).public()),
        vec![
            vec![secret(1).public(), secret(2).public()],
            vec![secret(2).public(), secret(1).public()],
        ]
    );
    // A catching-up member proves nothing, so it is never asked.
    snapshot.config.members[1].state = MemberState::CatchingUp;
    assert_eq!(
        probe_targets(&snapshot, secret(3).public()),
        vec![vec![secret(1).public()]]
    );
    snapshot.config.members[1].state = MemberState::Ready;
    // One ready member with all coverage covers the whole set.
    let full = snapshot
        .config
        .members
        .iter_mut()
        .find(|candidate| candidate.member_id == member(2))
        .unwrap();
    full.coverage = MetadataCoverage::All;
    assert_eq!(
        probe_targets(&snapshot, secret(3).public()),
        vec![vec![secret(2).public()]]
    );
    // While one of its copies still fills, the holders of each range are asked instead.
    snapshot.lifecycle.fills.push(RangeFill {
        fill_id: Ulid::from_bytes([40; 16]),
        range_id: snapshot.config.ranges[0].range_id,
        member_id: member(2),
        admitted: false,
    });
    assert_eq!(
        probe_targets(&snapshot, secret(3).public()),
        vec![
            vec![secret(1).public()],
            vec![secret(2).public(), secret(1).public()],
        ]
    );
}

// An index row that does not decode fails with the decoding error.
#[test]
fn keeps_decoding_error() {
    use super::{ResolveError, indexed_key};
    use aruna_core::calls::IoResult;
    use aruna_core::operation::Operation;
    use aruna_core::types::Value;

    let mut read = indexed_key(Ulid::from_bytes([9; 16]), Ulid::from_bytes([5; 16]));
    read.first().unwrap();
    let broken = IoResult::Values(vec![Some(Value::from(vec![0xff_u8]))]);
    assert!(matches!(
        read.next(broken),
        Err(ResolveError::Conversion(_))
    ));
}

#[tokio::test]
async fn content_page_bounded() {
    use super::content_versions;
    use crate::distribution::test_store::{apply, context, install, open, range, write};
    use ulid::Ulid;

    let (_dir, handle) = open();
    let set = Ulid::from_bytes([9; 16]);
    install(&handle, set, &[range(1, "", None)]).await;
    assert!(apply(&handle, write(set, "a", 3, 10)).await.unwrap());
    let context = context(&handle);
    let found = drive(content_versions(set, &[3; 32], 4), &context)
        .await
        .unwrap();
    assert_eq!(
        found,
        (vec![(Ulid::from_bytes([3; 16]), "a".to_string())], false)
    );
    let cut = drive(content_versions(set, &[3; 32], 0), &context)
        .await
        .unwrap();
    assert_eq!(cut, (Vec::new(), true), "a cut page says more exist");
    let other = drive(content_versions(set, &[4; 32], 4), &context)
        .await
        .unwrap();
    assert_eq!(other, (Vec::new(), false));
}

// A lookup near a version asks no member once this node's index names that version.
#[test]
fn near_version_stops() {
    use super::{ContentPage, ContentStep, ResolveError, resolve_content};
    use crate::distribution::test_record::record;
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::structs::identity::realm::RealmId;
    use ulid::Ulid;
    // Member 1 holds the lower shard only, so the other one is asked for the rest.
    let (mut set, _) = record(true);
    for member in &mut set.config.members {
        member.state = MemberState::Ready;
    }
    let version = Ulid::from_bytes([5; 16]);
    let ids = Some((secret(1).public(), RealmId::from_bytes([1; 32])));
    let indexed = |near| {
        let within = std::time::Duration::from_secs(5);
        let mut lookup = resolve_content(ids, [7; 32], within).near(near);
        lookup.first().unwrap();
        lookup.step = ContentStep::Index;
        lookup.current = Some(set.clone());
        let page: Result<ContentPage, ResolveError> = Ok((vec![(version, "a".into())], false));
        lookup.next(IoResult::Child(ChildOutcome::new(page)))
    };
    let Ok(Next::Done(found)) = indexed(Some(version)) else {
        panic!("the version is found");
    };
    assert_eq!(found.versions[0].version_id, version);
    for near in [None, Some(Ulid::from_bytes([6; 16]))] {
        assert!(matches!(indexed(near), Ok(Next::Call(IoCall::Child(_)))));
    }
}

#[test]
fn spent_deadline_stops() {
    // Members are asked only while the runner clock is before the deadline.
    use super::{AskSetOperation, SetAnswer};
    use aruna_core::bucket_read::GetBucketError;
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::storage::blob::BucketInfo;
    let ask = |now_ms| {
        let ids = Some((secret(3).public(), RealmId::from_bytes([1; 32])));
        let version_id = ulid::Ulid::from_bytes([5; 16]);
        let mut ask = AskSetOperation::new(ids, ready_set(), version_id, (0, Some(10)));
        ask.stamp(now_ms);
        ask.first().unwrap();
        let missing = Err::<BucketInfo, _>(GetBucketError::NotFound);
        ask.next(IoResult::Child(ChildOutcome::new(missing)))
    };
    assert!(matches!(ask(9), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(ask(10), Ok(Next::Done((SetAnswer::Unknown, 0))));
}

// The miss of a member that may be behind proves nothing: each range's coordinator is asked.
#[test]
fn copy_miss_rechecked() {
    use super::{AskSetOperation, MemberAnswer, SetAnswer, VersionKeyError};
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;

    // Member 2 keeps the records of both ranges and coordinates the upper one.
    let mut snapshot = ready_set();
    snapshot.config.members[1].coverage = MetadataCoverage::All;
    let ids = Some((
        secret(3).public(),
        crate::distribution::test_record::realm(),
    ));
    let answered = |lower: Result<MemberAnswer, VersionKeyError>| {
        let mut ask = AskSetOperation::new(ids, snapshot.clone(), member(5), (0, None));
        ask.probe_members(false).unwrap();
        let miss = Ok::<_, VersionKeyError>(MemberAnswer::Key(None));
        let lower_asked = ask.next(IoResult::Child(ChildOutcome::new(miss)));
        assert!(matches!(lower_asked, Ok(Next::Call(IoCall::Child(_)))));
        ask.next(IoResult::Child(ChildOutcome::new(lower)))
    };
    let absent = answered(Ok(MemberAnswer::Key(None)));
    assert_eq!(absent, Ok(Next::Done((SetAnswer::Absent, 2))));
    let silent = answered(Err(VersionKeyError::Unexpected));
    assert_eq!(silent, Ok(Next::Done((SetAnswer::Unknown, 2))));
}

// While a range moves, its next coordinator may hold the version already, so this node's own miss
// as its former coordinator proves nothing.
#[test]
fn moving_range_unproven() {
    use super::{AskSetOperation, MemberAnswer, SetAnswer, VersionKeyError};
    use aruna_core::calls::{ChildOutcome, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::structs::storage::distribution::request::TransferRole;
    use aruna_core::structs::storage::distribution::snapshot::OpenTransfer;

    let mut snapshot = ready_set();
    let answered = |snapshot: &DistributionSnapshot| {
        let ids = Some((
            secret(1).public(),
            crate::distribution::test_record::realm(),
        ));
        let mut ask = AskSetOperation::new(ids, snapshot.clone(), member(5), (0, None));
        ask.probe_members(true).unwrap();
        let miss = Ok::<_, VersionKeyError>(MemberAnswer::Key(None));
        ask.next(IoResult::Child(ChildOutcome::new(miss)))
    };
    let absent = answered(&snapshot);
    assert_eq!(absent, Ok(Next::Done((SetAnswer::Absent, 1))));
    snapshot.lifecycle.transfers.push(OpenTransfer {
        transfer_id: member(8),
        range_id: snapshot.config.ranges[0].range_id,
        from: member(1),
        to: member(2),
        epoch: 9,
        role: TransferRole::Replica,
        fenced: None,
        completed: None,
    });
    let moving = answered(&snapshot);
    assert_eq!(moving, Ok(Next::Done((SetAnswer::Unknown, 1))));
}

// A copy that is still filling answers for no file and serves none.
#[test]
fn filling_copy_excluded() {
    use aruna_core::structs::storage::distribution::snapshot::RangeFill;

    let mut snapshot = ready_set();
    snapshot.lifecycle.fills.push(RangeFill {
        fill_id: member(9),
        range_id: snapshot.config.ranges[0].range_id,
        member_id: member(2),
        admitted: false,
    });
    assert!(!super::holds_every_range(&snapshot, secret(2).public()));
    assert_eq!(range_holders(&snapshot, "a"), vec![secret(1).public()]);
}
