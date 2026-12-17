//! Tests forwarded configuration requests: retry identity, publisher errors and token refusal.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::distribution::presets::replica_layout;
use aruna_core::structs::storage::distribution::request::{DistributionRequest, next_snapshot};
use aruna_core::structs::storage::distribution::statement::SetRoot;
use aruna_core::structs::storage::distribution::validate::DistributionError;
use aruna_core::structs::storage::distribution::{DistributionConfig, DistributionSettings};
use aruna_core::user::id::UserId;

use super::*;
use aruna_runner::driver::drive;

fn secret(seed: u8) -> iroh::SecretKey {
    iroh::SecretKey::from_bytes(&[seed; 32])
}

fn snapshot() -> DistributionSnapshot {
    let root = SetRoot {
        publisher: secret(1).public(),
        owner_group: Ulid::from_bytes([90; 16]),
        nonce: [7; 16],
    };
    let nodes = [
        (Ulid::from_bytes([1; 16]), secret(1).public()),
        (Ulid::from_bytes([2; 16]), secret(2).public()),
    ];
    let layout = replica_layout(root.set_id(), &nodes).unwrap();
    let create = DistributionRequest::Create {
        root: root.clone(),
        config: DistributionConfig {
            bucket: "spire".to_string(),
            owner_group: root.owner_group,
            node_set: None,
            members: layout.members,
            ranges: layout.ranges,
            settings: DistributionSettings::default(),
        },
    };
    next_snapshot(RealmId::from_bytes([9; 32]), None, &create).unwrap()
}

fn bucket(set_id: Ulid, member_id: Ulid, incarnation: u128) -> BucketInfo {
    BucketInfo {
        group_id: Ulid::from_bytes([90; 16]),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::nil(RealmId::from_bytes([9; 32])),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: Some(DistributionBinding {
            set_id,
            member_id,
            incarnation,
            revision: Default::default(),
        }),
    }
}

#[test]
fn retries_bind_identity() {
    let snapshot = snapshot();
    let mut member = snapshot.config.members[1].clone();
    let set_id = snapshot.set_id();
    let own = bucket(set_id, member.member_id, 5);
    assert!(same_member(&own, &snapshot, &member, "spire").is_ok());
    let other_set = bucket(Ulid::from_bytes([3; 16]), member.member_id, 5);
    assert!(same_member(&other_set, &snapshot, &member, "spire").is_err());
    let other_member = bucket(set_id, Ulid::from_bytes([1; 16]), 5);
    assert!(same_member(&other_member, &snapshot, &member, "spire").is_err());
    let mut ordinary = own.clone();
    ordinary.distribution = None;
    assert!(same_member(&ordinary, &snapshot, &member, "spire").is_err());
    let mut foreign_group = own.clone();
    foreign_group.group_id = Ulid::from_bytes([4; 16]);
    assert!(same_member(&foreign_group, &snapshot, &member, "spire").is_err());
    // Once admitted, only the admitted incarnation passes; a recreated bucket does not.
    member.incarnation = Some(5);
    assert!(same_member(&own, &snapshot, &member, "spire").is_ok());
    member.incarnation = Some(6);
    assert!(same_member(&own, &snapshot, &member, "spire").is_err());
}

#[test]
fn publisher_errors_map() {
    assert_eq!(
        PublishRefusal::from(PublishError::Unauthorized),
        PublishRefusal::Forbidden
    );
    let replayed = DistributionError::Replayed(Ulid::nil());
    assert_eq!(
        PublishRefusal::from(PublishError::Distribution(replayed)),
        PublishRefusal::Replayed
    );
    assert!(matches!(
        PublishRefusal::from(PublishError::Storage(StorageError::TransactionConflict)),
        PublishRefusal::Unavailable(_)
    ));
    assert!(matches!(
        PublishRefusal::from(PublishError::NotPublisher),
        PublishRefusal::Rejected(_)
    ));
}

#[test]
fn internal_tokens_refused() {
    let realm = RealmId::from_bytes([9; 32]);
    let internal = AuthToken::internal(AuthContext {
        user_id: UserId::nil(realm),
        realm_id: realm,
        path_restrictions: None,
        session: None,
    });
    assert!(!bearer_only(&internal));
    assert!(bearer_only(&AuthToken::bearer("token").unwrap()));
}

// A copy the member's node cannot take back yet is refused with the range the retry waits for.
#[test]
fn reclaiming_names_range() {
    let realm_id = RealmId::from_bytes([9; 32]);
    let signed = SignedSnapshot::sign(snapshot(), realm_id, &secret(1)).unwrap();
    let auth = AuthContext::anonymous(realm_id);
    let member_id = Ulid::from_bytes([2; 16]);
    let mut admit = AdmitMemberOperation::new((None, None), auth, signed, member_id, Vec::new());
    let range_id = Ulid::from_bytes([7; 16]);
    let marked = admit.admitted(Err(AdmitError::Reclaiming(range_id)));
    let Ok(Next::Call(IoCall::Write(rows))) = marked else {
        panic!("expected the set's lifecycle marker");
    };
    assert_eq!(
        rows[0].0, DISTRIBUTION_LIFECYCLE_KEYSPACE,
        "this node retries by itself"
    );
    let refused = admit.next(IoResult::Done);
    let Err(SyncRefusal::Invalid(reason)) = refused else {
        panic!("expected a refusal with its reason");
    };
    assert!(reason.contains(&range_id.to_string()), "{reason}");
}

// A member's node learns the sizes of the ranges this node coordinates; another node learns
// nothing.
#[test]
fn serves_range_sizes() {
    use aruna_core::calls::ChildOutcome;
    let realm_id = RealmId::from_bytes([9; 32]);
    let record = snapshot();
    let range_id = record.config.ranges[0].range_id;
    let view = DistributionView {
        head: SignedSnapshot::sign(record.clone(), realm_id, &secret(1)).unwrap(),
        conflict: None,
    };
    let viewed = || IoResult::Child(ChildOutcome::new(Ok::<_, StatusError>(Some(view.clone()))));
    let local = Some(secret(1).public());
    let ask = |peer: u8| {
        ServeSizesOperation::new(
            local,
            secret(peer).public(),
            record.set_id(),
            vec![range_id],
        )
    };
    let mut member = ask(2);
    assert!(matches!(member.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert!(matches!(
        member.next(viewed()),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let counters = RangeCounters {
        versions: 3,
        delete_markers: 1,
        logical_bytes: 40,
        ..RangeCounters::default()
    };
    let counted = IoResult::Child(ChildOutcome::new(Ok::<_, PurgeError>(Some(counters))));
    let size = RangeSize {
        range_id,
        bytes: 40,
        objects: 4,
    };
    let sizes = MetadataTransportMessage::RangeSizes {
        result: Ok(vec![size]),
    };
    assert_eq!(member.next(counted), Ok(Next::Done(sizes)));
    let mut stranger = ask(3);
    stranger.first().unwrap();
    let refused = MetadataTransportMessage::RangeSizes {
        result: Err(SyncRefusal::Unauthorized),
    };
    assert_eq!(stranger.next(viewed()), Ok(Next::Done(refused)));
}

// A refused member's bucket goes, but only while it is still that member's bucket.
#[tokio::test]
async fn removes_refused_member() {
    let (_directory, context) = aruna_runner::testing::temp_context();
    let (set_id, member_id) = (Ulid::from_bytes([3; 16]), Ulid::from_bytes([4; 16]));
    let create = CreateBucketOperation::new("spire".to_string(), bucket(set_id, member_id, 0));
    drive(create.mapped(), &context).await.unwrap();

    let other = RemoveMemberOperation::new("spire", set_id, Ulid::from_bytes([5; 16]));
    drive(other, &context).await.unwrap();
    let kept = drive(GetBucketOperation::new("spire".to_string()), &context).await;
    assert!(kept.is_ok(), "another member's bucket stays");

    let own = RemoveMemberOperation::new("spire", set_id, member_id);
    drive(own, &context).await.unwrap();
    let gone = drive(GetBucketOperation::new("spire".to_string()), &context).await;
    assert!(gone.is_err(), "the refused member's bucket is deleted");
}
