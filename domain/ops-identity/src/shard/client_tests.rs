//! Tests fetching the header of a co-holder's shard manifest as calls and results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::tests::calls::{node, shard_effect, shard_event};
use ulid::Ulid;

fn realm() -> RealmId {
    RealmId::from_bytes([8; 32])
}

fn placement() -> PlacementRef {
    PlacementRef {
        strategy_id: Ulid::from_bytes([9; 16]),
        shard: 0,
    }
}

fn fetching() -> FetchManifestOperation {
    let mut operation = FetchManifestOperation::new(node(2), realm(), placement());
    assert_eq!(
        shard_effect(operation.first()),
        ShardNetEffect::FetchManifest {
            peer: node(2),
            realm_id: realm(),
            placement: placement(),
        }
    );
    operation
}

fn header(placement: PlacementRef, holder: NodeId) -> ManifestHeader {
    ManifestHeader {
        placement,
        holder,
        digest: [1; 32],
        updated_at_ms: 3,
        entry_count: 4,
        entry_digest: [5; 32],
    }
}

fn answered(header: ManifestHeader) -> Result<Next<ManifestHeader>, ManifestError> {
    let answer = ShardNetEvent::Manifest(Ok(Box::new(header)));
    fetching().next(shard_event(answer))
}

fn refusal(turn: Result<Next<ManifestHeader>, ManifestError>) -> String {
    match turn {
        Err(ManifestError(reason)) => reason,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn header_returned() {
    let fitting = header(placement(), node(2));
    assert_eq!(answered(fitting.clone()), Ok(Next::Done(fitting)));
}

#[test]
fn other_placement_refused() {
    let mut other = placement();
    other.shard = 1;
    let reason = refusal(answered(header(other, node(2))));
    assert!(reason.contains("placement mismatch"), "{reason}");
}

#[test]
fn other_holder_refused() {
    let reason = refusal(answered(header(placement(), node(3))));
    assert!(reason.contains("holder mismatch"), "{reason}");
}

#[test]
fn peer_rejection_kept() {
    let answer = ShardNetEvent::Manifest(Err("foreign realm".to_string()));
    assert_eq!(
        fetching().next(shard_event(answer)),
        Err(ManifestError("foreign realm".to_string()))
    );
}

// A call that timed out, or that answered with no shard event, fails this holder.
#[test]
fn failed_call_refused() {
    let timed_out = "timed out reading shard manifest header".to_string();
    let answer = ShardNetEvent::Manifest(Err(timed_out.clone()));
    let turn = fetching().next(shard_event(answer));
    assert_eq!(turn, Err(ManifestError(timed_out)));
    assert!(fetching().next(IoResult::Done).is_err());
}

#[test]
fn network_required() {
    assert!(
        fetching()
            .next(shard_event(ShardNetEvent::NoNetwork))
            .is_err()
    );
}
