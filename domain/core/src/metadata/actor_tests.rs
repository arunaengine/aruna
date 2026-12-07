//! Tests that metadata actors stay distinct and that a refused actor retires.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

#[test]
fn actors_stay_distinct() {
    let node = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let document = Ulid::from(1);
    let first = MetadataActor::next(None, document, node, Ulid::from(10)).expect("first");
    assert_eq!(first.counter, 1);
    let second = MetadataActor::next(Some(&first), document, node, Ulid::from(11)).expect("next");
    assert_eq!((second.actor, second.counter), (first.actor, 2));
    // A node that lost its record must not reuse the old actor's dots.
    let reset = MetadataActor::next(None, document, node, Ulid::from(12)).expect("reset");
    assert_ne!(reset.actor, first.actor);
    let other = MetadataActor::next(None, Ulid::from(2), node, Ulid::from(10)).expect("other");
    assert_ne!(other.actor, first.actor);
}

#[test]
fn refused_actor_retires() {
    let node = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let document = Ulid::from(1);
    let first = MetadataActor::next(None, document, node, Ulid::from(5)).expect("first");
    let mut second =
        MetadataActor::next(Some(&first), document, node, Ulid::from(6)).expect("second");
    second.reject(first.actor, 2);
    assert!(second.refused(first.actor, 2) && second.refused(first.actor, 3));
    assert!(!second.refused(first.actor, 1));
    let fresh = MetadataActor::next(Some(&second), document, node, Ulid::from(7)).expect("fresh");
    assert_ne!(fresh.actor, first.actor);
    assert_eq!(fresh.counter, 1);
    assert_eq!(fresh.rejected, vec![(first.actor, 2)]);
    let mut clock = VectorClock::default();
    clock.advance(craqle::ActorId::from_bytes(first.actor), 3);
    clock.advance(craqle::ActorId::from_bytes([9; 32]), 4);
    fresh.strip(&mut clock);
    assert_eq!(
        clock.0.get(&craqle::ActorId::from_bytes(first.actor)),
        Some(&1)
    );
    assert_eq!(clock.0.get(&craqle::ActorId::from_bytes([9; 32])), Some(&4));
}
