//! Tests that the states of several nodes join into one, also where a node refused an event.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

/// The joined state, which has to be the same whatever the order of `states`.
pub(super) fn joined(states: &[&AdminDocumentState]) -> AdminDocumentState {
    let mut states: Vec<_> = states.iter().map(|state| (*state).clone()).collect();
    let joined = AdminDocumentState::joined(&states).unwrap();
    for _ in 0..states.len() {
        states.rotate_left(1);
        assert_eq!(AdminDocumentState::joined(&states).as_ref(), Some(&joined));
    }
    joined
}

fn with(state: &AdminDocumentState, events: &[&AdminDocumentEvent]) -> AdminDocumentState {
    let mut state = state.clone();
    for event in events {
        state.apply(event).unwrap();
    }
    state
}

// Only its clock shows that a node refused a grant, so that node says nothing about it. A node that
// took the grant in and removed it again speaks for all.
#[test]
fn refused_right_counts() {
    let (role_id, user_id) = (role_id(3), user_id_seed(4));
    let grant = assign_group_user(1, 1, role_id, user_id);
    let granted = with(&group_state(), &[&grant]);
    let mut refused = group_state();
    refused.clock.advance(node(1), 1);
    assert_eq!(joined(&[&refused, &granted]), granted);

    let seen = AdminDocumentClock::default().with_observed(node(1), 1);
    let removal = AdminDocumentOperation::GroupAssignmentRemoved { role_id, user_id };
    let removal = group_event(2, node(2), 1, seen, removal);
    let removed = with(&granted, &[&removal]);
    assert_eq!(joined(&[&granted, &removed, &refused]), removed);
}

// What was given side by side on two nodes stands side by side in the joined state.
#[test]
fn unseen_values_contradict() {
    let (one, other) = (set_name(1, 1, "one"), set_name(2, 2, "other"));
    let states = [&one, &other].map(|event| with(&user_state(), &[event]));
    let all = with(&user_state(), &[&one, &other]);
    assert!(all.conflicts.contains_key(USER_NAME_PATH));
    assert_eq!(joined(&[&states[0], &states[1]]), all);
}

// A revoked token stays revoked until the last of its ends, whichever node knows it.
#[test]
fn longest_revocation_stays() {
    let revoke = |seed: u8, token: &str, expires_at| {
        let op = AdminDocumentOperation::ConfigTokenRevoked {
            token_hash: crate::auth::bearer_token_hash(token),
            expires_at,
            token_owner: user_id(),
        };
        realm_config_event(seed, node(seed), 1, AdminDocumentClock::default(), op)
    };
    let events = [
        revoke(1, "a", 3_000),
        revoke(2, "a", 2_000),
        revoke(3, "b", 4_000),
    ];
    let states = events
        .each_ref()
        .map(|event| with(&realm_config_state(), &[event]));
    let all = with(&realm_config_state(), &events.each_ref());
    assert_eq!(all.materialized_revoked_tokens().len(), 2);
    assert_eq!(joined(&states.each_ref()), all);
}

// Of two reports of one node only the first counts, also if a node has only the second.
#[test]
fn first_report_counts() {
    let report = |seed: u8, number, frontier| {
        let op = AdminDocumentOperation::TransitionBarrierReported {
            transition_id: Ulid::from_bytes([9; 16]),
            bucket: 0,
            reported_by: node(3),
            frontier: vec![frontier],
        };
        realm_config_event(seed, node(3), number, AdminDocumentClock::default(), op)
    };
    let (first, second) = (report(1, 1, 1), report(2, 2, 2));
    let states = [&first, &second].map(|event| with(&realm_config_state(), &[event]));
    let all = with(&realm_config_state(), &[&first, &second]);
    assert_eq!(joined(&[&states[1], &states[0]]), all);
}

#[test]
fn other_documents_refused() {
    let states = [group_state(), user_state()];
    assert_eq!(AdminDocumentState::joined(&states), None);
    assert_eq!(AdminDocumentState::joined(&[]), None);
}
