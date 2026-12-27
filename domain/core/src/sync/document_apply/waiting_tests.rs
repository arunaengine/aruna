//! Tests which events wait, what a refusal leaves behind and what makes a waiting event ready.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::fixtures::{
    check_plan, config_target, config_topic, identity, node, realm, single_event, wrapped,
};
use super::super::plan_tests::{Stored, run};
use super::*;
use crate::admin_documents::KnownClocks;
use crate::config_authority::AdminEventValidation;
use crate::keyspaces::SYNC_QUARANTINE_KEYSPACE;
use crate::structs::placement::record::PlacementRef;

fn clock(number: u64) -> AdminDocumentClock {
    AdminDocumentClock::default().with_observed(node(), number)
}

fn config() -> AdminDocumentTarget {
    AdminDocumentTarget::RealmConfig { realm_id: realm() }
}

fn rights() -> AdminDocumentTarget {
    AdminDocumentTarget::Realm { realm_id: realm() }
}

/// The states of `documents`, each with its clock.
fn stored(documents: &[(AdminDocumentTarget, AdminDocumentClock)]) -> Stored {
    let state = |(target, clock): &(AdminDocumentTarget, AdminDocumentClock)| {
        let mut state = AdminDocumentState::new(target.clone());
        state.clock = clock.clone();
        let (space, key, value) = reducer_state_entry(&state).unwrap();
        ((space, key), value)
    };
    documents.iter().map(state).collect()
}

fn keep(rows: &mut Stored, event: &AdminDocumentEvent) {
    let waiting = WaitingEvent {
        identity: identity(),
        event: wrapped(event.clone()),
        since_ms: 0,
    };
    let event = event.clone();
    let ran = run(WaitPlan { event, waiting }, rows);
    ran.output.unwrap();
    for (space, key, value) in ran.writes {
        rows.insert((space, key), value);
    }
}

fn ready(rows: &Stored) -> Vec<DocumentEvent> {
    let mut ready = Vec::new();
    let mut after = None;
    loop {
        let plan = FindReadyPlan {
            realm_id: realm(),
            after,
        };
        let found = run(plan, rows).output.unwrap();
        let events = found.topics.into_values().flatten();
        ready.extend(events.map(|event| event.event));
        after = found.after;
        if after.is_none() {
            return ready;
        }
    }
}

// An event waits until the last event it names of any document is here, also of its own document.
#[test]
fn ready_needs_all() {
    let mut event = single_event(3);
    event.observed = clock(2);
    event.known_clocks = Some(KnownClocks {
        nodes: clock(4),
        rights: clock(6),
        group: None,
    });
    let states = |own: u64, rights_number: u64| {
        let states = [(config(), clock(own)), (rights(), clock(rights_number))];
        let mut rows = stored(&states);
        keep(&mut rows, &event);
        rows
    };
    // The config is the document of this event and names its nodes, so it must reach the later one.
    assert!(ready(&states(3, 6)).is_empty());
    assert!(ready(&states(4, 5)).is_empty());
    assert_eq!(ready(&states(4, 6)), [wrapped(event.clone())]);
    let mut none = Stored::new();
    keep(&mut none, &event);
    assert!(ready(&none).is_empty());
}

// The search reads page after page, and an event that is not ready hides none behind it.
#[test]
fn search_reads_all() {
    let mut rows = stored(&[(config(), clock(1))]);
    for number in 1..=(PAGE as u64 * 2 + 1) {
        let mut event = single_event(number);
        event.observed = clock(if number % 2 == 0 { 1 } else { 9_000 });
        keep(&mut rows, &event);
    }
    assert_eq!(ready(&rows).len(), PAGE);
}

// A state that cannot be read keeps back what names it, and the release of all others goes on.
#[test]
fn unreadable_state_waits() {
    let mut rows = stored(&[(config(), clock(1))]);
    let broken = (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&rights()));
    rows.insert(broken, vec![0xff].into());
    let mut behind = single_event(3);
    behind.known_clocks = Some(KnownClocks {
        rights: clock(1),
        ..KnownClocks::default()
    });
    keep(&mut rows, &behind);
    keep(&mut rows, &single_event(4));
    assert_eq!(ready(&rows), [wrapped(single_event(4))]);
}

// One search finds a whole line of events of which each names the one before.
#[test]
fn line_ready_together() {
    let mut rows = stored(&[(config(), clock(1))]);
    for number in 2..=9 {
        let mut event = single_event(number);
        event.observed = clock(number - 1);
        keep(&mut rows, &event);
    }
    assert_eq!(ready(&rows).len(), 8);
}

// A repeated pass keeps the time an event began to wait, and two events of one number both wait.
#[test]
fn rows_keep_time() {
    let mut rows = Stored::new();
    let mut other = single_event(1);
    other.event_id = ulid::Ulid::from_parts(9, 9);
    for event in [&single_event(1), &other, &single_event(1)] {
        keep(&mut rows, event);
    }
    assert_eq!(rows.len(), 2);
    for value in rows.values_mut() {
        let mut row = WaitingEvent::from_bytes(value).unwrap();
        assert!(row.since_ms > 0);
        row.since_ms = 1;
        *value = row.to_bytes().unwrap().into();
    }
    keep(&mut rows, &other);
    let times = rows
        .values()
        .map(|value| WaitingEvent::from_bytes(value).unwrap().since_ms);
    assert!(times.eq([1, 1]));
}

// A refused event moves the clock, also of a document this node has not seen, so what names it goes
// on. Of an event that waited the evidence and the end of its row come in the same change.
#[test]
fn refusal_moves_clock() {
    let refused = |rows: &Stored, evidence: bool| {
        let event = single_event(5);
        let rejection = SyncRejection::new(identity(), wrapped(event.clone()), "no");
        let plan = RefusedPlan {
            events: vec![event],
            evidence: evidence.then_some(rejection).into_iter().collect(),
        };
        run(plan, rows)
    };
    for rows in [Stored::new(), stored(&[(config(), clock(2))])] {
        let ran = refused(&rows, false);
        assert_eq!(ran.output, Ok(true));
        let state = AdminDocumentState {
            clock: clock(5),
            ..AdminDocumentState::new(config())
        };
        assert_eq!(ran.writes, [reducer_state_entry(&state).unwrap()]);
        assert!(ran.deletes.is_empty());
    }
    let seen = refused(&stored(&[(config(), clock(7))]), false);
    assert!(seen.writes.is_empty(), "the clock never goes back");

    let ran = refused(&Stored::new(), true);
    let row = (ADMIN_WAITING_KEYSPACE, waiting_key(&single_event(5)));
    assert_eq!(ran.deletes, [row]);
    let evidence = |(space, ..): &(&str, _, _)| *space == SYNC_QUARANTINE_KEYSPACE;
    assert!(ran.writes.iter().any(evidence));
}

// Only an event signed by its origin can wait, and what applies together with it counts as here.
#[test]
fn check_answers_waiting() {
    let secret = iroh::SecretKey::from_bytes(&[2; 32]);
    let mut event = single_event(3);
    event.observed = clock(2);
    let verdict = |ahead: u64, signed: bool, rows: &Stored| {
        let mut check = check_plan(event.clone());
        assert_eq!(
            (check.topic_id, &check.target),
            (config_topic(), &config_target())
        );
        if signed {
            check.signature = secret.sign(&event.signing_bytes(&PlacementRef::NIL).unwrap());
        }
        check.ahead = clock(ahead);
        run(check, rows).output.unwrap().0
    };
    let rows = |number| stored(&[(config(), clock(number))]);
    assert_eq!(verdict(0, true, &rows(1)), AdminEventValidation::Waiting);
    assert!(matches!(
        verdict(0, false, &rows(1)),
        AdminEventValidation::Invalid(_)
    ));
    assert_ne!(verdict(0, true, &rows(2)), AdminEventValidation::Waiting);
    assert_ne!(verdict(2, true, &rows(1)), AdminEventValidation::Waiting);
    // A malformed event is refused only then too, with all it names here as for the search. The clock
    // would pass the missing ones otherwise.
    event.known_clocks = Some(KnownClocks {
        rights: clock(6),
        ..KnownClocks::default()
    });
    let verdict = |own: u64, rights_number: u64| {
        let rows = stored(&[(config(), clock(own)), (rights(), clock(rights_number))]);
        let mut check = check_plan(event.clone());
        check.signature = secret.sign(&event.signing_bytes(&PlacementRef::NIL).unwrap());
        run(check, &rows).output.unwrap().0
    };
    assert_eq!(verdict(1, 6), AdminEventValidation::Waiting);
    assert_eq!(verdict(2, 5), AdminEventValidation::Waiting);
    assert!(matches!(verdict(2, 6), AdminEventValidation::Rejected(_)));
}
