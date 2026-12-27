//! Finds export candidates through the lookup calls and answers.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::tests::{plain_entity, selected_scope, source_scope, stored_candidate};
use super::*;
use crate::jobs::import::job_call;
use crate::jobs::repository::test_support::child;
use aruna_core::archive_path::StorageKey;
use aruna_core::structs::storage::encryption::BucketKeyRef;
use aruna_core::structs::storage::format::{PithosLayout, StoredFormat};

fn stops(cancelled: bool, shutdown: bool) -> IoResult {
    let stops = JobStops {
        cancelled,
        shutdown,
    };
    let event = aruna_core::jobs::JobEvent::Stops(stops);
    IoResult::Event(Box::new(aruna_core::events::Event::Job(event)))
}

fn lookup(aliases: AliasState) -> HashCandidatesOperation {
    HashCandidatesOperation::new(source_scope(), [1; 32], None, Vec::new(), aliases)
}

fn resolved_state() -> AliasState {
    let mut state = AliasState::default();
    state
        .resolved
        .insert([1; 32], (vec![stored_candidate()], true));
    state
}

// A cancel wins over a shutdown, and no stop is no failure.
#[test]
fn stops_become_failures() {
    let stop = |cancelled, shutdown| {
        stop_failure(JobStops {
            cancelled,
            shutdown,
        })
    };
    assert_eq!(stop(true, true), Some(ExportFailure::Cancelled));
    assert_eq!(stop(false, true), Some(ExportFailure::Interrupted));
    assert_eq!(stop(false, false), None);
}

// Only groups without a loaded policy are asked for.
#[test]
fn policies_load_once() {
    let mut entity = plain_entity("a");
    entity.candidates = vec![stored_candidate()];
    let state = AliasState::default();
    assert_eq!(state.candidate_groups(&[entity]).len(), 1);
    assert!(state.candidate_groups(&[]).is_empty());
}

// An unknown hash starts at its path index and goes on after a full page.
#[test]
fn unknown_reads_paths() {
    let mut lookup = lookup(AliasState::default());
    let page = |after| {
        Ok(Next::Call(IoCall::Page {
            space: PATHS_INDEX_KEYSPACE,
            prefix: HashIndex::hash_prefix(&[1; 32]).unwrap().into(),
            after,
            limit: MAX_HASH_ALIASES,
        }))
    };
    assert_eq!(lookup.first(), page(None));
    let next = Some(Key::from(vec![1]));
    let rows = Vec::new();
    assert_eq!(
        lookup.next(IoResult::Page {
            rows,
            next: next.clone()
        }),
        page(next)
    );
    assert_eq!(lookup.step, HashStep::Paths);
}

// Enough copies end the lookup, also when the content has more places.
#[test]
fn enough_copies_stop() {
    let mut lookup = lookup(AliasState::default());
    lookup.resolved = vec![stored_candidate(); MAX_LOCAL_CANDIDATES];
    lookup.after = Some(Key::from(vec![1]));
    lookup.next_alias().unwrap();
    assert_eq!(lookup.step, HashStep::Holders);
}

/// A local copy whose stored bytes need a bucket key.
fn keyed_candidate() -> ExportCandidate {
    let mut keyed = stored_candidate();
    let CandidateSource::Local { location, .. } = &mut keyed.source else {
        panic!("a stored candidate is local");
    };
    let layout = PithosLayout {
        stored_size: 9,
        metadata_digest: [3; 32],
        storage_generation: 1,
    };
    let key = BucketKeyRef::new(Ulid::from_bytes([1; 16]), 1);
    location.format = StoredFormat::pithos(layout, key);
    keyed
}

// The bucket of a plain copy may ask for a key by now, so a keyed copy that the caller may read
// stays among those whose consent is checked.
#[test]
fn consent_sees_keyed() {
    let (scope, state) = (selected_scope(), AliasState::default());
    let mut lookup = HashCandidatesOperation::new(scope, [1; 32], None, Vec::new(), state);
    let versions = (0..=MAX_LOCAL_CANDIDATES as u8).map(|id| Some(Ulid::from_bytes([id; 16])));
    let mut copies: Vec<_> = (versions.map(|resolved_version| ExportCandidate {
        resolved_version,
        ..stored_candidate()
    }))
    .collect();
    copies[0].source = keyed_candidate().source;
    lookup.resolved = copies;
    let Ok(Next::Done(found)) = lookup.next_alias() else {
        panic!("an export into another realm asks no holders");
    };
    let keyed = found.candidates.iter().filter(|copy| !is_plain(copy));
    assert_eq!(keyed.count(), 1);
}

// Copies that need a bucket key never hide a plain one behind them, which is tried first.
#[test]
fn keyed_copies_yield() {
    let mut lookup = lookup(AliasState::default());
    lookup.resolved = vec![keyed_candidate(); MAX_LOCAL_CANDIDATES];
    lookup.after = Some(Key::from(vec![1]));
    lookup.next_alias().unwrap();
    assert_eq!(lookup.step, HashStep::Paths);
    lookup.step = HashStep::Alias;
    let plain = ResolveResult::Candidate(stored_candidate());
    lookup
        .next(child::<ResolveResult, ResolveError>(Ok(plain)))
        .unwrap();
    assert_eq!(lookup.candidates[0], stored_candidate());
}

// A known hash reuses its aliases and then asks for holders.
#[test]
fn known_asks_holders() {
    let mut lookup = lookup(resolved_state());
    assert!(matches!(lookup.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(lookup.step, HashStep::Holders);
    assert!(lookup.denied);
    assert_eq!(lookup.candidates, vec![stored_candidate()]);
}

// Failed holder discovery is reported, and it does not fail the export.
#[test]
fn holder_failure_unavailable() {
    let mut lookup = lookup(resolved_state());
    lookup.first().unwrap();
    let failed = child(Err::<Vec<NodeId>, _>(GetHoldersError::Aborted));
    let Ok(Next::Done(found)) = lookup.next(failed) else {
        panic!("expected the finished lookup");
    };
    assert!(found.unavailable);
}

// Rules of a group this node cannot read grant nothing.
#[test]
fn unknown_group_empty() {
    let group_id = Ulid::from_parts(9, 9);
    let mut lookup = lookup(AliasState::default());
    lookup.step = HashStep::Rules(group_id);
    let missing = child(Err::<PermissionRules, _>(AuthorizationError::GroupNotFound));
    lookup.next(missing).unwrap();
    assert_eq!(
        lookup.aliases.rules.get(&group_id),
        Some(&PermissionRules::default())
    );
}

// A resolve checks the job's stops before each entity and counts each one.
#[test]
fn resolve_walks_entities() {
    let entity = plain_entity("a");
    let mut resolve =
        ResolveEntriesOperation::new(source_scope(), vec![entity.clone()], AliasState::default());
    assert_eq!(resolve.first(), Ok(Next::Call(job_call(JobEffect::Stops))));
    assert!(matches!(
        resolve.next(stops(false, false)),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let end: EntityEnd = (entity.clone(), AliasState::default());
    let report = JobEffect::Report(JobReport {
        current: None,
        total: None,
        advance: 1,
        checkpoint: false,
    });
    assert_eq!(
        resolve.next(child(Ok::<_, ExportFailure>(end))),
        Ok(Next::Call(job_call(report)))
    );
}

// A cancelled job resolves nothing further.
#[test]
fn resolve_stops_cancelled() {
    let mut resolve = ResolveEntriesOperation::new(
        source_scope(),
        vec![plain_entity("a")],
        AliasState::default(),
    );
    resolve.first().unwrap();
    assert_eq!(
        resolve.next(stops(true, false)),
        Err(ExportFailure::Cancelled)
    );
}

// An entity without any way to find its bytes is reported as missing.
#[test]
fn sourceless_entity_missing() {
    let mut resolve =
        ResolveEntityOperation::new(source_scope(), plain_entity("a"), AliasState::default());
    let Ok(Next::Done((entity, _))) = resolve.first() else {
        panic!("expected the resolved entity");
    };
    assert_eq!(entity.omission, Some(ReasonCode::Missing));
}

// An entity that is already left out needs no lookup.
#[test]
fn omitted_entity_skipped() {
    let mut entity = plain_entity("a");
    entity.omission = Some(ReasonCode::External);
    let mut resolve =
        ResolveEntityOperation::new(source_scope(), entity.clone(), AliasState::default());
    assert_eq!(
        resolve.first(),
        Ok(Next::Done((entity, AliasState::default())))
    );
}

fn named_entity() -> ExportEntity {
    let mut entity = plain_entity("s3://lab/a.txt");
    entity.storage_key = Some(StorageKey {
        bucket: "lab".into(),
        key: "a.txt".into(),
    });
    entity
}

fn read_answer(found: ResolveResult) -> IoResult {
    child::<ResolveResult, ResolveError>(Ok(found))
}

// A caller without READ learns nothing about a named key: it is never looked up.
#[test]
fn unreadable_key_denied() {
    let aliases = AliasState::default();
    let mut resolve = ResolveEntityOperation::new(source_scope(), named_entity(), aliases);
    resolve.first().unwrap();
    let Ok(Next::Done((entity, _))) = resolve.next(read_answer(ResolveResult::Denied)) else {
        panic!("expected the entity without a lookup of its key");
    };
    assert_eq!(entity.omission, Some(ReasonCode::Denied));

    let mut left_out = named_entity();
    left_out.omission = Some(ReasonCode::External);
    let aliases = AliasState::default();
    let mut resolve = ResolveEntityOperation::new(selected_scope(), left_out.clone(), aliases);
    resolve.first().unwrap();
    assert_eq!(
        resolve.next(read_answer(ResolveResult::Denied)),
        Ok(Next::Done((left_out, AliasState::default())))
    );
}

// A readable key without an exact version is looked up as before.
#[test]
fn readable_key_found() {
    let aliases = AliasState::default();
    let mut resolve = ResolveEntityOperation::new(source_scope(), named_entity(), aliases);
    resolve.first().unwrap();
    let head = resolve.head_call().unwrap();
    assert_eq!(
        resolve.next(read_answer(ResolveResult::Missing { hash: None })),
        Ok(Next::Call(head))
    );
}

// A version and a hash that disagree leave the entity out.
#[test]
fn mismatch_unsupported() {
    let mut resolve =
        ResolveEntityOperation::new(source_scope(), plain_entity("a"), AliasState::default());
    resolve.hash = Some([1; 32]);
    resolve.exact_found(ResolveResult::Missing {
        hash: Some([2; 32]),
    });
    let Ok(Next::Done((entity, _))) = resolve.use_hash() else {
        panic!("expected the resolved entity");
    };
    assert_eq!(entity.omission, Some(ReasonCode::Unsupported));
}
