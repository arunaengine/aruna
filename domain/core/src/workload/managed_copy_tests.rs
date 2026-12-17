//! Tests the copy inventory: registration checks, serving gates, cursor scans and removals.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    CopyRequest, ManagedCopyError, ManagedCopyPage, ManagedCopyRemoval, check_old_copy,
    check_serveable, register_effect, scan_effect, split_serve_reads, transition_effect,
    validate_registration,
};
use crate::effects::{Effect, IterStart, StorageEffect};
use crate::events::{Event, StorageEvent};
use crate::id::NodeId;
use crate::keyspaces::MANAGED_COPY_KEYSPACE;
use crate::structs::placement::node_subject::NodeSubjectRecord;
use crate::structs::placement::policy::{PlacementPolicyRef, PlacementSubject};
use crate::structs::storage::blob::CopyOrigin;
use crate::structs::storage::blob::{
    BackendLocation, BackendRef, ManagedCopyKey, ManagedCopyQuarantine, ManagedCopyRecord,
    ManagedCopyState, VersionKey,
};
use crate::structs::storage::format::StoredFormat;
use std::collections::HashMap;
use std::time::UNIX_EPOCH;
use ulid::Ulid;

fn node_id() -> NodeId {
    iroh::SecretKey::from_bytes(&[9u8; 32]).public()
}

fn version() -> VersionKey {
    VersionKey::new("bucket", "path/file.txt", Ulid::from_bytes([4u8; 16]))
}

fn location(staging: bool, partial: bool) -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: None,
        root: "/data".to_string(),
        storage_bucket: "aruna".to_string(),
        backend_path: "objects/one".to_string(),
        ulid: Ulid::from_bytes([5u8; 16]),
        format: StoredFormat::default(),
        created_by: Default::default(),
        created_at: UNIX_EPOCH,
        staging,
        partial,
        blob_size: 3,
        hashes: HashMap::new(),
    }
}

fn registration(
    location: &BackendLocation,
    origin: CopyOrigin,
    registered_at_ms: u64,
) -> super::CopyRegistration<'_> {
    super::CopyRegistration {
        version: version(),
        node_id: node_id(),
        location,
        policies: &[],
        origin,
        subject_generation: 1,
        registered_at_ms,
    }
}

fn record(state: ManagedCopyState) -> ManagedCopyRecord {
    ManagedCopyRecord::new(
        version(),
        node_id(),
        location(false, false),
        Vec::new(),
        7,
        state,
    )
    .expect("record builds")
}

#[test]
fn refuses_unstable_copies() {
    // A staging or partial write must never become a serveable registration.
    for location in [location(true, false), location(false, true)] {
        assert_eq!(
            register_effect(registration(&location, CopyOrigin::Write, 7), None),
            Err(ManagedCopyError::UnstableCopy)
        );
    }
}

#[test]
fn joins_caller_txn() {
    // The registration also stores the provenance a reader later reports.
    let txn_id = Ulid::from_bytes([8u8; 16]);
    let relationship_id = Ulid::from_bytes([3u8; 16]);
    let effect = register_effect(
        registration(
            &location(false, false),
            CopyOrigin::Sync { relationship_id },
            7,
        ),
        Some(txn_id),
    )
    .expect("effect builds");

    let Effect::Storage(StorageEffect::Write {
        key_space,
        value,
        txn_id: effect_txn,
        ..
    }) = effect
    else {
        panic!("expected a storage write");
    };
    assert_eq!(key_space, MANAGED_COPY_KEYSPACE);
    assert_eq!(effect_txn, Some(txn_id));
    let stored = ManagedCopyRecord::from_bytes(value.as_ref()).expect("record decodes");
    assert_eq!(stored.state, ManagedCopyState::Registered);
    assert_eq!(stored.node_id, node_id());
    assert_eq!(stored.origin, CopyOrigin::Sync { relationship_id });
}

#[test]
fn reports_unserveable_row() {
    // A reporting caller sees a quarantined registration that serving must
    // refuse, so a held copy can be listed instead of hidden.
    let quarantined = record(ManagedCopyState::Quarantined(
        ManagedCopyQuarantine::PolicyViolation,
    ));
    let bytes = quarantined.to_bytes().expect("record encodes");
    let key = quarantined.key();
    let request = CopyRequest {
        key: &key,
        node_id: Some(node_id()),
        blake3: None,
        refs: &[],
        subject_generation: None,
    };

    assert_eq!(
        super::registration_for(Some(&bytes), &request),
        Ok(quarantined.clone())
    );
    assert_eq!(
        validate_registration(Some(&bytes), &request),
        Err(ManagedCopyError::NotServeable(quarantined.state))
    );
    assert_eq!(
        super::registration_for(None, &request),
        Err(ManagedCopyError::Unregistered)
    );
}

#[test]
fn rejects_missing_row() {
    assert_eq!(
        check_serveable(None),
        Err(ManagedCopyError::Unregistered),
        "an absent registration must fail closed"
    );
}

#[test]
fn gate_rejects_quarantine() {
    for state in [
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::Rejoin),
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::SubjectTransition),
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::PolicyViolation),
        ManagedCopyState::UnresolvedDeparted,
    ] {
        let bytes = record(state).to_bytes().expect("record encodes");
        assert_eq!(
            check_serveable(Some(&bytes)),
            Err(ManagedCopyError::NotServeable(state))
        );
    }
    let registered = record(ManagedCopyState::Registered);
    let bytes = registered.to_bytes().expect("record encodes");
    assert_eq!(check_serveable(Some(&bytes)), Ok(registered));
}

#[test]
fn registration_must_match() {
    // A row for another copy is evidence about that copy, never this one.
    let registered = record(ManagedCopyState::Registered);
    let bytes = registered.to_bytes().expect("record encodes");
    let key = registered.key();
    assert!(
        validate_registration(
            Some(&bytes),
            &CopyRequest {
                key: &key,
                node_id: Some(node_id()),
                blake3: None,
                refs: &[],
                subject_generation: None,
            }
        )
        .is_ok()
    );

    let other = ManagedCopyKey::new(
        VersionKey::new("bucket", "path/file.txt", Ulid::from_bytes([9u8; 16])),
        BackendRef::node_default(),
    );
    for request in [
        CopyRequest {
            key: &other,
            node_id: Some(node_id()),
            blake3: None,
            refs: &[],
            subject_generation: None,
        },
        CopyRequest {
            key: &key,
            node_id: Some(iroh::SecretKey::from_bytes(&[1u8; 32]).public()),
            blake3: None,
            refs: &[],
            subject_generation: None,
        },
        CopyRequest {
            key: &key,
            node_id: Some(node_id()),
            blake3: Some([7u8; 32]),
            refs: &[],
            subject_generation: None,
        },
        CopyRequest {
            key: &key,
            node_id: Some(node_id()),
            blake3: None,
            refs: &[PlacementPolicyRef {
                policy_id: Ulid::from_bytes([1u8; 16]),
                digest: [2u8; 32],
            }],
            subject_generation: None,
        },
    ] {
        assert_eq!(
            validate_registration(Some(&bytes), &request),
            Err(ManagedCopyError::Mismatched)
        );
    }
}

#[test]
fn rejects_blocked_serving() {
    // A rejoin blocks every governed serve until the inventory is revalidated,
    // even for rows that still read as registered.
    let registered = record(ManagedCopyState::Registered);
    let copy: crate::types::Value = registered.to_bytes().expect("record encodes").into();
    let mut subject = NodeSubjectRecord::seed(PlacementSubject {
        node_id: node_id(),
        generation: 1,
        location: "eu-west".to_string(),
        labels: Default::default(),
        executor_kind: None,
        local_to_controller: true,
    })
    .expect("subject is valid");
    subject.serving_blocked = true;

    let reads = |subject: &NodeSubjectRecord| {
        vec![
            (crate::types::Key::from(vec![1u8]), Some(copy.clone())),
            (
                crate::types::Key::from(vec![2u8]),
                Some(subject.to_bytes().expect("record encodes").into()),
            ),
        ]
    };
    assert_eq!(
        split_serve_reads(reads(&subject)),
        Err(ManagedCopyError::ServingBlocked)
    );
    assert!(split_serve_reads(reads(&subject.cleared())).is_ok());
    assert_eq!(
        split_serve_reads(vec![
            (crate::types::Key::from(vec![1u8]), Some(copy)),
            (crate::types::Key::from(vec![2u8]), None),
        ]),
        Err(ManagedCopyError::NoSubject)
    );
}

#[test]
fn transition_keeps_key() {
    let registered = record(ManagedCopyState::Registered);
    let effect = transition_effect(
        &registered,
        ManagedCopyState::Quarantined(ManagedCopyQuarantine::SubjectTransition),
        None,
    )
    .expect("effect builds");

    let Effect::Storage(StorageEffect::Write { key, value, .. }) = effect else {
        panic!("expected a storage write");
    };
    assert_eq!(
        key.as_ref(),
        registered.key().to_bytes().expect("key encodes").as_slice()
    );
    let stored = ManagedCopyRecord::from_bytes(value.as_ref()).expect("record decodes");
    assert!(!stored.state.is_serveable());
}

#[test]
fn scan_uses_cursor() {
    let cursor = crate::types::Key::from(vec![1u8, 2, 3]);
    let effect = scan_effect(None, Some(cursor.clone()), 32, None);

    let Effect::Storage(StorageEffect::Iter {
        prefix,
        start,
        limit,
        ..
    }) = effect
    else {
        panic!("expected a storage iteration");
    };
    assert!(prefix.is_none());
    assert_eq!(start, Some(IterStart::After(cursor)));
    assert_eq!(limit, 32);
}

#[test]
fn page_decodes_entries() {
    let registered = record(ManagedCopyState::Registered);
    let page = ManagedCopyPage::decode(Event::Storage(StorageEvent::IterResult {
        values: vec![(
            registered.key().to_bytes().expect("key encodes").into(),
            registered.to_bytes().expect("record encodes").into(),
        )],
        next_start_after: None,
    }))
    .expect("page decodes");

    assert_eq!(page.entries, vec![(registered.key(), registered)]);
    assert!(page.cursor.is_none());
}

#[test]
fn removal_deletes_backends() {
    let mut removal = ManagedCopyRemoval::for_version(&version()).expect("scope builds");
    let txn_id = Ulid::from_bytes([8u8; 16]);
    assert_eq!(removal.start(Some(txn_id)).len(), 1);

    let registered = record(ManagedCopyState::Registered);
    let key: crate::types::Key = registered.key().to_bytes().expect("key encodes").into();
    let effects = removal
        .step(
            Event::Storage(StorageEvent::IterResult {
                values: vec![(key.clone(), registered.to_bytes().unwrap().into())],
                next_start_after: None,
            }),
            Some(txn_id),
        )
        .expect("removal steps")
        .expect("delete effects");

    let [
        Effect::Storage(StorageEffect::BatchDelete {
            deletes,
            txn_id: id,
        }),
    ] = effects.as_slice()
    else {
        panic!("expected one batch delete");
    };
    assert_eq!(deletes, &vec![(MANAGED_COPY_KEYSPACE, key)]);
    assert_eq!(*id, Some(txn_id));

    assert_eq!(
        removal
            .step(
                Event::Storage(StorageEvent::BatchDeleteResult { entries: vec![] }),
                Some(txn_id)
            )
            .expect("removal steps"),
        None
    );
}

#[test]
fn removal_pages_forward() {
    // A full page carries a cursor: the next scan must resume strictly after it.
    let mut removal = ManagedCopyRemoval::for_version(&version()).expect("scope builds");
    let registered = record(ManagedCopyState::Registered);
    let key: crate::types::Key = registered.key().to_bytes().expect("key encodes").into();
    removal.start(None);
    removal
        .step(
            Event::Storage(StorageEvent::IterResult {
                values: vec![(key.clone(), registered.to_bytes().unwrap().into())],
                next_start_after: Some(key.clone()),
            }),
            None,
        )
        .expect("removal steps");

    let effects = removal
        .step(
            Event::Storage(StorageEvent::BatchDeleteResult { entries: vec![] }),
            None,
        )
        .expect("removal steps")
        .expect("another scan");

    let [Effect::Storage(StorageEffect::Iter { start, .. })] = effects.as_slice() else {
        panic!("expected one iteration");
    };
    assert_eq!(start, &Some(IterStart::After(key)));
}

#[test]
fn removal_rejects_event() {
    let mut removal = ManagedCopyRemoval::for_version(&version()).expect("scope builds");
    removal.start(None);
    assert_eq!(
        removal.step(
            Event::Storage(StorageEvent::WriteResult {
                key: vec![0u8].into()
            }),
            None
        ),
        Err(ManagedCopyError::InvalidEvent)
    );
}

#[test]
fn caller_supplies_time() {
    // Registration must not read a clock inside the sans-I/O operation.
    let effect = register_effect(
        registration(&location(false, false), CopyOrigin::Write, 42),
        None,
    )
    .expect("effect builds");
    let Effect::Storage(StorageEffect::Write { value, .. }) = effect else {
        panic!("expected a storage write");
    };
    let stored = ManagedCopyRecord::from_bytes(value.as_ref()).expect("record decodes");
    assert_eq!(stored.registered_at_ms, 42);
}

#[test]
fn repaired_copy_moves() {
    // A repaired internal copy keeps older registrations under its location key while the row
    // read with them names it; a linked copy still needs its exact path.
    for linked in [false, true] {
        let mut copy = record(ManagedCopyState::Registered);
        copy.location
            .hashes
            .insert("blake3".to_string(), vec![7u8; 32]);
        if linked {
            copy.location.backend = BackendRef::Group(Ulid::from_bytes([6u8; 16]));
            copy.location.storage_bucket = String::new();
        }
        let mut repaired = copy.location.clone();
        repaired.backend_path = "objects/two".to_string();
        let (value, row) = (copy.to_bytes().unwrap(), repaired.to_bytes().unwrap());
        let check = |old: &BackendLocation| {
            check_old_copy(Some(&value[..]), Some(&row[..]), Some(old)).map(|_| ())
        };
        assert_eq!(check(&repaired).is_ok(), !linked);
        assert_eq!(check(&copy.location), Err(ManagedCopyError::Mismatched));
    }
}
