//! Tests placement record round trips, shard selection and handle range geometry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

#[test]
fn effective_location_default() {
    let mut entry = NodePlacementEntry {
        node_id: node(1),
        location: String::new(),
        weight: DEFAULT_NODE_WEIGHT,
        full: false,
        draining: false,
        labels: BTreeMap::new(),
    };
    assert_eq!(entry.effective_location(), DEFAULT_LOCATION);

    entry.location = "eu-west".to_string();
    assert_eq!(entry.effective_location(), "eu-west");
}

#[test]
fn placement_entry_trips() {
    let entry = NodePlacementEntry {
        node_id: node(2),
        location: "eu-west".to_string(),
        weight: 250,
        full: true,
        draining: false,
        labels: BTreeMap::from([("tier".to_string(), "hot".to_string())]),
    };
    let bytes = postcard::to_allocvec(&entry).unwrap();
    assert_eq!(
        postcard::from_bytes::<NodePlacementEntry>(&bytes).unwrap(),
        entry
    );
}

#[test]
fn placement_strategy_trips() {
    let strategy = PlacementStrategy {
        strategy_id: Ulid::from_bytes([3u8; 16]),
        name: "default".to_string(),
        replica_count: Some(3),
        distinct_locations: true,
        affinity: vec![
            AffinityRule {
                matcher: LabelMatch {
                    key: "aruna-engine.org/kind".to_string(),
                    value: "Server".to_string(),
                },
                effect: AffinityEffect::Filter,
            },
            AffinityRule {
                matcher: LabelMatch {
                    key: "tier".to_string(),
                    value: "hot".to_string(),
                },
                effect: AffinityEffect::Multiply { permille: 1500 },
            },
        ],
        shard_count: 64,
    };
    let bytes = postcard::to_allocvec(&strategy).unwrap();
    assert_eq!(
        postcard::from_bytes::<PlacementStrategy>(&bytes).unwrap(),
        strategy
    );
}

#[test]
fn placement_override_trips() {
    let over = PlacementOverride {
        subject: b"document-subject".to_vec(),
        pinned: vec![node(4)],
        excluded: vec![node(5)],
        strategy_id: Some(Ulid::from_bytes([6u8; 16])),
    };
    let bytes = postcard::to_allocvec(&over).unwrap();
    assert_eq!(
        postcard::from_bytes::<PlacementOverride>(&bytes).unwrap(),
        over
    );
}

#[test]
fn strategy_binding_trips() {
    for scope in [
        BindingScope::Realm,
        BindingScope::Group(Ulid::from_bytes([7u8; 16])),
        BindingScope::Class(DocumentClass::MetadataRegistry),
        BindingScope::MetadataPathPrefix("/datasets".to_string()),
    ] {
        let binding = StrategyBinding {
            scope,
            strategy_id: Ulid::from_bytes([8u8; 16]),
        };
        let bytes = postcard::to_allocvec(&binding).unwrap();
        assert_eq!(
            postcard::from_bytes::<StrategyBinding>(&bytes).unwrap(),
            binding
        );
    }
}

#[test]
fn normalize_placement_validates() {
    assert_eq!(
        normalize_placement_input(None, None).unwrap(),
        (String::new(), DEFAULT_NODE_WEIGHT)
    );
    assert_eq!(normalize_placement_input(None, Some(0)).unwrap().1, 1);
    assert_eq!(
        normalize_placement_input(None, Some(50_000)).unwrap().1,
        MAX_NODE_WEIGHT
    );
    assert_eq!(normalize_placement_input(None, Some(250)).unwrap().1, 250);
    assert_eq!(
        normalize_placement_input(Some("  eu-west  "), None)
            .unwrap()
            .0,
        "eu-west"
    );
    assert_eq!(normalize_placement_input(Some("   "), None).unwrap().0, "");
    let long = "x".repeat(MAX_LOCATION_LEN + 1);
    assert_eq!(
        normalize_placement_input(Some(&long), None),
        Err(NodeInputError::LocationTooLong)
    );
    let at_limit = "y".repeat(MAX_LOCATION_LEN);
    assert!(normalize_placement_input(Some(&at_limit), None).is_ok());
}

#[test]
fn placement_ref_trips() {
    let placement = PlacementRef {
        strategy_id: Ulid::from_bytes([9u8; 16]),
        shard: 7,
    };
    let bytes = postcard::to_allocvec(&placement).unwrap();
    assert_eq!(
        postcard::from_bytes::<PlacementRef>(&bytes).unwrap(),
        placement
    );
}

#[test]
fn shard_for_vectors() {
    // Fixed subjects → fixed shards. These are the stage-2 cross-node
    // canaries: a change here means a document would remap topics.
    assert_eq!(shard_for_subject(b"", 64), 30);
    assert_eq!(shard_for_subject(b"aruna", 64), 20);
    assert_eq!(shard_for_subject(b"aruna", 128), 84);
    assert_eq!(shard_for_subject(&[0u8; 16], 64), 4);
    assert_eq!(shard_for_subject(&[0u8; 16], 128), 4);
}

#[test]
fn shard_for_range() {
    for count in [1u32, 2, 4, 64, 128, 1024] {
        for seed in 0u32..256 {
            let shard = shard_for_subject(&seed.to_be_bytes(), count);
            assert!(shard < count, "shard {shard} out of range for {count}");
        }
    }
}

#[test]
fn shard_for_evenly() {
    let shard_count = 64u32;
    let samples = 10_000u32;
    let mut counts = vec![0u32; shard_count as usize];
    let mut cursor = [0u8; 32];
    for _ in 0..samples {
        cursor = *blake3::hash(&cursor).as_bytes();
        let shard = shard_for_subject(&cursor, shard_count);
        counts[shard as usize] += 1;
    }
    let expected = samples / shard_count; // ~156
    let min = *counts.iter().min().unwrap();
    let max = *counts.iter().max().unwrap();
    // Generous band around the mean; a broken mask would collapse or spike.
    assert!(min > expected / 2, "under-filled shard: {min} < {expected}");
    assert!(max < expected * 2, "over-filled shard: {max} > {expected}");
}

#[test]
fn binding_round_trips() {
    use crate::structs::identity::realm::RealmId;
    use crate::structured_id::PlacementHandle;

    let binding = PlacementBinding {
        handle: PlacementHandle::new(0x1234).unwrap(),
        scope: PlacementScope::Group(Ulid::from_bytes([7u8; 16])),
        document_class: DocumentClass::Metadata,
        strategy_id: Ulid::from_bytes([8u8; 16]),
        allocator_range_id: Some(Ulid::from_bytes([9u8; 16])),
        allocated_by: Some(node(1)),
        allocated_at_ms: Some(1_700_000_000_000),
    };
    let bytes = postcard::to_allocvec(&binding).unwrap();
    assert_eq!(
        postcard::from_bytes::<PlacementBinding>(&bytes).unwrap(),
        binding
    );

    // The tuple identity drops provenance; realm scope also round-trips.
    let realm = PlacementBinding {
        scope: PlacementScope::Realm(RealmId([3u8; 32])),
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
        ..binding.clone()
    };
    assert_ne!(realm.scope, binding.scope);
    assert_eq!(realm.tuple().document_class, DocumentClass::Metadata);
    assert!(matches!(binding.scope, PlacementScope::Group(_)));
    assert!(matches!(realm.scope, PlacementScope::Realm(_)));
}

#[test]
fn shard_cap_matches() {
    // Single source of truth: raising the codec bucket cap raises the placement shard cap in lockstep, so
    // a strategy can never declare more shards than the id's bucket field can encode.
    assert_eq!(
        MAX_SHARD_COUNT,
        crate::structured_id::MAX_BUCKET_COUNT as u32
    );
    assert_eq!(MAX_SHARD_COUNT, 4096);
}

#[test]
fn handle_range_geometry() {
    let a = HandleRange {
        range_id: Ulid::from_bytes([1; 16]),
        owner: node(1),
        start: FIRST_GRANTABLE_HANDLE,
        end: FIRST_GRANTABLE_HANDLE + HANDLE_RANGE_SIZE,
    };
    assert!(a.is_well_formed());
    assert_eq!(a.len(), HANDLE_RANGE_SIZE);
    assert!(a.contains(FIRST_GRANTABLE_HANDLE));
    assert!(!a.contains(FIRST_HANDLE));
    assert!(!a.contains(a.end));

    let adjacent = HandleRange {
        start: a.end,
        end: a.end + HANDLE_RANGE_SIZE,
        ..a
    };
    assert!(!a.overlaps(&adjacent));
    let straddling = HandleRange {
        start: a.end - 1,
        end: a.end + 1,
        ..a
    };
    assert!(a.overlaps(&straddling));

    let zero = HandleRange {
        start: 0,
        end: 4,
        ..a
    };
    assert!(!zero.is_well_formed());
    let past_end = HandleRange {
        start: HANDLE_SPACE_END - 1,
        end: HANDLE_SPACE_END + 1,
        ..a
    };
    assert!(!past_end.is_well_formed());
}

fn root(id: u8, owner: NodeId, start_band: u32, end_band: u32) -> BandPool {
    BandPool {
        pool_id: Ulid::from_bytes([id; 16]),
        parent: None,
        issuer: owner,
        owner,
        start: band_start(start_band),
        end: band_start(end_band),
    }
}

fn child(id: u8, parent: &BandPool, owner: NodeId, start_band: u32, end_band: u32) -> BandPool {
    BandPool {
        pool_id: Ulid::from_bytes([id; 16]),
        parent: Some(parent.pool_id),
        issuer: parent.owner,
        owner,
        start: band_start(start_band),
        end: band_start(end_band),
    }
}

#[test]
fn spans_follow_transfers() {
    // A child transfer overrides its span; the elder owner keeps the rest.
    let elder = node(1);
    let newer = node(2);
    let full = root(1, elder, 0, HANDLE_BANDS);
    assert_eq!(
        coordinator_spans(&[full], &elder),
        vec![(FIRST_GRANTABLE_HANDLE, band_start(HANDLE_BANDS))]
    );
    assert!(coordinator_spans(&[full], &newer).is_empty());

    let transferred = child(2, &full, newer, HANDLE_BANDS / 2, HANDLE_BANDS);
    let pools = [full, transferred];
    assert_eq!(
        coordinator_spans(&pools, &elder),
        vec![(FIRST_GRANTABLE_HANDLE, band_start(HANDLE_BANDS / 2))]
    );
    assert_eq!(
        coordinator_spans(&pools, &newer),
        vec![(band_start(HANDLE_BANDS / 2), band_start(HANDLE_BANDS))]
    );
    // Order-independent: the reversed input carves identically.
    assert_eq!(
        coordinator_spans(&[transferred, full], &elder),
        coordinator_spans(&pools, &elder)
    );
}

#[test]
fn lineage_beats_skew() {
    // A child whose pool_id sorts before its parent still resolves by
    // lineage: no wall-clock/ULID order can move the band owner.
    let elder = node(1);
    let newer = node(2);
    let full = root(9, elder, 0, HANDLE_BANDS);
    // Child id (2) sorts before the parent id (9).
    let transferred = child(2, &full, newer, HANDLE_BANDS / 2, HANDLE_BANDS);
    let pools = [full, transferred];
    assert_eq!(
        coordinator_spans(&pools, &newer),
        vec![(band_start(HANDLE_BANDS / 2), band_start(HANDLE_BANDS))]
    );
    assert_eq!(
        coordinator_spans(&pools, &elder),
        vec![(FIRST_GRANTABLE_HANDLE, band_start(HANDLE_BANDS / 2))]
    );
    assert_eq!(
        coordinator_spans(&[transferred, full], &newer),
        coordinator_spans(&pools, &newer)
    );
}

#[test]
fn sibling_overlap_fails() {
    // Two children of the same root overlap without an ancestor relation;
    // the shared bands become unusable for both owners.
    let elder = node(1);
    let left = node(2);
    let right = node(3);
    let full = root(1, elder, 0, HANDLE_BANDS);
    let a = child(2, &full, left, 1, 3);
    let b = child(3, &full, right, 2, 4);
    let pools = [full, a, b];
    assert_eq!(
        coordinator_spans(&pools, &left),
        vec![(band_start(1), band_start(2))]
    );
    assert_eq!(
        coordinator_spans(&pools, &right),
        vec![(band_start(3), band_start(4))]
    );
    // The elder keeps everything except the two children's disjoint parts;
    // the overlapping band (2) belongs to nobody.
    for (start, end) in coordinator_spans(&pools, &elder) {
        for band in (start..end).step_by(HANDLE_RANGE_SIZE as usize) {
            assert_ne!(band, band_start(2), "conflicted band must not be grantable");
        }
    }
}

#[test]
fn forged_issuer_invalid() {
    // A pool whose issuer does not own its parent is invalid and grants
    // nothing, and inbound admission rejects it.
    let elder = node(1);
    let attacker = node(2);
    let victim = node(3);
    let full = root(1, elder, 0, HANDLE_BANDS);
    let forged = BandPool {
        pool_id: Ulid::from_bytes([5; 16]),
        parent: Some(full.pool_id),
        issuer: attacker,
        owner: victim,
        start: band_start(1),
        end: band_start(2),
    };
    let pools = [full, forged];
    assert!(coordinator_spans(&pools, &victim).is_empty());
    assert!(coordinator_spans(&pools, &attacker).is_empty());
    assert_eq!(
        admit_band_pool(&[full], &forged, &attacker),
        PoolAdmission::Reject
    );
}

#[test]
fn admit_defers_missing() {
    // A structurally valid child whose parent has not replicated defers.
    let elder = node(1);
    let newer = node(2);
    let full = root(1, elder, 0, HANDLE_BANDS);
    let transfer = child(2, &full, newer, HANDLE_BANDS / 2, HANDLE_BANDS);
    assert_eq!(
        admit_band_pool(&[], &transfer, &elder),
        PoolAdmission::MissingParent
    );
    assert_eq!(
        admit_band_pool(&[full], &transfer, &elder),
        PoolAdmission::Accept
    );
    // A root must be self-issued and emitted by its owner.
    assert_eq!(admit_band_pool(&[], &full, &elder), PoolAdmission::Accept);
    assert_eq!(admit_band_pool(&[], &full, &newer), PoolAdmission::Reject);
}

#[test]
fn partial_bands_ignored() {
    // A pool covering only part of a band never makes that band grantable.
    let owner = node(3);
    let partial = BandPool {
        pool_id: Ulid::from_bytes([3; 16]),
        parent: None,
        issuer: owner,
        owner,
        start: FIRST_GRANTABLE_HANDLE + 1,
        end: band_start(2) + 5,
    };
    assert_eq!(
        coordinator_spans(&[partial], &owner),
        vec![(band_start(1), band_start(2))]
    );
}

#[test]
fn binding_no_bucket() {
    // Exhaustive destructuring protects the no-bucket/no-holder invariant.
    use crate::structured_id::PlacementHandle;

    let binding = PlacementBinding {
        handle: PlacementHandle::new(1).unwrap(),
        scope: PlacementScope::Group(Ulid::from_bytes([1u8; 16])),
        document_class: DocumentClass::Metadata,
        strategy_id: Ulid::from_bytes([2u8; 16]),
        allocator_range_id: None,
        allocated_by: None,
        allocated_at_ms: None,
    };
    let PlacementBinding {
        handle: _,
        scope: _,
        document_class: _,
        strategy_id: _,
        allocator_range_id: _,
        allocated_by: _,
        allocated_at_ms: _,
    } = binding;
}
